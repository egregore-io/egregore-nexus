//! Durable proxy grant registry and orthogonal route-binding ledger (T-1010 Slice 1).
//!
//! Persists grants and route bindings inside the identity `daemon_state` KV table via
//! `begin_identity_write_txn` (zero SQL migrations, atomic multi-key transitions).
//!
//! Secret separation: raw `control_secret` and raw `route_token` values are NEVER stored in
//! readable SQLite tables — only `control_secret_path` (pointing to an owner-private `0600` file
//! under `$NEXUS_HOME/plugins/`), `route_token_sha256`, and optional `route_token_path`.

use libsql::params;
use serde::{Deserialize, Serialize};

use nexus_common::{
    sha256_hex, validate_proxy_id_segment, validate_proxy_model_listener,
    validate_proxy_route_token, validate_proxy_v1_capabilities, validate_proxy_v1_descriptor,
    validate_proxy_v1_protocols, NexusError, ProxyCapability,
};
use nexus_contracts::{
    AgentId, NativeBirthWitness, PluginInterfaceVersion, ProxyErrorCode, ProxyProtocol,
    ProxyRouteSuffix, SessionId,
};

use crate::error::store_err;
use crate::repos::daemon_state::{
    current_core_epoch_in_txn, decode_json, get_raw_in_txn, write_json_in_txn,
};
use crate::repos::sessions::get_text;
use crate::repos::CommandIntents;
use crate::state::{Store, WriteTxn};

/// `daemon_state` key holding the durable proxy grant registry.
pub const PROXY_GRANTS_STATE_KEY: &str = "proxy_grants_state";

/// `daemon_state` key holding the durable orthogonal proxy route-binding ledger.
pub const PROXY_BINDINGS_STATE_KEY: &str = "proxy_route_bindings_state";

/// Default v1 route lease lifetime (60 seconds).
pub const DEFAULT_PROXY_LEASE_TTL_MS: i64 = 60_000;

/// Default v1 first-request witness deadline after model activity starts (15 seconds).
pub const DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS: i64 = 15_000;

/// Default bounded grant registry capacity.
pub const DEFAULT_MAX_PROXY_GRANTS: usize = 64;

/// Default bounded route-binding ledger capacity.
pub const DEFAULT_MAX_PROXY_BINDINGS: usize = 512;

/// Bounded capacity limits for the durable proxy grant and route-binding ledgers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProxyLedgerLimits {
    pub max_grants: usize,
    pub max_bindings: usize,
}

impl Default for ProxyLedgerLimits {
    fn default() -> Self {
        Self {
            max_grants: DEFAULT_MAX_PROXY_GRANTS,
            max_bindings: DEFAULT_MAX_PROXY_BINDINGS,
        }
    }
}

/// Lifecycle status of an operator-granted proxy manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ProxyGrantStatus {
    Active,
    Revoked { reason: String, revoked_at_ms: i64 },
}

/// Input parameters for registering an immutable operator proxy grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewProxyGrant {
    pub grant_id: String,
    pub plugin_id: String,
    pub manifest_digest: String,
    pub interface_version: PluginInterfaceVersion,
    pub control_endpoint: String,
    pub model_listener: String,
    pub capabilities: Vec<String>,
    pub protocols: Vec<String>,
    /// Path to owner-private (`0600`) control secret file; raw secret is never persisted in SQLite.
    pub control_secret_path: String,
}

/// Durable immutable grant record keyed by `(grant_id, manifest_digest)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyGrantRecord {
    pub grant_id: String,
    pub plugin_id: String,
    pub manifest_digest: String,
    pub interface_version: PluginInterfaceVersion,
    pub control_endpoint: String,
    pub model_listener: String,
    pub capabilities: Vec<ProxyCapability>,
    pub protocols: Vec<ProxyProtocol>,
    pub control_secret_path: String,
    pub status: ProxyGrantStatus,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Orthogonal native process/runtime reservation and birth-proof state.
///
/// Crash recovery never activates an orphan `Pending` reservation, and `TerminallyRetired`
/// can never be revived or rebound.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ReservationState {
    Pending,
    Materialized(NativeBirthWitness),
    TerminallyRetired { reason: String, retired_at_ms: i64 },
}

/// Orthogonal current control-plane ownership claim for a route binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlClaim {
    pub core_epoch: u64,
    pub plugin_instance_id: String,
    pub ownership_revision: u64,
    pub acked: bool,
}

/// Exact captured control-plane ownership claim required to fence async binding mutations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedControlClaim {
    pub grant_id: String,
    pub manifest_digest: String,
    pub core_epoch: u64,
    pub plugin_instance_id: String,
    pub ownership_revision: u64,
}

/// Orthogonal renewable route lease status (expiry is recoverable, never terminal).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseStatus {
    Active,
    SuspendedExpired,
}

/// Orthogonal renewable route lease state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseState {
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
    pub status: LeaseStatus,
}

impl LeaseState {
    /// Returns `true` iff the lease is `Active` and strictly before `expires_at_ms`.
    pub fn is_valid_at(&self, now_ms: i64) -> bool {
        self.status == LeaseStatus::Active && now_ms < self.expires_at_ms
    }
}

/// Orthogonal first-request route enforcement witness state.
///
/// A `Verified` witness is preserved across same-instance `rebind`, and NEVER implies that
/// `lease.status == LeaseStatus::Active`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum FirstRequestWitnessState {
    Pending {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        activity_started_at_ms: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_ms: Option<i64>,
    },
    Verified {
        observed_at_ms: i64,
        protocol: ProxyProtocol,
        operation_id: String,
    },
    QuarantinedUnenforceable {
        reason: String,
        quarantined_at_ms: i64,
        #[serde(default)]
        recoverable_attempt_timeout: bool,
    },
}

/// Durable proxy route binding with four strictly orthogonal state axes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyRouteBinding {
    pub binding_id: String,
    pub grant_id: String,
    pub manifest_digest: String,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub runtime_id: SessionId,
    pub incarnation: String,
    pub launch_generation: u64,
    pub protocol: ProxyProtocol,
    pub route_suffix: ProxyRouteSuffix,
    pub route_token_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_token_path: Option<String>,
    pub reservation: ReservationState,
    pub control_claim: ControlClaim,
    pub lease: LeaseState,
    pub witness: FirstRequestWitnessState,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Positive admission evaluation for a proxy route binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProxyAdmissionStatus {
    pub witness_verified: bool,
}

impl ProxyRouteBinding {
    /// Capture the exact current ownership claim tuple for fencing post-await mutations.
    pub fn control_claim_fence(&self) -> ExpectedControlClaim {
        ExpectedControlClaim {
            grant_id: self.grant_id.clone(),
            manifest_digest: self.manifest_digest.clone(),
            core_epoch: self.control_claim.core_epoch,
            plugin_instance_id: self.control_claim.plugin_instance_id.clone(),
            ownership_revision: self.control_claim.ownership_revision,
        }
    }

    /// Evaluate whether this binding currently admits proxy-required traffic at `now_ms`.
    pub fn check_admission(
        &self,
        grant: &ProxyGrantRecord,
        current_core_epoch: u64,
        now_ms: i64,
    ) -> Result<ProxyAdmissionStatus, ProxyErrorCode> {
        if grant.grant_id != self.grant_id
            || grant.manifest_digest != self.manifest_digest
            || !matches!(grant.status, ProxyGrantStatus::Active)
        {
            return Err(ProxyErrorCode::ProxyRouteUnenforceable);
        }
        match &self.reservation {
            ReservationState::Pending => return Err(ProxyErrorCode::ProxyUnavailable),
            ReservationState::TerminallyRetired { .. } => {
                return Err(ProxyErrorCode::ProxyRouteUnenforceable);
            }
            ReservationState::Materialized(_) => {}
        }
        let witness_verified = match &self.witness {
            FirstRequestWitnessState::QuarantinedUnenforceable { .. } => {
                return Err(ProxyErrorCode::ProxyRouteUnenforceable);
            }
            FirstRequestWitnessState::Pending {
                deadline_ms: Some(deadline),
                ..
            } if now_ms > *deadline => {
                return Err(ProxyErrorCode::ProxyRouteUnenforceable);
            }
            FirstRequestWitnessState::Pending { .. } => false,
            FirstRequestWitnessState::Verified { .. } => true,
        };
        if current_core_epoch == 0
            || self.control_claim.core_epoch != current_core_epoch
            || !self.control_claim.acked
        {
            return Err(ProxyErrorCode::ProxyUnavailable);
        }
        if !self.lease.is_valid_at(now_ms) {
            return Err(ProxyErrorCode::ProxyRouteExpired);
        }
        Ok(ProxyAdmissionStatus { witness_verified })
    }
}

/// Request to reserve a pre-spawn route binding before launching a native runtime.
#[derive(Clone, PartialEq, Eq)]
pub struct ReserveProxyBinding {
    pub binding_id: String,
    pub grant_id: String,
    pub manifest_digest: String,
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub runtime_id: SessionId,
    pub incarnation: String,
    pub launch_generation: u64,
    pub protocol: ProxyProtocol,
    pub route_suffix: ProxyRouteSuffix,
    pub route_token: String,
    pub route_token_path: Option<String>,
    pub core_epoch: u64,
    pub plugin_instance_id: String,
    pub ownership_revision: u64,
    pub ttl_ms: i64,
}

impl std::fmt::Debug for ReserveProxyBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReserveProxyBinding")
            .field("binding_id", &self.binding_id)
            .field("grant_id", &self.grant_id)
            .field("manifest_digest", &self.manifest_digest)
            .field("agent_id", &self.agent_id)
            .field("session_id", &self.session_id)
            .field("runtime_id", &self.runtime_id)
            .field("incarnation", &self.incarnation)
            .field("launch_generation", &self.launch_generation)
            .field("protocol", &self.protocol)
            .field("route_suffix", &self.route_suffix)
            .field("route_token", &"[REDACTED]")
            .field("route_token_path", &self.route_token_path)
            .field("core_epoch", &self.core_epoch)
            .field("plugin_instance_id", &self.plugin_instance_id)
            .field("ownership_revision", &self.ownership_revision)
            .field("ttl_ms", &self.ttl_ms)
            .finish()
    }
}

/// Request to rebind an existing materialized runtime to a new core epoch and/or plugin instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebindProxyBinding {
    pub binding_id: String,
    pub grant_id: String,
    pub manifest_digest: String,
    pub expected_witness: NativeBirthWitness,
    pub new_core_epoch: u64,
    pub new_plugin_instance_id: String,
    pub new_ownership_revision: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct ProxyGrantRegistry {
    #[serde(default)]
    grants: Vec<ProxyGrantRecord>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct ProxyBindingLedger {
    #[serde(default)]
    bindings: Vec<ProxyRouteBinding>,
}

/// Durable repository for proxy grants and orthogonal route bindings.
pub struct ProxyState<'a> {
    store: &'a Store,
    limits: ProxyLedgerLimits,
}

impl<'a> ProxyState<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self::with_limits(store, ProxyLedgerLimits::default())
    }

    pub fn with_limits(store: &'a Store, limits: ProxyLedgerLimits) -> Self {
        Self { store, limits }
    }

    /// Register an immutable operator grant keyed by `(grant_id, manifest_digest)`.
    ///
    /// Re-registering the same `grant_id` with identical manifest fields is idempotent while
    /// active; changing `manifest_digest`, `model_listener`, or any pinned field is refused.
    pub async fn register_grant(
        &self,
        new_grant: NewProxyGrant,
        now_ms: i64,
    ) -> Result<ProxyGrantRecord, NexusError> {
        validate_proxy_id_segment(&new_grant.grant_id, "grant_id")?;
        validate_non_empty_field(&new_grant.plugin_id, "plugin_id")?;
        validate_non_empty_field(&new_grant.manifest_digest, "manifest_digest")?;
        validate_non_empty_field(&new_grant.control_endpoint, "control_endpoint")?;
        validate_non_empty_field(&new_grant.control_secret_path, "control_secret_path")?;
        if new_grant.interface_version != PluginInterfaceVersion::V1 {
            return Err(NexusError::Invalid(format!(
                "unsupported proxy interface version: {}",
                new_grant.interface_version
            )));
        }
        validate_proxy_model_listener(&new_grant.model_listener)?;
        let caps: Vec<ProxyCapability> =
            validate_proxy_v1_capabilities(new_grant.capabilities.iter().map(String::as_str))?
                .into_iter()
                .collect();
        let protos: Vec<ProxyProtocol> =
            validate_proxy_v1_protocols(new_grant.protocols.iter().map(String::as_str))?
                .into_iter()
                .collect();

        let limits = self.limits;
        self.mutate_state_tx("register_proxy_grant", now_ms, |grants, _| {
            if let Some(existing) = grants
                .grants
                .iter()
                .find(|g| g.grant_id == new_grant.grant_id)
            {
                if !matches!(existing.status, ProxyGrantStatus::Active) {
                    return Err(NexusError::Conflict(format!(
                        "proxy grant {} is revoked and cannot be reactivated",
                        new_grant.grant_id
                    )));
                }
                let same_manifest = existing.plugin_id == new_grant.plugin_id
                    && existing.manifest_digest == new_grant.manifest_digest
                    && existing.interface_version == new_grant.interface_version
                    && existing.control_endpoint == new_grant.control_endpoint
                    && existing.model_listener == new_grant.model_listener
                    && existing.capabilities == caps
                    && existing.protocols == protos
                    && existing.control_secret_path == new_grant.control_secret_path;
                if same_manifest {
                    return Ok(existing.clone());
                }
                return Err(NexusError::Conflict(format!(
                    "proxy grant {} manifest_digest or model_listener changed; new grant required",
                    new_grant.grant_id
                )));
            }
            if grants.grants.len() >= limits.max_grants {
                return Err(NexusError::Conflict(format!(
                    "proxy grant registry is at capacity ({})",
                    limits.max_grants
                )));
            }
            let record = ProxyGrantRecord {
                grant_id: new_grant.grant_id,
                plugin_id: new_grant.plugin_id,
                manifest_digest: new_grant.manifest_digest,
                interface_version: new_grant.interface_version,
                control_endpoint: new_grant.control_endpoint,
                model_listener: new_grant.model_listener,
                capabilities: caps,
                protocols: protos,
                control_secret_path: new_grant.control_secret_path,
                status: ProxyGrantStatus::Active,
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
            };
            grants.grants.push(record.clone());
            Ok(record)
        })
        .await
    }

    pub async fn get_grant(&self, grant_id: &str) -> Result<Option<ProxyGrantRecord>, NexusError> {
        let grants: ProxyGrantRegistry = self.read_key(PROXY_GRANTS_STATE_KEY).await?;
        Ok(grants.grants.into_iter().find(|g| g.grant_id == grant_id))
    }

    pub async fn list_grants(&self) -> Result<Vec<ProxyGrantRecord>, NexusError> {
        let grants: ProxyGrantRegistry = self.read_key(PROXY_GRANTS_STATE_KEY).await?;
        Ok(grants.grants)
    }

    /// Atomically revoke `grant_id` and terminally retire all of its non-retired route bindings.
    pub async fn revoke_grant(
        &self,
        grant_id: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<usize, NexusError> {
        validate_non_empty_field(reason, "revoke reason")?;
        self.mutate_state_tx("revoke_proxy_grant", now_ms, |grants, ledger| {
            let Some(grant) = grants.grants.iter_mut().find(|g| g.grant_id == grant_id) else {
                return Err(NexusError::NotFound(format!("proxy grant {grant_id}")));
            };
            if matches!(grant.status, ProxyGrantStatus::Active) {
                grant.status = ProxyGrantStatus::Revoked {
                    reason: reason.to_string(),
                    revoked_at_ms: now_ms,
                };
                grant.updated_at_ms = now_ms;
            }
            let retire_reason = format!("grant revoked: {reason}");
            let mut retired = 0usize;
            for binding in &mut ledger.bindings {
                if binding.grant_id == grant_id
                    && !matches!(
                        binding.reservation,
                        ReservationState::TerminallyRetired { .. }
                    )
                {
                    retire_binding_in_place(binding, retire_reason.clone(), now_ms);
                    retired += 1;
                }
            }
            Ok(retired)
        })
        .await
    }

    /// Reserve a pre-spawn route binding before launching the native runtime.
    pub async fn reserve_binding(
        &self,
        req: ReserveProxyBinding,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        validate_proxy_id_segment(&req.binding_id, "binding_id")?;
        validate_non_empty_field(&req.agent_id.0, "agent_id")?;
        validate_non_empty_field(&req.session_id.0, "session_id")?;
        validate_non_empty_field(&req.runtime_id.0, "runtime_id")?;
        validate_non_empty_field(&req.incarnation, "incarnation")?;
        validate_non_empty_field(&req.plugin_instance_id, "plugin_instance_id")?;
        if req.launch_generation == 0 {
            return Err(NexusError::Invalid(
                "launch_generation must be >= 1".to_string(),
            ));
        }
        if req.ownership_revision == 0 {
            return Err(NexusError::Invalid(
                "ownership_revision must be >= 1".to_string(),
            ));
        }
        if req.ttl_ms <= 0 {
            return Err(NexusError::Invalid("ttl_ms must be > 0".to_string()));
        }
        let expires_at_ms = now_ms
            .checked_add(req.ttl_ms)
            .ok_or_else(|| NexusError::Invalid("lease expiry overflow".to_string()))?;
        validate_proxy_route_token(&req.route_token)?;
        validate_proxy_v1_descriptor(PluginInterfaceVersion::V1, req.protocol, req.route_suffix)?;
        let token_sha256 = sha256_hex(req.route_token.as_bytes());

        let limits = self.limits;
        self.mutate_state_with_epoch_tx("reserve_proxy_binding", now_ms, |core_epoch, grants, ledger| {
            if core_epoch == 0 || req.core_epoch != core_epoch {
                return Err(NexusError::Conflict(format!(
                    "stale or uninitialized core_epoch {} (current durable core_epoch={core_epoch})",
                    req.core_epoch
                )));
            }
            let Some(grant) = grants.grants.iter().find(|g| g.grant_id == req.grant_id) else {
                return Err(NexusError::NotFound(format!(
                    "proxy grant {}",
                    req.grant_id
                )));
            };
            if !matches!(grant.status, ProxyGrantStatus::Active) {
                return Err(NexusError::Conflict(format!(
                    "proxy grant {} is revoked",
                    req.grant_id
                )));
            }
            if grant.manifest_digest != req.manifest_digest {
                return Err(NexusError::Conflict(format!(
                    "proxy grant {} manifest_digest mismatch",
                    req.grant_id
                )));
            }
            if !grant.protocols.contains(&req.protocol) {
                return Err(NexusError::Invalid(format!(
                    "proxy grant {} does not support protocol {}",
                    req.grant_id, req.protocol
                )));
            }
            if ledger.bindings.iter().any(|b| {
                b.binding_id == req.binding_id
                    || (b.runtime_id == req.runtime_id
                        && b.incarnation == req.incarnation
                        && b.launch_generation == req.launch_generation)
            }) {
                return Err(NexusError::Conflict(format!(
                    "proxy route binding {} or runtime generation already exists",
                    req.binding_id
                )));
            }
            if ledger.bindings.iter().any(|b| b.route_token_sha256 == token_sha256) {
                return Err(NexusError::Conflict(
                    "proxy route_token digest collision; fresh token required".to_string(),
                ));
            }
            if ledger.bindings.len() >= limits.max_bindings {
                return Err(NexusError::Conflict(format!(
                    "proxy route-binding ledger is at capacity ({}); refusing new admission",
                    limits.max_bindings
                )));
            }
            let binding = ProxyRouteBinding {
                binding_id: req.binding_id,
                grant_id: req.grant_id,
                manifest_digest: req.manifest_digest,
                agent_id: req.agent_id,
                session_id: req.session_id,
                runtime_id: req.runtime_id,
                incarnation: req.incarnation,
                launch_generation: req.launch_generation,
                protocol: req.protocol,
                route_suffix: req.route_suffix,
                route_token_sha256: token_sha256,
                route_token_path: req.route_token_path,
                reservation: ReservationState::Pending,
                control_claim: ControlClaim {
                    core_epoch: req.core_epoch,
                    plugin_instance_id: req.plugin_instance_id,
                    ownership_revision: req.ownership_revision,
                    acked: false,
                },
                lease: LeaseState {
                    issued_at_ms: now_ms,
                    expires_at_ms,
                    status: LeaseStatus::Active,
                },
                witness: FirstRequestWitnessState::Pending {
                    activity_started_at_ms: None,
                    deadline_ms: None,
                },
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
            };
            ledger.bindings.push(binding.clone());
            Ok(binding)
        })
        .await
    }

    /// Record plugin control acknowledgement for the current `ControlClaim`.
    pub async fn acknowledge_control_claim(
        &self,
        binding_id: &str,
        core_epoch: u64,
        plugin_instance_id: &str,
        ownership_revision: u64,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        self.mutate_state_with_epoch_tx(
            "ack_proxy_control_claim",
            now_ms,
            |durable_epoch, grants, ledger| {
                let binding = find_binding_mut(ledger, binding_id)?;
                ensure_grant_active(grants, binding)?;
                ensure_not_retired(binding)?;
                ensure_not_quarantined(binding)?;
                if durable_epoch == 0 || core_epoch != durable_epoch {
                    return Err(NexusError::Conflict(format!(
                        "control ack core_epoch {core_epoch} != durable core_epoch {durable_epoch}"
                    )));
                }
                if binding.control_claim.core_epoch != core_epoch
                    || binding.control_claim.plugin_instance_id != plugin_instance_id
                    || binding.control_claim.ownership_revision != ownership_revision
                {
                    return Err(NexusError::Conflict(format!(
                        "control ack claim mismatch for binding {binding_id}"
                    )));
                }
                binding.control_claim.acked = true;
                binding.updated_at_ms = now_ms;
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Attach concrete OS/runtime birth proof to a `Pending` reservation.
    pub async fn materialize_binding(
        &self,
        binding_id: &str,
        witness: NativeBirthWitness,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        witness.validate().map_err(NexusError::Invalid)?;
        self.mutate_state_tx("materialize_proxy_binding", now_ms, |grants, ledger| {
            let binding = find_binding_mut(ledger, binding_id)?;
            ensure_grant_active(grants, binding)?;
            match &binding.reservation {
                ReservationState::Pending => {}
                ReservationState::Materialized(_) => {
                    return Err(NexusError::Conflict(format!(
                        "binding {binding_id} is already materialized"
                    )));
                }
                ReservationState::TerminallyRetired { .. } => {
                    return Err(NexusError::Conflict(format!(
                        "binding {binding_id} is terminally retired and cannot materialize"
                    )));
                }
            }
            binding.reservation = ReservationState::Materialized(witness);
            binding.updated_at_ms = now_ms;
            Ok(binding.clone())
        })
        .await
    }

    /// Crash-recovery cleanup: terminally retire all orphan `Pending` reservations so they can
    /// never be activated or rebound after a daemon crash/restart.
    pub async fn recover_orphan_pending_reservations(
        &self,
        reason: &str,
        now_ms: i64,
    ) -> Result<Vec<String>, NexusError> {
        validate_non_empty_field(reason, "recovery reason")?;
        self.mutate_state_tx("recover_orphan_proxy_reservations", now_ms, |_, ledger| {
            let mut retired_ids = Vec::new();
            for binding in &mut ledger.bindings {
                if matches!(binding.reservation, ReservationState::Pending) {
                    retire_binding_in_place(binding, reason.to_string(), now_ms);
                    retired_ids.push(binding.binding_id.clone());
                }
            }
            Ok(retired_ids)
        })
        .await
    }

    /// Rebind an existing `Materialized` runtime across core restart or plugin restart.
    ///
    /// Strictly requires exact field-for-field [`NativeBirthWitness`] equality, active grant,
    /// current durable `coreEpoch`, monotonic `ownership_revision`, and non-retired/non-quarantined
    /// state. Preserves any already-proven `Verified` first-request witness and leaves `lease`
    /// untouched (`Verified` never implies `Active`).
    pub async fn rebind_binding(
        &self,
        req: RebindProxyBinding,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        validate_non_empty_field(&req.new_plugin_instance_id, "new_plugin_instance_id")?;
        req.expected_witness
            .validate()
            .map_err(NexusError::Invalid)?;

        self.mutate_state_with_epoch_tx(
            "rebind_proxy_binding",
            now_ms,
            |durable_epoch, grants, ledger| {
                let binding = find_binding_mut(ledger, &req.binding_id)?;
                if binding.grant_id != req.grant_id
                    || binding.manifest_digest != req.manifest_digest
                {
                    return Err(NexusError::Conflict(format!(
                        "rebind grant/manifest mismatch for binding {}",
                        req.binding_id
                    )));
                }
                ensure_grant_active(grants, binding)?;
                let existing_witness = match &binding.reservation {
                    ReservationState::Materialized(w) => w,
                    ReservationState::Pending => {
                        return Err(NexusError::Conflict(format!(
                            "cannot rebind unmaterialized pending reservation {}",
                            req.binding_id
                        )));
                    }
                    ReservationState::TerminallyRetired { .. } => {
                        return Err(NexusError::Conflict(format!(
                            "binding {} is terminally retired and can never be rebound",
                            req.binding_id
                        )));
                    }
                };
                match &binding.witness {
                    FirstRequestWitnessState::QuarantinedUnenforceable {
                        recoverable_attempt_timeout: false,
                        ..
                    } => {
                        return Err(NexusError::Conflict(format!(
                            "proxy binding {} is permanently quarantined as unenforceable",
                            req.binding_id
                        )));
                    }
                    FirstRequestWitnessState::Pending { .. }
                    | FirstRequestWitnessState::QuarantinedUnenforceable {
                        recoverable_attempt_timeout: true,
                        ..
                    }
                    | FirstRequestWitnessState::Verified { .. } => {}
                }
                if !existing_witness.matches_exact(&req.expected_witness) {
                    return Err(NexusError::Conflict(format!(
                        "physical NativeBirthWitness mismatch on rebind for binding {}",
                        req.binding_id
                    )));
                }
                if durable_epoch == 0 || req.new_core_epoch != durable_epoch {
                    return Err(NexusError::Conflict(format!(
                        "rebind core_epoch {} != durable core_epoch {durable_epoch}",
                        req.new_core_epoch
                    )));
                }
                if req.new_core_epoch < binding.control_claim.core_epoch {
                    return Err(NexusError::Conflict(format!(
                        "rebind core_epoch {} cannot regress behind {}",
                        req.new_core_epoch, binding.control_claim.core_epoch
                    )));
                }
                if req.new_ownership_revision <= binding.control_claim.ownership_revision {
                    return Err(NexusError::Conflict(format!(
                        "rebind ownership_revision {} must advance past {}",
                        req.new_ownership_revision, binding.control_claim.ownership_revision
                    )));
                }
                // Reset unverified/recoverable-timeout witness state so the new owner gets a fresh
                // witness attempt; preserve an already-Verified witness.
                if !matches!(binding.witness, FirstRequestWitnessState::Verified { .. }) {
                    binding.witness = FirstRequestWitnessState::Pending {
                        activity_started_at_ms: None,
                        deadline_ms: None,
                    };
                }
                binding.control_claim = ControlClaim {
                    core_epoch: req.new_core_epoch,
                    plugin_instance_id: req.new_plugin_instance_id,
                    ownership_revision: req.new_ownership_revision,
                    acked: false,
                };
                binding.updated_at_ms = now_ms;
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Suspend a binding's lease as expired (non-terminal; recoverable via rebind + renew),
    /// fenced by the captured [`ExpectedControlClaim`] and current durable `coreEpoch`.
    pub async fn suspend_expired_lease(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        self.mutate_state_with_epoch_tx(
            "suspend_expired_proxy_lease",
            now_ms,
            |durable_epoch, _, ledger| {
                let binding = find_binding_mut(ledger, binding_id)?;
                ensure_not_retired(binding)?;
                ensure_exact_claim(binding, expected_claim, durable_epoch)?;
                binding.lease.status = LeaseStatus::SuspendedExpired;
                binding.updated_at_ms = now_ms;
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Sweep and suspend any active leases whose `expires_at_ms <= now_ms`.
    pub async fn expire_leases_as_of(&self, now_ms: i64) -> Result<Vec<String>, NexusError> {
        self.mutate_state_tx("expire_proxy_leases", now_ms, |_, ledger| {
            let mut expired_ids = Vec::new();
            for binding in &mut ledger.bindings {
                if !matches!(
                    binding.reservation,
                    ReservationState::TerminallyRetired { .. }
                ) && binding.lease.status == LeaseStatus::Active
                    && now_ms >= binding.lease.expires_at_ms
                {
                    binding.lease.status = LeaseStatus::SuspendedExpired;
                    binding.updated_at_ms = now_ms;
                    expired_ids.push(binding.binding_id.clone());
                }
            }
            Ok(expired_ids)
        })
        .await
    }

    /// Renew (or reactivate from `SuspendedExpired`) a materialized binding's lease under the
    /// currently acknowledged `ControlClaim`.
    pub async fn renew_lease(
        &self,
        binding_id: &str,
        core_epoch: u64,
        plugin_instance_id: &str,
        ownership_revision: u64,
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        if ttl_ms <= 0 {
            return Err(NexusError::Invalid("ttl_ms must be > 0".to_string()));
        }
        let expires_at_ms = now_ms
            .checked_add(ttl_ms)
            .ok_or_else(|| NexusError::Invalid("lease expiry overflow".to_string()))?;

        self.mutate_state_with_epoch_tx(
            "renew_proxy_lease",
            now_ms,
            |durable_epoch, grants, ledger| {
                let binding = find_binding_mut(ledger, binding_id)?;
                ensure_grant_active(grants, binding)?;
                ensure_materialized(binding)?;
                ensure_not_quarantined(binding)?;
                if durable_epoch == 0 || core_epoch != durable_epoch {
                    return Err(NexusError::Conflict(format!(
                        "lease renew core_epoch {core_epoch} != durable core_epoch {durable_epoch}"
                    )));
                }
                if !binding.control_claim.acked
                    || binding.control_claim.core_epoch != core_epoch
                    || binding.control_claim.plugin_instance_id != plugin_instance_id
                    || binding.control_claim.ownership_revision != ownership_revision
                {
                    return Err(NexusError::Conflict(format!(
                        "lease renew requires matching acknowledged control claim for binding {binding_id}"
                    )));
                }
                binding.lease = LeaseState {
                    issued_at_ms: now_ms,
                    expires_at_ms,
                    status: LeaseStatus::Active,
                };
                binding.updated_at_ms = now_ms;
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Arm the bounded first-request witness deadline once model activity starts, fenced by the
    /// captured current [`ExpectedControlClaim`].
    pub async fn mark_first_request_activity_started(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        now_ms: i64,
        timeout_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        if timeout_ms <= 0 {
            return Err(NexusError::Invalid("timeout_ms must be > 0".to_string()));
        }
        let deadline = now_ms
            .checked_add(timeout_ms)
            .ok_or_else(|| NexusError::Invalid("witness deadline overflow".to_string()))?;
        self.mutate_state_with_epoch_tx(
            "mark_proxy_activity_started",
            now_ms,
            |durable_epoch, grants, ledger| {
                let binding = find_binding_mut(ledger, binding_id)?;
                ensure_grant_active(grants, binding)?;
                ensure_materialized(binding)?;
                ensure_not_quarantined(binding)?;
                ensure_exact_claim(binding, expected_claim, durable_epoch)?;
                ensure_current_acked_epoch(binding, durable_epoch)?;
                if let FirstRequestWitnessState::Pending {
                    activity_started_at_ms,
                    deadline_ms,
                } = &mut binding.witness
                {
                    if activity_started_at_ms.is_none() {
                        *activity_started_at_ms = Some(now_ms);
                        *deadline_ms = Some(deadline);
                        binding.updated_at_ms = now_ms;
                    }
                }
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Record a positive first-request witness observed and acknowledged through plugin control,
    /// fenced inside the SQLite write transaction by the captured [`ExpectedControlClaim`].
    pub async fn record_first_request_witness(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        observed_at_ms: i64,
        protocol: ProxyProtocol,
        operation_id: &str,
    ) -> Result<ProxyRouteBinding, NexusError> {
        validate_non_empty_field(operation_id, "operation_id")?;
        self.mutate_state_with_epoch_tx(
            "record_proxy_first_request_witness",
            observed_at_ms,
            |durable_epoch, grants, ledger| {
                let binding = find_binding_mut(ledger, binding_id)?;
                ensure_grant_active(grants, binding)?;
                ensure_materialized(binding)?;
                ensure_not_quarantined(binding)?;
                ensure_exact_claim(binding, expected_claim, durable_epoch)?;
                ensure_current_acked_epoch(binding, durable_epoch)?;
                if binding.protocol != protocol {
                    return Err(NexusError::Conflict(format!(
                        "first-request witness protocol {} does not match binding protocol {}",
                        protocol, binding.protocol
                    )));
                }
                match &binding.witness {
                    FirstRequestWitnessState::Pending {
                        deadline_ms: Some(deadline),
                        ..
                    } if observed_at_ms > *deadline => {
                        return Err(NexusError::Conflict(format!(
                            "first-request witness observed at {observed_at_ms} missed deadline {deadline}"
                        )));
                    }
                    FirstRequestWitnessState::Verified {
                        protocol: prev_proto,
                        operation_id: prev_op,
                        ..
                    } => {
                        if *prev_proto == protocol && prev_op == operation_id {
                            return Ok(binding.clone());
                        }
                        return Err(NexusError::Conflict(format!(
                            "first-request witness already verified for binding {binding_id}"
                        )));
                    }
                    FirstRequestWitnessState::Pending { .. } => {}
                    FirstRequestWitnessState::QuarantinedUnenforceable { .. } => unreachable!(),
                }
                binding.witness = FirstRequestWitnessState::Verified {
                    observed_at_ms,
                    protocol,
                    operation_id: operation_id.to_string(),
                };
                binding.updated_at_ms = observed_at_ms;
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Quarantine a binding whose first-request proof failed or timed out, fenced inside the
    /// SQLite write transaction by the captured [`ExpectedControlClaim`] and current durable
    /// `coreEpoch`.
    pub async fn quarantine_unenforceable(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        reason: &str,
        now_ms: i64,
        recoverable_attempt_timeout: bool,
    ) -> Result<ProxyRouteBinding, NexusError> {
        validate_non_empty_field(reason, "quarantine reason")?;
        self.mutate_state_with_epoch_tx(
            "quarantine_proxy_binding",
            now_ms,
            |durable_epoch, _, ledger| {
                let binding = find_binding_mut(ledger, binding_id)?;
                ensure_not_retired(binding)?;
                ensure_exact_claim(binding, expected_claim, durable_epoch)?;
                binding.witness = FirstRequestWitnessState::QuarantinedUnenforceable {
                    reason: reason.to_string(),
                    quarantined_at_ms: now_ms,
                    recoverable_attempt_timeout,
                };
                binding.updated_at_ms = now_ms;
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Atomically quarantine `binding_id` (fenced by `expected_claim` and current durable
    /// `coreEpoch`) and cancel all pending harness prompt/steer intents targeting that binding's
    /// `(agent_id, session_id)` inside the same identity write transaction.
    pub async fn quarantine_unenforceable_and_cancel_intents(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        reason: &str,
        now_ms: i64,
        recoverable_attempt_timeout: bool,
    ) -> Result<(ProxyRouteBinding, u64), NexusError> {
        validate_non_empty_field(reason, "quarantine reason")?;
        let txn = self
            .store
            .begin_identity_write_txn("quarantine_proxy_binding_and_cancel_intents")
            .await?;
        let res: Result<(ProxyRouteBinding, u64), NexusError> = async {
            let durable_epoch = current_core_epoch_in_txn(&txn).await?;
            let mut ledger: ProxyBindingLedger = load_json_in_txn(&txn, PROXY_BINDINGS_STATE_KEY)
                .await?
                .unwrap_or_default();
            let updated_binding = {
                let binding = find_binding_mut(&mut ledger, binding_id)?;
                ensure_not_retired(binding)?;
                ensure_exact_claim(binding, expected_claim, durable_epoch)?;
                binding.witness = FirstRequestWitnessState::QuarantinedUnenforceable {
                    reason: reason.to_string(),
                    quarantined_at_ms: now_ms,
                    recoverable_attempt_timeout,
                };
                binding.updated_at_ms = now_ms;
                binding.clone()
            };
            write_json_in_txn(&txn, PROXY_BINDINGS_STATE_KEY, &ledger, now_ms).await?;
            let cancelled = CommandIntents::new(self.store)
                .cancel_pending_harness_intents_for_target_in_txn(
                    &txn,
                    &updated_binding.agent_id.0,
                    &updated_binding.session_id.0,
                    now_ms,
                )
                .await?;
            Ok((updated_binding, cancelled))
        }
        .await;
        match res {
            Ok((binding, cancelled)) => {
                txn.commit().await?;
                if cancelled > 0 {
                    self.store.events().command_intent_completed().signal();
                }
                Ok((binding, cancelled))
            }
            Err(err) => {
                let _ = txn.rollback(&err).await;
                Err(err)
            }
        }
    }

    /// Quarantine any active pending-witness bindings whose 15-second witness deadline elapsed.
    pub async fn sweep_expired_witness_deadlines(
        &self,
        now_ms: i64,
    ) -> Result<Vec<String>, NexusError> {
        self.mutate_state_tx("sweep_proxy_witness_deadlines", now_ms, |_, ledger| {
            let mut quarantined = Vec::new();
            for binding in &mut ledger.bindings {
                if matches!(
                    binding.reservation,
                    ReservationState::TerminallyRetired { .. }
                ) {
                    continue;
                }
                if let FirstRequestWitnessState::Pending {
                    deadline_ms: Some(deadline),
                    ..
                } = binding.witness
                {
                    if now_ms > deadline {
                        binding.witness = FirstRequestWitnessState::QuarantinedUnenforceable {
                            reason: "first-request route witness deadline expired".to_string(),
                            quarantined_at_ms: now_ms,
                            recoverable_attempt_timeout: true,
                        };
                        binding.updated_at_ms = now_ms;
                        quarantined.push(binding.binding_id.clone());
                    }
                }
            }
            Ok(quarantined)
        })
        .await
    }

    /// Terminally retire a binding (runtime exit, stop, or replacement), fenced inside the SQLite
    /// write transaction by the captured [`ExpectedControlClaim`] and current durable `coreEpoch`.
    /// Once retired, a binding can NEVER be materialized, rebound, or renewed.
    pub async fn retire_binding(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        reason: &str,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, NexusError> {
        validate_non_empty_field(reason, "retire reason")?;
        self.mutate_state_with_epoch_tx(
            "retire_proxy_binding",
            now_ms,
            |durable_epoch, _, ledger| {
                let binding = find_binding_mut(ledger, binding_id)?;
                ensure_exact_claim(binding, expected_claim, durable_epoch)?;
                if !matches!(
                    binding.reservation,
                    ReservationState::TerminallyRetired { .. }
                ) {
                    retire_binding_in_place(binding, reason.to_string(), now_ms);
                }
                Ok(binding.clone())
            },
        )
        .await
    }

    /// Explicitly prune only `TerminallyRetired` records older than `retired_before_ms`.
    /// Never evicts `Pending`, `Materialized`, or unexpired fences.
    pub async fn prune_terminally_retired_before(
        &self,
        retired_before_ms: i64,
        now_ms: i64,
    ) -> Result<usize, NexusError> {
        self.mutate_state_tx("prune_retired_proxy_bindings", now_ms, |_, ledger| {
            let before = ledger.bindings.len();
            ledger.bindings.retain(|b| match &b.reservation {
                ReservationState::TerminallyRetired { retired_at_ms, .. } => {
                    *retired_at_ms > retired_before_ms
                }
                ReservationState::Pending | ReservationState::Materialized(_) => true,
            });
            Ok(before - ledger.bindings.len())
        })
        .await
    }

    pub async fn get_binding(
        &self,
        binding_id: &str,
    ) -> Result<Option<ProxyRouteBinding>, NexusError> {
        let ledger: ProxyBindingLedger = self.read_key(PROXY_BINDINGS_STATE_KEY).await?;
        Ok(ledger
            .bindings
            .into_iter()
            .find(|b| b.binding_id == binding_id))
    }

    pub async fn list_bindings(&self) -> Result<Vec<ProxyRouteBinding>, NexusError> {
        let ledger: ProxyBindingLedger = self.read_key(PROXY_BINDINGS_STATE_KEY).await?;
        Ok(ledger.bindings)
    }

    /// Evaluate admission for `binding_id` against durable `coreEpoch`, grant, reservation,
    /// witness, control claim, and lease state.
    pub async fn check_binding_admission(
        &self,
        binding_id: &str,
        now_ms: i64,
    ) -> Result<Result<ProxyAdmissionStatus, ProxyErrorCode>, NexusError> {
        let core_epoch = crate::repos::DaemonState::new(self.store)
            .current_core_epoch()
            .await?;
        let grants: ProxyGrantRegistry = self.read_key(PROXY_GRANTS_STATE_KEY).await?;
        let ledger: ProxyBindingLedger = self.read_key(PROXY_BINDINGS_STATE_KEY).await?;
        let Some(binding) = ledger.bindings.iter().find(|b| b.binding_id == binding_id) else {
            return Ok(Err(ProxyErrorCode::ProxyUnavailable));
        };
        let Some(grant) = grants
            .grants
            .iter()
            .find(|g| g.grant_id == binding.grant_id)
        else {
            return Ok(Err(ProxyErrorCode::ProxyRouteUnenforceable));
        };
        Ok(binding.check_admission(grant, core_epoch, now_ms))
    }

    /// Coherently verify inside ONE SQLite transaction that `binding_id` still belongs to
    /// `expected_claim`, has an active matching grant, matches durable `coreEpoch`, has a valid
    /// lease at `now_ms()` sampled inside the transaction after coherent reads, and currently holds
    /// a `Verified` first-request witness.
    pub async fn verify_coherent_retained_witness_admission(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        now_ms: impl Fn() -> i64 + Send + Sync,
    ) -> Result<Result<ProxyRouteBinding, ProxyErrorCode>, NexusError> {
        let txn = self
            .store
            .begin_identity_write_txn("verify_coherent_retained_proxy_admission")
            .await?;
        let res: Result<Result<ProxyRouteBinding, ProxyErrorCode>, NexusError> = async {
            let core_epoch = current_core_epoch_in_txn(&txn).await?;
            let grants: ProxyGrantRegistry = load_json_in_txn(&txn, PROXY_GRANTS_STATE_KEY)
                .await?
                .unwrap_or_default();
            let ledger: ProxyBindingLedger = load_json_in_txn(&txn, PROXY_BINDINGS_STATE_KEY)
                .await?
                .unwrap_or_default();
            let Some(binding) = ledger.bindings.iter().find(|b| b.binding_id == binding_id) else {
                return Ok(Err(ProxyErrorCode::ProxyUnavailable));
            };
            if binding.control_claim_fence() != *expected_claim {
                return Ok(Err(ProxyErrorCode::ProxyUnavailable));
            }
            let Some(grant) = grants
                .grants
                .iter()
                .find(|g| g.grant_id == binding.grant_id)
            else {
                return Ok(Err(ProxyErrorCode::ProxyRouteUnenforceable));
            };
            let checked_now_ms = now_ms();
            match binding.check_admission(grant, core_epoch, checked_now_ms) {
                Ok(status) if status.witness_verified => Ok(Ok(binding.clone())),
                Ok(_) => Ok(Err(ProxyErrorCode::ProxyUnavailable)),
                Err(code) => Ok(Err(code)),
            }
        }
        .await;
        match res {
            Ok(outcome) => {
                txn.commit().await?;
                Ok(outcome)
            }
            Err(err) => {
                let _ = txn.rollback(&err).await;
                Err(err)
            }
        }
    }

    async fn read_key<T: serde::de::DeserializeOwned + Default>(
        &self,
        key: &str,
    ) -> Result<T, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT value FROM daemon_state WHERE key = ?1",
                params![key],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => {
                let raw = get_text(&row, 0)?;
                decode_json(key, &raw)
            }
            None => Ok(T::default()),
        }
    }

    async fn mutate_state_tx<F, R>(
        &self,
        label: &str,
        now_ms: i64,
        mutate: F,
    ) -> Result<R, NexusError>
    where
        F: FnOnce(&mut ProxyGrantRegistry, &mut ProxyBindingLedger) -> Result<R, NexusError>,
    {
        self.mutate_state_with_epoch_tx(label, now_ms, |_, grants, ledger| mutate(grants, ledger))
            .await
    }

    async fn mutate_state_with_epoch_tx<F, R>(
        &self,
        label: &str,
        now_ms: i64,
        mutate: F,
    ) -> Result<R, NexusError>
    where
        F: FnOnce(u64, &mut ProxyGrantRegistry, &mut ProxyBindingLedger) -> Result<R, NexusError>,
    {
        let txn = self.store.begin_identity_write_txn(label).await?;
        let res: Result<R, NexusError> = async {
            let core_epoch = current_core_epoch_in_txn(&txn).await?;
            let mut grants: ProxyGrantRegistry = load_json_in_txn(&txn, PROXY_GRANTS_STATE_KEY)
                .await?
                .unwrap_or_default();
            let mut ledger: ProxyBindingLedger = load_json_in_txn(&txn, PROXY_BINDINGS_STATE_KEY)
                .await?
                .unwrap_or_default();
            let (before_grants, before_ledger) = (grants.clone(), ledger.clone());
            let out = mutate(core_epoch, &mut grants, &mut ledger)?;
            if grants != before_grants {
                write_json_in_txn(&txn, PROXY_GRANTS_STATE_KEY, &grants, now_ms).await?;
            }
            if ledger != before_ledger {
                write_json_in_txn(&txn, PROXY_BINDINGS_STATE_KEY, &ledger, now_ms).await?;
            }
            Ok(out)
        }
        .await;
        match res {
            Ok(out) => {
                txn.commit().await?;
                Ok(out)
            }
            Err(err) => {
                let _ = txn.rollback(&err).await;
                Err(err)
            }
        }
    }
}

async fn load_json_in_txn<T: serde::de::DeserializeOwned>(
    txn: &WriteTxn,
    key: &str,
) -> Result<Option<T>, NexusError> {
    get_raw_in_txn(txn, key)
        .await?
        .map(|raw| decode_json(key, &raw))
        .transpose()
}

fn find_binding_mut<'b>(
    ledger: &'b mut ProxyBindingLedger,
    binding_id: &str,
) -> Result<&'b mut ProxyRouteBinding, NexusError> {
    ledger
        .bindings
        .iter_mut()
        .find(|b| b.binding_id == binding_id)
        .ok_or_else(|| NexusError::NotFound(format!("proxy route binding {binding_id}")))
}

fn ensure_grant_active(
    grants: &ProxyGrantRegistry,
    binding: &ProxyRouteBinding,
) -> Result<(), NexusError> {
    let Some(grant) = grants
        .grants
        .iter()
        .find(|g| g.grant_id == binding.grant_id)
    else {
        return Err(NexusError::Conflict(format!(
            "proxy grant {} missing for binding {}",
            binding.grant_id, binding.binding_id
        )));
    };
    if !matches!(grant.status, ProxyGrantStatus::Active)
        || grant.manifest_digest != binding.manifest_digest
    {
        return Err(NexusError::Conflict(format!(
            "proxy grant {} is no longer active for binding {}",
            binding.grant_id, binding.binding_id
        )));
    }
    Ok(())
}

fn ensure_materialized(binding: &ProxyRouteBinding) -> Result<(), NexusError> {
    match &binding.reservation {
        ReservationState::Materialized(_) => Ok(()),
        ReservationState::Pending => Err(NexusError::Conflict(format!(
            "proxy binding {} is still pending materialization",
            binding.binding_id
        ))),
        ReservationState::TerminallyRetired { .. } => Err(NexusError::Conflict(format!(
            "proxy binding {} is terminally retired",
            binding.binding_id
        ))),
    }
}

fn ensure_not_retired(binding: &ProxyRouteBinding) -> Result<(), NexusError> {
    if matches!(
        binding.reservation,
        ReservationState::TerminallyRetired { .. }
    ) {
        return Err(NexusError::Conflict(format!(
            "proxy binding {} is terminally retired",
            binding.binding_id
        )));
    }
    Ok(())
}

fn ensure_not_quarantined(binding: &ProxyRouteBinding) -> Result<(), NexusError> {
    if matches!(
        binding.witness,
        FirstRequestWitnessState::QuarantinedUnenforceable { .. }
    ) {
        return Err(NexusError::Conflict(format!(
            "proxy binding {} is quarantined as unenforceable",
            binding.binding_id
        )));
    }
    Ok(())
}

fn ensure_exact_claim(
    binding: &ProxyRouteBinding,
    expected: &ExpectedControlClaim,
    durable_epoch: u64,
) -> Result<(), NexusError> {
    if durable_epoch == 0 || expected.core_epoch != durable_epoch {
        return Err(NexusError::Conflict(format!(
            "stale or uninitialized proxy core_epoch {} for binding {} (durable core_epoch={durable_epoch})",
            expected.core_epoch, binding.binding_id
        )));
    }
    if binding.grant_id != expected.grant_id
        || binding.manifest_digest != expected.manifest_digest
        || binding.control_claim.core_epoch != expected.core_epoch
        || binding.control_claim.plugin_instance_id != expected.plugin_instance_id
        || binding.control_claim.ownership_revision != expected.ownership_revision
    {
        return Err(NexusError::Conflict(format!(
            "stale proxy control claim for binding {} (expected grant={}, epoch={}, instance={}, rev={}; current grant={}, epoch={}, instance={}, rev={})",
            binding.binding_id,
            expected.grant_id,
            expected.core_epoch,
            expected.plugin_instance_id,
            expected.ownership_revision,
            binding.grant_id,
            binding.control_claim.core_epoch,
            binding.control_claim.plugin_instance_id,
            binding.control_claim.ownership_revision,
        )));
    }
    Ok(())
}

fn ensure_current_acked_epoch(
    binding: &ProxyRouteBinding,
    durable_epoch: u64,
) -> Result<(), NexusError> {
    if durable_epoch == 0
        || binding.control_claim.core_epoch != durable_epoch
        || !binding.control_claim.acked
    {
        return Err(NexusError::Conflict(format!(
            "proxy binding {} lacks acknowledged current-epoch control claim (durable_epoch={}, claim_epoch={}, acked={})",
            binding.binding_id,
            durable_epoch,
            binding.control_claim.core_epoch,
            binding.control_claim.acked,
        )));
    }
    Ok(())
}

fn retire_binding_in_place(binding: &mut ProxyRouteBinding, reason: String, now_ms: i64) {
    binding.reservation = ReservationState::TerminallyRetired {
        reason,
        retired_at_ms: now_ms,
    };
    binding.control_claim.acked = false;
    binding.lease.status = LeaseStatus::SuspendedExpired;
    binding.updated_at_ms = now_ms;
}

fn validate_non_empty_field(value: &str, label: &str) -> Result<(), NexusError> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(NexusError::Invalid(format!(
            "{label} must be non-empty and free of control characters"
        )));
    }
    Ok(())
}
