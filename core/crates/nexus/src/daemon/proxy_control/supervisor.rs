//! Lease, witness, and turn-boundary supervisor for Nexus Proxy Control v1 (T-1010 Slice 2).
//!
//! Coordinates pre-spawn `launch` reservation + `IssuedProxyRouteGuard` RAII cleanup,
//! 15s renewal of 60s leases, immediate admission suspension on `instanceId` mismatch or expiry,
//! strict `NativeBirthWitness` same-token `rebind` across restarts, `witness.next` + explicit
//! `witness.ack` before first forward (with 15s quarantine on absence/mismatch), and
//! `emit_turn_boundary`.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_common::{
    compose_proxy_route_url, new_proxy_opaque_id, new_proxy_route_token, sha256_hex, NexusError,
    RedactedProxyUrl,
};
use nexus_contracts::{
    AgentId, NativeBirthWitness, ProxyControlRefusalCode, ProxyErrorCode, ProxyHarness,
    ProxyTurnBoundaryEvent, SessionId,
};
use nexus_store::repos::proxy_state::{
    ExpectedControlClaim, FirstRequestWitnessState, LeaseStatus, ProxyGrantStatus,
    ProxyRouteBinding, ProxyState, RebindProxyBinding, ReservationState, ReserveProxyBinding,
    DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS, DEFAULT_PROXY_LEASE_TTL_MS,
};
use nexus_store::repos::DaemonState;
use nexus_store::Store;
use tokio_util::sync::CancellationToken;

use super::client::{
    system_clock_ms, ControlClient, ControlClientError, ControlClientErrorKind, ControlClock,
};
use super::hmac_v1::{
    is_valid_digest, is_valid_identifier, is_valid_opaque_id, ControlBinding, ControlRetireReason,
    LaunchRequest, RebindRequest, RenewRequest, RetireRequest, TurnBoundaryAck,
    TurnBoundaryRequest, WitnessAckRequest, WitnessNextRequest, MAX_SAFE_INTEGER,
};

/// Default Control v1 lease lifetime (60 seconds).
pub const DEFAULT_LEASE_TTL_MS: i64 = DEFAULT_PROXY_LEASE_TTL_MS;

/// Default Control v1 lease renewal cadence (15 seconds).
pub const DEFAULT_LEASE_RENEWAL_INTERVAL_MS: u64 = 15_000;

/// Default first-request witness deadline after model activity starts (15 seconds).
pub const DEFAULT_WITNESS_DEADLINE_MS: i64 = DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS;

/// Default long-poll wait slice for `witness.next` (<= 5,000 ms schema limit).
pub const DEFAULT_WITNESS_POLL_WAIT_MS: u64 = 5_000;

/// Default control RPC timeout (3 seconds).
pub const DEFAULT_CONTROL_REQUEST_TIMEOUT_MS: u64 = 3_000;

/// Configuration for [`ProxySupervisor`].
#[derive(Clone)]
pub struct ProxySupervisorConfig {
    pub lease_ttl_ms: i64,
    pub renewal_interval_ms: u64,
    pub witness_deadline_ms: i64,
    pub witness_poll_wait_ms: u64,
    pub clock: Option<ControlClock>,
}

impl Default for ProxySupervisorConfig {
    fn default() -> Self {
        Self {
            lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
            renewal_interval_ms: DEFAULT_LEASE_RENEWAL_INTERVAL_MS,
            witness_deadline_ms: DEFAULT_WITNESS_DEADLINE_MS,
            witness_poll_wait_ms: DEFAULT_WITNESS_POLL_WAIT_MS,
            clock: None,
        }
    }
}

impl fmt::Debug for ProxySupervisorConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxySupervisorConfig")
            .field("lease_ttl_ms", &self.lease_ttl_ms)
            .field("renewal_interval_ms", &self.renewal_interval_ms)
            .field("witness_deadline_ms", &self.witness_deadline_ms)
            .field("witness_poll_wait_ms", &self.witness_poll_wait_ms)
            .finish()
    }
}

/// Typed error returned by [`ProxySupervisor`] operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxySupervisorError {
    pub code: ProxyErrorCode,
    pub detail: String,
    pub control_refusal: Option<ProxyControlRefusalCode>,
}

impl ProxySupervisorError {
    pub fn new(code: ProxyErrorCode, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
            control_refusal: None,
        }
    }

    pub fn unavailable(detail: impl Into<String>) -> Self {
        Self::new(ProxyErrorCode::ProxyUnavailable, detail)
    }

    pub fn unenforceable(detail: impl Into<String>) -> Self {
        Self::new(ProxyErrorCode::ProxyRouteUnenforceable, detail)
    }

    pub fn expired(detail: impl Into<String>) -> Self {
        Self::new(ProxyErrorCode::ProxyRouteExpired, detail)
    }
}

impl fmt::Display for ProxySupervisorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.detail)
    }
}

impl std::error::Error for ProxySupervisorError {}

impl From<ControlClientError> for ProxySupervisorError {
    fn from(err: ControlClientError) -> Self {
        let control_refusal = match &err.kind {
            ControlClientErrorKind::Codec(c) | ControlClientErrorKind::Refusal { code: c, .. } => {
                Some(*c)
            }
            _ => None,
        };
        Self {
            code: err.to_proxy_error_code(),
            detail: err.detail,
            control_refusal,
        }
    }
}

impl From<NexusError> for ProxySupervisorError {
    fn from(err: NexusError) -> Self {
        match err {
            NexusError::Conflict(msg) => Self::unenforceable(msg),
            other => Self::unavailable(other.to_string()),
        }
    }
}

/// Parameters for reserving and launching a pre-spawn proxy route binding.
#[derive(Clone)]
pub struct LaunchProxyRouteParams {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub runtime_id: SessionId,
    pub incarnation: u64,
    pub launch_generation: u64,
    pub harness: ProxyHarness,
    pub ownership_revision: Option<u64>,
    pub binding_id: Option<String>,
    pub route_token: Option<String>,
    pub route_token_path: Option<String>,
}

impl fmt::Debug for LaunchProxyRouteParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LaunchProxyRouteParams")
            .field("agent_id", &self.agent_id)
            .field("session_id", &self.session_id)
            .field("runtime_id", &self.runtime_id)
            .field("incarnation", &self.incarnation)
            .field("launch_generation", &self.launch_generation)
            .field("harness", &self.harness)
            .field("ownership_revision", &self.ownership_revision)
            .field("binding_id", &self.binding_id)
            .field(
                "route_token",
                &self.route_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("route_token_path", &self.route_token_path)
            .finish()
    }
}

/// Parameters for rebinding an existing materialized runtime across core or plugin restart.
#[derive(Clone)]
pub struct RebindProxyRouteParams {
    pub binding_id: String,
    pub observed_witness: NativeBirthWitness,
    pub route_token: String,
    pub incarnation: u64,
    pub harness: ProxyHarness,
}

impl fmt::Debug for RebindProxyRouteParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RebindProxyRouteParams")
            .field("binding_id", &self.binding_id)
            .field("observed_witness", &self.observed_witness)
            .field("route_token", &"[REDACTED]")
            .field("incarnation", &self.incarnation)
            .field("harness", &self.harness)
            .finish()
    }
}

/// Output of [`ProxySupervisor::prepare_and_launch`] before native runtime spawn commits.
pub struct PreparedProxyLaunch {
    pub binding: ProxyRouteBinding,
    pub route_url: RedactedProxyUrl,
    pub route_token: String,
    pub guard: IssuedProxyRouteGuard,
}

impl fmt::Debug for PreparedProxyLaunch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedProxyLaunch")
            .field("binding_id", &self.binding.binding_id)
            .field("route_url", &self.route_url)
            .field("route_token", &"[REDACTED]")
            .field("guard", &self.guard)
            .finish()
    }
}

/// RAII guard that terminally retires a pre-spawn proxy route reservation if dropped before
/// [`ProxySupervisor::commit_materialized_binding`] disarms it.
pub struct IssuedProxyRouteGuard {
    store: Arc<Store>,
    client: Arc<ControlClient>,
    binding_id: Option<String>,
    expected_claim: ExpectedControlClaim,
    clock: ControlClock,
}

impl fmt::Debug for IssuedProxyRouteGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IssuedProxyRouteGuard")
            .field("armed", &self.binding_id.is_some())
            .field("binding_id", &self.binding_id)
            .field(
                "ownership_revision",
                &self.expected_claim.ownership_revision,
            )
            .finish()
    }
}

impl IssuedProxyRouteGuard {
    pub fn arm(
        store: Arc<Store>,
        client: Arc<ControlClient>,
        binding_id: String,
        expected_claim: ExpectedControlClaim,
        clock: ControlClock,
    ) -> Self {
        Self {
            store,
            client,
            binding_id: Some(binding_id),
            expected_claim,
            clock,
        }
    }

    pub fn disarm(&mut self) {
        self.binding_id = None;
    }

    pub fn is_armed(&self) -> bool {
        self.binding_id.is_some()
    }

    pub fn binding_id(&self) -> Option<&str> {
        self.binding_id.as_deref()
    }

    /// Deterministically retire the guarded binding now and disarm the guard so `Drop` will not
    /// issue a duplicate retirement.
    pub async fn retire_now(&mut self, reason: ControlRetireReason) {
        let Some(binding_id) = self.binding_id.take() else {
            return;
        };
        let now_ms = i64::try_from((self.clock)()).unwrap_or(i64::MAX);
        let _ = self
            .client
            .retire(&RetireRequest {
                binding_id: binding_id.clone(),
                ownership_revision: self.expected_claim.ownership_revision,
                reason,
            })
            .await;
        let _ = ProxyState::new(&self.store)
            .retire_binding(&binding_id, &self.expected_claim, reason.as_str(), now_ms)
            .await;
    }
}

impl Drop for IssuedProxyRouteGuard {
    fn drop(&mut self) {
        let Some(binding_id) = self.binding_id.take() else {
            return;
        };
        let store = self.store.clone();
        let client = self.client.clone();
        let expected_claim = self.expected_claim.clone();
        let clock = self.clock.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let now_ms = i64::try_from((clock)()).unwrap_or(i64::MAX);
                let _ = client
                    .retire(&RetireRequest {
                        binding_id: binding_id.clone(),
                        ownership_revision: expected_claim.ownership_revision,
                        reason: ControlRetireReason::Crash,
                    })
                    .await;
                let _ = ProxyState::new(&store)
                    .retire_binding(
                        &binding_id,
                        &expected_claim,
                        ControlRetireReason::Crash.as_str(),
                        now_ms,
                    )
                    .await;
            });
        } else {
            tracing::warn!(
                binding_id = %binding_id,
                "IssuedProxyRouteGuard dropped without an active Tokio runtime; reservation could not be retired asynchronously"
            );
        }
    }
}

/// Deterministic SHA-256 digest of a validated [`NativeBirthWitness`] tuple (`^[0-9a-f]{64}$`).
pub fn native_birth_witness_digest(
    witness: &NativeBirthWitness,
) -> Result<String, ProxySupervisorError> {
    witness
        .validate()
        .map_err(ProxySupervisorError::unenforceable)?;
    let encoded = serde_json::to_vec(witness).map_err(|err| {
        ProxySupervisorError::unavailable(format!("serialize birth witness: {err}"))
    })?;
    Ok(sha256_hex(&encoded))
}

/// Orchestrates Control v1 lease, witness, rebind, and turn-boundary obligations on top of
/// durable [`ProxyState`] and [`CommandIntents`].
pub struct ProxySupervisor {
    store: Arc<Store>,
    config: ProxySupervisorConfig,
    clock: ControlClock,
    staged_edit_intents: Mutex<HashMap<String, Vec<String>>>,
}

impl ProxySupervisor {
    pub fn new(store: Arc<Store>, config: ProxySupervisorConfig) -> Self {
        let clock = config
            .clock
            .clone()
            .unwrap_or_else(|| Arc::new(system_clock_ms));
        Self {
            store,
            config,
            clock,
            staged_edit_intents: Mutex::new(HashMap::new()),
        }
    }

    pub fn config(&self) -> &ProxySupervisorConfig {
        &self.config
    }

    pub fn now_i64(&self) -> i64 {
        i64::try_from((self.clock)()).unwrap_or(i64::MAX)
    }

    /// Stage an unapplied edit intent ID against `binding_id` so witness quarantine cancels it.
    pub fn stage_unapplied_edit_intent(&self, binding_id: &str, intent_id: impl Into<String>) {
        self.staged_edit_intents
            .lock()
            .expect("staged_edit_intents mutex")
            .entry(binding_id.to_string())
            .or_default()
            .push(intent_id.into());
    }

    /// Return remaining staged (unapplied) edit intent IDs for `binding_id`.
    pub fn staged_unapplied_edit_intents(&self, binding_id: &str) -> Vec<String> {
        self.staged_edit_intents
            .lock()
            .expect("staged_edit_intents mutex")
            .get(binding_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Pre-spawn reservation + authenticated `health` + `launch` with strict launch-ack descriptor
    /// verification before returning an armed [`IssuedProxyRouteGuard`].
    pub async fn prepare_and_launch(
        &self,
        client: &Arc<ControlClient>,
        params: LaunchProxyRouteParams,
    ) -> Result<PreparedProxyLaunch, ProxySupervisorError> {
        let binding_id = params.binding_id.unwrap_or_else(new_proxy_opaque_id);
        let route_token = params.route_token.unwrap_or_else(new_proxy_route_token);
        let ownership_revision = params.ownership_revision.unwrap_or(1);

        if !is_valid_opaque_id(&binding_id) {
            return Err(ProxySupervisorError::unenforceable(
                "binding_id must be a 32-char lowercase hex opaqueId",
            ));
        }
        if !is_valid_digest(&route_token) {
            return Err(ProxySupervisorError::unenforceable(
                "route_token must be a 64-char lowercase hex digest",
            ));
        }
        if params.incarnation == 0 || params.incarnation > MAX_SAFE_INTEGER {
            return Err(ProxySupervisorError::unenforceable(
                "incarnation must be in 1..=9007199254740991",
            ));
        }
        if params.launch_generation == 0 || params.launch_generation > MAX_SAFE_INTEGER {
            return Err(ProxySupervisorError::unenforceable(
                "launch_generation must be in 1..=9007199254740991",
            ));
        }
        if !is_valid_identifier(&params.agent_id.0)
            || !is_valid_identifier(&params.session_id.0)
            || !is_valid_identifier(&params.runtime_id.0)
        {
            return Err(ProxySupervisorError::unenforceable(
                "agent_id, session_id, and runtime_id must be valid bounded identifiers",
            ));
        }

        let core_epoch = DaemonState::new(&self.store).current_core_epoch().await?;
        if core_epoch == 0 || core_epoch != client.core_epoch() {
            return Err(ProxySupervisorError::unavailable(format!(
                "durable core_epoch {core_epoch} does not match control client core_epoch {}",
                client.core_epoch()
            )));
        }

        let proxy_state = ProxyState::new(&self.store);
        let grant = proxy_state
            .get_grant(client.grant_id())
            .await?
            .ok_or_else(|| {
                ProxySupervisorError::unenforceable(format!(
                    "proxy grant {} not found",
                    client.grant_id()
                ))
            })?;
        if !matches!(grant.status, ProxyGrantStatus::Active) {
            return Err(ProxySupervisorError::unenforceable(format!(
                "proxy grant {} is revoked",
                client.grant_id()
            )));
        }
        if grant.manifest_digest != client.manifest_digest() {
            return Err(ProxySupervisorError::unenforceable(
                "grant manifest_digest mismatch",
            ));
        }

        let protocol = params.harness.protocol();
        let route_suffix = params.harness.route_suffix();
        if !grant.protocols.contains(&protocol) {
            return Err(ProxySupervisorError::unenforceable(format!(
                "grant {} does not authorize protocol {}",
                grant.grant_id, protocol
            )));
        }

        let health = if client.expected_instance_id().is_none() {
            client.health_discover().await?
        } else {
            client.health().await?
        };
        if !health.protocols.contains(&protocol) {
            return Err(ProxySupervisorError::unenforceable(format!(
                "plugin instance {} does not advertise protocol {}",
                health.instance_id, protocol
            )));
        }

        let route_url = compose_proxy_route_url(&grant.model_listener, &route_token, route_suffix)?;
        let now_ms = self.now_i64();

        let reserved = proxy_state
            .reserve_binding(
                ReserveProxyBinding {
                    binding_id: binding_id.clone(),
                    grant_id: grant.grant_id.clone(),
                    manifest_digest: grant.manifest_digest.clone(),
                    agent_id: params.agent_id.clone(),
                    session_id: params.session_id.clone(),
                    runtime_id: params.runtime_id.clone(),
                    incarnation: params.incarnation.to_string(),
                    launch_generation: params.launch_generation,
                    protocol,
                    route_suffix,
                    route_token: route_token.clone(),
                    route_token_path: params.route_token_path,
                    core_epoch,
                    plugin_instance_id: health.instance_id.clone(),
                    ownership_revision,
                    ttl_ms: self.config.lease_ttl_ms,
                },
                now_ms,
            )
            .await?;

        let mut guard = IssuedProxyRouteGuard::arm(
            self.store.clone(),
            client.clone(),
            binding_id.clone(),
            reserved.control_claim_fence(),
            self.clock.clone(),
        );

        let launch_req = LaunchRequest {
            binding: ControlBinding {
                binding_id: binding_id.clone(),
                agent_id: params.agent_id.0,
                session_id: params.session_id.0,
                runtime_id: params.runtime_id.0,
                incarnation: params.incarnation,
                launch_generation: params.launch_generation,
                harness: params.harness,
            },
            route_token: route_token.clone(),
            ownership_revision,
            lease_expires_at_ms: u64::try_from(reserved.lease.expires_at_ms).unwrap_or(0),
            native_instance_digest: None,
            protocol,
            route_suffix,
        };

        if let Err(err) = client.launch(&launch_req).await {
            guard.retire_now(ControlRetireReason::Crash).await;
            return Err(err.into());
        }

        let acked = match proxy_state
            .acknowledge_control_claim(
                &binding_id,
                core_epoch,
                &health.instance_id,
                ownership_revision,
                self.now_i64(),
            )
            .await
        {
            Ok(binding) => binding,
            Err(err) => {
                guard.retire_now(ControlRetireReason::Crash).await;
                return Err(err.into());
            }
        };

        Ok(PreparedProxyLaunch {
            binding: acked,
            route_url,
            route_token,
            guard,
        })
    }

    /// Materialize a pre-spawn route reservation with its physical [`NativeBirthWitness`] and
    /// disarm the [`IssuedProxyRouteGuard`].
    pub async fn commit_materialized_binding(
        &self,
        guard: &mut IssuedProxyRouteGuard,
        witness: NativeBirthWitness,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let Some(binding_id) = guard.binding_id().map(str::to_string) else {
            return Err(ProxySupervisorError::unavailable(
                "proxy route guard is already disarmed",
            ));
        };
        let now_ms = self.now_i64();
        match ProxyState::new(&self.store)
            .materialize_binding(&binding_id, witness, now_ms)
            .await
        {
            Ok(binding) => {
                guard.disarm();
                Ok(binding)
            }
            Err(err) => {
                guard.retire_now(ControlRetireReason::Crash).await;
                Err(err.into())
            }
        }
    }

    /// Execute one lease renewal pass for an active binding, immediately suspending admissions
    /// (`SuspendedExpired` / `ProxyRouteExpired`, non-terminal) if the plugin `instanceId`
    /// changed or the lease already expired.
    pub async fn renew_once(
        &self,
        client: &ControlClient,
        binding_id: &str,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let now_ms = self.now_i64();
        let proxy_state = ProxyState::new(&self.store);
        let binding = proxy_state.get_binding(binding_id).await?.ok_or_else(|| {
            ProxySupervisorError::unavailable(format!("binding {binding_id} not found"))
        })?;
        let grant = proxy_state
            .get_grant(&binding.grant_id)
            .await?
            .ok_or_else(|| ProxySupervisorError::unenforceable("proxy grant missing"))?;
        if !matches!(grant.status, ProxyGrantStatus::Active)
            || grant.manifest_digest != binding.manifest_digest
        {
            return Err(ProxySupervisorError::unenforceable(
                "proxy grant is revoked or manifest changed",
            ));
        }

        let native_witness = match &binding.reservation {
            ReservationState::Materialized(w) => w,
            ReservationState::Pending => {
                return Err(ProxySupervisorError::unavailable(
                    "binding is still pending materialization",
                ));
            }
            ReservationState::TerminallyRetired { .. } => {
                return Err(ProxySupervisorError::unenforceable(
                    "binding is terminally retired",
                ));
            }
        };
        if matches!(
            binding.witness,
            FirstRequestWitnessState::QuarantinedUnenforceable { .. }
        ) {
            return Err(ProxySupervisorError::unenforceable(
                "binding is quarantined as unenforceable",
            ));
        }

        let core_epoch = DaemonState::new(&self.store).current_core_epoch().await?;
        if core_epoch == 0
            || core_epoch != client.core_epoch()
            || binding.control_claim.core_epoch != core_epoch
            || !binding.control_claim.acked
        {
            return Err(ProxySupervisorError::unavailable(
                "binding lacks an acknowledged current-epoch control claim",
            ));
        }

        let captured_claim = binding.control_claim_fence();
        if client.expected_instance_id().as_deref()
            != Some(binding.control_claim.plugin_instance_id.as_str())
        {
            let _ = proxy_state
                .suspend_expired_lease(binding_id, &captured_claim, now_ms)
                .await;
            return Err(ProxySupervisorError::expired(
                "plugin instanceId mismatch; admissions suspended pending rebind",
            ));
        }

        if binding.lease.status == LeaseStatus::SuspendedExpired
            || now_ms >= binding.lease.expires_at_ms
        {
            let _ = proxy_state
                .suspend_expired_lease(binding_id, &captured_claim, now_ms)
                .await;
            return Err(ProxySupervisorError::expired(
                "proxy route lease expired; suspended pending renewal/rebind",
            ));
        }

        self.send_renew_and_persist(client, &proxy_state, &binding, native_witness, now_ms)
            .await
    }

    /// Reactivate a `SuspendedExpired` lease after a successful same-instance `rebind`.
    pub async fn recover_lease_after_rebind(
        &self,
        client: &ControlClient,
        binding_id: &str,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let now_ms = self.now_i64();
        let proxy_state = ProxyState::new(&self.store);
        let binding = proxy_state.get_binding(binding_id).await?.ok_or_else(|| {
            ProxySupervisorError::unavailable(format!("binding {binding_id} not found"))
        })?;
        let native_witness = match &binding.reservation {
            ReservationState::Materialized(w) => w,
            ReservationState::Pending => {
                return Err(ProxySupervisorError::unavailable(
                    "binding is still pending materialization",
                ));
            }
            ReservationState::TerminallyRetired { .. } => {
                return Err(ProxySupervisorError::unenforceable(
                    "binding is terminally retired",
                ));
            }
        };
        if matches!(
            binding.witness,
            FirstRequestWitnessState::QuarantinedUnenforceable { .. }
        ) {
            return Err(ProxySupervisorError::unenforceable(
                "binding is quarantined as unenforceable",
            ));
        }
        self.send_renew_and_persist(client, &proxy_state, &binding, native_witness, now_ms)
            .await
    }

    async fn send_renew_and_persist(
        &self,
        client: &ControlClient,
        proxy_state: &ProxyState<'_>,
        binding: &ProxyRouteBinding,
        native_witness: &NativeBirthWitness,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let native_digest = native_birth_witness_digest(native_witness)?;
        let requested_expiry = now_ms
            .checked_add(self.config.lease_ttl_ms)
            .ok_or_else(|| ProxySupervisorError::unavailable("lease expiry overflow"))?;
        let req = RenewRequest {
            binding_id: binding.binding_id.clone(),
            ownership_revision: binding.control_claim.ownership_revision,
            native_instance_digest: native_digest,
            lease_expires_at_ms: u64::try_from(requested_expiry).unwrap_or(0),
        };

        match client.renew(&req).await {
            Ok(_) => {
                let renewed = proxy_state
                    .renew_lease(
                        &binding.binding_id,
                        binding.control_claim.core_epoch,
                        &binding.control_claim.plugin_instance_id,
                        binding.control_claim.ownership_revision,
                        self.config.lease_ttl_ms,
                        now_ms,
                    )
                    .await?;
                Ok(renewed)
            }
            Err(err) => {
                let should_suspend = matches!(
                    err.kind,
                    ControlClientErrorKind::Refusal {
                        code: ProxyControlRefusalCode::ProxyInstanceChanged
                            | ProxyControlRefusalCode::ProxyRouteExpired
                            | ProxyControlRefusalCode::ProxyEpochStale
                            | ProxyControlRefusalCode::ProxyRouteUnknown,
                        ..
                    } | ControlClientErrorKind::Codec(
                        ProxyControlRefusalCode::ProxyAuthFailed
                            | ProxyControlRefusalCode::ProxyControlExpired
                            | ProxyControlRefusalCode::ProxyInstanceChanged
                    )
                );
                if should_suspend {
                    let captured_claim = binding.control_claim_fence();
                    let _ = proxy_state
                        .suspend_expired_lease(&binding.binding_id, &captured_claim, now_ms)
                        .await;
                    return Err(ProxySupervisorError::expired(err.detail));
                }
                Err(err.into())
            }
        }
    }

    /// Rebind an existing materialized runtime across core restart (`coreEpoch` advance) or plugin
    /// restart (`instanceId` change) using exact same-token and full-tuple [`NativeBirthWitness`]
    /// proof. Preserves an already-`Verified` witness WITHOUT implicitly activating an expired lease.
    pub async fn rebind_route(
        &self,
        client: &ControlClient,
        params: RebindProxyRouteParams,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        params
            .observed_witness
            .validate()
            .map_err(ProxySupervisorError::unenforceable)?;
        if !is_valid_digest(&params.route_token) {
            return Err(ProxySupervisorError::unenforceable(
                "route_token must be a 64-char lowercase hex digest",
            ));
        }

        let core_epoch = DaemonState::new(&self.store).current_core_epoch().await?;
        if core_epoch == 0 || core_epoch != client.core_epoch() {
            return Err(ProxySupervisorError::unavailable(format!(
                "durable core_epoch {core_epoch} does not match control client core_epoch {}",
                client.core_epoch()
            )));
        }

        let proxy_state = ProxyState::new(&self.store);
        let binding = proxy_state
            .get_binding(&params.binding_id)
            .await?
            .ok_or_else(|| {
                ProxySupervisorError::unavailable(format!(
                    "binding {} not found",
                    params.binding_id
                ))
            })?;
        let grant = proxy_state
            .get_grant(&binding.grant_id)
            .await?
            .ok_or_else(|| ProxySupervisorError::unenforceable("proxy grant missing"))?;
        if !matches!(grant.status, ProxyGrantStatus::Active)
            || grant.manifest_digest != client.manifest_digest()
            || grant.manifest_digest != binding.manifest_digest
        {
            return Err(ProxySupervisorError::unenforceable(
                "proxy grant is revoked or manifest changed",
            ));
        }

        if sha256_hex(params.route_token.as_bytes()) != binding.route_token_sha256 {
            return Err(ProxySupervisorError::unenforceable(
                "rebind route_token does not match original binding token",
            ));
        }

        let stored_witness = match &binding.reservation {
            ReservationState::Materialized(w) => w,
            ReservationState::Pending => {
                return Err(ProxySupervisorError::unenforceable(
                    "cannot rebind unmaterialized pending reservation",
                ));
            }
            ReservationState::TerminallyRetired { .. } => {
                return Err(ProxySupervisorError::unenforceable(
                    "binding is terminally retired and can never be rebound",
                ));
            }
        };
        if !stored_witness.matches_exact(&params.observed_witness) {
            return Err(ProxySupervisorError::unenforceable(
                "NativeBirthWitness mismatch on rebind",
            ));
        }
        if matches!(
            binding.witness,
            FirstRequestWitnessState::QuarantinedUnenforceable {
                recoverable_attempt_timeout: false,
                ..
            }
        ) {
            return Err(ProxySupervisorError::unenforceable(
                "permanently quarantined binding cannot be rebound",
            ));
        }
        if params.harness.protocol() != binding.protocol
            || params.harness.route_suffix() != binding.route_suffix
        {
            return Err(ProxySupervisorError::unenforceable(
                "rebind harness does not match binding protocol",
            ));
        }

        let health = client.health_discover().await?;
        if !health.protocols.contains(&binding.protocol) {
            return Err(ProxySupervisorError::unenforceable(
                "rebound plugin instance does not support binding protocol",
            ));
        }

        let prior_core_epoch = binding.control_claim.core_epoch.max(1);
        let new_ownership_revision = binding
            .control_claim
            .ownership_revision
            .checked_add(1)
            .ok_or_else(|| ProxySupervisorError::unenforceable("ownership_revision overflow"))?;
        let first_request_witness_id = match &binding.witness {
            FirstRequestWitnessState::Verified { operation_id, .. }
                if is_valid_opaque_id(operation_id) =>
            {
                Some(operation_id.clone())
            }
            _ => None,
        };

        let now_ms = self.now_i64();
        let rebound_unacked = proxy_state
            .rebind_binding(
                RebindProxyBinding {
                    binding_id: params.binding_id.clone(),
                    grant_id: grant.grant_id,
                    manifest_digest: grant.manifest_digest,
                    expected_witness: params.observed_witness.clone(),
                    new_core_epoch: core_epoch,
                    new_plugin_instance_id: health.instance_id.clone(),
                    new_ownership_revision,
                },
                now_ms,
            )
            .await?;

        let native_digest = native_birth_witness_digest(stored_witness)?;
        let req = RebindRequest {
            binding: ControlBinding {
                binding_id: rebound_unacked.binding_id.clone(),
                agent_id: rebound_unacked.agent_id.0,
                session_id: rebound_unacked.session_id.0,
                runtime_id: rebound_unacked.runtime_id.0,
                incarnation: params.incarnation,
                launch_generation: rebound_unacked.launch_generation,
                harness: params.harness,
            },
            route_token: params.route_token,
            native_instance_digest: native_digest,
            prior_core_epoch,
            ownership_revision: new_ownership_revision,
            lease_expires_at_ms: u64::try_from(rebound_unacked.lease.expires_at_ms).unwrap_or(0),
            first_request_witness_id,
        };
        client.rebind(&req).await?;

        let acked = proxy_state
            .acknowledge_control_claim(
                &params.binding_id,
                core_epoch,
                &health.instance_id,
                new_ownership_revision,
                self.now_i64(),
            )
            .await?;
        Ok(acked)
    }

    /// Terminally retire a binding on both the plugin and durable [`ProxyState`], fenced by the
    /// captured ownership claim so a stale retire cannot retire a newer rebound owner.
    pub async fn retire_route(
        &self,
        client: &ControlClient,
        binding_id: &str,
        reason: ControlRetireReason,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let proxy_state = ProxyState::new(&self.store);
        let binding = proxy_state.get_binding(binding_id).await?.ok_or_else(|| {
            ProxySupervisorError::unavailable(format!("binding {binding_id} not found"))
        })?;
        let captured_claim = binding.control_claim_fence();
        if !matches!(
            binding.reservation,
            ReservationState::TerminallyRetired { .. }
        ) {
            let _ = client
                .retire(&RetireRequest {
                    binding_id: binding_id.to_string(),
                    ownership_revision: captured_claim.ownership_revision,
                    reason,
                })
                .await;
        }
        let retired = proxy_state
            .retire_binding(binding_id, &captured_claim, reason.as_str(), self.now_i64())
            .await?;
        self.staged_edit_intents
            .lock()
            .expect("staged_edit_intents mutex")
            .remove(binding_id);
        Ok(retired)
    }

    /// Long-poll `witness.next`, verify exact `{grantId, manifestDigest, instanceId, coreEpoch,
    /// bindingId, nativeInstanceDigest, witnessId, requestId}` before sending explicit
    /// `witness.ack`, and record `Verified` in [`ProxyState`].
    ///
    /// On 15s absence or mismatch after `activity_started_at_ms`, quarantines the exact binding
    /// (`ProxyRouteUnenforceable`, refuses admissions, cancels unapplied edit intents, and exerts
    /// NO OS kill authority).
    pub async fn await_and_verify_first_request_witness(
        &self,
        client: &ControlClient,
        binding_id: &str,
        activity_started_at_ms: i64,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        self.await_and_verify_first_request_witness_inner(
            client,
            binding_id,
            activity_started_at_ms,
            #[cfg(feature = "test-support")]
            None,
        )
        .await
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn await_and_verify_first_request_witness_paused_on_retained_verified_for_test(
        &self,
        client: &ControlClient,
        binding_id: &str,
        activity_started_at_ms: i64,
        entered: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        self.await_and_verify_first_request_witness_inner(
            client,
            binding_id,
            activity_started_at_ms,
            Some(WitnessFastPathPause::RetainedVerified { entered, release }),
        )
        .await
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn await_and_verify_first_request_witness_paused_after_retained_verified_commit_for_test(
        &self,
        client: &ControlClient,
        binding_id: &str,
        activity_started_at_ms: i64,
        entered: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        self.await_and_verify_first_request_witness_inner(
            client,
            binding_id,
            activity_started_at_ms,
            Some(WitnessFastPathPause::RetainedVerifiedPostCommit { entered, release }),
        )
        .await
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn await_and_verify_first_request_witness_paused_on_armed_verified_for_test(
        &self,
        client: &ControlClient,
        binding_id: &str,
        activity_started_at_ms: i64,
        before_arm_entered: tokio::sync::oneshot::Sender<()>,
        before_arm_release: tokio::sync::oneshot::Receiver<()>,
        armed_entered: tokio::sync::oneshot::Sender<()>,
        armed_release: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        self.await_and_verify_first_request_witness_inner(
            client,
            binding_id,
            activity_started_at_ms,
            Some(WitnessFastPathPause::ArmedVerified {
                before_arm_entered,
                before_arm_release,
                armed_entered,
                armed_release,
            }),
        )
        .await
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn await_and_verify_first_request_witness_paused_after_armed_verified_commit_for_test(
        &self,
        client: &ControlClient,
        binding_id: &str,
        activity_started_at_ms: i64,
        before_arm_entered: tokio::sync::oneshot::Sender<()>,
        before_arm_release: tokio::sync::oneshot::Receiver<()>,
        post_commit_entered: tokio::sync::oneshot::Sender<()>,
        post_commit_release: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        self.await_and_verify_first_request_witness_inner(
            client,
            binding_id,
            activity_started_at_ms,
            Some(WitnessFastPathPause::ArmedVerifiedPostCommit {
                before_arm_entered,
                before_arm_release,
                post_commit_entered,
                post_commit_release,
            }),
        )
        .await
    }

    async fn await_and_verify_first_request_witness_inner(
        &self,
        client: &ControlClient,
        binding_id: &str,
        activity_started_at_ms: i64,
        #[cfg(feature = "test-support")] mut pause: Option<WitnessFastPathPause>,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let proxy_state = ProxyState::new(&self.store);
        let binding = proxy_state.get_binding(binding_id).await?.ok_or_else(|| {
            ProxySupervisorError::unavailable(format!("binding {binding_id} not found"))
        })?;

        let grant = proxy_state
            .get_grant(&binding.grant_id)
            .await?
            .ok_or_else(|| ProxySupervisorError::unenforceable("proxy grant missing"))?;
        if !matches!(grant.status, ProxyGrantStatus::Active)
            || grant.manifest_digest != client.manifest_digest()
            || grant.manifest_digest != binding.manifest_digest
        {
            return Err(ProxySupervisorError::unenforceable(
                "proxy grant inactive or manifest mismatch",
            ));
        }

        let native_witness = match &binding.reservation {
            ReservationState::Materialized(w) => w,
            ReservationState::Pending => {
                return Err(ProxySupervisorError::unavailable(
                    "binding is pending materialization",
                ));
            }
            ReservationState::TerminallyRetired { .. } => {
                return Err(ProxySupervisorError::unenforceable(
                    "binding is terminally retired",
                ));
            }
        };

        let core_epoch = DaemonState::new(&self.store).current_core_epoch().await?;
        if core_epoch == 0
            || core_epoch != client.core_epoch()
            || binding.control_claim.core_epoch != core_epoch
            || !binding.control_claim.acked
            || client.expected_instance_id().as_deref()
                != Some(binding.control_claim.plugin_instance_id.as_str())
        {
            return Err(ProxySupervisorError::unavailable(
                "binding lacks active current-instance control claim",
            ));
        }

        let pre_now = self.now_i64();
        if !binding.lease.is_valid_at(pre_now) {
            return Err(ProxySupervisorError::expired(
                "proxy route lease expired; cannot admit witness verification",
            ));
        }

        let captured_claim = binding.control_claim_fence();
        match &binding.witness {
            FirstRequestWitnessState::Verified { .. } => {
                #[cfg(feature = "test-support")]
                let retained_post_commit_pause = match pause.take() {
                    Some(WitnessFastPathPause::RetainedVerified { entered, release }) => {
                        let _ = entered.send(());
                        let _ = release.await;
                        None
                    }
                    Some(WitnessFastPathPause::RetainedVerifiedPostCommit { entered, release }) => {
                        Some((entered, release))
                    }
                    _ => None,
                };
                let verified = proxy_state
                    .verify_coherent_retained_witness_admission(binding_id, &captured_claim, || {
                        self.now_i64()
                    })
                    .await?
                    .map_err(|code| {
                        ProxySupervisorError::new(
                            code,
                            "retained verified witness lacks current route admission",
                        )
                    })?;
                #[cfg(feature = "test-support")]
                if let Some((entered, release)) = retained_post_commit_pause {
                    let _ = entered.send(());
                    let _ = release.await;
                }
                let return_now = self.now_i64();
                if !verified.lease.is_valid_at(return_now) {
                    return Err(ProxySupervisorError::expired(
                        "proxy route lease expired before retained witness admission returned",
                    ));
                }
                return Ok(verified);
            }
            FirstRequestWitnessState::QuarantinedUnenforceable { .. } => {
                return Err(ProxySupervisorError::unenforceable(
                    "binding already quarantined as unenforceable",
                ));
            }
            FirstRequestWitnessState::Pending { .. } => {}
        }

        let expected_native_digest = native_birth_witness_digest(native_witness)?;

        #[cfg(feature = "test-support")]
        let armed_pause = match pause.take() {
            Some(WitnessFastPathPause::ArmedVerified {
                before_arm_entered,
                before_arm_release,
                armed_entered,
                armed_release,
            }) => {
                let _ = before_arm_entered.send(());
                let _ = before_arm_release.await;
                Some((
                    Some((armed_entered, armed_release)),
                    None::<(
                        tokio::sync::oneshot::Sender<()>,
                        tokio::sync::oneshot::Receiver<()>,
                    )>,
                ))
            }
            Some(WitnessFastPathPause::ArmedVerifiedPostCommit {
                before_arm_entered,
                before_arm_release,
                post_commit_entered,
                post_commit_release,
            }) => {
                let _ = before_arm_entered.send(());
                let _ = before_arm_release.await;
                Some((None, Some((post_commit_entered, post_commit_release))))
            }
            _ => None,
        };

        let armed = proxy_state
            .mark_first_request_activity_started(
                binding_id,
                &captured_claim,
                activity_started_at_ms,
                self.config.witness_deadline_ms,
            )
            .await?;
        let deadline_ms = match armed.witness {
            FirstRequestWitnessState::Pending {
                deadline_ms: Some(dl),
                ..
            } => dl,
            FirstRequestWitnessState::Verified { .. } => {
                #[cfg(feature = "test-support")]
                let armed_post_commit_pause = if let Some((pre, post)) = armed_pause {
                    if let Some((entered, release)) = pre {
                        let _ = entered.send(());
                        let _ = release.await;
                    }
                    post
                } else {
                    None
                };
                let verified = proxy_state
                    .verify_coherent_retained_witness_admission(binding_id, &captured_claim, || {
                        self.now_i64()
                    })
                    .await?
                    .map_err(|code| {
                        ProxySupervisorError::new(
                            code,
                            "verified witness lacks current route admission",
                        )
                    })?;
                #[cfg(feature = "test-support")]
                if let Some((entered, release)) = armed_post_commit_pause {
                    let _ = entered.send(());
                    let _ = release.await;
                }
                let return_now = self.now_i64();
                if !verified.lease.is_valid_at(return_now) {
                    return Err(ProxySupervisorError::expired(
                        "proxy route lease expired before retained witness admission returned",
                    ));
                }
                return Ok(verified);
            }
            _ => activity_started_at_ms.saturating_add(self.config.witness_deadline_ms),
        };

        loop {
            let now_ms = self.now_i64();
            if now_ms > deadline_ms {
                self.quarantine_binding_for_claim(
                    binding_id,
                    &captured_claim,
                    "first-request route witness absent before deadline",
                    now_ms,
                    true,
                )
                .await?;
                return Err(ProxySupervisorError::unenforceable(
                    "first-request route witness absent before deadline",
                ));
            }
            let remaining_ms = u64::try_from((deadline_ms - now_ms).max(0)).unwrap_or(0);
            let wait_ms = remaining_ms
                .min(self.config.witness_poll_wait_ms)
                .min(5_000);

            let next_resp = match client
                .witness_next(&WitnessNextRequest {
                    binding_id: binding_id.to_string(),
                    after_witness_id: None,
                    wait_ms,
                })
                .await
            {
                Ok(resp) => resp,
                Err(err) => {
                    let err_now = self.now_i64();
                    let permanent_mismatch = matches!(
                        err.kind,
                        ControlClientErrorKind::DescriptorMismatch
                            | ControlClientErrorKind::Refusal {
                                code: ProxyControlRefusalCode::ProxyRouteUnenforceable
                                    | ProxyControlRefusalCode::ProxyRouteRetired,
                                ..
                            }
                    );
                    if permanent_mismatch || err_now > deadline_ms {
                        self.quarantine_binding_for_claim(
                            binding_id,
                            &captured_claim,
                            &format!("first-request witness poll failed: {}", err.detail),
                            err_now,
                            !permanent_mismatch,
                        )
                        .await?;
                        return Err(ProxySupervisorError::unenforceable(err.detail));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
            };

            let Some(witness) = next_resp.witness else {
                let post_poll_now = self.now_i64();
                if post_poll_now > deadline_ms {
                    self.quarantine_binding_for_claim(
                        binding_id,
                        &captured_claim,
                        "first-request route witness absent before deadline",
                        post_poll_now,
                        true,
                    )
                    .await?;
                    return Err(ProxySupervisorError::unenforceable(
                        "first-request route witness absent before deadline",
                    ));
                }
                if wait_ms == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                continue;
            };

            if witness.validate().is_err()
                || witness.binding_id != binding.binding_id
                || witness.native_instance_digest != expected_native_digest
                || !is_valid_opaque_id(&witness.witness_id)
                || !is_valid_opaque_id(&witness.request_id)
            {
                let err_now = self.now_i64();
                self.quarantine_binding_for_claim(
                    binding_id,
                    &captured_claim,
                    "first-request witness binding or nativeInstanceDigest mismatch",
                    err_now,
                    false,
                )
                .await?;
                return Err(ProxySupervisorError::unenforceable(
                    "first-request witness binding or nativeInstanceDigest mismatch",
                ));
            }

            let pre_ack_now = self.now_i64();
            if pre_ack_now > deadline_ms {
                self.quarantine_binding_for_claim(
                    binding_id,
                    &captured_claim,
                    "first-request route witness deadline expired before witness.ack",
                    pre_ack_now,
                    true,
                )
                .await?;
                return Err(ProxySupervisorError::unenforceable(
                    "first-request route witness deadline expired before witness.ack",
                ));
            }

            if let Err(err) = client
                .witness_ack(&WitnessAckRequest {
                    binding_id: binding.binding_id.clone(),
                    witness_id: witness.witness_id.clone(),
                    ownership_revision: captured_claim.ownership_revision,
                })
                .await
            {
                let err_now = self.now_i64();
                let permanent_refusal = matches!(
                    err.kind,
                    ControlClientErrorKind::DescriptorMismatch
                        | ControlClientErrorKind::Codec(_)
                        | ControlClientErrorKind::Refusal {
                            code: ProxyControlRefusalCode::ProxyRouteUnenforceable
                                | ProxyControlRefusalCode::ProxyRouteRetired,
                            ..
                        }
                );
                self.quarantine_binding_for_claim(
                    binding_id,
                    &captured_claim,
                    &format!("explicit witness.ack failed: {}", err.detail),
                    err_now,
                    !permanent_refusal,
                )
                .await?;
                return Err(ProxySupervisorError::unenforceable(err.detail));
            }

            let ack_now = self.now_i64();
            if ack_now > deadline_ms {
                self.quarantine_binding_for_claim(
                    binding_id,
                    &captured_claim,
                    "first-request witness.ack completed after witness deadline",
                    ack_now,
                    true,
                )
                .await?;
                return Err(ProxySupervisorError::unenforceable(
                    "first-request witness.ack completed after witness deadline",
                ));
            }

            let verified = match proxy_state
                .record_first_request_witness(
                    binding_id,
                    &captured_claim,
                    ack_now,
                    binding.protocol,
                    &witness.witness_id,
                )
                .await
            {
                Ok(verified) => verified,
                Err(err) => {
                    let _ = self
                        .quarantine_binding_for_claim(
                            binding_id,
                            &captured_claim,
                            &format!("record first-request witness failed: {err}"),
                            self.now_i64(),
                            true,
                        )
                        .await;
                    return Err(err.into());
                }
            };
            if !verified.lease.is_valid_at(ack_now) {
                return Err(ProxySupervisorError::expired(
                    "proxy route lease expired while recording first-request witness",
                ));
            }
            return Ok(verified);
        }
    }

    /// Quarantine `binding_id` as `ProxyRouteUnenforceable` (permanent) and cancel all unapplied
    /// edit intents for its current ownership claim without asserting OS process-kill authority.
    pub async fn quarantine_binding(
        &self,
        binding_id: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let proxy_state = ProxyState::new(&self.store);
        let binding = proxy_state.get_binding(binding_id).await?.ok_or_else(|| {
            ProxySupervisorError::unavailable(format!("binding {binding_id} not found"))
        })?;
        let captured_claim = binding.control_claim_fence();
        self.quarantine_binding_for_claim(binding_id, &captured_claim, reason, now_ms, false)
            .await
    }

    /// Atomically quarantine `binding_id` for `expected_claim` and cancel pending harness intents
    /// targeting that binding inside one identity write transaction.
    pub async fn quarantine_binding_for_claim(
        &self,
        binding_id: &str,
        expected_claim: &ExpectedControlClaim,
        reason: &str,
        now_ms: i64,
        recoverable_attempt_timeout: bool,
    ) -> Result<ProxyRouteBinding, ProxySupervisorError> {
        let proxy_state = ProxyState::new(&self.store);
        let (quarantined, _cancelled) = proxy_state
            .quarantine_unenforceable_and_cancel_intents(
                binding_id,
                expected_claim,
                reason,
                now_ms,
                recoverable_attempt_timeout,
            )
            .await?;

        self.staged_edit_intents
            .lock()
            .expect("staged_edit_intents mutex")
            .remove(binding_id);

        Ok(quarantined)
    }

    /// Forward an authoritative native turn-boundary fact ONLY when `binding_id` has an active
    /// current-instance claim matching `event`'s scoping tuple. Ordinary turn interrupts do NOT
    /// retire or suspend the route.
    pub async fn emit_turn_boundary(
        &self,
        client: &ControlClient,
        binding_id: &str,
        event: &ProxyTurnBoundaryEvent,
    ) -> Result<TurnBoundaryAck, ProxySupervisorError> {
        event
            .validate()
            .map_err(ProxySupervisorError::unenforceable)?;
        if !is_valid_identifier(&event.turn_id) {
            return Err(ProxySupervisorError::unenforceable(
                "turn_id must be a valid bounded identifier",
            ));
        }

        let now_ms = self.now_i64();
        let proxy_state = ProxyState::new(&self.store);
        let binding = proxy_state.get_binding(binding_id).await?.ok_or_else(|| {
            ProxySupervisorError::unavailable(format!("binding {binding_id} not found"))
        })?;
        let grant = proxy_state
            .get_grant(&binding.grant_id)
            .await?
            .ok_or_else(|| ProxySupervisorError::unenforceable("proxy grant missing"))?;
        let core_epoch = DaemonState::new(&self.store).current_core_epoch().await?;

        if event.agent_id != binding.agent_id
            || event.session_id != binding.session_id
            || event.runtime_id != binding.runtime_id
            || event.incarnation != binding.incarnation
            || event.launch_generation != binding.launch_generation
        {
            return Err(ProxySupervisorError::unenforceable(
                "turn boundary scoping does not match route binding (route token never implies turn identity)",
            ));
        }

        if let Err(code) = binding.check_admission(&grant, core_epoch, now_ms) {
            return Err(ProxySupervisorError::new(
                code,
                "cannot emit turn.boundary without an active route admission",
            ));
        }
        if client.core_epoch() != core_epoch
            || client.expected_instance_id().as_deref()
                != Some(binding.control_claim.plugin_instance_id.as_str())
        {
            return Err(ProxySupervisorError::unavailable(
                "control client does not hold current-instance claim for binding",
            ));
        }

        let ack = client
            .turn_boundary(&TurnBoundaryRequest {
                binding_id: binding.binding_id,
                ownership_revision: binding.control_claim.ownership_revision,
                boundary_id: new_proxy_opaque_id(),
                phase: event.phase,
                native_turn_id: Some(event.turn_id.clone()),
            })
            .await?;
        Ok(ack)
    }

    /// Spawn a bounded background renewal loop ticking at `config.renewal_interval_ms` until
    /// `cancel` fires or the binding transitions to a non-renewable state.
    pub fn spawn_lease_renewal_loop(
        self: &Arc<Self>,
        client: Arc<ControlClient>,
        binding_id: String,
        cancel: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let supervisor = self.clone();
        let interval_ms = self.config.renewal_interval_ms.max(10);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        if let Err(err) = supervisor.renew_once(&client, &binding_id).await {
                            tracing::debug!(
                                binding_id = %binding_id,
                                code = %err.code.as_str(),
                                detail = %err.detail,
                                "stopping proxy lease renewal loop"
                            );
                            break;
                        }
                    }
                }
            }
        })
    }
}

#[cfg(feature = "test-support")]
enum WitnessFastPathPause {
    RetainedVerified {
        entered: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    },
    RetainedVerifiedPostCommit {
        entered: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    },
    ArmedVerified {
        before_arm_entered: tokio::sync::oneshot::Sender<()>,
        before_arm_release: tokio::sync::oneshot::Receiver<()>,
        armed_entered: tokio::sync::oneshot::Sender<()>,
        armed_release: tokio::sync::oneshot::Receiver<()>,
    },
    ArmedVerifiedPostCommit {
        before_arm_entered: tokio::sync::oneshot::Sender<()>,
        before_arm_release: tokio::sync::oneshot::Receiver<()>,
        post_commit_entered: tokio::sync::oneshot::Sender<()>,
        post_commit_release: tokio::sync::oneshot::Receiver<()>,
    },
}
