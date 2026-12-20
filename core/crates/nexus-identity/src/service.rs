//! The [`Identity`] service: `impl IdentityPort` over the `nexus-store` identity/session repos +
//! an [`EventSink`] for `agent.spawned` (backend spec §5.1 register-once, §8 presence/tiers, §2.4
//! self-pause/resume). The service is the wire boundary — every method returns a
//! [`PortResult`], mapping the internal [`NexusError`] to a `ContractError`.
//!
//! During the identity/runtime migration, `sessions` remains the compatibility row while
//! `agents` carries durable identity and `agent_runtimes` carries the current process/session
//! representing that identity.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;

use nexus_common::{hash_runtime_credential, new_binding_id, now, Config, NexusError};
use nexus_contracts::admin::AssignProjectResponse;
use nexus_contracts::admin::AssignRoleResponse;
use nexus_contracts::admin::{
    AdminAssignRequest, AdminAssignResponse, AdminRenameRequest, AdminRenameResponse,
};
use nexus_contracts::enums::{Kind, Locality, Presence, Tier};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::{AgentId, SessionId};
use nexus_contracts::ports::{Caller, EventSink, IdentityPort, PortResult};
use nexus_contracts::{GatewayProjectionEffect, GatewayProjectionKind};
use nexus_contracts::register::{
    HeartbeatResponse, MemberListRequest, MemberListResponse, MemberSummary, RegisterRequest,
    RegisterResponse, RenameRequest, RenameResponse, StatusRequest, StatusResponse, StatusState,
    Whoami,
};
use nexus_store::repos::agent_runtimes::{
    RuntimeActivationCommitState, RuntimeActivationFailure, SelectedRuntimeActivation,
    SelectedRuntimeResidueCleanup,
};
use nexus_store::repos::sessions::{
    CapturedStagedSession, SelectedStagedSessionCleanup, SelectedStagedSessionStamp,
};
use nexus_store::repos::{
    agent_metadata_is_system_identity, AgentAccessGrants, AgentCredentials, AgentRef,
    AgentRuntimes, Agents, DeveloperEvents, IdentitySessions, NewAgent, NewAgentRuntime,
    NewDeveloperEvent, NewIdentitySession, NewSession, Sessions, AGENT_LIFECYCLE_TOPIC,
};
use nexus_store::types::{AgentRow, SessionRow};
use nexus_store::Store;

use crate::binding::{caller_from_row, is_live, kind_str, tier_str, whoami_from_row};
use crate::error::to_port;
use crate::presence::{is_stale, presence_for_state, presence_from_str};
use crate::registry::{
    resolve_register, resolve_register_captured, CapturedRegisterOutcome, RegisterOutcome,
};

/// Inert internal activation request. Constructor and registration wiring are deliberately separate.
#[derive(Debug)]
pub enum RuntimeActivationRequest {
    CreateActive(NewAgentRuntime),
    ActivateExisting {
        runtime_id: SessionId,
        agent_id: AgentId,
    },
}

/// Preserve store-produced disposition, including partial effects, through owned settlement.
#[derive(Debug)]
pub enum RuntimeActivationError {
    /// Rejected before submitting the selected activation write, including selector read errors.
    RejectedBeforeStore { cause: NexusError },
    /// Actual store failure; an additional settlement error cannot erase its original cause.
    Store {
        failure: RuntimeActivationFailure,
        settlement_error: Option<NexusError>,
    },
    /// Actual successful store receipt retained across a later settlement/publication failure.
    AfterStore {
        receipt: SelectedRuntimeActivation,
        cause: NexusError,
    },
    /// No store result survived dispatch. This does not imply rollback or safe cleanup.
    OutcomeUnavailable { cause: NexusError },
}

/// A managed caller must supply its already-held SAME-Store presence guard. The Arc retains
/// ownership through cancellation; its type does not verify which Store acquired that guard.
#[async_trait]
pub trait RuntimeActivation: Send + Sync {
    /// Remove only the runtime selected by a validated non-agent resume. The operation and
    /// retained guard must belong to the same Store as the coordinator.
    async fn cleanup_non_agent_residue(
        &self,
        operation: NonAgentResumeOperation,
        transition: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<SelectedRuntimeResidueCleanup, NexusError>;

    /// Admit Identity's inert offline operation before any compatibility reads or writes.
    /// The operation, coordinator, and guard must originate from the SAME Store; this is an
    /// internal caller invariant, not a property certified by these types.
    async fn set_identity_offline(
        &self,
        operation: IdentityOfflineOperation,
        transition: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<(), NexusError>;

    /// Inert selected cleanup. Same-store receipt/guard provenance and the prior monotonic
    /// registration disposition are caller obligations, not verified by this interface.
    async fn cleanup_unbound_registration(
        &self,
        staged: CapturedStagedSession,
        transition: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<SelectedStagedSessionCleanup, NexusError>;

    async fn activate_runtime(
        &self,
        request: RuntimeActivationRequest,
        transition: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<SelectedRuntimeActivation, RuntimeActivationError>;
}

/// Private-origin proof from Identity's kind-checked resumed Session, not an authentication API.
/// Same-Store managed exclusion remains a caller invariant; a proof read does not make the
/// subsequent runtime transaction and resume stamp atomic against direct repository writers.
pub struct NonAgentResumeOperation {
    store: Arc<Store>,
    session_id: SessionId,
    kind: (Locality, Kind),
    client_key: Option<String>,
    stale_agent_id: Option<String>,
}

impl NonAgentResumeOperation {
    fn new(store: Arc<Store>, row: &SessionRow) -> Result<Self, NexusError> {
        let kind = row.entity_kind()?;
        if kind.1 == Kind::Agent {
            return Err(NexusError::Invalid(
                "agent Session cannot authorize residue cleanup".into(),
            ));
        }
        Ok(Self {
            store,
            session_id: row.session_id.clone(),
            kind,
            client_key: row.client_key.clone(),
            stale_agent_id: row.agent_id.clone(),
        })
    }

    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    pub fn stale_agent_id(&self) -> Option<&str> {
        self.stale_agent_id.as_deref()
    }

    pub async fn matches_current_session(&self) -> Result<bool, NexusError> {
        let Some(current) = Sessions::new(&self.store)
            .find_by_session_id(&self.session_id)
            .await?
        else {
            return Ok(false);
        };
        Ok(current.session_id == self.session_id
            && current.entity_kind()? == self.kind
            && current.client_key == self.client_key
            && current.agent_id == self.stale_agent_id)
    }
}

/// Identity-owned offline preparation. Construction is private and performs no I/O, allowing
/// the managed owner to close admission before the BEFORE read and strict presence append.
pub struct IdentityOfflineOperation {
    store: Arc<Store>,
    events: Arc<dyn EventSink>,
    session: SessionId,
}

impl IdentityOfflineOperation {
    fn new(store: Arc<Store>, events: Arc<dyn EventSink>, session: SessionId) -> Self {
        Self {
            store,
            events,
            session,
        }
    }

    pub fn session_id(&self) -> &SessionId {
        &self.session
    }

    pub async fn prepare(self) -> Result<PreparedIdentityOffline, NexusError> {
        let sessions = Sessions::new(&self.store);
        let before = sessions.find_by_session_id(&self.session).await?;
        sessions
            .set_presence(&self.session, Presence::Offline)
            .await?;
        let paused = before
            .filter(|row| row.is_agent() && row.presence.as_deref() != Some("offline"))
            .map(|row| row.paused);
        Ok(PreparedIdentityOffline {
            events: self.events,
            session: self.session,
            paused,
        })
    }
}

/// Consumed Identity status state: eligibility and pause are captured from BEFORE, not reread
/// after stopping. Unlike Presence, this operation does not abort open turns.
pub struct PreparedIdentityOffline {
    events: Arc<dyn EventSink>,
    session: SessionId,
    paused: Option<bool>,
}

impl PreparedIdentityOffline {
    pub async fn finish(self) {
        if let Some(paused) = self.paused {
            self.events
                .emit(WsEvent::AgentStatus {
                    session_id: self.session,
                    presence: Presence::Offline,
                    paused,
                })
                .await;
        }
    }
}

/// Register-local knowledge, never cleanup authority by itself. In particular, a later
/// no-effect result cannot erase an earlier effect, uncertain write, or lost selection.
#[derive(Default)]
pub(crate) struct RegistrationDisposition {
    pub(crate) preserve_required: bool,
    pub(crate) cleanup_authority_lost: bool,
    context: Option<String>,
}

impl RegistrationDisposition {
    fn preserve(&mut self, context: impl Into<String>) {
        self.preserve_required = true;
        self.context.get_or_insert_with(|| context.into());
    }

    fn selection_changed(&mut self) {
        self.cleanup_authority_lost = true;
        self.context
            .get_or_insert_with(|| "registration selection changed; cleanup authority lost".into());
    }

    pub(crate) fn record(
        &mut self,
        result: &Result<SelectedRuntimeActivation, RuntimeActivationError>,
    ) {
        match result {
            Ok(receipt) | Err(RuntimeActivationError::AfterStore { receipt, .. }) => {
                match receipt {
                    SelectedRuntimeActivation::Applied(_) => {
                        self.preserve("runtime activation applied")
                    }
                    SelectedRuntimeActivation::SelectionChanged => self.selection_changed(),
                }
            }
            Err(RuntimeActivationError::Store { failure, .. }) => match failure.commit_state() {
                RuntimeActivationCommitState::NotCommitted => {}
                state => self.preserve(format!("runtime activation store outcome {state:?}")),
            },
            Err(RuntimeActivationError::OutcomeUnavailable { .. }) => {
                self.preserve("runtime activation outcome unavailable")
            }
            Err(RuntimeActivationError::RejectedBeforeStore { .. }) => {}
        }
    }

    fn cleanup_vetoed(&self) -> bool {
        self.preserve_required || self.cleanup_authority_lost
    }
}

impl RuntimeActivationError {
    fn into_nexus_error(self) -> NexusError {
        match self {
            Self::RejectedBeforeStore { cause }
            | Self::AfterStore { cause, .. }
            | Self::OutcomeUnavailable { cause } => cause,
            Self::Store {
                failure,
                settlement_error,
            } => {
                let mut context = format!(
                    "{failure}; activation store outcome {:?}",
                    failure.commit_state()
                );
                if let Some(error) = settlement_error {
                    context.push_str(&format!("; activation settlement failed: {error}"));
                }
                NexusError::Store(context)
            }
        }
    }
}

/// The `<nexus>` startup directive returned on every register (backend §6): untagged content is
/// the agent's human, anything inside `<nexus …>` is bus traffic, and delivered batches carry
/// `from`/`target`/`receiver` attrs the agent reads instead of per-batch instruction prose
/// (addressee guidance is delivered once here, on wake or registration).
/// Operators can override the whole directive by writing `~/.nexus/startup-directive.txt`.
const STARTUP_DIRECTIVE: &str = "Untagged messages are from your human. Anything inside \
<nexus …> is bus traffic. Delivered batches name from, target, and receiver on every item; \
you are the session named by receiver= — act only on work addressed to you.";

/// Operator override file for the wake/register directive.
fn startup_directive_path() -> std::path::PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
    std::path::PathBuf::from(home)
        .join(".nexus")
        .join("startup-directive.txt")
}

/// Resolve the wake/register directive: if `~/.nexus/startup-directive.txt` exists and is
/// non-empty, its (trimmed) contents win; else the built-in text. Read per-register so an
/// operator can edit the file on a live daemon and every subsequent wake picks it up.
fn startup_directive() -> String {
    std::fs::read_to_string(startup_directive_path())
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| STARTUP_DIRECTIVE.to_string())
}

type IdentitySyncRegistry = Arc<Mutex<HashMap<String, Weak<AgentIdentitySyncState>>>>;

#[derive(Default)]
struct AgentIdentitySyncState {
    mutation_lock: tokio::sync::Mutex<()>,
    publish_lock: tokio::sync::Mutex<()>,
    version: AtomicU64,
}

struct AgentIdentitySyncHandle {
    agent_id: String,
    state: Arc<AgentIdentitySyncState>,
    registry: IdentitySyncRegistry,
}

impl AgentIdentitySyncHandle {
    fn state(&self) -> &AgentIdentitySyncState {
        &self.state
    }
}

impl Drop for AgentIdentitySyncHandle {
    fn drop(&mut self) {
        if let Ok(mut map) = self.registry.lock() {
            if Arc::strong_count(&self.state) == 1
                && map
                    .get(&self.agent_id)
                    .is_some_and(|weak| std::ptr::eq(weak.as_ptr(), Arc::as_ptr(&self.state)))
            {
                map.remove(&self.agent_id);
            }
        }
    }
}

/// The identity service. Holds the shared store (sole writer) and a broadcast [`EventSink`] used to
/// emit `agent.spawned` on first register and `agent.status` on presence/pause changes.
pub struct Identity {
    store: Arc<Store>,
    events: Arc<dyn EventSink>,
    heartbeat_ttl_ms: i64,
    runtime_activation: Option<Arc<dyn RuntimeActivation>>,
    identity_sync: IdentitySyncRegistry,
    owner_identity_lock: tokio::sync::Mutex<()>,
}

struct PreparedAgentRegistration {
    agent: AgentRow,
    credential_id: String,
}

impl Identity {
    /// Build an identity service over the shared store + event sink, taking the heartbeat TTL from
    /// [`Config`]. A stale heartbeat (older than the TTL) reports the member as `offline`.
    pub fn new(store: Arc<Store>, events: Arc<dyn EventSink>, config: &Config) -> Self {
        Identity {
            store,
            events,
            heartbeat_ttl_ms: config.heartbeat_ttl_ms,
            runtime_activation: None,
            identity_sync: Arc::new(Mutex::new(HashMap::new())),
            owner_identity_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Opt into managed activation and Identity offline settlement. The caller must supply a
    /// coordinator over this SAME Store;
    /// construction does not certify provenance and does not wire other lifecycle writers.
    pub fn new_with_runtime_activation(
        store: Arc<Store>,
        events: Arc<dyn EventSink>,
        config: &Config,
        runtime_activation: Arc<dyn RuntimeActivation>,
    ) -> Self {
        Self {
            runtime_activation: Some(runtime_activation),
            ..Self::new(store, events, config)
        }
    }

    fn agent_identity_sync_state(&self, agent_id: &str) -> AgentIdentitySyncHandle {
        let mut map = self
            .identity_sync
            .lock()
            .expect("identity_sync registry poisoned");
        map.retain(|_, weak| weak.strong_count() > 0);
        let state = if let Some(existing) = map.get(agent_id).and_then(Weak::upgrade) {
            existing
        } else {
            let created = Arc::new(AgentIdentitySyncState::default());
            map.insert(agent_id.to_string(), Arc::downgrade(&created));
            created
        };
        AgentIdentitySyncHandle {
            agent_id: agent_id.to_string(),
            state,
            registry: self.identity_sync.clone(),
        }
    }

    #[doc(hidden)]
    pub fn active_identity_lock_count_for_test(&self) -> usize {
        let mut map = self
            .identity_sync
            .lock()
            .expect("identity_sync registry poisoned");
        map.retain(|_, weak| weak.strong_count() > 0);
        map.len()
    }

    async fn activate_registration_runtime(
        &self,
        request: RuntimeActivationRequest,
        transition: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        disposition: &mut RegistrationDisposition,
    ) -> Result<(), NexusError> {
        let result = self
            .runtime_activation
            .as_ref()
            .expect("managed registration")
            .activate_runtime(request, transition.clone())
            .await;
        // Record before returning to the binding helper's next fallible presence/Session write.
        disposition.record(&result);
        match result {
            Ok(SelectedRuntimeActivation::Applied(_)) => Ok(()),
            Ok(SelectedRuntimeActivation::SelectionChanged) => Err(NexusError::Invalid(
                "runtime activation selection changed".into(),
            )),
            Err(error) => Err(error.into_nexus_error()),
        }
    }

    async fn stamp_registration_agent(
        &self,
        session: &SessionId,
        agent: &str,
        captured: &mut Option<CapturedStagedSession>,
        disposition: &mut RegistrationDisposition,
    ) -> Result<(), NexusError> {
        let Some(selected) = captured.as_ref() else {
            return Sessions::new(&self.store)
                .set_agent_id(session, agent)
                .await;
        };
        match Sessions::new(&self.store)
            .set_agent_id_selected(selected, agent)
            .await
        {
            Ok(SelectedStagedSessionStamp::Updated(receipt)) => {
                *captured = Some(receipt);
                Ok(())
            }
            Ok(SelectedStagedSessionStamp::SelectionChanged) => {
                disposition.selection_changed();
                Err(NexusError::Invalid(
                    "registration Session selection changed".into(),
                ))
            }
            Err(error) => {
                // This API does not prove the commit phase on Err. Keep the original receipt,
                // but never turn a normalized reread into authority after this uncertainty.
                disposition.preserve("registration Session stamp failed; outcome uncertain");
                Err(error)
            }
        }
    }

    /// Load the authenticated caller's current row by immutable identity/session first.
    /// Project and display name are mutable metadata and cannot redirect an authenticated caller.
    async fn row_for(&self, caller: &Caller) -> Result<SessionRow, NexusError> {
        let repo = Sessions::new(&self.store);
        // A persisted human/app session is authoritative over any pre-fix `agent_id` residue in
        // the caller shape. Stable agent ids still select the current runtime for real agents,
        // but can never turn a non-agent session into an agent principal.
        if let Some(row) = repo.find_by_session_id(&caller.session).await? {
            if !row.is_agent() {
                return Ok(row);
            }
        }
        if let Some(agent_id) = caller.agent_id.as_ref() {
            return self
                .session_for_agent_id(&agent_id.0)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("agent id {}", agent_id.0)));
        }
        if let Some(row) = repo.find_by_session_id(&caller.session).await? {
            return Ok(row);
        }
        repo.find_unique_by_name_any_project(&caller.name)
            .await?
            .ok_or_else(|| NexusError::NotFound(caller.name.clone()))
    }

    /// Rebind a resumed session to a possibly-new `harness_session_id` (when not daemon-owned;
    /// `transport IS NOT NULL` preserves its authoritative native resume key) and refresh its
    /// `client_key`. Liveness is finalized only after the stable runtime binding succeeds.
    async fn rebind_resume(
        &self,
        row: &SessionRow,
        req: &RegisterRequest,
        keep_agent_id: bool,
    ) -> Result<(), NexusError> {
        let canonical_name = req.agent_id.as_ref().and(req.name.as_deref());
        let requested_kind = kind_str(req.locality, req.kind);
        let requested_is_agent = req.kind.unwrap_or(Kind::Agent) == Kind::Agent;
        // A verified system-identity app keeps its stable binding across same-key re-registration.
        let keep_agent_id = requested_is_agent || keep_agent_id;
        let metadata_json =
            metadata_with_access(row.metadata_json.as_deref(), req.access.as_deref())?;
        // Stage metadata without announcing liveness before canonical runtime ownership exists.
        // Daemon-owned runtimes (transport IS NOT NULL) own their native resume key via
        // `set_resume_key` / transport sidecars; hook re-registrations must not clobber it.
        self.store
            .conn
            .execute(
                "UPDATE sessions SET \
                 harness_session_id = CASE WHEN transport IS NOT NULL THEN harness_session_id ELSE ?2 END, \
                 client_key = ?3, agent = ?4, \
                 tier = ?5, kind = ?6, metadata_json = ?7, \
                 agent_id = CASE WHEN ?8 = 1 THEN agent_id ELSE NULL END, \
                 name = CASE WHEN ?9 IS NULL THEN name ELSE ?9 END \
                 WHERE session_id = ?1",
                libsql::params![
                    row.session_id.0.clone(),
                    req.harness_session_id.clone(),
                    nexus_store::client_key::to_stored(&req.client_key),
                    req.harness.as_str().to_string(),
                    tier_str(req.tier).to_string(),
                    requested_kind,
                    metadata_json,
                    i64::from(keep_agent_id),
                    canonical_name
                ],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        if row.is_agent() {
            if let Some(name) = row.name.as_deref() {
                if let Err(error) = DeveloperEvents::new(&self.store)
                    .append_agent_lifecycle(name, &row.session_id, "started", None, now())
                    .await
                {
                    tracing::warn!(
                        target: "nexus::identity",
                        name = name,
                        session = %row.session_id,
                        error = ?error,
                        "failed to append resume-started lifecycle telemetry"
                    );
                } else {
                    self.store.events().session_lifecycle_changed().signal();
                }
            }
        }
        Ok(())
    }

    /// Resolve or create the durable agent row for a compatibility session row, then bind the
    /// current session id as that agent's active runtime.
    async fn bind_agent_runtime(
        &self,
        row: &SessionRow,
        req: &RegisterRequest,
        credential_verified: bool,
        resuming: bool,
        transition: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        disposition: &mut RegistrationDisposition,
    ) -> Result<(AgentId, Option<String>), NexusError> {
        let agents = Agents::new(&self.store);
        let row_name = row.require_name("agent runtime binding")?;
        let agent_id = if let Some(stored_agent_id) = row.agent_id.as_deref() {
            if req
                .agent_id
                .as_ref()
                .is_some_and(|requested| requested.0 != stored_agent_id)
            {
                return Err(NexusError::Invalid(format!(
                    "session {} is bound to {}, not {}",
                    row.session_id,
                    stored_agent_id,
                    req.agent_id.as_ref().expect("checked above").0.as_str()
                )));
            }
            let agent = agents
                .find_by_id(stored_agent_id)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("agent:{stored_agent_id}")))?;
            if agent.disabled_at.is_some() {
                return Err(NexusError::Unauthorized);
            }
            agent.agent_id
        } else if let Some(requested) = req.agent_id.as_ref() {
            if let Some(agent) = agents.find_by_id(&requested.0).await? {
                if agent.disabled_at.is_some() {
                    return Err(NexusError::Unauthorized);
                }
                agent.agent_id
            } else if let Some(existing_by_name) = agents.find_by_name(row_name).await? {
                if existing_by_name.agent_id != requested.0 {
                    return Err(NexusError::DuplicateName(row_name.to_string()));
                }
                existing_by_name.agent_id
            } else {
                if self.runtime_activation.is_some() {
                    disposition
                        .preserve("durable agent creation attempted; coupled identity retained");
                }
                agents
                    .create(NewAgent {
                        agent_id: requested.0.clone(),
                        project: row.project.clone(),
                        name: Some(row_name.to_string()),
                        default_harness: row.agent.clone(),
                        role: row.role.clone(),
                        tier: Some(row.tier.clone()),
                        owner: None,
                    })
                    .await?
            }
        } else {
            let mut matching_agents = agents.find_all_by_name(row_name).await?;
            match matching_agents.len() {
                0 => {
                    let generated = format!("a_{}", row.session_id.0);
                    if self.runtime_activation.is_some() {
                        disposition.preserve("durable agent creation attempted; coupled identity retained");
                    }
                    agents
                        .create(NewAgent {
                            agent_id: generated,
                            project: row.project.clone(),
                            name: Some(row_name.to_string()),
                            default_harness: row.agent.clone(),
                            role: row.role.clone(),
                            tier: Some(row.tier.clone()),
                            owner: None,
                        })
                        .await?
                }
                1 => {
                    let existing = matching_agents.remove(0);
                    if existing.disabled_at.is_some() {
                        return Err(NexusError::Unauthorized);
                    }
                    existing.agent_id
                }
                count => {
                    return Err(NexusError::Ambiguous(format!(
                        "agent name {row_name:?} matches {count} identities; address it by stable agent id"
                    )))
                }
            }
        };

        let credential_id = if credential_verified {
            None
        } else {
            self.enforce_runtime_credential(&agent_id, req).await?
        };

        let runtimes = AgentRuntimes::new(&self.store);
        if let Some(existing_runtime) = runtimes.find_by_runtime_id(&row.session_id.0).await? {
            if existing_runtime.agent_id != agent_id {
                return Err(NexusError::Invalid(format!(
                    "runtime {} is bound to {}, not {}",
                    row.session_id.0, existing_runtime.agent_id, agent_id
                )));
            }
            if !resuming {
                if self.runtime_activation.is_some() {
                    self.activate_registration_runtime(
                        RuntimeActivationRequest::ActivateExisting {
                            runtime_id: row.session_id.clone(),
                            agent_id: AgentId(agent_id.clone()),
                        },
                        transition,
                        disposition,
                    )
                    .await?;
                } else {
                    runtimes.set_active(&row.session_id.0, true).await?;
                }
                runtimes
                    .set_presence(
                        &row.session_id.0,
                        // Preserve the row's current presence; an unset presence revives as online.
                        row.presence
                            .as_deref()
                            .map(|p| presence_from_str(Some(p)))
                            .unwrap_or(Presence::Online),
                    )
                    .await?;
            }
        } else {
            let runtime = NewAgentRuntime {
                runtime_id: row.session_id.0.clone(),
                agent_id: agent_id.clone(),
                harness: row.agent.clone().unwrap_or_else(|| "unknown".into()),
                cwd: row.cwd.clone(),
                transport: row.transport.clone(),
                presence: Some(if resuming {
                    "offline".into()
                } else {
                    row.presence.clone().unwrap_or_else(|| "online".into())
                }),
                active: !resuming,
            };
            if !resuming && self.runtime_activation.is_some() {
                self.activate_registration_runtime(
                    RuntimeActivationRequest::CreateActive(runtime),
                    transition,
                    disposition,
                )
                .await?;
            } else {
                runtimes.create(runtime).await?;
            }
        }

        Ok((AgentId(agent_id), credential_id))
    }

    async fn preflight_requested_agent(
        &self,
        req: &RegisterRequest,
    ) -> Result<Option<PreparedAgentRegistration>, NexusError> {
        let Some(requested) = req.agent_id.as_ref() else {
            return Ok(None);
        };
        let agent = Agents::new(&self.store)
            .find_by_id(&requested.0)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("agent:{}", requested.0)))?;
        if agent.disabled_at.is_some() {
            return Err(NexusError::Unauthorized);
        }
        let credential_id = self
            .enforce_runtime_credential(&agent.agent_id, req)
            .await?
            .ok_or(NexusError::Unauthorized)?;
        Ok(Some(PreparedAgentRegistration {
            agent,
            credential_id,
        }))
    }

    /// Validate the immutable owner of a resumed compatibility row before `rebind_resume` writes
    /// any new native key, client key, or presence. A stored `agent_id` is exclusive: it is never
    /// reinterpreted as a display alias when the durable row is absent.
    async fn preflight_resumed_session(
        &self,
        row: &SessionRow,
        req: &RegisterRequest,
    ) -> Result<(), NexusError> {
        let agents = Agents::new(&self.store);
        if let Some(stored_agent_id) = row.agent_id.as_deref() {
            if req
                .agent_id
                .as_ref()
                .is_some_and(|requested| requested.0 != stored_agent_id)
            {
                return Err(NexusError::Invalid(format!(
                    "session {} is bound to {}, not {}",
                    row.session_id,
                    stored_agent_id,
                    req.agent_id.as_ref().expect("checked above").0
                )));
            }
            let agent = agents
                .find_by_id(stored_agent_id)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("agent:{stored_agent_id}")))?;
            if agent.disabled_at.is_some() {
                return Err(NexusError::Unauthorized);
            }
            if let Some(runtime) = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&row.session_id.0)
                .await?
            {
                if runtime.agent_id != stored_agent_id {
                    return Err(NexusError::Invalid(format!(
                        "runtime {} is bound to {}, not {}",
                        row.session_id, runtime.agent_id, stored_agent_id
                    )));
                }
            }
            return Ok(());
        }

        let expected_agent_id = if let Some(requested) = req.agent_id.as_ref() {
            // The runtime credential already authenticated this exact immutable id. Compatibility
            // aliases are not consulted and therefore cannot make the exact-id path ambiguous.
            requested.0.clone()
        } else {
            let matches = match row.name.as_deref() {
                Some(name) => agents.find_all_by_name(name).await?,
                None => Vec::new(),
            };
            if matches.len() > 1 {
                return Err(NexusError::Ambiguous(format!(
                    "agent name {:?} matches {} identities; address it by stable agent id",
                    row.name.as_deref().unwrap_or("<unnamed>"),
                    matches.len()
                )));
            }
            matches
                .first()
                .map(|agent| agent.agent_id.clone())
                .unwrap_or_else(|| format!("a_{}", row.session_id.0))
        };
        if let Some(runtime) = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&row.session_id.0)
            .await?
        {
            if runtime.agent_id != expected_agent_id {
                return Err(NexusError::Invalid(format!(
                    "runtime {} is bound to {}, not {}",
                    row.session_id, runtime.agent_id, expected_agent_id
                )));
            }
        }
        Ok(())
    }

    async fn enforce_runtime_credential(
        &self,
        agent_id: &str,
        req: &RegisterRequest,
    ) -> Result<Option<String>, NexusError> {
        match req.runtime_credential.as_deref() {
            Some(secret) => self
                .verify_runtime_credential(agent_id, secret)
                .await
                .map(Some),
            None if req.agent_id.is_some() => Err(NexusError::Unauthorized),
            None => Ok(None),
        }
    }

    async fn verify_runtime_credential(
        &self,
        agent_id: &str,
        secret: &str,
    ) -> Result<String, NexusError> {
        let expected = hash_runtime_credential(secret);
        let credentials = AgentCredentials::new(&self.store)
            .find_active(agent_id)
            .await?;
        for credential in credentials {
            if credential.secret_hash == expected
                && scopes_allow_runtime_register(&credential.scopes_json)
            {
                return Ok(credential.credential_id);
            }
        }
        Err(NexusError::Unauthorized)
    }

    async fn agent_id_for_name(&self, name: &str) -> Result<Option<AgentId>, NexusError> {
        let mut matches = Agents::new(&self.store).find_all_by_name(name).await?;
        match matches.len() {
            0 => Ok(None),
            1 => Ok(Some(AgentId(matches.remove(0).agent_id))),
            count => Err(NexusError::Ambiguous(format!(
                "agent name {name:?} matches {count} identities; address it by stable agent id"
            ))),
        }
    }

    /// Atomically rename the compatibility session, durable agent identity, and legacy
    /// name-keyed membership rows that still power thread/topic/group read surfaces.
    async fn rename_identity_refs(
        &self,
        session: Option<&SessionId>,
        project: &str,
        previous: Option<&str>,
        new_name: &str,
        agent_id: Option<&AgentId>,
        evict_agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        let agent_id = agent_id.map(|id| id.0.clone());
        let previous = previous.map(str::to_string);

        if self.store.has_split_authority() {
            self.rename_durable_identity_refs(agent_id.as_deref(), evict_agent_id, new_name)
                .await?;
            if let Err(error) = self
                .rename_transport_identity_refs(
                    session,
                    project,
                    previous.as_deref(),
                    new_name,
                    agent_id.as_deref(),
                    evict_agent_id,
                )
                .await
            {
                if let Err(compensation) = self
                    .compensate_durable_identity_refs(
                        agent_id.as_deref(),
                        previous.as_deref(),
                        evict_agent_id,
                        new_name,
                    )
                    .await
                {
                    return Err(NexusError::Store(format!(
                        "{error}; durable rename compensation failed: {compensation}"
                    )));
                }
                return Err(error);
            }
            return Ok(());
        }

        let tx = self.store.begin_write_txn("identity_rename_refs").await?;

        // admin.assign eviction: the dead previous holder returns to the staged (unnamed)
        // surface in the SAME transaction that binds the name to the assignee, so the name is
        // never observably free in between (no register can steal it mid-assign).
        if let Some(evict) = evict_agent_id {
            tx.execute(
                "UPDATE agents SET name = NULL WHERE agent_id = ?1",
                libsql::params![evict],
            )
            .await?;
            // Also match by the name itself: legacy session rows may predate the agent_id
            // backfill, and the caller has already verified the name's owner is evictable.
            tx.execute(
                "UPDATE sessions SET name = NULL WHERE agent_id = ?1 OR name = ?2",
                libsql::params![evict, new_name],
            )
            .await?;
        }

        if let Some(session) = session {
            tx.execute(
                "UPDATE sessions SET name = ?2 WHERE session_id = ?1",
                libsql::params![session.0.clone(), new_name],
            )
            .await?;
        }

        if let Some(agent_id) = agent_id.as_ref() {
            tx.execute(
                "UPDATE agents SET name = ?2 WHERE agent_id = ?1",
                libsql::params![agent_id.clone(), new_name],
            )
            .await?;
        }

        tx.execute(
            "DELETE FROM thread_members \
             WHERE session_name = ?2 AND thread_id IN ( \
               SELECT thread_id FROM thread_members WHERE session_name = ?1 \
               UNION \
               SELECT thread_id FROM thread_members WHERE agent_id = ?3 \
             )",
            libsql::params![previous.clone(), new_name, agent_id.clone()],
        )
        .await?;
        tx.execute(
            "UPDATE thread_members \
             SET session_name = ?2, agent_id = COALESCE(agent_id, ?3) \
             WHERE session_name = ?1 OR agent_id = ?3",
            libsql::params![previous.clone(), new_name, agent_id.clone()],
        )
        .await?;

        tx.execute(
            "DELETE FROM subscriptions \
             WHERE subscriber_session = ?2 AND topic IN ( \
               SELECT topic FROM subscriptions WHERE subscriber_session = ?1 \
             )",
            libsql::params![previous.clone(), new_name],
        )
        .await?;
        tx.execute(
            "UPDATE subscriptions SET subscriber_session = ?2 WHERE subscriber_session = ?1",
            libsql::params![previous.clone(), new_name],
        )
        .await?;

        if let Some(agent_id) = agent_id.as_deref() {
            tx.execute(
                "UPDATE agent_group_members SET agent_name = ?2 WHERE agent_id = ?1",
                libsql::params![agent_id, new_name],
            )
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    async fn rename_durable_identity_refs(
        &self,
        agent_id: Option<&str>,
        evict_agent_id: Option<&str>,
        new_name: &str,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("identity_rename_durable")
            .await?;
        if let Some(evict) = evict_agent_id {
            tx.execute(
                "UPDATE agents SET name = NULL WHERE agent_id = ?1",
                libsql::params![evict],
            )
            .await?;
        }
        if let Some(agent_id) = agent_id {
            tx.execute(
                "UPDATE agents SET name = ?2 WHERE agent_id = ?1",
                libsql::params![agent_id, new_name],
            )
            .await?;
        }
        tx.commit().await
    }

    async fn rename_transport_identity_refs(
        &self,
        session: Option<&SessionId>,
        _project: &str,
        previous: Option<&str>,
        new_name: &str,
        agent_id: Option<&str>,
        evict_agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("identity_rename_transport")
            .await?;
        if let Some(evict) = evict_agent_id {
            tx.execute(
                "UPDATE sessions SET name = NULL WHERE agent_id = ?1 OR name = ?2",
                libsql::params![evict, new_name],
            )
            .await?;
        }
        if let Some(session) = session {
            tx.execute(
                "UPDATE sessions SET name = ?2 WHERE session_id = ?1",
                libsql::params![session.0.clone(), new_name],
            )
            .await?;
        }
        tx.execute(
            "DELETE FROM thread_members
             WHERE session_name = ?2 AND thread_id IN (
               SELECT thread_id FROM thread_members WHERE session_name = ?1
               UNION
               SELECT thread_id FROM thread_members WHERE agent_id = ?3
             )",
            libsql::params![previous, new_name, agent_id],
        )
        .await?;
        tx.execute(
            "UPDATE thread_members
             SET session_name = ?2, agent_id = COALESCE(agent_id, ?3)
             WHERE session_name = ?1 OR agent_id = ?3",
            libsql::params![previous, new_name, agent_id],
        )
        .await?;
        tx.execute(
            "DELETE FROM subscriptions
             WHERE subscriber_session = ?2 AND topic IN (
               SELECT topic FROM subscriptions WHERE subscriber_session = ?1
             )",
            libsql::params![previous, new_name],
        )
        .await?;
        tx.execute(
            "UPDATE subscriptions SET subscriber_session = ?2 WHERE subscriber_session = ?1",
            libsql::params![previous, new_name],
        )
        .await?;
        if let Some(agent_id) = agent_id {
            tx.execute(
                "UPDATE agent_group_members SET agent_name = ?2 WHERE agent_id = ?1",
                libsql::params![agent_id, new_name],
            )
            .await?;
        }
        tx.commit().await
    }

    async fn compensate_durable_identity_refs(
        &self,
        agent_id: Option<&str>,
        previous: Option<&str>,
        evict_agent_id: Option<&str>,
        new_name: &str,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("identity_rename_compensate")
            .await?;
        if let Some(agent_id) = agent_id {
            tx.execute(
                "UPDATE agents SET name = ?2 WHERE agent_id = ?1",
                libsql::params![agent_id, previous],
            )
            .await?;
        }
        if let Some(evict) = evict_agent_id {
            tx.execute(
                "UPDATE agents SET name = ?2 WHERE agent_id = ?1",
                libsql::params![evict, new_name],
            )
            .await?;
        }
        tx.commit().await
    }

    /// Liveness gate for `admin.assign` takeover: a holder is live when it is not dead-marked
    /// AND has an online session or an active runtime. Dead-marked holders are takeable
    /// regardless of stale presence rows.
    async fn holder_is_live(&self, agent_id: &str) -> Result<bool, NexusError> {
        let (lifecycle, _) = Agents::new(&self.store).lifecycle_for_id(agent_id).await?;
        if lifecycle.as_deref() == Some("dead") {
            return Ok(false);
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT 1 FROM sessions WHERE agent_id = ?1 AND presence IN ('online', 'busy') LIMIT 1",
                libsql::params![agent_id],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        if rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
            .is_some()
        {
            return Ok(true);
        }
        Ok(AgentRuntimes::new(&self.store)
            .active_for_agent(agent_id)
            .await?
            .is_some())
    }

    async fn session_for_agent_id(&self, agent_id: &str) -> Result<Option<SessionRow>, NexusError> {
        let sessions = Sessions::new(&self.store);
        match sessions.active_runtime_session_for_agent(agent_id).await? {
            Some(row) => Ok(Some(row)),
            None => sessions.find_by_agent_id(agent_id).await,
        }
    }

    async fn project_identity_upserted_best_effort<F, Fut>(
        &self,
        agent_id: &str,
        expected_version: u64,
        sync_handle: &AgentIdentitySyncHandle,
        mut before_emit: F,
    ) where
        F: FnMut() -> Fut,
        Fut: Future<Output = ()>,
    {
        const MAX_REREAD_ATTEMPTS: usize = 8;
        for _attempt in 0..MAX_REREAD_ATTEMPTS {
            if sync_handle.state().version.load(Ordering::SeqCst) != expected_version {
                return;
            }
            let agent = match Agents::new(&self.store).find_by_id(agent_id).await {
                Ok(Some(row)) => row,
                Ok(None) => return,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::gateway_projection",
                        agent_id,
                        %error,
                        "failed to reload renamed identity projection payload"
                    );
                    return;
                }
            };
            let payload = match identity_upserted_payload(&self.store, &agent).await {
                Ok(payload) => payload,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::gateway_projection",
                        agent_id,
                        %error,
                        "failed to load renamed identity access grants"
                    );
                    return;
                }
            };

            before_emit().await;

            let _publish_guard = sync_handle.state().publish_lock.lock().await;
            if sync_handle.state().version.load(Ordering::SeqCst) != expected_version {
                return;
            }
            let current_agent = match Agents::new(&self.store).find_by_id(agent_id).await {
                Ok(Some(row)) => row,
                Ok(None) => return,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::gateway_projection",
                        agent_id,
                        %error,
                        "failed to verify renamed identity before projection emission"
                    );
                    return;
                }
            };
            if current_agent != agent {
                continue;
            }
            self.events
                .project(GatewayProjectionEffect {
                    event_id: format!("identity:{agent_id}:{}", new_binding_id()),
                    occurred_at: now(),
                    kind: GatewayProjectionKind::IdentityUpserted,
                    payload,
                })
                .await;
            return;
        }
    }

    async fn admin_rename_inner<F1, Fut1, F2, Fut2>(
        &self,
        req: AdminRenameRequest,
        before_reload: F1,
        before_emit: F2,
    ) -> Result<AdminRenameResponse, NexusError>
    where
        F1: FnOnce() -> Fut1,
        Fut1: Future<Output = ()>,
        F2: FnMut() -> Fut2,
        Fut2: Future<Output = ()>,
    {
        let source = req.source.trim();
        let new_name = req.target.trim().to_string();
        if source.is_empty() {
            return Err(NexusError::Invalid(
                "source must not be empty (usage: nexus admin rename <source> <new-name>)".into(),
            ));
        }
        if new_name.is_empty() {
            return Err(NexusError::Invalid(
                "target name must not be empty (usage: nexus admin rename <source> <new-name>)"
                    .into(),
            ));
        }
        if new_name.contains('@') {
            return Err(NexusError::Invalid(
                "local agent name must not contain '@' (`name@node` is reserved for linked remote agents)".into(),
            ));
        }

        let (resolved_row, resolved_agent) = self.resolve_admin_rename_source(source).await?;
        let agent_id = AgentId(resolved_agent.agent_id.clone());
        let sync_handle = self.agent_identity_sync_state(&agent_id.0);

        let (previous, session_id, committed_version) = {
            let _mutation_guard = sync_handle.state().mutation_lock.lock().await;
            let agent = Agents::new(&self.store)
                .find_by_id(&agent_id.0)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("agent id {}", agent_id.0)))?;
            let row = if source.starts_with("s_") {
                let sid = resolved_row
                    .as_ref()
                    .map(|row| row.session_id.clone())
                    .unwrap_or_else(|| SessionId(source.to_string()));
                let row = Sessions::new(&self.store)
                    .find_by_session_id(&sid)
                    .await?
                    .ok_or_else(|| NexusError::NotFound(format!("session id {source}")))?;
                Some(row)
            } else {
                self.session_for_agent_id(&agent.agent_id).await?
            };
            if !source.starts_with("a_")
                && !source.starts_with("s_")
                && agent.name.as_deref() != Some(source)
                && row.as_ref().and_then(|row| row.name.as_deref()) != Some(source)
            {
                return Err(NexusError::NotFound(source.to_string()));
            }
            let session_id = row.as_ref().map(|row| row.session_id.clone());
            let previous = agent
                .name
                .clone()
                .or_else(|| row.as_ref().and_then(|row| row.name.clone()));
            if previous.as_deref() == Some(new_name.as_str()) {
                return Ok(AdminRenameResponse {
                    agent_id,
                    session_id,
                    name: new_name,
                    previous,
                });
            }

            self.ensure_rename_target_available(&new_name, session_id.as_ref(), Some(&agent_id))
                .await?;
            self.rename_identity_refs(
                session_id.as_ref(),
                &agent.project,
                previous.as_deref(),
                &new_name,
                Some(&agent_id),
                None,
            )
            .await?;
            let committed_version = sync_handle.state().version.fetch_add(1, Ordering::SeqCst) + 1;
            self.append_admin_rename_lifecycle_best_effort(
                row.as_ref(),
                &new_name,
                serde_json::json!({
                    "oldName": previous.clone(),
                    "previous": previous.clone(),
                    "newName": new_name.clone(),
                }),
            )
            .await;
            (previous, session_id, committed_version)
        };

        if let Some(session_id) = session_id.as_ref() {
            let _publish_guard = sync_handle.state().publish_lock.lock().await;
            if sync_handle.state().version.load(Ordering::SeqCst) == committed_version {
                if let Ok(Some(current_agent)) = Agents::new(&self.store).find_by_id(&agent_id.0).await {
                    self.events
                        .emit(WsEvent::AgentSpawned {
                            session_id: SessionId(session_id.0.clone()),
                            name: current_agent.name.or_else(|| Some(new_name.clone())),
                            agent_id: Some(agent_id.0.clone()),
                        })
                        .await;
                }
            }
        } else {
            before_reload().await;
            self.project_identity_upserted_best_effort(
                &agent_id.0,
                committed_version,
                &sync_handle,
                before_emit,
            )
            .await;
        }

        Ok(AdminRenameResponse {
            agent_id,
            session_id,
            name: new_name,
            previous,
        })
    }

    #[doc(hidden)]
    pub async fn admin_rename_with_hooks(
        &self,
        _caller: &Caller,
        req: AdminRenameRequest,
        before_reload: impl FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send,
        before_emit: impl FnMut() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send,
    ) -> PortResult<AdminRenameResponse> {
        to_port(
            self.admin_rename_inner(req, before_reload, before_emit)
                .await,
        )
    }

    /// Resolve an admin-facing token once, with immutable ids taking precedence over mutable
    /// aliases. An id-shaped display name remains a compatibility fallback only when no durable
    /// identity owns that exact id.
    async fn resolve_admin_agent_token(&self, token: &str) -> Result<AgentRow, NexusError> {
        let agents = Agents::new(&self.store);
        if token.starts_with("a_") {
            if let Some(agent) = agents.find_by_id(token).await? {
                return Ok(agent);
            }
        }
        let mut matches = agents.find_all_by_name(token).await?;
        match matches.len() {
            0 => Err(NexusError::NotFound(format!("agent {token}"))),
            1 => Ok(matches.remove(0)),
            count => Err(NexusError::Ambiguous(format!(
                "agent name {token:?} matches {count} identities; address it by stable agent id"
            ))),
        }
    }

    async fn resolve_admin_rename_source(
        &self,
        source: &str,
    ) -> Result<(Option<SessionRow>, AgentRow), NexusError> {
        let sessions = Sessions::new(&self.store);
        let agents = Agents::new(&self.store);
        if source.starts_with("s_") {
            let row = sessions
                .find_by_session_id(&SessionId(source.to_string()))
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("session id {source}")))?;
            let agent_id = match row.agent_id.as_deref() {
                Some(agent_id) => agent_id.to_string(),
                None => {
                    let name = row.require_name("admin rename")?;
                    self.resolve_admin_agent_token(name).await?.agent_id
                }
            };
            let agent = agents
                .find_by_id(&agent_id)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("agent id {agent_id}")))?;
            return Ok((Some(row), agent));
        }

        if source.starts_with("a_") {
            let agent = self.resolve_admin_agent_token(source).await?;
            let row = self.session_for_agent_id(&agent.agent_id).await?;
            return Ok((row, agent));
        }

        match self.resolve_admin_agent_token(source).await {
            Ok(agent) => {
                let row = self.session_for_agent_id(&agent.agent_id).await?;
                return Ok((row, agent));
            }
            Err(NexusError::NotFound(_)) => {}
            Err(error) => return Err(error),
        }

        let row = sessions
            .find_unique_by_name_any_project(source)
            .await?
            .ok_or_else(|| NexusError::NotFound(source.to_string()))?;
        let agent_id = match row.agent_id.as_deref() {
            Some(agent_id) => agent_id.to_string(),
            None => {
                let name = row.require_name("admin rename")?;
                self.resolve_admin_agent_token(name).await?.agent_id
            }
        };
        let agent = agents
            .find_by_id(&agent_id)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("agent id {agent_id}")))?;
        Ok((Some(row), agent))
    }

    async fn ensure_rename_target_available(
        &self,
        target: &str,
        session_id: Option<&SessionId>,
        agent_id: Option<&AgentId>,
    ) -> Result<(), NexusError> {
        if let Some(agent) = Agents::new(&self.store).find_by_name(target).await? {
            let same_agent = agent_id.is_some_and(|agent_id| agent.agent_id == agent_id.0.as_str());
            if !same_agent {
                return Err(NexusError::DuplicateName(format!("{target} already bound")));
            }
        }
        if let Some(session) = Sessions::new(&self.store)
            .find_by_name_any_project(target)
            .await?
        {
            if !matches!(session_id, Some(session_id) if session.session_id == *session_id) {
                return Err(NexusError::DuplicateName(format!("{target} already bound")));
            }
        }
        Ok(())
    }

    async fn touch_runtime_presence(
        &self,
        session: &SessionId,
        presence: Presence,
    ) -> Result<(), NexusError> {
        let runtimes = AgentRuntimes::new(&self.store);
        if runtimes.find_by_runtime_id(&session.0).await?.is_some() {
            runtimes.set_presence(&session.0, presence).await?;
        }
        Ok(())
    }

    /// Emit a metadata-only developer lifecycle event for agent registrations/resumes. Human
    /// sessions remain outside the `sys.agent.lifecycle` stream.
    async fn append_agent_lifecycle(
        &self,
        row: &SessionRow,
        lifecycle: &str,
    ) -> Result<(), NexusError> {
        if !row.is_agent() {
            return Ok(());
        }
        if let Some(name) = row.name.as_deref() {
            DeveloperEvents::new(&self.store)
                .append_agent_lifecycle(name, &row.session_id, lifecycle, None, now())
                .await?;
            self.store.events().session_lifecycle_changed().signal();
        }
        Ok(())
    }

    /// Best-effort wrapper for registration lifecycle telemetry. Registration/resume is the
    /// load-bearing bus path; a developer-event hiccup must never block it.
    async fn append_agent_lifecycle_best_effort(&self, row: &SessionRow, lifecycle: &str) {
        if let Err(error) = self.append_agent_lifecycle(row, lifecycle).await {
            tracing::warn!(
                target: "nexus::identity",
                name = %row.display_name(),
                session = %row.session_id,
                lifecycle,
                error = ?error,
                "failed to append identity lifecycle telemetry"
            );
        }
    }

    async fn append_agent_lifecycle_with_data_best_effort(
        &self,
        row: &SessionRow,
        agent_name: &str,
        lifecycle: &str,
        data: serde_json::Value,
    ) {
        if !row.is_agent() {
            return;
        }
        let data_json = match serde_json::to_string(&data) {
            Ok(data_json) => data_json,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::identity",
                    name = agent_name,
                    session = %row.session_id,
                    lifecycle,
                    error = ?error,
                    "failed to encode identity lifecycle telemetry"
                );
                return;
            }
        };
        if let Err(error) = DeveloperEvents::new(&self.store)
            .append_agent_lifecycle_with_data(
                agent_name,
                &row.session_id,
                lifecycle,
                None,
                Some(&data_json),
                now(),
            )
            .await
        {
            tracing::warn!(
                target: "nexus::identity",
                name = agent_name,
                session = %row.session_id,
                lifecycle,
                error = ?error,
                "failed to append identity lifecycle telemetry"
            );
            return;
        }
        self.store.events().session_lifecycle_changed().signal();
    }

    async fn append_admin_rename_lifecycle_best_effort(
        &self,
        row: Option<&SessionRow>,
        agent_name: &str,
        data: serde_json::Value,
    ) {
        if row.is_some_and(|row| !row.is_agent()) {
            return;
        }
        let data_json = match serde_json::to_string(&data) {
            Ok(data_json) => data_json,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::identity",
                    name = agent_name,
                    error = ?error,
                    "failed to encode admin rename lifecycle telemetry"
                );
                return;
            }
        };
        if let Err(error) = DeveloperEvents::new(&self.store)
            .append(NewDeveloperEvent {
                topic: AGENT_LIFECYCLE_TOPIC.to_string(),
                kind: "agent_lifecycle".to_string(),
                message_id: None,
                thread_name: None,
                dm_name: None,
                from_name: None,
                agent_name: Some(agent_name.to_string()),
                session_id: row.map(|row| row.session_id.0.clone()),
                lifecycle: Some("rename".to_string()),
                current_work: None,
                data_json: Some(data_json),
                created_at: now(),
            })
            .await
        {
            tracing::warn!(
                target: "nexus::identity",
                name = agent_name,
                error = ?error,
                "failed to append admin rename lifecycle telemetry"
            );
            return;
        }
        self.store.events().session_lifecycle_changed().signal();
    }
}

fn metadata_with_access(
    existing: Option<&str>,
    access: Option<&str>,
) -> Result<Option<String>, NexusError> {
    let Some(access) = access else {
        return Ok(existing.map(str::to_string));
    };
    let mut metadata = match existing {
        Some(raw) => serde_json::from_str::<serde_json::Value>(raw)
            .map_err(|error| NexusError::Invalid(format!("invalid session metadata: {error}")))?,
        None => serde_json::json!({}),
    };
    let object = metadata
        .as_object_mut()
        .ok_or_else(|| NexusError::Invalid("session metadata must be a JSON object".into()))?;
    object.insert("access".into(), serde_json::Value::String(access.into()));
    serde_json::to_string(&metadata)
        .map(Some)
        .map_err(|error| NexusError::Internal(format!("encode session metadata: {error}")))
}

/// Whether a runtime credential's scopes let it register (`runtime:register`). Shared with the
/// daemon's system-identity registry so both decide "usable" the same way.
pub fn scopes_allow_runtime_register(scopes_json: &str) -> bool {
    serde_json::from_str::<Vec<String>>(scopes_json)
        .map(|scopes| scopes.iter().any(|scope| scope == "runtime:register"))
        .unwrap_or(false)
}

#[async_trait]
impl IdentityPort for Identity {
    async fn register(&self, mut req: RegisterRequest) -> PortResult<RegisterResponse> {
        let mut disposition = RegistrationDisposition::default();
        let result: Result<RegisterResponse, NexusError> = async {
            let requested_kind = kind_str(req.locality, req.kind);
            let requested_nature = req.kind.unwrap_or(Kind::Agent);
            // T-898: an `app` registration may bind a durable id only as a system identity, proven
            // by that identity's own runtime credential (verified in preflight below). Every other
            // non-agent binding, including an app that presents no credential, stays refused.
            let app_binding = requested_nature == Kind::App
                && req.agent_id.is_some()
                && req.runtime_credential.is_some();
            if requested_nature != Kind::Agent && req.agent_id.is_some() && !app_binding {
                return Err(NexusError::Invalid(
                    "only agent registrations may bind an agent_id".into(),
                ));
            }
            // Tier `system` (Owner 12-10) belongs only to system identities: an app proving one may
            // ask for `system` (or `agent`, as SDKs before the system tier do) and always lands as
            // `system`; it never registers as admin. No other registration may claim `system`.
            if app_binding && req.tier == Tier::Admin {
                return Err(NexusError::Invalid(
                    "a system identity never registers as admin".into(),
                ));
            }
            if !app_binding && req.tier == Tier::System {
                return Err(NexusError::Invalid(
                    "tier system belongs only to system identities".into(),
                ));
            }
            let transition = Arc::new(self.store.lock_presence_transition().await);
            let prepared_agent = self.preflight_requested_agent(&req).await?;
            if app_binding
                && !prepared_agent.as_ref().is_some_and(|prepared| {
                    agent_metadata_is_system_identity(prepared.agent.metadata_json.as_deref())
                })
            {
                return Err(NexusError::Unauthorized);
            }
            if app_binding {
                req.tier = Tier::System;
            }
            if let Some(canonical_name) = prepared_agent
                .as_ref()
                .and_then(|prepared| prepared.agent.name.clone())
            {
                // Immutable identity wins over a stale pre-rename label supplied by the runtime.
                // Persist and return the durable canonical alias rather than creating a second
                // compatibility name for the same agent.
                req.name = Some(canonical_name);
            }
            let credential_verified = prepared_agent.is_some();
            let mut captured = None;
            let outcome = if self.runtime_activation.is_some() {
                match resolve_register_captured(&self.store, &req).await? {
                    CapturedRegisterOutcome::Resumed(row) => RegisterOutcome::Resumed(row),
                    CapturedRegisterOutcome::Created(receipt) => {
                        let row = receipt.row().clone();
                        captured = Some(receipt);
                        RegisterOutcome::Created(row)
                    }
                }
            } else {
                resolve_register(&self.store, &req).await?
            };
            let staged_session_id = match &outcome {
                RegisterOutcome::Created(row) => Some(row.session_id.clone()),
                RegisterOutcome::Resumed(_) => None,
            };
            let generated_agent_id = staged_session_id.as_ref().and_then(|session_id| {
                (requested_nature == Kind::Agent && req.agent_id.is_none())
                    .then(|| format!("a_{}", session_id.0))
            });

            let completion: Result<(RegisterResponse, Option<String>), NexusError> = async {
            let (session_id, lifecycle, publish_resume_status, publish_spawn, resumed_pre_state) = match outcome {
                RegisterOutcome::Resumed(row) => {
                    if row.entity_kind()? != (req.locality, requested_nature) {
                        return Err(NexusError::Invalid(format!(
                            "registered client key belongs to session kind {}, not {requested_kind}",
                            row.kind
                        )));
                    }
                    if row.is_agent() {
                        self.preflight_resumed_session(&row, &req).await?;
                    } else {
                        // Older builds could persist an agent binding/runtime on a human browser
                        // session. Kind is the authority: remove only that disposable runtime;
                        // the durable agent and all of its real runtimes remain intact.
                        if let Some(activation) = self.runtime_activation.as_ref() {
                            let operation = NonAgentResumeOperation::new(self.store.clone(), &row)?;
                            match activation.cleanup_non_agent_residue(operation, transition.clone()).await? {
                                SelectedRuntimeResidueCleanup::Removed | SelectedRuntimeResidueCleanup::AlreadyAbsent => {}
                                SelectedRuntimeResidueCleanup::BindingChanged => return Err(NexusError::Invalid(
                                    "non-agent resume selection changed; runtime and Session repair not completed".into(),
                                )),
                            }
                        } else {
                            AgentRuntimes::new(&self.store)
                                .remove_non_agent_residue(&row.session_id.0)
                                .await?;
                        }
                    }
                    let pre_runtime = if row.is_agent() {
                        AgentRuntimes::new(&self.store)
                            .find_by_runtime_id(&row.session_id.0)
                            .await?
                    } else {
                        None
                    };
                    let has_active_siblings = match pre_runtime.as_ref() {
                        Some(rt) => !AgentRuntimes::new(&self.store)
                            .active_sibling_runtime_pairs(&rt.agent_id, &rt.runtime_id)
                            .await?
                            .is_empty(),
                        None => false,
                    };
                    if app_binding {
                        let requested = &prepared_agent.as_ref().expect("app binding preflighted").agent.agent_id;
                        if row.agent_id.as_deref().is_some_and(|stored| stored != requested) {
                            return Err(NexusError::Invalid(format!(
                                "session {} is bound to another identity, not {requested}",
                                row.session_id
                            )));
                        }
                    }
                    let publish = row.presence.as_deref() != Some("online");
                    self.rebind_resume(&row, &req, app_binding).await?;
                    if app_binding && row.agent_id.is_none() {
                        let requested = &prepared_agent.as_ref().expect("app binding preflighted").agent.agent_id;
                        Sessions::new(&self.store).set_agent_id(&row.session_id, requested).await?;
                    }
                    (
                        row.session_id.clone(),
                        "resume",
                        publish,
                        false,
                        Some((row, pre_runtime, has_active_siblings)),
                    )
                }
                RegisterOutcome::Created(row) => {
                    // An explicit immutable identity is already fully preflighted. Stamp it on the
                    // staged compatibility row before runtime creation so no post-runtime write can
                    // fail and leave the newly active runtime detached from its session.
                    if row.is_agent() || app_binding {
                        if let Some(prepared) = prepared_agent.as_ref() {
                            self.stamp_registration_agent(
                                &row.session_id, &prepared.agent.agent_id, &mut captured, &mut disposition,
                            )
                                .await?;
                        }
                    }
                    (row.session_id, "register", false, true, None)
                }
            };
            let row = Sessions::new(&self.store)
                .find_by_session_id(&session_id)
                .await?
                .ok_or_else(|| NexusError::NotFound(session_id.0.clone()))?;
            let (agent_id, bound_credential_id) = if row.is_agent() {
                let (agent_id, credential_id) = self
                    .bind_agent_runtime(&row, &req, credential_verified, !publish_spawn, &transition, &mut disposition)
                    .await?;
                // Stamp the durable identity on an agent session itself. Human principals are
                // durable session identities, but never become agent identities or runtimes.
                if row.agent_id.as_deref() != Some(agent_id.0.as_str()) {
                    self.stamp_registration_agent(
                        &row.session_id, &agent_id.0, &mut captured, &mut disposition,
                    )
                        .await?;
                }
                // T-1656: Persist durable continuity capsules for externally drained service
                // agents (`harness=other`, `transport=None`, e.g. build-queue / box-outbox) so
                // their registered client_key survives daemon restarts on split-authority stores.
                if self.store.has_split_authority()
                    && row.agent.as_deref() == Some("other")
                    && row.transport.is_none()
                {
                    if let Some(client_key) = row.client_key.clone() {
                        IdentitySessions::new(&self.store)
                            .upsert(NewIdentitySession {
                                runtime_id: row.session_id.0.clone(),
                                agent_id: agent_id.0.clone(),
                                project: row.project.clone(),
                                harness: "other".to_string(),
                                mode: "external".to_string(),
                                backend: None,
                                cwd: row.cwd.clone(),
                                native_resume_key: None,
                                client_key: Some(client_key),
                            })
                            .await?;
                    }
                }
                (Some(agent_id), credential_id)
            } else {
                (None, None)
            };
            // A verified system-identity app reports its established stable id in the receipt; it
            // is never an agent runtime, so the runtime binding above stays untouched.
            let response_agent_id = agent_id.clone().or_else(|| {
                app_binding
                    .then(|| prepared_agent.as_ref().map(|p| AgentId(p.agent.agent_id.clone())))
                    .flatten()
            });
            let mut should_project_binding = false;
            if let Some((pre_row, pre_runtime, has_active_siblings)) = resumed_pre_state.as_ref() {
                // The exact stable binding is committed before either representation becomes
                // live. Human resumes refresh only their session, never an agent runtime.
                let canonical_name = req.agent_id.as_ref().and(req.name.as_deref());
                let expected_metadata =
                    metadata_with_access(pre_row.metadata_json.as_deref(), req.access.as_deref())?;
                let session_changed =
                    pre_row.agent_id.as_deref() != agent_id.as_ref().map(|id| id.0.as_str())
                        || pre_row.presence.as_deref() != Some("online")
                        || canonical_name
                            .is_some_and(|name| pre_row.name.as_deref() != Some(name))
                        || pre_row.agent.as_deref() != Some(req.harness.as_str())
                        || pre_row.kind != requested_kind
                        || pre_row.tier != tier_str(req.tier)
                        || (pre_row.transport.is_none()
                            && pre_row.harness_session_id.as_deref()
                                != Some(req.harness_session_id.as_str()))
                        || expected_metadata != pre_row.metadata_json;

                Sessions::new(&self.store).touch_heartbeat(&session_id).await?;
                if pre_row.presence.as_deref() != Some("online") {
                    Sessions::new(&self.store)
                        .set_presence(&session_id, Presence::Online)
                        .await?;
                }
                if let Some(agent_id) = agent_id.as_ref() {
                    let runtime_needs_activation = pre_runtime.as_ref().is_none_or(|rt| {
                        !rt.active || rt.stopped_at.is_some() || *has_active_siblings
                    });
                    let runtime_needs_presence_online = pre_runtime
                        .as_ref()
                        .is_none_or(|rt| rt.presence.as_deref() != Some("online"));
                    let runtime_changed = pre_runtime.as_ref().is_none_or(|rt| {
                        rt.agent_id != agent_id.0 || rt.presence.as_deref() != Some("online")
                    });

                    let runtimes = AgentRuntimes::new(&self.store);
                    if runtime_needs_activation {
                        if self.runtime_activation.is_some() {
                            self.activate_registration_runtime(
                                RuntimeActivationRequest::ActivateExisting {
                                    runtime_id: session_id.clone(),
                                    agent_id: agent_id.clone(),
                                },
                                &transition,
                                &mut disposition,
                            )
                            .await?;
                        } else {
                            runtimes.set_active(&session_id.0, true).await?;
                        }
                    }
                    if runtime_needs_presence_online {
                        runtimes.set_presence(&session_id.0, Presence::Online).await?;
                    }
                    should_project_binding =
                        session_changed || runtime_changed || runtime_needs_activation;
                }
            }
            if publish_spawn {
                if let Err(error) = Sessions::new(&self.store)
                    .finalize_staged_registration(&row)
                    .await
                {
                    tracing::warn!(
                        target: "nexus::identity",
                        session = %row.session_id,
                        error = ?error,
                        "failed to publish staged registration lifecycle telemetry"
                    );
                }
            }
            if publish_spawn && row.is_agent() {
                // Publish the first spawn only after the stable identity and runtime binding have
                // committed. Gateway runtime projections require the durable agent id; emitting
                // the pre-bind session row would create an unprocessable ordered poison event.
                self.events
                    .emit(WsEvent::AgentSpawned {
                        session_id: SessionId(row.session_id.0.clone()),
                        name: row.name.clone(),
                        agent_id: agent_id.as_ref().map(|id| id.0.clone()),
                    })
                    .await;
            }
            self.append_agent_lifecycle_best_effort(&row, lifecycle)
                .await;
            if publish_resume_status && row.is_agent() {
                self.events
                    .emit(WsEvent::AgentStatus {
                        session_id: row.session_id.clone(),
                        presence: Presence::Online,
                        paused: row.paused,
                    })
                    .await;
            }
            if should_project_binding {
                if let Some(agent_id) = &agent_id {
                    self.events.project_runtime_binding(&session_id, agent_id).await;
                }
            }
            Ok((
                RegisterResponse {
                    agent_id: response_agent_id,
                    session_id,
                    directive: startup_directive(),
                },
                bound_credential_id,
            ))
            }
            .await;

            match completion {
                Ok((response, bound_credential_id)) => {
                    let credential_id = prepared_agent
                        .as_ref()
                        .map(|prepared| prepared.credential_id.as_str())
                        .or(bound_credential_id.as_deref());
                    if let Some(credential_id) = credential_id {
                        if let Err(error) = AgentCredentials::new(&self.store)
                            .touch_last_used(credential_id)
                            .await
                        {
                            tracing::warn!(
                                target: "nexus::identity",
                                credential_id,
                                error = ?error,
                                "failed to update registration credential audit timestamp"
                            );
                        }
                    }
                    Ok(response)
                }
                Err(error) => {
                    let Some(session_id) = staged_session_id else {
                        return Err(error);
                    };
                    if let Some(activation) = self.runtime_activation.as_ref() {
                        if disposition.cleanup_vetoed() {
                            return Err(error);
                        }
                        // Only a fresh insertion supplies this receipt. Absence validation and
                        // reservation-lane ownership belong to the delegate, not a caller reread.
                        let staged = captured.expect("managed fresh insertion receipt");
                        return match activation.cleanup_unbound_registration(staged, transition.clone()).await {
                            Ok(SelectedStagedSessionCleanup::Removed | SelectedStagedSessionCleanup::AlreadyAbsent) => Err(error),
                            Ok(SelectedStagedSessionCleanup::SelectionChanged) => {
                                disposition.selection_changed();
                                Err(error)
                            }
                            Err(cleanup) => Err(NexusError::Internal(format!(
                                "{error}; registration retained; selected cleanup failed or uncertain: {cleanup}"
                            ))),
                        };
                    }
                    if let Err(cleanup) = AgentRuntimes::new(&self.store)
                        .remove_staged_registration(
                            &session_id.0,
                            generated_agent_id.as_deref(),
                        )
                        .await
                    {
                        return Err(NexusError::Store(format!(
                            "{error}; identity registration rollback failed: {cleanup}"
                        )));
                    }
                    if let Err(cleanup) = Sessions::new(&self.store)
                        .remove_staged_registration(&session_id)
                        .await
                    {
                        return Err(NexusError::Store(format!(
                            "{error}; session registration rollback failed: {cleanup}"
                        )));
                    }
                    Err(error)
                }
            }
        }
        .await;
        to_port(result).map_err(|mut error| {
            if let Some(context) = disposition.context {
                error
                    .message
                    .push_str(&format!("; registration retained/partial: {context}"));
            }
            error
        })
    }

    async fn whoami(&self, caller: &Caller) -> PortResult<Whoami> {
        let result: Result<Whoami, NexusError> = async {
            let row = self.row_for(caller).await?;
            let mut who = whoami_from_row(&row);
            if !row.is_agent() {
                who.agent_id = None;
                // Only a verified system identity's app binding is echoed; unbound and legacy app
                // rows stay anonymous.
                if let Some(stored) = row.agent_id.as_deref() {
                    if let Some(agent) = Agents::new(&self.store).find_by_id(stored).await? {
                        if agent_metadata_is_system_identity(agent.metadata_json.as_deref()) {
                            who.agent_id = Some(AgentId(agent.agent_id));
                        }
                    }
                }
                return Ok(who);
            }
            who.agent_id = caller
                .agent_id
                .clone()
                .or_else(|| row.agent_id.clone().map(AgentId));
            if who.agent_id.is_none() && row.is_agent() {
                if let Some(name) = row.name.as_deref() {
                    who.agent_id = self.agent_id_for_name(name).await?;
                }
            }
            if let Some(agent_id) = who.agent_id.as_ref() {
                if let Some(agent) = Agents::new(&self.store).find_by_id(&agent_id.0).await? {
                    who.name = agent.name.or(who.name);
                }
            }
            Ok(who)
        }
        .await;
        to_port(result)
    }

    async fn resolve(&self, project: &str, name_or_id: &str) -> PortResult<Caller> {
        let result: Result<Caller, NexusError> = async {
            let agents = Agents::new(&self.store);
            let agent_ref = AgentRef::parse(name_or_id);
            let resolved_agent = match agents.resolve_ref(project, &agent_ref, true).await {
                Err(NexusError::NotFound(_)) if matches!(agent_ref, AgentRef::Id(_)) => {
                    // An id-shaped display alias remains a compatibility fallback only when no
                    // immutable id owns the token. An existing stable id always wins.
                    agents
                        .resolve_ref(project, &AgentRef::Name(name_or_id.to_string()), true)
                        .await
                }
                resolved => resolved,
            };
            match resolved_agent {
                Ok(agent) => {
                    let row = self
                        .session_for_agent_id(&agent.agent_id)
                        .await?
                        .ok_or_else(|| {
                            NexusError::NotFound(format!(
                                "agent id {} has no runtime session",
                                agent.agent_id
                            ))
                        })?;
                    let mut caller = caller_from_row(&row);
                    if let Some(name) = agent.name {
                        caller.name = name;
                    }
                    caller.agent_id = Some(AgentId(agent.agent_id));
                    Ok(caller)
                }
                Err(NexusError::NotFound(_)) => {
                    let row = Sessions::new(&self.store)
                        .find_unique_by_name_any_project(name_or_id)
                        .await?
                        .ok_or_else(|| NexusError::NotFound(name_or_id.to_string()))?;
                    Ok(caller_from_row(&row))
                }
                Err(error) => Err(error),
            }
        }
        .await;
        to_port(result)
    }

    async fn members(
        &self,
        _caller: &Caller,
        req: MemberListRequest,
    ) -> PortResult<MemberListResponse> {
        let result: Result<MemberListResponse, NexusError> = async {
            let repo = Sessions::new(&self.store);
            let rows = match req.project.as_deref() {
                Some(project) => repo.list(project).await?,
                None => repo.list_all().await?,
            };
            let ts = now();
            let include_offline = req.include_offline.unwrap_or(false);
            let include_dead = req.include_dead.unwrap_or(false);
            let mut members = Vec::new();
            for row in rows {
                let (locality, nature) = row.entity_kind()?;
                if nature != Kind::Agent && locality == Locality::Local {
                    continue;
                }
                let access = row.access()?;
                // A stale heartbeat downgrades effective presence to offline (backend §8).
                // Birth counts as the first heartbeat: fresh launches must not
                // read as offline before their harness's first own heartbeat.
                let stale = is_stale(
                    row.last_heartbeat.or(Some(row.created_at)),
                    ts,
                    self.heartbeat_ttl_ms,
                );
                let stored_presence = presence_from_str(row.presence.as_deref());
                let presence =
                    if stale && matches!(stored_presence, Presence::Online | Presence::Busy) {
                        Presence::Offline
                    } else {
                        stored_presence
                    };
                if presence == Presence::Offline && !include_offline {
                    continue;
                }
                let agent_id = match (nature, row.agent_id.as_deref()) {
                    (Kind::Agent, Some(agent_id)) => Some(AgentId(agent_id.to_string())),
                    (Kind::Agent, None) => match row.name.as_deref() {
                        Some(name) => self.agent_id_for_name(name).await?,
                        None => None,
                    },
                    _ => None,
                };
                // Dead-marking is durable lifecycle state, separate
                // from presence. Dead rows leave the default roster; audit passes include_dead.
                let (lifecycle_state, dead_reason) = match agent_id.as_ref() {
                    Some(id) => {
                        nexus_store::repos::Agents::new(&self.store)
                            .lifecycle_for_id(&id.0)
                            .await?
                    }
                    None => (None, None),
                };
                if lifecycle_state.as_deref() == Some("dead") && !include_dead {
                    continue;
                }
                members.push(MemberSummary {
                    agent_id,
                    name: row.name,
                    session_id: row.session_id,
                    agent: row.agent,
                    locality,
                    access,
                    role: row.role,
                    presence,
                    current_work: row.current_work,
                    lifecycle_state,
                    dead_reason,
                    subagents: Vec::new(),
                    turn_active: None,
                    background_tasks: None,
                });
            }
            Ok(MemberListResponse { members })
        }
        .await;
        to_port(result)
    }

    async fn status(&self, caller: &Caller, req: StatusRequest) -> PortResult<StatusResponse> {
        let result: Result<StatusResponse, NexusError> = async {
            let _transition = self.store.lock_presence_transition().await;
            let repo = Sessions::new(&self.store);
            let row = self.row_for(caller).await?;

            // No fields set → just echo current status (backend §6).
            let mut presence = presence_from_str(row.presence.as_deref());
            let mut paused = row.paused;
            let mut current_work = req.work.clone().or(row.current_work.clone());
            let mut publish_status = false;

            if let Some(state) = req.state {
                presence = presence_for_state(state);
                // Self-pause / self-resume: both set the same `paused` flag, audited by source
                // (backend §2.4). The source here is the agent itself.
                let want_paused = matches!(state, StatusState::Paused);
                if want_paused != paused {
                    repo.set_paused(&row.session_id, want_paused, Some("self"))
                        .await?;
                    paused = want_paused;
                }
                repo.set_presence(&row.session_id, presence).await?;
                self.touch_runtime_presence(&row.session_id, presence)
                    .await?;
                publish_status =
                    presence_from_str(row.presence.as_deref()) != presence || row.paused != paused;
            }

            if let Some(work) = req.work.as_ref() {
                publish_status |= row.current_work.as_deref() != Some(work.as_str());
                repo.set_current_work(&row.session_id, Some(work)).await?;
                current_work = Some(work.clone());
            }

            if publish_status && row.is_agent() {
                self.events
                    .emit(WsEvent::AgentStatus {
                        session_id: SessionId(row.session_id.0.clone()),
                        presence,
                        paused,
                    })
                    .await;
            }

            Ok(StatusResponse {
                presence,
                current_work,
                paused,
            })
        }
        .await;
        to_port(result)
    }

    async fn heartbeat(&self, caller: &Caller) -> PortResult<HeartbeatResponse> {
        let result: Result<HeartbeatResponse, NexusError> = async {
            let _transition = self.store.lock_presence_transition().await;
            let repo = Sessions::new(&self.store);
            let row = self.row_for(caller).await?;
            repo.touch_heartbeat(&row.session_id).await?;
            // A heartbeat from an offline (but not paused) row brings it back online.
            let mut restored_online = false;
            if !is_live(&row) && !row.paused {
                repo.set_presence(&row.session_id, Presence::Online).await?;
                self.touch_runtime_presence(&row.session_id, Presence::Online)
                    .await?;
                restored_online = true;
            } else {
                self.touch_runtime_presence(
                    &row.session_id,
                    presence_from_str(row.presence.as_deref()),
                )
                .await?;
            }
            if restored_online && row.is_agent() {
                self.events
                    .emit(WsEvent::AgentStatus {
                        session_id: row.session_id,
                        presence: Presence::Online,
                        paused: false,
                    })
                    .await;
            }
            Ok(HeartbeatResponse { ok: true })
        }
        .await;
        to_port(result)
    }

    async fn assign_project(
        &self,
        name: &str,
        to_project: &str,
    ) -> PortResult<AssignProjectResponse> {
        let result: Result<AssignProjectResponse, NexusError> = async {
            let repo = Sessions::new(&self.store);
            let agent = self.resolve_admin_agent_token(name).await?;
            let row = self
                .session_for_agent_id(&agent.agent_id)
                .await?
                .ok_or_else(|| NexusError::NotFound(agent.display_name()))?;

            if row.project == to_project {
                return Ok(AssignProjectResponse {
                    name: agent.name,
                    project: to_project.to_string(),
                });
            }

            // Collision guard: the target project must not already hold this name.
            if let Some(row_name) = row.name.as_deref() {
                if let Some(existing) = repo.find_by_name(to_project, row_name).await? {
                    if existing.session_id != row.session_id {
                        return Err(NexusError::DuplicateName(format!(
                            "{row_name} already bound in project {to_project}"
                        )));
                    }
                }
            }

            // Mutate the project column on both the compatibility session and the durable agent
            // row in a single transaction (same pattern as `rename_identity_refs`) so a crash
            // between the two updates can never leave sessions.project and agents.project
            // disagreeing. The daemon is the sole writer.
            if self.store.has_split_authority() {
                // The compatibility session and durable identity live in separate databases in
                // production split mode, so route both writes by their already-selected stable
                // keys. Project is metadata, never an authority or subsequent routing key.
                repo.set_project(&row.session_id, to_project).await?;
                if let Err(error) = Agents::new(&self.store)
                    .set_project(&agent.agent_id, to_project)
                    .await
                {
                    if let Err(compensation) = repo.set_project(&row.session_id, &row.project).await
                    {
                        return Err(NexusError::Store(format!(
                            "{error}; transport project compensation failed: {compensation}"
                        )));
                    }
                    return Err(error);
                }
            } else {
                let tx = self
                    .store
                    .begin_write_txn("identity_assign_project")
                    .await?;
                tx.execute(
                    "UPDATE sessions SET project = ?2 WHERE session_id = ?1",
                    libsql::params![row.session_id.0.clone(), to_project],
                )
                .await?;
                tx.execute(
                    "UPDATE agents SET project = ?2 WHERE agent_id = ?1",
                    libsql::params![agent.agent_id.clone(), to_project],
                )
                .await?;
                tx.commit().await?;
            }

            // Emit a resync: AgentSpawned signals the new project's member list has changed.
            // (Same event used on first register — the UI reconciles the member roster on it.)
            self.events
                .emit(WsEvent::AgentSpawned {
                    session_id: SessionId(row.session_id.0.clone()),
                    name: agent.name.clone(),
                    agent_id: Some(agent.agent_id.clone()),
                })
                .await;

            Ok(AssignProjectResponse {
                name: agent.name,
                project: to_project.to_string(),
            })
        }
        .await;
        to_port(result)
    }

    async fn assign_role(&self, name: &str, role: &str) -> PortResult<AssignRoleResponse> {
        let result: Result<AssignRoleResponse, NexusError> = async {
            let role = role.trim();
            if role.is_empty() {
                return Err(NexusError::Invalid("role must not be empty".into()));
            }

            let agents = Agents::new(&self.store);
            let agent = self.resolve_admin_agent_token(name).await?;
            let session = self.session_for_agent_id(&agent.agent_id).await?;
            let Some(session) = session else {
                agents.set_role(&agent.agent_id, role).await?;
                return Ok(AssignRoleResponse {
                    name: agent.name,
                    role: role.to_string(),
                });
            };

            if self.store.has_split_authority() {
                let sessions = Sessions::new(&self.store);
                sessions.set_role(&session.session_id, role).await?;
                if let Err(error) = agents.set_role(&agent.agent_id, role).await {
                    if let Err(compensation) = sessions
                        .set_role_value(&session.session_id, session.role.as_deref())
                        .await
                    {
                        return Err(NexusError::Store(format!(
                            "{error}; transport role compensation failed: {compensation}"
                        )));
                    }
                    return Err(error);
                }
            } else {
                let tx = self.store.begin_write_txn("identity_assign_role").await?;
                tx.execute(
                    "UPDATE sessions SET role = ?2 WHERE session_id = ?1",
                    libsql::params![session.session_id.0, role],
                )
                .await?;
                tx.execute(
                    "UPDATE agents SET role = ?2 WHERE agent_id = ?1",
                    libsql::params![agent.agent_id.clone(), role],
                )
                .await?;
                tx.commit().await?;
            }

            Ok(AssignRoleResponse {
                name: agent.name,
                role: role.to_string(),
            })
        }
        .await;
        to_port(result)
    }

    async fn rename(&self, caller: &Caller, req: RenameRequest) -> PortResult<RenameResponse> {
        let result: Result<RenameResponse, NexusError> = async {
            let repo = Sessions::new(&self.store);

            // The caller renames ITSELF — locate by the caller's bound session id.
            let initial_row = repo
                .find_by_session_id(&caller.session)
                .await?
                .ok_or_else(|| NexusError::NotFound(caller.name.clone()))?;

            let new_name = req.name.trim().to_string();
            if new_name.is_empty() {
                return Err(NexusError::Invalid("name must not be empty".into()));
            }
            if initial_row.is_agent()
                && initial_row.entity_kind()?.0 == Locality::Local
                && new_name.contains('@')
            {
                return Err(NexusError::Invalid(
                    "local agent name must not contain '@' (`name@node` is reserved for linked remote agents)".into(),
                ));
            }
            let initial_previous = initial_row.name.clone();
            let agent_id = match caller.agent_id.clone() {
                Some(id) => Some(id),
                None => match initial_row.agent_id.as_deref() {
                    Some(id) => Some(AgentId(id.to_string())),
                    None => match initial_previous.as_deref() {
                        Some(previous) => self.agent_id_for_name(previous).await?,
                        None => None,
                    },
                },
            };
            let sync_handle = agent_id
                .as_ref()
                .map(|id| self.agent_identity_sync_state(&id.0));

            let (row, previous, committed_version) = {
                let _mutation_guard = match sync_handle.as_ref() {
                    Some(handle) => Some(handle.state().mutation_lock.lock().await),
                    None => None,
                };
                let row = repo
                    .find_by_session_id(&caller.session)
                    .await?
                    .ok_or_else(|| NexusError::NotFound(caller.name.clone()))?;
                // Staged (unnamed) callers may claim their FIRST name themselves, as long as the
                // name is free. `previous = None` is the self-service
                // first-naming path; the availability guard below is the only gate.
                let previous = row.name.clone();
                if previous.as_deref() == Some(new_name.as_str()) {
                    return Ok(RenameResponse {
                        name: new_name,
                        previous,
                    });
                }
                self.ensure_rename_target_available(
                    &new_name,
                    Some(&row.session_id),
                    agent_id.as_ref(),
                )
                .await?;
                self.rename_identity_refs(
                    Some(&row.session_id),
                    &row.project,
                    previous.as_deref(),
                    &new_name,
                    agent_id.as_ref(),
                    None,
                )
                .await?;
                let committed_version = sync_handle
                    .as_ref()
                    .map(|handle| handle.state().version.fetch_add(1, Ordering::SeqCst) + 1);
                self.append_agent_lifecycle_with_data_best_effort(
                    &row,
                    &new_name,
                    "rename",
                    serde_json::json!({
                        "oldName": previous.clone(),
                        "newName": new_name.clone(),
                    }),
                )
                .await;
                (row, previous, committed_version)
            };

            // Resync the roster everywhere (same event the UI reconciles names on at register).
            if let (Some(handle), Some(id)) = (sync_handle.as_ref(), agent_id.as_ref()) {
                if !row.is_agent() || id.0.starts_with("h_") {
                    if let Some(version) = committed_version {
                        self.project_identity_upserted_best_effort(
                            &id.0,
                            version,
                            handle,
                            || std::future::ready(()),
                        )
                        .await;
                    }
                } else {
                    let _publish_guard = handle.state().publish_lock.lock().await;
                    if Some(handle.state().version.load(Ordering::SeqCst)) == committed_version {
                        if let Ok(Some(current_agent)) =
                            Agents::new(&self.store).find_by_id(&id.0).await
                        {
                            self.events
                                .emit(WsEvent::AgentSpawned {
                                    session_id: SessionId(row.session_id.0.clone()),
                                    name: current_agent.name.or_else(|| Some(new_name.clone())),
                                    agent_id: Some(id.0.clone()),
                                })
                                .await;
                        }
                    }
                }
            } else {
                self.events
                    .emit(WsEvent::AgentSpawned {
                        session_id: SessionId(row.session_id.0.clone()),
                        name: Some(new_name.clone()),
                        agent_id: agent_id.as_ref().map(|id| id.0.clone()),
                    })
                    .await;
            }

            Ok(RenameResponse {
                name: new_name,
                previous,
            })
        }
        .await;
        to_port(result)
    }

    async fn admin_rename(
        &self,
        _caller: &Caller,
        req: AdminRenameRequest,
    ) -> PortResult<AdminRenameResponse> {
        to_port(
            self.admin_rename_inner(req, || std::future::ready(()), || std::future::ready(()))
                .await,
        )
    }

    async fn admin_assign(
        &self,
        _caller: &Caller,
        req: AdminAssignRequest,
    ) -> PortResult<AdminAssignResponse> {
        let result: Result<AdminAssignResponse, NexusError> = async {
            let new_name = req.name.trim().to_string();
            if new_name.is_empty() {
                return Err(NexusError::Invalid("name must not be empty".into()));
            }
            if new_name.contains('@') {
                return Err(NexusError::Invalid(
                    "local agent name must not contain '@' (`name@node` is reserved for linked remote agents)".into(),
                ));
            }
            let id = req.id.trim();
            // Names are ambiguous here by design (the assignee has none); ids only.
            if !(id.starts_with("a_") || id.starts_with("s_")) {
                return Err(NexusError::Invalid(
                    "assignee must be a stable a_* agent id or exact s_* session id \
                     (usage: nexus admin assign <id> <name> — the staged id comes first, \
                     then the name to assume)"
                        .into(),
                ));
            }

            let (row, agent) = self.resolve_admin_rename_source(id).await?;
            let already_named = agent
                .name
                .clone()
                .or_else(|| row.as_ref().and_then(|row| row.name.clone()));
            if let Some(current) = already_named {
                return Err(NexusError::Invalid(format!(
                    "assignee {id} is already named '{current}'; admin assign is the \
                     staged-identity surface — use admin rename"
                )));
            }
            let agent_id = AgentId(agent.agent_id.clone());
            let session_id = row.as_ref().map(|row| row.session_id.clone());

            // Takeover gate: a name held by a LIVE agent is never assignable. Dead-marked
            // holders, and holders with no online session and no active runtime, are evictable
            // back to the staged (unnamed) surface.
            let agents = Agents::new(&self.store);
            let mut evicted_agent_id: Option<AgentId> = None;
            if let Some(holder) = agents.find_by_name(&new_name).await? {
                if holder.agent_id == agent.agent_id {
                    return Err(NexusError::Invalid(
                        "assignee already holds this name".into(),
                    ));
                }
                if self.holder_is_live(&holder.agent_id).await? {
                    return Err(NexusError::DuplicateName(format!(
                        "{new_name} is held by a live agent; admin assign only takes over \
                         dead or fully-stopped owners"
                    )));
                }
                evicted_agent_id = Some(AgentId(holder.agent_id.clone()));
            } else if let Some(session) = Sessions::new(&self.store)
                .find_by_name_any_project(&new_name)
                .await?
            {
                // Legacy name-only session with no durable agents row: too ambiguous to evict
                // implicitly — free it explicitly first.
                return Err(NexusError::DuplicateName(format!(
                    "{new_name} is bound to session {} with no durable agent row; free it \
                     with admin rename first",
                    session.session_id.0
                )));
            }

            self.rename_identity_refs(
                session_id.as_ref(),
                &agent.project,
                None,
                &new_name,
                Some(&agent_id),
                evicted_agent_id.as_ref().map(|id| id.0.as_str()),
            )
            .await?;

            if let Some(evicted) = evicted_agent_id.as_ref() {
                self.append_admin_rename_lifecycle_best_effort(
                    None,
                    &new_name,
                    serde_json::json!({
                        "action": "assign.evict",
                        "oldName": new_name.clone(),
                        "newName": serde_json::Value::Null,
                        "agentId": evicted.0.clone(),
                    }),
                )
                .await;
            }
            self.append_admin_rename_lifecycle_best_effort(
                row.as_ref(),
                &new_name,
                serde_json::json!({
                    "action": "assign",
                    "oldName": serde_json::Value::Null,
                    "newName": new_name.clone(),
                    "agentId": agent_id.0.clone(),
                    "evictedAgentId": evicted_agent_id.as_ref().map(|id| id.0.clone()),
                }),
            )
            .await;

            if let Some(session_id) = session_id.as_ref() {
                self.events
                    .emit(WsEvent::AgentSpawned {
                        session_id: SessionId(session_id.0.clone()),
                        name: Some(new_name.clone()),
                        agent_id: Some(agent_id.0.clone()),
                    })
                    .await;
            }

            Ok(AdminAssignResponse {
                agent_id,
                session_id,
                name: new_name,
                evicted_agent_id,
            })
        }
        .await;
        to_port(result)
    }

    async fn set_offline(&self, session: &SessionId) -> PortResult<()> {
        // Both paths retain Identity's BEFORE-status semantics, independently of Presence's
        // turn cleanup. Managed admission owns this same guard through caller cancellation.
        let result: Result<(), NexusError> = async {
            let transition = Arc::new(self.store.lock_presence_transition().await);
            let operation = IdentityOfflineOperation::new(
                self.store.clone(),
                self.events.clone(),
                session.clone(),
            );
            if let Some(activation) = &self.runtime_activation {
                return activation.set_identity_offline(operation, transition).await;
            }
            let prepared = operation.prepare().await?;
            AgentRuntimes::new(&self.store).stop(&session.0).await?;
            prepared.finish().await;
            Ok(())
        }
        .await;
        to_port(result)
    }

    async fn set_resume_key(&self, session: &SessionId, resume_key: &str) -> PortResult<()> {
        // Persist the harness's real ACP session id onto the row so a not-fresh agent can be
        // re-spawned and resumed via `session/load`.
        let result: Result<(), NexusError> = async {
            Sessions::new(&self.store)
                .set_harness_session_id(session, resume_key)
                .await?;
            IdentitySessions::new(&self.store)
                .set_native_resume_key(&session.0, resume_key)
                .await?;
            Ok(())
        }
        .await;
        to_port(result)
    }

    async fn ensure_owner_identity(
        &self,
        project: &str,
        fallback_name: &str,
    ) -> PortResult<Option<AgentId>> {
        let result: Result<Option<AgentId>, NexusError> = async {
            let _guard = self.owner_identity_lock.lock().await;
            let agents = Agents::new(&self.store);
            let sessions = Sessions::new(&self.store);
            let owner_session_id = SessionId("local-operator".into());
            let mut should_project = false;

            let owner_row = match agents.find_human_owner().await? {
                Some(row) => row,
                None => {
                    let trimmed_project = project.trim();
                    let proj = if trimmed_project.is_empty() {
                        "default".to_string()
                    } else {
                        trimmed_project.to_string()
                    };
                    let trimmed_name = fallback_name.trim();
                    let candidate_name = if trimmed_name.is_empty() {
                        "operator".to_string()
                    } else {
                        trimmed_name.to_string()
                    };
                    // Never fail durable owner provisioning or hijack an existing agent's or app
                    // session's unique display name: leave the durable human owner row unnamed
                    // when another identity or session already owns that display label.
                    let session_name_occupied = sessions
                        .find_by_name_any_project(&candidate_name)
                        .await?
                        .is_some_and(|row| row.session_id != owner_session_id);
                    let available_name = if agents.find_by_name(&candidate_name).await?.is_some()
                        || session_name_occupied
                    {
                        None
                    } else {
                        Some(candidate_name)
                    };
                    let raw_id = new_binding_id();
                    let suffix = raw_id.trim_start_matches("b_");
                    let owner_id = format!("h_{suffix}");
                    agents
                        .create(NewAgent {
                            agent_id: owner_id.clone(),
                            project: proj,
                            name: available_name,
                            default_harness: None,
                            role: Some("owner".into()),
                            tier: Some("admin".into()),
                            owner: None,
                        })
                        .await?;
                    should_project = true;
                    agents
                        .find_by_id(&owner_id)
                        .await?
                        .ok_or_else(|| NexusError::Store("created owner identity missing".into()))?
                }
            };

            let desired_session_name = match owner_row.name.as_deref() {
                Some(name) => {
                    let occupied = sessions
                        .find_by_name_any_project(name)
                        .await?
                        .is_some_and(|row| row.session_id != owner_session_id);
                    if occupied {
                        None
                    } else {
                        Some(name.to_string())
                    }
                }
                None => None,
            };

            match sessions.find_by_session_id(&owner_session_id).await? {
                Some(existing_session) => {
                    if existing_session.agent_id.as_deref() != Some(owner_row.agent_id.as_str()) {
                        sessions
                            .set_agent_id(&owner_session_id, &owner_row.agent_id)
                            .await?;
                        should_project = true;
                    }
                    if let Some(name) = desired_session_name.as_deref() {
                        if existing_session.name.as_deref() != Some(name) {
                            sessions.set_name(&owner_session_id, name).await?;
                        }
                    }
                }
                None => {
                    sessions
                        .create(NewSession {
                            session_id: owner_session_id.clone(),
                            name: desired_session_name,
                            agent: None,
                            kind: "local.human".into(),
                            role: Some("owner".into()),
                            tier: "admin".into(),
                            harness_session_id: None,
                            client_key: None,
                            cwd: None,
                            project: owner_row.project.clone(),
                            transport: None,
                        })
                        .await?;
                    sessions
                        .set_agent_id(&owner_session_id, &owner_row.agent_id)
                        .await?;
                    should_project = true;
                }
            }

            if should_project {
                let sync_handle = self.agent_identity_sync_state(&owner_row.agent_id);
                let version = sync_handle.state().version.load(Ordering::SeqCst);
                self.project_identity_upserted_best_effort(
                    &owner_row.agent_id,
                    version,
                    &sync_handle,
                    || std::future::ready(()),
                )
                .await;
            }

            Ok(Some(AgentId(owner_row.agent_id)))
        }
        .await;
        to_port(result)
    }
}

/// The canonical `identity.upserted` projection payload for one durable agent. Live identity
/// changes and the daemon's post-gap state republish (T-1004) share it, so both carry one shape.
pub async fn identity_upserted_payload(
    store: &Store,
    agent: &AgentRow,
) -> Result<serde_json::Value, NexusError> {
    let access_grants = AgentAccessGrants::new(store)
        .list_for_agent(&agent.agent_id)
        .await?
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "principalProject": row.principal_project,
                "principalName": row.principal_name,
                "principalSessionId": row.principal_session_id,
                "principalAgentId": row.principal_agent_id,
                "role": row.role,
            })
        })
        .collect::<Vec<_>>();
    let agent_metadata = agent
        .metadata_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .filter(|value| value.is_object())
        .unwrap_or_else(|| serde_json::json!({}));
    let identity_kind = if agent.agent_id.starts_with("h_") {
        "local.human"
    } else {
        "local.agent"
    };
    Ok(serde_json::json!({
        "agentId": agent.agent_id,
        "name": agent.name,
        "kind": identity_kind,
        "project": agent.project,
        "defaultHarness": agent.default_harness,
        "role": agent.role,
        "tier": agent.tier,
        "owner": agent.owner_name,
        "ownerProject": agent.owner_project,
        "ownerSessionId": agent.owner_session_id,
        "ownerAgentId": agent.owner_agent_id,
        "accessGrants": access_grants,
        "disabledAt": agent.disabled_at,
        "createdAt": agent.created_at,
        "agentMetadata": agent_metadata,
        "metadataRevision": agent.metadata_revision,
    }))
}
