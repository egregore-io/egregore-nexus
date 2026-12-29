//! Exact retained launch ownership. Deferred objects must own only leaf dependencies,
//! never Agent, AppState, routed executors or whole loop wiring.
use super::*;
use crate::adapter::engine::{
    AcpAwaitingAuthentication, AcpInitialLaunchCompletion, AcpNativeAuthPolicy,
    NativeBootstrapState,
};
use nexus_contracts::{
    AcpBootstrapAttachment, AcpBootstrapPromotion, AcpPortError, AcpPortResult, AcpSessionTarget,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Weak,
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitialLaunchPhase {
    Ready,
    Errored,
    AwaitingAuthentication,
    Promoting,
    PromotionFailed,
}
pub enum InitialLaunchOpen {
    Ready(OpenedSession),
    AwaitingAuthentication(PendingInitialLaunch),
}
/// Captured spawn ownership, not native readiness or current process liveness.
/// Private registration evidence prevents a public session alias certifying a successor.
pub struct PendingInitialLaunch {
    session: SessionId,
    binding: Arc<SessionBinding>,
    process_ids: Option<RuntimeProcessIds>,
}
impl std::fmt::Debug for PendingInitialLaunch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PendingInitialLaunch { .. }")
    }
}
impl PendingInitialLaunch {
    pub fn session_id(&self) -> &SessionId {
        &self.session
    }
    pub fn process_ids(&self) -> Option<RuntimeProcessIds> {
        self.process_ids
    }
}
/// Opaque actual-native evidence; not a caller-constructible readiness assertion.
pub struct InitialLaunchCandidate {
    session: SessionId,
    binding: Arc<SessionBinding>,
    receipt: Arc<AcpInitialLaunchCompletion>,
}
impl InitialLaunchCandidate {
    pub fn native_root(&self) -> &str {
        self.receipt.native_root()
    }
    pub fn session_id(&self) -> &SessionId {
        &self.session
    }
    pub fn process_ids(&self) -> Option<RuntimeProcessIds> {
        self.receipt.process_ids()
    }
}
#[async_trait]
pub trait DeferredInitialLaunchLifecycle: Send + Sync {
    /// Inert, synchronous eligibility snapshot; must never block or reenter Agent.
    /// Standalone lifecycles need no Core ledger certification. Core overrides this
    /// with an initially-false atomic published only after its strict persistence step.
    fn pending_bootstrap_available(&self) -> bool {
        true
    }
    /// Shared-reference revocation deliberately permits removal during prepare.
    /// The exact Agent entry, not the implementation, enforces a single prepare.
    async fn prepare(
        &self,
        candidate: &InitialLaunchCandidate,
    ) -> Result<Box<dyn PreparedInitialLaunchLifecycle>, ContractError>;
    fn revoke(&self);
}
pub trait PreparedInitialLaunchLifecycle: Send {
    /// Synchronous under Agent binding exclusion: must not reenter Agent.
    /// Drop must release prepared guards, including cancellation/failure paths.
    fn activate(&mut self, candidate: &InitialLaunchCandidate) -> Result<(), ContractError>;
}
#[derive(Default)]
pub(super) struct SessionRegistry(Mutex<HashMap<SessionId, SessionEntry>>);
impl std::ops::Deref for SessionRegistry {
    type Target = Mutex<HashMap<SessionId, SessionEntry>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl Drop for SessionRegistry {
    fn drop(&mut self) {
        let entries: Vec<_> = self
            .0
            .get_mut()
            .unwrap()
            .drain()
            .map(|(_, entry)| entry)
            .collect();
        for entry in entries {
            entry.close_observer();
            if let Some(d) = entry.deferred {
                d.revoke();
            }
        }
    }
}
pub(super) struct DeferredLaunch {
    proof: AcpAwaitingAuthentication,
    observation: Mutex<Option<PendingObservation>>,
    lifecycle: Arc<dyn DeferredInitialLaunchLifecycle>,
    claimed: AtomicBool,
    revoked: AtomicBool,
    committed: AtomicBool,
    cancelled: Notify,
    receipt: Mutex<Option<Arc<AcpInitialLaunchCompletion>>>,
    active_owner: Mutex<Weak<()>>,
}
impl DeferredLaunch {
    pub(super) fn revoke(&self) {
        if self.committed.load(Ordering::Acquire) || self.revoked.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancelled.notify_waiters();
        let receipt = self.receipt.lock().unwrap().clone();
        if let Some(r) = receipt {
            r.cancel_promotion();
        }
        let observation = self.observation.lock().unwrap().take();
        drop(observation);
        self.lifecycle.revoke(); // No foreign callback under registry/observation exclusion.
    }
    async fn cancelled(&self) {
        loop {
            let n = self.cancelled.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if self.revoked.load(Ordering::Acquire) {
                return;
            }
            n.await;
        }
    }
}
impl Drop for DeferredLaunch {
    fn drop(&mut self) {
        self.revoke();
    }
}
struct OpenGuard {
    pending: Option<PendingObservation>,
    lifecycle: Arc<dyn DeferredInitialLaunchLifecycle>,
    retained: Option<Arc<DeferredLaunch>>,
    armed: bool,
}
impl OpenGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
    fn retain(&mut self, owner: Arc<DeferredLaunch>) {
        self.retained = Some(owner);
    }
}
impl Drop for OpenGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Some(d) = &self.retained {
                d.revoke();
            } else {
                self.lifecycle.revoke();
            }
        }
    }
}
struct Promotion {
    registry: Weak<SessionRegistry>,
    session: SessionId,
    binding: Arc<SessionBinding>,
    adapter: Arc<dyn Adapter>,
    deferred: Arc<DeferredLaunch>,
    sender: nexus_contracts::AcpSender,
    owner: Arc<()>,
}
impl Promotion {
    fn owns(&self) -> bool {
        Weak::ptr_eq(
            &self.deferred.active_owner.lock().unwrap(),
            &Arc::downgrade(&self.owner),
        )
    }
}
impl Drop for Promotion {
    fn drop(&mut self) {
        let revoke = if let Some(registry) = self.registry.upgrade() {
            // Owner selection and successor acquisition share this exclusion.
            // An old unclaimed handle must not revoke a newly acquired scope.
            {
                let entries = registry.lock().unwrap();
                if let Some(e) = entries
                    .get(&self.session)
                    .filter(|e| Arc::ptr_eq(&e.binding, &self.binding) && self.owns())
                {
                    if !self.deferred.committed.load(Ordering::Acquire) {
                        *e.phase.lock().unwrap() = InitialLaunchPhase::PromotionFailed;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
        } else {
            self.owns() && !self.deferred.committed.load(Ordering::Acquire)
        };
        if revoke {
            self.sender.revoke();
            self.deferred.revoke();
        }
    }
}
struct PromotionGuard<'a> {
    owner: &'a Promotion,
    complete: bool,
}
impl Drop for PromotionGuard<'_> {
    fn drop(&mut self) {
        if self.complete || !self.owner.owns() {
            return;
        }
        if let Some(registry) = self.owner.registry.upgrade() {
            let entries = registry.lock().unwrap();
            if let Some(e) = entries
                .get(&self.owner.session)
                .filter(|e| Arc::ptr_eq(&e.binding, &self.owner.binding))
            {
                *e.phase.lock().unwrap() = InitialLaunchPhase::PromotionFailed;
            }
        }
        self.owner.deferred.revoke();
    }
}
fn current(
    registry: &Weak<SessionRegistry>,
    session: &SessionId,
    binding: &Arc<SessionBinding>,
) -> AcpPortResult<()> {
    let registry = registry.upgrade().ok_or(AcpPortError::StaleBinding)?;
    let entries = registry.lock().unwrap();
    if entries.get(session).is_some_and(|e| {
        Arc::ptr_eq(&e.binding, binding)
            && *e.phase.lock().unwrap() == InitialLaunchPhase::Promoting
    }) {
        Ok(())
    } else {
        Err(AcpPortError::StaleBinding)
    }
}
#[async_trait]
impl AcpBootstrapPromotion for Promotion {
    async fn promote(
        &self,
        authority: &dyn nexus_contracts::AcpBootstrapPromotionGuard,
    ) -> AcpPortResult<()> {
        {
            let registry = self.registry.upgrade().ok_or(AcpPortError::StaleBinding)?;
            let entries = registry.lock().unwrap();
            let e = entries
                .get(&self.session)
                .filter(|e| Arc::ptr_eq(&e.binding, &self.binding))
                .ok_or(AcpPortError::StaleBinding)?;
            let mut phase = e.phase.lock().unwrap();
            if *phase != InitialLaunchPhase::AwaitingAuthentication
                || self.deferred.revoked.load(Ordering::Acquire)
                || !self.deferred.lifecycle.pending_bootstrap_available()
                || !self.owns()
            {
                return Err(AcpPortError::StaleBinding);
            }
            if self.deferred.claimed.swap(true, Ordering::AcqRel) {
                return Err(AcpPortError::RequestAlreadyAnswered);
            }
            *phase = InitialLaunchPhase::Promoting;
        }
        let mut guard = PromotionGuard {
            owner: self,
            complete: false,
        };
        let promotion = async {
            authority.validate_current_admin_control().await?;
            if authority.is_retired() {
                return Err(AcpPortError::StaleBinding);
            }
            let receipt = Arc::new(
                self.adapter
                    .take_initial_launch_completion(&self.deferred.proof)
                    .await?
                    .ok_or(AcpPortError::StaleBinding)?,
            );
            *self.deferred.receipt.lock().unwrap() = Some(receipt.clone());
            let candidate = InitialLaunchCandidate {
                session: self.session.clone(),
                binding: self.binding.clone(),
                receipt: receipt.clone(),
            };
            let mut prepared = self
                .deferred
                .lifecycle
                .prepare(&candidate)
                .await
                .map_err(|e| AcpPortError::Rpc(e.into()))?;
            current(&self.registry, &self.session, &candidate.binding)?;
            if !self.owns() {
                return Err(AcpPortError::StaleBinding);
            }
            authority.validate_current_admin_control().await?;
            if authority.is_retired() {
                return Err(AcpPortError::StaleBinding);
            }
            let mut adoption = self
                .adapter
                .adopt_initial_launch_completion(receipt.clone())
                .await?;
            // Adoption may wait for the exact engine connection exclusion. Revalidate
            // authority after that final acquisition await, outside Agent/native locks.
            authority.validate_current_admin_control().await?;
            let result = (|| {
                let registry = self.registry.upgrade().ok_or(AcpPortError::StaleBinding)?;
                let mut entries = registry.lock().unwrap();
                let e = entries
                    .get_mut(&self.session)
                    .filter(|e| Arc::ptr_eq(&e.binding, &candidate.binding))
                    .ok_or(AcpPortError::StaleBinding)?;
                if *e.phase.lock().unwrap() != InitialLaunchPhase::Promoting
                    || self.deferred.revoked.load(Ordering::Acquire)
                    || authority.is_retired()
                {
                    return Err(AcpPortError::StaleBinding);
                }
                adoption.validate()?;
                prepared
                    .activate(&candidate)
                    .map_err(|e| AcpPortError::Rpc(e.into()))?;
                if authority.is_retired() {
                    return Err(AcpPortError::StaleBinding);
                }
                adoption.finish_with(|| {
                    *e.phase.lock().unwrap() = InitialLaunchPhase::Ready;
                    let mut observation = self.deferred.observation.lock().unwrap().take();
                    e.reporting = observation.as_mut().and_then(|p| p.0.take());
                    self.deferred.committed.store(true, Ordering::Release);
                    e.deferred = None;
                })?;
                Ok(())
            })();
            drop(adoption);
            drop(prepared);
            result // Foreign Drops/rollback outside Agent exclusion.
        };
        // Cover every owned await, including first authority validation and
        // completion acquisition, with the already-published exact native lease.
        let result = tokio::select! {biased;_=self.deferred.cancelled()=>Err(AcpPortError::StaleBinding),_=self.deferred.proof.promotion_failed()=>Err(AcpPortError::StaleBinding),result=promotion=>result};
        if result.is_ok() {
            guard.complete = true;
        }
        result
    }
}
impl Agent {
    pub fn validate_pending_initial_launch(
        &self,
        receipt: &PendingInitialLaunch,
    ) -> AcpPortResult<()> {
        self.with_pending_initial_launch(receipt, || ())
    }
    /// Run an inert synchronous publication only while this exact pending registration
    /// is current. Like `with_current_binding`, it must not await, block or reenter Agent.
    /// This is registration exclusion, not a claim that persistence itself succeeded.
    pub fn with_pending_initial_launch<R>(
        &self,
        receipt: &PendingInitialLaunch,
        publish: impl FnOnce() -> R,
    ) -> AcpPortResult<R> {
        let entries = self.sessions.lock().unwrap();
        let valid = entries.get(&receipt.session).is_some_and(|entry| {
            Arc::ptr_eq(&entry.binding, &receipt.binding)
                && *entry.phase.lock().unwrap() == InitialLaunchPhase::AwaitingAuthentication
                && entry
                    .deferred
                    .as_ref()
                    .is_some_and(|d| !d.revoked.load(Ordering::Acquire))
        });
        if valid {
            Ok(publish())
        } else {
            Err(AcpPortError::StaleBinding)
        }
    }
    pub fn with_native_authentication_policy(mut self, policy: AcpNativeAuthPolicy) -> Self {
        self.native_authentication = policy;
        self
    }
    pub fn session_phase(&self, session: &SessionId) -> Option<InitialLaunchPhase> {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .map(|e| *e.phase.lock().unwrap())
    }
    /// Retained pending/uncertain promotion (`AwaitingAuthentication`, `Promoting`,
    /// `PromotionFailed`) is never an ensure-live respawn opportunity. Once an initial launch
    /// has reached `Ready` (or `Errored`), a later dead adapter can be respawned/resumed.
    pub fn can_respawn(&self, session: &SessionId) -> bool {
        matches!(
            self.session_phase(session),
            None | Some(InitialLaunchPhase::Errored | InitialLaunchPhase::Ready)
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub fn open_initial_session_for<'a>(
        &'a self,
        session: SessionId,
        name: &'a str,
        project: &'a str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        initial_prompt: bool,
        lifecycle: Arc<dyn DeferredInitialLaunchLifecycle>,
    ) -> impl std::future::Future<Output = Result<InitialLaunchOpen, ContractError>> + 'a {
        self.open_initial_session_for_with_mcp_hub(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            sink,
            initial_prompt,
            lifecycle,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_initial_session_for_with_mcp_hub<'a>(
        &'a self,
        session: SessionId,
        name: &'a str,
        project: &'a str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        initial_prompt: bool,
        lifecycle: Arc<dyn DeferredInitialLaunchLifecycle>,
        mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
        initial_session_mode: Option<String>,
    ) -> impl std::future::Future<Output = Result<InitialLaunchOpen, ContractError>> + 'a {
        let mut guard = OpenGuard {
            pending: Some(PendingObservation(sink)),
            lifecycle: lifecycle.clone(),
            retained: None,
            armed: true,
        };
        async move {
            let host = self.capture_acp_host(&session).await?;
            let policy = if initial_prompt {
                AcpNativeAuthPolicy::Deny
            } else {
                self.native_authentication
            };
            let resolved_memory = self.resolve_agent_memory(&env, None);
            let mut env = Self::merge_resolved_memory_env(&resolved_memory, env);
            crate::service::ensure_session_id_env(&mut env, &session);
            let launch_config = if let Some(nexus_home) = env_value(&env, "NEXUS_HOME") {
                let loaded = nexus_common::load_launch_config_snapshot_for_spawn(
                    std::path::Path::new(&nexus_home),
                    &session,
                )
                .map_err(|e| ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: format!("load launch config snapshot for {session}: {e}"),
                })?;
                if let Some(cfg) = loaded.as_ref() {
                    let suppressed: &[String] = mcp_hub
                        .as_ref()
                        .map(|h| h.suppressed_servers.as_slice())
                        .unwrap_or(&[]);
                    cfg.validate(suppressed).map_err(|msg| ContractError {
                        code: nexus_contracts::codes::INVALID_PARAMS,
                        message: msg,
                    })?;
                }
                loaded
            } else {
                None
            };
            let ctx = LaunchCtx {
                cwd,
                native_authentication: policy,
                acp_session_creation: self.acp_session_creation,
                bus_client_key: env_value(&env, "NEXUS_CLIENT_KEY"),
                bus_agent: env_value(&env, "NEXUS_AGENT"),
                env,
                bus_name: Some(name.into()),
                bus_project: Some(project.into()),
                hook_context: host.map(|host| host.hooks),
                memory_limits: resolved_memory.scope_limits(),
                env_remove: resolved_memory.unset_env,
                launch_config,
                mcp_hub,
                initial_session_mode,
                ..Default::default()
            };
            let adapter = match guard.pending.as_ref().unwrap().0.as_ref() {
                Some(s) => prepared
                    .instantiate_observed(ctx, s.clone())
                    .map_err(to_contract)?,
                None => prepared.instantiate(ctx),
            };
            match adapter.open_session().await {
                Ok(()) => {
                    let native_root = adapter.acp_session_id().await;
                    if let Some(root) = &native_root {
                        let _ = self.identity.set_resume_key(&session, root).await;
                    }
                    let process_ids = adapter.runtime_process_ids();
                    let binding = self.bind_session_entry(
                        session.clone(),
                        name.into(),
                        project.into(),
                        adapter,
                        false,
                        guard.pending.as_ref().unwrap().0.clone(),
                    );
                    self.events
                        .emit(WsEvent::AgentSpawned {
                            session_id: session.clone(),
                            name: Some(name.into()),
                            agent_id: None,
                        })
                        .await;
                    guard.pending.as_mut().unwrap().0 = None;
                    guard.disarm();
                    Ok(InitialLaunchOpen::Ready(OpenedSession {
                        session,
                        native_root,
                        process_ids,
                        binding,
                    }))
                }
                Err(error) => {
                    let proof = if policy == AcpNativeAuthPolicy::AgentMethods {
                        adapter.native_bootstrap_state().await
                    } else {
                        NativeBootstrapState::NotAwaitingAuthentication
                    };
                    if let NativeBootstrapState::AwaitingAuthentication(proof) = proof {
                        let pending = PendingInitialLaunch {
                            session: session.clone(),
                            binding: Arc::new(SessionBinding::default()),
                            process_ids: adapter.runtime_process_ids(),
                        };
                        let deferred = Arc::new(DeferredLaunch {
                            proof,
                            observation: Mutex::new(guard.pending.take()),
                            lifecycle,
                            claimed: AtomicBool::new(false),
                            revoked: AtomicBool::new(false),
                            committed: AtomicBool::new(false),
                            cancelled: Notify::new(),
                            receipt: Mutex::new(None),
                            active_owner: Mutex::new(Weak::new()),
                        });
                        guard.retain(deferred.clone());
                        let old = {
                            let mut entries = self.sessions.lock().unwrap();
                            entries.insert(
                                session.clone(),
                                SessionEntry {
                                    adapter,
                                    name: name.into(),
                                    project: project.into(),
                                    phase: Arc::new(Mutex::new(
                                        InitialLaunchPhase::AwaitingAuthentication,
                                    )),
                                    deferred: Some(deferred),
                                    reporting: None,
                                    binding: pending.binding.clone(),
                                    acp_sender: None,
                                    projection_tail: Arc::new(ProjectionTail::default()),
                                },
                            )
                        };
                        if let Some(old) = old {
                            old.close_observer();
                            if let Some(d) = old.deferred {
                                d.revoke();
                            }
                        }
                        self.events
                            .emit(WsEvent::AgentStatus {
                                session_id: session,
                                presence: Presence::Offline,
                                paused: false,
                            })
                            .await;
                        guard.disarm();
                        Ok(InitialLaunchOpen::AwaitingAuthentication(pending))
                    } else {
                        guard.pending.as_mut().unwrap().revoke();
                        self.bind_session(session.clone(), name, project, adapter, true);
                        self.events
                            .emit(WsEvent::AgentStatus {
                                session_id: session,
                                presence: Presence::Offline,
                                paused: false,
                            })
                            .await;
                        Err(error.to_contract_error())
                    }
                }
            }
        }
    }
    pub(super) async fn attach_initial_bootstrap(
        &self,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpBootstrapAttachment> {
        let identity = self
            .identity
            .resolve("", &target.agent_id.0)
            .await
            .map_err(|_| AcpPortError::InvalidTarget)?;
        if identity.agent_id.as_ref() != Some(&target.agent_id)
            || identity.session != target.runtime_id
            || identity.session != target.session_id
            || target.conversation_id.is_some()
        {
            return Err(AcpPortError::InvalidTarget);
        }
        let entry = self
            .sessions
            .lock()
            .unwrap()
            .get(&target.session_id)
            .cloned()
            .ok_or(AcpPortError::StaleBinding)?;
        if *entry.phase.lock().unwrap() != InitialLaunchPhase::AwaitingAuthentication {
            return Err(AcpPortError::StaleBinding);
        }
        let deferred = entry.deferred.clone().ok_or(AcpPortError::StaleBinding)?;
        if !deferred.lifecycle.pending_bootstrap_available() {
            return Err(AcpPortError::StaleBinding);
        }
        let attachment = entry
            .adapter
            .attach_acp_bootstrap(target, &deferred.proof)
            .await?;
        let owner = Arc::new(());
        let accepted = {
            let mut entries = self.sessions.lock().unwrap();
            if let Some(e) = entries.get_mut(&target.session_id).filter(|e| {
                Arc::ptr_eq(&e.binding, &entry.binding)
                    && *e.phase.lock().unwrap() == InitialLaunchPhase::AwaitingAuthentication
                    && !deferred.revoked.load(Ordering::Acquire)
                    && deferred.lifecycle.pending_bootstrap_available()
            }) {
                if let Some(old) = e.acp_sender.replace(attachment.sender()) {
                    old.revoke();
                }
                *deferred.active_owner.lock().unwrap() = Arc::downgrade(&owner);
                true
            } else {
                false
            }
        };
        if !accepted {
            attachment.close().await?;
            return Err(AcpPortError::StaleBinding);
        }
        let sender = attachment.sender();
        Ok(AcpBootstrapAttachment {
            attachment,
            promotion: Arc::new(Promotion {
                registry: Arc::downgrade(&self.sessions),
                session: target.session_id.clone(),
                binding: entry.binding,
                adapter: entry.adapter,
                deferred,
                sender,
                owner,
            }),
        })
    }
}
