//! Deferred bootstrap adoption owns only leaf services and the original observer.
use super::observed_adapter::AdapterObservation;
use super::*;
use nexus_agent::service::{
    DeferredInitialLaunchLifecycle, InitialLaunchCandidate, PendingInitialLaunch,
    PreparedInitialLaunchLifecycle,
};
use nexus_contracts::model_report::ModelObservationSink;

#[path = "pending_certification.rs"]
mod pending_certification;
use pending_certification::PendingCertification;

pub(super) struct InitialLaunchLifecycle {
    store: Arc<Store>,
    identity: Arc<dyn IdentityPort>,
    reporting: Arc<ModelReporting>,
    session_key_proofs: Arc<crate::daemon::session_key_proof::SessionKeyProofRegistry>,
    observation: Arc<Mutex<Option<AdapterObservation>>>,
    session: SessionId,
    agent: String,
    pending_certified: PendingCertification,
}
impl InitialLaunchLifecycle {
    pub(super) fn new(
        state: &AppState,
        registered: &RegisteredRuntime,
        observation: Option<AdapterObservation>,
    ) -> Self {
        Self {
            store: state.store.clone(),
            identity: state.identity.clone(),
            reporting: state.model_reporting.clone(),
            session_key_proofs: state.session_key_proofs.clone(),
            observation: Arc::new(Mutex::new(observation)),
            session: registered.session.clone(),
            agent: registered.agent_id.clone(),
            pending_certified: PendingCertification::default(),
        }
    }
    pub(super) fn sink(&self) -> Option<Arc<dyn ModelObservationSink>> {
        self.observation
            .lock()
            .unwrap()
            .as_ref()
            .map(AdapterObservation::sink)
    }
    pub(super) fn take_observation(&self) -> Option<AdapterObservation> {
        self.observation.lock().unwrap().take()
    }
    async fn current(&self) -> Result<(), ContractError> {
        super::super::services::acp_session::binding(&self.store, &self.agent, &self.session)
            .await?;
        Ok(())
    }
    async fn ledger(&self, ids: RuntimeProcessIds) -> Result<(), ContractError> {
        if ids.os_pid != 0 {
            let start_ticks = nexus_common::process_ids::process_identity_for_pid(ids.os_pid)
                .and_then(|id| id.start_time_ticks);
            self.session_key_proofs
                .record_root_process(&self.session.0, ids.os_pid, start_ticks);
        }
        AgentRuntimes::new(&self.store)
            .set_process_ids(&self.session.0, ids)
            .await
            .map_err(|e| e.to_contract_error())?;
        let current = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&self.session.0)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| invalid("pending runtime disappeared"))?;
        if current.runtime_process_ids() != Some(ids) {
            return Err(invalid("process ledger did not retain captured spawn"));
        }
        self.current().await
    }
    pub(super) async fn persist_pending(
        &self,
        agent: &nexus_agent::Agent,
        pending: &PendingInitialLaunch,
    ) -> Result<(), ContractError> {
        let _transition = self.store.lock_presence_transition().await;
        if pending.session_id() != &self.session {
            return Err(invalid("pending launch identity mismatch"));
        }
        agent
            .validate_pending_initial_launch(pending)
            .map_err(|_| invalid("pending launch was replaced"))?;
        self.current().await?;
        // A retained tuple alone is not certification: SQLite may have committed an
        // UPDATE before reporting an AFTER-trigger failure. No await follows publication.
        // This lifecycle belongs only to this receipt's exact registration occurrence.
        let ids = pending
            .process_ids()
            .ok_or_else(|| invalid("pending launch supplied no captured process tuple"))?;
        self.pending_certified
            .complete(self.ledger(ids), |ready| {
                agent
                    .with_pending_initial_launch(pending, || {
                        ready.store(true, std::sync::atomic::Ordering::Release);
                    })
                    .map_err(|_| invalid("pending launch was replaced"))
            })
            .await
    }
}
impl AppState {
    /// Ephemeral post-Ready wake: never retained by the Agent's deferred lifecycle.
    pub(crate) async fn wake_after_initial_launch(&self, session: &SessionId) {
        if let Some(agent) = &self.agent_concrete {
            if !agent.is_live(session) {
                return;
            }
        } else {
            return;
        }
        if let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(session).await {
            let _lease = self.acquire_revive_gate(&row).await;
            if self
                .is_stopped_checked(&session.0, row.agent_id.as_deref().unwrap_or_default())
                .await
                .unwrap_or(true)
            {
                return;
            }
            if let Err(error) = self.enroll_supervision_locked(&row, false).await {
                tracing::warn!(target:"nexus::revive", %session, %error, "deferred ready supervision enrollment failed closed");
                return;
            }
            if let Some(agent_id) = row.agent_id {
                let registered = Self::runtime_descriptor(
                    session,
                    &agent_id,
                    row.name.as_deref(),
                    &row.project,
                    harness_from_token(row.agent.as_deref()),
                    None,
                    row.cwd,
                );
                if self.wake_registered_runtime(&registered).await.is_err() {
                    tracing::warn!("initial launch Ready but delivery wake failed");
                }
            }
        }
    }
}
fn invalid(message: &str) -> ContractError {
    NexusError::Invalid(message.into()).to_contract_error()
}

struct Prepared {
    _transition: tokio::sync::OwnedMutexGuard<()>,
    observation: Arc<Mutex<Option<AdapterObservation>>>,
    reporting: Arc<ModelReporting>,
}
impl PreparedInitialLaunchLifecycle for Prepared {
    fn activate(&mut self, candidate: &InitialLaunchCandidate) -> Result<(), ContractError> {
        if let Some(observer) = self.observation.lock().unwrap().as_mut() {
            observer.activate_deferred(&self.reporting, candidate.native_root())?;
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl DeferredInitialLaunchLifecycle for InitialLaunchLifecycle {
    fn pending_bootstrap_available(&self) -> bool {
        self.pending_certified.available()
    }
    async fn prepare(
        &self,
        candidate: &InitialLaunchCandidate,
    ) -> Result<Box<dyn PreparedInitialLaunchLifecycle>, ContractError> {
        let transition = self.store.lock_presence_transition().await;
        if candidate.session_id() != &self.session {
            return Err(invalid("native completion identity mismatch"));
        }
        self.current().await?;
        let ids = candidate
            .process_ids()
            .ok_or_else(|| invalid("native completion supplied no captured process tuple"))?;
        // IdentityPort's compatibility write is not itself proof of affected rows. Verify both
        // authoritative capsule and compatibility identity after the actual native root write.
        self.identity
            .set_resume_key(&self.session, candidate.native_root())
            .await?;
        let capsule = IdentitySessions::new(&self.store)
            .find(&self.session.0)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| invalid("native identity capsule missing"))?;
        let session = Sessions::new(&self.store)
            .find_by_session_id(&self.session)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| invalid("native compatibility identity missing"))?;
        if capsule.agent_id != self.agent
            || capsule.native_resume_key.as_deref() != Some(candidate.native_root())
            || session.harness_session_id.as_deref() != Some(candidate.native_root())
        {
            return Err(invalid("native resume identity was not retained"));
        }
        self.ledger(ids).await?;
        Ok(Box::new(Prepared {
            _transition: transition,
            observation: self.observation.clone(),
            reporting: self.reporting.clone(),
        }))
    }
    fn revoke(&self) {
        self.pending_certified.revoke();
        self.observation.lock().unwrap().take();
    }
}
