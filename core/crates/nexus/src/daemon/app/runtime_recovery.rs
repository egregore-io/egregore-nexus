//! Neutral, single-attempt recovery admission. Restart schedules and budgets belong to optional
//! operator tooling; this seam owns exact identity, durable intent and native publication fences.
use super::revive_headed::EnsureAuthority;
use super::*;
use nexus_contracts::{
    RecoverRequest, RecoveryDesired, RecoverySnapshot, RecoveryStatus, SpawnResponse,
};
use nexus_store::repos::HarnessDesiredState;

fn conflict(reason: &str) -> ContractError {
    ContractError {
        code: nexus_contracts::codes::CONFLICT,
        message: reason.into(),
    }
}

impl AppState {
    async fn recovery_row(&self, session: &SessionId) -> Result<SessionRow, ContractError> {
        let row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("recovery session {session}")).to_contract_error()
            })?;
        if !row.is_agent() || row.agent_id.as_deref().is_none_or(str::is_empty) {
            return Err(conflict("recovery requires an exact durable agent runtime"));
        }
        Ok(row)
    }

    pub(crate) async fn recovery_snapshot(
        &self,
        session: &SessionId,
    ) -> Result<RecoverySnapshot, ContractError> {
        let row = self.recovery_row(session).await?;
        let _lease = self.acquire_revive_gate(&row).await;
        self.recovery_snapshot_locked(&row).await
    }

    async fn recovery_snapshot_locked(
        &self,
        row: &SessionRow,
    ) -> Result<RecoverySnapshot, ContractError> {
        let aid = row
            .agent_id
            .as_deref()
            .expect("recovery_row checked durable identity");
        let current = self.recovery_row(&row.session_id).await?;
        if current.agent_id != row.agent_id
            || current.transport != row.transport
            || current.agent != row.agent
        {
            return Err(conflict("runtime binding changed"));
        }
        let intent = self
            .ds()
            .runtime_recovery_intent(&row.session_id.0)
            .await
            .map_err(|error| error.to_contract_error())?;
        if intent.as_ref().is_some_and(|intent| intent.agent_id != aid) {
            return Err(conflict("runtime intent owner changed"));
        }
        let stopped = self
            .is_stopped_checked(&row.session_id.0, aid)
            .await
            .map_err(|error| error.to_contract_error())?;
        let desired = if stopped
            || intent
                .as_ref()
                .is_some_and(|i| i.desired == HarnessDesiredState::OperatorStopped)
        {
            RecoveryDesired::OperatorStopped
        } else if intent.is_some() {
            RecoveryDesired::Running
        } else {
            RecoveryDesired::Unmanaged
        };
        let binding_epoch = self
            .ds()
            .runtime_binding_epoch(&row.session_id.0)
            .await
            .map_err(|e| e.to_contract_error())?;
        let confirmed_absent = intent.as_ref().is_some_and(|i| {
            i.native_absence.as_ref().is_some_and(|proof| {
                proof.intent_revision == i.revision && proof.binding_epoch == binding_epoch
            })
        });
        let status = self
            .recovery_native_status(&current, confirmed_absent)
            .await?;
        let eligible = self
            .is_agent_revive_eligible(aid)
            .await
            .map_err(|error| error.to_contract_error())?
            && !self
                .is_runtime_replaced(aid, &row.session_id.0)
                .await
                .map_err(|error| error.to_contract_error())?;
        let capsule = self.find_identity_capsule(&row.session_id).await?;
        let native_key = row
            .harness_session_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                capsule
                    .as_ref()
                    .and_then(|c| c.native_resume_key.as_deref())
                    .filter(|s| !s.is_empty())
            });
        Ok(RecoverySnapshot {
            agent_id: AgentId(aid.into()),
            session_id: row.session_id.clone(),
            revision: intent.map_or(0, |i| i.revision),
            desired,
            status,
            resumable: desired == RecoveryDesired::Running
                && status == RecoveryStatus::Exited
                && eligible
                && native_key.is_some(),
        })
    }

    /// Inspect native ownership without creating a model turn, opening a native session, or
    /// preparing a launch plan. Missing managers and uncertain external owners remain unverified.
    pub(super) async fn recovery_native_status(
        &self,
        row: &SessionRow,
        confirmed_absent: bool,
    ) -> Result<RecoveryStatus, ContractError> {
        let sid = &row.session_id;
        if row.transport.as_deref() == Some("acp") {
            return Ok(
                match self
                    .agent_concrete
                    .as_ref()
                    .map(|agent| agent.native_owner_alive(sid))
                {
                    Some(Some(true)) => RecoveryStatus::Running,
                    Some(Some(false)) => RecoveryStatus::Exited,
                    Some(None) if confirmed_absent => RecoveryStatus::Exited,
                    _ => RecoveryStatus::Unverified,
                },
            );
        }
        if !matches!(
            row.transport.as_deref(),
            Some("pty" | "codex-appserver" | "opencode-plugin")
        ) {
            return Ok(RecoveryStatus::Unverified);
        }
        let Some(supervisor) = &self.pty else {
            return Ok(RecoveryStatus::Unverified);
        };
        if supervisor.bound_harness_alive(sid) == Some(true) {
            return Ok(RecoveryStatus::Running);
        }
        match supervisor.probe_mux_owner(sid).await {
            nexus_mux::MuxOwnerProbe::LiveVerified { .. } => return Ok(RecoveryStatus::Running),
            nexus_mux::MuxOwnerProbe::LiveUnresponsive { .. }
            | nexus_mux::MuxOwnerProbe::LiveUnverified { .. } => {
                return Ok(RecoveryStatus::Unverified)
            }
            nexus_mux::MuxOwnerProbe::NoOwner { .. } => {}
        }
        // A Codex owner may outlive its mux viewer. Never treat a failed probe as native absence.
        if row.transport.as_deref() == Some("codex-appserver") {
            let (socket, _) = self.codex_upstream_socket_and_pid(sid).await?;
            match nexus_harness_codex::CodexAppServer::probe_socket_state_with_peer_pid(&socket)
                .await
                .0
            {
                nexus_harness_codex::SocketProbeState::Live => return Ok(RecoveryStatus::Running),
                nexus_harness_codex::SocketProbeState::AbsentOrRefused => {}
                _ => return Ok(RecoveryStatus::Unverified),
            }
        }
        Ok(RecoveryStatus::Exited)
    }

    /// Caller holds the lifecycle lease. Only a matching prior positive cleanup receipt can
    /// cross the daemon's own metadata-only retirement; absence is never inferred here.
    pub(super) async fn confirmed_native_absence_revision(&self, row: &SessionRow) -> Option<u64> {
        let intent = self
            .ds()
            .runtime_recovery_intent(&row.session_id.0)
            .await
            .ok()
            .flatten()?;
        let epoch = self
            .ds()
            .runtime_binding_epoch(&row.session_id.0)
            .await
            .ok()?;
        (row.agent_id.as_deref() == Some(intent.agent_id.as_str())
            && intent.desired == HarnessDesiredState::Running
            && intent.native_absence.as_ref().is_some_and(|proof| {
                proof.intent_revision == intent.revision && proof.binding_epoch == epoch
            }))
        .then_some(intent.revision)
    }

    /// Caller retains the same lifecycle lease across this exact no-spawn retirement. Stop,
    /// replacement, intent revision and the new binding epoch still fence the store write.
    pub(super) async fn carry_native_absence_after_retirement(
        &self,
        row: &SessionRow,
        revision: u64,
    ) {
        let aid = row.agent_id.as_deref().unwrap_or_default();
        if self
            .is_runtime_replaced(aid, &row.session_id.0)
            .await
            .unwrap_or(true)
        {
            return;
        }
        if let Ok(epoch) = self.ds().runtime_binding_epoch(&row.session_id.0).await {
            let _ = self
                .ds()
                .attest_runtime_native_absence(&row.session_id.0, aid, revision, &epoch, now())
                .await;
        }
    }

    /// Exact failed native-open cleanup, observed outside the lease, may establish durable
    /// absence only after all existing intent, Stop, replacement and binding fences still match.
    pub(super) async fn attest_native_absence_after_cleanup(
        &self,
        row: &SessionRow,
        revision: u64,
        binding_epoch: &str,
        revocation_epoch: u64,
    ) {
        let lease = self.acquire_revive_gate(row).await;
        let aid = row.agent_id.as_deref().unwrap_or_default();
        if self.startup_revive.shutdown.is_cancelled()
            || lease.revocation_epoch() != revocation_epoch
            || self
                .is_runtime_replaced(aid, &row.session_id.0)
                .await
                .unwrap_or(true)
        {
            return;
        }
        let current = self.recovery_row(&row.session_id).await;
        if !current.is_ok_and(|current| {
            current.agent_id == row.agent_id && current.transport == row.transport
        }) {
            return;
        }
        if let Err(error) = self
            .ds()
            .attest_runtime_native_absence(&row.session_id.0, aid, revision, binding_epoch, now())
            .await
        {
            tracing::warn!(target: "nexus::revive", session=%row.session_id, %error, "could not retain confirmed native cleanup evidence");
        }
    }

    pub(super) async fn check_conditional_recovery_intent(
        &self,
        row: &SessionRow,
        revision: u64,
    ) -> Result<(), ContractError> {
        let aid = row.agent_id.as_deref().unwrap_or_default();
        let intent = self
            .ds()
            .runtime_recovery_intent(&row.session_id.0)
            .await
            .map_err(|error| error.to_contract_error())?;
        if intent.is_none_or(|i| {
            i.agent_id != aid || i.revision != revision || i.desired != HarnessDesiredState::Running
        }) || self
            .is_stopped_checked(&row.session_id.0, aid)
            .await
            .map_err(|error| error.to_contract_error())?
        {
            return Err(conflict(
                "conditional recovery intent changed or was stopped",
            ));
        }
        Ok(())
    }

    pub(crate) async fn recover_registered_session(
        &self,
        request: RecoverRequest,
    ) -> Result<SpawnResponse, ContractError> {
        if request.expected_revision == 0
            || request.expected_revision
                >= nexus_contracts::agents::MAX_RUNTIME_SUPERVISION_REVISION
        {
            return Err(NexusError::Invalid("invalid recovery revision".into()).to_contract_error());
        }
        let row = self.recovery_row(&request.session_id).await?;
        let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(
            row.agent_id.as_deref(),
            &row.session_id,
        );
        let _spawn = self
            .runtime_revive_gate
            .acquire_spawn(&key, &self.startup_revive.shutdown)
            .await
            .ok_or_else(|| conflict("daemon is shutting down"))?;
        let lease = self.acquire_revive_gate(&row).await;
        let snapshot = self.recovery_snapshot_locked(&row).await?;
        if snapshot.revision != request.expected_revision || !snapshot.resumable {
            return Err(conflict(
                "recovery requires unchanged running intent and a proven exited owner",
            ));
        }
        let claimed = self
            .ds()
            .claim_runtime_recovery(
                &row.session_id.0,
                &snapshot.agent_id.0,
                request.expected_revision,
                now(),
            )
            .await
            .map_err(|error| error.to_contract_error())?;
        let epoch = lease.revocation_epoch();
        drop(lease);
        let (session_id, _) = self
            .ensure_via_two_stage_holding_spawn(
                row,
                None,
                EnsureAuthority::ConditionalRecovery(claimed),
                epoch,
            )
            .await?;
        if session_id != request.session_id {
            return Err(conflict("recovery returned a different canonical session"));
        }
        Ok(SpawnResponse { session_id })
    }
}
