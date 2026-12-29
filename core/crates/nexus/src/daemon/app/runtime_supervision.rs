//! Boot recovery compatibility and durable lifecycle evidence.
//! Continuous restart policy belongs to optional operator tooling.
//! Durable desired intent is independent of process presence; input is never a recovery signal.

use super::*;
use nexus_contracts::{
    GatewayProjectionEffect, GatewayProjectionKind, RuntimeSupervisionReason as Reason,
    RuntimeSupervisionState as Health,
};
use nexus_store::repos::{
    HarnessDesiredState, StartupReviveCandidate, StartupReviveCandidateState as State,
    StartupReviveNoticeStatus, StartupReviveState,
};
use std::time::Duration;

impl AppState {
    /// Enroll only a concrete, exact daemon-owned runtime. Caller holds its lifecycle lease.
    /// Preserve never clears a stop, retries a cap, or renews a failure budget.
    pub(super) async fn enroll_supervision_locked(
        &self,
        row: &SessionRow,
        explicit_reset: bool,
    ) -> Result<(), NexusError> {
        let Some(aid) = row.agent_id.as_deref().filter(|a| !a.is_empty()) else {
            return Ok(());
        };
        if !row.is_agent()
            || !matches!(
                row.transport.as_deref(),
                Some("acp" | "pty" | "codex-appserver" | "opencode-plugin")
            )
        {
            return Ok(());
        }
        let Some(runtime) = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&row.session_id.0)
            .await?
        else {
            return Ok(());
        };
        if runtime.agent_id != aid
            || self.is_runtime_replaced(aid, &runtime.runtime_id).await?
            || !self.is_agent_revive_eligible(aid).await?
        {
            return Ok(());
        }
        // Universal neutral intent is independent of the boot-recovery configuration. Invalid
        // optional counters never veto native readiness, boot, or an explicit lifecycle action.
        if let Err(error) = self
            .ds()
            .enroll_runtime_recovery_intent(&row.session_id.0, aid, now())
            .await
        {
            tracing::warn!(target: "nexus::revive", session=%row.session_id, %error, "could not enroll neutral recovery intent");
        }
        if !self.startup_revive.enabled
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
            || self.is_startup_revive_degraded()
        {
            return Ok(());
        }
        let epoch = self.ds().boot_epoch().await?.unwrap_or_default();
        let ts = now();
        let reports = self
            .ds()
            .mutate_startup_revive_checked_tx("supervision_enroll", ts, |plan, stopped| {
                if self.startup_revive.shutdown.is_cancelled()
                    || stopped.contains(&runtime.runtime_id, aid)
                {
                    return Ok(Vec::new());
                }
                let plan = plan.get_or_insert_with(|| StartupReviveState {
                    boot_epoch: epoch,
                    candidates: Vec::new(),
                });
                let mut changed = Vec::new();
                for old in plan
                    .candidates
                    .iter_mut()
                    .filter(|c| c.agent_id == aid && c.runtime_id != runtime.runtime_id)
                {
                    if old.state != State::Skipped || old.reason_code.as_deref() != Some("replaced")
                    {
                        old.state = State::Skipped;
                        old.reason_code = Some("replaced".into());
                        let report = old.supervision_transition(
                            Health::Disabled,
                            Some(Reason::Replaced),
                            self.startup_revive.max_attempts,
                            ts,
                            None,
                        )?;
                        changed.push((old.runtime_id.clone(), old.agent_id.clone(), report));
                    }
                }
                let index = if let Some(i) = plan
                    .candidates
                    .iter()
                    .position(|c| c.runtime_id == runtime.runtime_id)
                {
                    if plan.candidates[i].agent_id != aid {
                        return Err(NexusError::Invalid("supervision owner mismatch".into()));
                    }
                    i
                } else {
                    plan.candidates.push(StartupReviveCandidate {
                        runtime_id: runtime.runtime_id.clone(),
                        agent_id: aid.into(),
                        session_id: runtime.runtime_id.clone(),
                        harness: runtime.harness.clone(),
                        transport: row.transport.clone().unwrap_or_default(),
                        state: State::Adopted,
                        attempts: 0,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: None,
                    });
                    plan.candidates.len() - 1
                };
                let c = &mut plan.candidates[index];
                if explicit_reset {
                    if let Some(transport) =
                        row.transport.as_deref().filter(|t| !t.trim().is_empty())
                    {
                        c.transport = transport.to_string();
                    }
                    c.state = State::Adopted;
                    c.reason_code = None;
                    let report =
                        c.explicit_supervision_reset(self.startup_revive.max_attempts, ts)?;
                    changed.push((c.runtime_id.clone(), c.agent_id.clone(), report));
                    return Ok(changed);
                }
                if c.supervision.is_some() {
                    return Ok(changed);
                }
                let health = match c.state {
                    State::Failed => Health::Capped,
                    State::Skipped => Health::Disabled,
                    State::Pending | State::InProgress => Health::Restarting,
                    _ => Health::Watching,
                };
                let report = c.supervision_transition(
                    health,
                    None,
                    self.startup_revive.max_attempts,
                    ts,
                    None,
                )?;
                changed.push((c.runtime_id.clone(), c.agent_id.clone(), report));
                Ok(changed)
            })
            .await?;
        for (rid, aid, report) in reports {
            self.project_supervision(&rid, &aid, report).await;
        }
        Ok(())
    }

    /// One explicit retry admission after native plan validation. The request owns the
    /// lifecycle/spawn fences; retries and successful tails never repeat this reset.
    pub(super) async fn stage_operator_supervision_retry_locked(
        &self,
        row: &SessionRow,
    ) -> Result<(), NexusError> {
        self.enroll_supervision_locked(row, true).await?;
        self.checkpoint_operator_supervision_locked(row, State::Pending, Health::Restarting)
            .await
    }

    pub(super) async fn complete_supervision_resume_locked(
        &self,
        row: &SessionRow,
    ) -> Result<(), NexusError> {
        self.enroll_supervision_locked(row, false).await?;
        self.checkpoint_operator_supervision_locked(row, State::Adopted, Health::Watching)
            .await
    }

    /// Update an existing supervision candidate's persisted `transport` after a rolled-back mode
    /// switch without enrolling a previously unsupervised runtime or clearing an operator stop.
    pub(super) async fn sync_existing_supervision_transport_locked(
        &self,
        row: &SessionRow,
    ) -> Result<(), NexusError> {
        if !self.startup_revive.enabled {
            return Ok(());
        }
        let Some(transport) = row.transport.as_deref().filter(|t| !t.trim().is_empty()) else {
            return Ok(());
        };
        let aid = row.agent_id.as_deref().unwrap_or_default();
        let ts = now();
        let _ = self
            .ds()
            .mutate_startup_revive_checked_tx("supervision_transport_sync", ts, |plan, stopped| {
                if self.startup_revive.shutdown.is_cancelled()
                    || stopped.contains(&row.session_id.0, aid)
                {
                    return Ok(());
                }
                if let Some(c) = plan.as_mut().and_then(|p| {
                    p.candidates
                        .iter_mut()
                        .find(|c| c.runtime_id == row.session_id.0 && c.agent_id == aid)
                }) {
                    c.transport = transport.to_string();
                }
                Ok(())
            })
            .await?;
        Ok(())
    }

    async fn checkpoint_operator_supervision_locked(
        &self,
        row: &SessionRow,
        state: State,
        health: Health,
    ) -> Result<(), NexusError> {
        if !self.startup_revive.enabled {
            return Ok(());
        }
        let aid = row.agent_id.as_deref().unwrap_or_default();
        let ts = now();
        let report = self
            .ds()
            .mutate_startup_revive_checked_tx(
                "supervision_operator_checkpoint",
                ts,
                |plan, stopped| {
                    if self.startup_revive.shutdown.is_cancelled()
                        || stopped.contains(&row.session_id.0, aid)
                    {
                        return Ok(None);
                    }
                    let Some(c) = plan.as_mut().and_then(|p| {
                        p.candidates
                            .iter_mut()
                            .find(|c| c.runtime_id == row.session_id.0 && c.agent_id == aid)
                    }) else {
                        return Ok(None);
                    };
                    if c.supervision
                        .as_ref()
                        .is_some_and(|s| s.desired != HarnessDesiredState::Running)
                    {
                        return Ok(None);
                    }
                    c.state = state;
                    c.reason_code = None;
                    c.supervision_transition(
                        health,
                        None,
                        self.startup_revive.max_attempts,
                        ts,
                        None,
                    )
                    .map(Some)
                },
            )
            .await?;
        if let Some(report) = report {
            self.project_supervision(&row.session_id.0, aid, report)
                .await;
        }
        Ok(())
    }

    /// An automatic message is not a second revive authority and cannot reopen a cap.
    /// Existing native liveness may be used immediately; absent supervised runtimes wait.
    pub(super) async fn hold_automatic_supervision(
        &self,
        row: &SessionRow,
    ) -> Result<bool, ContractError> {
        if !self.startup_revive.enabled || self.supervised_process_alive(row) {
            return Ok(false);
        }
        let aid = row.agent_id.as_deref().unwrap_or_default();
        if self
            .is_stopped_checked(&row.session_id.0, aid)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            return Err(ContractError {
                code: -32004,
                message: "runtime was stopped by operator during revive".into(),
            });
        }
        Ok(false)
    }

    pub(super) async fn project_supervision(
        &self,
        rid: &str,
        aid: &str,
        report: nexus_contracts::RuntimeSupervisionReport,
    ) {
        // Wake deadline sleepers only after their durable state changed. This
        // notification is internal scheduling, never model-facing input.
        self.startup_revive.supervision_changed.notify_waiters();
        self.ws.project(GatewayProjectionEffect {
            event_id: format!("supervision:{rid}:{}", report.revision), occurred_at: report.updated_at_ms,
            kind: GatewayProjectionKind::RuntimeSupervisionChanged,
            payload: serde_json::json!({ "runtimeId": rid, "agentId": aid, "supervisionReport": report }),
        }).await;
    }

    /// Await one unfinished boot candidate within its retained immediate attempt budget.
    /// Successful readiness closes the worker; no post-healthy restart timer remains in core.
    pub(super) async fn await_supervision_attempt(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
    ) -> bool {
        loop {
            if self.startup_revive.shutdown.is_cancelled()
                || self.presence.is_background_offline_fenced()
            {
                return false;
            }
            // Register before reading state so a committed stop/reset cannot
            // fall between our read and the deadline sleep.
            let changed = self.startup_revive.supervision_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let Some(c) = self
                .load_cand(epoch, rid)
                .await
                .filter(|c| c.agent_id == aid)
            else {
                return false;
            };
            if c.supervision
                .as_ref()
                .is_some_and(|s| s.desired != HarnessDesiredState::Running)
            {
                return false;
            }
            match c.state {
                State::Skipped => return false,
                State::Failed
                    if !c.supervision.as_ref().is_some_and(|s| {
                        s.report.state == Health::Backoff && s.report.next_retry_at_ms.is_some()
                    }) =>
                {
                    return false
                }
                State::Pending | State::Failed => {
                    // Boot recovery retains the existing durable attempt budget. Steady-state
                    // paced retries are an external policy, never a daemon scheduler.
                    if c.state == State::Failed && c.attempts >= self.startup_revive.max_attempts {
                        return false;
                    }
                    let delay = c
                        .supervision
                        .as_ref()
                        .and_then(|s| s.report.next_retry_at_ms)
                        .unwrap_or(0)
                        .saturating_sub(now());
                    if delay <= 0 {
                        return true;
                    }
                    tokio::select! { biased;
                        _ = self.startup_revive.shutdown.cancelled() => return false,
                        _ = changed => {},
                        // Periodic reconciliation also tolerates wall-clock changes;
                        // long cooldowns do not poll SQLite every 100 milliseconds.
                        _ = tokio::time::sleep(Duration::from_millis((delay as u64).min(
                            self.startup_revive.supervision_poll_ms.load(std::sync::atomic::Ordering::Relaxed)
                        ))) => {}
                    }
                    continue;
                }
                State::InProgress => {
                    // A committed claim may outlive its checkpoint write (or a worker).
                    // Reconcile the existing attempt; never charge another launch just
                    // because storage recovered or this worker was rescheduled.
                    if let Err(error) = self.reconcile_supervision_claim(epoch, rid, aid, &c).await
                    {
                        tracing::warn!(target:"nexus::revive", runtime_id=rid, %error, "supervision claim reconciliation failed closed");
                        tokio::select! { biased;
                            _ = self.startup_revive.shutdown.cancelled() => return false,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                    }
                }
                State::Respawned | State::Adopted => return false,
            }
            tokio::select! { biased;
                _ = self.startup_revive.shutdown.cancelled() => return false,
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
    }

    async fn reconcile_supervision_claim(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        expected: &StartupReviveCandidate,
    ) -> Result<(), NexusError> {
        let Some(lease) = self.lock_cand(aid, rid).await else {
            return Ok(());
        };
        if self.startup_revive.shutdown.is_cancelled()
            || self.is_stopped_checked(rid, aid).await?
            || self.is_runtime_replaced(aid, rid).await?
        {
            return Ok(());
        }
        let Some(row) = Sessions::new(&self.store)
            .find_by_session_id(&SessionId(rid.into()))
            .await?
        else {
            return Ok(());
        };
        if row.agent_id.as_deref().unwrap_or_default() != aid {
            return Ok(());
        }
        let alive = self.supervised_process_alive(&row);
        if !alive {
            let mark = self
                .ds()
                .get_termination_mark(rid, Some(aid))
                .await
                .ok()
                .flatten();
            let shutting_down = self.startup_revive.shutdown.is_cancelled();
            match nexus_store::repos::daemon_state::classify_exit_outcome(
                mark.as_ref(),
                shutting_down,
            ) {
                nexus_store::repos::daemon_state::ExitClassification::StoppedOnPurpose => {
                    let _ = self
                        .record_operator_stop_under_lease(Some(&lease), rid, Some(aid))
                        .await;
                    let _ = self
                        .ds()
                        .clear_termination_mark(rid, Some(aid), now())
                        .await;
                    return Ok(());
                }
                nexus_store::repos::daemon_state::ExitClassification::PlannedReplacement
                | nexus_store::repos::daemon_state::ExitClassification::DaemonOrHostShutdown => {
                    let _ = self
                        .ds()
                        .clear_termination_mark(rid, Some(aid), now())
                        .await;
                    return Ok(());
                }
                nexus_store::repos::daemon_state::ExitClassification::Crash => {
                    // Observed native failure remains charged even if its checkpoint is refused.
                    self.startup_revive
                        .mark_failed_claim(epoch, rid, aid, expected);
                }
            }
        }
        let ts = now();
        let result = self
            .ds()
            .mutate_startup_revive_checked_tx("supervision_reconcile_claim", ts, |plan, stopped| {
                if self.startup_revive.shutdown.is_cancelled() || stopped.contains(rid, aid) {
                    return Ok(None);
                }
                let Some(c) = super::startup_revive::find_cand(plan, epoch, rid).filter(|c| {
                    c.agent_id == aid
                        && c.state == State::InProgress
                        && c.attempts == expected.attempts
                        && c.supervision.as_ref().map(|s| s.generation)
                            == expected.supervision.as_ref().map(|s| s.generation)
                }) else {
                    return Ok(None);
                };
                let capped = !alive && c.attempts >= self.startup_revive.max_attempts;
                let (state, health, reason, retry) = if alive {
                    (State::Adopted, Health::Watching, None, None)
                } else if capped {
                    (
                        State::Failed,
                        Health::Backoff,
                        Some(Reason::RetryLimit),
                        Some(self.startup_revive.capped_retry_at(c.attempts, ts)),
                    )
                } else {
                    let wait = self
                        .startup_revive
                        .backoff(c.attempts)
                        .as_millis()
                        .min(i64::MAX as u128) as i64;
                    (
                        State::Pending,
                        Health::Backoff,
                        Some(Reason::ReviveFailed),
                        Some(
                            ts.saturating_add(wait)
                                .min(nexus_contracts::MAX_RUNTIME_SUPERVISION_REVISION as i64),
                        ),
                    )
                };
                c.state = state;
                c.reason_code = if alive {
                    None
                } else {
                    Some("checkpoint_reconciled".into())
                };
                let report = c.supervision_transition(
                    health,
                    reason,
                    self.startup_revive.max_attempts,
                    ts,
                    retry,
                )?;
                Ok(Some((capped, report)))
            })
            .await?;
        if let Some((capped, report)) = result {
            if capped {
                self.retire_failed_runtime_witness_locked(&lease, aid, rid)
                    .await;
            }
            self.project_supervision(rid, aid, report).await;
        }
        Ok(())
    }

    pub(super) fn supervised_process_alive(&self, row: &SessionRow) -> bool {
        match revive_route(row.transport.as_deref()) {
            ReviveRoute::Acp => self
                .agent_concrete
                .as_ref()
                .is_some_and(|a| a.is_live(&row.session_id)),
            _ => self
                .pty
                .as_ref()
                .is_some_and(|p| p.bound_harness_alive(&row.session_id) == Some(true)),
        }
    }
}
