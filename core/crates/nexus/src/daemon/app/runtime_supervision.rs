//! Continuous, silent harness supervision through the existing revive coordinator.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SupervisionAdmissionMode {
    /// Automatic wake / pending-mail / supervision-worker admission: hold caps without tearing
    /// down or mutating presence when a candidate is already capped/disabled.
    WakeHold,
    /// Periodic input-health detector admission: if a candidate is already capped/disabled while
    /// a wedged/dead backend is still bound, tear it down and surface `not_responding` while the
    /// admission lifecycle lease is still held (closing any race with concurrent explicit resume).
    HealthDetector,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SupervisionAdmissionOutcome {
    NotSupervised,
    RestartActive,
    HeldWithoutRestart,
}

impl AppState {
    fn has_resumable_supervisor_for_row(&self, row: &SessionRow) -> bool {
        match revive_route(row.transport.as_deref()) {
            ReviveRoute::Acp => self.agent_concrete.is_some(),
            ReviveRoute::Pty | ReviveRoute::CodexAppServer | ReviveRoute::OpenCodePlugin => {
                self.pty.is_some()
            }
        }
    }
    /// Enroll only a concrete, exact daemon-owned runtime. Caller holds its lifecycle lease.
    /// Preserve never clears a stop, retries a cap, or renews a failure budget.
    pub(super) async fn enroll_supervision_locked(
        &self,
        row: &SessionRow,
        explicit_reset: bool,
    ) -> Result<(), NexusError> {
        if !self.startup_revive.enabled
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
            || self.is_startup_revive_degraded()
        {
            return Ok(());
        }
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
            .mutate_startup_revive_checked_tx(
                "supervision_transport_sync",
                ts,
                |plan, stopped| {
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
                },
            )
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
        self.admit_supervision_failure(row)
            .await
            .map_err(|e| e.to_contract_error())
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

    /// One inventory sweep discovers fresh successful launches. All retries remain owned by the
    /// same per-runtime coordinator worker, including when no delivery loop or inbox exists.
    pub(super) async fn enroll_live_supervision(&self) -> Result<(), NexusError> {
        for runtime in AgentRuntimes::new(&self.store)
            .list_live_daemon_owned()
            .await?
        {
            if self.startup_revive.shutdown.is_cancelled() {
                break;
            }
            let Some(row) = Sessions::new(&self.store)
                .find_by_session_id(&SessionId(runtime.runtime_id))
                .await?
            else {
                continue;
            };
            let Some(_lease) = self
                .runtime_revive_gate
                .try_acquire_for_runtime(row.agent_id.as_deref(), &row.session_id)
            else {
                continue;
            };
            // Registration precedes native readiness on deferred ACP launches. A store
            // active bit cannot authorize enrollment or teardown of that pending launch.
            if !self.supervised_process_alive(&row) {
                continue;
            }
            self.enroll_supervision_locked(&row, false).await?;
        }
        // Legacy rows acquire a typed report once without resetting their counters/deadline.
        let ts = now();
        let reports = self
            .ds()
            .mutate_startup_revive_checked_tx(
                "supervision_legacy_inventory",
                ts,
                |plan, stopped| {
                    let mut reports = Vec::new();
                    if let Some(plan) = plan {
                        for c in &mut plan.candidates {
                            if c.supervision.is_some() {
                                continue;
                            }
                            let (state, reason) = if stopped.contains(&c.runtime_id, &c.agent_id) {
                                (Health::Disabled, Some(Reason::OperatorStop))
                            } else {
                                match c.state {
                                    State::Failed => (Health::Capped, Some(Reason::RetryLimit)),
                                    State::Skipped => {
                                        (Health::Disabled, Some(Reason::AgentDisabled))
                                    }
                                    State::Pending | State::InProgress => {
                                        (Health::Restarting, Some(Reason::DaemonRestart))
                                    }
                                    _ => (Health::Watching, None),
                                }
                            };
                            let report = c.supervision_transition(
                                state,
                                reason,
                                self.startup_revive.max_attempts,
                                ts,
                                None,
                            )?;
                            reports.push((c.runtime_id.clone(), c.agent_id.clone(), report));
                        }
                    }
                    Ok(reports)
                },
            )
            .await?;
        for (rid, aid, report) in reports {
            self.project_supervision(&rid, &aid, report).await;
        }
        Ok(())
    }

    /// Returns a due candidate. A healthy enrolled candidate remains watched after boot succeeds.
    /// Transient caps retain a paced deadline; permanent rejections and stops stay blocked.
    pub(super) async fn await_supervision_attempt(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
    ) -> bool {
        // Monotonic in-process observation window for `Adopted` runtimes carrying prior
        // `attempts > 0`: tracks `(generation, attempts, started_at)`. Immune to daemon
        // downtime and wall-clock jumps; resets on exit, generation change, or attempt change.
        let mut adopted_watch: Option<(u64, u32, tokio::time::Instant)> = None;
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
                    adopted_watch = None;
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
                    adopted_watch = None;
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
                State::Respawned | State::Adopted => {
                    let Ok(Some(row)) = Sessions::new(&self.store)
                        .find_by_session_id(&SessionId(rid.into()))
                        .await
                    else {
                        return false;
                    };
                    if !self.supervised_process_alive(&row) {
                        adopted_watch = None;
                        if let Err(error) = self.admit_supervision_failure(&row).await {
                            tracing::warn!(target: "nexus::revive", runtime_id=rid, %error, "supervision exit admission failed closed");
                        }
                    } else if c.state == State::Adopted && c.attempts > 0 {
                        let gen = c.supervision.as_ref().map(|s| s.generation).unwrap_or(1);
                        let started = match adopted_watch {
                            Some((g, a, t)) if g == gen && a == c.attempts => t,
                            _ => {
                                let t = tokio::time::Instant::now();
                                adopted_watch = Some((gen, c.attempts, t));
                                t
                            }
                        };
                        if started.elapsed()
                            >= Duration::from_millis(self.startup_revive.crash_loop_window_ms)
                        {
                            if let Err(error) = self
                                .certify_adopted_stability(epoch, rid, aid, gen, c.attempts)
                                .await
                            {
                                tracing::warn!(target: "nexus::revive", runtime_id=rid, %error, "adopted stability certification failed closed");
                            } else {
                                adopted_watch = None;
                            }
                        }
                    } else {
                        adopted_watch = None;
                    }
                }
            }
            tokio::select! { biased;
                _ = self.startup_revive.shutdown.cancelled() => return false,
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
    }

    /// Certify an `Adopted` runtime's crash-loop budget back to 0 ONLY after this daemon has
    /// continuously observed the exact same live runtime stay healthy across the monotonic
    /// `crash_loop_window_ms` watch interval.
    async fn certify_adopted_stability(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        expected_generation: u64,
        expected_attempts: u32,
    ) -> Result<(), NexusError> {
        let Some(_lease) = self.lock_cand(aid, rid).await else {
            return Ok(());
        };
        if self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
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
        if row.agent_id.as_deref().unwrap_or_default() != aid
            || !self.supervised_process_alive(&row)
        {
            return Ok(());
        }
        let ts = now();
        let result = self
            .ds()
            .mutate_startup_revive_checked_tx("supervision_adopted_stable", ts, |plan, stopped| {
                if self.startup_revive.shutdown.is_cancelled() || stopped.contains(rid, aid) {
                    return Ok(None);
                }
                let Some(c) = super::startup_revive::find_cand(plan, epoch, rid).filter(|c| {
                    c.agent_id == aid
                        && c.state == State::Adopted
                        && c.attempts == expected_attempts
                        && c.supervision.as_ref().map(|s| s.generation) == Some(expected_generation)
                }) else {
                    return Ok(None);
                };
                c.attempts = 0;
                c.supervision_transition(
                    Health::Watching,
                    None,
                    self.startup_revive.max_attempts,
                    ts,
                    None,
                )
                .map(Some)
            })
            .await?;
        if let Some(report) = result {
            self.project_supervision(rid, aid, report).await;
        }
        Ok(())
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
            // Observed native failure remains charged even if its checkpoint is refused.
            self.startup_revive
                .mark_failed_claim(epoch, rid, aid, expected);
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

    /// Shared wake/worker detector admission. It performs no spawn and never injects input;
    /// capped/disabled candidates stay held without performing teardown.
    pub(super) async fn admit_supervision_failure(
        &self,
        row: &SessionRow,
    ) -> Result<bool, NexusError> {
        self.admit_supervision_failure_with_mode(row, SupervisionAdmissionMode::WakeHold)
            .await
    }

    /// Periodic input-health detector admission. When supervision is already capped/disabled
    /// (`State::Failed | State::Skipped | desired != Running`) for a confirmed unhealthy backend,
    /// performs exact-owner teardown and `not_responding` materialization while still holding the
    /// admission lifecycle lease so a concurrent explicit resume cannot interleave and get killed.
    pub(super) async fn admit_health_detector_failure(
        &self,
        row: &SessionRow,
    ) -> Result<bool, NexusError> {
        self.admit_supervision_failure_with_mode(row, SupervisionAdmissionMode::HealthDetector)
            .await
    }

    async fn admit_supervision_failure_with_mode(
        &self,
        row: &SessionRow,
        mode: SupervisionAdmissionMode,
    ) -> Result<bool, NexusError> {
        if !self.startup_revive.enabled
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
            || self.is_startup_revive_degraded()
            || !self.has_resumable_supervisor_for_row(row)
        {
            return Ok(false);
        }
        let aid = row.agent_id.as_deref().unwrap_or_default();
        let Some(_lease) = self.lock_cand(aid, &row.session_id.0).await else {
            return Ok(false);
        };
        if self.is_stopped_checked(&row.session_id.0, aid).await?
            || self.is_runtime_replaced(aid, &row.session_id.0).await?
        {
            return Ok(false);
        }
        let Some(current) = Sessions::new(&self.store)
            .find_by_session_id(&row.session_id)
            .await?
        else {
            return Ok(false);
        };
        if current.agent_id != row.agent_id
            || current.transport != row.transport
            || current.agent != row.agent
        {
            return Ok(true);
        }
        // The detector's observation predates this lease. A newer successful resume or
        // publication wins; never tear it down on an old dead/unresponsive snapshot.
        if self.supervised_process_alive(&current) {
            if !matches!(
                self.agent.check_harness_input_health(&row.session_id),
                Some(nexus_contracts::InputHealth::Unresponsive(_))
            ) || current.presence.as_deref() == Some("needs_setup")
                || self.agent.bus_delivery_held(&row.session_id)
            {
                return Ok(true);
            }
        }
        self.enroll_supervision_locked(&current, false).await?;
        let ts = now();
        let report = self
            .ds()
            .mutate_startup_revive_checked_tx("supervision_exit", ts, |plan, stopped| {
                if self.startup_revive.shutdown.is_cancelled()
                    || stopped.contains(&current.session_id.0, aid)
                {
                    return Ok((SupervisionAdmissionOutcome::NotSupervised, None));
                }
                let Some(c) = plan.as_mut().and_then(|p| {
                    p.candidates
                        .iter_mut()
                        .find(|c| c.runtime_id == current.session_id.0 && c.agent_id == aid)
                }) else {
                    return Ok((SupervisionAdmissionOutcome::NotSupervised, None));
                };
                if c.supervision
                    .as_ref()
                    .is_some_and(|s| s.desired != HarnessDesiredState::Running)
                {
                    return Ok((SupervisionAdmissionOutcome::HeldWithoutRestart, None));
                }
                if matches!(c.state, State::Failed | State::Skipped) {
                    return Ok((SupervisionAdmissionOutcome::HeldWithoutRestart, None));
                }
                if matches!(c.state, State::Pending | State::InProgress) {
                    return Ok((SupervisionAdmissionOutcome::RestartActive, None));
                }
                // Respawned is published only after the coordinator's stability interval.
                // An adopted/fresh process must survive the same interval before a later
                // failure may start a new budget. Repeated short-lived adoption cannot reset it.
                let stable = c.state == State::Respawned
                    || c.supervision.as_ref().is_some_and(|s| {
                        s.report.state == Health::Watching
                            && ts.saturating_sub(s.report.updated_at_ms)
                                >= self.startup_revive.crash_loop_window_ms as i64
                    });
                if stable {
                    c.explicit_supervision_reset(self.startup_revive.max_attempts, ts)?;
                } else if let Some(s) = &mut c.supervision {
                    s.generation = s
                        .generation
                        .checked_add(1)
                        .filter(|v| *v <= nexus_contracts::MAX_RUNTIME_SUPERVISION_REVISION)
                        .ok_or_else(|| {
                            NexusError::Invalid("supervision generation exhausted".into())
                        })?;
                }
                c.state = State::Pending;
                c.reason_code = Some("unexpected_exit".into());
                c.supervision_transition(
                    Health::Restarting,
                    Some(Reason::UnexpectedExit),
                    self.startup_revive.max_attempts,
                    ts,
                    None,
                )
                .map(|r| (SupervisionAdmissionOutcome::RestartActive, Some(r)))
            })
            .await?;
        let (outcome, report) = report;
        match outcome {
            SupervisionAdmissionOutcome::NotSupervised => Ok(false),
            SupervisionAdmissionOutcome::RestartActive => {
                if let Some(report) = report {
                    if !self.startup_revive.shutdown.is_cancelled() {
                        self.teardown_harness_row(&current).await;
                        if let Some(w) = &self.loop_wiring {
                            w.teardown_session_transports(&current.session_id);
                        }
                        self.presence
                            .mark_dead_harness_offline(&current.session_id)
                            .await?;
                        self.project_supervision(&current.session_id.0, aid, report)
                            .await;
                    }
                }
                Ok(true)
            }
            SupervisionAdmissionOutcome::HeldWithoutRestart => {
                if mode == SupervisionAdmissionMode::HealthDetector
                    && !self.startup_revive.shutdown.is_cancelled()
                    && !self.presence.is_background_offline_fenced()
                {
                    // Tear down the confirmed-unhealthy backend and materialize `not_responding`
                    // while `_lease` is still held so a concurrent explicit resume cannot publish
                    // a fresh healthy backend in between and be clobbered.
                    self.teardown_harness_row(&current).await;
                    if let Some(w) = &self.loop_wiring {
                        w.teardown_session_transports(&current.session_id);
                    }
                    if !self.startup_revive.shutdown.is_cancelled()
                        && !self.presence.is_background_offline_fenced()
                    {
                        if let Ok(changed) = nexus_store::repos::Inbox::new(&self.store)
                            .mark_recipient_injecting_outcome_unknown(
                                &current.session_id,
                                "delivery outcome unknown because the harness became unresponsive or exited",
                            )
                            .await
                        {
                            if changed > 0 {
                                self.project_delivery_settlements_for_recipient(&current.session_id)
                                    .await;
                            }
                        }
                    }
                    if !self.startup_revive.shutdown.is_cancelled()
                        && !self.presence.is_background_offline_fenced()
                    {
                        self.presence
                            .materialize_not_responding(&current.session_id)
                            .await?;
                    }
                }
                Ok(true)
            }
        }
    }
}
