//! Built-in daemon startup-revive coordinator, capture, degraded-mode policy, and status helpers
//! (strictly harness-name-free).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nexus_contracts::{RuntimeSupervisionReason as Reason, RuntimeSupervisionState as Health};
use nexus_store::repos::{
    DaemonState, HarnessDesiredState, StartupReviveCandidate,
    StartupReviveCandidateState as CState, StartupReviveNoticeStatus as NStatus,
    StartupReviveState,
};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::revive_headed::{BindFailure, BindLoss, EnsureOutcome, PublicationFence, RevivePlan};
use super::startup_revive_notices::merge_candidates;
use super::*;
use crate::daemon::runtime_revive_gate::{LifecycleKey, LifecycleLease};

/// Fixed operator-visible degraded reason when identity/store open succeeded but boot
/// startup-revive plan capture alone failed. Never includes raw SQL/storage payloads.
pub const STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED: &str = "startup_revive_plan_capture_failed";

/// Reservation identity is allocated before the durable claim, so cancellation after
/// commit cannot lose the evidence needed to refund this coordinator's own work.
#[derive(Clone)]
struct ActiveReviveAttempt {
    id: u64,
    cancel: CancellationToken,
    runtime_id: String,
    agent_id: String,
    boot_epoch: String,
    generation: u64,
    charged_attempts: u32,
    refundable: Arc<AtomicBool>,
}

#[derive(Default)]
pub(super) struct CoordInner {
    next_id: u64,
    active: HashMap<String, ActiveReviveAttempt>,
    // Retain snapshots across outer cancellation or a bounded checkpoint timeout.
    shutdown_refunds: Vec<ActiveReviveAttempt>,
    pub(super) workers: HashSet<String>,
    pub(super) tasks: Vec<JoinHandle<()>>,
    pub(super) degraded_boot_epoch: Option<String>,
}

pub(crate) struct StartupReviveCoordinator {
    pub(crate) enabled: bool,
    pub(crate) max_attempts: u32,
    pub(crate) base_backoff_ms: u64,
    pub(crate) max_backoff_ms: u64,
    pub(crate) attempt_timeout_ms: u64,
    pub(crate) crash_loop_window_ms: u64,
    pub(crate) concurrency: Arc<Semaphore>,
    pub(crate) shutdown: CancellationToken,
    processes_at_shutdown: OnceLock<HashMap<String, bool>>,
    pub(super) degraded_plan_capture: AtomicBool,
    pub(super) readiness_poll_ms: AtomicU64,
    pub(super) supervision_poll_ms: AtomicU64,
    pub(super) supervision_changed: tokio::sync::Notify,
    pub(super) supervision_started: AtomicBool,
    pub(super) inner: Mutex<CoordInner>,
}

impl Drop for StartupReviveCoordinator {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Ok(mut g) = self.inner.lock() {
            for attempt in g.active.values() {
                attempt.cancel.cancel();
            }
            for t in g.tasks.drain(..) {
                t.abort();
            }
        }
    }
}

struct SupervisionWorkerGuard {
    coord: Arc<StartupReviveCoordinator>,
    rid: String,
}
impl Drop for SupervisionWorkerGuard {
    fn drop(&mut self) {
        self.coord.inner.lock().unwrap().workers.remove(&self.rid);
    }
}

struct ShutdownDrainGuard<'a> {
    coord: &'a StartupReviveCoordinator,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for ShutdownDrainGuard<'_> {
    fn drop(&mut self) {
        if self.tasks.is_empty() {
            return;
        }
        for t in &self.tasks {
            t.abort();
        }
        if let Ok(mut g) = self.coord.inner.lock() {
            g.tasks.append(&mut self.tasks);
        }
    }
}

impl StartupReviveCoordinator {
    pub(crate) fn from_config(c: &Config) -> Self {
        Self {
            enabled: c.revive_on_startup,
            max_attempts: c.revive_max_attempts,
            base_backoff_ms: c.revive_base_backoff_ms,
            max_backoff_ms: c.revive_max_backoff_ms,
            attempt_timeout_ms: c.revive_attempt_timeout_ms,
            crash_loop_window_ms: c.revive_crash_loop_window_ms,
            concurrency: Arc::new(Semaphore::new(c.revive_max_concurrency.max(1))),
            shutdown: CancellationToken::new(),
            processes_at_shutdown: OnceLock::new(),
            degraded_plan_capture: AtomicBool::new(false),
            readiness_poll_ms: AtomicU64::new(5_000),
            supervision_poll_ms: AtomicU64::new(60_000),
            supervision_changed: tokio::sync::Notify::new(),
            supervision_started: AtomicBool::new(false),
            inner: Mutex::new(CoordInner::default()),
        }
    }

    fn alloc(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        generation: u64,
        charged_attempts: u32,
        cancel: CancellationToken,
    ) -> (u64, Arc<AtomicBool>) {
        let mut g = self.inner.lock().unwrap();
        g.next_id += 1;
        let id = g.next_id;
        let refundable = Arc::new(AtomicBool::new(false));
        let attempt = ActiveReviveAttempt {
            id,
            cancel,
            runtime_id: rid.into(),
            agent_id: aid.into(),
            boot_epoch: epoch.into(),
            generation,
            charged_attempts,
            refundable: refundable.clone(),
        };
        if let Some(prev) = g.active.insert(rid.into(), attempt) {
            prev.cancel.cancel();
        }
        (id, refundable)
    }

    pub(super) fn is_owner(&self, rid: &str, attempt_id: u64) -> bool {
        self.inner
            .lock()
            .unwrap()
            .active
            .get(rid)
            .is_some_and(|attempt| attempt.id == attempt_id && !attempt.cancel.is_cancelled())
    }

    fn mark_failed(&self, rid: &str, attempt_id: u64) {
        let g = self.inner.lock().unwrap();
        if let Some(attempt) = g.active.get(rid).filter(|attempt| attempt.id == attempt_id) {
            attempt.refundable.store(false, Ordering::SeqCst);
        }
    }

    pub(super) fn mark_failed_claim(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        candidate: &StartupReviveCandidate,
    ) {
        let g = self.inner.lock().unwrap();
        if let Some(attempt) = g.active.get(rid).filter(|attempt| {
            attempt.boot_epoch == epoch
                && attempt.agent_id == aid
                && attempt.charged_attempts == candidate.attempts
                && candidate.supervision.as_ref().map(|s| s.generation) == Some(attempt.generation)
        }) {
            attempt.refundable.store(false, Ordering::SeqCst);
        }
    }

    fn disarm_unclaimed(&self, rid: &str, attempt_id: u64) {
        let mut g = self.inner.lock().unwrap();
        if g.active
            .get(rid)
            .is_some_and(|attempt| attempt.id == attempt_id)
        {
            if let Some(attempt) = g.active.remove(rid) {
                attempt.refundable.store(false, Ordering::SeqCst);
                attempt.cancel.cancel();
            }
        }
    }

    fn cancel_runtime(&self, rid: &str) {
        let mut g = self.inner.lock().unwrap();
        if let Some(attempt) = g.active.remove(rid) {
            attempt.refundable.store(false, Ordering::SeqCst);
            attempt.cancel.cancel();
        }
    }

    /// The immediate cap bounds a burst, not the lifetime of desired-running intent.
    /// Persist the resulting deadline; scans, mail and reboot cannot accelerate it.
    pub(super) fn capped_retry_at(&self, attempts: u32, ts: i64) -> i64 {
        let step = attempts.saturating_sub(self.max_attempts).min(4);
        let wait_ms = 300_000_i64.saturating_mul(1_i64 << step).min(3_600_000);
        ts.saturating_add(wait_ms)
            .min(nexus_contracts::MAX_RUNTIME_SUPERVISION_REVISION as i64)
    }

    pub(super) fn backoff(&self, attempts: u32) -> Duration {
        let ms = self
            .base_backoff_ms
            .saturating_mul(1u64 << attempts.saturating_sub(1).min(10))
            .min(self.max_backoff_ms);
        Duration::from_millis(ms)
    }
}

/// Only failed native launch/readiness is retryable without a new operator decision.
/// Invalid resume/setup/identity failures remain blocked; never classify error prose.
pub(super) fn transient_supervision_failure(reason: Option<&str>) -> bool {
    matches!(
        reason,
        Some(
            "spawn_failed"
                | "attempt_timeout"
                | "bind_failed"
                | "crash_loop"
                | "max_attempts_exceeded"
                | "checkpoint_reconciled"
        )
    )
}

enum AttemptStep {
    Done,
    Hold(&'static str),
    Retry(u32, &'static str, CancellationToken),
}

pub(super) fn find_cand<'a>(
    plan: &'a mut Option<StartupReviveState>,
    epoch: &str,
    rid: &str,
) -> Option<&'a mut StartupReviveCandidate> {
    plan.as_mut()
        .filter(|p| p.boot_epoch == epoch)?
        .candidates
        .iter_mut()
        .find(|c| c.runtime_id == rid)
}

impl AppState {
    pub(super) fn ds(&self) -> DaemonState<'_> {
        DaemonState::new(&self.store)
    }

    pub fn is_startup_revive_degraded(&self) -> bool {
        self.startup_revive
            .degraded_plan_capture
            .load(Ordering::Acquire)
    }

    pub(crate) async fn enter_startup_revive_degraded_mode(&self) {
        let epoch = self
            .ds()
            .boot_epoch()
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        self.startup_revive
            .inner
            .lock()
            .unwrap()
            .degraded_boot_epoch = Some(epoch);
        self.startup_revive
            .degraded_plan_capture
            .store(true, Ordering::Release);
    }

    pub(super) async fn lock_cand(&self, aid: &str, rid: &str) -> Option<LifecycleLease> {
        let key =
            LifecycleKey::for_runtime((!aid.is_empty()).then_some(aid), &SessionId(rid.into()));
        self.runtime_revive_gate
            .acquire_cancellable(&key, &self.startup_revive.shutdown)
            .await
    }

    pub(super) async fn is_stopped(&self, rid: &str, aid: &str) -> bool {
        self.ds()
            .startup_revive_operator_stopped()
            .await
            .is_ok_and(|s| s.contains(rid, aid))
    }

    pub(super) async fn is_stopped_checked(
        &self,
        rid: &str,
        aid: &str,
    ) -> Result<bool, NexusError> {
        Ok(self
            .ds()
            .startup_revive_operator_stopped()
            .await?
            .contains(rid, aid))
    }

    pub(super) async fn is_runtime_replaced(
        &self,
        aid: &str,
        rid: &str,
    ) -> Result<bool, NexusError> {
        if aid.is_empty() {
            return Ok(false);
        }
        Ok(Sessions::new(&self.store)
            .active_runtime_session_for_agent(aid)
            .await?
            .is_some_and(|active| active.session_id.0 != rid))
    }

    pub(crate) async fn acquire_revive_gate(&self, row: &SessionRow) -> LifecycleLease {
        self.runtime_revive_gate
            .acquire_for_runtime(row.agent_id.as_deref(), &row.session_id)
            .await
    }

    pub(crate) fn freeze_runtimes_at_shutdown(&self) {
        // Exit detectors and launch admission freeze before teardown or scope exit.
        self.startup_revive.shutdown.cancel();
        // Sample the owned processes at shutdown entry. A process killed later during
        // command drain or service teardown was still live for this restart.
        self.startup_revive.processes_at_shutdown.get_or_init(|| {
            let mut samples = self
                .agent_concrete
                .as_ref()
                .map(|a| a.session_liveness())
                .unwrap_or_default();
            // Use the same transport priority as turn dispatch when bindings overlap.
            if let Some(supervisor) = &self.pty {
                samples.extend(supervisor.session_liveness());
            }
            samples
                .into_iter()
                .map(|(sid, alive)| (sid.0, alive))
                .collect()
        });
    }

    pub(crate) async fn capture_startup_revive_for_shutdown(&self) -> Result<usize, NexusError> {
        Ok(self
            .capture_snapshot("startup_revive_shutdown_capture", false, true)
            .await?
            .candidates
            .len())
    }

    pub(crate) async fn capture_startup_revive_on_boot(
        &self,
    ) -> Result<StartupReviveState, NexusError> {
        self.capture_snapshot("startup_revive_boot_capture", true, self.revive_on_startup)
            .await
    }

    async fn capture_snapshot(
        &self,
        label: &str,
        is_boot: bool,
        enabled: bool,
    ) -> Result<StartupReviveState, NexusError> {
        let mut live = AgentRuntimes::new(&self.store)
            .list_live_daemon_owned()
            .await?;
        let existing = self.ds().startup_revive_state().await?;
        if is_boot && enabled {
            // Upgrade/restart loss may leave an inactive descriptor without any prior
            // supervision plan. Use the same exact agent-id selector as ordinary revive;
            // active/presence is actual liveness, not an operator-stop decision.
            let sessions = Sessions::new(&self.store);
            let runtimes = AgentRuntimes::new(&self.store);
            for agent in Agents::new(&self.store).list(None, false).await? {
                if !self.is_agent_revive_eligible(&agent.agent_id).await? {
                    continue;
                }
                let row = match sessions
                    .active_runtime_session_for_agent(&agent.agent_id)
                    .await?
                {
                    Some(row) => Some(row),
                    None => {
                        // Persisted desired ownership beats historical fallback selection.
                        // A cap or pending successor cannot be replaced by an older inactive
                        // compatibility row merely because no process is currently active.
                        if existing.as_ref().is_some_and(|p| {
                            p.candidates.iter().any(|c| {
                                c.agent_id == agent.agent_id
                                    && c.reason_code.as_deref() != Some("replaced")
                            })
                        }) {
                            continue;
                        }
                        sessions.find_by_agent_id(&agent.agent_id).await?
                    }
                };
                let Some(row) = row else {
                    continue;
                };
                if !row.is_agent()
                    || row.agent_id.as_deref() != Some(agent.agent_id.as_str())
                    || !matches!(
                        row.transport.as_deref(),
                        Some("acp" | "pty" | "codex-appserver" | "opencode-plugin")
                    )
                    || self
                        .is_stopped_checked(&row.session_id.0, &agent.agent_id)
                        .await?
                    || live.iter().any(|r| r.runtime_id == row.session_id.0)
                {
                    continue;
                }
                if let Some(runtime) = runtimes.find_by_runtime_id(&row.session_id.0).await? {
                    if runtime.agent_id == agent.agent_id && runtime.transport == row.transport {
                        live.push(runtime);
                    }
                }
            }
        }
        let observed = self
            .startup_revive
            .processes_at_shutdown
            .get()
            .filter(|_| !is_boot);
        if let Some(observed) = observed {
            // In the fully supervised daemon, an active store row without a bound process
            // is stale. Other embedders can supply transports outside these registries.
            let fully_supervised = self.pty.is_some()
                && self.agent_concrete.is_some()
                && !self.is_startup_revive_degraded();
            live.retain(|r| {
                observed
                    .get(&r.runtime_id)
                    .copied()
                    .unwrap_or(!fully_supervised)
            });
        }
        let epoch = self
            .ds()
            .boot_epoch()
            .await?
            .filter(|e| !e.is_empty())
            .unwrap_or_else(|| format!("boot_{}", Self::random_suffix()));
        let ids: HashSet<String> = live
            .iter()
            .map(|r| &r.agent_id)
            .chain(
                existing
                    .iter()
                    .flat_map(|p| &p.candidates)
                    .map(|c| &c.agent_id),
            )
            .filter(|id| !id.is_empty())
            .cloned()
            .collect();
        let mut eligible = HashMap::with_capacity(ids.len());
        for id in ids {
            eligible.insert(id.clone(), self.is_agent_revive_eligible(&id).await?);
        }
        self.ds()
            .mutate_startup_revive_checked_tx(label, now(), |plan, stopped| {
                let boot_epoch = if is_boot {
                    epoch
                } else {
                    plan.as_ref()
                        .map(|p| p.boot_epoch.clone())
                        .filter(|e| !e.is_empty())
                        .unwrap_or(epoch)
                };
                let mut frozen = StartupReviveState {
                    boot_epoch,
                    candidates: merge_candidates(
                        plan.as_ref(),
                        &live,
                        stopped,
                        &eligible,
                        is_boot,
                        enabled,
                    ),
                };
                for c in &mut frozen.candidates {
                    if c.state == CState::Failed
                        && transient_supervision_failure(c.reason_code.as_deref())
                        && c.supervision
                            .as_ref()
                            .is_none_or(|s| s.report.state == Health::Capped)
                    {
                        let ts = now();
                        c.supervision_transition(
                            Health::Backoff,
                            Some(Reason::RetryLimit),
                            self.startup_revive.max_attempts,
                            ts,
                            Some(self.startup_revive.capped_retry_at(c.attempts, ts)),
                        )?;
                    }
                    if c.supervision.is_none() {
                        let (state, reason) = match c.state {
                            CState::Failed => (Health::Capped, Some(Reason::RetryLimit)),
                            CState::Skipped => (
                                Health::Disabled,
                                Some(match c.reason_code.as_deref() {
                                    Some("operator_stopped") => Reason::OperatorStop,
                                    Some("disabled_by_config") => Reason::DisabledByConfig,
                                    Some("replaced") => Reason::Replaced,
                                    _ => Reason::AgentDisabled,
                                }),
                            ),
                            CState::Respawned | CState::Adopted => (Health::Watching, None),
                            _ => (Health::Restarting, Some(Reason::DaemonRestart)),
                        };
                        c.supervision_transition(
                            state,
                            reason,
                            self.startup_revive.max_attempts,
                            now(),
                            None,
                        )?;
                        if reason == Some(Reason::OperatorStop) {
                            c.supervision.as_mut().unwrap().desired =
                                nexus_store::repos::HarnessDesiredState::OperatorStopped;
                        }
                    }
                    if let Some(supervision) = &c.supervision {
                        if c.state == CState::Skipped {
                            let reason = match c.reason_code.as_deref() {
                                Some("replaced") => Reason::Replaced,
                                Some("operator_stopped") => Reason::OperatorStop,
                                Some("disabled_by_config") => Reason::DisabledByConfig,
                                _ => Reason::AgentDisabled,
                            };
                            if supervision.report.state != Health::Disabled
                                || supervision.report.reason != Some(reason)
                            {
                                c.supervision_transition(
                                    Health::Disabled,
                                    Some(reason),
                                    self.startup_revive.max_attempts,
                                    now(),
                                    None,
                                )?;
                            }
                        } else if is_boot
                            && c.state == CState::Pending
                            && supervision.report.state == Health::Watching
                        {
                            c.supervision_transition(
                                Health::Restarting,
                                Some(Reason::DaemonRestart),
                                self.startup_revive.max_attempts,
                                now(),
                                None,
                            )?;
                        }
                    }
                }
                *plan = Some(frozen.clone());
                Ok(frozen)
            })
            .await
    }

    pub(crate) async fn record_operator_stop_under_lease(
        &self,
        lease: Option<&LifecycleLease>,
        rid: &str,
        aid: Option<&str>,
    ) -> Result<(), ContractError> {
        if let Some(l) = lease {
            l.cancel_active();
        }
        self.startup_revive.cancel_runtime(rid);
        self.ds()
            .record_startup_revive_operator_stop(rid, aid, now())
            .await
            .map_err(|e| e.to_contract_error())?;
        if let Ok(Some(plan)) = self.ds().startup_revive_state().await {
            for c in plan.candidates.into_iter().filter(|c| {
                c.runtime_id == rid || aid.is_some_and(|a| !a.is_empty() && c.agent_id == a)
            }) {
                if let Some(s) = c.supervision {
                    self.project_supervision(&c.runtime_id, &c.agent_id, s.report)
                        .await;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn clear_operator_stop_under_lease(
        &self,
        lease: &LifecycleLease,
        rid: &str,
        aid: Option<&str>,
    ) -> Result<(), ContractError> {
        lease.cancel_active();
        self.startup_revive.cancel_runtime(rid);
        self.ds()
            .clear_startup_revive_operator_stop(rid, aid, now())
            .await
            .map(|_| ())
            .map_err(|e| e.to_contract_error())
    }

    pub(crate) async fn clear_operator_stop_for_row(
        &self,
        row: &SessionRow,
    ) -> Result<(), ContractError> {
        let lease = self.acquire_revive_gate(row).await;
        self.clear_operator_stop_under_lease(&lease, &row.session_id.0, row.agent_id.as_deref())
            .await
    }

    pub async fn start_startup_revive_coordinator(&self) {
        if !self.startup_revive.enabled
            || self.is_startup_revive_degraded()
            || self.startup_revive.shutdown.is_cancelled()
            || self
                .startup_revive
                .supervision_started
                .swap(true, Ordering::AcqRel)
        {
            return;
        }
        if let Ok(Some(plan)) = self.ds().startup_revive_state().await {
            for c in plan.candidates {
                if let Some(s) = c.supervision {
                    self.project_supervision(&c.runtime_id, &c.agent_id, s.report)
                        .await;
                }
            }
        }
        let st = self.clone();
        let task = tokio::spawn(async move {
            loop {
                if st.startup_revive.shutdown.is_cancelled() {
                    break;
                }
                if let Err(error) = st.enroll_live_supervision().await {
                    tracing::warn!(target: "nexus::revive", %error, "supervision inventory failed closed");
                } else {
                    st.schedule_supervision_workers().await;
                }
                tokio::select! { biased;
                    _ = st.startup_revive.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        });
        self.startup_revive.inner.lock().unwrap().tasks.push(task);
    }

    async fn schedule_supervision_workers(&self) {
        let Ok(Some(plan)) = self.ds().startup_revive_state().await else {
            return;
        };
        for c in plan.candidates.into_iter().filter(|c| {
            matches!(
                c.state,
                CState::Pending | CState::InProgress | CState::Respawned | CState::Adopted
            ) || (c.state == CState::Failed
                && c.supervision.as_ref().is_some_and(|s| {
                    s.report.state == Health::Backoff && s.report.next_retry_at_ms.is_some()
                }))
        }) {
            let mut g = self.startup_revive.inner.lock().unwrap();
            if self.startup_revive.shutdown.is_cancelled() {
                break;
            }
            if !g.workers.insert(c.runtime_id.clone()) {
                continue;
            }
            let (st, epoch) = (self.clone(), plan.boot_epoch.clone());
            let h = tokio::spawn(async move {
                let _guard = SupervisionWorkerGuard {
                    coord: st.startup_revive.clone(),
                    rid: c.runtime_id.clone(),
                };
                st.run_candidate_revive_loop(epoch, c.runtime_id, c.agent_id)
                    .await;
            });
            g.tasks.retain(|t| !t.is_finished());
            g.tasks.push(h);
        }
    }

    pub async fn shutdown_startup_revive_coordinator(&self) {
        let mut guard = {
            let mut g = self.startup_revive.inner.lock().unwrap();
            let active: Vec<_> = g.active.values().cloned().collect();
            for attempt in active {
                if !g
                    .shutdown_refunds
                    .iter()
                    .any(|saved| saved.id == attempt.id)
                {
                    g.shutdown_refunds.push(attempt);
                }
            }
            self.startup_revive.shutdown.cancel();
            for attempt in g.active.values() {
                attempt.cancel.cancel();
            }
            let tasks = std::mem::take(&mut g.tasks);
            ShutdownDrainGuard {
                coord: &self.startup_revive,
                tasks,
            }
        };
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while let Some(t) = guard.tasks.last_mut() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() || tokio::time::timeout(remaining, &mut *t).await.is_err() {
                t.abort();
                let _ = (&mut *t).await;
            }
            guard.tasks.pop();
        }
        // Graceful shutdown is not a crash-loop failure. Claims canceled during open or
        // stability retain desired intent and refund that unfinished reservation once.
        // The checkpoint writer may be held by another shutdown participant. Never
        // wait indefinitely for it after joining workers, or retain a detached
        // refund future that could run after this shutdown call has returned.
        let owned = self
            .startup_revive
            .inner
            .lock()
            .unwrap()
            .shutdown_refunds
            .clone();
        let state = self.ds();
        let refund = state.mutate_startup_revive_checked_tx(
            "supervision_shutdown_refund",
            now(),
            |plan, stopped| {
                if let Some(plan) = plan {
                    let epoch = &plan.boot_epoch;
                    for c in &mut plan.candidates {
                        if c.state == CState::InProgress
                            && !stopped.contains(&c.runtime_id, &c.agent_id)
                            && c.supervision
                                .as_ref()
                                .is_some_and(|s| s.desired == HarnessDesiredState::Running)
                            && owned.iter().any(|attempt| {
                                attempt.refundable.load(Ordering::SeqCst)
                                    && attempt.boot_epoch == *epoch
                                    && attempt.runtime_id == c.runtime_id
                                    && attempt.agent_id == c.agent_id
                                    && attempt.charged_attempts == c.attempts
                                    && c.supervision.as_ref().map(|s| s.generation)
                                        == Some(attempt.generation)
                            })
                        {
                            c.attempts = c.attempts.saturating_sub(1);
                            let ts = now();
                            let capped = c.attempts >= self.startup_revive.max_attempts;
                            c.state = if capped {
                                CState::Failed
                            } else {
                                CState::Pending
                            };
                            c.supervision_transition(
                                if capped {
                                    Health::Backoff
                                } else {
                                    Health::Restarting
                                },
                                Some(Reason::DaemonRestart),
                                self.startup_revive.max_attempts,
                                ts,
                                capped.then(|| self.startup_revive.capped_retry_at(c.attempts, ts)),
                            )?;
                        }
                    }
                }
                Ok(())
            },
        );
        match tokio::time::timeout(Duration::from_millis(500), refund).await {
            Ok(Ok(())) => {
                for attempt in &owned {
                    attempt.refundable.store(false, Ordering::SeqCst);
                }
            }
            Ok(Err(error)) => {
                tracing::warn!(target:"nexus::revive", %error, "shutdown supervision checkpoint failed; preserving durable claims");
            }
            Err(_) => {
                tracing::warn!(target:"nexus::revive", "shutdown supervision checkpoint timed out; preserving durable claims");
            }
        }
    }

    pub(crate) async fn should_skip_pending_mail_revive(
        &self,
        rid: &str,
        aid: Option<&str>,
    ) -> bool {
        if self.is_startup_revive_degraded() {
            return true;
        }
        let aid = aid.unwrap_or_default();
        if self.is_stopped(rid, aid).await {
            return true;
        }
        let Ok(Some(plan)) = self.ds().startup_revive_state().await else {
            return false;
        };
        plan.candidates
            .iter()
            .find(|c| c.runtime_id == rid || (!aid.is_empty() && c.agent_id == aid))
            .is_some_and(|c| {
                c.state != CState::Skipped || c.reason_code.as_deref() != Some("disabled_by_config")
            })
    }

    async fn run_candidate_revive_loop(&self, epoch: String, rid: String, aid: String) {
        let sd = self.startup_revive.shutdown.clone();
        let mut last_hold_reason: Option<&'static str> = None;
        while !sd.is_cancelled() {
            if !self.await_supervision_attempt(&epoch, &rid, &aid).await {
                return;
            }
            let key = LifecycleKey::for_runtime(
                (!aid.is_empty()).then_some(aid.as_str()),
                &SessionId(rid.clone()),
            );
            let Some(spawn) = self.runtime_revive_gate.acquire_spawn(&key, &sd).await else {
                return;
            };
            let permit = tokio::select! {
                biased;
                _ = sd.cancelled() => return,
                p = self.startup_revive.concurrency.clone().acquire_owned() => match p { Ok(p) => p, Err(_) => return }
            };
            let step = self
                .run_one_revive_attempt(&epoch, &rid, &aid, permit)
                .await;
            // Neither desktop readiness nor launch backoff may starve unrelated candidates.
            drop(spawn);
            match step {
                AttemptStep::Done => continue,
                AttemptStep::Hold(reason) => {
                    if last_hold_reason != Some(reason) {
                        tracing::warn!(
                            target: "nexus::revive",
                            runtime_id = %rid,
                            agent_id = %aid,
                            reason,
                            "startup revive waiting for desktop readiness prerequisite"
                        );
                        last_hold_reason = Some(reason);
                    }
                    tokio::select! {
                        biased;
                        _ = sd.cancelled() => return,
                        _ = tokio::time::sleep(self.readiness_poll_interval()) => {}
                    }
                }
                AttemptStep::Retry(att, reason, cancel) => {
                    last_hold_reason = None;
                    if !self
                        .fail_attempt(&epoch, &rid, &aid, att, reason, &cancel)
                        .await
                    {
                        continue;
                    }
                }
            }
        }
    }

    pub(super) async fn load_cand(&self, epoch: &str, rid: &str) -> Option<StartupReviveCandidate> {
        self.ds()
            .startup_revive_state()
            .await
            .ok()
            .flatten()
            .filter(|p| p.boot_epoch == epoch)
            .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == rid))
    }

    async fn run_one_revive_attempt(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> AttemptStep {
        let (sd, max_att) = (
            self.startup_revive.shutdown.clone(),
            self.startup_revive.max_attempts,
        );
        let Some(lease) = self.lock_cand(aid, rid).await else {
            return AttemptStep::Done;
        };
        let row = if self.is_agent_revive_eligible(aid).await.unwrap_or(false) {
            Sessions::new(&self.store)
                .find_by_session_id(&SessionId(rid.into()))
                .await
                .ok()
                .flatten()
        } else {
            None
        };
        let Some(row) = row else {
            return self
                .mark_terminal_locked(
                    &lease,
                    epoch,
                    rid,
                    aid,
                    CState::Skipped,
                    Some("agent_disabled_or_dead"),
                )
                .await;
        };
        if self.is_stopped_checked(rid, aid).await.unwrap_or(true) {
            return AttemptStep::Done;
        }
        let Some(cand) = self.load_cand(epoch, rid).await.filter(|c| {
            c.state == CState::Pending
                || (c.state == CState::Failed
                    && c.supervision.as_ref().is_some_and(|s| {
                        s.report.state == Health::Backoff && s.report.next_retry_at_ms.is_some()
                    }))
        }) else {
            return AttemptStep::Done;
        };
        let paced = cand.attempts >= max_att
            && cand.supervision.as_ref().is_some_and(|s| {
                s.report.state == Health::Backoff && s.report.next_retry_at_ms.is_some()
            });
        // Read-only liveness/adoptable peek BEFORE enforcing the cold-spawn cap so live or
        // adoptable mux runtimes never hit `max_attempts_exceeded`, while capped cold spawns
        // still return before any side-effectful plan preparation (observer claims, dirs, etc.).
        if self.is_runtime_alive_for_revive(&row) {
            return self
                .mark_terminal_locked(&lease, epoch, rid, aid, CState::Adopted, None)
                .await;
        }
        let adopt_mux_live = if revive_route(row.transport.as_deref()) == ReviveRoute::Pty {
            match &self.pty {
                Some(sup) => matches!(
                    sup.probe_mux_owner(&row.session_id).await,
                    nexus_mux::MuxOwnerProbe::LiveVerified { .. }
                ),
                None => false,
            }
        } else {
            false
        };
        if cand.attempts == u32::MAX {
            return self
                .mark_terminal_locked(
                    &lease,
                    epoch,
                    rid,
                    aid,
                    CState::Failed,
                    Some("attempt_counter_exhausted"),
                )
                .await;
        }
        if cand.attempts >= max_att && !paced && !adopt_mux_live {
            return self
                .mark_terminal_locked(
                    &lease,
                    epoch,
                    rid,
                    aid,
                    CState::Failed,
                    Some("max_attempts_exceeded"),
                )
                .await;
        }
        let plan = match self
            .build_revive_plan_locked_with_key(&lease, &row, None)
            .await
        {
            Ok(RevivePlan::AlreadyLive) => {
                return self
                    .mark_terminal_locked(&lease, epoch, rid, aid, CState::Adopted, None)
                    .await
            }
            Ok(plan) => plan,
            Err(super::revive_headed::PlanRejection::ReadinessHold(reason)) => {
                self.update_cand(
                    epoch,
                    rid,
                    "startup_revive_readiness_hold",
                    |c| {
                        c.state == cand.state
                            && c.attempts == cand.attempts
                            && c.supervision.as_ref().map(|s| s.generation)
                                == cand.supervision.as_ref().map(|s| s.generation)
                    },
                    cand.state,
                    Some(reason),
                )
                .await;
                return AttemptStep::Hold(reason);
            }
            Err(rej) => {
                return self
                    .mark_terminal_locked(
                        &lease,
                        epoch,
                        rid,
                        aid,
                        CState::Failed,
                        Some(rej.reason_code()),
                    )
                    .await
            }
        };
        let adopt_mux = matches!(&plan, RevivePlan::AdoptMux(_));
        if cand.attempts >= max_att && !paced && !adopt_mux {
            return self
                .mark_terminal_locked(
                    &lease,
                    epoch,
                    rid,
                    aid,
                    CState::Failed,
                    Some("max_attempts_exceeded"),
                )
                .await;
        }
        let cancel = lease.arm_attempt_cancel();
        let generation = cand.supervision.as_ref().map(|s| s.generation);
        let claimed_generation = generation.unwrap_or(1);
        let Some(charged_attempts) = cand.attempts.checked_add(1) else {
            return AttemptStep::Done;
        };
        let (attempt_id, refundable) = self.startup_revive.alloc(
            epoch,
            rid,
            aid,
            claimed_generation,
            charged_attempts,
            cancel.clone(),
        );
        let claimed_at = now();
        let claim = self
            .ds()
            .mutate_startup_revive_checked_tx(
                "startup_revive_claim",
                claimed_at,
                |plan, stopped| {
                    if stopped.contains(rid, aid) || sd.is_cancelled() || cancel.is_cancelled() {
                        return Ok(None);
                    }
                    let Some(c) = find_cand(plan, epoch, rid).filter(|c| {
                        c.agent_id == aid
                            && c.state == cand.state
                            && c.attempts == cand.attempts
                            && (c.attempts < max_att
                                || adopt_mux
                                || (paced
                                    && c.supervision.as_ref().is_some_and(|s| {
                                        s.report.state == Health::Backoff
                                            && s.report.next_retry_at_ms.is_some()
                                    })))
                            && c.supervision.as_ref().map(|s| s.generation) == generation
                            && c.supervision
                                .as_ref()
                                .and_then(|s| s.report.next_retry_at_ms)
                                .unwrap_or(0)
                                <= claimed_at
                    }) else {
                        return Ok(None);
                    };
                    c.attempts += 1;
                    c.state = CState::InProgress;
                    c.reason_code = None;
                    let report = c.supervision_transition(
                        Health::Restarting,
                        Some(Reason::ReviveFailed),
                        max_att,
                        claimed_at,
                        None,
                    )?;
                    // Publish ownership before commit; a dropped commit future may already
                    // have durably charged the reservation. Refund still checks exact SQL state.
                    refundable.store(true, Ordering::SeqCst);
                    Ok(Some((c.attempts, report)))
                },
            )
            .await;
        drop(lease);
        let (attempts, report) = match claim {
            Ok(Some(claim)) => claim,
            Ok(None) => {
                self.startup_revive.disarm_unclaimed(rid, attempt_id);
                return AttemptStep::Done;
            }
            Err(error) => {
                self.startup_revive.disarm_unclaimed(rid, attempt_id);
                tracing::warn!(target: "nexus::revive", runtime_id=rid, %error, "supervision claim failed closed");
                return AttemptStep::Done;
            }
        };
        self.project_supervision(rid, aid, report).await;

        let mut plan = plan;
        let pre_issued_token = match self.prepare_revive_mcp_hub(&mut plan).await {
            Ok(tok) => tok,
            Err(error) => {
                self.startup_revive.mark_failed(rid, attempt_id);
                tracing::warn!(
                    target: "nexus::revive",
                    runtime_id = %rid,
                    attempts,
                    error = %error,
                    "startup_revive MCP hub token issuance failed"
                );
                return AttemptStep::Retry(attempts, "mcp_hub_issue_failed", cancel);
            }
        };
        let to = self.revive_attempt_timeout_for_plan(&plan);
        let unpublished = match tokio::select! {
            biased;
            _ = sd.cancelled() => {
                self.revoke_mcp_hub_token(pre_issued_token.as_deref()).await;
                return AttemptStep::Done;
            }
            _ = cancel.cancelled() => {
                self.revoke_mcp_hub_token(pre_issued_token.as_deref()).await;
                return AttemptStep::Done;
            }
            r = tokio::time::timeout(to, self.spawn_unpublished_runtime(plan)) => r,
        } {
            Ok(Ok(Some(u))) => u,
            Ok(Ok(None)) => {
                if sd.is_cancelled() || cancel.is_cancelled() {
                    return AttemptStep::Done;
                }
                return self
                    .mark_adopted_refunding_claim(
                        epoch,
                        rid,
                        aid,
                        attempt_id,
                        attempts,
                        claimed_generation,
                        &cancel,
                    )
                    .await;
            }
            Ok(Err(super::revive_headed::SpawnRuntimeError::HostConflict(err))) => {
                self.startup_revive.mark_failed(rid, attempt_id);
                tracing::warn!(
                    target: "nexus::revive",
                    runtime_id = %rid,
                    attempts,
                    error = %err,
                    "startup_revive spawn_unpublished_runtime hit live mux host conflict; capping without retry"
                );
                return self
                    .mark_terminal(epoch, rid, aid, CState::Failed, Some("mux_host_conflict"), &cancel)
                    .await;
            }
            Ok(Err(super::revive_headed::SpawnRuntimeError::Other(err))) => {
                self.startup_revive.mark_failed(rid, attempt_id);
                tracing::warn!(
                    target: "nexus::revive",
                    runtime_id = %rid,
                    attempts,
                    error = %err,
                    "startup_revive spawn_unpublished_runtime failed"
                );
                return AttemptStep::Retry(attempts, "spawn_failed", cancel);
            }
            Err(_) => {
                self.revoke_mcp_hub_token(pre_issued_token.as_deref()).await;
                self.startup_revive.mark_failed(rid, attempt_id);
                return AttemptStep::Retry(attempts, "attempt_timeout", cancel);
            }
        };
        let Some(lease) = self.lock_cand(aid, rid).await else {
            unpublished.dispose_loser().await;
            return AttemptStep::Done;
        };
        let still_owner = !cancel.is_cancelled()
            && !sd.is_cancelled()
            && self.startup_revive.is_owner(rid, attempt_id);
        let fallback = match self
            .bind_published_runtime_locked(
                &lease,
                unpublished,
                PublicationFence::Coordinator { still_owner },
            )
            .await
        {
            Ok(EnsureOutcome::Adopted | EnsureOutcome::AlreadyLive) => {
                return self
                    .mark_adopted_refunding_claim_locked(
                        &lease,
                        epoch,
                        rid,
                        aid,
                        attempt_id,
                        attempts,
                        claimed_generation,
                    )
                    .await;
            }
            Ok(EnsureOutcome::Respawned { fallback_reason }) => {
                drop(lease);
                fallback_reason
            }
            Err(BindFailure::Loser(loser, loss)) => {
                if matches!(&loss, BindLoss::Ineligible(_)) {
                    self.startup_revive.mark_failed(rid, attempt_id);
                }
                drop(lease);
                loser.dispose_loser().await;
                return match loss {
                    BindLoss::AlreadyLive if !cancel.is_cancelled() && !sd.is_cancelled() => {
                        self.mark_adopted_refunding_claim(
                            epoch,
                            rid,
                            aid,
                            attempt_id,
                            attempts,
                            claimed_generation,
                            &cancel,
                        )
                        .await
                    }
                    BindLoss::Ineligible(_) => {
                        self.mark_terminal(
                            epoch,
                            rid,
                            aid,
                            CState::Skipped,
                            Some("agent_disabled_or_dead"),
                            &cancel,
                        )
                        .await
                    }
                    BindLoss::AlreadyLive | BindLoss::LostRace(_) => AttemptStep::Done,
                };
            }
            Err(BindFailure::Error(loser, _)) => {
                self.startup_revive.mark_failed(rid, attempt_id);
                drop(lease);
                if let Some(loser) = loser {
                    loser.dispose_loser().await;
                }
                return AttemptStep::Retry(attempts, "bind_failed", cancel);
            }
        };
        // Native publication ends the expensive launch/readiness phase. Keep the
        // same-agent fence during idle stability, but let other agents launch.
        drop(permit);
        let deadline = tokio::time::Instant::now()
            + Duration::from_millis(self.startup_revive.crash_loop_window_ms);
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        let stable = loop {
            tokio::select! {
                biased;
                _ = sd.cancelled() => break false,
                _ = cancel.cancelled() => break false,
                _ = tokio::time::sleep_until(deadline) => break true,
                _ = tick.tick() => {
                    if !self.startup_revive.is_owner(rid, attempt_id) { break false; }
                    if !self.is_runtime_alive_for_revive(&row) {
                        self.startup_revive.mark_failed(rid, attempt_id);
                        break false;
                    }
                },
            }
        };
        if cancel.is_cancelled() || sd.is_cancelled() {
            return AttemptStep::Done;
        }
        if !stable {
            let Some(lease) = self.lock_cand(aid, rid).await else {
                return AttemptStep::Done;
            };
            let owns = self.startup_revive.is_owner(rid, attempt_id);
            if owns {
                if let Some(w) = &self.loop_wiring {
                    w.teardown_session_transports(&row.session_id);
                }
            }
            drop(lease);
            if owns {
                self.teardown_harness_row(&row).await;
            }
            return AttemptStep::Retry(attempts, "crash_loop", cancel);
        }
        let Some(_lease) = self.lock_cand(aid, rid).await else {
            return AttemptStep::Done;
        };
        let eligible = !sd.is_cancelled()
            && !cancel.is_cancelled()
            && self.startup_revive.is_owner(rid, attempt_id)
            && self.is_agent_revive_eligible(aid).await.unwrap_or(false)
            && !self.is_runtime_replaced(aid, rid).await.unwrap_or(true);
        let result = self
            .ds()
            .mutate_startup_revive_checked_tx("startup_revive_respawned", now(), |plan, stopped| {
                if !eligible
                    || sd.is_cancelled()
                    || cancel.is_cancelled()
                    || !self.startup_revive.is_owner(rid, attempt_id)
                    || stopped.contains(rid, aid)
                {
                    return Ok(None);
                }
                let Some(c) = find_cand(plan, epoch, rid).filter(|c| {
                    c.agent_id == aid && c.state == CState::InProgress && c.attempts == attempts
                }) else {
                    return Ok(None);
                };
                c.state = CState::Respawned;
                c.notice_status = NStatus::None;
                c.reason_code = fallback.map(str::to_string);
                c.supervision_transition(Health::Watching, None, max_att, now(), None)
                    .map(Some)
            })
            .await;
        match result {
            Ok(Some(report)) => self.project_supervision(rid, aid, report).await,
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(target:"nexus::revive", runtime_id=rid, %error, "supervision success commit failed closed")
            }
        }
        AttemptStep::Done
    }

    fn is_runtime_alive_for_revive(&self, row: &SessionRow) -> bool {
        let sid = &row.session_id;
        match revive_route(row.transport.as_deref()) {
            ReviveRoute::Acp => self.agent_concrete.as_ref().is_some_and(|a| a.is_live(sid)),
            ReviveRoute::CodexAppServer => self
                .pty
                .as_ref()
                .is_some_and(|s| s.codex_transport().is_harness_alive(sid) == Some(true)),
            ReviveRoute::OpenCodePlugin => self.pty.as_ref().is_some_and(|s| {
                s.has_opencode_plugin(sid) && s.transport().is_harness_alive(sid) == Some(true)
            }),
            ReviveRoute::Pty => matches!(
                self.agent.check_harness_input_health(sid),
                Some(nexus_contracts::InputHealth::Healthy)
            ),
        }
    }

    pub(super) async fn retire_failed_runtime_witness_locked(
        &self,
        _lease: &LifecycleLease,
        aid: &str,
        rid: &str,
    ) {
        if self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
            || self.is_stopped_checked(rid, aid).await.unwrap_or(true)
            || self.is_runtime_replaced(aid, rid).await.unwrap_or(true)
        {
            return;
        }
        let sid = SessionId(rid.into());
        let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(&sid).await else {
            return;
        };
        if row.agent_id.as_deref().unwrap_or_default() != aid
            || self.is_runtime_alive_for_revive(&row)
        {
            return;
        }
        if let Err(error) = self.presence.mark_transport_offline(&sid).await {
            tracing::warn!(
                target: "nexus::revive",
                runtime_id = %rid,
                error = %error,
                "failed to retire durable live witness for terminal failed revive candidate"
            );
        }
        // Surface exhausted immediate recovery as `not_responding` after retiring
        // active=0. A paced retry retains its budget/deadline; this projection is
        // neither a stop decision nor a fresh recovery authority.
        if let Err(error) = self.presence.materialize_not_responding(&sid).await {
            tracing::warn!(
                target: "nexus::revive",
                runtime_id = %rid,
                error = %error,
                "failed to materialize not_responding presence for terminal failed revive candidate"
            );
        }
    }

    async fn fail_attempt(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        attempts: u32,
        reason: &str,
        cancel: &CancellationToken,
    ) -> bool {
        if cancel.is_cancelled() || self.startup_revive.shutdown.is_cancelled() {
            return false;
        }
        let Some(lease) = self.lock_cand(aid, rid).await else {
            return false;
        };
        if cancel.is_cancelled()
            || self.startup_revive.shutdown.is_cancelled()
            || self.is_stopped_checked(rid, aid).await.unwrap_or(true)
            || !self.load_cand(epoch, rid).await.is_some_and(|c| {
                c.agent_id == aid && c.state == CState::InProgress && c.attempts == attempts
            })
        {
            return false;
        }
        let exhausted = attempts >= self.startup_revive.max_attempts;
        let next = if exhausted {
            CState::Failed
        } else {
            CState::Pending
        };
        if exhausted {
            // Retire the durable active witness under canonical lease BEFORE publishing Failed so
            // any immediate reboot capture sees the retired witness cleanly.
            self.retire_failed_runtime_witness_locked(&lease, aid, rid)
                .await;
        }
        self.update_cand(
            epoch,
            rid,
            "startup_revive_attempt_fail",
            |c| c.state == CState::InProgress && c.attempts == attempts && !cancel.is_cancelled(),
            next,
            Some(reason),
        )
        .await;
        drop(lease);
        if exhausted {
            return false;
        }
        let backoff = self.startup_revive.backoff(attempts);
        tokio::select! {
            biased;
            _ = self.startup_revive.shutdown.cancelled() => false,
            _ = cancel.cancelled() => false,
            _ = tokio::time::sleep(backoff) => true,
        }
    }

    pub(super) async fn is_agent_revive_eligible(&self, aid: &str) -> Result<bool, NexusError> {
        if aid.is_empty() {
            return Ok(true);
        }
        let agents = Agents::new(&self.store);
        Ok(match agents.find_by_id(aid).await? {
            Some(a) if a.disabled_at.is_none() => {
                agents.lifecycle_for_id(aid).await?.0.as_deref() != Some("dead")
            }
            _ => false,
        })
    }

    async fn update_cand(
        &self,
        epoch: &str,
        rid: &str,
        label: &str,
        guard: impl FnOnce(&StartupReviveCandidate) -> bool,
        state: CState,
        reason: Option<&str>,
    ) {
        let ts = now();
        let result = self
            .ds()
            .mutate_startup_revive_checked_tx(label, ts, |plan, stopped| {
                if self.startup_revive.shutdown.is_cancelled() {
                    return Ok(None);
                }
                let Some(c) = find_cand(plan, epoch, rid).filter(|c| guard(c)) else {
                    return Ok(None);
                };
                if stopped.contains(rid, &c.agent_id) {
                    return Ok(None);
                }
                (c.state, c.notice_status, c.reason_code) =
                    (state, NStatus::None, reason.map(str::to_string));
                let (health, bounded, deadline) = match state {
                    CState::Respawned | CState::Adopted => (Health::Watching, None, None),
                    CState::Failed if label == "startup_revive_readiness_hold" => (
                        Health::Backoff,
                        Some(Reason::NeedsSetup),
                        Some(
                            ts.saturating_add(self.readiness_poll_interval().as_millis() as i64)
                                .min(nexus_contracts::MAX_RUNTIME_SUPERVISION_REVISION as i64),
                        ),
                    ),
                    CState::Failed if transient_supervision_failure(reason) => (
                        Health::Backoff,
                        Some(Reason::RetryLimit),
                        Some(self.startup_revive.capped_retry_at(c.attempts, ts)),
                    ),
                    CState::Failed => (
                        Health::Capped,
                        Some(if reason == Some("max_attempts_exceeded") {
                            Reason::RetryLimit
                        } else if matches!(
                            reason,
                            Some(
                                "invalid_cwd"
                                    | "missing_native_session_id"
                                    | "ambiguous_backend_provenance"
                                    | "ineligible"
                            )
                        ) {
                            Reason::InvalidResume
                        } else {
                            Reason::ReviveFailed
                        }),
                        None,
                    ),
                    CState::Skipped => (Health::Disabled, Some(Reason::AgentDisabled), None),
                    CState::Pending if c.attempts > 0 && label == "startup_revive_attempt_fail" => {
                        (
                            Health::Backoff,
                            Some(Reason::ReviveFailed),
                            Some(
                                ts.saturating_add(
                                    self.startup_revive.backoff(c.attempts).as_millis() as i64,
                                )
                                .min(nexus_contracts::MAX_RUNTIME_SUPERVISION_REVISION as i64),
                            ),
                        )
                    }
                    _ => (Health::Restarting, Some(Reason::ReviveFailed), None),
                };
                let report = c.supervision_transition(
                    health,
                    bounded,
                    self.startup_revive.max_attempts,
                    ts,
                    deadline,
                )?;
                Ok(Some((c.agent_id.clone(), report)))
            })
            .await;
        match result {
            Ok(Some((aid, report))) => self.project_supervision(rid, &aid, report).await,
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(target:"nexus::revive", runtime_id=rid, %error, "supervision checkpoint failed closed")
            }
        }
    }

    /// Post-claim adoption (`EnsureOutcome::Adopted` / `BindLoss::AlreadyLive`) proves the
    /// runtime survived without a fresh spawn; refund only the speculative `+1` charged by
    /// this claim while preserving any prior failure count.
    #[allow(clippy::too_many_arguments)]
    async fn mark_adopted_refunding_claim_locked(
        &self,
        _lease: &LifecycleLease,
        epoch: &str,
        rid: &str,
        aid: &str,
        attempt_id: u64,
        charged_attempts: u32,
        claimed_generation: u64,
    ) -> AttemptStep {
        let ts = now();
        let result = self
            .ds()
            .mutate_startup_revive_checked_tx("startup_revive_adopt_refund", ts, |plan, stopped| {
                if self.startup_revive.shutdown.is_cancelled()
                    || !self.startup_revive.is_owner(rid, attempt_id)
                {
                    return Ok(None);
                }
                let Some(c) = find_cand(plan, epoch, rid).filter(|c| {
                    c.agent_id == aid
                        && c.state == CState::InProgress
                        && c.attempts == charged_attempts
                        && c.supervision.as_ref().map(|s| s.generation) == Some(claimed_generation)
                }) else {
                    return Ok(None);
                };
                if stopped.contains(rid, &c.agent_id) {
                    return Ok(None);
                }
                c.attempts = c.attempts.saturating_sub(1);
                (c.state, c.notice_status, c.reason_code) = (CState::Adopted, NStatus::None, None);
                let report = c.supervision_transition(
                    Health::Watching,
                    None,
                    self.startup_revive.max_attempts,
                    ts,
                    None,
                )?;
                Ok(Some((c.agent_id.clone(), report)))
            })
            .await;
        match result {
            Ok(Some((aid, report))) => {
                self.startup_revive.disarm_unclaimed(rid, attempt_id);
                self.project_supervision(rid, &aid, report).await;
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(target:"nexus::revive", runtime_id=rid, %error, "supervision adopt-refund checkpoint failed closed")
            }
        }
        AttemptStep::Done
    }

    #[allow(clippy::too_many_arguments)]
    async fn mark_adopted_refunding_claim(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        attempt_id: u64,
        charged_attempts: u32,
        claimed_generation: u64,
        cancel: &CancellationToken,
    ) -> AttemptStep {
        let Some(lease) = self.lock_cand(aid, rid).await else {
            return AttemptStep::Done;
        };
        if cancel.is_cancelled()
            || self.startup_revive.shutdown.is_cancelled()
            || self.is_stopped_checked(rid, aid).await.unwrap_or(true)
        {
            return AttemptStep::Done;
        }
        self.mark_adopted_refunding_claim_locked(
            &lease,
            epoch,
            rid,
            aid,
            attempt_id,
            charged_attempts,
            claimed_generation,
        )
        .await
    }

    async fn mark_terminal_locked(
        &self,
        lease: &LifecycleLease,
        epoch: &str,
        rid: &str,
        aid: &str,
        state: CState,
        reason: Option<&str>,
    ) -> AttemptStep {
        if state == CState::Failed {
            self.retire_failed_runtime_witness_locked(lease, aid, rid)
                .await;
        }
        self.update_cand(
            epoch,
            rid,
            "startup_revive_terminal",
            |c| {
                c.state.is_unfinished()
                    || (c.state == CState::Failed
                        && c.supervision
                            .as_ref()
                            .is_some_and(|s| s.report.state == Health::Backoff))
            },
            state,
            reason,
        )
        .await;
        AttemptStep::Done
    }

    async fn mark_terminal(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        state: CState,
        reason: Option<&str>,
        cancel: &CancellationToken,
    ) -> AttemptStep {
        let Some(lease) = self.lock_cand(aid, rid).await else {
            return AttemptStep::Done;
        };
        if cancel.is_cancelled()
            || self.startup_revive.shutdown.is_cancelled()
            || self.is_stopped_checked(rid, aid).await.unwrap_or(true)
        {
            return AttemptStep::Done;
        }
        self.mark_terminal_locked(&lease, epoch, rid, aid, state, reason)
            .await
    }

    /// Isolate ordinary explicit-resume controls from automatic boot recovery.
    /// Invoke before the fixture's first yield on its current-thread runtime.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn hold_automatic_supervision_for_test(&self) -> Result<(), NexusError> {
        assert!(
            !self
                .startup_revive
                .supervision_started
                .swap(true, Ordering::AcqRel),
            "fixture must reserve automatic supervision before boot recovery starts"
        );
        self.wait_for_runtime_identity_ready().await?;
        self.boot_readiness
            .wait_initial_presence()
            .await
            .map(|_| ())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn push_startup_revive_task_for_test(&self, task: JoinHandle<()>) {
        self.startup_revive.inner.lock().unwrap().tasks.push(task);
    }

    pub(super) fn readiness_poll_interval(&self) -> Duration {
        Duration::from_millis(
            self.startup_revive
                .readiness_poll_ms
                .load(Ordering::Relaxed),
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn background_recovery_count_for_test(&self) -> usize {
        self.runtime_revive_gate.background_recovery_count()
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn set_revive_readiness_timing_for_test(&self, poll_ms: u64) {
        self.startup_revive
            .readiness_poll_ms
            .store(poll_ms.max(1), Ordering::Relaxed);
        self.startup_revive
            .supervision_poll_ms
            .store(poll_ms.max(1), Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn retained_startup_revive_task_count_for_test(&self) -> usize {
        self.startup_revive.inner.lock().unwrap().tasks.len()
    }
}

#[cfg(test)]
mod t1096_tests {
    use super::*;
    use async_trait::async_trait;
    use nexus_agent::adapter::{Adapter, AdapterInjectError, StreamEvent};
    use nexus_agent::AdapterRegistry;
    use nexus_common::Config;
    use nexus_contracts::{HarnessId, RuntimeSupervisionReport, SessionId};
    use nexus_store::repos::{
        AgentRuntimes, Agents, DaemonState, HarnessDesiredState, HarnessSupervision,
        IdentitySessions, NewAgent, NewAgentRuntime, NewIdentitySession, NewSession, Sessions,
        StartupReviveCandidate, StartupReviveNoticeStatus, StartupReviveState,
    };
    use nexus_store::{DaemonStore, Store};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Notify;

    fn unique_split_path(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "nx-t1096-unit-{label}-{}-{nanos}.db",
            std::process::id()
        ))
    }

    fn cleanup_db(path: &Path) {
        for suffix in ["", "-wal", "-shm"] {
            let p = PathBuf::from(format!("{}{}", path.display(), suffix));
            let _ = std::fs::remove_file(p);
        }
    }

    fn fast_config() -> Config {
        let mut c = Config::default();
        c.revive_on_startup = true;
        c.revive_max_concurrency = 2;
        c.revive_max_attempts = 3;
        c.revive_base_backoff_ms = 50;
        c.revive_max_backoff_ms = 200;
        c.revive_attempt_timeout_ms = 2_000;
        c.revive_crash_loop_window_ms = 200;
        c
    }

    #[derive(Clone, Default)]
    struct ProbeState {
        spawns: Arc<AtomicUsize>,
        open_gate: Option<Arc<Notify>>,
        gate_first_only: bool,
    }

    struct ProbeAdapter {
        state: ProbeState,
        alive: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Adapter for ProbeAdapter {
        async fn open_session(&self) -> Result<(), NexusError> {
            let open_num = self.state.spawns.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(gate) = &self.state.open_gate {
                if !self.state.gate_first_only || open_num == 1 {
                    gate.notified().await;
                }
            }
            self.alive.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn resume(&self, _key: &str) -> Result<(), NexusError> {
            self.open_session().await
        }

        async fn new_session_only(&self) -> Result<(), NexusError> {
            if !self.alive.load(Ordering::SeqCst) {
                return Err(NexusError::Adapter("fixture not connected".into()));
            }
            Ok(())
        }

        async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
            Ok(())
        }

        async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
            Ok(Vec::new())
        }

        async fn kill(&self) {
            self.alive.store(false, Ordering::SeqCst);
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }
    }

    fn registry_with_probe(probe: ProbeState) -> AdapterRegistry {
        let mut reg = AdapterRegistry::new();
        reg.register(
            &HarnessId::new("other").unwrap(),
            Arc::new(move |_ctx| {
                Arc::new(ProbeAdapter {
                    state: probe.clone(),
                    alive: Arc::new(AtomicBool::new(false)),
                }) as Arc<dyn Adapter>
            }),
        );
        reg
    }

    async fn seed_live_acp(store: &Store, aid: &str, name: &str, sid: &str) {
        Agents::new(store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "proj".into(),
                name: Some(name.into()),
                default_harness: Some("other".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .expect("create agent");
        AgentRuntimes::new(store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                harness: "other".into(),
                transport: Some("acp".into()),
                cwd: Some("/tmp".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .expect("create runtime");
        Sessions::new(store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                kind: "agent".into(),
                name: Some(name.into()),
                project: "proj".into(),
                client_key: Some(format!("ck_{sid}")),
                agent: Some("other".into()),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("native_{sid}")),
                cwd: Some("/tmp".into()),
                transport: Some("acp".into()),
            })
            .await
            .expect("create session");
        Sessions::new(store)
            .set_agent_id(&SessionId(sid.into()), aid)
            .await
            .expect("bind agent_id");
        IdentitySessions::new(store)
            .upsert(NewIdentitySession {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                project: "proj".into(),
                harness: "other".into(),
                mode: "headless".into(),
                backend: None,
                cwd: Some("/tmp".into()),
                native_resume_key: Some(format!("native_{sid}")),
                client_key: Some(format!("ck_{sid}")),
            })
            .await
            .expect("upsert capsule");
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
                libsql::params![sid],
            )
            .await
            .expect("mark active");
    }

    async fn wait_for<F, Fut>(timeout: Duration, mut pred: F)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if pred().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("condition not met within {timeout:?}");
    }

    /// Repro 1 (idle `kristy` at 2026-12-07 01:15:39):
    /// A runtime that is ALREADY LIVE (`RevivePlan::AlreadyLive`) with stale `attempts = 4 >= 3`
    /// must adopt immediately into `Adopted` / `Watching` instead of tripping
    /// `max_attempts_exceeded` + `Backoff` + `not_responding`.
    #[tokio::test]
    async fn t1096_already_live_runtime_with_stale_attempts_adopts_without_backoff() {
        let path = unique_split_path("already-live-stale");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_t1096_live", "s_t1096_live");
        seed_live_acp(&store, aid, "kristy-t1096", sid).await;

        let recent_ts = now();
        DaemonState::new(&store)
            .update_startup_revive_state("seed_stale_adopted", recent_ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_prev".into(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: sid.into(),
                        agent_id: aid.into(),
                        session_id: sid.into(),
                        harness: "other".into(),
                        transport: "acp".into(),
                        state: CState::Adopted,
                        attempts: 4,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: Some(HarnessSupervision {
                            desired: HarnessDesiredState::Running,
                            generation: 1,
                            report: RuntimeSupervisionReport {
                                revision: 10,
                                state: Health::Watching,
                                restart_attempts: 4,
                                attempt_limit: 3,
                                reason: None,
                                next_retry_at_ms: None,
                                updated_at_ms: recent_ts,
                            },
                        }),
                    }],
                });
            })
            .await
            .unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("boot_t1096_live", now())
            .await
            .unwrap();

        let probe = ProbeState::default();
        let mut cfg = fast_config();
        cfg.revive_crash_loop_window_ms = 60_000;
        let state =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
        state.hold_automatic_supervision_for_test().await.unwrap();

        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .open_session_for(
                SessionId(sid.into()),
                "kristy-t1096",
                "proj",
                HarnessId::new("other").unwrap(),
                Some("/tmp".into()),
                Vec::new(),
                Some("native_s_t1096_live"),
            )
            .await
            .expect("pre-open live adapter");
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);

        state
            .startup_revive
            .supervision_started
            .store(false, Ordering::SeqCst);
        state.start_startup_revive_coordinator().await;

        wait_for(Duration::from_secs(4), || async {
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .ok()
                .flatten()
                .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                .is_some_and(|c| matches!(c.state, CState::Adopted | CState::Failed))
        })
        .await;

        let cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid)
            .unwrap();
        assert_eq!(
            cand.state,
            CState::Adopted,
            "already-live runtime must be adopted immediately, not failed with max_attempts_exceeded (got {:?}, reason={:?})",
            cand.state,
            cand.reason_code
        );
        assert_eq!(
            cand.supervision.as_ref().unwrap().report.state,
            Health::Watching
        );
        assert_eq!(
            cand.attempts, 4,
            "fresh already-live adoption preserves prior attempt count until stability window passes"
        );
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            1,
            "adoption must not spawn any additional process"
        );

        state.shutdown_startup_revive_coordinator().await;
        drop(state);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
    }

    /// Repro 2 (`PA` / `paul` ratcheting `0 -> 1 -> 2 -> 3` across clean daemon restarts):
    /// When `run_attempt` claims an attempt (`c.attempts += 1`) before Phase 2 and the runtime
    /// resolves as `Adopted` (`EnsureOutcome::Adopted` / `BindLoss::AlreadyLive`), the
    /// speculative `+1` attempt must be refunded so clean daemon restarts never accumulate
    /// phantom failure counts.
    #[tokio::test]
    async fn t1096_post_claim_adoption_refunds_speculative_attempt_count() {
        let path = unique_split_path("post-claim-adopt-refund");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_t1096_refund", "s_t1096_refund");
        seed_live_acp(&store, aid, "pa-refund", sid).await;
        DaemonState::new(&store)
            .set_boot_epoch("boot_t1096_refund", now())
            .await
            .unwrap();

        let gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(gate.clone()),
            gate_first_only: true,
            ..Default::default()
        };
        let cfg = fast_config();
        let state =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
        state.wait_for_runtime_identity_ready().await.unwrap();

        // Wait until the coordinator has charged `startup_revive_claim` (attempts: 0 -> 1)
        // and entered Phase 2 (`spawn_unpublished_runtime`).
        wait_for(Duration::from_secs(3), || async {
            probe.spawns.load(Ordering::SeqCst) >= 1
        })
        .await;

        // Bind live runtime before Phase 2 finishes so Phase 3 hits `BindLoss::AlreadyLive`
        // and resolves as `CState::Adopted`.
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .open_session_for(
                SessionId(sid.into()),
                "pa-refund",
                "proj",
                HarnessId::new("other").unwrap(),
                Some("/tmp".into()),
                Vec::new(),
                Some("native_s_t1096_refund"),
            )
            .await
            .expect("bind live runtime before coordinator finishes");
        gate.notify_waiters();

        wait_for(Duration::from_secs(4), || async {
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .ok()
                .flatten()
                .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                .is_some_and(|c| c.state == CState::Adopted)
        })
        .await;

        let cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid)
            .unwrap();
        assert_eq!(cand.state, CState::Adopted);
        assert_eq!(
            cand.attempts, 0,
            "post-claim adoption must refund the speculative +1 attempt (got {})",
            cand.attempts
        );
        assert_eq!(
            cand.supervision.as_ref().unwrap().report.restart_attempts,
            0,
            "supervision report must reflect refunded attempt count"
        );

        state.shutdown_startup_revive_coordinator().await;
        drop(state);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
    }

    /// Negative control: post-claim adoption refunds ONLY the speculative `+1` from this claim,
    /// preserving any genuine prior failure count until stability is proven.
    #[tokio::test]
    async fn t1096_post_claim_adoption_preserves_prior_real_failures() {
        let path = unique_split_path("post-claim-adopt-preserve-prior");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_t1096_prior", "s_t1096_prior");
        seed_live_acp(&store, aid, "pa-prior", sid).await;
        let recent_ts = now();
        DaemonState::new(&store)
            .update_startup_revive_state("seed_prior_failure", recent_ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_prev".into(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: sid.into(),
                        agent_id: aid.into(),
                        session_id: sid.into(),
                        harness: "other".into(),
                        transport: "acp".into(),
                        state: CState::Adopted,
                        attempts: 2,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: Some(HarnessSupervision {
                            desired: HarnessDesiredState::Running,
                            generation: 3,
                            report: RuntimeSupervisionReport {
                                revision: 5,
                                state: Health::Watching,
                                restart_attempts: 2,
                                attempt_limit: 3,
                                reason: None,
                                next_retry_at_ms: None,
                                updated_at_ms: recent_ts,
                            },
                        }),
                    }],
                });
            })
            .await
            .unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("boot_t1096_prior", now())
            .await
            .unwrap();

        let gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(gate.clone()),
            gate_first_only: true,
            ..Default::default()
        };
        let mut cfg = fast_config();
        cfg.revive_crash_loop_window_ms = 60_000;
        let state =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
        state.wait_for_runtime_identity_ready().await.unwrap();

        wait_for(Duration::from_secs(3), || async {
            probe.spawns.load(Ordering::SeqCst) >= 1
        })
        .await;

        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .open_session_for(
                SessionId(sid.into()),
                "pa-prior",
                "proj",
                HarnessId::new("other").unwrap(),
                Some("/tmp".into()),
                Vec::new(),
                Some("native_s_t1096_prior"),
            )
            .await
            .expect("bind live runtime");
        gate.notify_waiters();

        wait_for(Duration::from_secs(4), || async {
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .ok()
                .flatten()
                .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                .is_some_and(|c| c.state == CState::Adopted)
        })
        .await;

        let cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid)
            .unwrap();
        assert_eq!(cand.state, CState::Adopted);
        assert_eq!(
            cand.attempts, 2,
            "post-claim adoption must refund only its own +1 (3 -> 2), preserving prior real failures"
        );
        assert_eq!(
            cand.supervision.as_ref().unwrap().report.restart_attempts,
            2
        );

        state.shutdown_startup_revive_coordinator().await;
        drop(state);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
    }

    /// R1 positive control:
    /// When an already-live runtime carrying stale `attempts = 4` is adopted (`AlreadyLive`,
    /// zero new spawns) AND this daemon actively observes it stay continuously alive across the
    /// monotonic `crash_loop_window_ms`, `certify_adopted_stability` resets `attempts = 0` so a
    /// subsequent reboot respawns immediately with zero backoff.
    #[tokio::test]
    async fn t1096_observed_stable_adoption_certifies_zero_and_respawns_immediately_on_reboot() {
        let path = unique_split_path("observed-stable-adopt-reboot");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_t1096_obs", "s_t1096_obs");
        seed_live_acp(&store, aid, "pa-observed", sid).await;

        let recent_ts = now();
        DaemonState::new(&store)
            .update_startup_revive_state("seed_stale_adopted_obs", recent_ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_prev".into(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: sid.into(),
                        agent_id: aid.into(),
                        session_id: sid.into(),
                        harness: "other".into(),
                        transport: "acp".into(),
                        state: CState::Adopted,
                        attempts: 4,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: Some(HarnessSupervision {
                            desired: HarnessDesiredState::Running,
                            generation: 1,
                            report: RuntimeSupervisionReport {
                                revision: 10,
                                state: Health::Watching,
                                restart_attempts: 4,
                                attempt_limit: 3,
                                reason: None,
                                next_retry_at_ms: None,
                                updated_at_ms: recent_ts,
                            },
                        }),
                    }],
                });
            })
            .await
            .unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("boot_t1096_obs_1", now())
            .await
            .unwrap();

        let probe1 = ProbeState::default();
        let mut cfg = fast_config();
        cfg.revive_crash_loop_window_ms = 250;
        let state1 = AppState::wire_with_registry(
            store.clone(),
            &cfg,
            registry_with_probe(probe1.clone()),
        );
        state1.hold_automatic_supervision_for_test().await.unwrap();
        state1
            .agent_concrete
            .as_ref()
            .unwrap()
            .open_session_for(
                SessionId(sid.into()),
                "pa-observed",
                "proj",
                HarnessId::new("other").unwrap(),
                Some("/tmp".into()),
                Vec::new(),
                Some("native_s_t1096_obs"),
            )
            .await
            .expect("pre-open live adapter");
        assert_eq!(probe1.spawns.load(Ordering::SeqCst), 1);

        state1
            .startup_revive
            .supervision_started
            .store(false, Ordering::SeqCst);
        state1.start_startup_revive_coordinator().await;

        // Wait for active monotonic observation to certify stability (`attempts: 4 -> 0`).
        wait_for(Duration::from_secs(4), || async {
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .ok()
                .flatten()
                .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                .is_some_and(|c| {
                    c.state == CState::Adopted
                        && c.attempts == 0
                        && c.supervision
                            .as_ref()
                            .is_some_and(|s| s.report.restart_attempts == 0)
                })
        })
        .await;
        assert_eq!(
            probe1.spawns.load(Ordering::SeqCst),
            1,
            "observed adoption stability certification must not spawn any process"
        );

        state1.shutdown_startup_revive_coordinator().await;
        drop(state1);

        // Simulate full machine reboot (new boot epoch, no live process): must respawn immediately!
        DaemonState::new(&store)
            .set_boot_epoch("boot_t1096_obs_2", now())
            .await
            .unwrap();
        let probe2 = ProbeState::default();
        let state2 = AppState::wire_with_registry(
            store.clone(),
            &cfg,
            registry_with_probe(probe2.clone()),
        );
        state2.wait_for_runtime_identity_ready().await.unwrap();
        wait_for(Duration::from_secs(4), || async {
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .ok()
                .flatten()
                .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                .is_some_and(|c| c.state == CState::Respawned)
        })
        .await;

        let after_reboot = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid)
            .unwrap();
        assert_eq!(after_reboot.state, CState::Respawned);
        assert_eq!(after_reboot.attempts, 1);
        assert_eq!(probe2.spawns.load(Ordering::SeqCst), 1);

        state2.shutdown_startup_revive_coordinator().await;
        drop(state2);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
    }

    /// R1 negative control (fresh adopt -> immediate shutdown before crash_loop_window_ms):
    /// Shutting down before the monotonic watch completes must leave prior failures intact on disk.
    #[tokio::test]
    async fn t1096_fresh_adopt_immediate_shutdown_preserves_prior_failures() {
        let path = unique_split_path("fresh-adopt-immediate-shutdown");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_t1096_short", "s_t1096_short");
        seed_live_acp(&store, aid, "pa-short", sid).await;

        let recent_ts = now();
        DaemonState::new(&store)
            .update_startup_revive_state("seed_short_adopted", recent_ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_prev".into(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: sid.into(),
                        agent_id: aid.into(),
                        session_id: sid.into(),
                        harness: "other".into(),
                        transport: "acp".into(),
                        state: CState::Adopted,
                        attempts: 2,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: Some(HarnessSupervision {
                            desired: HarnessDesiredState::Running,
                            generation: 1,
                            report: RuntimeSupervisionReport {
                                revision: 5,
                                state: Health::Watching,
                                restart_attempts: 2,
                                attempt_limit: 3,
                                reason: None,
                                next_retry_at_ms: None,
                                updated_at_ms: recent_ts,
                            },
                        }),
                    }],
                });
            })
            .await
            .unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("boot_t1096_short", now())
            .await
            .unwrap();

        let probe = ProbeState::default();
        let mut cfg = fast_config();
        cfg.revive_crash_loop_window_ms = 60_000;
        let state =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
        state.hold_automatic_supervision_for_test().await.unwrap();
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .open_session_for(
                SessionId(sid.into()),
                "pa-short",
                "proj",
                HarnessId::new("other").unwrap(),
                Some("/tmp".into()),
                Vec::new(),
                Some("native_s_t1096_short"),
            )
            .await
            .expect("pre-open live adapter");
        state
            .startup_revive
            .supervision_started
            .store(false, Ordering::SeqCst);
        state.start_startup_revive_coordinator().await;

        wait_for(Duration::from_secs(4), || async {
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .ok()
                .flatten()
                .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                .is_some_and(|c| c.state == CState::Adopted)
        })
        .await;

        // Shut down immediately (well before 60s window).
        state.shutdown_startup_revive_coordinator().await;
        let cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid)
            .unwrap();
        assert_eq!(cand.state, CState::Adopted);
        assert_eq!(
            cand.attempts, 2,
            "immediate shutdown before crash_loop_window_ms must preserve prior failures"
        );

        drop(state);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
    }
}
