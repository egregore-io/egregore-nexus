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

use super::revive_headed::{
    BindFailure, BindLoss, EnsureAuthority, EnsureOutcome, PlanMeta, PublicationFence, RevivePlan,
    UnpublishedRuntime,
};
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

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum SharedServerBootGate {
    #[default]
    NotStarted,
    Preparing,
    Ready,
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
    shared_server_boot: SharedServerBootGate,
    post_publish_watches: HashMap<String, u64>,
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
    #[cfg(any(test, feature = "test-support"))]
    pub(super) skip_readiness_for_test: AtomicBool,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) readiness_hook_for_test: Mutex<
        Option<
            Arc<
                dyn Fn() -> std::pin::Pin<
                        Box<dyn std::future::Future<Output = Result<(), &'static str>> + Send>,
                    > + Send
                    + Sync,
            >,
        >,
    >,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) post_publish_watch_gate_for_test:
        Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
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

struct SharedServerBootGuard {
    coord: Arc<StartupReviveCoordinator>,
}
impl Drop for SharedServerBootGuard {
    fn drop(&mut self) {
        if let Ok(mut g) = self.coord.inner.lock() {
            g.shared_server_boot = SharedServerBootGate::Ready;
        }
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
            #[cfg(any(test, feature = "test-support"))]
            skip_readiness_for_test: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-support"))]
            readiness_hook_for_test: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            post_publish_watch_gate_for_test: Mutex::new(None),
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

    pub(super) fn has_active_post_publish_watch(&self, rid: &str) -> bool {
        let g = self.inner.lock().unwrap();
        let Some(&watch_id) = g.post_publish_watches.get(rid) else {
            return false;
        };
        g.active
            .get(rid)
            .is_some_and(|attempt| attempt.id == watch_id && !attempt.cancel.is_cancelled())
    }

    pub(super) fn begin_post_publish_watch(
        self: &Arc<Self>,
        rid: &str,
        attempt_id: u64,
    ) -> PostPublishWatchGuard {
        self.inner
            .lock()
            .unwrap()
            .post_publish_watches
            .insert(rid.to_string(), attempt_id);
        PostPublishWatchGuard {
            coord: Arc::clone(self),
            rid: rid.to_string(),
            attempt_id,
        }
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

pub(super) struct PostPublishWatchGuard {
    coord: Arc<StartupReviveCoordinator>,
    rid: String,
    attempt_id: u64,
}

impl Drop for PostPublishWatchGuard {
    fn drop(&mut self) {
        let mut g = self.coord.inner.lock().unwrap();
        if g.post_publish_watches.get(&self.rid).copied() == Some(self.attempt_id) {
            g.post_publish_watches.remove(&self.rid);
        }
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
        let upgraded_boot = is_boot
            && self
                .ds()
                .upgrade_boot_epoch()
                .await?
                .as_deref()
                == Some(epoch.as_str());
        let frozen = self
            .ds()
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
                    if upgraded_boot
                        && enabled
                        && c.state == CState::Failed
                        && transient_supervision_failure(c.reason_code.as_deref())
                        && c.supervision
                            .as_ref()
                            .is_none_or(|s| s.desired == HarnessDesiredState::Running)
                    {
                        let prev_attempts = c.attempts;
                        let prev_reason = c.reason_code.clone();
                        c.attempts = 0;
                        c.state = CState::Pending;
                        c.reason_code = None;
                        c.notice_status = NStatus::None;
                        c.supervision_transition(
                            Health::Restarting,
                            Some(Reason::DaemonRestart),
                            self.startup_revive.max_attempts,
                            now(),
                            None,
                        )?;
                        tracing::info!(
                            target: "nexus::revive",
                            event = "startup_revive.upgrade_budget_reset",
                            runtime_id = %c.runtime_id,
                            agent_id = %c.agent_id,
                            prev_attempts,
                            prev_reason = prev_reason.as_deref().unwrap_or(""),
                            "daemon binary upgraded; reset transient failed revive budget for same-session recovery"
                        );
                    }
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
            .await?;
        for candidate in &frozen.candidates {
            if !matches!(
                candidate.reason_code.as_deref(),
                Some("operator_stopped" | "replaced")
            ) {
                // Optional neutral metadata never gates boot recovery or resets its budget.
                let _ = self
                    .ds()
                    .enroll_runtime_recovery_intent(
                        &candidate.runtime_id,
                        &candidate.agent_id,
                        now(),
                    )
                    .await;
            }
        }
        Ok(frozen)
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
        let ts = now();
        self.ds()
            .clear_startup_revive_operator_stop(rid, aid, ts)
            .await
            .map(|_| ())
            .map_err(|e| e.to_contract_error())?;
        // T-1651: Project the cleared supervision report to Gateway so runtime_descriptors
        // does not retain a stale `reason: "operator_stop"` after the agent resumes.
        if let Ok(reports) = self
            .ds()
            .mutate_startup_revive_checked_tx(
                "clear_operator_stop_supervision",
                ts,
                |plan, stopped| {
                    let mut changed = Vec::new();
                    if let Some(plan) = plan.as_mut() {
                        for c in &mut plan.candidates {
                            let matches_target = c.runtime_id == rid
                                || aid.is_some_and(|a| !a.is_empty() && c.agent_id == a);
                            if !matches_target || stopped.contains(&c.runtime_id, &c.agent_id) {
                                continue;
                            }
                            if let Some(report) =
                                c.clear_supervision_operator_stop(c.runtime_id == rid, ts)?
                            {
                                changed.push((c.runtime_id.clone(), c.agent_id.clone(), report));
                            }
                        }
                    }
                    Ok(changed)
                },
            )
            .await
        {
            for (c_rid, c_aid, report) in reports {
                self.project_supervision(&c_rid, &c_aid, report).await;
            }
        }
        Ok(())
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
        // One boot plan, one bounded recovery episode. Native readiness closes each worker;
        // steady-state enrollment, exit watching and paced retry policy live outside Nexus.
        self.schedule_supervision_workers().await;
    }

    fn schedule_supervision_workers(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let Ok(Some(plan)) = self.ds().startup_revive_state().await else {
                return;
            };
            let mut due_other = Vec::new();
            let mut due_app_server = Vec::new();
            for c in plan.candidates.into_iter().filter(|c| {
                matches!(
                    c.state,
                    CState::Pending | CState::InProgress | CState::Failed
                )
            }) {
                // Capped/permanently failed rows get an adoption-only boot probe, bypassing
                // shared-server preparation that could create a new process outside their cap.
                let cold_allowed = c.state != CState::Failed
                    || (c.attempts < self.startup_revive.max_attempts
                        && c.supervision
                            .as_ref()
                            .is_some_and(|s| s.report.state == Health::Backoff));
                if revive_route(Some(c.transport.as_str())) == ReviveRoute::CodexAppServer
                    && cold_allowed
                {
                    due_app_server.push(c);
                } else {
                    due_other.push(c);
                }
            }
            let spawn_list = |cands: Vec<StartupReviveCandidate>, epoch: &str| {
                for c in cands {
                    let mut g = self.startup_revive.inner.lock().unwrap();
                    if self.startup_revive.shutdown.is_cancelled() {
                        break;
                    }
                    if !g.workers.insert(c.runtime_id.clone()) {
                        continue;
                    }
                    let (st, epoch) = (self.clone(), epoch.to_string());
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
            };

            // Non-app-server harnesses never wait on shared app-server boot preparation.
            spawn_list(due_other, &plan.boot_epoch);

            if due_app_server.is_empty() {
                return;
            }
            let needs_boot_prep = due_app_server
                .iter()
                .any(|c| matches!(c.state, CState::Pending | CState::Failed));
            let claim_boot_prep = {
                let mut g = self.startup_revive.inner.lock().unwrap();
                if self.startup_revive.shutdown.is_cancelled() {
                    return;
                }
                if !needs_boot_prep || g.shared_server_boot == SharedServerBootGate::Ready {
                    None
                } else if g.shared_server_boot == SharedServerBootGate::NotStarted {
                    g.shared_server_boot = SharedServerBootGate::Preparing;
                    Some(SharedServerBootGuard {
                        coord: self.startup_revive.clone(),
                    })
                } else {
                    return;
                }
            };
            if let Some(guard) = claim_boot_prep {
                let targets = self
                    .collect_shared_app_server_boot_targets(&due_app_server)
                    .await;
                if targets.is_empty() {
                    drop(guard);
                    spawn_list(due_app_server, &plan.boot_epoch);
                } else {
                    let mut g = self.startup_revive.inner.lock().unwrap();
                    if self.startup_revive.shutdown.is_cancelled() {
                        drop(g);
                        drop(guard);
                        return;
                    }
                    let st = self.clone();
                    let h = tokio::spawn(async move {
                        let _guard = guard;
                        st.prepare_shared_app_server_targets(targets).await;
                        drop(_guard);
                        if !st.startup_revive.shutdown.is_cancelled() {
                            st.schedule_supervision_workers().await;
                        }
                    });
                    g.tasks.retain(|t| !t.is_finished());
                    g.tasks.push(h);
                }
            } else {
                spawn_list(due_app_server, &plan.boot_epoch);
            }
        })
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
            // A capped row may already have an exact live binding (e.g. adoption racing boot
            // capture). Observe it under the existing lease without charging or resetting a cap.
            if let Some(lease) = self.lock_cand(&aid, &rid).await {
                if let Some(c) = self
                    .load_cand(&epoch, &rid)
                    .await
                    .filter(|c| c.agent_id == aid && c.state == CState::Failed)
                {
                    if let Ok(Some(row)) = Sessions::new(&self.store)
                        .find_by_session_id(&SessionId(rid.clone()))
                        .await
                    {
                        if row.agent_id.as_deref() == Some(aid.as_str())
                            && self.is_agent_revive_eligible(&aid).await.unwrap_or(false)
                            && !self.is_stopped_checked(&rid, &aid).await.unwrap_or(true)
                            && !self.is_runtime_replaced(&aid, &rid).await.unwrap_or(true)
                            && self.is_runtime_alive_for_revive(&row)
                        {
                            self.mark_surviving_adopted_locked(
                                &lease,
                                &epoch,
                                &rid,
                                &aid,
                                c.state,
                                c.attempts,
                                c.supervision.as_ref().map(|s| s.generation),
                            )
                            .await;
                            return;
                        }
                    }
                }
            }
            // A surviving exact host needs an attachment, not another launch attempt. Probe it
            // before a persisted cooldown/cap can strand it after graceful runtime-row retirement.
            self.adopt_surviving_host_before_retry(&epoch, &rid, &aid)
                .await;
            if self
                .adopt_surviving_app_server_before_retry(&epoch, &rid, &aid)
                .await
            {
                continue;
            }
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
                .run_one_revive_attempt(&epoch, &rid, &aid, permit, spawn)
                .await;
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

    /// Adoption-only admission. Never call the cold revive planner here: even planning may
    /// prepare launch metadata. Keep the launch budget unchanged and use the ordinary exact-owner
    /// publication fences. Unknown/dead owners fall back to the existing paced/capped path.
    async fn adopt_surviving_host_before_retry(&self, epoch: &str, rid: &str, aid: &str) {
        if self.is_startup_revive_degraded()
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
        {
            return;
        }
        let key =
            LifecycleKey::for_runtime((!aid.is_empty()).then_some(aid), &SessionId(rid.into()));
        let Some(_spawn) = self
            .runtime_revive_gate
            .acquire_spawn(&key, &self.startup_revive.shutdown)
            .await
        else {
            return;
        };
        let _permit = tokio::select! {
            biased;
            _ = self.startup_revive.shutdown.cancelled() => return,
            permit = self.startup_revive.concurrency.clone().acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => return,
            },
        };
        let Some(lease) = self.lock_cand(aid, rid).await else {
            return;
        };
        let Some(candidate) = self.load_cand(epoch, rid).await.filter(|c| {
            c.agent_id == aid
                && c.state != CState::Skipped
                && c.supervision
                    .as_ref()
                    .is_none_or(|s| s.desired == HarnessDesiredState::Running)
        }) else {
            return;
        };
        if self.is_stopped_checked(rid, aid).await.unwrap_or(true)
            || !self.is_agent_revive_eligible(aid).await.unwrap_or(false)
            || self.is_runtime_replaced(aid, rid).await.unwrap_or(true)
        {
            return;
        }
        let sid = SessionId(rid.into());
        let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(&sid).await else {
            return;
        };
        if row.agent_id.as_deref() != Some(aid)
            || !row.is_agent()
            || revive_route(row.transport.as_deref()) != ReviveRoute::Pty
        {
            return;
        }
        let kind = harness_from_token(row.agent.as_deref());
        if !harness_registry_by_id(&kind)
            .headed_runtime_kind()
            .allows_mux_only_adoption()
        {
            return;
        }
        let Some(supervisor) = &self.pty else {
            return;
        };
        // Already-bound (including unhealthy) backends retain their existing health/recovery
        // owner. This path only attaches a previously detached surviving host.
        if supervisor.bound_harness_alive(&sid).is_some() {
            return;
        }
        let nexus_mux::MuxOwnerProbe::LiveVerified { manifest, .. } =
            supervisor.probe_mux_owner(&sid).await
        else {
            return;
        };
        if !self
            .adopted_headed_proxy_route_is_live(kind.as_str(), aid, &sid)
            .await
        {
            tracing::warn!(
                target: "nexus::revive",
                session = %sid,
                agent_id = %aid,
                harness = %kind.as_str(),
                "surviving headed mux has dead or mismatched proxy route; retiring for cold respawn"
            );
            self.retire_dead_port_headed_mux(kind.as_str(), &sid).await;
            return;
        }
        let revocation_epoch = lease.revocation_epoch();
        let cwd = row
            .cwd
            .clone()
            .unwrap_or_else(|| default_agent_cwd_for(row.agent_id.as_deref(), &row.display_name()));
        let plan = RevivePlan::AdoptMux(PlanMeta::new(row, kind, cwd, None));
        let timeout = self.revive_attempt_timeout_for_plan(&plan);
        let unpublished =
            match tokio::time::timeout(timeout, self.spawn_unpublished_runtime(plan)).await {
                Ok(Ok(Some(unpublished))) => unpublished,
                // A failed attachment is not a failed native launch and must not spend/reset budget.
                _ => return,
            };
        if !matches!(&unpublished, UnpublishedRuntime::AdoptedMux(_, owned)
            if owned.matches_owner(&manifest))
        {
            unpublished.dispose_loser().await;
            return;
        }
        match self
            .bind_published_runtime_locked(
                &lease,
                unpublished,
                PublicationFence::OrdinaryEnsure {
                    revocation_epoch,
                    authority: EnsureAuthority::AutomaticWake,
                },
            )
            .await
        {
            Ok(EnsureOutcome::Adopted) => {
                // The lifecycle lease spans probe/open/publication. Still compare the durable
                // candidate image before clearing a cap/deadline; attempts are never reset.
                self.update_cand(
                    epoch,
                    rid,
                    "startup_revive_surviving_host_adopted",
                    |c| {
                        c.agent_id == aid
                            && c.state == candidate.state
                            && c.attempts == candidate.attempts
                            && c.supervision.as_ref().map(|s| s.generation)
                                == candidate.supervision.as_ref().map(|s| s.generation)
                    },
                    CState::Adopted,
                    None,
                )
                .await;
            }
            Err(BindFailure::Loser(loser, _)) => loser.dispose_loser().await,
            Err(BindFailure::Error(loser, error)) => {
                if let Some(loser) = loser {
                    loser.dispose_loser().await;
                }
                tracing::warn!(target: "nexus::revive", runtime_id=rid, %error,
                    "surviving-host attachment failed; retaining native launch budget");
            }
            _ => {}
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

    /// Returns true when the persisted startup-revive candidate for `row` is in `Failed`,
    /// `Backoff`, or `Capped` state so an explicit direct message can trigger a fresh wake.
    pub(super) async fn is_startup_revive_failed_or_backoff(&self, row: &SessionRow) -> bool {
        let Some(state) = self.ds().startup_revive_state().await.ok().flatten() else {
            return false;
        };
        let Some(cand) = state
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == row.session_id.0)
        else {
            return false;
        };
        cand.state == CState::Failed
            || cand.supervision.as_ref().is_some_and(|s| {
                matches!(
                    s.report.state,
                    nexus_contracts::RuntimeSupervisionState::Backoff
                        | nexus_contracts::RuntimeSupervisionState::Capped
                ) || s.report.next_retry_at_ms.is_some()
            })
    }

    async fn run_one_revive_attempt(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        permit: tokio::sync::OwnedSemaphorePermit,
        spawn: tokio::sync::OwnedMutexGuard<()>,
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
        if cand.attempts >= max_att && !paced {
            let adopt_mux_live = match revive_route(row.transport.as_deref()) {
                ReviveRoute::Pty => match &self.pty {
                    Some(sup) => matches!(
                        sup.probe_mux_owner(&row.session_id).await,
                        nexus_mux::MuxOwnerProbe::LiveVerified { .. }
                    ),
                    None => false,
                },
                ReviveRoute::CodexAppServer => self.is_surviving_app_server_adoptable(&row).await,
                _ => false,
            };
            if !adopt_mux_live {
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
        let adopt_mux = matches!(
            &plan,
            RevivePlan::AdoptMux(_) | RevivePlan::CodexAppServer(_, _, _, _, _, _, true, _, _)
        );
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
        // Consume any prior cleanup witness before a new boot native-open attempt. This
        // optional evidence must never gate boot; only conditional recovery requires it.
        let absence_admission = if matches!(&claim, Ok(Some(_))) {
            if let (Ok(Some(intent)), Ok(binding_epoch)) = (
                self.ds().runtime_recovery_intent(rid).await,
                self.ds().runtime_binding_epoch(rid).await,
            ) {
                self.ds()
                    .claim_runtime_recovery(rid, aid, intent.revision, now())
                    .await
                    .ok()
                    .map(|revision| (revision, binding_epoch, lease.revocation_epoch()))
            } else {
                None
            }
        } else {
            None
        };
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

        let agent_name = row.display_name();
        let max_attempts = self.startup_revive.max_attempts;
        let attempt_started = std::time::Instant::now();
        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "agent.resume.start",
            agent = %agent_name,
            agent_id = %aid,
            session_id = %rid,
            trigger = "startup",
            attempt = attempts,
            max_attempts = max_attempts,
            "agent resume attempt started"
        );

        let mut plan = plan;
        let tools_started = std::time::Instant::now();
        let pre_issued_token = match self.prepare_revive_mcp_hub(&mut plan).await {
            Ok(tok) => tok,
            Err(error) => {
                let tools_check_ms = tools_started.elapsed().as_millis() as u64;
                self.startup_revive.mark_failed(rid, attempt_id);
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.failed",
                    agent = %agent_name,
                    agent_id = %aid,
                    session_id = %rid,
                    trigger = "startup",
                    attempt = attempts,
                    max_attempts = max_attempts,
                    tools_check_ms = tools_check_ms,
                    program_start_ms = 0_u64,
                    chat_load_ms = 0_u64,
                    total_ms = attempt_started.elapsed().as_millis() as u64,
                    reason = "mcp_hub_issue_failed",
                    detail = %error,
                    "agent resume attempt failed during MCP hub token issuance"
                );
                return AttemptStep::Retry(attempts, "mcp_hub_issue_failed", cancel);
            }
        };
        let tools_check_ms = tools_started.elapsed().as_millis() as u64;
        let to = self.revive_attempt_timeout_for_plan(&plan);
        let spawn_started = std::time::Instant::now();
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
                    .mark_terminal(
                        epoch,
                        rid,
                        aid,
                        CState::Failed,
                        Some("mux_host_conflict"),
                        &cancel,
                    )
                    .await;
            }
            Ok(Err(super::revive_headed::SpawnRuntimeError::NativeAbsent(err))) => {
                self.startup_revive.mark_failed(rid, attempt_id);
                if let Some((revision, binding_epoch, revocation_epoch)) = absence_admission {
                    self.attest_native_absence_after_cleanup(
                        &row,
                        revision,
                        &binding_epoch,
                        revocation_epoch,
                    )
                    .await;
                }
                tracing::warn!(target: "nexus::revive", runtime_id=rid, %err,
                    "boot native open failed after confirmed cleanup");
                return AttemptStep::Retry(attempts, "spawn_failed", cancel);
            }
            Ok(Err(super::revive_headed::SpawnRuntimeError::Other(err))) => {
                self.startup_revive.mark_failed(rid, attempt_id);
                let spawn_ms = spawn_started.elapsed().as_millis() as u64;
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.failed",
                    agent = %agent_name,
                    agent_id = %aid,
                    session_id = %rid,
                    trigger = "startup",
                    attempt = attempts,
                    max_attempts = max_attempts,
                    tools_check_ms = tools_check_ms,
                    program_start_ms = spawn_ms,
                    chat_load_ms = spawn_ms,
                    total_ms = attempt_started.elapsed().as_millis() as u64,
                    reason = "spawn_failed",
                    detail = %err,
                    "agent resume attempt failed"
                );
                return AttemptStep::Retry(attempts, "spawn_failed", cancel);
            }
            Err(_) => {
                self.revoke_mcp_hub_token(pre_issued_token.as_deref()).await;
                self.startup_revive.mark_failed(rid, attempt_id);
                let spawn_ms = spawn_started.elapsed().as_millis() as u64;
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.failed",
                    agent = %agent_name,
                    agent_id = %aid,
                    session_id = %rid,
                    trigger = "startup",
                    attempt = attempts,
                    max_attempts = max_attempts,
                    tools_check_ms = tools_check_ms,
                    program_start_ms = spawn_ms,
                    chat_load_ms = spawn_ms,
                    total_ms = attempt_started.elapsed().as_millis() as u64,
                    timeout_ms = to.as_millis() as u64,
                    reason = "attempt_timeout",
                    "agent resume attempt timed out"
                );
                return AttemptStep::Retry(attempts, "attempt_timeout", cancel);
            }
        };
        let chat_load_ms = spawn_started.elapsed().as_millis() as u64;
        let Some(lease) = self.lock_cand(aid, rid).await else {
            unpublished.dispose_loser().await;
            return AttemptStep::Done;
        };
        let still_owner = !cancel.is_cancelled()
            && !sd.is_cancelled()
            && self.startup_revive.is_owner(rid, attempt_id);
        let (fallback, pty_witness) = match self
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
                let witness = if matches!(revive_route(row.transport.as_deref()), ReviveRoute::Pty)
                {
                    self.pty
                        .as_ref()
                        .and_then(|sup| sup.transport().current_binding(&row.session_id))
                } else {
                    None
                };
                if matches!(revive_route(row.transport.as_deref()), ReviveRoute::Pty)
                    && witness.is_none()
                {
                    self.startup_revive.mark_failed(rid, attempt_id);
                    if let Some(w) = &self.loop_wiring {
                        w.teardown_session_transports(&row.session_id);
                    }
                    drop(lease);
                    self.teardown_harness_row(&row).await;
                    return AttemptStep::Retry(attempts, "bind_failed", cancel);
                }
                drop(lease);
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.ok",
                    agent = %agent_name,
                    agent_id = %aid,
                    session_id = %rid,
                    trigger = "startup",
                    attempt = attempts,
                    max_attempts = max_attempts,
                    tools_check_ms = tools_check_ms,
                    program_start_ms = chat_load_ms,
                    chat_load_ms = chat_load_ms,
                    total_ms = attempt_started.elapsed().as_millis() as u64,
                    "agent resume attempt succeeded"
                );
                (fallback_reason, witness)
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
        // Native publication ends the expensive launch/readiness phase. Register the
        // post-publish watch guard BEFORE dropping `spawn` so a queued explicit resume
        // on another worker never cancels the deferred PTY activator or marks Adopted
        // prematurely.
        let watch_guard = self.startup_revive.begin_post_publish_watch(rid, attempt_id);
        drop(permit);
        drop(spawn);
        self.finalize_published_revive_attempt_with_watch(
            epoch,
            rid,
            aid,
            attempt_id,
            attempts,
            max_att,
            fallback,
            &row,
            pty_witness,
            &sd,
            cancel,
            watch_guard,
        )
        .await
    }

    async fn acquire_spawn_for_teardown(
        &self,
        aid: &str,
        rid: &str,
        sd: &CancellationToken,
        cancel: &CancellationToken,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let key = LifecycleKey::for_runtime(
            (!aid.is_empty()).then_some(aid),
            &SessionId(rid.into()),
        );
        tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            guard = self.runtime_revive_gate.acquire_spawn(&key, sd) => guard,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_published_revive_attempt(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        attempt_id: u64,
        attempts: u32,
        max_att: u32,
        fallback: Option<&'static str>,
        row: &SessionRow,
        pty_witness: Option<Arc<crate::daemon::pty_transport::HeadedBinding>>,
        sd: &CancellationToken,
        cancel: CancellationToken,
    ) -> AttemptStep {
        let watch_guard = self.startup_revive.begin_post_publish_watch(rid, attempt_id);
        self.finalize_published_revive_attempt_with_watch(
            epoch,
            rid,
            aid,
            attempt_id,
            attempts,
            max_att,
            fallback,
            row,
            pty_witness,
            sd,
            cancel,
            watch_guard,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_published_revive_attempt_with_watch(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
        attempt_id: u64,
        attempts: u32,
        max_att: u32,
        fallback: Option<&'static str>,
        row: &SessionRow,
        pty_witness: Option<Arc<crate::daemon::pty_transport::HeadedBinding>>,
        sd: &CancellationToken,
        cancel: CancellationToken,
        _watch_guard: PostPublishWatchGuard,
    ) -> AttemptStep {
        let started = tokio::time::Instant::now();
        let stability_deadline =
            started + Duration::from_millis(self.startup_revive.crash_loop_window_ms);
        let readiness_budget_ms = self
            .startup_revive
            .crash_loop_window_ms
            .max(self.startup_revive.attempt_timeout_ms.min(30_000));
        let readiness_deadline = started + Duration::from_millis(readiness_budget_ms);

        loop {
            let stable = self
                .watch_revive_stability_and_readiness_until(
                    rid,
                    attempt_id,
                    row,
                    pty_witness.as_ref(),
                    sd,
                    &cancel,
                    stability_deadline,
                    readiness_deadline,
                )
                .await;
            if cancel.is_cancelled() || sd.is_cancelled() {
                return AttemptStep::Done;
            }
            if let Err(failure_reason) = stable {
                if failure_reason == "cancelled" || failure_reason == "replaced" {
                    return AttemptStep::Done;
                }
                let exit_code = self
                    .pty
                    .as_ref()
                    .and_then(|sup| sup.last_exit_code(&row.session_id));
                tracing::warn!(
                    target: "nexus::revive",
                    runtime_id = rid,
                    agent_id = aid,
                    attempts,
                    reason = failure_reason,
                    exit_code = ?exit_code,
                    "startup_revive attempt failed stability/readiness watch"
                );
                // Re-acquire spawn before lease (matching run_one_revive_attempt lock order)
                // so a concurrent dm_or_wake cannot launch a replacement mid-teardown.
                let Some(_spawn) = self.acquire_spawn_for_teardown(aid, rid, sd, &cancel).await
                else {
                    return AttemptStep::Done;
                };
                let Some(lease) = self.lock_cand(aid, rid).await else {
                    return AttemptStep::Done;
                };
                if sd.is_cancelled() || cancel.is_cancelled() {
                    return AttemptStep::Done;
                }
                let owns = self.startup_revive.is_owner(rid, attempt_id)
                    && pty_witness.as_ref().is_none_or(|w| {
                        self.pty.as_ref().is_some_and(|sup| {
                            sup.transport()
                                .is_same_registered_binding(&row.session_id, w)
                        })
                    });
                if owns {
                    if let Some(w) = &self.loop_wiring {
                        w.teardown_session_transports(&row.session_id);
                    }
                }
                drop(lease);
                if owns {
                    self.teardown_harness_row(row).await;
                }
                return AttemptStep::Retry(attempts, failure_reason, cancel);
            }

            let Some(lease) = self.lock_cand(aid, rid).await else {
                return AttemptStep::Done;
            };
            let eligible = !sd.is_cancelled()
                && !cancel.is_cancelled()
                && self.startup_revive.is_owner(rid, attempt_id)
                && self.is_agent_revive_eligible(aid).await.unwrap_or(false)
                && !self.is_runtime_replaced(aid, rid).await.unwrap_or(true)
                && !self.is_stopped_checked(rid, aid).await.unwrap_or(true);

            if eligible && matches!(revive_route(row.transport.as_deref()), ReviveRoute::Pty) {
                let Some(witness) = pty_witness.as_ref() else {
                    self.startup_revive.mark_failed(rid, attempt_id);
                    if let Some(w) = &self.loop_wiring {
                        w.teardown_session_transports(&row.session_id);
                    }
                    drop(lease);
                    self.teardown_harness_row(row).await;
                    return AttemptStep::Retry(attempts, "bind_failed", cancel);
                };
                let activation = self
                    .activate_revived_pty_online_checked(
                        &row.session_id,
                        &row.project,
                        row.paused,
                        witness,
                        &|| {
                            !sd.is_cancelled()
                                && !cancel.is_cancelled()
                                && self.startup_revive.is_owner(rid, attempt_id)
                        },
                    )
                    .await;
                match activation {
                    Ok(()) => {}
                    Err(super::revive::PtyOnlineActivationError::ReplacedOrCancelled) => {
                        return AttemptStep::Done;
                    }
                    Err(super::revive::PtyOnlineActivationError::InputUnresponsive) => {
                        let now_inst = tokio::time::Instant::now();
                        if now_inst < readiness_deadline {
                            // Keep waiting within the ORIGINAL readiness budget (never reset it).
                            drop(lease);
                            let remaining = readiness_deadline.saturating_duration_since(now_inst);
                            let wait = remaining.min(Duration::from_millis(50));
                            tokio::select! {
                                biased;
                                _ = sd.cancelled() => return AttemptStep::Done,
                                _ = cancel.cancelled() => return AttemptStep::Done,
                                _ = tokio::time::sleep(wait) => {}
                            }
                            continue;
                        }
                        let exit_code = self
                            .pty
                            .as_ref()
                            .and_then(|sup| sup.last_exit_code(&row.session_id));
                        tracing::warn!(
                            target: "nexus::revive",
                            runtime_id = rid,
                            agent_id = aid,
                            attempts,
                            reason = "readiness_timeout",
                            exit_code = ?exit_code,
                            "startup_revive PTY became unresponsive before final Online activation"
                        );
                        drop(lease);
                        let Some(_spawn) =
                            self.acquire_spawn_for_teardown(aid, rid, sd, &cancel).await
                        else {
                            return AttemptStep::Done;
                        };
                        let Some(lease) = self.lock_cand(aid, rid).await else {
                            return AttemptStep::Done;
                        };
                        if sd.is_cancelled()
                            || cancel.is_cancelled()
                            || !self.startup_revive.is_owner(rid, attempt_id)
                        {
                            return AttemptStep::Done;
                        }
                        self.startup_revive.mark_failed(rid, attempt_id);
                        let owns = self.pty.as_ref().is_some_and(|sup| {
                            sup.transport()
                                .is_same_registered_binding(&row.session_id, witness)
                        });
                        if owns {
                            if let Some(w) = &self.loop_wiring {
                                w.teardown_session_transports(&row.session_id);
                            }
                        }
                        drop(lease);
                        if owns {
                            self.teardown_harness_row(row).await;
                        }
                        return AttemptStep::Retry(attempts, "readiness_timeout", cancel);
                    }
                    Err(super::revive::PtyOnlineActivationError::ChildExited) => {
                        let exit_code = self
                            .pty
                            .as_ref()
                            .and_then(|sup| sup.last_exit_code(&row.session_id));
                        tracing::warn!(
                            target: "nexus::revive",
                            runtime_id = rid,
                            agent_id = aid,
                            attempts,
                            reason = "crash_loop",
                            exit_code = ?exit_code,
                            "startup_revive PTY child exited before final Online activation"
                        );
                        drop(lease);
                        let Some(_spawn) =
                            self.acquire_spawn_for_teardown(aid, rid, sd, &cancel).await
                        else {
                            return AttemptStep::Done;
                        };
                        let Some(lease) = self.lock_cand(aid, rid).await else {
                            return AttemptStep::Done;
                        };
                        if sd.is_cancelled()
                            || cancel.is_cancelled()
                            || !self.startup_revive.is_owner(rid, attempt_id)
                        {
                            return AttemptStep::Done;
                        }
                        self.startup_revive.mark_failed(rid, attempt_id);
                        let owns = self.pty.as_ref().is_some_and(|sup| {
                            sup.transport()
                                .is_same_registered_binding(&row.session_id, witness)
                        });
                        if owns {
                            if let Some(w) = &self.loop_wiring {
                                w.teardown_session_transports(&row.session_id);
                            }
                        }
                        drop(lease);
                        if owns {
                            self.teardown_harness_row(row).await;
                        }
                        return AttemptStep::Retry(attempts, "crash_loop", cancel);
                    }
                    Err(super::revive::PtyOnlineActivationError::Store(error)) => {
                        tracing::warn!(
                            target: "nexus::revive",
                            runtime_id = rid,
                            %error,
                            "failed to activate Online presence for startup-revived PTY runtime"
                        );
                        drop(lease);
                        let Some(_spawn) =
                            self.acquire_spawn_for_teardown(aid, rid, sd, &cancel).await
                        else {
                            return AttemptStep::Done;
                        };
                        let Some(lease) = self.lock_cand(aid, rid).await else {
                            return AttemptStep::Done;
                        };
                        if sd.is_cancelled()
                            || cancel.is_cancelled()
                            || !self.startup_revive.is_owner(rid, attempt_id)
                        {
                            return AttemptStep::Done;
                        }
                        self.startup_revive.mark_failed(rid, attempt_id);
                        let owns = self.pty.as_ref().is_some_and(|sup| {
                            sup.transport()
                                .is_same_registered_binding(&row.session_id, witness)
                        });
                        if owns {
                            if let Some(w) = &self.loop_wiring {
                                w.teardown_session_transports(&row.session_id);
                            }
                        }
                        drop(lease);
                        if owns {
                            self.teardown_harness_row(row).await;
                        }
                        return AttemptStep::Retry(attempts, "bind_failed", cancel);
                    }
                }
            }

            let result = self
                .ds()
                .mutate_startup_revive_checked_tx(
                    "startup_revive_respawned",
                    now(),
                    |plan, stopped| {
                        if !eligible
                            || sd.is_cancelled()
                            || cancel.is_cancelled()
                            || !self.startup_revive.is_owner(rid, attempt_id)
                            || stopped.contains(rid, aid)
                        {
                            return Ok(None);
                        }
                        let Some(c) = find_cand(plan, epoch, rid).filter(|c| {
                            c.agent_id == aid
                                && c.state == CState::InProgress
                                && c.attempts == attempts
                        }) else {
                            return Ok(None);
                        };
                        c.state = CState::Respawned;
                        c.notice_status = NStatus::None;
                        c.reason_code = fallback.map(str::to_string);
                        c.supervision_transition(Health::Watching, None, max_att, now(), None)
                            .map(Some)
                    },
                )
                .await;
            match result {
                Ok(Some(report)) => self.project_supervision(rid, aid, report).await,
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(target:"nexus::revive", runtime_id=rid, %error, "supervision success commit failed closed")
                }
            }
            return AttemptStep::Done;
        }
    }

    /// Two-phase post-publish stability and bounded input-readiness watch for a startup-revived
    /// runtime. Checks exact process liveness on every tick (`crash_loop` on process exit) and
    /// gates readiness (`readiness_timeout` if still unresponsive past the bounded window).
    #[allow(clippy::too_many_arguments)]
    async fn watch_revive_stability_and_readiness_until(
        &self,
        rid: &str,
        attempt_id: u64,
        row: &SessionRow,
        pty_witness: Option<&Arc<crate::daemon::pty_transport::HeadedBinding>>,
        sd: &CancellationToken,
        cancel: &CancellationToken,
        stability_deadline: tokio::time::Instant,
        readiness_deadline: tokio::time::Instant,
    ) -> Result<(), &'static str> {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tokio::select! {
                biased;
                _ = sd.cancelled() => return Err("cancelled"),
                _ = cancel.cancelled() => return Err("cancelled"),
                _ = tick.tick() => {
                    if !self.startup_revive.is_owner(rid, attempt_id) {
                        return Err("cancelled");
                    }
                    let now_inst = tokio::time::Instant::now();
                    if matches!(revive_route(row.transport.as_deref()), ReviveRoute::Pty) {
                        use crate::daemon::pty_transport::HeadedWitnessState;
                        let Some(witness) = pty_witness else {
                            self.startup_revive.mark_failed(rid, attempt_id);
                            return Err("crash_loop");
                        };
                        let Some(pty) = &self.pty else {
                            return Err("replaced");
                        };
                        match pty.transport().inspect_binding_state(&row.session_id, witness) {
                            HeadedWitnessState::ReplacedOrUnbound => return Err("replaced"),
                            HeadedWitnessState::ChildExited => {
                                self.startup_revive.mark_failed(rid, attempt_id);
                                return Err("crash_loop");
                            }
                            HeadedWitnessState::Healthy => {
                                if now_inst >= stability_deadline {
                                    #[cfg(any(test, feature = "test-support"))]
                                    {
                                        let gate = self
                                            .startup_revive
                                            .post_publish_watch_gate_for_test
                                            .lock()
                                            .unwrap()
                                            .take();
                                        if let Some((entered, release)) = gate {
                                            entered.notify_one();
                                            tokio::select! {
                                                biased;
                                                _ = sd.cancelled() => return Err("cancelled"),
                                                _ = cancel.cancelled() => return Err("cancelled"),
                                                _ = release.notified() => {}
                                            }
                                            if !self.startup_revive.is_owner(rid, attempt_id) {
                                                return Err("cancelled");
                                            }
                                        }
                                    }
                                    return Ok(());
                                }
                            }
                            HeadedWitnessState::Unresponsive => {
                                if now_inst >= stability_deadline && now_inst >= readiness_deadline {
                                    self.startup_revive.mark_failed(rid, attempt_id);
                                    return Err("readiness_timeout");
                                }
                            }
                        }
                        continue;
                    }
                    if !self.is_runtime_alive_for_revive_with_witness(row, pty_witness) {
                        self.startup_revive.mark_failed(rid, attempt_id);
                        return Err("crash_loop");
                    }
                    if now_inst >= stability_deadline {
                        if self.is_runtime_ready_for_input_with_witness(row, pty_witness) {
                            return Ok(());
                        }
                        if now_inst >= readiness_deadline {
                            self.startup_revive.mark_failed(rid, attempt_id);
                            return Err("readiness_timeout");
                        }
                    }
                },
            }
        }
    }

    /// Exact child/transport liveness check during startup revival.
    ///
    /// Current-session liveness check used when retiring a failed candidate's durable witness
    /// (must not clobber a newer live runtime for the same session).
    pub(super) fn is_runtime_alive_for_revive(&self, row: &SessionRow) -> bool {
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
            ReviveRoute::Pty => self.agent.is_harness_alive(sid) == Some(true),
        }
    }

    /// For headed PTY runtimes this checks exact binding occurrence + child process liveness,
    /// never conflating an initializing TUI screen with process death and never mistaking a
    /// replacement binding for this attempt's child.
    fn is_runtime_alive_for_revive_with_witness(
        &self,
        row: &SessionRow,
        pty_witness: Option<&Arc<crate::daemon::pty_transport::HeadedBinding>>,
    ) -> bool {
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
            ReviveRoute::Pty => pty_witness.is_some_and(|w| w.is_current_and_alive()),
        }
    }

    /// Bounded input-readiness check gated after process stability before publishing `Online`.
    /// Missing or replaced PTY bindings never count as ready.
    fn is_runtime_ready_for_input_with_witness(
        &self,
        row: &SessionRow,
        pty_witness: Option<&Arc<crate::daemon::pty_transport::HeadedBinding>>,
    ) -> bool {
        match revive_route(row.transport.as_deref()) {
            ReviveRoute::Pty => pty_witness.is_some_and(|w| {
                matches!(
                    w.current_input_health(),
                    nexus_contracts::InputHealth::Healthy
                )
            }),
            _ => self.is_runtime_alive_for_revive_with_witness(row, pty_witness),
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
        let absence = self.confirmed_native_absence_revision(&row).await;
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
        if let Some(revision) = absence {
            self.carry_native_absence_after_retirement(&row, revision)
                .await;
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
        let next_retry_at_ms = self
            .load_cand(epoch, rid)
            .await
            .and_then(|c| c.supervision.and_then(|s| s.report.next_retry_at_ms));
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "agent.resume.failed",
            agent_id = %aid,
            session_id = %rid,
            trigger = "startup",
            attempt = attempts,
            max_attempts = self.startup_revive.max_attempts,
            reason = %reason,
            exhausted = exhausted,
            next_retry_at_ms = ?next_retry_at_ms,
            "agent resume retry state updated"
        );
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

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn mark_surviving_adopted_locked(
        &self,
        _lease: &LifecycleLease,
        epoch: &str,
        rid: &str,
        aid: &str,
        expected_state: CState,
        expected_attempts: u32,
        expected_generation: Option<u64>,
    ) {
        self.update_cand(
            epoch,
            rid,
            "startup_revive_surviving_adopt",
            |c| {
                c.agent_id == aid
                    && c.state == expected_state
                    && c.attempts == expected_attempts
                    && c.supervision.as_ref().map(|s| s.generation) == expected_generation
            },
            CState::Adopted,
            None,
        )
        .await;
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
    pub fn skip_revive_readiness_for_test(&self) {
        self.startup_revive
            .skip_readiness_for_test
            .store(true, Ordering::SeqCst);
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn set_revive_readiness_hook_for_test(
        &self,
        hook: Option<
            Arc<
                dyn Fn() -> std::pin::Pin<
                        Box<dyn std::future::Future<Output = Result<(), &'static str>> + Send>,
                    > + Send
                    + Sync,
            >,
        >,
    ) {
        *self.startup_revive.readiness_hook_for_test.lock().unwrap() = hook;
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn pty_supervisor_for_test(&self) -> Option<&crate::daemon::pty_supervisor::PtySupervisor> {
        self.pty.as_deref()
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn retained_startup_revive_task_count_for_test(&self) -> usize {
        self.startup_revive.inner.lock().unwrap().tasks.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use nexus_agent::AdapterRegistry;
    use nexus_common::Config;
    use nexus_contracts::enums::Presence;
    use nexus_pty::{HarnessInput, InputHealth};
    use nexus_store::repos::{
        AgentRuntimes, Agents, HarnessSupervision, NewAgent, NewAgentRuntime, NewSession, Sessions,
    };
    use nexus_store::DaemonStore;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex};

    struct ControllablePtyInput {
        alive: Arc<AtomicBool>,
        health: Arc<Mutex<InputHealth>>,
    }

    #[async_trait]
    impl HarnessInput for ControllablePtyInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }

        fn check_input_health(&self) -> InputHealth {
            self.health.lock().unwrap().clone()
        }
    }

    async fn setup_headed_pty_state(
        sid: &str,
        crash_loop_window_ms: u64,
        attempt_timeout_ms: u64,
    ) -> (
        tempfile::TempDir,
        AppState,
        Arc<nexus_store::Store>,
        SessionRow,
        Arc<AtomicBool>,
        Arc<Mutex<InputHealth>>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let db = DaemonStore::open(dir.path().join("revive.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(db.compatibility_store());
        let aid = format!("a_{sid}");
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.clone(),
                project: "proj".into(),
                name: Some(format!("agent-{sid}")),
                default_harness: Some("antigravity".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.clone(),
                harness: "antigravity".into(),
                transport: Some("pty".into()),
                cwd: Some("/tmp".into()),
                presence: Some("offline".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                kind: "agent".into(),
                name: Some(format!("agent-{sid}")),
                project: "proj".into(),
                client_key: Some(format!("ck_{sid}")),
                agent: Some("antigravity".into()),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("native_{sid}")),
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&SessionId(sid.into()), &aid)
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&SessionId(sid.into()), Presence::Offline)
            .await
            .unwrap();
        let row = Sessions::new(&store)
            .find_by_session_id(&SessionId(sid.into()))
            .await
            .unwrap()
            .unwrap();

        let cfg = Config {
            revive_on_startup: false,
            revive_crash_loop_window_ms: crash_loop_window_ms,
            revive_attempt_timeout_ms: attempt_timeout_ms,
            ..Config::default()
        };
        let state = AppState::wire_pty_with_registry(store.clone(), &cfg, AdapterRegistry::new());
        state.wait_for_runtime_identity_ready().await.unwrap();
        let alive = Arc::new(AtomicBool::new(true));
        let health = Arc::new(Mutex::new(InputHealth::Unresponsive(
            "terminal screen model is unavailable for input".into(),
        )));
        let input = Arc::new(ControllablePtyInput {
            alive: alive.clone(),
            health: health.clone(),
        });
        state
            .pty
            .as_ref()
            .expect("pty supervisor")
            .transport()
            .bind(SessionId(sid.into()), input);
        (dir, state, store, row, alive, health)
    }

    #[tokio::test]
    async fn pty_watch_separates_liveness_from_input_readiness_and_defers_online() {
        let (_dir, state, store, row, _alive, health) =
            setup_headed_pty_state("s_ready_phase", 80, 2_000).await;
        let sid = row.session_id.clone();
        let sup = state.pty.as_ref().unwrap().clone();

        // Deferred coordinator publication keeps presence offline while screen initializes.
        state
            .attach_pty_session_machinery_with_online_mode(
                &sup,
                &sid,
                &row.project,
                row.agent.as_deref(),
                row.paused,
                true,
            )
            .await
            .unwrap();
        let before_ready = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            before_ready.presence.as_deref(),
            Some("offline"),
            "headed PTY must not publish Online while input screen is still initializing"
        );

        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) = state.startup_revive.alloc(
            "boot_test",
            &sid.0,
            row.agent_id.as_deref().unwrap_or(""),
            1,
            1,
            cancel.clone(),
        );
        let witness = sup.transport().current_binding(&sid).expect("pty witness");
        let watch_state = state.clone();
        let watch_row = row.clone();
        let watch_sid = sid.0.clone();
        let watch_witness = witness.clone();
        let watch_sd = sd.clone();
        let watch_cancel = cancel.clone();
        let started = tokio::time::Instant::now();
        let stability_deadline = started + Duration::from_millis(80);
        let readiness_deadline = started + Duration::from_millis(2_000);
        let watch = tokio::spawn(async move {
            watch_state
                .watch_revive_stability_and_readiness_until(
                    &watch_sid,
                    attempt_id,
                    &watch_row,
                    Some(&watch_witness),
                    &watch_sd,
                    &watch_cancel,
                    stability_deadline,
                    readiness_deadline,
                )
                .await
        });

        // Wait well past the 50 ms tick and 80 ms crash-loop window while Unresponsive:
        // a live process with an initializing screen must NOT be killed as crash_loop.
        tokio::time::sleep(Duration::from_millis(220)).await;
        assert!(
            !watch.is_finished(),
            "live headed PTY with Unresponsive screen must wait for bounded readiness, not die at 50 ms"
        );

        // Once the screen model becomes Healthy, readiness completes promptly.
        *health.lock().unwrap() = InputHealth::Healthy;
        let outcome = tokio::time::timeout(Duration::from_secs(2), watch)
            .await
            .expect("watch should finish once Healthy")
            .unwrap();
        assert_eq!(outcome, Ok(()));

        // Now activate Online strictly after readiness succeeds.
        state
            .activate_revived_pty_online_checked(&sid, &row.project, row.paused, &witness, &|| {
                !sd.is_cancelled()
                    && !cancel.is_cancelled()
                    && state.startup_revive.is_owner(&sid.0, attempt_id)
            })
            .await
            .unwrap();
        let after_ready = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after_ready.presence.as_deref(),
            Some("online"),
            "headed PTY must become Online once input readiness succeeds"
        );
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    #[tokio::test]
    async fn pty_watch_times_out_as_readiness_timeout_when_alive_but_unresponsive() {
        let (_dir, state, _store, row, _alive, _health) =
            setup_headed_pty_state("s_ready_timeout", 60, 220).await;
        let sid = row.session_id.0.clone();
        let witness = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&row.session_id)
            .unwrap();
        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) = state.startup_revive.alloc(
            "boot_test",
            &sid,
            row.agent_id.as_deref().unwrap_or(""),
            1,
            1,
            cancel.clone(),
        );
        let started = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            state.watch_revive_stability_and_readiness_until(
                &sid,
                attempt_id,
                &row,
                Some(&witness),
                &sd,
                &cancel,
                started + Duration::from_millis(60),
                started + Duration::from_millis(220),
            ),
        )
        .await
        .expect("bounded readiness timeout must complete")
        .unwrap_err();
        assert_eq!(
            outcome, "readiness_timeout",
            "live PTY stuck Unresponsive past readiness window must report readiness_timeout"
        );
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    #[tokio::test]
    async fn pty_watch_fails_fast_as_crash_loop_when_process_exits() {
        let (_dir, state, _store, row, alive, health) =
            setup_headed_pty_state("s_crash_fast", 2_000, 5_000).await;
        alive.store(false, Ordering::SeqCst);
        *health.lock().unwrap() = InputHealth::Dead;
        let sid = row.session_id.0.clone();
        let witness = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&row.session_id)
            .unwrap();
        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) = state.startup_revive.alloc(
            "boot_test",
            &sid,
            row.agent_id.as_deref().unwrap_or(""),
            1,
            1,
            cancel.clone(),
        );
        let started = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_millis(500),
            state.watch_revive_stability_and_readiness_until(
                &sid,
                attempt_id,
                &row,
                Some(&witness),
                &sd,
                &cancel,
                started + Duration::from_millis(2_000),
                started + Duration::from_millis(5_000),
            ),
        )
        .await
        .expect("exited PTY must fail fast without waiting for crash_loop_window_ms")
        .unwrap_err();
        assert_eq!(outcome, "crash_loop");
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    #[tokio::test]
    async fn final_gate_healthy_then_child_exits_never_publishes_online() {
        let (_dir, state, store, row, alive, health) =
            setup_headed_pty_state("s_gate_exit", 40, 250).await;
        *health.lock().unwrap() = InputHealth::Healthy;
        let sid = row.session_id.clone();
        let aid = row.agent_id.clone().unwrap();
        let witness = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) =
            state
                .startup_revive
                .alloc("boot_gate", &sid.0, &aid, 1, 1, cancel.clone());

        // Hold the final candidate gate while watcher completes Healthy.
        let gate_hold = state.lock_cand(&aid, &sid.0).await.unwrap();
        let f_state = state.clone();
        let f_row = row.clone();
        let f_aid = aid.clone();
        let f_sid = sid.0.clone();
        let f_sd = sd.clone();
        let f_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            f_state
                .finalize_published_revive_attempt(
                    "boot_gate",
                    &f_sid,
                    &f_aid,
                    attempt_id,
                    1,
                    3,
                    None,
                    &f_row,
                    Some(witness),
                    &f_sd,
                    f_cancel,
                )
                .await
        });

        // Wait until stability watch has passed Healthy and is queued on the final gate.
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(!task.is_finished());

        // Child exits while the final gate is held; store eligibility remains unchanged.
        alive.store(false, Ordering::SeqCst);
        *health.lock().unwrap() = InputHealth::Dead;
        drop(gate_hold);

        let step = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("finalize must complete after gate release")
            .unwrap();
        assert!(
            matches!(step, AttemptStep::Retry(1, "crash_loop", _)),
            "child exit under held final gate must classify as crash_loop retry"
        );
        let session_after = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            session_after.presence.as_deref(),
            Some("offline"),
            "child exit under held final gate must NEVER publish Online"
        );
        assert!(
            !state
                .loop_wiring
                .as_ref()
                .expect("loop_wiring")
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid),
            "child exit under held final gate must NEVER spawn/ring dispatch loop"
        );
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    #[tokio::test]
    async fn final_gate_healthy_then_unresponsive_never_publishes_online_and_honors_budget() {
        let (_dir, state, store, row, _alive, health) =
            setup_headed_pty_state("s_gate_unresp", 40, 200).await;
        *health.lock().unwrap() = InputHealth::Healthy;
        let sid = row.session_id.clone();
        let aid = row.agent_id.clone().unwrap();
        let witness = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) =
            state
                .startup_revive
                .alloc("boot_gate", &sid.0, &aid, 1, 1, cancel.clone());

        let gate_hold = state.lock_cand(&aid, &sid.0).await.unwrap();
        let f_state = state.clone();
        let f_row = row.clone();
        let f_aid = aid.clone();
        let f_sid = sid.0.clone();
        let f_sd = sd.clone();
        let f_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            f_state
                .finalize_published_revive_attempt(
                    "boot_gate",
                    &f_sid,
                    &f_aid,
                    attempt_id,
                    1,
                    3,
                    None,
                    &f_row,
                    Some(witness),
                    &f_sd,
                    f_cancel,
                )
                .await
        });

        // Wait past original 200ms readiness_deadline while gate is held and screen turns Unresponsive.
        tokio::time::sleep(Duration::from_millis(100)).await;
        *health.lock().unwrap() = InputHealth::Unresponsive("screen model resyncing".into());
        tokio::time::sleep(Duration::from_millis(160)).await;
        drop(gate_hold);

        // Must fail promptly as readiness_timeout WITHOUT resetting the readiness budget.
        let step = tokio::time::timeout(Duration::from_millis(300), task)
            .await
            .expect("must not reset readiness budget after gate release")
            .unwrap();
        assert!(
            matches!(step, AttemptStep::Retry(1, "readiness_timeout", _)),
            "unresponsive screen under held final gate past budget must report readiness_timeout"
        );
        let session_after = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            session_after.presence.as_deref(),
            Some("offline"),
            "unresponsive PTY under held final gate must NEVER publish Online"
        );
        assert!(
            !state
                .loop_wiring
                .as_ref()
                .expect("loop_wiring")
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid),
            "unresponsive PTY under held final gate must NEVER spawn/ring dispatch loop"
        );
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    #[tokio::test]
    async fn final_gate_healthy_unchanged_publishes_online() {
        let (_dir, state, store, row, _alive, health) =
            setup_headed_pty_state("s_gate_ok", 40, 500).await;
        *health.lock().unwrap() = InputHealth::Healthy;
        let sid = row.session_id.clone();
        let aid = row.agent_id.clone().unwrap();
        let witness = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) =
            state
                .startup_revive
                .alloc("boot_gate", &sid.0, &aid, 1, 1, cancel.clone());

        let gate_hold = state.lock_cand(&aid, &sid.0).await.unwrap();
        let f_state = state.clone();
        let f_row = row.clone();
        let f_aid = aid.clone();
        let f_sid = sid.0.clone();
        let f_sd = sd.clone();
        let f_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            f_state
                .finalize_published_revive_attempt(
                    "boot_gate",
                    &f_sid,
                    &f_aid,
                    attempt_id,
                    1,
                    3,
                    None,
                    &f_row,
                    Some(witness),
                    &f_sd,
                    f_cancel,
                )
                .await
        });

        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(gate_hold);

        let step = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("healthy finalize should succeed")
            .unwrap();
        assert!(matches!(step, AttemptStep::Done));
        let session_after = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session_after.presence.as_deref(), Some("online"));
        assert!(
            state
                .loop_wiring
                .as_ref()
                .expect("loop_wiring")
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid),
            "healthy PTY after final gate must activate dispatch loop"
        );
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    #[tokio::test]
    async fn final_gate_cancelled_and_binding_replaced_never_publish_online() {
        for mode in ["cancel", "replace"] {
            let sid_str = format!("s_gate_{mode}");
            let (_dir, state, store, row, _alive, health) =
                setup_headed_pty_state(&sid_str, 40, 500).await;
            *health.lock().unwrap() = InputHealth::Healthy;
            let sid = row.session_id.clone();
            let aid = row.agent_id.clone().unwrap();
            let witness = state
                .pty
                .as_ref()
                .unwrap()
                .transport()
                .current_binding(&sid)
                .unwrap();
            let sd = CancellationToken::new();
            let cancel = CancellationToken::new();
            let (attempt_id, _refundable) =
                state
                    .startup_revive
                    .alloc("boot_gate", &sid.0, &aid, 1, 1, cancel.clone());

            let gate_hold = state.lock_cand(&aid, &sid.0).await.unwrap();
            let f_state = state.clone();
            let f_row = row.clone();
            let f_aid = aid.clone();
            let f_sid = sid.0.clone();
            let f_sd = sd.clone();
            let f_cancel = cancel.clone();
            let task = tokio::spawn(async move {
                f_state
                    .finalize_published_revive_attempt(
                        "boot_gate",
                        &f_sid,
                        &f_aid,
                        attempt_id,
                        1,
                        3,
                        None,
                        &f_row,
                        Some(witness),
                        &f_sd,
                        f_cancel,
                    )
                    .await
            });

            tokio::time::sleep(Duration::from_millis(100)).await;
            let replacement_alive = Arc::new(AtomicBool::new(true));
            if mode == "cancel" {
                cancel.cancel();
            } else {
                // Replace the PTY transport binding with a newer healthy occurrence while gate is held.
                let replacement = Arc::new(ControllablePtyInput {
                    alive: replacement_alive.clone(),
                    health: Arc::new(Mutex::new(InputHealth::Healthy)),
                });
                state
                    .pty
                    .as_ref()
                    .unwrap()
                    .transport()
                    .bind(sid.clone(), replacement);
            }
            drop(gate_hold);

            let step = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("finalize must exit cleanly")
                .unwrap();
            assert!(
                matches!(step, AttemptStep::Done),
                "{mode}: cancelled/replaced attempt must exit Done without retry"
            );
            let session_after = Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                session_after.presence.as_deref(),
                Some("offline"),
                "{mode}: stale attempt must NEVER publish Online"
            );
            assert!(
                !state
                    .loop_wiring
                    .as_ref()
                    .expect("loop_wiring")
                    .spawned
                    .lock()
                    .unwrap()
                    .contains_key(&sid),
                "{mode}: stale attempt must NEVER spawn/ring dispatch loop"
            );
            if mode == "replace" {
                assert!(
                    state
                        .pty
                        .as_ref()
                        .unwrap()
                        .transport()
                        .current_binding(&sid)
                        .is_some_and(|b| b.is_current_and_alive()),
                    "stale attempt must NEVER tear down the replacement PTY binding"
                );
            }
            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
        }
    }

    fn drain_online_status_events(
        rx: &mut tokio::sync::broadcast::Receiver<nexus_contracts::Notification>,
        sid: &SessionId,
    ) -> usize {
        let mut online_count = 0;
        while let Ok(notif) = rx.try_recv() {
            if notif.method == "agent.status" {
                if let Some(params) = notif.params {
                    if params.get("sessionId").and_then(|v| v.as_str()) == Some(sid.0.as_str())
                        && params.get("presence").and_then(|v| v.as_str()) == Some("online")
                    {
                        online_count += 1;
                    }
                }
            }
        }
        online_count
    }

    #[tokio::test]
    async fn internal_presence_read_held_exit_and_unresponsive_never_emit_online() {
        use crate::daemon::services::presence::CheckedRecoveryTestHook;

        for mode in ["exit", "unresponsive"] {
            let sid_str = format!("s_pres_read_{mode}");
            let (_dir, state, store, row, alive, health) =
                setup_headed_pty_state(&sid_str, 40, 200).await;
            *health.lock().unwrap() = InputHealth::Healthy;
            let sid = row.session_id.clone();
            let aid = row.agent_id.clone().unwrap();
            let witness = state
                .pty
                .as_ref()
                .unwrap()
                .transport()
                .current_binding(&sid)
                .unwrap();
            let mut ws_rx = state.ws.subscribe();

            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            state
                .presence
                .set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                    before_write: Some((entered.clone(), release.clone())),
                    ..Default::default()
                }));

            let sd = CancellationToken::new();
            let cancel = CancellationToken::new();
            let (attempt_id, _refundable) =
                state
                    .startup_revive
                    .alloc("boot_pres", &sid.0, &aid, 1, 1, cancel.clone());
            let f_state = state.clone();
            let f_row = row.clone();
            let f_aid = aid.clone();
            let f_sid = sid.0.clone();
            let f_sd = sd.clone();
            let f_cancel = cancel.clone();
            let task = tokio::spawn(async move {
                f_state
                    .finalize_published_revive_attempt(
                        "boot_pres",
                        &f_sid,
                        &f_aid,
                        attempt_id,
                        1,
                        3,
                        None,
                        &f_row,
                        Some(witness),
                        &f_sd,
                        f_cancel,
                    )
                    .await
            });

            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("must reach internal presence read hook");

            if mode == "exit" {
                alive.store(false, Ordering::SeqCst);
                *health.lock().unwrap() = InputHealth::Dead;
            } else {
                *health.lock().unwrap() =
                    InputHealth::Unresponsive("screen lost during read".into());
                // Wait past original 200ms readiness budget while held inside presence read.
                tokio::time::sleep(Duration::from_millis(220)).await;
            }
            release.notify_waiters();

            let step = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("finalize must finish after hook release")
                .unwrap();
            if mode == "exit" {
                assert!(matches!(step, AttemptStep::Retry(1, "crash_loop", _)));
            } else {
                assert!(matches!(
                    step,
                    AttemptStep::Retry(1, "readiness_timeout", _)
                ));
            }
            assert_eq!(
                drain_online_status_events(&mut ws_rx, &sid),
                0,
                "{mode}: ZERO AgentStatus(Online) events may be emitted when proof is lost during presence read"
            );
            let session_after = Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(session_after.presence.as_deref(), Some("offline"));
            let runtime_after = AgentRuntimes::new(&store)
                .find_by_runtime_id(&sid.0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(runtime_after.presence.as_deref(), Some("offline"));
            assert!(!state
                .loop_wiring
                .as_ref()
                .unwrap()
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid));
            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
        }
    }

    #[tokio::test]
    async fn internal_presence_after_session_write_held_exit_and_unresponsive_compensate_without_emitting_online(
    ) {
        use crate::daemon::services::presence::CheckedRecoveryTestHook;

        for mode in ["exit", "unresponsive"] {
            let sid_str = format!("s_pres_write_{mode}");
            let (_dir, state, store, row, alive, health) =
                setup_headed_pty_state(&sid_str, 40, 200).await;
            *health.lock().unwrap() = InputHealth::Healthy;
            let sid = row.session_id.clone();
            let aid = row.agent_id.clone().unwrap();
            let witness = state
                .pty
                .as_ref()
                .unwrap()
                .transport()
                .current_binding(&sid)
                .unwrap();
            let mut ws_rx = state.ws.subscribe();

            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            state
                .presence
                .set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                    after_session_write: Some((entered.clone(), release.clone())),
                    ..Default::default()
                }));

            let sd = CancellationToken::new();
            let cancel = CancellationToken::new();
            let (attempt_id, _refundable) =
                state
                    .startup_revive
                    .alloc("boot_pres", &sid.0, &aid, 1, 1, cancel.clone());
            let f_state = state.clone();
            let f_row = row.clone();
            let f_aid = aid.clone();
            let f_sid = sid.0.clone();
            let f_sd = sd.clone();
            let f_cancel = cancel.clone();
            let task = tokio::spawn(async move {
                f_state
                    .finalize_published_revive_attempt(
                        "boot_pres",
                        &f_sid,
                        &f_aid,
                        attempt_id,
                        1,
                        3,
                        None,
                        &f_row,
                        Some(witness),
                        &f_sd,
                        f_cancel,
                    )
                    .await
            });

            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("must reach after_session_write hook");

            if mode == "exit" {
                alive.store(false, Ordering::SeqCst);
                *health.lock().unwrap() = InputHealth::Dead;
            } else {
                *health.lock().unwrap() =
                    InputHealth::Unresponsive("screen lost after session write".into());
                tokio::time::sleep(Duration::from_millis(220)).await;
            }
            release.notify_waiters();

            let step = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("finalize must compensate and return")
                .unwrap();
            if mode == "exit" {
                assert!(matches!(step, AttemptStep::Retry(1, "crash_loop", _)));
            } else {
                assert!(matches!(
                    step,
                    AttemptStep::Retry(1, "readiness_timeout", _)
                ));
            }
            assert_eq!(
                drain_online_status_events(&mut ws_rx, &sid),
                0,
                "{mode}: partial Online DB write must be compensated BEFORE any AgentStatus(Online) is emitted"
            );
            let session_after = Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(session_after.presence.as_deref(), Some("offline"));
            let runtime_after = AgentRuntimes::new(&store)
                .find_by_runtime_id(&sid.0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(runtime_after.presence.as_deref(), Some("offline"));
            assert!(!runtime_after.active);
            assert!(!state
                .loop_wiring
                .as_ref()
                .unwrap()
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid));
            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
        }
    }

    #[tokio::test]
    async fn internal_presence_held_unchanged_healthy_emits_online_and_spawns_loop() {
        use crate::daemon::services::presence::CheckedRecoveryTestHook;

        let (_dir, state, store, row, _alive, health) =
            setup_headed_pty_state("s_pres_healthy", 40, 500).await;
        *health.lock().unwrap() = InputHealth::Healthy;
        let sid = row.session_id.clone();
        let aid = row.agent_id.clone().unwrap();
        let witness = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let mut ws_rx = state.ws.subscribe();

        let entered_read = Arc::new(tokio::sync::Notify::new());
        let release_read = Arc::new(tokio::sync::Notify::new());
        let entered_write = Arc::new(tokio::sync::Notify::new());
        let release_write = Arc::new(tokio::sync::Notify::new());
        state
            .presence
            .set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                before_write: Some((entered_read.clone(), release_read.clone())),
                after_session_write: Some((entered_write.clone(), release_write.clone())),
                ..Default::default()
            }));

        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) =
            state
                .startup_revive
                .alloc("boot_pres", &sid.0, &aid, 1, 1, cancel.clone());
        let f_state = state.clone();
        let f_row = row.clone();
        let f_aid = aid.clone();
        let f_sid = sid.0.clone();
        let f_sd = sd.clone();
        let f_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            f_state
                .finalize_published_revive_attempt(
                    "boot_pres",
                    &f_sid,
                    &f_aid,
                    attempt_id,
                    1,
                    3,
                    None,
                    &f_row,
                    Some(witness),
                    &f_sd,
                    f_cancel,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered_read.notified())
            .await
            .expect("must reach before_write hook");
        assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 0);
        release_read.notify_waiters();

        tokio::time::timeout(Duration::from_secs(2), entered_write.notified())
            .await
            .expect("must reach after_session_write hook");
        assert_eq!(
            drain_online_status_events(&mut ws_rx, &sid),
            0,
            "Online status must NOT be emitted until final pre-emit witness check passes"
        );
        release_write.notify_waiters();

        let step = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("unchanged healthy finalize must succeed")
            .unwrap();
        assert!(matches!(step, AttemptStep::Done));
        assert_eq!(
            drain_online_status_events(&mut ws_rx, &sid),
            1,
            "unchanged healthy finalize must emit exactly one AgentStatus(Online)"
        );
        let session_after = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session_after.presence.as_deref(), Some("online"));
        assert!(state
            .loop_wiring
            .as_ref()
            .unwrap()
            .spawned
            .lock()
            .unwrap()
            .contains_key(&sid));
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    #[tokio::test]
    async fn internal_presence_partial_write_error_and_failed_compensation_fail_closed() {
        use crate::daemon::services::presence::CheckedRecoveryTestHook;

        // 1. Partial-write failure during runtime activation automatically compensates to offline
        //    with zero Online emission and zero dispatch loop.
        {
            let (_dir, state, store, row, _alive, health) =
                setup_headed_pty_state("s_pres_partial_err", 40, 500).await;
            *health.lock().unwrap() = InputHealth::Healthy;
            let sid = row.session_id.clone();
            let aid = row.agent_id.clone().unwrap();
            let witness = state
                .pty
                .as_ref()
                .unwrap()
                .transport()
                .current_binding(&sid)
                .unwrap();
            let mut ws_rx = state.ws.subscribe();
            state
                .presence
                .set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                    fail_runtime_write: true,
                    ..Default::default()
                }));

            let sd = CancellationToken::new();
            let cancel = CancellationToken::new();
            let (attempt_id, _refundable) =
                state
                    .startup_revive
                    .alloc("boot_pres", &sid.0, &aid, 1, 1, cancel.clone());
            let step = state
                .finalize_published_revive_attempt(
                    "boot_pres",
                    &sid.0,
                    &aid,
                    attempt_id,
                    1,
                    3,
                    None,
                    &row,
                    Some(witness),
                    &sd,
                    cancel,
                )
                .await;
            assert!(
                matches!(step, AttemptStep::Retry(1, "bind_failed", _)),
                "partial activation error must fail closed as bind_failed retry"
            );
            assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 0);
            let session_after = Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                session_after.presence.as_deref(),
                Some("offline"),
                "partial Online write must be compensated back to offline on runtime activation error"
            );
            assert!(!state
                .loop_wiring
                .as_ref()
                .unwrap()
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid));
            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
        }

        // 2. Injected compensation failure after partial Online write + replacement binding:
        //    compensation error is surfaced explicitly (bind_failed, never silently ignored),
        //    ZERO Online status emitted, ZERO dispatch loop, and replacement binding is preserved!
        {
            let (_dir, state, _store, row, _alive, health) =
                setup_headed_pty_state("s_pres_comp_fail", 40, 500).await;
            *health.lock().unwrap() = InputHealth::Healthy;
            let sid = row.session_id.clone();
            let aid = row.agent_id.clone().unwrap();
            let witness = state
                .pty
                .as_ref()
                .unwrap()
                .transport()
                .current_binding(&sid)
                .unwrap();
            let mut ws_rx = state.ws.subscribe();

            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            state
                .presence
                .set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                    after_session_write: Some((entered.clone(), release.clone())),
                    fail_compensation: true,
                    ..Default::default()
                }));

            let sd = CancellationToken::new();
            let cancel = CancellationToken::new();
            let (attempt_id, _refundable) =
                state
                    .startup_revive
                    .alloc("boot_pres", &sid.0, &aid, 1, 1, cancel.clone());
            let f_state = state.clone();
            let f_row = row.clone();
            let f_aid = aid.clone();
            let f_sid = sid.0.clone();
            let f_sd = sd.clone();
            let f_cancel = cancel.clone();
            let task = tokio::spawn(async move {
                f_state
                    .finalize_published_revive_attempt(
                        "boot_pres",
                        &f_sid,
                        &f_aid,
                        attempt_id,
                        1,
                        3,
                        None,
                        &f_row,
                        Some(witness),
                        &f_sd,
                        f_cancel,
                    )
                    .await
            });

            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("must reach after_session_write hook");
            // Replace the PTY binding while held so exact-owner safety is also tested under failed compensation.
            let replacement = Arc::new(ControllablePtyInput {
                alive: Arc::new(AtomicBool::new(true)),
                health: Arc::new(Mutex::new(InputHealth::Healthy)),
            });
            state
                .pty
                .as_ref()
                .unwrap()
                .transport()
                .bind(sid.clone(), replacement);
            release.notify_waiters();

            let step = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("failed compensation must still surface cleanly")
                .unwrap();
            assert!(
                matches!(step, AttemptStep::Retry(1, "bind_failed", _)),
                "failed compensation must surface explicitly as Store/bind_failed (never swallowed)"
            );
            assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 0);
            assert!(!state
                .loop_wiring
                .as_ref()
                .unwrap()
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid));
            assert!(
                state
                    .pty
                    .as_ref()
                    .unwrap()
                    .transport()
                    .current_binding(&sid)
                    .is_some_and(|b| b.is_current_and_alive()),
                "failed compensation under replaced witness must NEVER tear down the replacement binding"
            );
            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
        }
    }

    async fn setup_headed_pty_state_with_gateway(
        sid: &str,
        crash_loop_window_ms: u64,
        attempt_timeout_ms: u64,
    ) -> (
        tempfile::TempDir,
        AppState,
        Arc<nexus_store::Store>,
        SessionRow,
        Arc<AtomicBool>,
        Arc<Mutex<InputHealth>>,
        tokio::sync::broadcast::Receiver<crate::daemon::gateway_stream_socket::GatewayStreamFrame>,
    ) {
        use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;

        let dir = tempfile::tempdir().unwrap();
        let db = DaemonStore::open(dir.path().join("revive_gw.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(db.compatibility_store());

        // Initialize daemon boot readiness and ModelReporting BEFORE seeding the active runtime
        // so startup boot adoption does not stop the unattached test runtime beforehand.
        let cfg = Config {
            revive_on_startup: false,
            revive_crash_loop_window_ms: crash_loop_window_ms,
            revive_attempt_timeout_ms: attempt_timeout_ms,
            ..Config::default()
        };
        let publisher = GatewayStreamPublisher::new(128);
        let frames = publisher.subscribe();
        let state = AppState::wire_pty_with_gateway_stream(store.clone(), &cfg, Some(publisher));
        state.wait_for_runtime_identity_ready().await.unwrap();

        let aid = format!("a_{sid}");
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.clone(),
                project: "proj".into(),
                name: Some(format!("agent-{sid}")),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.clone(),
                harness: "codex".into(),
                transport: Some("pty".into()),
                cwd: Some("/tmp".into()),
                presence: Some("offline".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                kind: "agent".into(),
                name: Some(format!("agent-{sid}")),
                project: "proj".into(),
                client_key: Some(format!("ck_{sid}")),
                agent: Some("codex".into()),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("native_{sid}")),
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&SessionId(sid.into()), &aid)
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&SessionId(sid.into()), Presence::Offline)
            .await
            .unwrap();
        let row = Sessions::new(&store)
            .find_by_session_id(&SessionId(sid.into()))
            .await
            .unwrap()
            .unwrap();

        let alive = Arc::new(AtomicBool::new(true));
        let health = Arc::new(Mutex::new(InputHealth::Healthy));
        let input = Arc::new(ControllablePtyInput {
            alive: alive.clone(),
            health: health.clone(),
        });
        state
            .pty
            .as_ref()
            .expect("pty supervisor")
            .transport()
            .bind(SessionId(sid.into()), input);
        (dir, state, store, row, alive, health, frames)
    }

    fn drain_stopped_runtime_projections(
        frames: &mut tokio::sync::broadcast::Receiver<
            crate::daemon::gateway_stream_socket::GatewayStreamFrame,
        >,
        sid: &SessionId,
    ) -> usize {
        use crate::daemon::gateway_stream_socket::GatewayStreamFrame;
        let mut stopped_count = 0;
        while let Ok(frame) = frames.try_recv() {
            if let GatewayStreamFrame::Projection { event } = frame {
                if event.kind == nexus_contracts::GatewayProjectionKind::RuntimeUpserted
                    && event.payload.get("runtimeId").and_then(|v| v.as_str())
                        == Some(sid.0.as_str())
                    && event.payload.get("active").and_then(|v| v.as_bool()) == Some(false)
                    && event.payload.get("presence").and_then(|v| v.as_str()) == Some("offline")
                    && event
                        .payload
                        .pointer("/modelReport/observerActive")
                        .and_then(|v| v.as_bool())
                        == Some(false)
                {
                    stopped_count += 1;
                }
            }
        }
        stopped_count
    }

    fn configured_model_update(
        root: &str,
        model_id: &str,
    ) -> nexus_contracts::model_report::NativeModelUpdate {
        use nexus_contracts::model_report::*;
        NativeModelUpdate {
            native_session_id: root.into(),
            field: ModelEvidenceField::Configured,
            value: ModelEvidenceValue::Observed(ModelObservation {
                model_id: model_id.into(),
                provider_id: None,
                source: ModelObservationSource::new("codex-appserver-test").unwrap(),
                observed_at: 1_700_000_000_000,
                native_session_id: Some(root.into()),
                native_turn_id: None,
                native_message_id: None,
                native_reported_at: None,
            }),
        }
    }

    #[tokio::test]
    async fn managed_compensation_with_committed_observer_allows_same_runtime_reclaim_and_apply() {
        use crate::daemon::gateway_stream_socket::GatewayStreamFrame;
        use crate::daemon::services::presence::CheckedRecoveryTestHook;
        use nexus_contracts::model_report::{ModelEvidenceSlot, ModelObservationSink};

        let (_dir, state, store, row, _alive, health, mut frames) =
            setup_headed_pty_state_with_gateway("s_mgd_reclaim", 40, 200).await;
        let sid = row.session_id.clone();
        let aid = row.agent_id.clone().unwrap();
        let profile = AppState::codex_revive_model_profile();

        // 1. Commit real native observer A, bind root, activate, and persist an observation.
        let handle_a = state
            .model_reporting
            .reserve_native(nexus_contracts::AgentId(aid.clone()), sid.clone(), &profile)
            .expect("reserve observer A");
        assert!(
            state.model_reporting.commit_claim(&handle_a).await.unwrap(),
            "observer A must commit durable claim"
        );
        assert!(handle_a.bind_native_root("root-a"));
        assert!(state.model_reporting.activate(&handle_a, "root-a"));
        assert!(handle_a.observe(configured_model_update("root-a", "gpt-5.4-before-comp")));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let rt = AgentRuntimes::new(&store)
                    .find_by_runtime_id(&sid.0)
                    .await
                    .unwrap()
                    .unwrap();
                let applied = rt.model_report.as_ref().is_some_and(|r| {
                    r.observer_active
                        && matches!(
                            &r.configured,
                            ModelEvidenceSlot::Observed { observation, .. }
                            if observation.model_id == "gpt-5.4-before-comp"
                        )
                });
                if rt.model_observer_token.is_some() && applied {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("observer A evidence must persist before compensation");
        // Drain pre-compensation projection frames so we observe compensation's own stopped projection.
        while frames.try_recv().is_ok() {}

        let witness_a = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let mut ws_rx = state.ws.subscribe();

        // 2. Hold recovery after partial session Online write, lose readiness, trigger managed compensation.
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        state
            .presence
            .set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                after_session_write: Some((entered.clone(), release.clone())),
                ..Default::default()
            }));

        let sd = CancellationToken::new();
        let cancel_a = CancellationToken::new();
        let (attempt_a, _ref_a) =
            state
                .startup_revive
                .alloc("boot_mgd", &sid.0, &aid, 1, 1, cancel_a.clone());
        let f_state = state.clone();
        let f_row = row.clone();
        let f_aid = aid.clone();
        let f_sid = sid.0.clone();
        let f_sd = sd.clone();
        let f_cancel = cancel_a.clone();
        let task_a = tokio::spawn(async move {
            f_state
                .finalize_published_revive_attempt(
                    "boot_mgd",
                    &f_sid,
                    &f_aid,
                    attempt_a,
                    1,
                    3,
                    None,
                    &f_row,
                    Some(witness_a),
                    &f_sd,
                    f_cancel,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("must reach after_session_write hook");
        *health.lock().unwrap() =
            InputHealth::Unresponsive("readiness lost with committed observer A".into());
        tokio::time::sleep(Duration::from_millis(220)).await;
        release.notify_waiters();

        let step_a = tokio::time::timeout(Duration::from_secs(2), task_a)
            .await
            .expect("managed compensation must complete")
            .unwrap();
        assert!(matches!(
            step_a,
            AttemptStep::Retry(1, "readiness_timeout", _)
        ));
        assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 0);
        assert!(!state
            .loop_wiring
            .as_ref()
            .unwrap()
            .spawned
            .lock()
            .unwrap()
            .contains_key(&sid));

        let rt_after_comp = AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap();
        assert!(!rt_after_comp.active);
        assert_eq!(rt_after_comp.presence.as_deref(), Some("offline"));
        assert!(
            rt_after_comp.model_observer_token.is_none(),
            "managed compensation must invalidate durable observer token to NULL"
        );
        assert!(
            drain_stopped_runtime_projections(&mut frames, &sid) >= 1,
            "managed compensation must publish canonical stopped runtime projection"
        );
        assert!(
            !handle_a.observe(configured_model_update(
                "root-a",
                "gpt-5.4-stale-after-comp"
            )),
            "managed compensation must close old observer A"
        );

        // 3. Settle/drop old observer A, then retry the SAME runtime with fresh observer B.
        drop(handle_a);
        tokio::time::sleep(Duration::from_millis(30)).await;

        state.presence.set_checked_recovery_hook_for_test(None);
        let handle_b = state
            .model_reporting
            .reserve_native(nexus_contracts::AgentId(aid.clone()), sid.clone(), &profile)
            .expect("reserve replacement observer B on same runtime");
        assert!(
            state
                .model_reporting
                .commit_claim(&handle_b)
                .await
                .unwrap(),
            "same-runtime observer B claim MUST succeed after managed compensation cleared lane.confirmed"
        );

        let alive_b = Arc::new(AtomicBool::new(true));
        let health_b = Arc::new(Mutex::new(InputHealth::Healthy));
        state.pty.as_ref().unwrap().transport().bind(
            sid.clone(),
            Arc::new(ControllablePtyInput {
                alive: alive_b,
                health: health_b,
            }),
        );
        let witness_b = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let cancel_b = CancellationToken::new();
        let (attempt_b, _ref_b) =
            state
                .startup_revive
                .alloc("boot_mgd", &sid.0, &aid, 2, 2, cancel_b.clone());
        let step_b = state
            .finalize_published_revive_attempt(
                "boot_mgd",
                &sid.0,
                &aid,
                attempt_b,
                2,
                3,
                None,
                &row,
                Some(witness_b),
                &sd,
                cancel_b,
            )
            .await;
        assert!(matches!(step_b, AttemptStep::Done));
        assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 1);

        // Activate observer B and prove new evidence applies & projects on the reclaimed runtime.
        assert!(handle_b.bind_native_root("root-b"));
        assert!(state.model_reporting.activate(&handle_b, "root-b"));
        assert!(handle_b.observe(configured_model_update("root-b", "gpt-5.4-reclaimed")));

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                    if event.kind == nexus_contracts::GatewayProjectionKind::RuntimeUpserted
                        && event.payload.get("runtimeId").and_then(|v| v.as_str())
                            == Some(sid.0.as_str())
                        && event.payload.pointer("/modelReport/observerActive")
                            == Some(&serde_json::json!(true))
                        && event
                            .payload
                            .pointer("/modelReport/configured/observation/modelId")
                            == Some(&serde_json::json!("gpt-5.4-reclaimed"))
                    {
                        break;
                    }
                }
            }
        })
        .await
        .expect("reclaimed observer B must project observerActive=true and new model evidence");

        let rt_reclaimed = AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap();
        assert!(rt_reclaimed.active);
        assert!(rt_reclaimed.model_observer_token.is_some());
        assert!(matches!(
            rt_reclaimed.model_report.as_ref().map(|r| &r.configured),
            Some(ModelEvidenceSlot::Observed { observation, .. })
            if observation.model_id == "gpt-5.4-reclaimed"
        ));

        drop(handle_b);
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn managed_compensation_serializes_with_held_old_observer_lane_apply_cleanup() {
        use crate::daemon::services::presence::CheckedRecoveryTestHook;
        use nexus_contracts::model_report::{ModelEvidenceSlot, ModelObservationSink};

        let (_dir, state, store, row, _alive, health, mut frames) =
            setup_headed_pty_state_with_gateway("s_mgd_lane_order", 40, 200).await;
        let sid = row.session_id.clone();
        let aid = row.agent_id.clone().unwrap();
        let profile = AppState::codex_revive_model_profile();

        let handle_a = state
            .model_reporting
            .reserve_native(nexus_contracts::AgentId(aid.clone()), sid.clone(), &profile)
            .expect("reserve observer A");
        assert!(state.model_reporting.commit_claim(&handle_a).await.unwrap());
        assert!(handle_a.bind_native_root("root-order-a"));
        assert!(state.model_reporting.activate(&handle_a, "root-order-a"));

        // Wait for observer A's activation snapshot to commit and release the lane before holding it.
        let tok_a = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let rt = AgentRuntimes::new(&store)
                    .find_by_runtime_id(&sid.0)
                    .await
                    .unwrap()
                    .unwrap();
                if let Some(tok) = rt.model_observer_token {
                    if rt.model_report.as_ref().is_some_and(|r| r.observer_active) {
                        break tok;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("observer A activation must persist before holding lane");
        while frames.try_recv().is_ok() {}

        // Hold the runtime's model-observer lane (simulating in-flight old-observer apply/cleanup).
        let release_lane = state
            .model_reporting
            .hold_runtime_lane_for_test(&sid)
            .await
            .expect("runtime slot must exist");

        let witness_a = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let mut ws_rx = state.ws.subscribe();

        let entered = Arc::new(tokio::sync::Notify::new());
        let release_hook = Arc::new(tokio::sync::Notify::new());
        state
            .presence
            .set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                after_session_write: Some((entered.clone(), release_hook.clone())),
                ..Default::default()
            }));

        let sd = CancellationToken::new();
        let cancel_a = CancellationToken::new();
        let (attempt_a, _ref_a) =
            state
                .startup_revive
                .alloc("boot_order", &sid.0, &aid, 1, 1, cancel_a.clone());
        let f_state = state.clone();
        let f_row = row.clone();
        let f_aid = aid.clone();
        let f_sid = sid.0.clone();
        let f_sd = sd.clone();
        let f_cancel = cancel_a.clone();
        let task_a = tokio::spawn(async move {
            f_state
                .finalize_published_revive_attempt(
                    "boot_order",
                    &f_sid,
                    &f_aid,
                    attempt_a,
                    1,
                    3,
                    None,
                    &f_row,
                    Some(witness_a),
                    &f_sd,
                    f_cancel,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("must reach after_session_write hook");
        *health.lock().unwrap() =
            InputHealth::Unresponsive("readiness lost while old observer lane is held".into());
        tokio::time::sleep(Duration::from_millis(220)).await;
        release_hook.notify_waiters();

        // Managed compensation closes observer A synchronously on admission, then waits for
        // the held old-observer lane BEFORE stopping the durable runtime row.
        tokio::time::timeout(Duration::from_secs(2), async {
            while state.model_reporting.has_live_observer(&sid) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("managed compensation must close observer A immediately on admission");
        assert!(
            !handle_a.observe(configured_model_update("root-order-a", "gpt-5.4-blocked")),
            "closed observer A must reject new observations while lane is held"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(
            !task_a.is_finished(),
            "managed compensation MUST serialize behind the held old-observer lane"
        );
        let rt_while_held = AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            rt_while_held.model_observer_token.as_deref(),
            Some(tok_a.as_str()),
            "durable runtime stop MUST NOT bypass the held old-observer lane"
        );

        // Release the held lane; managed compensation completes stop, resets lane.confirmed,
        // and emits canonical stopped projection.
        let _ = release_lane.send(());
        let step_a = tokio::time::timeout(Duration::from_secs(2), task_a)
            .await
            .expect("managed compensation must complete once lane releases")
            .unwrap();
        assert!(matches!(
            step_a,
            AttemptStep::Retry(1, "readiness_timeout", _)
        ));
        assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 0);
        assert!(drain_stopped_runtime_projections(&mut frames, &sid) >= 1);

        let rt_after = AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap();
        assert!(!rt_after.active);
        assert!(rt_after.model_observer_token.is_none());

        // Dropping old observer A after lane-serialized stop must settle cleanly and allow B.
        drop(handle_a);
        tokio::time::sleep(Duration::from_millis(30)).await;
        state.presence.set_checked_recovery_hook_for_test(None);

        let handle_b = state
            .model_reporting
            .reserve_native(nexus_contracts::AgentId(aid.clone()), sid.clone(), &profile)
            .expect("reserve observer B after serialized stop");
        assert!(state.model_reporting.commit_claim(&handle_b).await.unwrap());

        let alive_b = Arc::new(AtomicBool::new(true));
        let health_b = Arc::new(Mutex::new(InputHealth::Healthy));
        state.pty.as_ref().unwrap().transport().bind(
            sid.clone(),
            Arc::new(ControllablePtyInput {
                alive: alive_b,
                health: health_b,
            }),
        );
        let witness_b = state
            .pty
            .as_ref()
            .unwrap()
            .transport()
            .current_binding(&sid)
            .unwrap();
        let cancel_b = CancellationToken::new();
        let (attempt_b, _ref_b) =
            state
                .startup_revive
                .alloc("boot_order", &sid.0, &aid, 2, 2, cancel_b.clone());
        let step_b = state
            .finalize_published_revive_attempt(
                "boot_order",
                &sid.0,
                &aid,
                attempt_b,
                2,
                3,
                None,
                &row,
                Some(witness_b),
                &sd,
                cancel_b,
            )
            .await;
        assert!(matches!(step_b, AttemptStep::Done));
        assert!(handle_b.bind_native_root("root-order-b"));
        assert!(state.model_reporting.activate(&handle_b, "root-order-b"));
        assert!(handle_b.observe(configured_model_update(
            "root-order-b",
            "gpt-5.4-after-lane"
        )));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let rt = AgentRuntimes::new(&store)
                    .find_by_runtime_id(&sid.0)
                    .await
                    .unwrap()
                    .unwrap();
                if matches!(
                    rt.model_report.as_ref().map(|r| &r.configured),
                    Some(ModelEvidenceSlot::Observed { observation, .. })
                    if observation.model_id == "gpt-5.4-after-lane"
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("observer B must apply evidence after serialized lane compensation");

        drop(handle_b);
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn unmanaged_presence_writer_compensation_reverts_offline_without_emitting_online() {
        use crate::daemon::services::presence::{
            CheckedOnlineRecoveryError, CheckedRecoveryTestHook, PresenceWriter, TransportRegistry,
        };
        use crate::daemon::services::ws_sink::WsSink;

        let dir = tempfile::tempdir().unwrap();
        let db = DaemonStore::open(dir.path().join("unmanaged.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(db.compatibility_store());
        let sid = SessionId("s_unmanaged_comp".into());
        let aid = "a_unmanaged_comp".to_string();
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.clone(),
                project: "proj".into(),
                name: Some("agent-unmanaged".into()),
                default_harness: Some("antigravity".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: aid.clone(),
                harness: "antigravity".into(),
                transport: Some("pty".into()),
                cwd: Some("/tmp".into()),
                presence: Some("offline".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                kind: "agent".into(),
                name: Some("agent-unmanaged".into()),
                project: "proj".into(),
                client_key: Some("ck_unmanaged".into()),
                agent: Some("antigravity".into()),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some("native_unmanaged".into()),
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, &aid)
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&sid, Presence::Offline)
            .await
            .unwrap();

        let ws = Arc::new(WsSink::new(64, Some(store.clone())));
        let mut ws_rx = ws.subscribe();
        let writer = PresenceWriter::new(store.clone(), ws, TransportRegistry::new());

        // Part A: Unmanaged compensation reverts partial Online write to offline with zero Online emitted.
        {
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            writer.set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                after_session_write: Some((entered.clone(), release.clone())),
                ..Default::default()
            }));
            let alive = Arc::new(AtomicBool::new(true));
            let w_clone = writer.clone();
            let sid_clone = sid.clone();
            let alive_clone = alive.clone();
            let store1 = store.clone();
            let task = tokio::spawn(async move {
                let guard = Arc::new(store1.lock_presence_transition().await);
                w_clone
                    .recover_online_checked_under_transition(&sid_clone, &guard, &|| {
                        if alive_clone.load(Ordering::SeqCst) {
                            Ok(())
                        } else {
                            Err("witness_lost")
                        }
                    })
                    .await
            });
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("must reach after_session_write hook");
            alive.store(false, Ordering::SeqCst);
            release.notify_waiters();
            let res = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                res,
                Err(CheckedOnlineRecoveryError::WitnessLost("witness_lost"))
            ));
            assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 0);
            let sess = Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(sess.presence.as_deref(), Some("offline"));
            let rt = AgentRuntimes::new(&store)
                .find_by_runtime_id(&sid.0)
                .await
                .unwrap()
                .unwrap();
            assert!(!rt.active);
            assert_eq!(rt.presence.as_deref(), Some("offline"));
        }

        // Part B: Unmanaged failed compensation surfaces Store error explicitly with zero Online emitted.
        {
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            writer.set_checked_recovery_hook_for_test(Some(CheckedRecoveryTestHook {
                after_session_write: Some((entered.clone(), release.clone())),
                fail_compensation: true,
                ..Default::default()
            }));
            let alive = Arc::new(AtomicBool::new(true));
            let w_clone = writer.clone();
            let sid_clone = sid.clone();
            let alive_clone = alive.clone();
            let store2 = store.clone();
            let task = tokio::spawn(async move {
                let guard = Arc::new(store2.lock_presence_transition().await);
                w_clone
                    .recover_online_checked_under_transition(&sid_clone, &guard, &|| {
                        if alive_clone.load(Ordering::SeqCst) {
                            Ok(())
                        } else {
                            Err("witness_lost")
                        }
                    })
                    .await
            });
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("must reach after_session_write hook");
            alive.store(false, Ordering::SeqCst);
            release.notify_waiters();
            let res = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(res, Err(CheckedOnlineRecoveryError::Store(_))),
                "unmanaged failed compensation must surface explicit Store error"
            );
            assert_eq!(drain_online_status_events(&mut ws_rx, &sid), 0);
        }
    }

    #[tokio::test]
    async fn deferred_claude_cold_revive_attaches_model_observer_and_accepts_prompt_on_online(
    ) {
        let (dir, state, store, mut row, _alive, health) =
            setup_headed_pty_state("s_t1130_claude_cold", 80, 2_000).await;
        let sid = row.session_id.clone();
        row.agent = Some("claude".into());
        let sup = state.pty.as_ref().unwrap().clone();

        // Seed hermetic Claude bridge paths + pre-respawn hooks.jsonl + transcript.
        let bridge_dir = dir.path().join("claude-bridge");
        std::fs::create_dir_all(&bridge_dir).unwrap();
        let hooks_path = bridge_dir.join("hooks.jsonl");
        let transcript_path = dir.path().join("native-claude.jsonl");
        std::fs::write(&transcript_path, "").unwrap();
        let seed_id = "claude-t1130-seed";
        let old_hook = serde_json::json!({
            "event": "SessionStart",
            "at": 1796690000000_u64,
            "payload": {
                "session_id": seed_id,
                "transcript_path": transcript_path.to_string_lossy(),
                "source": "startup"
            }
        });
        std::fs::write(&hooks_path, format!("{old_hook}\n")).unwrap();
        nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch(nexus_harness_claude::storage::ClaudeRuntimeLaunch {
                runtime_id: sid.clone(),
                bridge_dir: bridge_dir.clone(),
                claude_session_id: Some(seed_id.into()),
                launch_cwd: dir.path().to_path_buf(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();

        // Register a cold-resume ClaudeTurnCompletion before deferred machinery attaches.
        let owner = Arc::new(
            crate::daemon::claude_native_forwarder::ClaudeTurnCompletion::for_resume(
                Some(seed_id.into()),
                Some(hooks_path.clone()),
            ),
        );
        sup.insert_claude_turn_completion_for_test(sid.clone(), owner.clone());

        // Step 1: Deferred cold-boot attachment while runtime.active == false.
        state
            .attach_pty_session_machinery_with_online_mode(
                &sup,
                &sid,
                &row.project,
                row.agent.as_deref(),
                row.paused,
                true,
            )
            .await
            .unwrap();

        let rev_before = owner.observe_turn().stamp.map(|s| s.revision).unwrap_or(0);
        // Step 2: During the deferred readiness window, Claude emits its only cold-resume
        // SessionStart and the forwarder advances past it while runtime is still offline/inactive.
        {
            use std::io::Write;
            let fresh_hook = serde_json::json!({
                "event": "SessionStart",
                "at": 1796695280838_u64,
                "payload": {
                    "session_id": seed_id,
                    "transcript_path": transcript_path.to_string_lossy(),
                    "source": "resume"
                }
            });
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&hooks_path)
                .unwrap();
            writeln!(file, "{fresh_hook}").unwrap();
        }
        // Wait for the running forwarder to observe the fresh SessionStart (advancing offset).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut saw_hook = false;
        while tokio::time::Instant::now() < deadline {
            if owner
                .observe_turn()
                .stamp
                .is_some_and(|s| s.revision > rev_before)
            {
                saw_hook = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            saw_hook,
            "forwarder must observe SessionStart during the deferred readiness window"
        );

        // Step 3: Screen becomes Healthy and startup_revive promotes runtime Online.
        *health.lock().unwrap() = InputHealth::Healthy;
        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) = state.startup_revive.alloc(
            "boot_t1130",
            &sid.0,
            row.agent_id.as_deref().unwrap_or(""),
            1,
            1,
            cancel.clone(),
        );
        let witness = sup.transport().current_binding(&sid).expect("pty witness");
        state
            .activate_revived_pty_online_checked(&sid, &row.project, row.paused, &witness, &|| {
                !sd.is_cancelled()
                    && !cancel.is_cancelled()
                    && state.startup_revive.is_owner(&sid.0, attempt_id)
            })
            .await
            .unwrap();

        // Step 4: Model observer must be live immediately and prompt readiness wait must succeed
        // immediately (not poisoned to "canceled" and not hanging 30s on "readiness timed out").
        assert!(
            state.model_reporting.has_live_observer(&sid),
            "T-1130: cold-revived Claude runtime must have a live model observer immediately after Online activation"
        );
        owner
            .wait_for_model_source_with_setup_probe(Duration::from_secs(1), || None)
            .await
            .expect("T-1130: cold-revived Claude prompt readiness wait must succeed immediately");

        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }

    struct CountingPtyInput {
        alive: Arc<AtomicBool>,
        health: Arc<Mutex<InputHealth>>,
        prompt_ready: Arc<AtomicBool>,
        sends: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl HarnessInput for CountingPtyInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            self.sends.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }

        fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
            nexus_pty::TurnCompletionEvidence::Terminal
        }

        fn uses_native_plugin_bridge(&self) -> bool {
            true
        }

        fn check_input_health(&self) -> InputHealth {
            self.health.lock().unwrap().clone()
        }

        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            if self.prompt_ready.load(Ordering::SeqCst) {
                nexus_pty::PromptReadiness::Ready
            } else {
                nexus_pty::PromptReadiness::NotReady("prompt_initializing".into())
            }
        }
    }

    #[tokio::test]
    async fn explicit_resume_mid_pty_watch_preserves_deferred_activator_and_delivers_once() {
        let (_dir, state, store, row, alive, health) =
            setup_headed_pty_state("s_mid_watch_resume", 50, 2_000).await;
        *health.lock().unwrap() = InputHealth::Healthy;
        let sid = row.session_id.clone();
        let aid = row.agent_id.clone().unwrap();
        let sup = state.pty.as_ref().unwrap().clone();

        let prompt_ready = Arc::new(AtomicBool::new(false));
        let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        sup.transport().bind(
            sid.clone(),
            Arc::new(CountingPtyInput {
                alive,
                health: health.clone(),
                prompt_ready: prompt_ready.clone(),
                sends: sends.clone(),
            }),
        );

        let ts = now();
        DaemonState::new(&store)
            .set_boot_epoch("boot_mid_watch", ts)
            .await
            .unwrap();
        DaemonState::new(&store)
            .update_startup_revive_state("seed_mid_watch", ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_mid_watch".into(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: sid.0.clone(),
                        agent_id: aid.clone(),
                        session_id: sid.0.clone(),
                        harness: "other".into(),
                        transport: "pty".into(),
                        state: CState::InProgress,
                        attempts: 1,
                        notice_status: NStatus::None,
                        reason_code: None,
                        supervision: Some(HarnessSupervision {
                            desired: HarnessDesiredState::Running,
                            generation: 1,
                            report: nexus_contracts::RuntimeSupervisionReport {
                                revision: 1,
                                state: Health::Watching,
                                restart_attempts: 1,
                                attempt_limit: 3,
                                reason: None,
                                next_retry_at_ms: None,
                                updated_at_ms: ts,
                            },
                        }),
                    }],
                });
            })
            .await
            .unwrap();

        state
            .attach_pty_session_machinery_with_online_mode(
                &sup,
                &sid,
                &row.project,
                row.agent.as_deref(),
                row.paused,
                true,
            )
            .await
            .unwrap();

        let entered_gate = Arc::new(tokio::sync::Notify::new());
        let release_gate = Arc::new(tokio::sync::Notify::new());
        *state
            .startup_revive
            .post_publish_watch_gate_for_test
            .lock()
            .unwrap() = Some((entered_gate.clone(), release_gate.clone()));

        let witness = sup.transport().current_binding(&sid).expect("pty witness");
        let sd = CancellationToken::new();
        let cancel = CancellationToken::new();
        let (attempt_id, _refundable) =
            state
                .startup_revive
                .alloc("boot_mid_watch", &sid.0, &aid, 1, 1, cancel.clone());

        // Hold spawn like run_one_revive_attempt does before publication completes, queue an
        // explicit resume waiter, then register the watch guard BEFORE dropping spawn.
        let key = LifecycleKey::for_runtime(Some(&aid), &sid);
        let held_spawn = state
            .runtime_revive_gate
            .acquire_spawn(&key, &sd)
            .await
            .expect("hold spawn");
        let r_state = state.clone();
        let r_row = row.clone();
        let queued_resume = tokio::spawn(async move {
            r_state
                .ensure_live_row_with_authority(
                    r_row,
                    super::super::revive_headed::EnsureAuthority::ExplicitOperatorResume,
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !queued_resume.is_finished(),
            "explicit resume waiter must queue behind held spawn lock"
        );

        let watch_guard = state
            .startup_revive
            .begin_post_publish_watch(&sid.0, attempt_id);
        let f_state = state.clone();
        let f_row = row.clone();
        let f_aid = aid.clone();
        let f_sid = sid.0.clone();
        let f_sd = sd.clone();
        let f_cancel = cancel.clone();
        let finalizer = tokio::spawn(async move {
            f_state
                .finalize_published_revive_attempt_with_watch(
                    "boot_mid_watch",
                    &f_sid,
                    &f_aid,
                    attempt_id,
                    1,
                    3,
                    None,
                    &f_row,
                    Some(witness),
                    &f_sd,
                    f_cancel,
                    watch_guard,
                )
                .await
        });
        // Release spawn right after registering the watch guard (exact handoff order).
        drop(held_spawn);

        // Queue one DM while the PTY is Healthy for input health but prompt is NotReady.
        let msg_id = nexus_contracts::MessageId("m_mid_watch_once_1".into());
        nexus_store::repos::Messages::new(&store)
            .insert(&nexus_contracts::Message {
                id: msg_id.clone(),
                project: nexus_contracts::ProjectId(row.project.clone()),
                from: "operator".into(),
                scope: nexus_contracts::Scope::Dm,
                thread: None,
                topic: None,
                body: "mid-watch delivery".into(),
                summary: Some("once".into()),
                provenance: nexus_contracts::Provenance {
                    from: "operator".into(),
                    kind: nexus_contracts::Kind::Human,
                    locality: nexus_contracts::Locality::Local,
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                created_at: ts,
                auto_reply: false,
                relay: None,
            })
            .await
            .unwrap();
        nexus_store::repos::Inbox::new(&store)
            .enqueue(&msg_id, &sid)
            .await
            .unwrap();

        // Queued public explicit resume must unblock cleanly, report NotReady (without tearing
        // down Healthy input), preserve the deferred PTY activator, and NOT mark Adopted.
        let resume_res = tokio::time::timeout(Duration::from_secs(2), queued_resume)
            .await
            .expect("queued explicit resume must unblock promptly after spawn drop")
            .unwrap();
        assert!(
            resume_res.is_err(),
            "public resume must return NotReady when prompt readiness is NotReady: {resume_res:?}"
        );
        tokio::time::timeout(Duration::from_secs(2), entered_gate.notified())
            .await
            .expect("preserved deferred activator must reach deterministic watch gate");
        assert!(
            state.startup_revive.is_owner(&sid.0, attempt_id),
            "queued explicit resume mid-watch must preserve the deferred PTY activator"
        );
        let mid_cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid.0)
            .unwrap();
        assert_eq!(
            mid_cand.state,
            CState::InProgress,
            "queued explicit resume mid-watch must not mark candidate Adopted before prompt readiness"
        );
        assert!(
            !state
                .loop_wiring
                .as_ref()
                .expect("loop_wiring")
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid),
            "dispatch loop must not spawn while deferred PTY activation is still waiting"
        );

        // Once the prompt becomes Ready and the deterministic gate releases, the preserved
        // activator finishes, clears the watch guard, spawns one loop, marks Respawned, and
        // delivers the queued DM exactly once.
        prompt_ready.store(true, Ordering::SeqCst);
        release_gate.notify_one();
        let step = tokio::time::timeout(Duration::from_secs(4), finalizer)
            .await
            .expect("preserved activator must finish once gate releases")
            .unwrap();
        assert!(matches!(step, AttemptStep::Done));
        assert!(
            !state.startup_revive.has_active_post_publish_watch(&sid.0),
            "post-publish watch flag must clear when finalizer completes"
        );
        let final_cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid.0)
            .unwrap();
        assert_eq!(final_cand.state, CState::Respawned);
        let session_after = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(session_after.presence.as_deref(), Some("online" | "busy")),
            "expected live presence after deferred activation, got {:?}",
            session_after.presence
        );
        assert!(
            state
                .loop_wiring
                .as_ref()
                .expect("loop_wiring")
                .spawned
                .lock()
                .unwrap()
                .contains_key(&sid),
            "preserved activator must spawn dispatch loop once Ready"
        );
        let send_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while sends.load(Ordering::SeqCst) < 1 {
            assert!(
                tokio::time::Instant::now() < send_deadline,
                "queued DM was not delivered after deferred activation"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            sends.load(Ordering::SeqCst),
            1,
            "queued DM must be delivered exactly once"
        );

        // After the watch finishes, a later explicit operator resume performs the normal reset
        // (clearing an operator_stop supervision reason).
        let stop_lease = state
            .runtime_revive_gate
            .acquire_for_runtime(Some(&aid), &sid)
            .await;
        state
            .record_operator_stop_under_lease(Some(&stop_lease), &sid.0, Some(&aid))
            .await
            .unwrap();
        drop(stop_lease);
        state
            .ensure_live_row_with_authority(
                row.clone(),
                super::super::revive_headed::EnsureAuthority::ExplicitOperatorResume,
            )
            .await
            .expect("post-watch explicit resume succeeds");
        let reset_cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid.0)
            .unwrap();
        assert_eq!(
            reset_cand.supervision.as_ref().and_then(|s| s.report.reason),
            None,
            "later explicit resume after watch completion must clear operator_stop normally"
        );

        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
    }
}

#[cfg(test)]
mod supervision_backoff_tests {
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

    /// Repro 1 (idle `kestrel` at 2026-12-07 01:15:39):
    /// A runtime that is ALREADY LIVE (`RevivePlan::AlreadyLive`) with stale `attempts = 4 >= 3`
    /// must adopt immediately into `Adopted` / `Watching` instead of tripping
    /// `max_attempts_exceeded` + `Backoff` + `not_responding`.
    #[tokio::test]
    async fn already_live_runtime_with_stale_attempts_adopts_without_backoff() {
        let path = unique_split_path("already-live-stale");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_t1096_live", "s_t1096_live");
        seed_live_acp(&store, aid, "kestrel-idle", sid).await;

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
                "kestrel-idle",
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

        wait_for(Duration::from_secs(2), || async {
            !state
                .startup_revive
                .inner
                .lock()
                .unwrap()
                .workers
                .contains(sid)
        })
        .await;
        DaemonState::new(&store)
            .mutate_startup_revive_checked_tx("capped_live_adoption", now(), |plan, _| {
                let c = plan
                    .as_mut()
                    .unwrap()
                    .candidates
                    .iter_mut()
                    .find(|c| c.runtime_id == sid)
                    .unwrap();
                c.state = CState::Failed;
                c.supervision_transition(
                    Health::Backoff,
                    Some(nexus_contracts::RuntimeSupervisionReason::RetryLimit),
                    3,
                    now(),
                    Some(now() + 60_000),
                )?;
                Ok(())
            })
            .await
            .unwrap();
        state
            .startup_revive
            .supervision_started
            .store(false, Ordering::SeqCst);
        state.start_startup_revive_coordinator().await;
        wait_for(Duration::from_secs(2), || async {
            state
                .load_cand("boot_t1096_live", sid)
                .await
                .is_some_and(|c| c.state == CState::Adopted)
        })
        .await;
        let adopted = state.load_cand("boot_t1096_live", sid).await.unwrap();
        assert_eq!(
            adopted.attempts, 4,
            "a capped live-owner adoption cannot refill the budget"
        );
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            1,
            "adoption-only boot must not spawn a process"
        );

        state.shutdown_startup_revive_coordinator().await;
        drop(state);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
    }

    /// Repro 2 (`PA` / `prism` ratcheting `0 -> 1 -> 2 -> 3` across clean daemon restarts):
    /// When `run_attempt` claims an attempt (`c.attempts += 1`) before Phase 2 and the runtime
    /// resolves as `Adopted` (`EnsureOutcome::Adopted` / `BindLoss::AlreadyLive`), the
    /// speculative `+1` attempt must be refunded so clean daemon restarts never accumulate
    /// phantom failure counts.
    #[tokio::test]
    async fn post_claim_adoption_refunds_speculative_attempt_count() {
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
    async fn post_claim_adoption_preserves_prior_real_failures() {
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

    /// T-636 verdict: observed adoption is native liveness, never authority to refill an
    /// optional policy budget. Prior real failures remain charged across a later reboot.
    #[tokio::test]
    async fn observed_stable_adoption_preserves_budget_and_reboot_cap() {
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
        let state1 =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe1.clone()));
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

        tokio::time::sleep(Duration::from_millis(750)).await;
        let retained = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == sid)
            .unwrap();
        assert_eq!(retained.state, CState::Adopted);
        assert_eq!(retained.attempts, 4);
        assert_eq!(
            retained
                .supervision
                .as_ref()
                .unwrap()
                .report
                .restart_attempts,
            4
        );
        assert_eq!(
            probe1.spawns.load(Ordering::SeqCst),
            1,
            "observed adoption must not spawn any process or refill a budget"
        );

        state1.shutdown_startup_revive_coordinator().await;
        drop(state1);

        // A new boot has no live process; the retained four failures still exceed its cap.
        DaemonState::new(&store)
            .set_boot_epoch("boot_t1096_obs_2", now())
            .await
            .unwrap();
        let probe2 = ProbeState::default();
        let state2 =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe2.clone()));
        state2.wait_for_runtime_identity_ready().await.unwrap();
        wait_for(Duration::from_secs(4), || async {
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .ok()
                .flatten()
                .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                .is_some_and(|c| c.state == CState::Failed)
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
        assert_eq!(after_reboot.state, CState::Failed);
        assert_eq!(after_reboot.attempts, 4);
        assert_eq!(probe2.spawns.load(Ordering::SeqCst), 0);

        state2.shutdown_startup_revive_coordinator().await;
        drop(state2);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
    }

    /// R1 negative control (fresh adopt -> immediate shutdown before crash_loop_window_ms):
    /// Shutting down before the monotonic watch completes must leave prior failures intact on disk.
    #[tokio::test]
    async fn fresh_adopt_immediate_shutdown_preserves_prior_failures() {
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

    #[tokio::test]
    async fn clear_operator_stop_projects_cleared_supervision_to_gateway() {
        use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
        use nexus_contracts::agents::{
            RuntimeSupervisionReason as Reason, RuntimeSupervisionReport,
            RuntimeSupervisionState as Health,
        };
        use nexus_contracts::GatewayProjectionKind;
        use nexus_store::repos::{
            DaemonState, HarnessDesiredState, HarnessSupervision, StartupReviveCandidate,
            StartupReviveCandidateState as CState, StartupReviveNoticeStatus, StartupReviveState,
        };

        let dir = tempfile::tempdir().unwrap();
        let db = DaemonStore::open(dir.path().join("t1651_clear_sup.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(db.compatibility_store());
        let publisher = GatewayStreamPublisher::new(128);
        let mut frames = publisher.subscribe();
        let cfg = Config {
            revive_on_startup: false,
            ..Config::default()
        };
        let state = AppState::wire_pty_with_gateway_stream(store.clone(), &cfg, Some(publisher));
        state.wait_for_runtime_identity_ready().await.unwrap();

        let aid = "a_s_timber_rebind";
        let live_rid = "s_live_acp_t1651";
        let old_rid = "s_old_legacy_t1651";
        let ts = now();
        DaemonState::new(&store)
            .update_startup_revive_state("seed_t1651", ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_t1651".into(),
                    candidates: vec![
                        StartupReviveCandidate {
                            runtime_id: live_rid.into(),
                            agent_id: aid.into(),
                            session_id: live_rid.into(),
                            harness: "codex".into(),
                            transport: "acp".into(),
                            state: CState::Adopted,
                            attempts: 2,
                            notice_status: StartupReviveNoticeStatus::None,
                            reason_code: None,
                            supervision: Some(HarnessSupervision {
                                desired: HarnessDesiredState::Running,
                                generation: 1,
                                report: RuntimeSupervisionReport {
                                    revision: 66,
                                    state: Health::Watching,
                                    restart_attempts: 2,
                                    attempt_limit: 3,
                                    reason: None,
                                    next_retry_at_ms: None,
                                    updated_at_ms: ts,
                                },
                            }),
                        },
                        StartupReviveCandidate {
                            runtime_id: old_rid.into(),
                            agent_id: aid.into(),
                            session_id: old_rid.into(),
                            harness: "codex".into(),
                            transport: "codex-appserver".into(),
                            state: CState::Skipped,
                            attempts: 0,
                            notice_status: StartupReviveNoticeStatus::None,
                            reason_code: Some("replaced".into()),
                            supervision: Some(HarnessSupervision {
                                desired: HarnessDesiredState::Running,
                                generation: 1,
                                report: RuntimeSupervisionReport {
                                    revision: 10,
                                    state: Health::Watching,
                                    restart_attempts: 0,
                                    attempt_limit: 3,
                                    reason: None,
                                    next_retry_at_ms: None,
                                    updated_at_ms: ts,
                                },
                            }),
                        },
                    ],
                });
            })
            .await
            .unwrap();

        let lease = state
            .runtime_revive_gate
            .acquire_for_runtime(Some(aid), &SessionId(live_rid.into()))
            .await;
        state
            .record_operator_stop_under_lease(Some(&lease), live_rid, Some(aid))
            .await
            .unwrap();

        // Drain the operator_stop projection frames.
        let mut saw_operator_stop = false;
        while let Ok(frame) = frames.try_recv() {
            if let GatewayStreamFrame::Projection { event } = frame {
                if event.kind == GatewayProjectionKind::RuntimeSupervisionChanged
                    && event.payload.get("runtimeId").and_then(|v| v.as_str()) == Some(live_rid)
                {
                    let report: RuntimeSupervisionReport = serde_json::from_value(
                        event.payload.get("supervisionReport").cloned().unwrap(),
                    )
                    .unwrap();
                    assert_eq!(report.revision, 67);
                    assert_eq!(report.state, Health::Disabled);
                    assert_eq!(report.reason, Some(Reason::OperatorStop));
                    saw_operator_stop = true;
                }
            }
        }
        assert!(saw_operator_stop, "expected operator_stop projection frame");

        // Now clear operator stop under lease -> must advance revision, clear OperatorStop
        // without resetting attempts, and project the cleared supervision report to Gateway.
        state
            .clear_operator_stop_under_lease(&lease, live_rid, Some(aid))
            .await
            .unwrap();

        let mut cleared_live: Option<RuntimeSupervisionReport> = None;
        let mut cleared_old: Option<RuntimeSupervisionReport> = None;
        while let Ok(frame) = frames.try_recv() {
            if let GatewayStreamFrame::Projection { event } = frame {
                if event.kind == GatewayProjectionKind::RuntimeSupervisionChanged {
                    let rid = event
                        .payload
                        .get("runtimeId")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default();
                    let report: RuntimeSupervisionReport = serde_json::from_value(
                        event.payload.get("supervisionReport").cloned().unwrap(),
                    )
                    .unwrap();
                    if rid == live_rid {
                        cleared_live = Some(report);
                    } else if rid == old_rid {
                        cleared_old = Some(report);
                    }
                }
            }
        }

        let live_report = cleared_live.expect("expected cleared live supervision projection frame");
        assert_eq!(live_report.revision, 68);
        assert_eq!(live_report.state, Health::Watching);
        assert_eq!(live_report.reason, None);
        assert_eq!(
            live_report.restart_attempts, 2,
            "clearing operator_stop must preserve prior attempt count"
        );

        let old_report = cleared_old.expect("expected cleared sibling supervision projection frame");
        assert_eq!(old_report.revision, 12);
        assert_eq!(old_report.state, Health::Disabled);
        assert_eq!(old_report.reason, Some(Reason::Replaced));

        drop(lease);
        drop(state);
        drop(store);
        drop(db);
    }

    #[tokio::test]
    async fn dm_wake_recognizes_failed_backoff_capped_and_preserves_mail_on_wake_error() {
        use nexus_contracts::agents::{
            RuntimeSupervisionReason as Reason, RuntimeSupervisionReport,
            RuntimeSupervisionState as Health,
        };
        use nexus_contracts::{AgentId, MessageId, Scope, SessionId};
        use nexus_store::repos::{
            DaemonState, HarnessDesiredState, HarnessSupervision, Inbox, Messages, NewSession,
            Sessions, StartupReviveCandidate, StartupReviveCandidateState as CState,
            StartupReviveNoticeStatus, StartupReviveState,
        };

        let dir = tempfile::tempdir().unwrap();
        let db = DaemonStore::open(dir.path().join("dm_wake_failed_backoff.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(db.compatibility_store());
        let cfg = Config {
            revive_on_startup: false,
            ..Config::default()
        };
        let state = AppState::wire_pty(store.clone(), &cfg);
        state.wait_for_runtime_identity_ready().await.unwrap();

        let ts = now();
        let cases = [
            ("s_dm_failed", "a_dm_failed", "failed-agent"),
            ("s_dm_backoff", "a_dm_backoff", "backoff-agent"),
            ("s_dm_capped", "a_dm_capped", "capped-agent"),
            ("s_dm_stalled", "a_dm_stalled", "stalled-agent"),
        ];
        for (sid, aid, name) in cases {
            Sessions::new(&store)
                .create(NewSession {
                    session_id: SessionId(sid.into()),
                    kind: "agent".into(),
                    name: Some(name.into()),
                    project: "proj".into(),
                    client_key: Some(format!("ck_{sid}")),
                    agent: Some("antigravity".into()),
                    role: None,
                    tier: "agent".into(),
                    harness_session_id: Some(format!("native_{sid}")),
                    cwd: Some(dir.path().to_string_lossy().into_owned()),
                    transport: Some("acp".into()),
                })
                .await
                .unwrap();
            Sessions::new(&store)
                .set_agent_id(&SessionId(sid.into()), aid)
                .await
                .unwrap();
            Sessions::new(&store)
                .set_presence(
                    &SessionId(sid.into()),
                    nexus_contracts::enums::Presence::NotResponding,
                )
                .await
                .unwrap();
        }

        DaemonState::new(&store)
            .update_startup_revive_state("seed_dm_wake", ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_dm_wake".into(),
                    candidates: vec![
                        StartupReviveCandidate {
                            runtime_id: "s_dm_failed".into(),
                            agent_id: "a_dm_failed".into(),
                            session_id: "s_dm_failed".into(),
                            harness: "antigravity".into(),
                            transport: "acp".into(),
                            state: CState::Failed,
                            attempts: 3,
                            notice_status: StartupReviveNoticeStatus::Sent,
                            reason_code: Some("attempt_timeout".into()),
                            supervision: Some(HarnessSupervision {
                                desired: HarnessDesiredState::Running,
                                generation: 1,
                                report: RuntimeSupervisionReport {
                                    revision: 3,
                                    state: Health::Capped,
                                    restart_attempts: 3,
                                    attempt_limit: 3,
                                    reason: Some(Reason::RetryLimit),
                                    next_retry_at_ms: None,
                                    updated_at_ms: ts,
                                },
                            }),
                        },
                        StartupReviveCandidate {
                            runtime_id: "s_dm_backoff".into(),
                            agent_id: "a_dm_backoff".into(),
                            session_id: "s_dm_backoff".into(),
                            harness: "antigravity".into(),
                            transport: "acp".into(),
                            state: CState::Pending,
                            attempts: 1,
                            notice_status: StartupReviveNoticeStatus::None,
                            reason_code: Some("attempt_timeout".into()),
                            supervision: Some(HarnessSupervision {
                                desired: HarnessDesiredState::Running,
                                generation: 1,
                                report: RuntimeSupervisionReport {
                                    revision: 2,
                                    state: Health::Backoff,
                                    restart_attempts: 1,
                                    attempt_limit: 3,
                                    reason: Some(Reason::ReviveFailed),
                                    next_retry_at_ms: Some(ts + 30_000),
                                    updated_at_ms: ts,
                                },
                            }),
                        },
                        StartupReviveCandidate {
                            runtime_id: "s_dm_capped".into(),
                            agent_id: "a_dm_capped".into(),
                            session_id: "s_dm_capped".into(),
                            harness: "antigravity".into(),
                            transport: "acp".into(),
                            state: CState::Pending,
                            attempts: 3,
                            notice_status: StartupReviveNoticeStatus::Sent,
                            reason_code: Some("attempt_timeout".into()),
                            supervision: Some(HarnessSupervision {
                                desired: HarnessDesiredState::Running,
                                generation: 1,
                                report: RuntimeSupervisionReport {
                                    revision: 4,
                                    state: Health::Capped,
                                    restart_attempts: 3,
                                    attempt_limit: 3,
                                    reason: Some(Reason::RetryLimit),
                                    next_retry_at_ms: None,
                                    updated_at_ms: ts,
                                },
                            }),
                        },
                        StartupReviveCandidate {
                            runtime_id: "s_dm_stalled".into(),
                            agent_id: "a_dm_stalled".into(),
                            session_id: "s_dm_stalled".into(),
                            harness: "antigravity".into(),
                            transport: "acp".into(),
                            state: CState::Adopted,
                            attempts: 0,
                            notice_status: StartupReviveNoticeStatus::None,
                            reason_code: None,
                            supervision: Some(HarnessSupervision {
                                desired: HarnessDesiredState::Running,
                                generation: 1,
                                report: RuntimeSupervisionReport {
                                    revision: 1,
                                    state: Health::Watching,
                                    restart_attempts: 0,
                                    attempt_limit: 3,
                                    reason: None,
                                    next_retry_at_ms: None,
                                    updated_at_ms: ts,
                                },
                            }),
                        },
                    ],
                });
            })
            .await
            .unwrap();

        let failed_row = Sessions::new(&store)
            .find_by_session_id(&SessionId("s_dm_failed".into()))
            .await
            .unwrap()
            .unwrap();
        let backoff_row = Sessions::new(&store)
            .find_by_session_id(&SessionId("s_dm_backoff".into()))
            .await
            .unwrap()
            .unwrap();
        let capped_row = Sessions::new(&store)
            .find_by_session_id(&SessionId("s_dm_capped".into()))
            .await
            .unwrap()
            .unwrap();
        let stalled_row = Sessions::new(&store)
            .find_by_session_id(&SessionId("s_dm_stalled".into()))
            .await
            .unwrap()
            .unwrap();

        assert!(
            state.is_startup_revive_failed_or_backoff(&failed_row).await,
            "Failed candidate must be eligible for DM wake"
        );
        assert!(
            state.is_startup_revive_failed_or_backoff(&backoff_row).await,
            "Backoff candidate must be eligible for DM wake"
        );
        assert!(
            state.is_startup_revive_failed_or_backoff(&capped_row).await,
            "Capped candidate must be eligible for DM wake"
        );
        assert!(
            !state.is_startup_revive_failed_or_backoff(&stalled_row).await,
            "live-stalled Watching candidate must stay held by supervision"
        );
        assert!(
            state.handle_supervision_owned_wake(&stalled_row).await,
            "live-stalled not_responding session must remain held"
        );

        // Enqueue a pending DM for the Failed agent and trigger wake_dm_agent.
        // Without a real harness binary the wake attempt fails, yet pending mail must stay
        // preserved (never tombstoned or dead-lettered).
        let msg_id = MessageId("m_dm_wake_failed_1".into());
        Messages::new(&store)
            .insert(&nexus_contracts::Message {
                id: msg_id.clone(),
                project: nexus_contracts::ProjectId("proj".into()),
                from: "operator".into(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "hello failed agent".into(),
                summary: Some("wake up".into()),
                provenance: nexus_contracts::Provenance {
                    from: "operator".into(),
                    kind: nexus_contracts::Kind::Human,
                    locality: nexus_contracts::Locality::default(),
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                created_at: ts,
                auto_reply: false,
                relay: None,
            })
            .await
            .unwrap();
        Inbox::new(&store)
            .enqueue(&msg_id, &SessionId("s_dm_failed".into()))
            .await
            .unwrap();

        state.wake_dm_agent(
            None,
            Some(AgentId("a_dm_failed".into())),
            "proj".into(),
            msg_id.clone(),
        );
        tokio::time::sleep(Duration::from_millis(300)).await;

        let mut rows = store
            .conn
            .query(
                "SELECT state FROM in_flight WHERE message_id = ?1 AND recipient_session = ?2",
                libsql::params![msg_id.0.clone(), "s_dm_failed"],
            )
            .await
            .unwrap();
        let state_str: String = rows
            .next()
            .await
            .unwrap()
            .expect("pending in_flight row must still exist")
            .get(0)
            .unwrap();
        assert_eq!(
            state_str, "pending",
            "failed DM wake of a Failed/Backoff agent must preserve pending mail without tombstoning"
        );

        drop(state);
        drop(store);
        drop(db);
    }

    #[test]
    fn acp_revive_attempt_timeout_extends_production_budget_and_preserves_short_override() {
        let default_base = Duration::from_millis(Config::default().revive_attempt_timeout_ms);
        assert_eq!(
            AppState::acp_revive_attempt_timeout(default_base),
            Duration::from_secs(120),
            "default 30s config must expand to 120s for headless ACP revive"
        );
        assert_eq!(
            AppState::acp_revive_attempt_timeout(Duration::from_secs(10)),
            Duration::from_secs(120),
            "production budgets >= 10s must expand to at least 120s"
        );
        assert_eq!(
            AppState::acp_revive_attempt_timeout(Duration::from_secs(150)),
            Duration::from_secs(150),
            "larger explicit budgets must not be reduced"
        );
        assert_eq!(
            AppState::acp_revive_attempt_timeout(Duration::from_secs(5)),
            Duration::from_secs(5),
            "short (< 10s) test overrides must be preserved verbatim"
        );
    }

    #[tokio::test]
    async fn spawn_lock_released_during_post_publish_stability_watch() {
        let path = unique_split_path("spawn-release-watch");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_spawn_release", "s_spawn_release");
        seed_live_acp(&store, aid, "pa-release", sid).await;

        let recent_ts = now();
        DaemonState::new(&store)
            .update_startup_revive_state("seed_spawn_release", recent_ts, |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_prev".into(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: sid.into(),
                        agent_id: aid.into(),
                        session_id: sid.into(),
                        harness: "other".into(),
                        transport: "acp".into(),
                        state: CState::Pending,
                        attempts: 0,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: Some(HarnessSupervision {
                            desired: HarnessDesiredState::Running,
                            generation: 1,
                            report: RuntimeSupervisionReport {
                                revision: 1,
                                state: Health::Watching,
                                restart_attempts: 0,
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
            .set_boot_epoch("boot_spawn_release", now())
            .await
            .unwrap();

        let probe = ProbeState::default();
        let mut cfg = fast_config();
        cfg.revive_crash_loop_window_ms = 60_000;
        let state =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
        state.wait_for_runtime_identity_ready().await.unwrap();

        wait_for(Duration::from_secs(4), || async {
            probe.spawns.load(Ordering::SeqCst) >= 1
                && state
                    .agent_concrete
                    .as_ref()
                    .is_some_and(|a| a.is_live(&SessionId(sid.into())))
                && DaemonState::new(&store)
                    .startup_revive_state()
                    .await
                    .ok()
                    .flatten()
                    .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid))
                    .is_some_and(|c| c.state == CState::InProgress)
        })
        .await;

        let key = LifecycleKey::for_runtime(Some(aid), &SessionId(sid.into()));
        let cancel = CancellationToken::new();
        let acquired = tokio::time::timeout(
            Duration::from_millis(500),
            state.runtime_revive_gate.acquire_spawn(&key, &cancel),
        )
        .await;
        assert!(
            acquired.is_ok(),
            "per-agent spawn lock must be released right after native publication instead of blocking for crash_loop_window_ms"
        );
        drop(acquired);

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
            CState::InProgress,
            "stability watch must still be running when spawn lock is acquired"
        );

        state.startup_revive.shutdown.cancel();
        drop(state);
        drop(store);
        drop(daemon);
    }

    #[tokio::test]
    async fn starting_launch_state_transitions_wake_boot_wait_prompts_and_wire_format_roundtrips() {
        use crate::daemon::app::StartingLaunchState;
        use nexus_contracts::{AgentId, HarnessId, SpawnRequest, SpawnResponse};

        // Wire roundtrip for returnWhenStarting + canonical agentId + state="starting".
        let req_json = serde_json::json!({
            "kind": "other",
            "headless": true,
            "returnWhenStarting": true
        });
        let req: SpawnRequest = serde_json::from_value(req_json).unwrap();
        assert!(req.return_when_starting);
        assert_eq!(req.kind, HarnessId::new("other").unwrap());

        let default_req: SpawnRequest =
            serde_json::from_value(serde_json::json!({ "kind": "other", "headless": true })).unwrap();
        assert!(!default_req.return_when_starting);

        let resp = SpawnResponse {
            session_id: SessionId("s_starting_1".into()),
            agent_id: Some(AgentId("a_starting_1".into())),
            state: Some("starting".into()),
        };
        let resp_val = serde_json::to_value(&resp).unwrap();
        assert_eq!(resp_val["sessionId"], "s_starting_1");
        assert_eq!(resp_val["agentId"], "a_starting_1");
        assert_eq!(resp_val["state"], "starting");

        // Starting -> Ready clears starting state, clears boot-wait hold, and bumps runtime_activated.
        let dir = tempfile::tempdir().unwrap();
        let db = DaemonStore::open(dir.path().join("starting_launch.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(db.compatibility_store());
        let state = AppState::wire_pty(store.clone(), &Config::default());

        let sid_ok = SessionId("s_bg_ok".into());
        let epoch_before = store.events().runtime_activated().epoch();
        assert_eq!(
            state.starting_launch_prompt_wait_window(),
            Duration::from_secs(120),
            "default starting-launch prompt wait window must align with 120s slow ACP boot ceiling"
        );
        state.mark_launch_starting(&sid_ok, Some("a_bg_ok"), Some("bg-ok"));
        assert_eq!(
            state.starting_launch_state(&sid_ok),
            Some(StartingLaunchState::Starting)
        );
        state.hold_boot_wait_prompt(
            sid_ok.0.clone(),
            std::time::Instant::now() + Duration::from_secs(30),
            epoch_before,
        );
        state.mark_launch_ready(&sid_ok);
        assert_eq!(state.starting_launch_state(&sid_ok), None);
        assert_eq!(
            state.starting_launch_state_for_target(Some("a_bg_ok"), Some("bg-ok")),
            None
        );
        assert!(store.events().runtime_activated().epoch() > epoch_before);
        assert!(!state.boot_wait_prompt_holds.lock().unwrap().contains_key(&sid_ok.0));

        // Starting -> Failed stores boot error indexed by session, agent_id, and name so
        // rolled-back fresh launches still surface the real boot error, and clear_launch_state
        // (called on resume/restart/recover/delete) unblocks future prompts cleanly.
        let sid_err = SessionId("s_bg_err".into());
        let epoch_err = store.events().runtime_activated().epoch();
        state.mark_launch_starting(&sid_err, Some("a_bg_err"), Some("bg-err"));
        state.hold_boot_wait_prompt(
            sid_err.0.clone(),
            std::time::Instant::now() + Duration::from_secs(30),
            epoch_err,
        );
        state.mark_launch_failed(&sid_err, "harness exited during initialize".into());
        assert_eq!(
            state.starting_launch_state(&sid_err),
            Some(StartingLaunchState::Failed(
                "harness exited during initialize".into()
            ))
        );
        assert_eq!(
            state.starting_launch_state_for_target(Some("a_bg_err"), None),
            Some((
                sid_err.clone(),
                StartingLaunchState::Failed("harness exited during initialize".into())
            ))
        );
        assert_eq!(
            state.starting_launch_state_for_target(None, Some("bg-err")),
            Some((
                sid_err.clone(),
                StartingLaunchState::Failed("harness exited during initialize".into())
            ))
        );
        assert!(store.events().runtime_activated().epoch() > epoch_err);
        assert!(!state.boot_wait_prompt_holds.lock().unwrap().contains_key(&sid_err.0));

        state.clear_launch_state(&sid_err, Some("a_bg_err"), Some("bg-err"));
        assert_eq!(state.starting_launch_state(&sid_err), None);
        assert_eq!(
            state.starting_launch_state_for_target(Some("a_bg_err"), Some("bg-err")),
            None
        );

        // Generation guards: a stale completion/failure from an older launch cannot clear or
        // overwrite a newer launch on the same session, and failure keeps target aliases intact.
        let sid_gen = SessionId("s_bg_gen".into());
        let gen1 = state.mark_launch_starting(&sid_gen, Some("a_bg_gen"), Some("bg-gen"));
        let gen2 = state.mark_launch_starting(&sid_gen, Some("a_bg_gen"), Some("bg-gen"));
        assert_ne!(gen1, gen2);
        assert!(!state.mark_launch_ready_if_gen(&sid_gen, gen1));
        assert!(!state.mark_launch_failed_if_gen(&sid_gen, gen1, "stale failure".into()));
        assert!(!state.clear_launch_state_if_gen(&sid_gen, gen1));
        assert_eq!(
            state.starting_launch_state(&sid_gen),
            Some(StartingLaunchState::Starting)
        );
        assert!(state.mark_launch_failed_if_gen(&sid_gen, gen2, "current failure".into()));
        assert_eq!(
            state.starting_launch_state_for_target(Some("a_bg_gen"), Some("bg-gen")),
            Some((
                sid_gen.clone(),
                StartingLaunchState::Failed("current failure".into()),
            ))
        );
        state.clear_failed_launch_state(&sid_gen, Some("a_bg_gen"), Some("bg-gen"));
        assert_eq!(state.starting_launch_state(&sid_gen), None);

        // Stale nonzero recover_registered_session during active Starting must return CONFLICT
        // and leave Starting state, aliases, and queued boot_wait_prompt_holds untouched.
        let sid_stale = SessionId("s_stale_rec".into());
        seed_live_acp(&store, "a_stale_rec", "pa-stale", &sid_stale.0).await;
        let _stale_gen =
            state.mark_launch_starting(&sid_stale, Some("a_stale_rec"), Some("pa-stale"));
        let epoch_stale = store.events().runtime_activated().epoch();
        state.hold_boot_wait_prompt(
            sid_stale.0.clone(),
            std::time::Instant::now() + Duration::from_secs(30),
            epoch_stale,
        );
        let stale_err = state
            .recover_registered_session(nexus_contracts::RecoverRequest {
                session_id: sid_stale.clone(),
                expected_revision: 999,
            })
            .await
            .expect_err("stale revision recovery must return CONFLICT");
        assert_eq!(stale_err.code, nexus_contracts::codes::CONFLICT);
        assert_eq!(
            state.starting_launch_state_for_target(Some("a_stale_rec"), Some("pa-stale")),
            Some((sid_stale.clone(), StartingLaunchState::Starting))
        );
        assert!(state
            .boot_wait_prompt_holds
            .lock()
            .unwrap()
            .contains_key(&sid_stale.0));
        state.clear_failed_launch_state(&sid_stale, Some("a_stale_rec"), Some("pa-stale"));
        assert_eq!(
            state.starting_launch_state(&sid_stale),
            Some(StartingLaunchState::Starting),
            "clear_failed_launch_state must never clear an active Starting launch"
        );
        assert!(state
            .boot_wait_prompt_holds
            .lock()
            .unwrap()
            .contains_key(&sid_stale.0));

        drop(state);
        drop(store);
        drop(db);
    }
}
