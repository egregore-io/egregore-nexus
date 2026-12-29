//! Disposable agent runtime repo.
//!
//! `agent_runtimes` records the current process/session representing a durable agent. The generic
//! row holds harness label, cwd, transport, presence, heartbeat, generic OS process ids, and bounded
//! observation-only model reports. Harness-native resume/control state belongs in harness storage.

use libsql::params;

use nexus_common::presence::presence_token;
use nexus_common::{now, NexusError, RuntimeProcessIds};
use nexus_contracts::enums::Presence;
use nexus_contracts::ids::SessionId;
use nexus_contracts::model_report::{
    ModelEvidenceCapability, ModelEvidenceSlot, ModelInvalidReason, ModelReportBackend,
    RuntimeModelReport, MAX_MODEL_REPORT_REVISION,
};

use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::repos::{DeveloperEvents, Sessions};
use crate::state::{Store, WriteTxn};
use crate::types::AgentRuntimeRow;

// Keep ordinary runtime-retention eligibility independent of model JSON decoding. The managed
// caller must separately exclude every retained local observer slot before selecting deletion.
const RETENTION_ELIGIBLE: &str =
    "active=0 AND model_report_revision=0 AND stopped_at IS NOT NULL AND stopped_at<=?1";

/// Fields needed to create a runtime row.
#[derive(Debug, Clone)]
pub struct NewAgentRuntime {
    pub runtime_id: String,
    pub agent_id: String,
    pub harness: String,
    pub cwd: Option<String>,
    pub transport: Option<String>,
    pub presence: Option<String>,
    pub active: bool,
}

/// Captured durable runtime binding required by an exact stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedRuntimeBinding<'a> {
    Missing,
    Agent(&'a str),
}

/// Truthful committed-phase result of [`AgentRuntimes::switch_transport_mode`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportModeSwitchOutcome {
    /// Identity store did not commit (identity/harness/capsule mismatch); neither store changed.
    IdentityUnchanged,
    /// Both identity store (`agent_runtimes` + `identity_sessions`) and compatibility `sessions`
    /// committed the requested transport/mode tuple.
    Committed,
    /// Split-store partial commit: identity store ALREADY committed the target tuple, then
    /// updating compatibility `sessions` failed or matched zero rows. Caller MUST reconcile or
    /// compensate under lifecycle authority rather than treating this as an unchanged conflict.
    IdentityCommittedSessionProjectionFailed {
        reason: String,
        missing_session_row: bool,
    },
}

/// Durable outcome of an exact runtime stop attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactRuntimeStop {
    BindingChanged,
    Missing,
    Stopped,
}

/// Confirmed identity-transaction outcome for one captured disposable runtime binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectedRuntimeResidueCleanup {
    BindingChanged,
    AlreadyAbsent,
    Removed,
}

/// Detailed outcome of [`AgentRuntimes::commit_owned_acp_identity_detailed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcpIdentityCommitOutcome {
    Committed,
    Refused {
        reason: &'static str,
        detail: String,
    },
}

impl AcpIdentityCommitOutcome {
    pub fn is_committed(&self) -> bool {
        matches!(self, Self::Committed)
    }
}

/// What this activation call can confirm about its identity transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeActivationCommitState {
    /// No activation writes were attempted, or an explicit rollback was confirmed.
    NotCommitted,
    /// The identity commit succeeded; a later lifecycle append may still have failed.
    Committed,
    /// Commit, rollback, or transaction-state loss prevents confirmation. Cancellation does not
    /// return a typed receipt; settlement belongs to the caller's coordinator.
    Unknown,
}

/// Captured durable target and stopped sibling bindings, not frozen lifecycle event names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeActivationChanges {
    target_pair: (String, String),
    stopped_sibling_pairs: Vec<(String, String)>,
}

impl RuntimeActivationChanges {
    /// The activated `(runtime_id, agent_id)` binding captured inside the transaction.
    pub fn target_pair(&self) -> &(String, String) {
        &self.target_pair
    }

    /// The complete stopped sibling bindings, sorted and deduplicated.
    pub fn stopped_sibling_pairs(&self) -> &[(String, String)] {
        &self.stopped_sibling_pairs
    }
}

/// A stale selection makes no changes; an applied selection carries the committed bindings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectedRuntimeActivation {
    SelectionChanged,
    Applied(RuntimeActivationChanges),
}

/// Store-constructed activation failure with an explicit durable disposition.
#[derive(Debug)]
pub struct RuntimeActivationFailure {
    cause: NexusError,
    commit_state: RuntimeActivationCommitState,
    confirmed_changes: Option<RuntimeActivationChanges>,
}

impl RuntimeActivationFailure {
    /// The original operation error, including any explicit rollback failure context.
    pub fn cause(&self) -> &NexusError {
        &self.cause
    }

    /// Durable phase knowledge, never inferred from the error text.
    pub fn commit_state(&self) -> RuntimeActivationCommitState {
        self.commit_state
    }

    /// Present only after a confirmed identity commit followed by a lifecycle append failure.
    pub fn confirmed_changes(&self) -> Option<&RuntimeActivationChanges> {
        self.confirmed_changes.as_ref()
    }

    fn new(cause: NexusError, commit_state: RuntimeActivationCommitState) -> Self {
        Self {
            cause,
            commit_state,
            confirmed_changes: None,
        }
    }
}

impl std::fmt::Display for RuntimeActivationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cause.fmt(f)
    }
}

impl std::error::Error for RuntimeActivationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

/// Persistence for the `agent_runtimes` table.
pub struct AgentRuntimes<'a> {
    store: &'a Store,
}

impl<'a> AgentRuntimes<'a> {
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        AgentRuntimes { store }
    }

    /// Capture active sibling bindings without decoding model metadata. Active rows with an
    /// existing `stopped_at` remain selected, matching legacy activation semantics.
    /// This snapshot is only a selector: activation revalidates it under the identity writer.
    pub async fn active_sibling_runtime_pairs(
        &self,
        agent_id: &str,
        runtime_id: &str,
    ) -> Result<Vec<(String, String)>, NexusError> {
        let rows = self
            .store
            .identity_conn()
            .query(ACTIVE_SIBLING_PAIRS, params![agent_id, runtime_id])
            .await
            .map_err(store_err)?;
        runtime_pairs(rows).await
    }

    /// Create an active runtime only if its exact ID is still missing and the entire captured
    /// active sibling set still matches. Invalid selectors fail before any writes.
    /// Legacy `create` and its callers retain their independent behavior.
    pub async fn create_active_selected(
        &self,
        runtime: NewAgentRuntime,
        siblings: &[(String, String)],
    ) -> Result<SelectedRuntimeActivation, RuntimeActivationFailure> {
        if !runtime.active {
            return Err(RuntimeActivationFailure::new(
                NexusError::Invalid("selected runtime creation requires active=true".into()),
                RuntimeActivationCommitState::NotCommitted,
            ));
        }
        let runtime_id = runtime.runtime_id.clone();
        let agent_id = runtime.agent_id.clone();
        self.activate_selection(&runtime_id, &agent_id, Some(runtime), siblings)
            .await
    }

    /// Activate only the exact agent binding and entire captured active sibling set. Checks
    /// precede all metadata decoding and writes under one identity transaction. The target's
    /// own observer/model/process/heartbeat fields are preserved, as in legacy `set_active`.
    pub async fn activate_selected(
        &self,
        runtime_id: &str,
        agent_id: &str,
        siblings: &[(String, String)],
    ) -> Result<SelectedRuntimeActivation, RuntimeActivationFailure> {
        self.activate_selection(runtime_id, agent_id, None, siblings)
            .await
    }

    async fn activate_selection(
        &self,
        runtime_id: &str,
        agent_id: &str,
        new_runtime: Option<NewAgentRuntime>,
        siblings: &[(String, String)],
    ) -> Result<SelectedRuntimeActivation, RuntimeActivationFailure> {
        if siblings
            .iter()
            .any(|(id, agent)| id == runtime_id || agent != agent_id)
        {
            return Err(RuntimeActivationFailure::new(
                NexusError::Invalid("selected siblings must belong to the target agent and exclude the target runtime".into()),
                RuntimeActivationCommitState::NotCommitted,
            ));
        }
        let mut selected = siblings.to_vec();
        selected.sort();
        selected.dedup();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_activate_selected")
            .await
            .map_err(|cause| {
                RuntimeActivationFailure::new(cause, RuntimeActivationCommitState::NotCommitted)
            })?;
        let ts = now();
        let result = async {
            // Read only identity columns until both target and complete sibling selection match.
            // In particular, a rebound row's malformed private model metadata cannot mask a race.
            let mut target_rows = tx.query(
                "SELECT agent_id, active, stopped_at FROM agent_runtimes WHERE runtime_id=?1",
                params![runtime_id],
            ).await?;
            let target_row = target_rows.next().await.map_err(store_err)?
                .map(|row| -> Result<_, NexusError> {
                    Ok((
                        get_text(&row, 0)?,
                        get_opt_int(&row, 1)? == Some(1),
                        get_opt_int(&row, 2)?.is_some(),
                    ))
                }).transpose()?;
            drop(target_rows);
            let target_agent = target_row.as_ref().map(|(agent, _, _)| agent.as_str());
            let target_was_inactive = target_row
                .as_ref()
                .is_some_and(|(_, active, stopped)| !*active || *stopped);
            let target_matches = if new_runtime.is_some() {
                target_agent.is_none()
            } else {
                target_agent == Some(agent_id)
            };
            let actual = runtime_pairs(tx.query(ACTIVE_SIBLING_PAIRS, params![agent_id, runtime_id]).await?).await?;
            if !target_matches || actual != selected {
                return Ok(SelectedRuntimeActivation::SelectionChanged);
            }
            if new_runtime.is_some() {
                let mut retired = tx.query(
                    "SELECT 1 FROM retired_model_runtime_ids WHERE runtime_id=?1",
                    params![runtime_id],
                ).await?;
                if retired.next().await.map_err(store_err)?.is_some() {
                    return Err(NexusError::Invalid("retired runtime identity cannot be reused".into()));
                }
            }
            for (id, agent) in &actual {
                invalidate_model_owner(&tx, id, ts).await?;
                let changed = tx.execute(
                    "UPDATE agent_runtimes SET active=0, stopped_at=COALESCE(stopped_at,?3),
                     os_pid=NULL, os_pgid=NULL WHERE runtime_id=?1 AND agent_id=?2 AND active=1",
                    params![id.as_str(), agent.as_str(), ts],
                ).await?;
                if changed != 1 {
                    return Err(NexusError::Store("selected sibling activation lost authority".into()));
                }
            }
            let changed = if let Some(runtime) = new_runtime {
                tx.execute(
                    "INSERT INTO agent_runtimes (runtime_id,agent_id,harness,cwd,transport,
                     presence,active,started_at,stopped_at,last_heartbeat)
                     VALUES (?1,?2,?3,?4,?5,?6,1,?7,NULL,NULL)",
                    params![runtime.runtime_id,runtime.agent_id,runtime.harness,runtime.cwd,
                        runtime.transport,runtime.presence,ts],
                ).await?
            } else {
                let updated = tx.execute(
                    "UPDATE agent_runtimes SET active=1,stopped_at=NULL WHERE runtime_id=?1 AND agent_id=?2",
                    params![runtime_id, agent_id],
                ).await?;
                if updated == 1 && target_was_inactive {
                    crate::repos::daemon_state::bump_runtime_binding_epoch_in_txn(
                        &tx,
                        runtime_id,
                        ts,
                    )
                    .await?;
                }
                updated
            };
            if changed != 1 {
                return Err(NexusError::Store("selected target activation lost authority".into()));
            }
            Ok(SelectedRuntimeActivation::Applied(RuntimeActivationChanges {
                target_pair: (runtime_id.to_owned(), agent_id.to_owned()),
                stopped_sibling_pairs: actual,
            }))
        }.await;
        // Keep durable phase information here; legacy finish_runtime_tx erases it. A failed
        // commit stays Unknown even if the owned Drop subsequently succeeds in cleanup.
        let outcome = match result {
            Ok(outcome) => {
                tx.commit().await.map_err(|cause| {
                    RuntimeActivationFailure::new(cause, RuntimeActivationCommitState::Unknown)
                })?;
                outcome
            }
            Err(cause) => {
                return Err(match tx.rollback_confirmed(&cause).await {
                    Ok(true) => RuntimeActivationFailure::new(
                        cause,
                        RuntimeActivationCommitState::NotCommitted,
                    ),
                    Ok(false) => {
                        RuntimeActivationFailure::new(cause, RuntimeActivationCommitState::Unknown)
                    }
                    Err(cleanup_cause) => RuntimeActivationFailure::new(
                        cleanup_cause,
                        RuntimeActivationCommitState::Unknown,
                    ),
                });
            }
        };
        if let SelectedRuntimeActivation::Applied(changes) = &outcome {
            self.store.events().runtime_activated().signal();
            for (id, _) in changes.stopped_sibling_pairs() {
                // Preserve late name attribution and the original append error. These captured
                // bindings describe committed runtime changes, not an event-name snapshot.
                if let Err(cause) = self.append_stopped_lifecycle(id, ts).await {
                    return Err(RuntimeActivationFailure {
                        cause,
                        commit_state: RuntimeActivationCommitState::Committed,
                        confirmed_changes: Some(changes.clone()),
                    });
                }
            }
            self.store.events().session_lifecycle_changed().signal();
        }
        Ok(outcome)
    }

    /// Replace only the captured predecessor (including NULL), never a late current-owner lookup.
    /// Snapshot revisions are provisional wire values; only the transaction allocates authority.
    /// NULL matches the current unowned state, not an initial reservation epoch. The daemon's
    /// serialized reservation registry must reject obsolete reservations across a NULL ABA cycle.
    /// Inactive/stopped runtimes admit only inactive, non-Observed staging reports. Claiming never
    /// restores runtime liveness; applying evidence still requires an active, non-stopped runtime.
    pub async fn claim_model_observer(
        &self,
        runtime_id: &str,
        agent_id: &str,
        expected_token: Option<&str>,
        new_token: &str,
        initial: &RuntimeModelReport,
    ) -> Result<bool, NexusError> {
        validate_token(new_token)?;
        validate_snapshot(initial)?;
        let tx = self
            .store
            .begin_identity_write_txn("model_observer_claim")
            .await?;
        let result = async {
            let Some(state) = model_state(&tx, runtime_id).await? else {
                return Ok(false);
            };
            if state.agent_id != agent_id
                || state.token.as_deref() != expected_token
                || state.token.as_deref() == Some(new_token)
            {
                return Ok(false);
            }
            if (!state.active || state.stopped)
                && (initial.observer_active
                    || [
                        &initial.configured,
                        &initial.turn_selected,
                        &initial.response_reported,
                    ]
                    .iter()
                    .any(|slot| matches!(slot, ModelEvidenceSlot::Observed { .. }))
                    || initial
                        .telemetry
                        .as_ref()
                        .is_some_and(|report| report.has_observations()))
            {
                return Ok(false);
            }
            state.require_trusted_report()?;
            let mut report = initial.clone();
            report.report_revision = state.next_revision()?;
            write_report(&tx, runtime_id, &state, Some(new_token), 0, &report).await
        }
        .await;
        finish_model_tx(tx, result).await
    }

    /// Accept a strictly newer sequence from the exact captured active owner.
    pub async fn apply_model_report(
        &self,
        runtime_id: &str,
        agent_id: &str,
        token: &str,
        observer_sequence: i64,
        snapshot: &RuntimeModelReport,
    ) -> Result<bool, NexusError> {
        validate_token(token)?;
        validate_snapshot(snapshot)?;
        if observer_sequence <= 0 {
            return Err(NexusError::Invalid(
                "model observer sequence must be positive".into(),
            ));
        }
        let tx = self
            .store
            .begin_identity_write_txn("model_report_apply")
            .await?;
        let result = async {
            let Some(state) = model_state(&tx, runtime_id).await? else {
                return Ok(false);
            };
            if state.agent_id != agent_id
                || !state.active
                || state.stopped
                || state.token.as_deref() != Some(token)
                || observer_sequence <= state.sequence
            {
                return Ok(false);
            }
            state.require_trusted_report()?;
            if state
                .report
                .as_ref()
                .is_some_and(|previous| previous.backend != snapshot.backend)
            {
                return Err(NexusError::Invalid(
                    "model backend change requires a new observer claim".into(),
                ));
            }
            let mut report = snapshot.clone();
            report.report_revision = state.next_revision()?;
            write_report(
                &tx,
                runtime_id,
                &state,
                Some(token),
                observer_sequence,
                &report,
            )
            .await
        }
        .await;
        finish_model_tx(tx, result).await
    }

    /// Await durable invalidation of exactly this owner, preserving known historical evidence.
    pub async fn revoke_model_observer(
        &self,
        runtime_id: &str,
        agent_id: &str,
        token: &str,
    ) -> Result<bool, NexusError> {
        validate_token(token)?;
        let tx = self
            .store
            .begin_identity_write_txn("model_observer_revoke")
            .await?;
        let result = async {
            let Some(state) = model_state(&tx, runtime_id).await? else {
                return Ok(false);
            };
            if state.agent_id != agent_id || state.token.as_deref() != Some(token) {
                return Ok(false);
            }
            let report = state.inactive_report()?;
            write_report(&tx, runtime_id, &state, None, 0, &report).await
        }
        .await;
        finish_model_tx(tx, result).await
    }
    /// Insert a runtime. Creating an active runtime deactivates any previous active runtime for
    /// the same stable agent.
    pub async fn create(&self, runtime: NewAgentRuntime) -> Result<String, NexusError> {
        let runtime_id = runtime.runtime_id.clone();
        let stopped_siblings = if runtime.active {
            self.active_sibling_runtime_ids(&runtime.agent_id, &runtime_id)
                .await?
        } else {
            Vec::new()
        };
        let ts = now();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_create")
            .await?;
        let result = async {
            let mut retired = tx
                .query(
                    "SELECT 1 FROM retired_model_runtime_ids WHERE runtime_id=?1",
                    params![runtime_id.as_str()],
                )
                .await?;
            if retired.next().await.map_err(store_err)?.is_some() {
                return Err(NexusError::Invalid(
                    "retired runtime identity cannot be reused".into(),
                ));
            }
            drop(retired);
            if runtime.active {
                invalidate_selected(
                    &tx,
                    "agent_id = ?1 AND active = 1",
                    params![runtime.agent_id.as_str()],
                    ts,
                )
                .await?;
                tx.execute(
                    "UPDATE agent_runtimes SET active = 0, stopped_at = COALESCE(stopped_at, ?2), \
                 os_pid = NULL, os_pgid = NULL \
                 WHERE agent_id = ?1 AND active = 1",
                    params![runtime.agent_id.clone(), ts],
                )
                .await?;
            }
            tx.execute(
                "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, cwd, transport, \
             presence, active, started_at, stopped_at, last_heartbeat) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, NULL)",
                params![
                    runtime.runtime_id,
                    runtime.agent_id,
                    runtime.harness,
                    runtime.cwd,
                    runtime.transport,
                    runtime.presence,
                    runtime.active as i64,
                    ts
                ],
            )
            .await?;
            Ok(())
        }
        .await;
        finish_runtime_tx(tx, result).await?;
        for stopped_runtime_id in stopped_siblings {
            self.append_stopped_lifecycle(&stopped_runtime_id, ts)
                .await?;
        }
        self.store.events().session_lifecycle_changed().signal();
        if runtime.active {
            self.store.events().runtime_activated().signal();
        }
        Ok(runtime_id)
    }

    /// Return the active runtime for a stable agent, if one exists.
    pub async fn active_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Option<AgentRuntimeRow>, NexusError> {
        self.query_one(
            "WHERE agent_id = ?1 AND active = 1 AND stopped_at IS NULL \
             ORDER BY started_at DESC LIMIT 1",
            params![agent_id],
        )
        .await
    }

    /// Return runtime IDs that are currently marked active or still hold a recorded OS PID.
    /// Used by daemon startup home-isolation checks to refuse booting against an un-scrubbed
    /// copy of another `NEXUS_HOME`'s database.
    pub async fn list_active_or_pid_runtime_ids(&self) -> Result<Vec<String>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT runtime_id FROM agent_runtimes \
                 WHERE active = 1 OR os_pid IS NOT NULL OR os_pgid IS NOT NULL \
                 ORDER BY runtime_id ASC",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            if let Ok(id) = row.get::<String>(0) {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    async fn session_exists(&self, runtime_id: &str) -> Result<bool, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT 1 FROM sessions WHERE session_id = ?1 LIMIT 1",
                params![runtime_id],
            )
            .await
            .map_err(store_err)?;
        Ok(rows.next().await.map_err(store_err)?.is_some())
    }

    /// Legacy standalone retention, without daemon-local observer exclusion. Managed callers
    /// must use selected retention through their coordinator instead. No lifecycle or signal.
    pub async fn reap_retention_unmanaged(&self, cutoff: i64) -> Result<u64, NexusError> {
        let candidates = self.retention_candidate_pairs(cutoff).await?;
        let reaped = self.reap_retention_selected(cutoff, &candidates).await?;
        Ok(reaped.len() as u64)
    }

    /// Snapshot the existing retention predicate, without certifying local observer absence.
    /// Entries whose compatibility session row still exists are never eligible for deletion.
    pub async fn retention_candidate_pairs(
        &self,
        cutoff: i64,
    ) -> Result<Vec<(String, String)>, NexusError> {
        let mut rows = self.store.identity_conn().query(
            &format!("SELECT runtime_id,agent_id FROM agent_runtimes WHERE {RETENTION_ELIGIBLE} ORDER BY runtime_id,agent_id"),
            params![cutoff],
        ).await.map_err(store_err)?;
        let mut raw_pairs = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            raw_pairs.push((get_text(&row, 0)?, get_text(&row, 1)?));
        }
        drop(rows);
        let mut pairs = Vec::with_capacity(raw_pairs.len());
        for (runtime_id, agent_id) in raw_pairs {
            if !self.session_exists(&runtime_id).await? {
                pairs.push((runtime_id, agent_id));
            }
        }
        Ok(pairs)
    }

    /// Delete only captured pairs that still satisfy ordinary retention inside the identity TX.
    ///
    /// The caller must exclude local observers and hold admission against new reservations.
    /// Exact duplicates are processed once; missing, rebound, session-backed, or ineligible rows
    /// are skipped. Returned sorted pairs crossed checked deletion, final absence checks and
    /// confirmed commit. Errors do not certify rollback. Like legacy retention, this emits no
    /// lifecycle or signal. Pair equality is not same-value delete/reinsert incarnation protection.
    pub async fn reap_retention_selected(
        &self,
        cutoff: i64,
        selected: &[(String, String)],
    ) -> Result<Vec<(String, String)>, NexusError> {
        let selected: std::collections::BTreeSet<_> = selected.iter().cloned().collect();
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        // Never reap a runtime whose session row still exists in transport/compatibility storage.
        let mut eligible_selected = Vec::with_capacity(selected.len());
        for (runtime, agent) in selected {
            if !self.session_exists(&runtime).await? {
                eligible_selected.push((runtime, agent));
            }
        }
        if eligible_selected.is_empty() {
            return Ok(Vec::new());
        }
        let split = self.store.has_split_authority();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_selected_retention")
            .await?;
        let mut changed = Vec::new();
        let result = async {
            for (runtime, agent) in eligible_selected {
                if !split {
                    let mut srows = tx
                        .query(
                            "SELECT 1 FROM sessions WHERE session_id=?1 LIMIT 1",
                            params![runtime.as_str()],
                        )
                        .await?;
                    let has_session = srows.next().await.map_err(store_err)?.is_some();
                    drop(srows);
                    if has_session {
                        continue;
                    }
                }
                let mut rows = tx.query(
                    &format!("SELECT 1 FROM agent_runtimes WHERE {RETENTION_ELIGIBLE} AND runtime_id=?2 AND agent_id=?3"),
                    params![cutoff,runtime.as_str(),agent.as_str()],
                ).await?;
                let eligible = rows.next().await.map_err(store_err)?.is_some();
                drop(rows);
                if !eligible { continue; }
                let count = tx.execute(
                    &format!("DELETE FROM agent_runtimes WHERE {RETENTION_ELIGIBLE} AND runtime_id=?2 AND agent_id=?3"),
                    params![cutoff,runtime.as_str(),agent.as_str()],
                ).await?;
                if count != 1 { return Err(NexusError::Store("selected runtime retention delete did not affect exactly one row".into())); }
                changed.push((runtime,agent));
            }
            // Check after ALL writes: a later DELETE trigger can recreate an earlier target.
            for (runtime, _) in &changed {
                let mut rows = tx.query("SELECT 1 FROM agent_runtimes WHERE runtime_id=?1",params![runtime.as_str()]).await?;
                let remains = rows.next().await.map_err(store_err)?.is_some();
                drop(rows);
                if remains { return Err(NexusError::Store("selected runtime retention target remains after deletion".into())); }
            }
            Ok(())
        }.await;
        finish_runtime_tx(tx, result).await?;
        Ok(changed)
    }

    /// Find a runtime by its disposable runtime id.
    pub async fn find_by_runtime_id(
        &self,
        runtime_id: &str,
    ) -> Result<Option<AgentRuntimeRow>, NexusError> {
        self.query_one("WHERE runtime_id = ?1", params![runtime_id])
            .await
    }

    /// Remove an impossible runtime row owned by a non-agent compatibility session.
    ///
    /// This is intentionally keyed only by the disposable runtime id: callers must first prove
    /// that the authoritative `sessions` row has a non-agent kind. The durable agent identity and
    /// every sibling runtime remain untouched. Versioned model history cannot be discarded here.
    pub async fn remove_non_agent_residue(&self, runtime_id: &str) -> Result<bool, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_remove_residue")
            .await?;
        let result = async {
            require_unversioned_runtime(&tx, runtime_id).await?;
            tx.execute(
                "DELETE FROM agent_runtimes WHERE runtime_id = ?1",
                params![runtime_id],
            )
            .await
            .map(|changed| changed > 0)
        }
        .await;
        let changed = finish_model_tx(tx, result).await?;
        if changed {
            self.store.events().session_lifecycle_changed().signal();
        }
        Ok(changed)
    }

    /// Remove only the exact captured, unversioned non-agent runtime residue.
    ///
    /// The caller must prove the authoritative Session is non-agent and coordinate local
    /// unclaimed observers. This transaction checks the runtime binding, not cross-store
    /// exclusion or same-value delete/reinsert incarnation. Missing is never a wildcard.
    /// Every successful outcome crosses a confirmed commit; an error does not certify no
    /// effects. Removed also checks post-delete absence inside the transaction, including
    /// effects of DELETE triggers. Durable agents and sibling runtimes remain untouched.
    pub async fn remove_non_agent_residue_selected(
        &self,
        runtime_id: &str,
        expected: ExpectedRuntimeBinding<'_>,
    ) -> Result<SelectedRuntimeResidueCleanup, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_selected_residue")
            .await?;
        let result = async {
            // Compare binding before parsing potentially corrupt model metadata on foreign rows.
            let mut rows = tx
                .query(
                    "SELECT agent_id FROM agent_runtimes WHERE runtime_id=?1",
                    params![runtime_id],
                )
                .await?;
            let current = rows
                .next()
                .await
                .map_err(store_err)?
                .map(|row| get_text(&row, 0))
                .transpose()?;
            drop(rows);
            let Some(agent_id) = current else {
                return Ok(match expected {
                    ExpectedRuntimeBinding::Missing => SelectedRuntimeResidueCleanup::AlreadyAbsent,
                    ExpectedRuntimeBinding::Agent(_) => {
                        SelectedRuntimeResidueCleanup::BindingChanged
                    }
                });
            };
            if expected != ExpectedRuntimeBinding::Agent(&agent_id) {
                return Ok(SelectedRuntimeResidueCleanup::BindingChanged);
            }
            require_unversioned_runtime(&tx, runtime_id).await?;
            let changed = tx
                .execute(
                    "DELETE FROM agent_runtimes WHERE runtime_id=?1 AND agent_id=?2",
                    params![runtime_id, agent_id],
                )
                .await?;
            if changed != 1 {
                return Err(NexusError::Store(
                    "selected runtime residue delete did not affect exactly one row".into(),
                ));
            }
            let mut rows = tx
                .query(
                    "SELECT 1 FROM agent_runtimes WHERE runtime_id=?1",
                    params![runtime_id],
                )
                .await?;
            let remains = rows.next().await.map_err(store_err)?.is_some();
            drop(rows);
            if remains {
                return Err(NexusError::Store(
                    "selected runtime residue remains after deletion".into(),
                ));
            }
            Ok(SelectedRuntimeResidueCleanup::Removed)
        }
        .await;
        match result {
            Ok(outcome) => {
                tx.commit().await?;
                if outcome == SelectedRuntimeResidueCleanup::Removed {
                    self.store.events().session_lifecycle_changed().signal();
                }
                Ok(outcome)
            }
            Err(error) => {
                tx.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Roll back identity-side rows for a registration that never became externally visible.
    ///
    /// `runtime_id` is the freshly generated compatibility session id, so deleting that exact row
    /// cannot affect an older runtime. `generated_agent_id` is supplied only for the legacy
    /// name-only path, whose durable id is derived from that fresh session id. Existing explicit
    /// stable identities are never removed by this cleanup. Versioned model reports carry durable
    /// report history, so those rows are not eligible for staged-registration cleanup.
    pub async fn remove_staged_registration(
        &self,
        runtime_id: &str,
        generated_agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        self.remove_staged_registration_with_settlement(runtime_id, generated_agent_id)
            .await
            .map(|_| ())
    }

    pub async fn remove_staged_registration_with_settlement(
        &self,
        runtime_id: &str,
        generated_agent_id: Option<&str>,
    ) -> Result<Vec<crate::repos::PurgedDeliveryObligation>, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("agent_registration_rollback")
            .await?;
        let result: Result<Vec<crate::repos::PurgedDeliveryObligation>, NexusError> = async {
            require_unversioned_runtime(&tx, runtime_id).await?;
            tx.execute(
                "DELETE FROM agent_runtimes WHERE runtime_id = ?1",
                params![runtime_id],
            )
            .await?;
            let has_identity_sessions =
                crate::repos::delivery_obligations::table_exists_in_txn(&tx, "identity_sessions")
                    .await?;
            if has_identity_sessions {
                tx.execute(
                    "DELETE FROM identity_sessions WHERE runtime_id = ?1",
                    params![runtime_id],
                )
                .await?;
            }
            let mut settled = Vec::new();
            if let Some(agent_id) = generated_agent_id {
                let deleted_agents = tx
                    .execute(
                        "DELETE FROM agents WHERE agent_id = ?1
                         AND NOT EXISTS (
                           SELECT 1 FROM agent_runtimes WHERE agent_id = ?1
                         )
                         AND NOT EXISTS (
                           SELECT 1 FROM agent_credentials WHERE agent_id = ?1
                         )
                         AND NOT EXISTS (
                           SELECT 1 FROM native_thread_bindings WHERE agent_id = ?1
                         )",
                        params![agent_id],
                    )
                    .await?;
                if deleted_agents > 0 {
                    if has_identity_sessions {
                        tx.execute(
                            "DELETE FROM identity_sessions WHERE agent_id = ?1",
                            params![agent_id],
                        )
                        .await?;
                    }
                    settled = crate::repos::delivery_obligations::settle_purged_obligations_in_txn(
                        &tx,
                        self.store.has_split_authority(),
                        Some(agent_id),
                        Some(runtime_id),
                        now(),
                    )
                    .await?;
                }
            }
            Ok(settled)
        }
        .await;
        match result {
            Ok(settled) => {
                tx.commit().await?;
                self.store.events().session_lifecycle_changed().signal();
                Ok(settled)
            }
            Err(error) => {
                tx.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Update runtime presence and heartbeat. Takes the [`Presence`] enum and serializes it to the
    /// stored lowercase token via the canonical [`nexus_common::presence::presence_token`].
    pub async fn set_presence(
        &self,
        runtime_id: &str,
        presence: Presence,
    ) -> Result<(), NexusError> {
        self.store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET presence = ?2, last_heartbeat = ?3 \
                 WHERE runtime_id = ?1",
                params![runtime_id, presence_token(presence), now()],
            )
            .await
            .map_err(store_err)?;
        self.store.events().session_lifecycle_changed().signal();
        Ok(())
    }

    /// Update runtime presence and heartbeat only while the runtime is actively running
    /// (`active = 1 AND stopped_at IS NULL`). Never mutates a stopped or un-reactivated runtime.
    pub async fn set_presence_if_running(
        &self,
        runtime_id: &str,
        presence: Presence,
    ) -> Result<bool, NexusError> {
        let changed = self
            .store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET presence = ?2, last_heartbeat = ?3 \
                 WHERE runtime_id = ?1 AND active = 1 AND stopped_at IS NULL",
                params![runtime_id, presence_token(presence), now()],
            )
            .await
            .map_err(store_err)?;
        if changed > 0 {
            self.store.events().session_lifecycle_changed().signal();
        }
        Ok(changed > 0)
    }

    /// Refresh an existing runtime as live and freshly heartbeated without clobbering explicit
    /// live presence states (`busy`, `needs_setup`, `not_responding`). Only flips `NULL` or
    /// `'offline'` back to `'online'`.
    ///
    /// This is the durable-runtime twin of refreshing the compatibility `sessions` row for a live
    /// daemon-owned harness. It can recover this exact row when no sibling runtime is active, but it
    /// never steals `activeRuntime` away from a newer active sibling.
    pub async fn mark_live(&self, runtime_id: &str) -> Result<(), NexusError> {
        let runtime = self
            .find_by_runtime_id(runtime_id)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("runtime:{runtime_id}")))?;
        let ts = now();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_mark_live")
            .await?;
        let mut updated = false;
        let result = async {
            let mut before_rows = tx
                .query(
                    "SELECT active, stopped_at FROM agent_runtimes WHERE runtime_id = ?1",
                    params![runtime_id],
                )
                .await?;
            let was_inactive = before_rows
                .next()
                .await
                .map_err(store_err)?
                .map(|row| -> Result<bool, NexusError> {
                    Ok(get_opt_int(&row, 0)? != Some(1) || get_opt_int(&row, 1)?.is_some())
                })
                .transpose()?
                .unwrap_or(false);
            drop(before_rows);
            let changed = tx
                .execute(
                    "UPDATE agent_runtimes SET active = 1, \
                     presence = CASE WHEN presence IS NULL OR presence = 'offline' THEN 'online' ELSE presence END, \
                     stopped_at = NULL, \
                     last_heartbeat = ?2 WHERE runtime_id = ?1 AND NOT EXISTS ( \
                       SELECT 1 FROM agent_runtimes sibling \
                       WHERE sibling.agent_id = ?3 \
                         AND sibling.runtime_id <> ?1 \
                         AND sibling.active = 1 \
                         AND sibling.stopped_at IS NULL \
                     )",
                    params![runtime_id, ts, runtime.agent_id],
                )
                .await?;
            if changed > 0 && was_inactive {
                crate::repos::daemon_state::bump_runtime_binding_epoch_in_txn(
                    &tx,
                    runtime_id,
                    ts,
                )
                .await?;
            }
            updated = changed > 0;
            Ok(())
        }
        .await;
        finish_runtime_tx(tx, result).await?;
        self.store.events().session_lifecycle_changed().signal();
        if updated {
            self.store.events().runtime_activated().signal();
        }
        Ok(())
    }

    /// Toggle runtime active state. Activating one runtime deactivates any sibling runtime.
    pub async fn set_active(&self, runtime_id: &str, active: bool) -> Result<(), NexusError> {
        let runtime = self
            .find_by_runtime_id(runtime_id)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("runtime:{runtime_id}")))?;
        let ts = now();
        let stopped_siblings = if active {
            self.active_sibling_runtime_ids(&runtime.agent_id, runtime_id)
                .await?
        } else {
            Vec::new()
        };
        let mut orphaned_initial_prompts: Vec<(String, String, String, i64)> = Vec::new();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_set_active")
            .await?;
        let result = async {
            if active {
                let mut before_rows = tx
                    .query(
                        "SELECT active, stopped_at FROM agent_runtimes WHERE runtime_id = ?1",
                        params![runtime_id],
                    )
                    .await?;
                let was_inactive = before_rows
                    .next()
                    .await
                    .map_err(store_err)?
                    .map(|row| -> Result<bool, NexusError> {
                        Ok(get_opt_int(&row, 0)? != Some(1) || get_opt_int(&row, 1)?.is_some())
                    })
                    .transpose()?
                    .unwrap_or(false);
                drop(before_rows);
                invalidate_selected(
                    &tx,
                    "agent_id = ?1 AND runtime_id <> ?2 AND active = 1",
                    params![runtime.agent_id.as_str(), runtime_id],
                    ts,
                )
                .await?;
                tx.execute(
                    "UPDATE agent_runtimes SET active = 0, stopped_at = COALESCE(stopped_at, ?2), \
                 os_pid = NULL, os_pgid = NULL \
                 WHERE agent_id = ?1 AND runtime_id <> ?3 AND active = 1",
                    params![runtime.agent_id.clone(), ts, runtime_id],
                )
                .await?;
                let mut pending_init = tx
                    .query(
                        "SELECT runtime_id, agent_id, rendered_prompt, created_at_ms \
                         FROM initial_prompt_deliveries \
                         WHERE agent_id = ?1 AND runtime_id <> ?2 AND status = 'pending'",
                        params![runtime.agent_id.clone(), runtime_id],
                    )
                    .await?;
                while let Some(row) = pending_init.next().await.map_err(store_err)? {
                    orphaned_initial_prompts.push((
                        get_text(&row, 0)?,
                        get_text(&row, 1)?,
                        get_text(&row, 2)?,
                        get_opt_int(&row, 3)?.unwrap_or(ts),
                    ));
                }
                drop(pending_init);
                tx.execute(
                    "UPDATE initial_prompt_deliveries \
                 SET status = 'failed', error = 'runtime_stopped', failed_at_ms = ?2 \
                 WHERE agent_id = ?1 AND runtime_id <> ?3 AND status = 'pending'",
                    params![runtime.agent_id, ts, runtime_id],
                )
                .await?;
                let updated = tx
                    .execute(
                        "UPDATE agent_runtimes SET active = 1, stopped_at = NULL WHERE runtime_id = ?1",
                        params![runtime_id],
                    )
                    .await?;
                if updated > 0 && was_inactive {
                    crate::repos::daemon_state::bump_runtime_binding_epoch_in_txn(
                        &tx,
                        runtime_id,
                        ts,
                    )
                    .await?;
                }
            } else {
                invalidate_model_owner(&tx, runtime_id, ts).await?;
                tx.execute(
                    "UPDATE agent_runtimes SET active = 0, stopped_at = COALESCE(stopped_at, ?2), \
                 os_pid = NULL, os_pgid = NULL, account_login_handle = NULL, account_login_name = NULL \
                 WHERE runtime_id = ?1",
                    params![runtime_id, ts],
                )
                .await?;
                let mut pending_init = tx
                    .query(
                        "SELECT runtime_id, agent_id, rendered_prompt, created_at_ms \
                         FROM initial_prompt_deliveries \
                         WHERE runtime_id = ?1 AND status = 'pending'",
                        params![runtime_id],
                    )
                    .await?;
                while let Some(row) = pending_init.next().await.map_err(store_err)? {
                    orphaned_initial_prompts.push((
                        get_text(&row, 0)?,
                        get_text(&row, 1)?,
                        get_text(&row, 2)?,
                        get_opt_int(&row, 3)?.unwrap_or(ts),
                    ));
                }
                drop(pending_init);
                tx.execute(
                    "UPDATE initial_prompt_deliveries \
                 SET status = 'failed', error = 'runtime_stopped', failed_at_ms = ?2 \
                 WHERE runtime_id = ?1 AND status = 'pending'",
                    params![runtime_id, ts],
                )
                .await?;
            }
            Ok(())
        }
        .await;
        finish_runtime_tx(tx, result).await?;
        self.record_stopped_initial_prompt_dlq(&orphaned_initial_prompts, ts)
            .await;
        for stopped_runtime_id in stopped_siblings {
            self.append_stopped_lifecycle(&stopped_runtime_id, ts)
                .await?;
        }
        if !active && runtime.active && runtime.stopped_at.is_none() {
            self.append_stopped_lifecycle(runtime_id, ts).await?;
        }
        self.store.events().session_lifecycle_changed().signal();
        if active {
            self.store.events().runtime_activated().signal();
        }
        Ok(())
    }

    /// Stop a runtime and mark it offline.
    pub async fn stop(&self, runtime_id: &str) -> Result<(), NexusError> {
        let before = self.find_by_runtime_id(runtime_id).await?;
        let ts = now();
        let mut orphaned_initial_prompts: Vec<(String, String, String, i64)> = Vec::new();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_stop")
            .await?;
        let result = async {
            invalidate_model_owner(&tx, runtime_id, ts).await?;
            tx.execute(
                "UPDATE agent_runtimes SET active = 0, presence = 'offline', \
                 stopped_at = COALESCE(stopped_at, ?2), \
                 os_pid = NULL, os_pgid = NULL, account_login_handle = NULL, account_login_name = NULL \
                 WHERE runtime_id = ?1",
                params![runtime_id, ts],
            )
            .await?;
            let mut pending_init = tx
                .query(
                    "SELECT runtime_id, agent_id, rendered_prompt, created_at_ms \
                     FROM initial_prompt_deliveries \
                     WHERE runtime_id = ?1 AND status = 'pending'",
                    params![runtime_id],
                )
                .await?;
            while let Some(row) = pending_init.next().await.map_err(store_err)? {
                orphaned_initial_prompts.push((
                    get_text(&row, 0)?,
                    get_text(&row, 1)?,
                    get_text(&row, 2)?,
                    get_opt_int(&row, 3)?.unwrap_or(ts),
                ));
            }
            drop(pending_init);
            tx.execute(
                "UPDATE initial_prompt_deliveries \
                 SET status = 'failed', error = 'runtime_stopped', failed_at_ms = ?2 \
                 WHERE runtime_id = ?1 AND status = 'pending'",
                params![runtime_id, ts],
            )
            .await?;
            Ok(())
        }
        .await;
        finish_runtime_tx(tx, result).await?;
        self.record_stopped_initial_prompt_dlq(&orphaned_initial_prompts, ts)
            .await;
        if before
            .as_ref()
            .map(|row| row.active && row.stopped_at.is_none())
            .unwrap_or(false)
        {
            self.append_stopped_lifecycle(runtime_id, ts).await?;
        }
        self.store.events().session_lifecycle_changed().signal();
        Ok(())
    }

    async fn record_stopped_initial_prompt_dlq(
        &self,
        rows: &[(String, String, String, i64)],
        ts: i64,
    ) {
        if rows.is_empty() {
            return;
        }
        let inbox = crate::repos::Inbox::new(self.store);
        for (runtime_id, agent_id, rendered_prompt, created_at_ms) in rows {
            let body = if rendered_prompt.len() > 2000 {
                format!("{}…", &rendered_prompt[..2000])
            } else {
                rendered_prompt.clone()
            };
            let _ = inbox
                .record_dead_letter_entry(crate::repos::inbox::NewDeadLetterRecord {
                    in_flight_id: format!("dlq_init_{runtime_id}"),
                    message_id: format!("dlq_msg_init_{runtime_id}"),
                    from_name: "system".to_string(),
                    recipient_name: Some(agent_id.clone()),
                    recipient_session: runtime_id.clone(),
                    recipient_agent_id: Some(agent_id.clone()),
                    sender_session_id: None,
                    project: "default".to_string(),
                    summary: "Initial prompt failed: runtime stopped".to_string(),
                    body,
                    created_at_ms: *created_at_ms,
                    dead_lettered_at_ms: ts,
                    attempt_count: 1,
                    error_code: "runtime_stopped".to_string(),
                    error_reason: format!(
                        "initial prompt was pending when runtime {runtime_id} stopped"
                    ),
                    error_details_json: serde_json::json!({
                        "dlqSource": "initial_prompt",
                        "runtimeId": runtime_id,
                        "agentId": agent_id,
                    })
                    .to_string(),
                    idempotency_key: Some(format!("dlq:init:{runtime_id}")),
                    metadata_json: Some(
                        serde_json::json!({
                            "dlqSource": "initial_prompt",
                            "runtimeId": runtime_id,
                        })
                        .to_string(),
                    ),
                })
                .await;
        }
    }

    /// Stop only the exact captured durable runtime binding.
    ///
    /// [`ExpectedRuntimeBinding::Missing`] asserts that the row is absent; it is never a wildcard.
    /// A matching row is durably stopped and has its generic process ledger cleared, but this does
    /// not claim that any native process was killed.
    pub async fn stop_if_binding_matches(
        &self,
        runtime_id: &str,
        expected: ExpectedRuntimeBinding<'_>,
    ) -> Result<ExactRuntimeStop, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_exact_stop")
            .await?;
        let ts = now();
        let result = async {
            // Read only the binding and lifecycle fields first. A foreign binding must be rejected
            // before corrupt model metadata can affect the outcome.
            let mut rows = tx
                .query(
                    "SELECT agent_id, active, stopped_at FROM agent_runtimes \
                     WHERE runtime_id = ?1",
                    params![runtime_id],
                )
                .await?;
            let current = rows
                .next()
                .await
                .map_err(store_err)?
                .map(|row| -> Result<_, NexusError> {
                    Ok((
                        get_text(&row, 0)?,
                        get_opt_int(&row, 1)? == Some(1),
                        get_opt_int(&row, 2)?.is_some(),
                    ))
                })
                .transpose()?;
            drop(rows);

            let Some((agent_id, was_active, was_stopped)) = current else {
                return Ok((
                    match expected {
                        ExpectedRuntimeBinding::Missing => ExactRuntimeStop::Missing,
                        ExpectedRuntimeBinding::Agent(_) => ExactRuntimeStop::BindingChanged,
                    },
                    false,
                ));
            };
            match expected {
                ExpectedRuntimeBinding::Missing => {
                    return Ok((ExactRuntimeStop::BindingChanged, false));
                }
                ExpectedRuntimeBinding::Agent(expected_agent_id)
                    if agent_id != expected_agent_id =>
                {
                    return Ok((ExactRuntimeStop::BindingChanged, false));
                }
                ExpectedRuntimeBinding::Agent(_) => {}
            }

            invalidate_model_owner(&tx, runtime_id, ts).await?;
            let changed = tx
                .execute(
                    "UPDATE agent_runtimes SET active = 0, presence = 'offline', \
                     stopped_at = COALESCE(stopped_at, ?2), \
                     os_pid = NULL, os_pgid = NULL, account_login_handle = NULL, account_login_name = NULL \
                     WHERE runtime_id = ?1 AND agent_id = ?3",
                    params![runtime_id, ts, agent_id],
                )
                .await?;
            if changed != 1 {
                return Err(NexusError::Store(
                    "exact runtime stop lost its durable binding".into(),
                ));
            }
            Ok((ExactRuntimeStop::Stopped, was_active && !was_stopped))
        }
        .await;
        match result {
            Ok((outcome, append_lifecycle)) => {
                tx.commit().await?;
                if append_lifecycle {
                    self.append_stopped_lifecycle(runtime_id, ts).await?;
                }
                if outcome == ExactRuntimeStop::Stopped {
                    self.store.events().session_lifecycle_changed().signal();
                }
                Ok(outcome)
            }
            Err(error) => {
                tx.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Stop active runtime rows whose effective heartbeat is missing or older than `ttl_ms`.
    ///
    /// Runtime rows can be heartbeated directly, but daemon-owned headed runtimes often rely on the
    /// compatibility `sessions.last_heartbeat` row. The reconcile rule therefore uses the freshest
    /// non-null heartbeat across both rows for the same `runtime_id`, or its start time.
    /// Candidates are revalidated inside the identity transaction; this does not exclude a direct
    /// transport-store write after the final session read.
    pub async fn stop_stale(&self, now_ms: i64, ttl_ms: i64) -> Result<(), NexusError> {
        let stale = self.stale_active_runtime_pairs(now_ms, ttl_ms).await?;
        self.stop_stale_selected(&stale, now_ms, ttl_ms).await?;
        Ok(())
    }

    /// Revalidate and stop only the exact captured `(runtime_id, agent_id)` pairs.
    ///
    /// Exact duplicate pairs are processed once. Missing, rebound, inactive, stopped, or newly
    /// fresh rows are skipped without writes. Lifecycle facts are appended after the identity
    /// transaction commits, so an append failure can be returned after the runtime changes are
    /// durable.
    pub async fn stop_stale_selected(
        &self,
        candidates: &[(String, String)],
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<Vec<(String, String)>, NexusError> {
        let mut seen = std::collections::HashSet::new();
        let mut selected = Vec::new();
        for candidate in candidates {
            if seen.insert(candidate.clone()) {
                selected.push(candidate.clone());
            }
        }
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_stop_stale")
            .await?;
        let mut stopped = Vec::new();
        let result = async {
            let sessions = Sessions::new(self.store);
            for (runtime_id, agent_id) in selected {
                let mut rows = tx
                    .query(
                        &format!(
                            "{SELECT} WHERE runtime_id = ?1 AND agent_id = ?2 \
                             AND active = 1 AND stopped_at IS NULL"
                        ),
                        params![runtime_id.as_str(), agent_id.as_str()],
                    )
                    .await?;
                let runtime = rows
                    .next()
                    .await
                    .map_err(store_err)?
                    .map(|row| row_to_runtime(&row))
                    .transpose()?;
                drop(rows);
                let Some(runtime) = runtime else { continue };
                let live = sessions
                    .find_by_session_id(&SessionId(runtime_id.clone()))
                    .await?;
                if !runtime_is_stale(&runtime, live.as_ref(), now_ms, ttl_ms) {
                    continue;
                }
                invalidate_model_owner(&tx, &runtime_id, now_ms).await?;
                let changed = tx
                    .execute(
                        "UPDATE agent_runtimes \
                     SET active = 0, presence = 'offline', stopped_at = ?1, \
                         os_pid = NULL, os_pgid = NULL, account_login_handle = NULL, account_login_name = NULL \
                     WHERE runtime_id = ?2 AND agent_id = ?3 AND active = 1 AND stopped_at IS NULL",
                        params![now_ms, runtime_id.as_str(), agent_id.clone()],
                    )
                    .await?;
                if changed > 0 {
                    stopped.push((runtime_id, agent_id));
                }
            }
            Ok(())
        }
        .await;
        finish_runtime_tx(tx, result).await?;
        if !stopped.is_empty() {
            for (runtime_id, _) in &stopped {
                self.append_stopped_lifecycle(&runtime_id, now_ms).await?;
            }
            self.store.events().session_lifecycle_changed().signal();
        }
        Ok(stopped)
    }

    /// Commit native ACP root and transport together before a usable binding or
    /// success event. The expected capsule is captured before native spawn; the
    /// runtime snapshot carries the current post-claim observer owner. Split
    /// compatibility rows are separately fenced projections, not a second root
    /// authority. Caller retains lifecycle and presence ownership through both
    /// commits; any false/error must refuse binding and success publication.
    pub async fn commit_owned_acp_identity(
        &self,
        expected: &AgentRuntimeRow,
        prior: Option<&crate::repos::IdentitySessionRow>,
        legacy: &crate::types::SessionRow,
        native_root: &str,
        used_fresh_fallback: bool,
    ) -> Result<bool, NexusError> {
        Ok(self
            .commit_owned_acp_identity_detailed(
                expected,
                prior,
                legacy,
                native_root,
                used_fresh_fallback,
            )
            .await?
            .is_committed())
    }

    /// Detailed variant of [`Self::commit_owned_acp_identity`] returning a structured refusal
    /// reason and user-facing explanation whenever publication cannot be confirmed.
    pub async fn commit_owned_acp_identity_detailed(
        &self,
        expected: &AgentRuntimeRow,
        prior: Option<&crate::repos::IdentitySessionRow>,
        legacy: &crate::types::SessionRow,
        native_root: &str,
        used_fresh_fallback: bool,
    ) -> Result<AcpIdentityCommitOutcome, NexusError> {
        let refused = |reason: &'static str, detail: &str| AcpIdentityCommitOutcome::Refused {
            reason,
            detail: detail.to_string(),
        };
        let split = self.store.has_split_authority();
        let valid_root = |root: &str| {
            !root.is_empty()
                && root.len() <= 1024
                && !root.chars().any(|c| c.is_whitespace() || c.is_control())
        };
        if !valid_root(native_root) {
            return Ok(refused(
                "invalid_native_root",
                "Agent returned an invalid conversation ID while resuming.",
            ));
        }
        if expected
            .transport
            .as_deref()
            .is_some_and(|value| value != "acp")
            || legacy
                .transport
                .as_deref()
                .is_some_and(|value| value != "acp")
        {
            return Ok(refused(
                "non_acp_transport",
                "Agent is no longer configured for headless ACP transport.",
            ));
        }
        if legacy.session_id.0 != expected.runtime_id
            || legacy.agent_id.as_deref() != Some(expected.agent_id.as_str())
            || legacy.agent.as_deref() != Some(expected.harness.as_str())
            || legacy.cwd != expected.cwd
        {
            return Ok(refused(
                "runtime_session_mismatch",
                "Agent session metadata no longer matches its runtime record.",
            ));
        }
        if let Some(value) = legacy
            .harness_session_id
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            if !valid_root(value) {
                return Ok(refused(
                    "invalid_legacy_native_root",
                    "Stored conversation ID is invalid; start a new conversation or re-create the agent.",
                ));
            }
            if !used_fresh_fallback && value != native_root {
                return Ok(refused(
                    "native_root_mismatch",
                    "Agent opened a different conversation ID than the one stored for this agent (for example, the signed-in account changed).",
                ));
            }
        }
        if let Some(prior) = prior {
            if prior.runtime_id != expected.runtime_id
                || prior.agent_id != expected.agent_id
                || prior.harness != expected.harness
                || prior.cwd != expected.cwd
                || prior.project != legacy.project
            {
                return Ok(refused(
                    "capsule_metadata_mismatch",
                    "Stored identity capsule no longer matches the agent runtime.",
                ));
            }
            if let Some(value) = prior
                .native_resume_key
                .as_deref()
                .filter(|value| !value.is_empty())
            {
                if !valid_root(value) || (!used_fresh_fallback && value != native_root) {
                    return Ok(refused(
                        "capsule_native_root_mismatch",
                        "Agent opened a different conversation ID than its saved identity capsule.",
                    ));
                }
            }
            if matches!(
                (
                    prior.native_resume_key.as_deref().filter(|value| !value.is_empty()),
                    legacy.harness_session_id.as_deref().filter(|value| !value.is_empty())
                ),
                (Some(capsule), Some(row)) if capsule != row
            ) {
                return Ok(refused(
                    "capsule_legacy_root_conflict",
                    "Saved identity capsule and session record disagree on the conversation ID.",
                ));
            }
        } else if split {
            // Self-registration has no resurrection capsule: allow either
            // (a) the first managed ACP publication for a rootless row, or
            // (b) a legacy pre-capsule headless ACP agent whose stored
            //     `harness_session_id` matches the resumed `native_root`
            //     (backfilling its missing `identity_sessions` capsule).
            let is_rootless_first_open = expected.transport.is_none()
                && legacy.transport.is_none()
                && legacy
                    .harness_session_id
                    .as_deref()
                    .is_none_or(str::is_empty)
                && !used_fresh_fallback;
            let is_matching_legacy_pre_capsule = expected.transport.as_deref() == Some("acp")
                && legacy.transport.as_deref() == Some("acp")
                && legacy
                    .harness_session_id
                    .as_deref()
                    .filter(|root| !root.is_empty())
                    .is_some_and(|root| root == native_root)
                && !used_fresh_fallback;
            if !is_rootless_first_open && !is_matching_legacy_pre_capsule {
                if used_fresh_fallback {
                    return Ok(refused(
                        "missing_capsule_fresh_fallback",
                        "Agent has no saved identity capsule and fell back to a fresh conversation; start a new conversation or re-create the agent.",
                    ));
                }
                return Ok(refused(
                    "missing_identity_capsule",
                    "Agent is missing its saved identity capsule and its stored conversation ID does not match the resumed session.",
                ));
            }
        } else if legacy
            .harness_session_id
            .as_deref()
            .is_none_or(str::is_empty)
            && (expected.transport != legacy.transport || used_fresh_fallback)
        {
            // The planner already proved no history for a rootless open.
            // Keep both transport snapshots aligned until that first commit.
            return Ok(refused(
                "rootless_transport_mismatch",
                "Agent transport state changed before initial ACP conversation publication.",
            ));
        }
        let tx = self
            .store
            .begin_identity_write_txn("owned_acp_identity_publication")
            .await?;
        let result: Result<AcpIdentityCommitOutcome, NexusError> = async {
            // Audit the prior root, never a value written by this publication.
            if let Some(prior) = prior {
                if tx.query("SELECT 1 FROM identity_sessions WHERE runtime_id=?1 AND agent_id=?2
                    AND harness=?3 AND project=?4 AND cwd IS ?5 AND mode=?6
                    AND native_resume_key IS ?7 AND updated_at=?8", params![
                        prior.runtime_id.as_str(), prior.agent_id.as_str(), prior.harness.as_str(),
                        prior.project.as_str(), prior.cwd.as_deref(), prior.mode.as_str(),
                        prior.native_resume_key.as_deref(), prior.updated_at
                    ]).await?.next().await.map_err(store_err)?.is_none() {
                    return Ok(refused(
                        "capsule_changed_concurrently",
                        "Saved identity capsule changed while resuming; try again.",
                    ));
                }
            }
            if !split && tx.query(
                "SELECT 1 FROM sessions WHERE session_id=?1 AND agent_id=?2 AND agent=?3
                 AND project=?4 AND cwd IS ?5 AND transport IS ?6 AND harness_session_id IS ?7",
                params![legacy.session_id.0.as_str(), expected.agent_id.as_str(), expected.harness.as_str(),
                    legacy.project.as_str(), legacy.cwd.as_deref(), legacy.transport.as_deref(),
                    legacy.harness_session_id.as_deref()]
            ).await?.next().await.map_err(store_err)?.is_none() {
                return Ok(refused(
                    "session_changed_concurrently",
                    "Session record changed while resuming; try again.",
                ));
            }
            if tx.execute("UPDATE agent_runtimes SET transport='acp'
                 WHERE runtime_id=?1 AND agent_id=?2 AND harness=?3 AND cwd IS ?4
                   AND transport IS ?5 AND (transport IS NULL OR transport='acp')
                   AND active=?6 AND stopped_at IS ?7 AND model_observer_token IS ?8
                   AND model_observer_sequence=?9 AND model_report_revision=?10", params![
                    expected.runtime_id.as_str(), expected.agent_id.as_str(), expected.harness.as_str(),
                    expected.cwd.as_deref(), expected.transport.as_deref(), i64::from(expected.active),
                    expected.stopped_at, expected.model_observer_token.as_deref(),
                    expected.model_observer_sequence, expected.model_report_revision
                ]).await? != 1 {
                return Ok(refused(
                    "runtime_changed_concurrently",
                    "Agent runtime state changed while resuming; try again.",
                ));
            }
            if let Some(prior) = prior {
                if tx.execute(
                    "UPDATE identity_sessions SET native_resume_key=?2,updated_at=?3 WHERE runtime_id=?1",
                    params![prior.runtime_id.as_str(), native_root, now()]
                ).await? != 1 {
                    return Ok(refused(
                        "capsule_update_conflict",
                        "Saved identity capsule could not be updated; try again.",
                    ));
                }
            } else if split && tx.execute(
                "INSERT INTO identity_sessions
                 (runtime_id,agent_id,project,harness,mode,backend,cwd,native_resume_key,client_key,updated_at)
                 VALUES (?1,?2,?3,?4,'headless','acp',?5,?6,?7,?8)
                 ON CONFLICT(runtime_id) DO NOTHING",
                params![expected.runtime_id.as_str(), expected.agent_id.as_str(), legacy.project.as_str(),
                    expected.harness.as_str(), expected.cwd.as_deref(), native_root,
                    legacy.client_key.as_deref().map(crate::client_key::to_stored), now()]
            ).await? != 1 {
                return Ok(refused(
                    "capsule_insert_conflict",
                    "An identity capsule already existed for this agent; try resuming again.",
                ));
            }
            // In an unsplit legacy store this projection shares the transaction.
            if !split && tx.execute(
                "UPDATE sessions SET harness_session_id=?2 WHERE session_id=?1",
                params![legacy.session_id.0.as_str(), native_root]
            ).await? != 1 {
                return Ok(refused(
                    "session_update_conflict",
                    "Session record could not be updated; try again.",
                ));
            }
            Ok(AcpIdentityCommitOutcome::Committed)
        }.await;
        match result {
            Ok(outcome @ AcpIdentityCommitOutcome::Refused { .. }) => {
                tx.rollback(&NexusError::Invalid(
                    "ACP publication provenance changed".into(),
                ))
                .await?;
                Ok(outcome)
            }
            Ok(AcpIdentityCommitOutcome::Committed) => {
                tx.commit().await?;
                if split {
                    // Separate authorities: the canonical commit is not rolled back by
                    // projection failure. The caller must refuse binding/event admission.
                    let mode = prior.map_or("headless", |capsule| capsule.mode.as_str());
                    if self
                        .project_committed_acp_root(expected, legacy, mode, native_root)
                        .await?
                    {
                        Ok(AcpIdentityCommitOutcome::Committed)
                    } else {
                        Ok(refused(
                            "session_projection_conflict",
                            "Identity committed, but the compatibility session projection changed concurrently; try resuming again.",
                        ))
                    }
                } else {
                    Ok(AcpIdentityCommitOutcome::Committed)
                }
            }
            Err(err) => {
                tx.rollback(&err).await?;
                Err(err)
            }
        }
    }

    async fn committed_acp_identity_matches(
        &self,
        expected: &AgentRuntimeRow,
        legacy: &crate::types::SessionRow,
        mode: &str,
        native_root: &str,
    ) -> Result<bool, NexusError> {
        let mut rows = self.store.identity_conn().query(
            "SELECT 1 FROM agent_runtimes r JOIN identity_sessions s ON s.runtime_id=r.runtime_id
             WHERE r.runtime_id=?1 AND r.agent_id=?2 AND r.harness=?3 AND r.cwd IS ?4
               AND r.transport='acp' AND r.active=?5 AND r.stopped_at IS ?6
               AND r.model_observer_token IS ?7 AND r.model_observer_sequence=?8
               AND r.model_report_revision=?9 AND s.agent_id=?2 AND s.harness=?3
               AND s.cwd IS ?4 AND s.project=?10 AND s.mode=?11 AND s.native_resume_key=?12",
            params![expected.runtime_id.as_str(), expected.agent_id.as_str(), expected.harness.as_str(),
                expected.cwd.as_deref(), i64::from(expected.active), expected.stopped_at,
                expected.model_observer_token.as_deref(), expected.model_observer_sequence,
                expected.model_report_revision, legacy.project.as_str(), mode, native_root],
        ).await.map_err(store_err)?;
        Ok(rows.next().await.map_err(store_err)?.is_some())
    }

    /// The lifecycle/presence owner retains those gates across both authorities.
    /// This is a selected projection, not cross-database atomicity or root authority.
    /// Never repair by SID alone or compensate the canonical commit on a refusal.
    async fn project_committed_acp_root(
        &self,
        expected: &AgentRuntimeRow,
        legacy: &crate::types::SessionRow,
        mode: &str,
        native_root: &str,
    ) -> Result<bool, NexusError> {
        let tx = self
            .store
            .begin_write_txn("owned_acp_root_projection")
            .await?;
        let result = async {
            if !self
                .committed_acp_identity_matches(expected, legacy, mode, native_root)
                .await?
            {
                return Ok(false);
            }
            let changed = tx
                .execute(
                    "UPDATE sessions SET harness_session_id=?10
                 WHERE session_id=?1 AND agent_id=?2 AND agent=?3 AND project=?4
                   AND cwd IS ?5 AND transport IS ?6 AND harness_session_id IS ?7
                   AND client_key IS ?8 AND created_at=?9",
                    params![
                        legacy.session_id.0.as_str(),
                        expected.agent_id.as_str(),
                        expected.harness.as_str(),
                        legacy.project.as_str(),
                        legacy.cwd.as_deref(),
                        legacy.transport.as_deref(),
                        legacy.harness_session_id.as_deref(),
                        legacy.client_key.as_deref(),
                        legacy.created_at,
                        native_root
                    ],
                )
                .await?;
            if changed != 1
                || !self
                    .committed_acp_identity_matches(expected, legacy, mode, native_root)
                    .await?
            {
                return Ok(false);
            }
            Ok(true)
        }
        .await;
        if matches!(result, Ok(false)) {
            tx.rollback(&NexusError::Invalid(
                "ACP root projection ownership changed".into(),
            ))
            .await?;
            Ok(false)
        } else {
            finish_model_tx(tx, result).await
        }
    }

    /// Switch a runtime's durable transport/mode (`pty`/`headed`/`mux` <->
    /// `acp`/`headless`/`acp`) while preserving its canonical `runtime_id`, `agent_id`, `harness`,
    /// `cwd`, `client_key`, and validated `native_resume_key`.
    ///
    /// In split-authority mode the identity store commits first and compatibility `sessions` is
    /// projected second; any failure or zero-row match in the second transaction returns
    /// [`TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed`] so callers can
    /// reconcile truthfully instead of mistaking a partial commit for an unchanged conflict.
    ///
    /// Caller must hold the canonical lifecycle lease and spawn guard for this runtime.
    #[allow(clippy::too_many_arguments)]
    pub async fn switch_transport_mode(
        &self,
        runtime_id: &str,
        agent_id: &str,
        expected_harness: &str,
        target_transport: &str,
        target_mode: &str,
        target_backend: &str,
        native_resume_key: &str,
    ) -> Result<TransportModeSwitchOutcome, NexusError> {
        let valid_target = matches!(
            (target_transport, target_mode, target_backend),
            ("acp", "headless", "acp")
                | ("pty", "headed", "mux")
                | ("codex-appserver", "headed", "mux")
                | ("opencode-plugin", "headed", "mux")
        );
        if !valid_target {
            return Err(NexusError::Invalid(format!(
                "invalid target runtime mode tuple ({target_transport:?}, {target_mode:?}, {target_backend:?})"
            )));
        }
        if native_resume_key.is_empty()
            || native_resume_key.len() > 1024
            || native_resume_key
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(NexusError::Invalid(
                "mode switch requires a valid non-empty native resume key".into(),
            ));
        }
        let split = self.store.has_split_authority();
        let ts = now();
        let tx = self
            .store
            .begin_identity_write_txn("switch_runtime_transport_mode")
            .await?;
        let result = async {
            let changed = tx
                .execute(
                    "UPDATE agent_runtimes
                     SET transport = ?4
                     WHERE runtime_id = ?1 AND agent_id = ?2 AND harness = ?3",
                    params![runtime_id, agent_id, expected_harness, target_transport],
                )
                .await?;
            if changed != 1 {
                return Ok(false);
            }
            let capsule_exists = tx
                .query(
                    "SELECT 1 FROM identity_sessions WHERE runtime_id = ?1",
                    params![runtime_id],
                )
                .await?
                .next()
                .await
                .map_err(store_err)?
                .is_some();
            if capsule_exists {
                let updated = tx
                    .execute(
                        "UPDATE identity_sessions
                         SET mode = ?4, backend = ?5, native_resume_key = ?6, updated_at = ?7
                         WHERE runtime_id = ?1 AND agent_id = ?2 AND harness = ?3",
                        params![
                            runtime_id,
                            agent_id,
                            expected_harness,
                            target_mode,
                            target_backend,
                            native_resume_key,
                            ts,
                        ],
                    )
                    .await?;
                if updated != 1 {
                    return Ok(false);
                }
            } else if split {
                return Ok(false);
            }
            if !split {
                let updated = tx
                    .execute(
                        "UPDATE sessions
                         SET transport = ?4, harness_session_id = ?5
                         WHERE session_id = ?1 AND agent_id = ?2 AND agent = ?3",
                        params![
                            runtime_id,
                            agent_id,
                            expected_harness,
                            target_transport,
                            native_resume_key,
                        ],
                    )
                    .await?;
                if updated != 1 {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        .await;
        if matches!(result, Ok(false)) {
            tx.rollback(&NexusError::Invalid(
                "runtime identity mismatch during mode switch".into(),
            ))
            .await?;
            return Ok(TransportModeSwitchOutcome::IdentityUnchanged);
        }
        if !finish_model_tx(tx, result).await? {
            return Ok(TransportModeSwitchOutcome::IdentityUnchanged);
        }
        if split {
            // Identity store has ALREADY committed the target tuple. Any failure or zero-row
            // projection in the compatibility sessions store MUST be returned as a partial-commit
            // outcome so the caller reconciles rather than mistaking it for an unchanged conflict.
            let proj_tx = match self
                .store
                .begin_write_txn("switch_runtime_transport_projection")
                .await
            {
                Ok(tx) => tx,
                Err(error) => {
                    return Ok(
                        TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                            reason: format!("begin session projection txn failed: {error}"),
                            missing_session_row: false,
                        },
                    );
                }
            };
            let proj_result: Result<u64, NexusError> = proj_tx
                .execute(
                    "UPDATE sessions
                     SET transport = ?4, harness_session_id = ?5
                     WHERE session_id = ?1 AND agent_id = ?2 AND agent = ?3",
                    params![
                        runtime_id,
                        agent_id,
                        expected_harness,
                        target_transport,
                        native_resume_key,
                    ],
                )
                .await;
            match proj_result {
                Ok(1) => {
                    if let Err(error) = finish_model_tx(proj_tx, Ok(true)).await {
                        return Ok(
                            TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                                reason: format!("commit session projection failed: {error}"),
                                missing_session_row: false,
                            },
                        );
                    }
                }
                Ok(updated) => {
                    let _ = proj_tx
                        .rollback(&NexusError::Invalid(
                            "session projection mismatch during mode switch".into(),
                        ))
                        .await;
                    return Ok(
                        TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                            reason: format!(
                                "compatibility sessions UPDATE affected {updated} rows (expected 1)"
                            ),
                            missing_session_row: updated == 0,
                        },
                    );
                }
                Err(error) => {
                    let _ = proj_tx.rollback(&error).await;
                    return Ok(
                        TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                            reason: format!("compatibility sessions UPDATE failed: {error}"),
                            missing_session_row: false,
                        },
                    );
                }
            }
        }
        self.store.events().session_lifecycle_changed().signal();
        Ok(TransportModeSwitchOutcome::Committed)
    }

    /// Persist the OS process ids currently owned by this runtime.
    ///
    /// The tuple is generic process identity, not harness-private state. Daemon boot uses it to
    /// reap known orphaned process groups left behind by daemon crashes or forced exits.
    pub async fn set_process_ids(
        &self,
        runtime_id: &str,
        entry: RuntimeProcessIds,
    ) -> Result<(), NexusError> {
        // Observe before taking the write lock. Bare PID rows never confer signal authority.
        let witness = self
            .store
            .identity_home()
            .and_then(|home| nexus_common::process_ids::RuntimeOwner::observe(entry, home, true))
            .map(|proof| serde_json::to_string(&proof))
            .transpose()
            .map_err(|e| NexusError::Store(e.to_string()))?;
        let ts = now();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_set_process_ids")
            .await?;
        let result = async {
            let mut before_rows = tx
                .query(
                    "SELECT os_pid, os_pgid FROM agent_runtimes WHERE runtime_id = ?1",
                    params![runtime_id],
                )
                .await?;
            let before = before_rows
                .next()
                .await
                .map_err(store_err)?
                .map(|row| -> Result<(Option<i64>, Option<i64>), NexusError> {
                    Ok((get_opt_int(&row, 0)?, get_opt_int(&row, 1)?))
                })
                .transpose()?;
            drop(before_rows);
            let Some((prev_pid, prev_pgid)) = before else {
                return Err(NexusError::NotFound(format!("runtime:{runtime_id}")));
            };
            let new_pid = i64::from(entry.os_pid);
            let new_pgid = i64::from(entry.os_pgid);
            tx.execute(
                "UPDATE agent_runtimes SET os_pid = ?2, os_pgid = ?3 \
                 WHERE runtime_id = ?1",
                params![runtime_id, new_pid, new_pgid],
            )
            .await?;
            let key = format!("runtime_owner:{runtime_id}");
            tx.execute(
                "DELETE FROM daemon_state WHERE key = ?1",
                params![key.as_str()],
            )
            .await?;
            if let Some(proof) = witness {
                tx.execute(
                    "INSERT INTO daemon_state (key, value, updated_at) \
                     SELECT ?1, json_array(value, ?2), ?3 FROM daemon_state \
                     WHERE key = 'boot_epoch' AND value <> ''",
                    params![key.as_str(), proof, ts],
                )
                .await?;
            }
            if prev_pid.is_some() && (prev_pid != Some(new_pid) || prev_pgid != Some(new_pgid)) {
                crate::repos::daemon_state::bump_runtime_binding_epoch_in_txn(
                    &tx,
                    runtime_id,
                    ts,
                )
                .await?;
            }
            Ok(())
        }
        .await;
        finish_runtime_tx(tx, result).await
    }

    /// Record or clear the observed live harness account login handle and human-readable sign-in
    /// name for an active runtime.
    ///
    /// `handle` is strictly a real sign-in handle/email (never `"This computer's login"`,
    /// `"unknown-login"`, or raw `acc_...` IDs). `name` is the human-readable sign-in name
    /// (email, readable label, or `"This computer's login"`). Refuses to write onto
    /// stopped/inactive runtimes so stale/stopped runtimes stay null.
    pub async fn set_account_login(
        &self,
        runtime_id: &str,
        handle: Option<&str>,
        name: Option<&str>,
    ) -> Result<(), NexusError> {
        let normalized_handle = handle
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 254
                    && !s.chars().any(char::is_control)
                    && !s.eq_ignore_ascii_case("unknown-login")
                    && !s.eq_ignore_ascii_case("This computer's login")
                    && !s.starts_with("acc_")
            })
            .map(str::to_string);
        let normalized_name = name
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 254
                    && !s.chars().any(char::is_control)
                    && !s.eq_ignore_ascii_case("unknown-login")
                    && !s.starts_with("acc_")
            })
            .map(str::to_string)
            .or_else(|| normalized_handle.clone());
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_set_account_login")
            .await?;
        let result = tx
            .execute(
                "UPDATE agent_runtimes \
                 SET account_login_handle = ?2, account_login_name = ?3 \
                 WHERE runtime_id = ?1 AND active = 1 AND stopped_at IS NULL",
                params![runtime_id, normalized_handle, normalized_name],
            )
            .await
            .map(|_| ())
            .map_err(|e| NexusError::Store(e.to_string()));
        finish_runtime_tx(tx, result).await?;
        self.store.events().session_lifecycle_changed().signal();
        Ok(())
    }

    /// Record or clear the observed live harness account login handle for an active runtime (T-1927).
    ///
    /// Strictly records observed live login handles (never bound accountRef/expectedHandle).
    /// Refuses to write onto stopped/inactive runtimes so stale/stopped runtimes stay null.
    pub async fn set_account_login_handle(
        &self,
        runtime_id: &str,
        handle: Option<&str>,
    ) -> Result<(), NexusError> {
        self.set_account_login(runtime_id, handle, handle).await
    }

    /// Clear the runtime's OS process ids after the process group has been verified dead.
    pub async fn clear_process_ids(&self, runtime_id: &str) -> Result<(), NexusError> {
        let ts = now();
        let tx = self
            .store
            .begin_identity_write_txn("agent_runtime_clear_process_ids")
            .await?;
        let result = async {
            let mut before_rows = tx
                .query(
                    "SELECT os_pid, os_pgid FROM agent_runtimes WHERE runtime_id = ?1",
                    params![runtime_id],
                )
                .await?;
            let had_process = before_rows
                .next()
                .await
                .map_err(store_err)?
                .map(|row| -> Result<bool, NexusError> {
                    Ok(get_opt_int(&row, 0)?.is_some() || get_opt_int(&row, 1)?.is_some())
                })
                .transpose()?
                .unwrap_or(false);
            drop(before_rows);
            tx.execute(
                "UPDATE agent_runtimes SET os_pid = NULL, os_pgid = NULL WHERE runtime_id = ?1",
                params![runtime_id],
            )
            .await?;
            let key = format!("runtime_owner:{runtime_id}");
            tx.execute(
                "DELETE FROM daemon_state WHERE key = ?1",
                params![key.as_str()],
            )
            .await?;
            if had_process {
                crate::repos::daemon_state::bump_runtime_binding_epoch_in_txn(
                    &tx,
                    runtime_id,
                    ts,
                )
                .await?;
            }
            Ok(())
        }
        .await;
        finish_runtime_tx(tx, result).await
    }

    /// List rows whose durable process ids should be considered for daemon boot reaping.
    ///
    /// Active ACP rows are daemon-owned stdio processes and cannot be adopted after daemon death,
    /// so their ownership must be checked. Stopped/offline rows are also candidates. Active
    /// headed/app-server rows remain adoptable and are deliberately excluded.
    pub async fn list_boot_process_reap_candidates(
        &self,
    ) -> Result<Vec<AgentRuntimeRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT} WHERE os_pid IS NOT NULL \
                     AND os_pgid IS NOT NULL \
                     AND (transport = 'acp' OR active = 0 OR stopped_at IS NOT NULL \
                          OR COALESCE(presence, 'offline') = 'offline') \
                     ORDER BY started_at DESC"
                ),
                (),
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_runtime(&row)?);
        }
        Ok(out)
    }

    /// List runtimes for one stable agent. By default only the active runtime is returned; set
    /// `include_stopped` to include historical and inactive rows.
    pub async fn list_for_agent(
        &self,
        agent_id: &str,
        include_stopped: bool,
    ) -> Result<Vec<AgentRuntimeRow>, NexusError> {
        let mut rows = if include_stopped {
            self.store
                .identity_conn()
                .query(
                    &format!("{SELECT} WHERE agent_id = ?1 ORDER BY started_at DESC"),
                    params![agent_id],
                )
                .await
        } else {
            self.store
                .identity_conn()
                .query(
                    &format!(
                        "{SELECT} WHERE agent_id = ?1 AND active = 1 AND stopped_at IS NULL \
                         ORDER BY started_at DESC"
                    ),
                    params![agent_id],
                )
                .await
        }
        .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_runtime(&row)?);
        }
        Ok(out)
    }

    /// List active runtime rows matching a harness and transport. This is used by daemon boot
    /// adoption for harness-owned sidecars, where the generic runtime row identifies which
    /// disposable sessions should have auxiliary observers reattached without relaunching them.
    pub async fn list_active_by_harness_transport(
        &self,
        harness: &str,
        transport: &str,
    ) -> Result<Vec<AgentRuntimeRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT} WHERE harness = ?1 AND transport = ?2 AND active = 1 \
                     AND stopped_at IS NULL ORDER BY started_at DESC"
                ),
                params![harness, transport],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_runtime(&row)?);
        }
        Ok(out)
    }

    /// List active runtime rows matching a transport. Daemon boot adoption uses this to reattach
    /// loop/observer tasks for headed runtimes that survived the daemon process restart.
    pub async fn list_active_by_transport(
        &self,
        transport: &str,
    ) -> Result<Vec<AgentRuntimeRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT} WHERE transport = ?1 AND active = 1 AND stopped_at IS NULL \
                     ORDER BY started_at DESC"
                ),
                params![transport],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_runtime(&row)?);
        }
        Ok(out)
    }

    /// List live daemon-owned runtimes eligible for startup-revive snapshot capture.
    /// Includes `not_responding` and `needs_setup` active runtimes so degraded agents stay
    /// tracked and recoverable across daemon restarts.
    pub async fn list_live_daemon_owned(&self) -> Result<Vec<AgentRuntimeRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT} WHERE active = 1 AND stopped_at IS NULL \
                     AND presence IN ('online', 'busy', 'not_responding', 'needs_setup', 'quota_exhausted') \
                     AND transport IS NOT NULL \
                     ORDER BY started_at DESC"
                ),
                (),
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_runtime(&row)?);
        }
        Ok(out)
    }

    /// Return `(runtime_id, agent_id, os_pid)` tuples for all active runtimes with a valid OS
    /// root PID.
    pub async fn list_active_runtime_pid_owners(
        &self,
    ) -> Result<Vec<(String, String, u32)>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT runtime_id, agent_id, os_pid FROM agent_runtimes \
                 WHERE active = 1 AND stopped_at IS NULL AND os_pid IS NOT NULL AND os_pid > 0",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let runtime_id: String = row.get(0).map_err(store_err)?;
            let agent_id: String = row.get(1).map_err(store_err)?;
            let os_pid: i64 = row.get(2).map_err(store_err)?;
            if let Ok(pid) = u32::try_from(os_pid) {
                if pid > 0 {
                    out.push((runtime_id, agent_id, pid));
                }
            }
        }
        Ok(out)
    }

    /// Return `(runtime_id, os_pid)` pairs for all active runtimes with a valid OS root PID.
    pub async fn list_active_runtime_pids(&self) -> Result<Vec<(String, u32)>, NexusError> {
        Ok(self
            .list_active_runtime_pid_owners()
            .await?
            .into_iter()
            .map(|(runtime_id, _agent_id, pid)| (runtime_id, pid))
            .collect())
    }

    async fn query_one(
        &self,
        where_clause: &str,
        p: impl libsql::params::IntoParams,
    ) -> Result<Option<AgentRuntimeRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(&format!("{SELECT} {where_clause}"), p)
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_runtime(&row)?)),
            None => Ok(None),
        }
    }

    /// Capture active runtime bindings that are currently stale under the reconciliation policy.
    pub async fn stale_active_runtime_pairs(
        &self,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<Vec<(String, String)>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT} WHERE active = 1 AND stopped_at IS NULL ORDER BY started_at"),
                (),
            )
            .await
            .map_err(store_err)?;
        let mut runtimes = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            runtimes.push(row_to_runtime(&row)?);
        }
        drop(rows);

        let sessions = Sessions::new(self.store);
        let mut out = Vec::new();
        for runtime in runtimes {
            let live = sessions
                .find_by_session_id(&SessionId(runtime.runtime_id.clone()))
                .await?;
            if runtime_is_stale(&runtime, live.as_ref(), now_ms, ttl_ms) {
                out.push((runtime.runtime_id, runtime.agent_id));
            }
        }
        Ok(out)
    }

    async fn active_sibling_runtime_ids(
        &self,
        agent_id: &str,
        runtime_id: &str,
    ) -> Result<Vec<String>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT runtime_id FROM agent_runtimes \
                 WHERE agent_id = ?1 AND runtime_id <> ?2 AND active = 1",
                params![agent_id, runtime_id],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(get_text(&row, 0)?);
        }
        Ok(out)
    }

    async fn append_stopped_lifecycle(
        &self,
        runtime_id: &str,
        created_at: i64,
    ) -> Result<(), NexusError> {
        let Some(agent_name) = self.agent_name_for_runtime(runtime_id).await? else {
            return Ok(());
        };
        DeveloperEvents::new(self.store)
            .append_agent_lifecycle(
                &agent_name,
                &SessionId(runtime_id.to_string()),
                "stopped",
                None,
                created_at,
            )
            .await?;
        Ok(())
    }

    async fn agent_name_for_runtime(&self, runtime_id: &str) -> Result<Option<String>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT a.name FROM agent_runtimes ar \
                 LEFT JOIN agents a ON a.agent_id = ar.agent_id \
                 WHERE ar.runtime_id = ?1 LIMIT 1",
                params![runtime_id],
            )
            .await
            .map_err(store_err)?;
        let durable_name = match rows.next().await.map_err(store_err)? {
            Some(row) => get_opt_text(&row, 0)?,
            None => None,
        };
        if durable_name.is_some() {
            return Ok(durable_name);
        }
        Ok(Sessions::new(self.store)
            .find_by_session_id(&SessionId(runtime_id.to_string()))
            .await?
            .and_then(|row| row.name))
    }
}

fn runtime_is_stale(
    runtime: &AgentRuntimeRow,
    live: Option<&crate::types::SessionRow>,
    now_ms: i64,
    ttl_ms: i64,
) -> bool {
    if matches!(
        runtime.presence.as_deref(),
        Some("not_responding") | Some("needs_setup") | Some("quota_exhausted")
    ) || matches!(
        live.and_then(|row| row.presence.as_deref()),
        Some("not_responding") | Some("needs_setup") | Some("quota_exhausted")
    ) {
        return false;
    }
    let effective_heartbeat = runtime
        .last_heartbeat
        .into_iter()
        .chain(live.and_then(|row| row.last_heartbeat))
        .chain(std::iter::once(runtime.started_at))
        .max()
        .unwrap_or(runtime.started_at);
    let explicitly_offline =
        live.is_some_and(|row| row.presence.as_deref().unwrap_or("offline") == "offline");
    explicitly_offline || now_ms.saturating_sub(effective_heartbeat) > ttl_ms
}

const SELECT: &str = "SELECT runtime_id, agent_id, harness, cwd, transport, presence, active, \
     started_at, stopped_at, last_heartbeat, os_pid, os_pgid, model_observer_token, \
     model_observer_sequence, model_report_revision, model_report_json, account_login_handle, \
     account_login_name FROM agent_runtimes";

pub(crate) fn row_to_runtime(row: &libsql::Row) -> Result<AgentRuntimeRow, NexusError> {
    let (token, sequence, revision) = decode_authority(row, 12)?;
    let report = decode_report(row, 15, revision, token.is_some());
    Ok(AgentRuntimeRow {
        runtime_id: get_text(row, 0)?,
        agent_id: get_text(row, 1)?,
        harness: get_text(row, 2)?,
        cwd: get_opt_text(row, 3)?,
        transport: get_opt_text(row, 4)?,
        presence: get_opt_text(row, 5)?,
        active: get_opt_int(row, 6)?.unwrap_or(0) != 0,
        started_at: get_opt_int(row, 7)?.unwrap_or(0),
        stopped_at: get_opt_int(row, 8)?,
        last_heartbeat: get_opt_int(row, 9)?,
        os_pid: get_opt_int(row, 10)?,
        os_pgid: get_opt_int(row, 11)?,
        model_observer_token: token,
        model_observer_sequence: sequence,
        model_report_revision: revision,
        model_report: report,
        account_login_handle: get_opt_text(row, 16)?,
        account_login_name: get_opt_text(row, 17)?,
    })
}

fn validate_token(token: &str) -> Result<(), NexusError> {
    if token.trim().is_empty() || token.len() > 128 || token.chars().any(char::is_control) {
        return Err(NexusError::Invalid("invalid model observer token".into()));
    }
    Ok(())
}

fn validate_snapshot(report: &RuntimeModelReport) -> Result<(), NexusError> {
    report
        .validate()
        .map_err(|e| NexusError::Invalid(e.to_string()))?;
    if report.backend.is_unknown() {
        return Err(NexusError::Invalid(
            "unknown model backend is reserved for durable invalidation".into(),
        ));
    }
    Ok(())
}

fn corrupt_authority() -> NexusError {
    NexusError::Store("corrupt stored model report authority".into())
}

fn decode_authority(
    row: &libsql::Row,
    offset: i32,
) -> Result<(Option<String>, i64, i64), NexusError> {
    let token = match row.get_value(offset).map_err(|_| corrupt_authority())? {
        libsql::Value::Null => None,
        libsql::Value::Text(token) => {
            validate_token(&token).map_err(|_| corrupt_authority())?;
            Some(token)
        }
        _ => return Err(corrupt_authority()),
    };
    let integer = |index| match row.get_value(index).map_err(|_| corrupt_authority())? {
        libsql::Value::Integer(n) if n >= 0 => Ok(n),
        _ => Err(corrupt_authority()),
    };
    let sequence = integer(offset + 1)?;
    let revision = integer(offset + 2)?;
    if revision as u64 > MAX_MODEL_REPORT_REVISION
        || (token.is_none() && sequence != 0)
        || (token.is_some() && revision == 0)
    {
        return Err(corrupt_authority());
    }
    Ok((token, sequence, revision))
}

/// Only the report is omitted on malformed JSON; authority is separately validated and retained.
/// Never include private tokens or raw metadata in diagnostics.
fn decode_report(
    row: &libsql::Row,
    index: i32,
    revision: i64,
    owned: bool,
) -> Option<RuntimeModelReport> {
    match row.get_value(index) {
        Ok(libsql::Value::Null) if revision == 0 => None,
        Ok(libsql::Value::Text(json)) => {
            if let Ok(report) = serde_json::from_str::<RuntimeModelReport>(&json) {
                if report.report_revision == revision as u64 && (owned || !report.observer_active) {
                    return Some(report);
                }
            }
            tracing::warn!("untrusted stored model report omitted");
            None
        }
        _ => {
            tracing::warn!("untrusted stored model report omitted");
            None
        }
    }
}

struct ModelState {
    agent_id: String,
    active: bool,
    stopped: bool,
    token: Option<String>,
    sequence: i64,
    revision: i64,
    report: Option<RuntimeModelReport>,
    has_json: bool,
}
impl ModelState {
    fn require_trusted_report(&self) -> Result<(), NexusError> {
        if self.report.is_none() && (self.revision != 0 || self.has_json) {
            return Err(NexusError::Store(
                "corrupt stored model report; explicit invalidation required".into(),
            ));
        }
        Ok(())
    }
    fn next_revision(&self) -> Result<u64, NexusError> {
        if self.revision as u64 >= MAX_MODEL_REPORT_REVISION {
            return Err(NexusError::Store("model report revision exhausted".into()));
        }
        Ok(self.revision as u64 + 1)
    }
    fn inactive_report(&self) -> Result<RuntimeModelReport, NexusError> {
        let revision = self.next_revision()?;
        if let Some(mut report) = self.report.clone() {
            report.observer_active = false;
            report.report_revision = revision;
            return Ok(report);
        }
        let invalid = ModelEvidenceSlot::Invalid {
            capability: ModelEvidenceCapability::Unverified,
            reason: ModelInvalidReason::CorruptStoredMetadata,
        };
        Ok(RuntimeModelReport {
            backend: ModelReportBackend::new("unknown").map_err(|_| corrupt_authority())?,
            observer_active: false,
            report_revision: revision,
            configured: invalid.clone(),
            turn_selected: invalid.clone(),
            response_reported: invalid,
            telemetry: None,
        })
    }
}
async fn model_state(tx: &WriteTxn, id: &str) -> Result<Option<ModelState>, NexusError> {
    let mut rows = tx
        .query(
            "SELECT agent_id, active, stopped_at, model_observer_token, model_observer_sequence, \
         model_report_revision, model_report_json FROM agent_runtimes WHERE runtime_id = ?1",
            params![id],
        )
        .await?;
    let Some(row) = rows.next().await.map_err(store_err)? else {
        return Ok(None);
    };
    let (token, sequence, revision) = decode_authority(&row, 3)?;
    let report = decode_report(&row, 6, revision, token.is_some());
    let has_json = !matches!(row.get_value(6).map_err(store_err)?, libsql::Value::Null);
    Ok(Some(ModelState {
        agent_id: get_text(&row, 0)?,
        active: get_opt_int(&row, 1)? == Some(1),
        stopped: get_opt_int(&row, 2)?.is_some(),
        token,
        sequence,
        revision,
        report,
        has_json,
    }))
}
async fn write_report(
    tx: &WriteTxn,
    id: &str,
    state: &ModelState,
    token: Option<&str>,
    sequence: i64,
    report: &RuntimeModelReport,
) -> Result<bool, NexusError> {
    let json = serde_json::to_string(report)
        .map_err(|_| NexusError::Store("invalid model report snapshot".into()))?;
    let changed = tx
        .execute(
            "UPDATE agent_runtimes SET model_observer_token = ?1, model_observer_sequence = ?2, \
         model_report_revision = ?3, model_report_json = ?4 \
         WHERE runtime_id = ?5 AND agent_id = ?6 AND model_observer_token IS ?7 \
         AND model_observer_sequence = ?8 AND model_report_revision = ?9",
            params![
                token,
                sequence,
                report.report_revision as i64,
                json,
                id,
                state.agent_id.as_str(),
                state.token.as_deref(),
                state.sequence,
                state.revision
            ],
        )
        .await?;
    Ok(changed > 0)
}
async fn finish_model_tx(
    tx: WriteTxn,
    result: Result<bool, NexusError>,
) -> Result<bool, NexusError> {
    match result {
        Ok(changed) => {
            tx.commit().await?;
            Ok(changed)
        }
        Err(error) => {
            tx.rollback(&error).await?;
            Err(error)
        }
    }
}

/// Called inside the same identity transaction as the liveness transition. Missing reports on
/// never-observed rows stay absent. Corrupt JSON with sound revision authority is recoverable.
/// Also advances the runtime's binding epoch so pre-stop `native_queued` receipts cannot resurface
/// if the same runtime ID is later reactivated with `started_at` preserved.
async fn invalidate_model_owner(tx: &WriteTxn, id: &str, now_ms: i64) -> Result<(), NexusError> {
    if let Some(state) = model_state(tx, id).await? {
        if state.token.is_some()
            || (state.report.is_none() && (state.revision > 0 || state.has_json))
        {
            let report = state.inactive_report()?;
            if !write_report(tx, id, &state, None, 0, &report).await? {
                return Err(NexusError::Store(
                    "model invalidation lost authority".into(),
                ));
            }
        }
    }
    crate::repos::daemon_state::bump_runtime_binding_epoch_in_txn(tx, id, now_ms).await?;
    Ok(())
}

async fn invalidate_selected(
    tx: &WriteTxn,
    predicate: &str,
    p: impl libsql::params::IntoParams,
    now_ms: i64,
) -> Result<(), NexusError> {
    let mut rows = tx
        .query(
            &format!("SELECT runtime_id FROM agent_runtimes WHERE {predicate}"),
            p,
        )
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        ids.push(get_text(&row, 0)?);
    }
    drop(rows);
    for id in ids {
        invalidate_model_owner(tx, &id, now_ms).await?;
    }
    Ok(())
}

const ACTIVE_SIBLING_PAIRS: &str = "SELECT runtime_id,agent_id FROM agent_runtimes
    WHERE agent_id=?1 AND runtime_id<>?2 AND active=1 ORDER BY runtime_id,agent_id";

async fn runtime_pairs(mut rows: libsql::Rows) -> Result<Vec<(String, String)>, NexusError> {
    let mut pairs = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        pairs.push((get_text(&row, 0)?, get_text(&row, 1)?));
    }
    Ok(pairs)
}

async fn finish_runtime_tx(tx: WriteTxn, result: Result<(), NexusError>) -> Result<(), NexusError> {
    match result {
        Ok(()) => tx.commit().await,
        Err(error) => {
            tx.rollback(&error).await?;
            Err(error)
        }
    }
}

async fn require_unversioned_runtime(tx: &WriteTxn, id: &str) -> Result<(), NexusError> {
    if let Some(state) = model_state(tx, id).await? {
        if state.revision != 0 || state.token.is_some() || state.has_json {
            return Err(NexusError::Store(
                "cannot discard versioned model runtime history during registration cleanup".into(),
            ));
        }
    }
    Ok(())
}
