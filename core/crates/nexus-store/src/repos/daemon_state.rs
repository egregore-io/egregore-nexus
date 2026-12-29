//! Small durable daemon state values shared across local facets.
//!
//! Stores the daemon boot epoch plus transactional startup-revive plans and operator-stop
//! tombstones in the persistent identity `daemon_state` table (zero SQL migrations).

use libsql::params;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use nexus_common::NexusError;
use nexus_contracts::agents::{
    RuntimeSupervisionReason, RuntimeSupervisionReport, RuntimeSupervisionState,
    MAX_RUNTIME_SUPERVISION_REVISION,
};

use crate::error::store_err;
use crate::repos::sessions::get_text;
use crate::state::{Store, WriteTxn};

pub const STARTUP_REVIVE_STATE_KEY: &str = "startup_revive_state";
pub const STARTUP_REVIVE_OPERATOR_STOPPED_KEY: &str = "startup_revive_operator_stopped";
pub const QUOTA_EXHAUSTED_STATE_KEY: &str = "quota_exhausted_state";
pub const QUOTA_EXHAUSTED_STATE_PREFIX: &str = "quota_exhausted_state:";
pub const RUNTIME_BINDING_EPOCH_PREFIX: &str = "runtime_binding_epoch:";

pub fn quota_exhausted_state_key(session_id: &str) -> String {
    format!("{QUOTA_EXHAUSTED_STATE_PREFIX}{session_id}")
}

/// Durable per-session quota exhaustion record stored in `daemon_state` so reset times survive
/// daemon restarts and expired limits lift automatically on boot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedQuotaExhausted {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at_ms: Option<i64>,
    pub source: String,
    pub reason: String,
    #[serde(default)]
    pub turn_interrupted: bool,
    #[serde(default)]
    pub external_recovery: bool,
    pub detected_at_ms: i64,
}
// Control v1 carries this daemon-incarnation ordinal as an exact JSON integer. This proxy-only
// bound must not alter runtime binding epochs' established SQLite CAST or Stop behavior.
const CORE_EPOCH_KEY: &str = "core_epoch";
const MAX_CORE_EPOCH: u64 = 9_007_199_254_740_991;

/// Neutral lifecycle intent lives beside the existing stop tombstones and binding epochs.
pub const RUNTIME_RECOVERY_INTENT_PREFIX: &str = "runtime_recovery_intent:";

pub fn runtime_recovery_intent_key(runtime_id: &str) -> String {
    format!("{RUNTIME_RECOVERY_INTENT_PREFIX}{runtime_id}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeRecoveryIntent {
    pub agent_id: String,
    pub revision: u64,
    pub desired: HarnessDesiredState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_absence: Option<RuntimeNativeAbsence>,
    /// Durable replacement fence; inactive successors do not restore historical ownership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
}

/// Positive cleanup evidence, never an inference from a missing process cache or an exit timer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeNativeAbsence {
    pub intent_revision: u64,
    pub binding_epoch: String,
}

impl RuntimeRecoveryIntent {
    fn validate(&self) -> Result<(), NexusError> {
        if self.agent_id.is_empty()
            || self.revision == 0
            || self.revision >= MAX_RUNTIME_SUPERVISION_REVISION
        {
            return Err(NexusError::Store(
                "runtime recovery intent is invalid or exhausted".into(),
            ));
        }
        Ok(())
    }
}

pub fn runtime_binding_epoch_key(runtime_id: &str) -> String {
    format!("{RUNTIME_BINDING_EPOCH_PREFIX}{runtime_id}")
}

/// Advance the per-runtime attachment/binding epoch inside the caller's identity write transaction.
///
/// Called when a runtime stops or reactivates after being stopped, or replaces its OS process, so
/// pre-restart/pre-respawn `native_queued` receipts cannot resurface across same-ID revivals even
/// when `agent_runtimes.started_at` (creation time) is retained.
pub(crate) async fn bump_runtime_binding_epoch_in_txn(
    tx: &WriteTxn,
    runtime_id: &str,
    now_ms: i64,
) -> Result<(), NexusError> {
    bump_epoch_in_txn(tx, &runtime_binding_epoch_key(runtime_id), now_ms).await
}

/// Core-only validation: never let the proxy's counter reset corrupt values or wrap.
fn parse_epoch(raw: &str, maximum: u64) -> Result<u64, NexusError> {
    let invalid = || NexusError::Store("invalid daemon state epoch".into());
    if raw.is_empty()
        || !raw.bytes().all(|byte| byte.is_ascii_digit())
        || (raw.len() > 1 && raw.starts_with('0'))
    {
        return Err(invalid());
    }
    let value = raw.parse::<u64>().map_err(|_| invalid())?;
    if value > maximum {
        return Err(invalid());
    }
    Ok(value)
}

/// The one increment algorithm, always under the identity writer held by the caller.
async fn bump_epoch_in_txn(tx: &WriteTxn, key: &str, now_ms: i64) -> Result<(), NexusError> {
    tx.execute(
        "INSERT INTO daemon_state (key, value, updated_at) VALUES (?1, '1', ?2) \
         ON CONFLICT(key) DO UPDATE SET \
         value = CAST(CAST(daemon_state.value AS INTEGER) + 1 AS TEXT), \
         updated_at = excluded.updated_at",
        params![key, now_ms],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupReviveCandidateState {
    Pending,
    InProgress,
    Respawned,
    Adopted,
    Skipped,
    Failed,
}

impl StartupReviveCandidateState {
    pub fn is_unfinished(self) -> bool {
        matches!(self, Self::Pending | Self::InProgress)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InProgress => "in_progress",
            Self::Respawned => "respawned",
            Self::Adopted => "adopted",
            Self::Skipped => "skipped",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum StartupReviveNoticeStatus {
    #[default]
    None,
    Pending,
    Sent,
}

impl StartupReviveNoticeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Pending => "pending",
            Self::Sent => "sent",
        }
    }
}

/// Durable operator intent; observation of an exit never changes this choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessDesiredState {
    Running,
    OperatorStopped,
}

/// One durable supervision episode. Generation fences work admitted before stop/reset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessSupervision {
    pub desired: HarnessDesiredState,
    pub generation: u64,
    pub report: RuntimeSupervisionReport,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartupReviveCandidate {
    pub runtime_id: String,
    pub agent_id: String,
    pub session_id: String,
    pub harness: String,
    pub transport: String,
    pub state: StartupReviveCandidateState,
    pub attempts: u32,
    #[serde(default)]
    pub notice_status: StartupReviveNoticeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervision: Option<HarnessSupervision>,
}

impl StartupReviveCandidate {
    /// Publish current attempts without resetting the durable budget, intent, or generation.
    /// Legacy candidates acquire a first running episode; invalid/overflowed revisions refuse.
    pub fn supervision_transition(
        &mut self,
        state: RuntimeSupervisionState,
        reason: Option<RuntimeSupervisionReason>,
        limit: u32,
        now: i64,
        next_retry: Option<i64>,
    ) -> Result<RuntimeSupervisionReport, NexusError> {
        let revision = next_supervision_revision(self.supervision.as_ref())?;
        let report = RuntimeSupervisionReport {
            revision,
            state,
            restart_attempts: self.attempts,
            attempt_limit: limit,
            updated_at_ms: now,
            next_retry_at_ms: next_retry,
            reason,
        };
        report
            .validate()
            .map_err(|reason| NexusError::Store(reason.to_string()))?;
        match self.supervision.as_mut() {
            Some(supervision) => supervision.report = report.clone(),
            None => {
                self.supervision = Some(HarnessSupervision {
                    desired: HarnessDesiredState::Running,
                    generation: 1,
                    report: report.clone(),
                });
            }
        }
        Ok(report)
    }

    /// Deliberate one-shot operator admission resets a budget; generic tombstone clearing does not.
    pub fn explicit_supervision_reset(
        &mut self,
        limit: u32,
        now: i64,
    ) -> Result<RuntimeSupervisionReport, NexusError> {
        let generation = next_supervision_generation(self.supervision.as_ref())?;
        let revision = next_supervision_revision(self.supervision.as_ref())?;
        let report = RuntimeSupervisionReport {
            revision,
            state: RuntimeSupervisionState::Watching,
            restart_attempts: 0,
            attempt_limit: limit,
            updated_at_ms: now,
            next_retry_at_ms: None,
            reason: None,
        };
        report
            .validate()
            .map_err(|reason| NexusError::Store(reason.to_string()))?;
        self.attempts = 0;
        self.supervision = Some(HarnessSupervision {
            desired: HarnessDesiredState::Running,
            generation,
            report: report.clone(),
        });
        Ok(report)
    }

    fn stop_supervision_by_operator(&mut self, now: i64) -> Result<bool, NexusError> {
        let Some(supervision) = self.supervision.as_ref() else {
            return Ok(false);
        };
        if supervision.desired == HarnessDesiredState::OperatorStopped
            && supervision.report.state == RuntimeSupervisionState::Disabled
            && supervision.report.reason == Some(RuntimeSupervisionReason::OperatorStop)
        {
            return Ok(false);
        }
        let generation = next_supervision_generation(Some(supervision))?;
        let limit = supervision.report.attempt_limit;
        self.supervision_transition(
            RuntimeSupervisionState::Disabled,
            Some(RuntimeSupervisionReason::OperatorStop),
            limit,
            now,
            None,
        )?;
        let supervision = self
            .supervision
            .as_mut()
            .expect("existing supervision retained");
        supervision.desired = HarnessDesiredState::OperatorStopped;
        supervision.generation = generation;
        Ok(true)
    }

    /// Clear a prior `OperatorStop` supervision report on explicit operator clear/resume
    /// without resetting `attempts` or the retry budget, advancing `generation` and `revision`
    /// so Gateway's monotonic `supervision_revision` accepts the cleared report (T-1651).
    pub fn clear_supervision_operator_stop(
        &mut self,
        is_target_runtime: bool,
        now: i64,
    ) -> Result<Option<RuntimeSupervisionReport>, NexusError> {
        let Some(supervision) = self.supervision.as_ref() else {
            return Ok(None);
        };
        if supervision.desired != HarnessDesiredState::OperatorStopped
            && supervision.report.reason != Some(RuntimeSupervisionReason::OperatorStop)
        {
            return Ok(None);
        }
        let generation = next_supervision_generation(Some(supervision))?;
        let limit = supervision.report.attempt_limit;
        let (next_state, next_reason) = if is_target_runtime {
            (RuntimeSupervisionState::Watching, None)
        } else {
            (
                RuntimeSupervisionState::Disabled,
                Some(RuntimeSupervisionReason::Replaced),
            )
        };
        let report = self.supervision_transition(next_state, next_reason, limit, now, None)?;
        let supervision = self
            .supervision
            .as_mut()
            .expect("existing supervision retained");
        supervision.desired = HarnessDesiredState::Running;
        supervision.generation = generation;
        Ok(Some(report))
    }

    fn matches(&self, runtime_id: &str, agent_id: &str) -> bool {
        self.runtime_id == runtime_id || (!agent_id.is_empty() && self.agent_id == agent_id)
    }
}

fn next_supervision_revision(supervision: Option<&HarnessSupervision>) -> Result<u64, NexusError> {
    let Some(supervision) = supervision else {
        return Ok(1);
    };
    let revision = supervision.report.revision;
    if revision == 0 || revision >= MAX_RUNTIME_SUPERVISION_REVISION {
        return Err(NexusError::Store(
            "supervision revision exhausted or invalid".to_string(),
        ));
    }
    Ok(revision + 1)
}

fn next_supervision_generation(
    supervision: Option<&HarnessSupervision>,
) -> Result<u64, NexusError> {
    match supervision {
        None => Ok(1),
        Some(supervision) => supervision
            .generation
            .checked_add(1)
            .filter(|_| supervision.generation > 0)
            .ok_or_else(|| {
                NexusError::Store("supervision generation exhausted or invalid".to_string())
            }),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartupReviveState {
    pub boot_epoch: String,
    #[serde(default)]
    pub candidates: Vec<StartupReviveCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorStoppedEntry {
    pub runtime_id: String,
    pub agent_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartupReviveOperatorStopped {
    #[serde(default)]
    pub entries: Vec<OperatorStoppedEntry>,
}

impl StartupReviveOperatorStopped {
    pub fn contains(&self, runtime_id: &str, agent_id: &str) -> bool {
        self.entries
            .iter()
            .any(|e| e.runtime_id == runtime_id || (!agent_id.is_empty() && e.agent_id == agent_id))
    }

    pub fn insert(&mut self, runtime_id: &str, agent_id: &str) -> bool {
        if self
            .entries
            .iter()
            .any(|e| e.runtime_id == runtime_id && e.agent_id == agent_id)
        {
            return false;
        }
        self.entries.push(OperatorStoppedEntry {
            runtime_id: runtime_id.to_string(),
            agent_id: agent_id.to_string(),
        });
        true
    }

    pub fn remove(&mut self, runtime_id: &str, agent_id: Option<&str>) -> bool {
        let before = self.entries.len();
        let agent = agent_id.filter(|id| !id.is_empty());
        self.entries.retain(|e| {
            e.runtime_id != runtime_id
                && !agent.is_some_and(|id| !e.agent_id.is_empty() && e.agent_id == id)
        });
        self.entries.len() != before
    }
}

/// Persistence for process-local daemon state that needs a durable restart marker.
pub struct DaemonState<'a> {
    store: &'a Store,
}

impl<'a> DaemonState<'a> {
    pub fn new(store: &'a Store) -> Self {
        DaemonState { store }
    }

    /// Commit the boot marker even when the proxy ordinal is corrupt or exhausted. Only the
    /// known numeric validation failure degrades proxy discovery; database failures still abort
    /// and roll back both keys. Repeating the current marker never repairs or increments it.
    pub async fn set_boot_epoch(&self, epoch: &str, now: i64) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("set_boot_epoch")
            .await?;
        let result: Result<bool, NexusError> = async {
            let changed = get_raw_in_txn(&tx, "boot_epoch").await?.as_deref() != Some(epoch);
            let raw = get_raw_in_txn(&tx, CORE_EPOCH_KEY).await?;
            let (advance, unavailable) = match raw.as_deref() {
                None => (changed, !changed),
                Some(raw) => match parse_epoch(raw, MAX_CORE_EPOCH) {
                    Ok(value) if value < MAX_CORE_EPOCH => (
                        true,
                        if changed { value == MAX_CORE_EPOCH - 1 } else { value == 0 },
                    ),
                    // Keep the exact bad/exhausted numeric evidence; only discovery refuses it.
                    _ => (false, true),
                },
            };
            if changed {
                if advance { bump_epoch_in_txn(&tx, CORE_EPOCH_KEY, now).await?; }
                tx.execute(
                    "INSERT INTO daemon_state (key, value, updated_at) VALUES ('boot_epoch', ?1, ?2) \
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value, \
                     updated_at = excluded.updated_at",
                    params![epoch, now],
                ).await?;
            }
            Ok(unavailable)
        }.await;
        match result {
            Ok(unavailable) => {
                tx.commit().await?;
                if unavailable {
                    // The sole production caller runs once per startup. No raw values or secrets.
                    tracing::warn!(
                        "proxy discovery unavailable: daemon core epoch is invalid or exhausted"
                    );
                }
                Ok(())
            }
            Err(error) => {
                tx.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Ignore legacy, malformed and older-generation witnesses.
    pub async fn runtime_owner(
        &self,
        runtime_id: &str,
        epoch: &str,
    ) -> Result<Option<nexus_common::process_ids::RuntimeOwner>, NexusError> {
        let raw = self.get_raw(&format!("runtime_owner:{runtime_id}")).await?;
        Ok(raw
            .and_then(|s| serde_json::from_str::<(String, String)>(&s).ok())
            .filter(|(saved, _)| !epoch.is_empty() && saved == epoch)
            .and_then(|(_, proof)| serde_json::from_str(&proof).ok()))
    }

    pub async fn boot_epoch(&self) -> Result<Option<String>, NexusError> {
        self.get_raw("boot_epoch").await
    }

    pub async fn upgrade_boot_epoch(&self) -> Result<Option<String>, NexusError> {
        Ok(self
            .get_raw("startup_revive_upgrade_boot_epoch")
            .await?
            .filter(|v| !v.trim().is_empty()))
    }

    pub async fn set_upgrade_boot_epoch(&self, epoch: &str, now: i64) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("set_upgrade_boot_epoch")
            .await?;
        let res = tx
            .execute(
                "INSERT INTO daemon_state (key, value, updated_at) \
                 VALUES ('startup_revive_upgrade_boot_epoch', ?1, ?2) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value, \
                 updated_at = excluded.updated_at",
                params![epoch, now],
            )
            .await;
        match res {
            Ok(_) => {
                tx.commit().await?;
                Ok(())
            }
            Err(error) => {
                tx.rollback(&error).await?;
                Err(error)
            }
        }
    }

    pub async fn nexus_home_owner(&self) -> Result<Option<String>, NexusError> {
        Ok(self
            .get_raw("nexus_home_owner")
            .await?
            .filter(|v| !v.trim().is_empty()))
    }

    pub async fn set_nexus_home_owner(&self, home: &str, now: i64) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("set_nexus_home_owner")
            .await?;
        let res = tx
            .execute(
                "INSERT INTO daemon_state (key, value, updated_at) VALUES ('nexus_home_owner', ?1, ?2) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                params![home, now],
            )
            .await;
        match res {
            Ok(_) => {
                tx.commit().await?;
                Ok(())
            }
            Err(error) => {
                tx.rollback(&error).await?;
                Err(error)
            }
        }
    }

    pub async fn runtime_binding_epoch(&self, runtime_id: &str) -> Result<String, NexusError> {
        Ok(self
            .get_raw(&runtime_binding_epoch_key(runtime_id))
            .await?
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "0".to_string()))
    }

    /// Read the boot ordinal; missing/stored zero is unavailable and MAX is exhausted.
    /// This reader never advances, initializes or repairs an epoch.
    pub async fn current_core_epoch(&self) -> Result<u64, NexusError> {
        match self.get_raw(CORE_EPOCH_KEY).await? {
            None => Ok(0),
            Some(value) => {
                let epoch = parse_epoch(&value, MAX_CORE_EPOCH)?;
                if epoch == MAX_CORE_EPOCH {
                    return Err(NexusError::Store("daemon core epoch exhausted".into()));
                }
                Ok(epoch)
            }
        }
    }

    pub async fn startup_revive_state(&self) -> Result<Option<StartupReviveState>, NexusError> {
        self.get_raw(STARTUP_REVIVE_STATE_KEY)
            .await?
            .map(|raw| decode_json(STARTUP_REVIVE_STATE_KEY, &raw))
            .transpose()
    }

    pub async fn startup_revive_operator_stopped(
        &self,
    ) -> Result<StartupReviveOperatorStopped, NexusError> {
        self.get_raw(STARTUP_REVIVE_OPERATOR_STOPPED_KEY)
            .await?
            .map(|raw| decode_json(STARTUP_REVIVE_OPERATOR_STOPPED_KEY, &raw))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    /// Atomically read-modify-write both startup-revive keys in one `begin_identity_write_txn`.
    pub async fn mutate_startup_revive_tx<F, R>(
        &self,
        label: &str,
        now_ms: i64,
        mutate: F,
    ) -> Result<R, NexusError>
    where
        F: FnOnce(&mut Option<StartupReviveState>, &mut StartupReviveOperatorStopped) -> R,
    {
        self.mutate_startup_revive_checked_tx(label, now_ms, |state, stopped| {
            Ok(mutate(state, stopped))
        })
        .await
    }

    /// A fallible mutation aborts before either key is written; never commit an `Ok(Err(...))`.
    pub async fn mutate_startup_revive_checked_tx<F, R>(
        &self,
        label: &str,
        now_ms: i64,
        mutate: F,
    ) -> Result<R, NexusError>
    where
        F: FnOnce(
            &mut Option<StartupReviveState>,
            &mut StartupReviveOperatorStopped,
        ) -> Result<R, NexusError>,
    {
        Box::pin(self.mutate_startup_revive_and_intent_checked_tx(label, now_ms, None, mutate))
            .await
    }

    /// Optional intent metadata must never make an operator Stop, resume, or boot fail. Corrupt
    /// or exhausted records stay invalid (conditional recovery fails closed); tombstones still win.
    async fn mutate_startup_revive_and_intent_checked_tx<F, R>(
        &self,
        label: &str,
        now_ms: i64,
        intent: Option<(&str, &str, HarnessDesiredState, bool)>,
        mutate: F,
    ) -> Result<R, NexusError>
    where
        F: FnOnce(
            &mut Option<StartupReviveState>,
            &mut StartupReviveOperatorStopped,
        ) -> Result<R, NexusError>,
    {
        let txn = self.store.begin_identity_write_txn(label).await?;
        let res: Result<R, NexusError> = async {
            let mut state: Option<StartupReviveState> =
                get_raw_in_txn(&txn, STARTUP_REVIVE_STATE_KEY)
                    .await?
                    .map(|raw| decode_json(STARTUP_REVIVE_STATE_KEY, &raw))
                    .transpose()?;
            let mut stopped: StartupReviveOperatorStopped =
                get_raw_in_txn(&txn, STARTUP_REVIVE_OPERATOR_STOPPED_KEY)
                    .await?
                    .map(|raw| decode_json(STARTUP_REVIVE_OPERATOR_STOPPED_KEY, &raw))
                    .transpose()?
                    .unwrap_or_default();
            let (before_state, before_stopped) = (state.clone(), stopped.clone());
            let output = mutate(&mut state, &mut stopped)?;
            if state != before_state {
                match &state {
                    Some(plan) => {
                        write_json_in_txn(&txn, STARTUP_REVIVE_STATE_KEY, plan, now_ms).await?
                    }
                    None => {
                        txn.execute(
                            "DELETE FROM daemon_state WHERE key = ?1",
                            params![STARTUP_REVIVE_STATE_KEY],
                        )
                        .await?;
                    }
                }
            }
            if stopped != before_stopped {
                write_json_in_txn(&txn, STARTUP_REVIVE_OPERATOR_STOPPED_KEY, &stopped, now_ms)
                    .await?;
            }
            if let Some((rid, aid, desired, renew)) =
                intent.filter(|(_, aid, _, _)| !aid.is_empty())
            {
                let key = runtime_recovery_intent_key(rid);
                let raw = get_raw_in_txn(&txn, &key).await?;
                let before = raw
                    .as_deref()
                    .map(serde_json::from_str::<RuntimeRecoveryIntent>);
                // Native readiness of the canonical active owner, or a deliberate explicit
                // resume, chooses this session durably even when boot revival is disabled.
                let chooses_owner = if desired == HarnessDesiredState::Running {
                    if renew { true } else {
                        let mut rows = txn.query(
                            "SELECT runtime_id FROM agent_runtimes WHERE agent_id=?1 AND active=1 AND stopped_at IS NULL ORDER BY started_at DESC LIMIT 1",
                            params![aid],
                        ).await?;
                        rows.next().await.map_err(store_err)?.is_some_and(|row|
                            get_text(&row, 0).is_ok_and(|owner| owner == rid))
                    }
                } else { false };
                // A bad counter is not a veto on an explicit lifecycle action.
                let next = match before {
                    None => Some(RuntimeRecoveryIntent {
                        agent_id: aid.into(),
                        revision: 1,
                        desired,
                        native_absence: None,
                        superseded_by: None,
                    }),
                    Some(Ok(old)) if old.validate().is_ok() && old.agent_id == aid => {
                        if renew || old.desired != desired || (chooses_owner && old.superseded_by.is_some()) {
                            Some(RuntimeRecoveryIntent {
                                revision: old.revision + 1,
                                desired,
                                native_absence: None,
                                superseded_by: if chooses_owner { None } else { old.superseded_by.clone() },
                                ..old
                            })
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                if let Some(next) = next {
                    write_json_in_txn(&txn, &key, &next, now_ms).await?;
                }
                if chooses_owner {
                    let mut rows = txn.query(
                        "SELECT d.key,d.value FROM daemon_state d JOIN agent_runtimes r ON d.key=?1||r.runtime_id WHERE r.agent_id=?2 AND r.runtime_id<>?3",
                        params![RUNTIME_RECOVERY_INTENT_PREFIX, aid, rid],
                    ).await?;
                    let mut replaced = Vec::new();
                    while let Some(row) = rows.next().await.map_err(store_err)? {
                        let (Ok(old_key), Ok(old_raw)) = (get_text(&row, 0), get_text(&row, 1)) else { continue };
                        let Ok(mut old) = serde_json::from_str::<RuntimeRecoveryIntent>(&old_raw) else { continue };
                        // Optional malformed/exhausted metadata cannot veto an explicit action.
                        if old.validate().is_err() || old.agent_id != aid || old.superseded_by.as_deref() == Some(rid) { continue; }
                        old.revision += 1;
                        old.native_absence = None;
                        old.superseded_by = Some(rid.to_string());
                        replaced.push((old_key, old));
                    }
                    drop(rows);
                    for (old_key, old) in replaced {
                        write_json_in_txn(&txn, &old_key, &old, now_ms).await?;
                    }
                }
            }
            Ok(output)
        }
        .await;
        match res {
            Ok(output) => {
                txn.commit().await?;
                Ok(output)
            }
            Err(err) => {
                let _ = txn.rollback(&err).await;
                Err(err)
            }
        }
    }

    pub async fn runtime_recovery_intent(
        &self,
        runtime_id: &str,
    ) -> Result<Option<RuntimeRecoveryIntent>, NexusError> {
        let intent = self
            .get_raw(&runtime_recovery_intent_key(runtime_id))
            .await?
            .map(|raw| decode_json::<RuntimeRecoveryIntent>("runtime recovery intent", &raw))
            .transpose()?;
        if let Some(intent) = &intent {
            intent.validate()?;
        }
        Ok(intent)
    }

    /// Native readiness enrolls intent regardless of boot-revive configuration. A stop is never
    /// cleared, and an existing running revision/budget is never renewed by ordinary readiness.
    pub async fn enroll_runtime_recovery_intent(
        &self,
        runtime_id: &str,
        agent_id: &str,
        now_ms: i64,
    ) -> Result<(), NexusError> {
        Box::pin(self.mutate_startup_revive_and_intent_checked_tx(
            "recovery_intent_enroll",
            now_ms,
            Some((runtime_id, agent_id, HarnessDesiredState::Running, false)),
            |_, stopped| {
                if stopped.contains(runtime_id, agent_id) {
                    return Err(NexusError::Invalid("runtime is operator stopped".into()));
                }
                Ok(())
            },
        ))
        .await
    }

    /// Single-use conditional admission in the same identity transaction as stop intent. Caller
    /// holds the canonical lifecycle lease and spawn reservation and has verified native absence.
    pub async fn claim_runtime_recovery(
        &self,
        runtime_id: &str,
        agent_id: &str,
        expected_revision: u64,
        now_ms: i64,
    ) -> Result<u64, NexusError> {
        let txn = self
            .store
            .begin_identity_write_txn("runtime_recovery_claim")
            .await?;
        let result: Result<u64, NexusError> = async {
            if expected_revision == 0 || expected_revision >= MAX_RUNTIME_SUPERVISION_REVISION {
                return Err(NexusError::Invalid("invalid recovery revision".into()));
            }
            let stopped: StartupReviveOperatorStopped =
                get_raw_in_txn(&txn, STARTUP_REVIVE_OPERATOR_STOPPED_KEY)
                    .await?
                    .map(|raw| decode_json(STARTUP_REVIVE_OPERATOR_STOPPED_KEY, &raw))
                    .transpose()?
                    .unwrap_or_default();
            let key = runtime_recovery_intent_key(runtime_id);
            let mut intent: RuntimeRecoveryIntent = get_raw_in_txn(&txn, &key)
                .await?
                .ok_or_else(|| NexusError::Invalid("runtime has no managed running intent".into()))
                .and_then(|raw| decode_json("runtime recovery intent", &raw))?;
            intent.validate()?;
            if stopped.contains(runtime_id, agent_id)
                || intent.agent_id != agent_id
                || intent.desired != HarnessDesiredState::Running
                || intent.superseded_by.is_some()
                || intent.revision != expected_revision
            {
                return Err(NexusError::Invalid(
                    "runtime recovery intent changed or was stopped".into(),
                ));
            }
            intent.revision += 1;
            intent.native_absence = None;
            write_json_in_txn(&txn, &key, &intent, now_ms).await?;
            Ok(intent.revision)
        }
        .await;
        match result {
            Ok(revision) => {
                txn.commit().await?;
                Ok(revision)
            }
            Err(error) => {
                let _ = txn.rollback(&error).await;
                Err(error)
            }
        }
    }

    /// Attest cleanup of this exact unpublished native owner. Admission/publication still use
    /// the existing lifecycle lease; this transaction independently fences Stop, intent and
    /// process-binding epochs. An uncertain or stale cleanup never becomes absence evidence.
    pub async fn attest_runtime_native_absence(
        &self,
        runtime_id: &str,
        agent_id: &str,
        expected_revision: u64,
        expected_binding_epoch: &str,
        now_ms: i64,
    ) -> Result<bool, NexusError> {
        let txn = self
            .store
            .begin_identity_write_txn("runtime_native_absence")
            .await?;
        let result: Result<bool, NexusError> = async {
            let stopped: StartupReviveOperatorStopped =
                get_raw_in_txn(&txn, STARTUP_REVIVE_OPERATOR_STOPPED_KEY)
                    .await?
                    .map(|raw| decode_json(STARTUP_REVIVE_OPERATOR_STOPPED_KEY, &raw))
                    .transpose()?
                    .unwrap_or_default();
            let key = runtime_recovery_intent_key(runtime_id);
            let Some(raw) = get_raw_in_txn(&txn, &key).await? else {
                return Ok(false);
            };
            let mut intent: RuntimeRecoveryIntent = decode_json("runtime recovery intent", &raw)?;
            intent.validate()?;
            let binding_epoch = get_raw_in_txn(&txn, &runtime_binding_epoch_key(runtime_id))
                .await?
                .unwrap_or_else(|| "0".into());
            if stopped.contains(runtime_id, agent_id)
                || intent.agent_id != agent_id
                || intent.desired != HarnessDesiredState::Running
                || intent.superseded_by.is_some()
                || intent.revision != expected_revision
                || binding_epoch != expected_binding_epoch
            {
                return Ok(false);
            }
            intent.native_absence = Some(RuntimeNativeAbsence {
                intent_revision: expected_revision,
                binding_epoch,
            });
            write_json_in_txn(&txn, &key, &intent, now_ms).await?;
            Ok(true)
        }
        .await;
        match result {
            Ok(changed) => {
                txn.commit().await?;
                Ok(changed)
            }
            Err(error) => {
                let _ = txn.rollback(&error).await;
                Err(error)
            }
        }
    }

    pub async fn update_startup_revive_state<F, R>(
        &self,
        label: &str,
        now_ms: i64,
        mutate: F,
    ) -> Result<R, NexusError>
    where
        F: FnOnce(&mut Option<StartupReviveState>) -> R,
    {
        self.mutate_startup_revive_tx(label, now_ms, |state, _| mutate(state))
            .await
    }

    /// Atomically record operator stop AND mark matching active candidates `skipped(operator_stopped)`.
    pub async fn record_startup_revive_operator_stop(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        now_ms: i64,
    ) -> Result<bool, NexusError> {
        let agent = agent_id.unwrap_or_default();
        Box::pin(self.mutate_startup_revive_and_intent_checked_tx(
            "startup_revive_operator_stop",
            now_ms,
            Some((
                runtime_id,
                agent,
                HarnessDesiredState::OperatorStopped,
                true,
            )),
            |state, stopped| {
                let mut changed = stopped.insert(runtime_id, agent);
                if let Some(plan) = state.as_mut() {
                    for c in &mut plan.candidates {
                        if c.matches(runtime_id, agent) {
                            c.stop_supervision_by_operator(now_ms)?;
                            c.state = StartupReviveCandidateState::Skipped;
                            c.notice_status = StartupReviveNoticeStatus::None;
                            c.reason_code = Some("operator_stopped".to_string());
                            changed = true;
                        }
                    }
                }
                Ok(changed)
            },
        ))
        .await
    }

    /// Atomically clear operator-stop tombstone on explicit operator launch/resume.
    pub async fn clear_startup_revive_operator_stop(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        now_ms: i64,
    ) -> Result<bool, NexusError> {
        let agent = agent_id.unwrap_or_default();
        Box::pin(self.mutate_startup_revive_and_intent_checked_tx(
            "startup_revive_operator_clear",
            now_ms,
            Some((runtime_id, agent, HarnessDesiredState::Running, true)),
            |state, stopped| {
                let mut changed = stopped.remove(runtime_id, agent_id);
                if let Some(plan) = state.as_mut() {
                    for c in &mut plan.candidates {
                        if !c.matches(runtime_id, agent) {
                            continue;
                        }
                        if c.state.is_unfinished() {
                            c.state = StartupReviveCandidateState::Skipped;
                            c.notice_status = StartupReviveNoticeStatus::None;
                            c.reason_code = Some(if c.runtime_id == runtime_id {
                                "resumed_by_operator".to_string()
                            } else {
                                "replaced".to_string()
                            });
                            changed = true;
                        } else if c.state == StartupReviveCandidateState::Failed
                            && c.runtime_id == runtime_id
                        {
                            c.state = StartupReviveCandidateState::Skipped;
                            c.notice_status = StartupReviveNoticeStatus::None;
                            c.reason_code = Some("resumed_by_operator".to_string());
                            changed = true;
                        } else if c.runtime_id != runtime_id
                            && c.notice_status == StartupReviveNoticeStatus::Pending
                        {
                            c.notice_status = StartupReviveNoticeStatus::None;
                            changed = true;
                        }
                    }
                }
                Ok(changed)
            },
        ))
        .await
    }

    /// Only an explicitly recorded empty launch can be reopened without native history.
    /// Older runtimes and incomplete state keep their exact-resume requirement.
    pub async fn awaiting_first_input(&self, session: &str) -> Result<bool, NexusError> {
        Ok(self
            .get_raw(&format!("awaiting_first_input:{session}"))
            .await?
            .as_deref()
            == Some("1"))
    }

    pub async fn set_awaiting_first_input(
        &self,
        session: &str,
        empty: bool,
    ) -> Result<(), NexusError> {
        let key = format!("awaiting_first_input:{session}");
        let tx = self.store.begin_identity_write_txn("first_input").await?;
        let result = if empty {
            tx.execute(
                "INSERT OR IGNORE INTO daemon_state (key, value, updated_at) VALUES (?1, '1', ?2)",
                params![key, nexus_common::now()],
            )
            .await
        } else {
            tx.execute("DELETE FROM daemon_state WHERE key = ?1", params![key])
                .await
        };
        match result {
            Ok(_) => tx.commit().await,
            Err(error) => {
                let _ = tx.rollback(&error).await;
                Err(error)
            }
        }
    }

    pub(crate) async fn get_raw(&self, key: &str) -> Result<Option<String>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT value FROM daemon_state WHERE key = ?1",
                params![key],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(get_text(&row, 0)?)),
            None => Ok(None),
        }
    }
}

fn decode_json<T: DeserializeOwned>(key: &str, raw: &str) -> Result<T, NexusError> {
    serde_json::from_str(raw).map_err(|err| NexusError::Store(format!("decode {key}: {err}")))
}

async fn get_raw_in_txn(txn: &WriteTxn, key: &str) -> Result<Option<String>, NexusError> {
    let mut rows = txn
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1",
            params![key],
        )
        .await?;
    match rows.next().await.map_err(store_err)? {
        Some(row) => Ok(Some(get_text(&row, 0)?)),
        None => Ok(None),
    }
}

async fn write_json_in_txn<T: Serialize>(
    txn: &WriteTxn,
    key: &str,
    value: &T,
    now_ms: i64,
) -> Result<(), NexusError> {
    let encoded = serde_json::to_string(value)
        .map_err(|err| NexusError::Store(format!("encode {key}: {err}")))?;
    txn.execute(
        "INSERT INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        params![key, encoded, now_ms],
    )
    .await?;
    Ok(())
}

/// Keep the first unknown delivery outcome on the identity volume for operator review.
pub async fn record_delivery_unknown(
    store: &Store,
    message_id: &str,
    session: &str,
    harness: &str,
    reason: &str,
) -> Result<(), NexusError> {
    tracing::warn!(%message_id, %session, %harness, %reason, "input delivery outcome unknown");
    let value = serde_json::json!({
        "messageId": message_id,
        "session": session,
        "harness": harness,
        "reason": reason,
    });
    let key = format!(
        "delivery_unknown:{}",
        serde_json::json!([session, message_id])
    );
    store
        .execute_identity_parameterized_write(
            "audit_delivery_unknown",
            "INSERT OR IGNORE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
            params![key, value.to_string(), nexus_common::now()],
        )
        .await?;
    Ok(())
}

/// Private receipt ownership that survives a daemon exit while a Lens prompt is in flight.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct PendingPromptReceipt {
    pub command_id: String,
    pub attempt: i64,
    pub message_id: String,
    pub session: String,
    pub harness: String,
}

impl PendingPromptReceipt {
    pub async fn arm(&self, store: &Store) -> Result<(), NexusError> {
        let value = serde_json::to_string(self).map_err(crate::error::store_msg)?;
        store
            .execute_identity_parameterized_write(
                "arm_prompt_receipt",
                "INSERT INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                params![self.key(), value, nexus_common::now()],
            )
            .await?;
        Ok(())
    }

    fn key(&self) -> String {
        prompt_receipt_key(&self.command_id, self.attempt)
    }

    pub async fn clear(&self, store: &Store) -> Result<(), NexusError> {
        clear_prompt_receipt(store, &self.command_id, self.attempt).await
    }
}

fn prompt_receipt_key(command_id: &str, attempt: i64) -> String {
    format!("prompt_receipt:{attempt}:{command_id}")
}

pub async fn clear_prompt_receipt(
    store: &Store,
    command_id: &str,
    attempt: i64,
) -> Result<(), NexusError> {
    store
        .execute_identity_parameterized_write(
            "clear_prompt_receipt",
            "DELETE FROM daemon_state WHERE key = ?1",
            params![prompt_receipt_key(command_id, attempt)],
        )
        .await?;
    Ok(())
}

/// When the old owner stops, settle its outstanding writes as private unknown outcomes.
pub async fn recover_prompt_receipts(store: &Store) -> Result<u64, NexusError> {
    settle_unconfirmed_prompt_receipts(store, None).await
}

pub(crate) async fn settle_unconfirmed_prompt_receipts(
    store: &Store,
    expired_by: Option<i64>,
) -> Result<u64, NexusError> {
    let mut pending = Vec::new();
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key GLOB 'prompt_receipt:*'
             AND (?1 IS NULL OR EXISTS (
                 SELECT 1 FROM command_intents c
                 WHERE c.status = 'claimed' AND c.lease_until <= ?1
                   AND daemon_state.key = 'prompt_receipt:' || c.attempts || ':' || c.command_id
             ))",
            params![expired_by],
        )
        .await
        .map_err(store_err)?;
    while let Some(row) = rows.next().await.map_err(store_err)? {
        let value = get_text(&row, 0)?;
        let receipt: PendingPromptReceipt =
            serde_json::from_str(&value).map_err(crate::error::store_msg)?;
        pending.push(receipt);
    }
    drop(rows);
    let commands = crate::repos::CommandIntents::new(store);
    let reason = if expired_by.is_some() {
        "prompt lease expired before the native input receipt settled"
    } else {
        "daemon stopped before the native input receipt settled"
    };
    let mut settled = 0;
    for receipt in pending {
        let already_reopened = commands.get(&receipt.command_id).await?.is_some_and(|row| {
            row.attempts > receipt.attempt || row.status == "pending" || row.status == "cancelled"
        });
        if !already_reopened {
            record_delivery_unknown(
                store,
                &receipt.message_id,
                &receipt.session,
                &receipt.harness,
                reason,
            )
            .await?;
            let result = serde_json::json!({
                "accepted": true, "delivered": false, "receipt": "transport_written",
                "sessionId": receipt.session, "clientMessageId": receipt.message_id,
            });
            // A completed native queue acknowledgement keeps its last observed state.
            settled += store.execute_identity_parameterized_write(
                "settle_recovered_prompt_receipt",
                "UPDATE command_intents SET status = 'done', result_json = ?3, error_json = NULL,
                     completed_at = ?4, lease_until = NULL, revision = revision + 1
                 WHERE command_id = ?1 AND attempts = ?2 AND kind = 'harness.prompt'
                   AND status = 'claimed' AND started_at IS NOT NULL",
                params![receipt.command_id.as_str(), receipt.attempt, result.to_string(), nexus_common::now()],
            ).await?;
        }
        receipt.clear(store).await?;
    }
    if settled > 0 {
        store.events().command_intent_completed().signal();
    }
    Ok(settled)
}

/// Durable key storing structured termination marks written before Nexus signals a process to exit.
pub const TERMINATION_MARKS_KEY: &str = "termination_marks";

/// Prefix for per-agent away summary counters stored in `daemon_state`.
pub const AWAY_SUMMARY_KEY_PREFIX: &str = "away_summary:";

/// Reason recorded before Nexus sends any key or signal to end an agent process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminationReason {
    Stop,
    Switch,
    Restart,
    Update,
    OperatorExit,
}

impl TerminationReason {
    /// Returns `true` only when the exit is an intentional stop that must not auto-restart.
    pub fn is_stop_on_purpose(self) -> bool {
        matches!(self, Self::Stop | Self::OperatorExit)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::Switch => "switch",
            Self::Restart => "restart",
            Self::Update => "update",
            Self::OperatorExit => "operator_exit",
        }
    }
}

/// Structured record persisted before Nexus terminates an agent session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminationMark {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub session_id: String,
    pub reason: TerminationReason,
    pub source: String,
    pub trace_id: String,
    pub recorded_at: i64,
}

/// Result of classifying a process exit against termination marks and shutdown state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitClassification {
    /// Operator intentionally stopped or exited the agent; never treat as crash or auto-restart.
    StoppedOnPurpose,
    /// Nexus ended the process for a planned switch, restart, or update; bring back as planned.
    PlannedReplacement,
    /// Host or daemon shutdown caused the exit; never treat as a stop on purpose.
    DaemonOrHostShutdown,
    /// Unmarked exit; treat as a crash and auto-resume.
    Crash,
}

/// Classify a process exit. Host/daemon shutdown is never a stop on purpose.
pub fn classify_exit_outcome(
    mark: Option<&TerminationMark>,
    is_daemon_or_host_shutdown: bool,
) -> ExitClassification {
    if is_daemon_or_host_shutdown {
        return ExitClassification::DaemonOrHostShutdown;
    }
    match mark {
        Some(m) if m.reason.is_stop_on_purpose() => ExitClassification::StoppedOnPurpose,
        Some(_) => ExitClassification::PlannedReplacement,
        None => ExitClassification::Crash,
    }
}

/// Compact description of a directly addressed message received while an agent was away.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AwayDirectItem {
    pub from: String,
    pub preview: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

/// Per-agent summary of activity accumulated while the agent was away (not stopped on purpose).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AwaySummary {
    #[serde(default)]
    pub direct_items: Vec<AwayDirectItem>,
    #[serde(default)]
    pub other_channel_messages: u64,
    #[serde(default)]
    pub channels: std::collections::BTreeSet<String>,
    #[serde(default)]
    pub notices: u64,
}

impl AwaySummary {
    /// Returns `true` when nothing was missed while away.
    pub fn is_empty(&self) -> bool {
        self.direct_items.is_empty() && self.other_channel_messages == 0 && self.notices == 0
    }

    /// Summary alone must never wake an idle turn; only directly addressed items do.
    pub fn should_wake_idle_turn(&self) -> bool {
        !self.direct_items.is_empty()
    }

    /// Format one plain-words summary message, or `None` when nothing is waiting.
    pub fn format_summary(&self) -> Option<String> {
        if self.is_empty() {
            return None;
        }
        let mut parts = Vec::new();
        let direct_count = self.direct_items.len();
        if direct_count > 0 {
            let word = if direct_count == 1 {
                "message"
            } else {
                "messages"
            };
            parts.push(format!("{direct_count} {word} for you"));
        }
        if self.other_channel_messages > 0 {
            let ch_count = self.channels.len().max(1);
            let ch_word = if ch_count == 1 { "channel" } else { "channels" };
            parts.push(format!(
                "{} others in {ch_count} {ch_word}",
                self.other_channel_messages
            ));
        }
        if self.notices > 0 {
            let word = if self.notices == 1 {
                "notice"
            } else {
                "notices"
            };
            parts.push(format!("{} {word}", self.notices));
        }
        let mut out = format!("While you were away: {}.", parts.join(", "));
        if !self.direct_items.is_empty() {
            out.push('\n');
            for item in self.direct_items.iter().take(10) {
                let scope_note = item
                    .channel
                    .as_deref()
                    .map(|c| format!(" (in {c})"))
                    .unwrap_or_default();
                out.push_str(&format!("- {}{scope_note}: {}\n", item.from, item.preview));
            }
            if self.direct_items.len() > 10 {
                out.push_str(&format!(
                    "- ...and {} more direct messages\n",
                    self.direct_items.len() - 10
                ));
            }
        }
        if self.other_channel_messages > 0 || self.notices > 0 {
            out.push_str("Use inbox or history to read the rest.");
        }
        Some(out.trim_end().to_string())
    }
}

fn away_summary_key(agent_id: &str) -> String {
    format!("{AWAY_SUMMARY_KEY_PREFIX}{agent_id}")
}

fn first_line_preview(body: &str) -> String {
    let first = body.lines().find(|l| !l.trim().is_empty()).unwrap_or("");
    let trimmed = first.trim();
    if trimmed.chars().count() > 120 {
        let mut s: String = trimmed.chars().take(117).collect();
        s.push_str("...");
        s
    } else {
        trimmed.to_string()
    }
}

impl<'a> DaemonState<'a> {
    async fn set_raw(&self, key: &str, value: &str, now_ms: i64) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("daemon_state_set_raw")
            .await?;
        let res = tx
            .execute(
                "INSERT INTO daemon_state (key, value, updated_at) \
                 VALUES (?1, ?2, ?3) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value, \
                 updated_at = excluded.updated_at",
                params![key, value, now_ms],
            )
            .await;
        match res {
            Ok(_) => tx.commit().await,
            Err(err) => {
                let err = NexusError::from(err);
                let _ = tx.rollback(&err).await;
                Err(err)
            }
        }
    }

    /// Persist a structured termination mark before Nexus sends a key or signal to end a process.
    pub async fn record_termination_mark(&self, mark: &TerminationMark) -> Result<(), NexusError> {
        let mut marks: std::collections::BTreeMap<String, TerminationMark> = self
            .get_raw(TERMINATION_MARKS_KEY)
            .await?
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        marks.insert(mark.session_id.clone(), mark.clone());
        let json = serde_json::to_string(&marks)
            .map_err(|e| NexusError::Store(format!("serialize termination marks: {e}")))?;
        self.set_raw(TERMINATION_MARKS_KEY, &json, mark.recorded_at)
            .await
    }

    /// Look up a termination mark by session id (falling back to most recent matching agent id).
    pub async fn get_termination_mark(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
    ) -> Result<Option<TerminationMark>, NexusError> {
        let Some(raw) = self.get_raw(TERMINATION_MARKS_KEY).await? else {
            return Ok(None);
        };
        let marks: std::collections::BTreeMap<String, TerminationMark> =
            serde_json::from_str(&raw).unwrap_or_default();
        if let Some(mark) = marks.get(session_id) {
            return Ok(Some(mark.clone()));
        }
        if let Some(aid) = agent_id.filter(|a| !a.is_empty()) {
            let found = marks
                .values()
                .filter(|m| m.agent_id.as_deref() == Some(aid))
                .max_by_key(|m| m.recorded_at)
                .cloned();
            return Ok(found);
        }
        Ok(None)
    }

    /// Clear a termination mark after the exit has been classified or the agent restarted.
    pub async fn clear_termination_mark(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        now_ms: i64,
    ) -> Result<bool, NexusError> {
        let Some(raw) = self.get_raw(TERMINATION_MARKS_KEY).await? else {
            return Ok(false);
        };
        let mut marks: std::collections::BTreeMap<String, TerminationMark> =
            serde_json::from_str(&raw).unwrap_or_default();
        let before = marks.len();
        marks.remove(session_id);
        if let Some(aid) = agent_id.filter(|a| !a.is_empty()) {
            marks.retain(|_, m| m.agent_id.as_deref() != Some(aid));
        }
        if marks.len() == before {
            return Ok(false);
        }
        let json = serde_json::to_string(&marks)
            .map_err(|e| NexusError::Store(format!("serialize termination marks: {e}")))?;
        self.set_raw(TERMINATION_MARKS_KEY, &json, now_ms).await?;
        Ok(true)
    }

    /// Record a directly addressed message in an away agent's summary.
    pub async fn record_away_direct_item(
        &self,
        agent_id: &str,
        from: &str,
        body: &str,
        channel: Option<&str>,
        now_ms: i64,
    ) -> Result<(), NexusError> {
        let mut summary = self.peek_away_summary(agent_id).await?;
        summary.direct_items.push(AwayDirectItem {
            from: from.to_string(),
            preview: first_line_preview(body),
            channel: channel.map(str::to_string),
        });
        let json = serde_json::to_string(&summary)
            .map_err(|e| NexusError::Store(format!("serialize away summary: {e}")))?;
        self.set_raw(&away_summary_key(agent_id), &json, now_ms)
            .await
    }

    /// Record an unaddressed channel message or notice in an away agent's summary.
    pub async fn record_away_other_item(
        &self,
        agent_id: &str,
        channel: Option<&str>,
        is_notice: bool,
        now_ms: i64,
    ) -> Result<(), NexusError> {
        let mut summary = self.peek_away_summary(agent_id).await?;
        if is_notice {
            summary.notices = summary.notices.saturating_add(1);
        } else {
            summary.other_channel_messages = summary.other_channel_messages.saturating_add(1);
            if let Some(ch) = channel.filter(|c| !c.trim().is_empty()) {
                summary.channels.insert(ch.to_string());
            }
        }
        let json = serde_json::to_string(&summary)
            .map_err(|e| NexusError::Store(format!("serialize away summary: {e}")))?;
        self.set_raw(&away_summary_key(agent_id), &json, now_ms)
            .await
    }

    /// Read the current away summary without clearing it.
    pub async fn peek_away_summary(&self, agent_id: &str) -> Result<AwaySummary, NexusError> {
        let Some(raw) = self.get_raw(&away_summary_key(agent_id)).await? else {
            return Ok(AwaySummary::default());
        };
        serde_json::from_str(&raw)
            .map_err(|e| NexusError::Store(format!("parse away summary: {e}")))
    }

    /// Atomically return and clear an agent's away summary on return.
    pub async fn take_away_summary(
        &self,
        agent_id: &str,
        now_ms: i64,
    ) -> Result<AwaySummary, NexusError> {
        let summary = self.peek_away_summary(agent_id).await?;
        if !summary.is_empty() {
            self.set_raw(&away_summary_key(agent_id), "{}", now_ms)
                .await?;
        }
        Ok(summary)
    }

    /// Persist or update a session's active quota exhaustion record (including absolute reset time
    /// when known) in its own per-session `daemon_state` row inside an identity write transaction
    /// so concurrent resets across sessions never read-modify-write or clobber one another.
    pub async fn upsert_quota_exhausted(
        &self,
        record: &PersistedQuotaExhausted,
        now_ms: i64,
    ) -> Result<(), NexusError> {
        let key = quota_exhausted_state_key(&record.session_id);
        let json = serde_json::to_string(record)
            .map_err(|e| NexusError::Store(format!("serialize quota exhausted state: {e}")))?;
        let tx = self
            .store
            .begin_identity_write_txn("upsert_quota_exhausted")
            .await?;
        let res = tx
            .execute(
                "INSERT INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value, \
                 updated_at = excluded.updated_at",
                params![key, json, now_ms],
            )
            .await;
        match res {
            Ok(_) => {
                tx.commit().await?;
                Ok(())
            }
            Err(error) => {
                let _ = tx.rollback(&error).await;
                Err(error)
            }
        }
    }

    /// Return all persisted quota exhaustion records across sessions.
    pub async fn list_quota_exhausted(&self) -> Result<Vec<PersistedQuotaExhausted>, NexusError> {
        let mut by_session: std::collections::BTreeMap<String, PersistedQuotaExhausted> =
            std::collections::BTreeMap::new();
        if let Some(raw) = self.get_raw(QUOTA_EXHAUSTED_STATE_KEY).await? {
            if let Ok(legacy) =
                serde_json::from_str::<std::collections::BTreeMap<String, PersistedQuotaExhausted>>(
                    &raw,
                )
            {
                by_session.extend(legacy);
            }
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT value FROM daemon_state \
                 WHERE key >= 'quota_exhausted_state:' AND key < 'quota_exhausted_state;' \
                 ORDER BY key ASC",
                (),
            )
            .await
            .map_err(store_err)?;
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let raw = get_text(&row, 0)?;
            if let Ok(rec) = serde_json::from_str::<PersistedQuotaExhausted>(&raw) {
                by_session.insert(rec.session_id.clone(), rec);
            }
        }
        Ok(by_session.into_values().collect())
    }

    /// Remove a session's persisted quota exhaustion record atomically inside an identity write
    /// transaction without touching any other session's row.
    pub async fn remove_quota_exhausted(
        &self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<bool, NexusError> {
        let key = quota_exhausted_state_key(session_id);
        let tx = self
            .store
            .begin_identity_write_txn("remove_quota_exhausted")
            .await?;
        let res: Result<bool, NexusError> = async {
            let deleted = tx
                .execute("DELETE FROM daemon_state WHERE key = ?1", params![key])
                .await?;
            let mut removed = deleted > 0;
            if let Some(raw) = get_raw_in_txn(&tx, QUOTA_EXHAUSTED_STATE_KEY).await? {
                let mut legacy: std::collections::BTreeMap<String, PersistedQuotaExhausted> =
                    serde_json::from_str(&raw).unwrap_or_default();
                if legacy.remove(session_id).is_some() {
                    removed = true;
                    if legacy.is_empty() {
                        tx.execute(
                            "DELETE FROM daemon_state WHERE key = ?1",
                            params![QUOTA_EXHAUSTED_STATE_KEY],
                        )
                        .await?;
                    } else {
                        write_json_in_txn(&tx, QUOTA_EXHAUSTED_STATE_KEY, &legacy, now_ms).await?;
                    }
                }
            }
            Ok(removed)
        }
        .await;
        match res {
            Ok(removed) => {
                tx.commit().await?;
                Ok(removed)
            }
            Err(error) => {
                let _ = tx.rollback(&error).await;
                Err(error)
            }
        }
    }
}
