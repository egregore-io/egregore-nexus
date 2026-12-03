//! Bounded record-before-key continuity for the one automatic Enter allowed per bus message.
//! Uses the existing persistent daemon_state authority; no message bodies or runtime policy.

use crate::{
    error::store_msg,
    state::{Store, WriteTxn},
};
use libsql::params;
use nexus_common::NexusError;
use serde::{Deserialize, Serialize};

const MESSAGE_PREFIX: &str = "bus_paste_message:";
const CLAIM_PREFIX: &str = "bus_paste_claim:";
pub const MAX_RECOVERY_MESSAGES: usize = 10_000;
pub const MAX_RECOVERY_BATCH: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PasteRetryClaim {
    pub runtime_id: String,
    pub message_ids: Vec<String>,
    pub owner: String,
    pub human_sequence: u64,
    pub cols: u16,
    pub rows: u16,
    pub at_ms: i64,
}

impl PasteRetryClaim {
    pub fn id(&self) -> String {
        format!("{}:{}", self.owner, self.at_ms)
    }
    fn validate(&self) -> Result<(), NexusError> {
        let bounded_id = |value: &str| {
            !value.is_empty()
                && value.len() <= 128
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        };
        let unique: std::collections::HashSet<_> = self.message_ids.iter().collect();
        if !bounded_id(&self.runtime_id)
            || !bounded_id(&self.owner)
            || self.at_ms < 0
            || self.cols == 0
            || self.rows == 0
            || self.message_ids.is_empty()
            || self.message_ids.len() > MAX_RECOVERY_BATCH
            || unique.len() != self.message_ids.len()
            || self
                .message_ids
                .iter()
                .any(|id| !id.starts_with("m_") || !bounded_id(id))
        {
            return Err(invalid("invalid bus paste recovery identity"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PasteRetryOutcome {
    NotNeeded,
    Claimed,
    EnterSent,
    Accepted,
    Aborted,
    Uncertain,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PasteRetryRecord {
    pub claim: PasteRetryClaim,
    pub agent_id: String,
    pub agent_name: Option<String>,
    pub outcome: PasteRetryOutcome,
    pub updated_at_ms: i64,
    pub notice_accepted: bool,
}

pub struct BusPasteRecoveries<'a> {
    store: &'a Store,
}

impl<'a> BusPasteRecoveries<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    /// All IDs are claimed atomically, before any recovery key. A prior claim, even aborted,
    /// forbids another automatic Enter across restarts and runtime replacement. At capacity,
    /// refuse new keys; never silently prune the once-only evidence.
    pub async fn claim(&self, claim: PasteRetryClaim) -> Result<PasteRetryRecord, NexusError> {
        claim.validate()?;
        let txn = self
            .store
            .begin_identity_write_txn("bus_paste_recovery_claim")
            .await?;
        let result = async {
            let mut rows = txn.query("SELECT r.agent_id, a.name FROM agent_runtimes r JOIN agents a ON a.agent_id=r.agent_id WHERE r.runtime_id=?1 AND r.active=1 AND r.stopped_at IS NULL", params![claim.runtime_id.clone()]).await?;
            let row = rows.next().await.map_err(store_msg)?.ok_or_else(|| invalid("bus paste runtime is no longer active"))?;
            let agent_id: String = row.get(0).map_err(store_msg)?;
            let agent_name: Option<String> = row.get(1).map_err(store_msg)?;
            drop(rows);
            let mut rows = txn.query("SELECT count(*) FROM daemon_state WHERE key GLOB 'bus_paste_message:*'", ()).await?;
            let count: i64 = rows.next().await.map_err(store_msg)?.ok_or_else(|| invalid("missing recovery capacity"))?.get(0).map_err(store_msg)?;
            drop(rows);
            if count < 0 || count as usize + claim.message_ids.len() > MAX_RECOVERY_MESSAGES {
                return Err(invalid("bus paste recovery journal is full"));
            }
            for id in &claim.message_ids {
                if raw(&txn, &format!("{MESSAGE_PREFIX}{id}")).await?.is_some() {
                    return Err(invalid("bus message already consumed its automatic Enter claim"));
                }
            }
            let key = format!("{CLAIM_PREFIX}{}", claim.id());
            if raw(&txn, &key).await?.is_some() {
                return Err(invalid("bus paste attempt identity was already used"));
            }
            let record = PasteRetryRecord { updated_at_ms: claim.at_ms, claim,
                agent_id, agent_name, outcome: PasteRetryOutcome::Claimed, notice_accepted: false };
            write(&txn, &key, &serde_json::to_string(&record).map_err(store_msg)?, record.updated_at_ms).await?;
            for id in &record.claim.message_ids {
                write(&txn, &format!("{MESSAGE_PREFIX}{id}"), &record.claim.id(), record.updated_at_ms).await?;
            }
            Ok(record)
        }.await;
        match result {
            Ok(record) => {
                txn.commit().await?;
                Ok(record)
            }
            Err(error) => {
                let _ = txn.rollback(&error).await;
                Err(error)
            }
        }
    }

    pub async fn get(&self, id: &str) -> Result<Option<PasteRetryRecord>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT value FROM daemon_state WHERE key=?1",
                params![format!("{CLAIM_PREFIX}{id}")],
            )
            .await
            .map_err(store_msg)?;
        rows.next()
            .await
            .map_err(store_msg)?
            .map(|row| {
                let value: String = row.get(0).map_err(store_msg)?;
                serde_json::from_str(&value).map_err(store_msg)
            })
            .transpose()
    }

    /// Only the immutable original attempt may update its evidence. Never resolve a replacement
    /// agent/PTY to complete a retired attempt. A sent key cannot be relabelled as an abort.
    pub async fn outcome(
        &self,
        claim: &PasteRetryClaim,
        outcome: PasteRetryOutcome,
        now_ms: i64,
    ) -> Result<(), NexusError> {
        claim.validate()?;
        let txn = self
            .store
            .begin_identity_write_txn("bus_paste_recovery_outcome")
            .await?;
        let result = async {
            let key = format!("{CLAIM_PREFIX}{}", claim.id());
            let mut record: PasteRetryRecord = serde_json::from_str(
                &raw(&txn, &key)
                    .await?
                    .ok_or_else(|| invalid("bus paste claim is absent"))?,
            )
            .map_err(store_msg)?;
            if record.claim != *claim {
                return Err(invalid(
                    "bus paste claim does not match this runtime incarnation",
                ));
            }
            use PasteRetryOutcome::*;
            let allowed = record.outcome == outcome
                || matches!(
                    (record.outcome, outcome),
                    (Claimed, EnterSent | Aborted | Uncertain | NotNeeded)
                        | (EnterSent, Accepted | Uncertain)
                );
            if !allowed {
                return Err(invalid("invalid bus paste recovery outcome transition"));
            }
            record.outcome = outcome;
            record.updated_at_ms = now_ms;
            write(
                &txn,
                &key,
                &serde_json::to_string(&record).map_err(store_msg)?,
                now_ms,
            )
            .await
        }
        .await;
        match result {
            Ok(()) => txn.commit().await,
            Err(error) => {
                let _ = txn.rollback(&error).await;
                Err(error)
            }
        }
    }

    /// Also surface an abandoned claimed/sent attempt after a crash. These are uncertain
    /// historical facts, never permission to retry terminal input.
    pub async fn notices(&self, now_ms: i64) -> Result<Vec<PasteRetryRecord>, NexusError> {
        let mut rows = self.store.identity_conn().query("SELECT value FROM daemon_state WHERE key GLOB 'bus_paste_claim:*' AND json_extract(value,'$.notice_accepted')=0 AND (json_extract(value,'$.outcome') IN ('aborted','uncertain') OR (json_extract(value,'$.outcome') IN ('claimed','enter_sent') AND updated_at<?1)) ORDER BY updated_at LIMIT 20", params![now_ms.saturating_sub(15_000)]).await.map_err(store_msg)?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_msg)? {
            let value: String = row.get(0).map_err(store_msg)?;
            records.push(serde_json::from_str(&value).map_err(store_msg)?);
        }
        Ok(records)
    }

    pub async fn notice_accepted(
        &self,
        claim: &PasteRetryClaim,
        now_ms: i64,
    ) -> Result<(), NexusError> {
        claim.validate()?;
        let txn = self
            .store
            .begin_identity_write_txn("bus_paste_recovery_notice")
            .await?;
        let result = async {
            let key = format!("{CLAIM_PREFIX}{}", claim.id());
            let mut record: PasteRetryRecord = serde_json::from_str(
                &raw(&txn, &key)
                    .await?
                    .ok_or_else(|| invalid("bus paste claim is absent"))?,
            )
            .map_err(store_msg)?;
            if record.claim != *claim {
                return Err(invalid("notice does not belong to this input attempt"));
            }
            record.notice_accepted = true;
            write(
                &txn,
                &key,
                &serde_json::to_string(&record).map_err(store_msg)?,
                now_ms,
            )
            .await
        }
        .await;
        match result {
            Ok(()) => txn.commit().await,
            Err(error) => {
                let _ = txn.rollback(&error).await;
                Err(error)
            }
        }
    }
}

fn invalid(message: &str) -> NexusError {
    NexusError::Invalid(message.into())
}
async fn raw(txn: &WriteTxn, key: &str) -> Result<Option<String>, NexusError> {
    let mut rows = txn
        .query("SELECT value FROM daemon_state WHERE key=?1", params![key])
        .await?;
    rows.next()
        .await
        .map_err(store_msg)?
        .map(|row| row.get(0).map_err(store_msg))
        .transpose()
}
async fn write(txn: &WriteTxn, key: &str, value: &str, now_ms: i64) -> Result<(), NexusError> {
    txn.execute("INSERT INTO daemon_state(key,value,updated_at) VALUES(?1,?2,?3) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at", params![key,value,now_ms]).await?;
    Ok(())
}
