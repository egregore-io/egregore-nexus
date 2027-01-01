use libsql::params;

use nexus_common::NexusError;
use nexus_contracts::MessageId;

use crate::error::store_err;
use crate::state::WriteTxn;
use crate::Store;

pub const RECIPIENT_PURGED_ERROR_CODE: &str = "recipient_purged";
pub const RECIPIENT_PURGED_ERROR_REASON: &str = "recipient agent was purged before delivery";
pub const PURGED_AGENT_ORPHAN_MIGRATION_KEY: &str = "migration.t1778_purged_agent_orphans_v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgedDeliveryObligation {
    pub in_flight_id: Option<String>,
    pub message_id: String,
    pub recipient_agent_id: String,
    pub recipient_runtime_id: Option<String>,
    pub attempt: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanPurgeCleanupReport {
    pub already_migrated: bool,
    pub pruned_identity_sessions: u64,
    pub settled_obligations: Vec<PurgedDeliveryObligation>,
}

pub(crate) async fn table_exists_in_txn(tx: &WriteTxn, table: &str) -> Result<bool, NexusError> {
    let mut rows = tx
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1 LIMIT 1",
            params![table],
        )
        .await?;
    Ok(rows.next().await.map_err(store_err)?.is_some())
}

/// Atomically dead-letter (when consumer-bus backed) and remove all unsettled
/// `delivery_obligations` belonging to a purged agent/runtime inside an active
/// identity write transaction, returning the settled tuples so the caller can
/// project `delivery.settled` (`state = "error"`, `errorCode = "recipient_purged"`).
pub(crate) async fn settle_purged_obligations_in_txn(
    tx: &WriteTxn,
    has_split_authority: bool,
    agent_id: Option<&str>,
    runtime_id: Option<&str>,
    now_ms: i64,
) -> Result<Vec<PurgedDeliveryObligation>, NexusError> {
    if agent_id.is_none() && runtime_id.is_none() {
        return Ok(Vec::new());
    }
    if !table_exists_in_txn(tx, "delivery_obligations").await? {
        return Ok(Vec::new());
    }
    let mut rows = tx
        .query(
            "SELECT message_id, recipient_agent_id, recipient_runtime_id, attempt
             FROM delivery_obligations
             WHERE state NOT IN ('delivered', 'rejected', 'error', 'unknown', 'failed')
               AND ((?1 IS NOT NULL AND recipient_agent_id = ?1)
                 OR (?2 IS NOT NULL AND recipient_runtime_id = ?2))
             ORDER BY created_at, message_id, recipient_agent_id",
            params![agent_id, runtime_id],
        )
        .await?;
    let mut settled = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        settled.push(PurgedDeliveryObligation {
            in_flight_id: None,
            message_id: row.get(0).map_err(store_err)?,
            recipient_agent_id: row.get(1).map_err(store_err)?,
            recipient_runtime_id: row.get(2).map_err(store_err)?,
            attempt: row.get(3).map_err(store_err)?,
        });
    }
    drop(rows);
    if settled.is_empty() {
        return Ok(settled);
    }
    if has_split_authority && table_exists_in_txn(tx, "bus_dead").await? {
        tx.execute(
            "INSERT OR IGNORE INTO bus_dead
             SELECT b.seq, b.id, d.message_id, b.consumer, d.recipient_runtime_id,
                    d.payload_json, d.dedupe_key, d.attempt, d.state, ?3, ?4
             FROM delivery_obligations d
             JOIN bus_positions b
               ON d.message_id = b.message_id AND d.recipient_agent_id = b.consumer
             WHERE d.state NOT IN ('delivered', 'rejected', 'error', 'unknown', 'failed')
               AND ((?1 IS NOT NULL AND d.recipient_agent_id = ?1)
                 OR (?2 IS NOT NULL AND d.recipient_runtime_id = ?2))",
            params![agent_id, runtime_id, now_ms, RECIPIENT_PURGED_ERROR_CODE],
        )
        .await?;
    }
    tx.execute(
        "DELETE FROM delivery_obligations
         WHERE state NOT IN ('delivered', 'rejected', 'error', 'unknown', 'failed')
           AND ((?1 IS NOT NULL AND recipient_agent_id = ?1)
             OR (?2 IS NOT NULL AND recipient_runtime_id = ?2))",
        params![agent_id, runtime_id],
    )
    .await?;
    Ok(settled)
}

// The native transactional-batch API has no bindings. Only encoded JSON data
// enters SQL text; cap its expansion before constructing the hexadecimal literal.
fn json_sql_literal(value: &serde_json::Value) -> Result<String, NexusError> {
    use std::fmt::Write;
    let json = serde_json::to_vec(value).map_err(|error| NexusError::Store(error.to_string()))?;
    if json.len() > 64 * 1024 * 1024 {
        return Err(NexusError::Store(
            "continuity batch exceeds 64 MiB JSON limit".into(),
        ));
    }
    let mut literal = String::with_capacity(json.len() * 2 + 17);
    literal.push_str("CAST(X'");
    for byte in json {
        write!(literal, "{byte:02x}").expect("writing to String");
    }
    literal.push_str("' AS TEXT)");
    Ok(literal)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDeliveryObligation {
    pub message_id: String,
    pub recipient_agent_id: String,
    pub recipient_runtime_id: Option<String>,
    pub payload_json: String,
    pub dedupe_key: String,
    pub attempt: i64,
    pub state: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryObligationRow {
    pub message_id: String,
    pub recipient_agent_id: String,
    pub recipient_runtime_id: Option<String>,
    pub payload_json: String,
    pub dedupe_key: String,
    pub attempt: i64,
    pub state: String,
    pub created_at: i64,
    pub updated_at: i64,
}

pub struct DeliveryObligations<'a> {
    store: &'a Store,
}

impl<'a> DeliveryObligations<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn insert(&self, obligation: NewDeliveryObligation) -> Result<(), NexusError> {
        self.insert_batch(&[obligation]).await
    }

    /// Admit an entire fan-out in one identity write, before exposing a transport row.
    pub async fn insert_batch(
        &self,
        obligations: &[NewDeliveryObligation],
    ) -> Result<(), NexusError> {
        if obligations.is_empty() {
            return Ok(());
        }
        self.store
            .execute_identity_write_batch(
                "delivery_obligation_upsert",
                &Self::upsert_sql(obligations)?,
            )
            .await
    }

    /// Commit continuity before the caller acquires or commits transport state.
    /// Every writer must own the identity gate, including ordinary admission:
    /// otherwise it could accidentally participate in another owner's rollback.
    pub(crate) fn upsert_sql(obligations: &[NewDeliveryObligation]) -> Result<String, NexusError> {
        let data = obligations
            .iter()
            .map(|obligation| {
                serde_json::json!([
                    obligation.message_id,
                    obligation.recipient_agent_id,
                    obligation.recipient_runtime_id,
                    obligation.payload_json,
                    obligation.dedupe_key,
                    obligation.attempt,
                    obligation.state,
                    obligation.created_at
                ])
            })
            .collect::<Vec<_>>();
        let data = json_sql_literal(&serde_json::Value::Array(data))?;
        Ok(format!(
                    "INSERT INTO delivery_obligations
                 (message_id, recipient_agent_id, recipient_runtime_id, payload_json,
                  dedupe_key, attempt, state, created_at, updated_at)
                 SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]'),
                        json_extract(value, '$[2]'), json_extract(value, '$[3]'),
                        json_extract(value, '$[4]'), json_extract(value, '$[5]'),
                        json_extract(value, '$[6]'), json_extract(value, '$[7]'), json_extract(value, '$[7]')
                 FROM json_each({data}) WHERE true
                 ON CONFLICT(message_id, recipient_agent_id) DO UPDATE SET
                   recipient_runtime_id = excluded.recipient_runtime_id,
                   payload_json = excluded.payload_json,
                   dedupe_key = excluded.dedupe_key,
                   attempt = excluded.attempt,
                   state = excluded.state,
                   error_json = NULL,
                   updated_at = excluded.updated_at"
        ))
    }

    /// Fence a native write in the durable identity store before the external call.
    pub(crate) async fn mark_injecting(
        &self,
        ids_json: &str,
        runtime: &str,
        agent: Option<&str>,
    ) -> Result<(), NexusError> {
        self.store
            .execute_identity_parameterized_write(
                "delivery_obligation_injecting",
                "UPDATE delivery_obligations SET state = 'injecting', recipient_runtime_id = ?2,
                 updated_at = ?4, attempt = attempt + 1
             WHERE message_id IN (SELECT value FROM json_each(?1))
               AND (recipient_runtime_id = ?2 OR recipient_agent_id = ?3)
               AND state = 'pending'",
                params![ids_json, runtime, agent, nexus_common::now()],
            )
            .await?;
        Ok(())
    }

    /// Release a write fence only after proven native nonadmission.
    /// Preserves `recipient_runtime_id` so boot recovery never reconstructs a NULL-session
    /// delivery row (T-1898); reattachment still rebinds via `recipient_agent_id` / active
    /// `session_bindings`.
    pub(crate) async fn restore_not_submitted(
        &self,
        message: &str,
        runtime: &str,
    ) -> Result<(), NexusError> {
        let changed = self
            .store
            .execute_identity_parameterized_write(
                "delivery_obligation_not_submitted",
                "UPDATE delivery_obligations
             SET state = 'pending', updated_at = ?3
             WHERE message_id = ?1 AND recipient_runtime_id = ?2 AND state = 'injecting'",
                params![message, runtime, nexus_common::now()],
            )
            .await?;
        tracing::debug!(
            target: "nexus_store::delivery",
            event = "delivery.obligation.restored_not_submitted",
            message_id = %message,
            runtime_id = %runtime,
            changed,
            "restored delivery obligation to pending while preserving recipient_runtime_id"
        );
        Ok(())
    }

    /// Undo a pre-entry claim that never crossed the harness boundary (so deferred retries
    /// do not inflate `attempt`). Preserves `recipient_runtime_id` so boot recovery never
    /// reconstructs a NULL-session delivery row (T-1898); reattachment still rebinds via
    /// `recipient_agent_id` / active `session_bindings`.
    pub(crate) async fn restore_deferred_pre_entry(
        &self,
        message: &str,
        runtime: &str,
    ) -> Result<(), NexusError> {
        let changed = self
            .store
            .execute_identity_parameterized_write(
                "delivery_obligation_deferred_pre_entry",
                "UPDATE delivery_obligations
             SET state = 'pending',
                 attempt = CASE WHEN attempt > 0 THEN attempt - 1 ELSE 0 END,
                 updated_at = ?3
             WHERE message_id = ?1 AND recipient_runtime_id = ?2 AND state = 'injecting'",
                params![message, runtime, nexus_common::now()],
            )
            .await?;
        tracing::debug!(
            target: "nexus_store::delivery",
            event = "delivery.obligation.restored_deferred_pre_entry",
            message_id = %message,
            runtime_id = %runtime,
            changed,
            "restored deferred delivery obligation to pending while preserving recipient_runtime_id"
        );
        Ok(())
    }

    pub async fn pending(&self) -> Result<Vec<DeliveryObligationRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT message_id, recipient_agent_id, recipient_runtime_id, payload_json,
                        dedupe_key, attempt, state, created_at, updated_at
                 FROM delivery_obligations
                 WHERE state NOT IN ('delivered', 'rejected', 'queued', 'error', 'unknown', 'failed')
                 ORDER BY created_at, message_id, recipient_agent_id",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut obligations = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            obligations.push(DeliveryObligationRow {
                message_id: row.get(0).map_err(store_err)?,
                recipient_agent_id: row.get(1).map_err(store_err)?,
                recipient_runtime_id: row.get(2).map_err(store_err)?,
                payload_json: row.get(3).map_err(store_err)?,
                dedupe_key: row.get(4).map_err(store_err)?,
                attempt: row.get(5).map_err(store_err)?,
                state: row.get(6).map_err(store_err)?,
                created_at: row.get(7).map_err(store_err)?,
                updated_at: row.get(8).map_err(store_err)?,
            });
        }
        Ok(obligations)
    }

    pub async fn pending_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Vec<DeliveryObligationRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT message_id, recipient_agent_id, recipient_runtime_id, payload_json,
                        dedupe_key, attempt, state, created_at, updated_at
                 FROM delivery_obligations
                 WHERE recipient_agent_id = ?1
                   AND state NOT IN ('delivered', 'rejected', 'queued', 'error', 'unknown', 'failed')
                 ORDER BY created_at, message_id",
                params![agent_id],
            )
            .await
            .map_err(store_err)?;
        let mut obligations = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            obligations.push(DeliveryObligationRow {
                message_id: row.get(0).map_err(store_err)?,
                recipient_agent_id: row.get(1).map_err(store_err)?,
                recipient_runtime_id: row.get(2).map_err(store_err)?,
                payload_json: row.get(3).map_err(store_err)?,
                dedupe_key: row.get(4).map_err(store_err)?,
                attempt: row.get(5).map_err(store_err)?,
                state: row.get(6).map_err(store_err)?,
                created_at: row.get(7).map_err(store_err)?,
                updated_at: row.get(8).map_err(store_err)?,
            });
        }
        Ok(obligations)
    }

    /// Immediately dead-letter all unsettled obligations for an archived agent identity
    /// (`reason = 'recipient_archived'`).
    pub async fn dead_letter_for_archived_agent(
        &self,
        agent_id: &str,
        now_ms: i64,
    ) -> Result<u64, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("delivery_obligation_archive_dead_letter")
            .await?;
        let result: Result<u64, NexusError> = async {
            if self.store.has_split_authority() {
                tx.execute(
                    "INSERT OR IGNORE INTO bus_dead
                     SELECT b.seq, b.id, d.message_id, b.consumer, d.recipient_runtime_id,
                            d.payload_json, d.dedupe_key, d.attempt, d.state, ?2, 'recipient_archived'
                     FROM delivery_obligations d
                     JOIN bus_positions b
                       ON d.message_id = b.message_id AND d.recipient_agent_id = b.consumer
                     WHERE d.recipient_agent_id = ?1
                       AND d.state NOT IN ('delivered', 'rejected', 'error', 'unknown', 'failed')",
                    params![agent_id, now_ms],
                )
                .await?;
            }
            let deleted = tx
                .execute(
                    "DELETE FROM delivery_obligations
                     WHERE recipient_agent_id = ?1
                       AND state NOT IN ('delivered', 'rejected', 'error', 'unknown', 'failed')",
                    params![agent_id],
                )
                .await?;
            Ok(deleted)
        }
        .await;
        match result {
            Ok(count) => {
                tx.commit().await?;
                Ok(count)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Expire pending delivery obligations and inbox rows for an agent stopped on purpose.
    /// Does NOT write dead-letter rows (`bus_dead`), and keeps messages intact in history.
    pub async fn expire_pending_for_stopped_agent(
        &self,
        agent_id: &str,
        session_id: Option<&str>,
    ) -> Result<u64, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("delivery_obligation_stop_expire")
            .await?;
        let result: Result<(u64, Vec<String>), NexusError> = async {
            // Only expire waiting rows (`pending`/`queued`). Rows already `injecting` are left
            // in place to settle normally rather than being deleted mid-delivery.
            let mut rows = tx
                .query(
                    "SELECT message_id FROM delivery_obligations
                     WHERE recipient_agent_id = ?1
                       AND state IN ('pending', 'queued')",
                    params![agent_id],
                )
                .await?;
            let mut expired_msg_ids = Vec::new();
            while let Some(row) = rows
                .next()
                .await
                .map_err(|e| NexusError::Store(e.to_string()))?
            {
                if let Ok(mid) = row.get::<String>(0) {
                    expired_msg_ids.push(mid);
                }
            }
            drop(rows);
            let deleted = tx
                .execute(
                    "DELETE FROM delivery_obligations
                     WHERE recipient_agent_id = ?1
                       AND state IN ('pending', 'queued')",
                    params![agent_id],
                )
                .await?;
            Ok((deleted, expired_msg_ids))
        }
        .await;
        let (deleted, expired_msg_ids) = match result {
            Ok(pair) => {
                tx.commit().await?;
                pair
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => return Err(error),
                Err(rollback_err) => return Err(rollback_err),
            },
        };
        for mid in expired_msg_ids {
            if let Some(sid) = session_id.filter(|s| !s.trim().is_empty()) {
                let _ = self
                    .store
                    .execute_parameterized_write(
                        "inbox_stop_expire",
                        "DELETE FROM in_flight
                         WHERE message_id = ?1
                           AND (recipient_session = ?2 OR recipient_agent_id = ?3)",
                        params![mid, sid, agent_id],
                    )
                    .await;
            } else {
                let _ = self
                    .store
                    .execute_parameterized_write(
                        "inbox_stop_expire_agent",
                        "DELETE FROM in_flight
                         WHERE message_id = ?1 AND recipient_agent_id = ?2",
                        params![mid, agent_id],
                    )
                    .await;
            }
        }
        Ok(deleted)
    }

    /// Atomically replace older waiting (`pending`/`queued`) obligations matching `replace_key`
    /// and insert the new batch inside a single identity transaction. Rows already `injecting`
    /// or `delivered` are untouched and never collide on `dedupe_key`.
    pub async fn insert_batch_with_replace_key(
        &self,
        obligations: &[NewDeliveryObligation],
        replace_key: Option<&str>,
    ) -> Result<(), NexusError> {
        if obligations.is_empty() {
            return Ok(());
        }
        let Some(rk) = replace_key.map(str::trim).filter(|k| !k.is_empty()) else {
            return self.insert_batch(obligations).await;
        };
        let tx = self
            .store
            .begin_identity_write_txn("delivery_obligation_upsert_replace")
            .await?;
        let result: Result<Vec<(String, String)>, NexusError> = async {
            let mut superseded = Vec::new();
            for ob in obligations {
                let suffix = format!(":{}:rk:{rk}", ob.recipient_agent_id);
                let mut rows = tx
                    .query(
                        "SELECT message_id FROM delivery_obligations
                         WHERE recipient_agent_id = ?1
                           AND state IN ('pending', 'queued')
                           AND length(dedupe_key) >= length(?2)
                           AND substr(dedupe_key, length(dedupe_key) - length(?2) + 1) = ?2",
                        params![ob.recipient_agent_id.clone(), suffix.clone()],
                    )
                    .await?;
                while let Some(row) = rows
                    .next()
                    .await
                    .map_err(|e| NexusError::Store(e.to_string()))?
                {
                    if let Ok(mid) = row.get::<String>(0) {
                        if mid != ob.message_id {
                            superseded.push((mid, ob.recipient_agent_id.clone()));
                        }
                    }
                }
                drop(rows);
                tx.execute(
                    "DELETE FROM delivery_obligations
                     WHERE recipient_agent_id = ?1
                       AND state IN ('pending', 'queued')
                       AND message_id != ?2
                       AND length(dedupe_key) >= length(?3)
                       AND substr(dedupe_key, length(dedupe_key) - length(?3) + 1) = ?3",
                    params![ob.recipient_agent_id.clone(), ob.message_id.clone(), suffix],
                )
                .await?;
            }
            for ob in obligations {
                tx.execute(
                    "INSERT INTO delivery_obligations
                     (message_id, recipient_agent_id, recipient_runtime_id, payload_json,
                      dedupe_key, attempt, state, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)
                     ON CONFLICT(message_id, recipient_agent_id) DO UPDATE SET
                       recipient_runtime_id = excluded.recipient_runtime_id,
                       payload_json = excluded.payload_json,
                       dedupe_key = excluded.dedupe_key,
                       attempt = excluded.attempt,
                       state = excluded.state,
                       error_json = NULL,
                       updated_at = excluded.updated_at",
                    params![
                        ob.message_id.clone(),
                        ob.recipient_agent_id.clone(),
                        ob.recipient_runtime_id.clone(),
                        ob.payload_json.clone(),
                        ob.dedupe_key.clone(),
                        ob.attempt,
                        ob.state.clone(),
                        ob.created_at,
                    ],
                )
                .await?;
            }
            Ok(superseded)
        }
        .await;
        let superseded = match result {
            Ok(rows) => {
                tx.commit().await?;
                rows
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => return Err(error),
                Err(rollback_err) => return Err(rollback_err),
            },
        };
        for (mid, recipient_agent_id) in superseded {
            let _ = self
                .store
                .execute_parameterized_write(
                    "inbox_replace_key",
                    "DELETE FROM in_flight WHERE message_id = ?1 AND recipient_agent_id = ?2",
                    params![mid, recipient_agent_id],
                )
                .await;
        }
        Ok(())
    }

    /// A transport commit failed: unlike an ACK this also cancels the admission receipt.
    pub async fn abort_admission(&self, message: &str, recipient: &str) -> Result<(), NexusError> {
        let tx = self.store.begin_identity_write_txn("abort_admission").await?;
        tx.execute("DELETE FROM bus_receipts WHERE fingerprint='native' AND result=?1",
            params![message]).await?;
        tx.execute("DELETE FROM delivery_obligations WHERE message_id=?1 AND recipient_agent_id=?2",
            params![message, recipient]).await?;
        tx.commit().await
    }

    pub async fn remove(
        &self,
        message_id: &str,
        recipient_agent_id: &str,
    ) -> Result<bool, NexusError> {
        self.store
            .execute_identity_parameterized_write(
                "delivery_obligation_remove",
                "DELETE FROM delivery_obligations
                 WHERE message_id = ?1 AND recipient_agent_id = ?2",
                params![message_id, recipient_agent_id],
            )
            .await
            .map(|changed| changed > 0)
    }

    pub async fn remove_for_runtime(
        &self,
        message_id: &str,
        recipient_runtime_id: &str,
    ) -> Result<u64, NexusError> {
        self.store
            .execute_identity_parameterized_write(
                "delivery_obligation_remove_runtime",
                "DELETE FROM delivery_obligations
                 WHERE state!='queued' AND message_id = ?1 AND (
                   recipient_runtime_id = ?2
                   OR recipient_agent_id = (
                     SELECT agent_id FROM agent_runtimes WHERE runtime_id = ?2 LIMIT 1
                   )
                   OR recipient_agent_id = (
                     SELECT agent_id FROM session_bindings WHERE active_session_id = ?2 LIMIT 1
                   )
                 )",
                params![message_id, recipient_runtime_id],
            )
            .await
    }

    /// Record a terminal delivery failure and its bounded safe reason on the recipient's
    /// durable obligation so shared delivery projections expose the authoritative reason
    /// without re-delivering the message.
    pub async fn record_delivery_error_for_runtime(
        &self,
        message_id: &str,
        recipient_runtime_id: &str,
        recipient_agent_id: Option<&str>,
        state: &str,
        error_json: Option<&str>,
        settled_at: i64,
    ) -> Result<u64, NexusError> {
        self.store
            .execute_identity_parameterized_write(
                "delivery_obligation_record_error",
                "UPDATE delivery_obligations
                 SET state = ?3,
                     error_json = ?4,
                     updated_at = ?5
                 WHERE state NOT IN ('delivered', 'rejected', 'queued')
                   AND message_id = ?1
                   AND (
                     recipient_runtime_id = ?2
                     OR (?6 IS NOT NULL AND recipient_agent_id = ?6)
                     OR recipient_agent_id = (
                       SELECT agent_id FROM agent_runtimes WHERE runtime_id = ?2 LIMIT 1
                     )
                     OR recipient_agent_id = (
                       SELECT agent_id FROM session_bindings WHERE active_session_id = ?2 LIMIT 1
                     )
                   )",
                params![
                    message_id,
                    recipient_runtime_id,
                    state,
                    error_json,
                    settled_at,
                    recipient_agent_id,
                ],
            )
            .await
    }

    /// Durably settle only the exact pending `(message_id, recipient_agent_id, recipient_runtime_id, attempt)`
    /// tuples that an atomic `UPDATE in_flight ... RETURNING` just terminalized.
    ///
    /// Never removes an `injecting` obligation or a newer retry attempt (`attempt != expected`).
    pub async fn settle_pending_recipients(
        &self,
        recipients: &[(String, Option<String>, Option<String>, i64)],
    ) -> Result<u64, NexusError> {
        if recipients.is_empty() {
            return Ok(0);
        }
        let recipients_json = serde_json::to_string(recipients)
            .map_err(|error| NexusError::Store(error.to_string()))?;
        self.store
            .execute_identity_parameterized_write(
                "delivery_obligation_pending_settlement",
                "DELETE FROM delivery_obligations
                 WHERE state = 'pending' AND EXISTS (
                   SELECT 1 FROM json_each(?1) AS recipient
                   WHERE message_id = json_extract(recipient.value, '$[0]')
                     AND attempt = json_extract(recipient.value, '$[3]')
                     AND (
                       (json_extract(recipient.value, '$[1]') IS NOT NULL AND
                        recipient_agent_id = json_extract(recipient.value, '$[1]')) OR
                       (json_extract(recipient.value, '$[1]') IS NULL AND
                        recipient_runtime_id = json_extract(recipient.value, '$[2]'))
                     )
                 )",
                params![recipients_json],
            )
            .await
    }

    /// Durably settle one TTL batch before its volatile transaction commits.
    ///
    /// Each tuple is (message id, stable recipient agent id, runtime fallback).
    /// Stable identity wins when present; a reused runtime must not retire a
    /// different agent's obligation. Own the identity write gate and commit:
    /// executing on its shared connection alone could join another owner's
    /// transaction and lose the settlement on their rollback. The caller holds
    /// the distinct split-store transport gate; identity-only owners must finish
    /// before acquiring transport. An owned rollback also undoes earlier deletes
    /// if a later recipient raises SQLite FAIL instead of statement-wide ABORT.
    pub(crate) async fn settle_expired_recipients(
        &self,
        recipients: &[(String, Option<String>, Option<String>)],
        now_ms: i64,
    ) -> Result<(), NexusError> {
        if recipients.is_empty() {
            return Ok(());
        }
        let recipients_json = json_sql_literal(&serde_json::json!(recipients))?;
        self.store
            .execute_identity_write_batch(
                "inbox_expiry_settlement",
                &format!(
                    "INSERT INTO bus_dead
                    SELECT b.seq,b.id,d.message_id,b.consumer,d.recipient_runtime_id,d.payload_json,
                           d.dedupe_key,d.attempt,d.state,{now_ms},'timeout'
                    FROM delivery_obligations d JOIN bus_positions b
                      ON d.message_id=b.message_id AND d.recipient_agent_id=b.consumer
                    WHERE d.state!='queued' AND EXISTS (
                      SELECT 1 FROM json_each({recipients_json}) AS recipient
                      WHERE d.message_id=json_extract(recipient.value,'$[0]') AND
                        CASE WHEN json_extract(recipient.value,'$[1]') IS NOT NULL
                          THEN d.recipient_agent_id=json_extract(recipient.value,'$[1]')
                          ELSE d.recipient_runtime_id=json_extract(recipient.value,'$[2]') END
                    );
                    DELETE FROM delivery_obligations WHERE state!='queued' AND EXISTS (
                   SELECT 1 FROM json_each({recipients_json}) AS recipient
                   WHERE message_id = json_extract(recipient.value, '$[0]') AND (
                     (json_extract(recipient.value, '$[1]') IS NOT NULL AND
                      recipient_agent_id = json_extract(recipient.value, '$[1]')) OR
                     (json_extract(recipient.value, '$[1]') IS NULL AND
                      recipient_runtime_id = json_extract(recipient.value, '$[2]'))
                   )
                 )"
                ),
            )
            .await
    }

    /// Durably settle every rendered message in one pull ACK before volatile transport commits.
    ///
    /// The split daemon cannot atomically commit its file-backed continuity store and boot-scoped
    /// transport database. Pull ACK therefore uses the durable side as the acceptance boundary:
    /// after the pending batch has been validated, one gated transaction records receipts and removes the exact
    /// recipient obligations, then the caller commits its volatile batch/in-flight
    /// rows. A crash anywhere after this durable commit cannot resurrect already-rendered messages on
    /// the next boot; a lost volatile commit remains safely retryable against the pending batch.
    pub async fn settle_pull_batch_for_runtime(
        &self,
        message_ids: &[MessageId],
        recipient_runtime_id: &str,
    ) -> Result<u64, NexusError> {
        if message_ids.is_empty() {
            return Ok(0);
        }
        // Resolve session-bound agent identity via the authoritative SessionBindings repo so
        // callers passing a session_id != runtime_id still settle accurately without adding raw
        // cross-boundary session_bindings SQL here.
        let bound_agent_id = crate::repos::SessionBindings::new(self.store)
            .find_by_session_id(recipient_runtime_id)
            .await?
            .map(|row| row.agent_id);
        let bound_agent_val = match bound_agent_id {
            Some(agent_id) => libsql::Value::Text(agent_id),
            None => libsql::Value::Null,
        };
        let tx = self
            .store
            .begin_identity_write_txn("delivery_obligation_pull_settlement")
            .await?;
        let settled_at = nexus_common::now();
        let result = async {
            let mut total_deleted = 0u64;
            for chunk in message_ids.chunks(128) {
                let insert_placeholders = (0..chunk.len())
                    .map(|idx| format!("?{}", idx + 4))
                    .collect::<Vec<_>>()
                    .join(",");
                let delete_placeholders = (0..chunk.len())
                    .map(|idx| format!("?{}", idx + 3))
                    .collect::<Vec<_>>()
                    .join(",");
                let owner_clause = "(
                   recipient_runtime_id = ?1
                   OR recipient_agent_id = (
                     SELECT agent_id FROM agent_runtimes WHERE runtime_id = ?1 LIMIT 1
                   )
                   OR (?2 IS NOT NULL AND recipient_agent_id = ?2)
                 )";
                let mut insert_params: Vec<libsql::Value> = Vec::with_capacity(chunk.len() + 3);
                insert_params.push(libsql::Value::Text(recipient_runtime_id.to_string()));
                insert_params.push(bound_agent_val.clone());
                insert_params.push(libsql::Value::Integer(settled_at));
                insert_params.extend(chunk.iter().map(|id| libsql::Value::Text(id.0.clone())));
                tx.execute(
                    &format!(
                        "INSERT INTO core_delivery_receipts
                         (message_id,recipient_agent_id,stage,delivered_at,settled_at)
                         SELECT message_id,recipient_agent_id,'delivered',?3,?3
                         FROM delivery_obligations
                         WHERE state!='queued' AND message_id IN ({insert_placeholders}) AND {owner_clause}
                         ON CONFLICT(message_id,recipient_agent_id) DO UPDATE
                           SET stage='delivered', delivered_at=excluded.delivered_at, settled_at=excluded.settled_at
                           WHERE core_delivery_receipts.delivered_at IS NULL"
                    ),
                    libsql::params_from_iter(insert_params),
                )
                .await?;

                let mut delete_params: Vec<libsql::Value> = Vec::with_capacity(chunk.len() + 2);
                delete_params.push(libsql::Value::Text(recipient_runtime_id.to_string()));
                delete_params.push(bound_agent_val.clone());
                delete_params.extend(chunk.iter().map(|id| libsql::Value::Text(id.0.clone())));
                total_deleted += tx
                    .execute(
                        &format!(
                            "DELETE FROM delivery_obligations
                             WHERE state!='queued' AND message_id IN ({delete_placeholders}) AND {owner_clause}"
                        ),
                        libsql::params_from_iter(delete_params),
                    )
                    .await?;
            }
            Ok::<u64, NexusError>(total_deleted)
        }
        .await;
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

    /// Safe one-time migration (T-1778): prune orphaned `identity_sessions` rows whose
    /// stable `agents` row was deleted by earlier purges, and settle orphaned unsettled
    /// `delivery_obligations` whose recipient no longer exists in `agents`,
    /// `session_bindings`, or `agent_runtimes`.
    ///
    /// Guarded by a durable `daemon_state` marker written in the same atomic transaction
    /// so it executes at most once per store and never masks future unexpected anomalies.
    pub async fn migrate_purged_agent_orphans_once(
        &self,
        now_ms: i64,
    ) -> Result<OrphanPurgeCleanupReport, NexusError> {
        if !self.store.has_split_authority() {
            return Ok(OrphanPurgeCleanupReport {
                already_migrated: true,
                ..Default::default()
            });
        }
        {
            let mut check = self
                .store
                .identity_conn()
                .query(
                    "SELECT 1 FROM daemon_state WHERE key = ?1 LIMIT 1",
                    params![PURGED_AGENT_ORPHAN_MIGRATION_KEY],
                )
                .await
                .map_err(store_err)?;
            if check.next().await.map_err(store_err)?.is_some() {
                return Ok(OrphanPurgeCleanupReport {
                    already_migrated: true,
                    ..Default::default()
                });
            }
        }

        let tx = self
            .store
            .begin_identity_write_txn("t1778_purged_agent_orphan_migration")
            .await?;
        let result: Result<OrphanPurgeCleanupReport, NexusError> = async {
            let mut recheck = tx
                .query(
                    "SELECT 1 FROM daemon_state WHERE key = ?1 LIMIT 1",
                    params![PURGED_AGENT_ORPHAN_MIGRATION_KEY],
                )
                .await?;
            if recheck.next().await.map_err(store_err)?.is_some() {
                return Ok(OrphanPurgeCleanupReport {
                    already_migrated: true,
                    ..Default::default()
                });
            }
            drop(recheck);

            let pruned_identity_sessions = if table_exists_in_txn(&tx, "identity_sessions").await? {
                tx.execute(
                    "DELETE FROM identity_sessions
                     WHERE NOT EXISTS (
                       SELECT 1 FROM agents a WHERE a.agent_id = identity_sessions.agent_id
                     )",
                    (),
                )
                .await?
            } else {
                0
            };

            let mut settled_obligations = Vec::new();
            if table_exists_in_txn(&tx, "delivery_obligations").await? {
                // Pull-consumer rows (`state = 'queued'`) are owned by `bus_consumers` bindings
                // rather than `agents`/`session_bindings`, and expire via consumer-bus TTLs.
                let mut rows = tx
                    .query(
                        "SELECT d.message_id, d.recipient_agent_id, d.recipient_runtime_id, d.attempt
                         FROM delivery_obligations d
                         WHERE d.state NOT IN ('delivered', 'rejected', 'queued', 'error', 'unknown', 'failed')
                           AND NOT EXISTS (SELECT 1 FROM agents a WHERE a.agent_id = d.recipient_agent_id)
                           AND NOT EXISTS (SELECT 1 FROM session_bindings b WHERE b.agent_id = d.recipient_agent_id)
                           AND (d.recipient_runtime_id IS NULL
                                OR NOT EXISTS (SELECT 1 FROM agent_runtimes r WHERE r.runtime_id = d.recipient_runtime_id))
                         ORDER BY d.created_at, d.message_id, d.recipient_agent_id",
                        (),
                    )
                    .await?;
                while let Some(row) = rows.next().await.map_err(store_err)? {
                    settled_obligations.push(PurgedDeliveryObligation {
                        in_flight_id: None,
                        message_id: row.get(0).map_err(store_err)?,
                        recipient_agent_id: row.get(1).map_err(store_err)?,
                        recipient_runtime_id: row.get(2).map_err(store_err)?,
                        attempt: row.get(3).map_err(store_err)?,
                    });
                }
                drop(rows);

                if !settled_obligations.is_empty() {
                    if table_exists_in_txn(&tx, "bus_dead").await? {
                        tx.execute(
                            "INSERT OR IGNORE INTO bus_dead
                             SELECT b.seq, b.id, d.message_id, b.consumer, d.recipient_runtime_id,
                                    d.payload_json, d.dedupe_key, d.attempt, d.state, ?1, ?2
                             FROM delivery_obligations d
                             JOIN bus_positions b
                               ON d.message_id = b.message_id AND d.recipient_agent_id = b.consumer
                             WHERE d.state NOT IN ('delivered', 'rejected', 'queued', 'error', 'unknown', 'failed')
                               AND NOT EXISTS (SELECT 1 FROM agents a WHERE a.agent_id = d.recipient_agent_id)
                               AND NOT EXISTS (SELECT 1 FROM session_bindings b2 WHERE b2.agent_id = d.recipient_agent_id)
                               AND (d.recipient_runtime_id IS NULL
                                    OR NOT EXISTS (SELECT 1 FROM agent_runtimes r WHERE r.runtime_id = d.recipient_runtime_id))",
                            params![now_ms, RECIPIENT_PURGED_ERROR_CODE],
                        )
                        .await?;
                    }
                    tx.execute(
                        "DELETE FROM delivery_obligations
                         WHERE state NOT IN ('delivered', 'rejected', 'queued', 'error', 'unknown', 'failed')
                           AND NOT EXISTS (SELECT 1 FROM agents a WHERE a.agent_id = delivery_obligations.recipient_agent_id)
                           AND NOT EXISTS (SELECT 1 FROM session_bindings b WHERE b.agent_id = delivery_obligations.recipient_agent_id)
                           AND (recipient_runtime_id IS NULL
                                OR NOT EXISTS (SELECT 1 FROM agent_runtimes r WHERE r.runtime_id = delivery_obligations.recipient_runtime_id))",
                        (),
                    )
                    .await?;
                }
            }

            let marker = serde_json::json!({
                "prunedIdentitySessions": pruned_identity_sessions,
                "settledObligations": settled_obligations.len(),
                "migratedAt": now_ms,
            })
            .to_string();
            tx.execute(
                "INSERT INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                params![PURGED_AGENT_ORPHAN_MIGRATION_KEY, marker, now_ms],
            )
            .await?;

            Ok(OrphanPurgeCleanupReport {
                already_migrated: false,
                pruned_identity_sessions,
                settled_obligations,
            })
        }
        .await;

        match result {
            Ok(report) => {
                tx.commit().await?;
                Ok(report)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }
}
