//! T-1868. The transport transaction owns the outbox. Never retire its evidence
//! until the independent persistent transaction has committed. Crash replays
//! compare immutable thread content and never overwrite history.
use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::state::Store;
use libsql::params;
use nexus_common::NexusError;

const INSERT_THREAD: &str = "
INSERT INTO core_thread_messages AS t
(message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,
 body,provenance_json,created_at,metadata_json,mention_json,project,sender_session_id,idempotency_key)
VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)
ON CONFLICT(message_id) DO UPDATE SET message_id=excluded.message_id
WHERE t.thread_id=excluded.thread_id AND t.body=excluded.body
 AND t.created_at=excluded.created_at AND t.provenance_json=excluded.provenance_json
 AND (t.from_name=excluded.from_name OR (t.from_name IS NULL AND excluded.from_name IS NULL))
 AND (t.from_agent_id=excluded.from_agent_id OR (t.from_agent_id IS NULL AND excluded.from_agent_id IS NULL))
 AND (t.to_name=excluded.to_name OR (t.to_name IS NULL AND excluded.to_name IS NULL))
 AND (t.to_agent_id=excluded.to_agent_id OR (t.to_agent_id IS NULL AND excluded.to_agent_id IS NULL))
 AND (t.topic=excluded.topic OR (t.topic IS NULL AND excluded.topic IS NULL))
 AND (t.summary=excluded.summary OR (t.summary IS NULL AND excluded.summary IS NULL))
 AND t.metadata_json=excluded.metadata_json AND t.mention_json=excluded.mention_json";

/// Called after admission or acknowledgement. A persistence outage cannot reverse
/// successful transport, so leave the durable outbox for retry on sweep/boot.
pub async fn flush(store: &Store) {
    if store.has_split_authority() {
        if let Err(error) = drain_batch(store).await {
            tracing::error!(target: "nexus_store::history", %error, "history.outbox.retry");
        }
    }
}

pub(crate) async fn drain_batch(store: &Store) -> Result<u64, NexusError> {
    let mut batch = Vec::new();
    {
        let _guard = store.write_lock().lock_owned().await;
        if !store.conn.raw().is_autocommit() {
            return Err(NexusError::Store(
                "history cannot read uncommitted rows".into(),
            ));
        }
        let mut rows = store.conn.query(
            "SELECT seq,message_id,recipient,payload,settled_at,runtime_id FROM history_outbox ORDER BY seq LIMIT 32", ()
        ).await.map_err(store_err)?;
        while let Some(row) = rows.next().await.map_err(store_err)? {
            batch.push((
                row.get::<i64>(0).map_err(store_err)?,
                get_text(&row, 1)?,
                get_opt_text(&row, 2)?,
                get_opt_text(&row, 3)?,
                get_opt_int(&row, 4)?,
                get_opt_text(&row, 5)?,
            ));
        }
    }
    let Some((last, ..)) = batch.last() else {
        return Ok(0);
    };
    let mut quarantined: Vec<(
        i64,
        String,
        Option<String>,
        Option<String>,
        Option<i64>,
        &'static str,
    )> = Vec::new();
    let tx = store.begin_identity_write_txn("core_history").await?;
    let result = async {
        for (seq, id, recipient, payload, at, runtime) in &batch {
            if let Some(raw) = payload {
                let v: [serde_json::Value; 17] = serde_json::from_str(raw)
                    .map_err(|_| NexusError::Store("invalid thread outbox".into()))?;
                let changed = tx
                    .execute(
                        INSERT_THREAD,
                        params![
                            id.as_str(),
                            v[1].as_str(),
                            v[2].as_str(),
                            v[3].as_str(),
                            v[4].as_str(),
                            v[5].as_str(),
                            v[6].as_str(),
                            v[7].as_str(),
                            v[8].as_str(),
                            v[9].as_str(),
                            v[10].as_str(),
                            v[11].as_i64(),
                            v[12].as_str(),
                            v[13].as_str(),
                            v[14].as_str(),
                            v[15].as_str(),
                            v[16].as_str()
                        ],
                    )
                    .await?;
                if changed != 1 {
                    return Err(NexusError::Conflict(
                        "thread history differs on replay".into(),
                    ));
                }
            } else {
                let direct_recipient = recipient
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                let runtime_key = runtime
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());

                let resolved_owner: Option<String> = if direct_recipient.is_some() {
                    direct_recipient
                } else if let Some(rt) = runtime_key {
                    // 1. Reuse previously persisted durable resolution (crash-replay safe even
                    //    after delivery_obligations was already deleted in the first commit).
                    let mut cached = tx
                        .query(
                            "SELECT recipient_agent_id FROM core_delivery_receipt_resolutions
                             WHERE message_id=?1 AND runtime_id=?2 LIMIT 1",
                            params![id.as_str(), rt],
                        )
                        .await?;
                    if let Some(row) = cached.next().await.map_err(store_err)? {
                        Some(get_text(&row, 0)?)
                    } else {
                        drop(cached);
                        // 2. Resolve uniquely from delivery_obligations; quarantine on ambiguity.
                        let mut matches = tx
                            .query(
                                "SELECT recipient_agent_id FROM delivery_obligations
                                 WHERE message_id=?1 AND recipient_runtime_id=?2 AND state!='queued'
                                 LIMIT 2",
                                params![id.as_str(), rt],
                            )
                            .await?;
                        let (first_owner, is_ambiguous) =
                            if let Some(row) = matches.next().await.map_err(store_err)? {
                                let extracted = get_opt_text(&row, 0)?
                                    .map(|s| s.trim().to_string())
                                    .filter(|s| !s.is_empty());
                                let second = matches.next().await.map_err(store_err)?.is_some();
                                (extracted, second)
                            } else {
                                (None, false)
                            };
                        drop(matches);
                        if is_ambiguous {
                            tracing::warn!(
                                target: "nexus_store::history",
                                seq = *seq,
                                message_id = %id,
                                reason = "ambiguous_recipient",
                                "history.outbox.quarantined"
                            );
                            quarantined.push((
                                *seq,
                                id.clone(),
                                recipient.clone(),
                                runtime.clone(),
                                *at,
                                "ambiguous_recipient",
                            ));
                            continue;
                        }
                        let candidate = if first_owner.is_some() {
                            first_owner
                        } else {
                            // 3. Fallback to durable runtime->agent mapping if still present.
                            let mut rt_rows = tx
                                .query(
                                    "SELECT agent_id FROM agent_runtimes WHERE runtime_id=?1 LIMIT 1",
                                    params![rt],
                                )
                                .await?;
                            let found = rt_rows.next().await.map_err(store_err)?;
                            drop(rt_rows);
                            match found {
                                Some(row) => get_opt_text(&row, 0)?
                                    .map(|s| s.trim().to_string())
                                    .filter(|s| !s.is_empty()),
                                None => None,
                            }
                        };
                        if let Some(ref resolved) = candidate {
                            tx.execute(
                                "INSERT INTO core_delivery_receipt_resolutions
                                   (message_id, runtime_id, recipient_agent_id, resolved_at)
                                 VALUES (?1, ?2, ?3, ?4)
                                 ON CONFLICT(message_id, runtime_id) DO NOTHING",
                                params![id.as_str(), rt, resolved.as_str(), at.unwrap_or_else(nexus_common::now)],
                            )
                            .await?;
                        }
                        candidate
                    }
                } else {
                    None
                };

                let Some(resolved) = resolved_owner else {
                    tracing::warn!(
                        target: "nexus_store::history",
                        seq = *seq,
                        message_id = %id,
                        reason = "unresolved_recipient",
                        "history.outbox.quarantined"
                    );
                    quarantined.push((
                        *seq,
                        id.clone(),
                        recipient.clone(),
                        runtime.clone(),
                        *at,
                        "unresolved_recipient",
                    ));
                    continue;
                };

                tx.execute(
                    "INSERT INTO core_delivery_receipts
                      (message_id, recipient_agent_id, delivered_at, stage, settled_at)
                      VALUES (?1,?2,?3,'delivered',?3) ON CONFLICT(message_id,recipient_agent_id)
                      DO UPDATE SET stage='delivered',delivered_at=excluded.delivered_at,
                        settled_at=excluded.settled_at WHERE core_delivery_receipts.delivered_at IS NULL",
                    params![id.as_str(), resolved.as_str(), *at],
                )
                .await?;
                // Recovery also handles a crash just after the transport commit.
                // Never clear a queued channel obligation through this path.
                tx.execute(
                    "DELETE FROM delivery_obligations
                     WHERE message_id=?1 AND recipient_agent_id=?2 AND state!='queued'",
                    params![id.as_str(), resolved.as_str()],
                )
                .await?;
            }
        }
        Ok::<(), NexusError>(())
    }
    .await;
    if let Err(error) = result {
        tx.rollback(&error).await?;
        return Err(error);
    }
    tx.commit().await?;
    let retire_tx = store.begin_write_txn("history_retire").await?;
    let retire_res = async {
        let now_ms = nexus_common::now();
        for (seq, message_id, recipient, runtime_id, settled_at, reason) in &quarantined {
            retire_tx
                .execute(
                    "INSERT INTO history_outbox_quarantine
                       (seq, message_id, recipient, runtime_id, settled_at, reason, quarantined_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(seq) DO NOTHING",
                    params![
                        *seq,
                        message_id.as_str(),
                        recipient.as_deref(),
                        runtime_id.as_deref(),
                        *settled_at,
                        *reason,
                        now_ms
                    ],
                )
                .await?;
        }
        retire_tx
            .execute("DELETE FROM history_outbox WHERE seq<=?1", params![*last])
            .await?;
        Ok::<(), NexusError>(())
    }
    .await;
    if let Err(error) = retire_res {
        retire_tx.rollback(&error).await?;
        return Err(error);
    }
    retire_tx.commit().await?;
    tracing::debug!(
        target: "nexus_store::history",
        count = batch.len(),
        quarantined = quarantined.len(),
        "history.outbox.committed"
    );
    Ok(batch.len() as u64)
}

/// Opt-in cleanup. An outstanding obligation on any subscriber pins the
/// entire message's ACK set. A replay never restarts the retention clock.
pub async fn prune(
    store: &Store,
    thread_cutoff_ms: Option<i64>,
    receipt_cutoff_ms: Option<i64>,
    limit: u32,
) -> Result<(u64, u64), NexusError> {
    if limit == 0 || (thread_cutoff_ms.is_none() && receipt_cutoff_ms.is_none()) {
        return Ok((0, 0));
    }
    let bound = i64::from(limit.min(512));
    let threads = if let Some(cutoff) = thread_cutoff_ms {
        store
            .execute_identity_parameterized_write(
                "history_thread_prune",
                "DELETE FROM core_thread_messages WHERE message_id IN (
              SELECT t.message_id FROM core_thread_messages t WHERE t.created_at < ?1
              AND NOT EXISTS (SELECT 1 FROM delivery_obligations d WHERE d.message_id=t.message_id)
              ORDER BY t.created_at,t.message_id LIMIT ?2)",
                params![cutoff, bound],
            )
            .await?
    } else {
        0
    };
    let receipts = if let Some(cutoff) = receipt_cutoff_ms {
        store
            .execute_identity_parameterized_write(
                "history_receipt_prune",
                "DELETE FROM core_delivery_receipts WHERE (message_id,recipient_agent_id) IN (
              SELECT r.message_id,r.recipient_agent_id FROM core_delivery_receipts r
              WHERE r.settled_at < ?1 AND (r.delivered_at IS NULL OR r.inbox_applied_at IS NOT NULL)
              AND NOT EXISTS (SELECT 1 FROM delivery_obligations d WHERE d.message_id=r.message_id)
              ORDER BY r.settled_at,r.message_id,r.recipient_agent_id LIMIT ?2)",
                params![cutoff, bound],
            )
            .await?
    } else {
        0
    };
    if threads + receipts > 0 {
        tracing::info!(target: "nexus_store::history",threads,receipts,"history.retention.pruned");
    }
    Ok((threads, receipts))
}

/// Read only committed receipts. Do not hold the writer while calling a plugin.
pub async fn inbox_pending(store: &Store) -> Result<Vec<(String, String)>, NexusError> {
    let _guard = store.lock_identity_write().await;
    let conn = store.identity_conn();
    if !conn.raw().is_autocommit() {
        return Err(NexusError::Store("uncommitted receipt transaction".into()));
    }
    let mut rows = conn
        .query(
            "SELECT message_id, recipient_agent_id FROM core_delivery_receipts
        WHERE delivered_at IS NOT NULL AND inbox_applied_at IS NULL
        ORDER BY message_id, recipient_agent_id LIMIT 32",
            (),
        )
        .await
        .map_err(store_err)?;
    let mut keys = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        keys.push((get_text(&row, 0)?, get_text(&row, 1)?));
    }
    Ok(keys)
}

/// CAS by delivery key. Never mark an unproved recipient applied.
pub async fn inbox_confirm(store: &Store, keys: &[(String, String)]) -> Result<(), NexusError> {
    let tx = store.begin_identity_write_txn("inbox_confirm").await?;
    let at = nexus_common::now();
    for (mid, aid) in keys {
        if let Err(error) = tx
            .execute(
                "UPDATE core_delivery_receipts SET inbox_applied_at=?3
             WHERE message_id=?1 AND recipient_agent_id=?2 AND delivered_at IS NOT NULL
             AND inbox_applied_at IS NULL",
                params![mid.as_str(), aid.as_str(), at],
            )
            .await
        {
            tx.rollback(&error).await?;
            return Err(error);
        }
    }
    tx.commit().await
}

/// A late handoff after recovery must never requeue a previously delivered DM.
pub async fn inbox_has_receipt(store: &Store, mid: &str, aid: &str) -> Result<bool, NexusError> {
    if !store.has_split_authority() {
        return Ok(false);
    }
    let _guard = store.lock_identity_write().await;
    let conn = store.identity_conn();
    if !conn.raw().is_autocommit() {
        return Err(NexusError::Store("uncommitted receipt transaction".into()));
    }
    let mut rows = conn
        .query(
            "SELECT delivered_at FROM core_delivery_receipts
        WHERE message_id=?1 AND recipient_agent_id=?2 AND delivered_at IS NOT NULL",
            params![mid, aid],
        )
        .await
        .map_err(store_err)?;
    Ok(rows.next().await.map_err(store_err)?.is_some())
}

/// Durable thread message persisted in `core_thread_messages`, independent of queue lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreThreadMessage {
    pub message_id: String,
    pub kind: String,
    pub from_name: Option<String>,
    pub from_agent_id: Option<String>,
    pub to_name: Option<String>,
    pub to_agent_id: Option<String>,
    pub thread_id: String,
    pub topic: Option<String>,
    pub summary: Option<String>,
    pub body: String,
    pub provenance_json: String,
    pub created_at: i64,
    pub metadata_json: String,
    pub mention_json: String,
    pub project: Option<String>,
    pub sender_session_id: Option<String>,
    pub idempotency_key: Option<String>,
}

/// Membership-checked, single-snapshot, portable-SQL read of permanent core thread history.
///
/// Non-operator callers must hold an active membership row (`left_at IS NULL`) in
/// `routing_thread_members` keyed by stable `agent_id`. The membership check and message read
/// execute inside a single SQL statement (single read snapshot) so concurrent revocation and new
/// posts can never leak post-revocation content. Returns up to `limit` (clamped to `1..=200`)
/// messages strictly before `(before_created_at, before_message_id)` when provided, ordered
/// chronologically by `(created_at ASC, message_id ASC)`.
pub async fn read_thread_page(
    store: &Store,
    thread_id: &str,
    caller_agent_id: Option<&str>,
    is_operator: bool,
    before: Option<(i64, Option<&str>)>,
    limit: u32,
) -> Result<Vec<CoreThreadMessage>, NexusError> {
    let tid = thread_id.trim();
    if tid.is_empty() {
        return Err(NexusError::Invalid("thread_id is required".into()));
    }
    let conn = store.identity_conn();
    let bound = i64::from(limit.clamp(1, 200));
    let mut out = Vec::new();
    if is_operator {
        let mut rows = match before {
            Some((before_ts, Some(before_id))) => conn
                .query(
                    "SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
                            thread_id, topic, summary, body, provenance_json, created_at,
                            metadata_json, mention_json, project, sender_session_id, idempotency_key
                     FROM core_thread_messages
                     WHERE thread_id = ?1
                       AND (created_at < ?2 OR (created_at = ?2 AND message_id < ?3))
                     ORDER BY created_at DESC, message_id DESC
                     LIMIT ?4",
                    params![tid, before_ts, before_id, bound],
                )
                .await
                .map_err(store_err)?,
            Some((before_ts, None)) => conn
                .query(
                    "SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
                            thread_id, topic, summary, body, provenance_json, created_at,
                            metadata_json, mention_json, project, sender_session_id, idempotency_key
                     FROM core_thread_messages
                     WHERE thread_id = ?1 AND created_at < ?2
                     ORDER BY created_at DESC, message_id DESC
                     LIMIT ?3",
                    params![tid, before_ts, bound],
                )
                .await
                .map_err(store_err)?,
            None => conn
                .query(
                    "SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
                            thread_id, topic, summary, body, provenance_json, created_at,
                            metadata_json, mention_json, project, sender_session_id, idempotency_key
                     FROM core_thread_messages
                     WHERE thread_id = ?1
                     ORDER BY created_at DESC, message_id DESC
                     LIMIT ?2",
                    params![tid, bound],
                )
                .await
                .map_err(store_err)?,
        };
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_thread_message(&row, 0)?);
        }
    } else {
        let Some(agent_id) = caller_agent_id.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(NexusError::Unauthorized);
        };
        // Single-statement LEFT JOIN driven by active routing_thread_members (`left_at IS NULL`)
        // guarantees membership check and message page read share the exact same snapshot:
        // - 0 rows => caller is not an active member (Unauthorized).
        // - >=1 rows with NULL message_id => caller is an active member of an empty/exhausted page.
        let mut rows = match before {
            Some((before_ts, Some(before_id))) => conn
                .query(
                    "SELECT m.thread_id,
                            t.message_id, t.kind, t.from_name, t.from_agent_id, t.to_name, t.to_agent_id,
                            t.thread_id, t.topic, t.summary, t.body, t.provenance_json, t.created_at,
                            t.metadata_json, t.mention_json, t.project, t.sender_session_id, t.idempotency_key
                     FROM routing_thread_members m
                     LEFT JOIN core_thread_messages t
                       ON t.thread_id = m.thread_id
                      AND (t.created_at < ?3 OR (t.created_at = ?3 AND t.message_id < ?4))
                     WHERE m.thread_id = ?1 AND m.agent_id = ?2 AND m.left_at IS NULL
                     ORDER BY t.created_at DESC, t.message_id DESC
                     LIMIT ?5",
                    params![tid, agent_id, before_ts, before_id, bound],
                )
                .await
                .map_err(store_err)?,
            Some((before_ts, None)) => conn
                .query(
                    "SELECT m.thread_id,
                            t.message_id, t.kind, t.from_name, t.from_agent_id, t.to_name, t.to_agent_id,
                            t.thread_id, t.topic, t.summary, t.body, t.provenance_json, t.created_at,
                            t.metadata_json, t.mention_json, t.project, t.sender_session_id, t.idempotency_key
                     FROM routing_thread_members m
                     LEFT JOIN core_thread_messages t
                       ON t.thread_id = m.thread_id
                      AND t.created_at < ?3
                     WHERE m.thread_id = ?1 AND m.agent_id = ?2 AND m.left_at IS NULL
                     ORDER BY t.created_at DESC, t.message_id DESC
                     LIMIT ?4",
                    params![tid, agent_id, before_ts, bound],
                )
                .await
                .map_err(store_err)?,
            None => conn
                .query(
                    "SELECT m.thread_id,
                            t.message_id, t.kind, t.from_name, t.from_agent_id, t.to_name, t.to_agent_id,
                            t.thread_id, t.topic, t.summary, t.body, t.provenance_json, t.created_at,
                            t.metadata_json, t.mention_json, t.project, t.sender_session_id, t.idempotency_key
                     FROM routing_thread_members m
                     LEFT JOIN core_thread_messages t
                       ON t.thread_id = m.thread_id
                     WHERE m.thread_id = ?1 AND m.agent_id = ?2 AND m.left_at IS NULL
                     ORDER BY t.created_at DESC, t.message_id DESC
                     LIMIT ?3",
                    params![tid, agent_id, bound],
                )
                .await
                .map_err(store_err)?,
        };
        let mut authorized = false;
        while let Some(row) = rows.next().await.map_err(store_err)? {
            authorized = true;
            if get_opt_text(&row, 1)?.is_some() {
                out.push(row_to_thread_message(&row, 1)?);
            }
        }
        if !authorized {
            return Err(NexusError::Unauthorized);
        }
    }
    out.reverse();
    Ok(out)
}

/// Membership-checked, single-snapshot lookup of a single permanent thread message by `message_id`.
///
/// Returns `Ok(None)` when `message_id` is not in `core_thread_messages`, `Err(Unauthorized)` when
/// it exists in a thread where the non-operator caller is not an active member (`left_at IS NULL`),
/// and `Ok(Some(msg))` when found and authorized.
pub async fn read_thread_message_by_id(
    store: &Store,
    message_id: &str,
    caller_agent_id: Option<&str>,
    is_operator: bool,
) -> Result<Option<CoreThreadMessage>, NexusError> {
    let mid = message_id.trim();
    if mid.is_empty() {
        return Ok(None);
    }
    let conn = store.identity_conn();
    if is_operator {
        let mut rows = conn
            .query(
                "SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
                        thread_id, topic, summary, body, provenance_json, created_at,
                        metadata_json, mention_json, project, sender_session_id, idempotency_key
                 FROM core_thread_messages
                 WHERE message_id = ?1
                 LIMIT 1",
                params![mid],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        return Ok(Some(row_to_thread_message(&row, 0)?));
    }
    let agent_id = caller_agent_id.map(str::trim).filter(|s| !s.is_empty());
    let mut rows = conn
        .query(
            "SELECT m.thread_id,
                    t.message_id, t.kind, t.from_name, t.from_agent_id, t.to_name, t.to_agent_id,
                    t.thread_id, t.topic, t.summary, t.body, t.provenance_json, t.created_at,
                    t.metadata_json, t.mention_json, t.project, t.sender_session_id, t.idempotency_key
             FROM core_thread_messages t
             LEFT JOIN routing_thread_members m
               ON m.thread_id = t.thread_id
              AND m.agent_id = ?2
              AND m.left_at IS NULL
             WHERE t.message_id = ?1
             LIMIT 1",
            params![mid, agent_id],
        )
        .await
        .map_err(store_err)?;
    let Some(row) = rows.next().await.map_err(store_err)? else {
        return Ok(None);
    };
    if get_opt_text(&row, 0)?.is_none() {
        return Err(NexusError::Unauthorized);
    }
    Ok(Some(row_to_thread_message(&row, 1)?))
}

fn row_to_thread_message(row: &libsql::Row, offset: i32) -> Result<CoreThreadMessage, NexusError> {
    Ok(CoreThreadMessage {
        message_id: get_text(row, offset)?,
        kind: get_text(row, offset + 1)?,
        from_name: get_opt_text(row, offset + 2)?,
        from_agent_id: get_opt_text(row, offset + 3)?,
        to_name: get_opt_text(row, offset + 4)?,
        to_agent_id: get_opt_text(row, offset + 5)?,
        thread_id: get_text(row, offset + 6)?,
        topic: get_opt_text(row, offset + 7)?,
        summary: get_opt_text(row, offset + 8)?,
        body: get_text(row, offset + 9)?,
        provenance_json: get_text(row, offset + 10)?,
        created_at: row.get::<i64>(offset + 11).map_err(store_err)?,
        metadata_json: get_text(row, offset + 12)?,
        mention_json: get_text(row, offset + 13)?,
        project: get_opt_text(row, offset + 14)?,
        sender_session_id: get_opt_text(row, offset + 15)?,
        idempotency_key: get_opt_text(row, offset + 16)?,
    })
}
