//! Per-receiver mute switches, delivery/failure stats, and recent messages for jobs
//! and automated notification sources shown in the session brief.
//!
//! Direct messages from agents or humans never enter these tables and cannot be muted.
//! Mute switches survive both restarts and the 30-day list silence expiry so a muted
//! source never silently turns itself back on.

use nexus_common::error::NexusError;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Store;

fn store_err(e: libsql::Error) -> NexusError {
    NexusError::Store(e.to_string())
}

/// Sources silent for longer than 30 days leave `jobs.for_agent` while keeping mute rows.
pub const JOB_SILENCE_EXPIRY_MS: i64 = 30 * 24 * 60 * 60 * 1000;
/// Maximum retained recent message excerpts per `(source, agent_id)` pair.
pub const MAX_RECENT_MESSAGES_PER_PAIR: i64 = 20;

pub const JOB_RECEIVER_PREFS_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS job_receiver_mutes (
    source        TEXT NOT NULL,
    agent_id      TEXT NOT NULL,
    muted         INTEGER NOT NULL DEFAULT 1,
    muted_by      TEXT,
    muted_at_ms   INTEGER,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (source, agent_id)
);
CREATE INDEX IF NOT EXISTS idx_job_receiver_mutes_agent
    ON job_receiver_mutes(agent_id);

CREATE TABLE IF NOT EXISTS job_receiver_stats (
    source                    TEXT NOT NULL,
    agent_id                  TEXT NOT NULL,
    kind                      TEXT NOT NULL DEFAULT 'notify_source',
    from_outside              INTEGER NOT NULL DEFAULT 1,
    title                     TEXT,
    summary                   TEXT,
    proven_sender             INTEGER NOT NULL DEFAULT 1,
    last_delivered_at_ms      INTEGER,
    last_seen_at_ms           INTEGER NOT NULL,
    delivered_day             TEXT NOT NULL DEFAULT '',
    delivered_today           INTEGER NOT NULL DEFAULT 0,
    failure_since_ms          INTEGER,
    failure_consecutive_count INTEGER NOT NULL DEFAULT 0,
    failure_last_reason       TEXT,
    PRIMARY KEY (source, agent_id)
);
CREATE INDEX IF NOT EXISTS idx_job_receiver_stats_agent
    ON job_receiver_stats(agent_id);

CREATE TABLE IF NOT EXISTS job_receiver_messages (
    id         TEXT PRIMARY KEY,
    source     TEXT NOT NULL,
    agent_id   TEXT NOT NULL,
    message_id TEXT,
    at_ms      INTEGER NOT NULL,
    text       TEXT NOT NULL,
    status     TEXT NOT NULL CHECK (status IN ('delivered', 'failed')),
    reason     TEXT
);
CREATE INDEX IF NOT EXISTS idx_job_receiver_messages_pair_time
    ON job_receiver_messages(source, agent_id, at_ms DESC);
"#;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct JobReceiverMuteRow {
    pub source: String,
    pub agent_id: String,
    pub muted: bool,
    pub muted_by: Option<String>,
    pub muted_at_ms: Option<i64>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct JobReceiverStatRow {
    pub source: String,
    pub agent_id: String,
    pub kind: String,
    pub from_outside: bool,
    pub title: Option<String>,
    pub summary: Option<String>,
    pub proven_sender: bool,
    pub last_delivered_at_ms: Option<i64>,
    pub last_seen_at_ms: i64,
    pub delivered_day: String,
    pub delivered_today: i64,
    pub failure_since_ms: Option<i64>,
    pub failure_consecutive_count: i64,
    pub failure_last_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct JobReceiverMessageRow {
    pub id: String,
    pub source: String,
    pub agent_id: String,
    pub message_id: Option<String>,
    pub at_ms: i64,
    pub text: String,
    pub status: String,
    pub reason: Option<String>,
}

pub struct RecordJobDelivery<'a> {
    pub source: &'a str,
    pub agent_id: &'a str,
    pub kind: &'a str,
    pub from_outside: bool,
    pub title: Option<&'a str>,
    pub summary: Option<&'a str>,
    pub proven_sender: bool,
    pub message_id: Option<&'a str>,
    pub text: &'a str,
    pub now_ms: i64,
}

pub struct RecordJobFailure<'a> {
    pub source: &'a str,
    pub agent_id: &'a str,
    pub kind: &'a str,
    pub from_outside: bool,
    pub title: Option<&'a str>,
    pub summary: Option<&'a str>,
    pub proven_sender: bool,
    pub text: &'a str,
    pub reason: &'a str,
    pub now_ms: i64,
}

pub fn utc_day_key(now_ms: i64) -> String {
    let days = now_ms.div_euclid(86_400_000);
    // Howard Hinnant's civil_from_days algorithm (Unix epoch 1970-01-01 = day 0).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    format!("{year:04}-{m:02}-{d:02}")
}

fn truncate_excerpt(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

pub struct JobReceiverPrefs<'a> {
    store: &'a Store,
}

impl<'a> JobReceiverPrefs<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn is_muted(&self, source: &str, agent_id: &str) -> Result<bool, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT muted FROM job_receiver_mutes WHERE source = ?1 AND agent_id = ?2 LIMIT 1",
                libsql::params![source, agent_id],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(false);
        };
        Ok(row.get::<i64>(0).map_err(store_err)? != 0)
    }

    pub async fn get_mute(
        &self,
        source: &str,
        agent_id: &str,
    ) -> Result<Option<JobReceiverMuteRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT source, agent_id, muted, muted_by, muted_at_ms, updated_at_ms
                 FROM job_receiver_mutes
                 WHERE source = ?1 AND agent_id = ?2
                 LIMIT 1",
                libsql::params![source, agent_id],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(JobReceiverMuteRow {
            source: row.get(0).map_err(store_err)?,
            agent_id: row.get(1).map_err(store_err)?,
            muted: row.get::<i64>(2).map_err(store_err)? != 0,
            muted_by: row.get(3).map_err(store_err)?,
            muted_at_ms: row.get(4).map_err(store_err)?,
            updated_at_ms: row.get(5).map_err(store_err)?,
        }))
    }

    pub async fn list_mutes_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Vec<JobReceiverMuteRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT source, agent_id, muted, muted_by, muted_at_ms, updated_at_ms
                 FROM job_receiver_mutes
                 WHERE agent_id = ?1
                 ORDER BY source ASC",
                libsql::params![agent_id],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(JobReceiverMuteRow {
                source: row.get(0).map_err(store_err)?,
                agent_id: row.get(1).map_err(store_err)?,
                muted: row.get::<i64>(2).map_err(store_err)? != 0,
                muted_by: row.get(3).map_err(store_err)?,
                muted_at_ms: row.get(4).map_err(store_err)?,
                updated_at_ms: row.get(5).map_err(store_err)?,
            });
        }
        Ok(out)
    }

    pub async fn list_mutes_for_source(
        &self,
        source: &str,
    ) -> Result<Vec<JobReceiverMuteRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT source, agent_id, muted, muted_by, muted_at_ms, updated_at_ms
                 FROM job_receiver_mutes
                 WHERE source = ?1
                 ORDER BY agent_id ASC",
                libsql::params![source],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(JobReceiverMuteRow {
                source: row.get(0).map_err(store_err)?,
                agent_id: row.get(1).map_err(store_err)?,
                muted: row.get::<i64>(2).map_err(store_err)? != 0,
                muted_by: row.get(3).map_err(store_err)?,
                muted_at_ms: row.get(4).map_err(store_err)?,
                updated_at_ms: row.get(5).map_err(store_err)?,
            });
        }
        Ok(out)
    }

    /// Persist an agent-scoped enable/disable switch. `enabled == false` mutes.
    pub async fn set_enabled(
        &self,
        source: &str,
        agent_id: &str,
        enabled: bool,
        actor: &str,
        now_ms: i64,
    ) -> Result<JobReceiverMuteRow, NexusError> {
        let muted = !enabled;
        let muted_by = if muted { Some(actor.to_string()) } else { None };
        let muted_at_ms = if muted { Some(now_ms) } else { None };
        let tx = self
            .store
            .begin_write_txn("job_receiver_mutes.set_enabled")
            .await?;
        if let Err(err) = tx
            .execute(
                "INSERT INTO job_receiver_mutes (source, agent_id, muted, muted_by, muted_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(source, agent_id) DO UPDATE SET
                   muted = excluded.muted,
                   muted_by = excluded.muted_by,
                   muted_at_ms = excluded.muted_at_ms,
                   updated_at_ms = excluded.updated_at_ms",
                libsql::params![
                    source,
                    agent_id,
                    if muted { 1i64 } else { 0i64 },
                    muted_by.as_deref(),
                    muted_at_ms,
                    now_ms,
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await?;
        Ok(JobReceiverMuteRow {
            source: source.to_string(),
            agent_id: agent_id.to_string(),
            muted,
            muted_by,
            muted_at_ms,
            updated_at_ms: now_ms,
        })
    }

    /// Record a successful delivery, resetting consecutive failure state for this receiver.
    pub async fn record_delivery(&self, params: RecordJobDelivery<'_>) -> Result<(), NexusError> {
        let day = utc_day_key(params.now_ms);
        let entry_id = params
            .message_id
            .filter(|id| !id.trim().is_empty())
            .map(|id| format!("jrm_{id}_{}", params.agent_id))
            .unwrap_or_else(|| format!("jrm_{}", Uuid::new_v4().simple()));
        let excerpt = truncate_excerpt(params.text, 500);
        let tx = self
            .store
            .begin_write_txn("job_receiver_prefs.record_delivery")
            .await?;
        if let Err(err) = tx
            .execute(
                "INSERT INTO job_receiver_stats (
                    source, agent_id, kind, from_outside, title, summary, proven_sender,
                    last_delivered_at_ms, last_seen_at_ms, delivered_day, delivered_today,
                    failure_since_ms, failure_consecutive_count, failure_last_reason
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?9, 1, NULL, 0, NULL)
                 ON CONFLICT(source, agent_id) DO UPDATE SET
                    kind = excluded.kind,
                    from_outside = excluded.from_outside,
                    title = COALESCE(excluded.title, job_receiver_stats.title),
                    summary = COALESCE(excluded.summary, job_receiver_stats.summary),
                    proven_sender = excluded.proven_sender,
                    last_delivered_at_ms = excluded.last_delivered_at_ms,
                    last_seen_at_ms = excluded.last_seen_at_ms,
                    delivered_today = CASE
                        WHEN job_receiver_stats.delivered_day = excluded.delivered_day
                        THEN job_receiver_stats.delivered_today + 1
                        ELSE 1
                    END,
                    delivered_day = excluded.delivered_day,
                    failure_since_ms = NULL,
                    failure_consecutive_count = 0,
                    failure_last_reason = NULL",
                libsql::params![
                    params.source,
                    params.agent_id,
                    params.kind,
                    if params.from_outside { 1i64 } else { 0i64 },
                    params.title,
                    params.summary,
                    if params.proven_sender { 1i64 } else { 0i64 },
                    params.now_ms,
                    day.as_str(),
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        if let Err(err) = tx
            .execute(
                "INSERT OR REPLACE INTO job_receiver_messages (
                    id, source, agent_id, message_id, at_ms, text, status, reason
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'delivered', NULL)",
                libsql::params![
                    entry_id.as_str(),
                    params.source,
                    params.agent_id,
                    params.message_id,
                    params.now_ms,
                    excerpt.as_str(),
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        if let Err(err) = tx
            .execute(
                "DELETE FROM job_receiver_messages
                 WHERE source = ?1 AND agent_id = ?2
                   AND id NOT IN (
                       SELECT id FROM job_receiver_messages
                       WHERE source = ?1 AND agent_id = ?2
                       ORDER BY at_ms DESC, id DESC
                       LIMIT ?3
                   )",
                libsql::params![params.source, params.agent_id, MAX_RECENT_MESSAGES_PER_PAIR],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    /// Record a refused or failed delivery for this receiver (even when no message was created).
    pub async fn record_failure(&self, params: RecordJobFailure<'_>) -> Result<(), NexusError> {
        let day = utc_day_key(params.now_ms);
        let entry_id = format!("jrm_{}", Uuid::new_v4().simple());
        let excerpt = truncate_excerpt(params.text, 500);
        let reason_excerpt = truncate_excerpt(params.reason, 400);
        let tx = self
            .store
            .begin_write_txn("job_receiver_prefs.record_failure")
            .await?;
        if let Err(err) = tx
            .execute(
                "INSERT INTO job_receiver_stats (
                    source, agent_id, kind, from_outside, title, summary, proven_sender,
                    last_delivered_at_ms, last_seen_at_ms, delivered_day, delivered_today,
                    failure_since_ms, failure_consecutive_count, failure_last_reason
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8, ?9, 0, ?8, 1, ?10)
                 ON CONFLICT(source, agent_id) DO UPDATE SET
                    kind = excluded.kind,
                    from_outside = excluded.from_outside,
                    title = COALESCE(excluded.title, job_receiver_stats.title),
                    summary = COALESCE(excluded.summary, job_receiver_stats.summary),
                    proven_sender = excluded.proven_sender,
                    last_seen_at_ms = excluded.last_seen_at_ms,
                    failure_since_ms = COALESCE(job_receiver_stats.failure_since_ms, excluded.failure_since_ms),
                    failure_consecutive_count = job_receiver_stats.failure_consecutive_count + 1,
                    failure_last_reason = excluded.failure_last_reason",
                libsql::params![
                    params.source,
                    params.agent_id,
                    params.kind,
                    if params.from_outside { 1i64 } else { 0i64 },
                    params.title,
                    params.summary,
                    if params.proven_sender { 1i64 } else { 0i64 },
                    params.now_ms,
                    day.as_str(),
                    reason_excerpt.as_str(),
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        if let Err(err) = tx
            .execute(
                "INSERT INTO job_receiver_messages (
                    id, source, agent_id, message_id, at_ms, text, status, reason
                 ) VALUES (?1, ?2, ?3, NULL, ?4, ?5, 'failed', ?6)",
                libsql::params![
                    entry_id.as_str(),
                    params.source,
                    params.agent_id,
                    params.now_ms,
                    excerpt.as_str(),
                    reason_excerpt.as_str(),
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        if let Err(err) = tx
            .execute(
                "DELETE FROM job_receiver_messages
                 WHERE source = ?1 AND agent_id = ?2
                   AND id NOT IN (
                       SELECT id FROM job_receiver_messages
                       WHERE source = ?1 AND agent_id = ?2
                       ORDER BY at_ms DESC, id DESC
                       LIMIT ?3
                   )",
                libsql::params![params.source, params.agent_id, MAX_RECENT_MESSAGES_PER_PAIR],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    pub async fn list_stats_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Vec<JobReceiverStatRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT source, agent_id, kind, from_outside, title, summary, proven_sender,
                        last_delivered_at_ms, last_seen_at_ms, delivered_day, delivered_today,
                        failure_since_ms, failure_consecutive_count, failure_last_reason
                 FROM job_receiver_stats
                 WHERE agent_id = ?1
                 ORDER BY last_seen_at_ms DESC",
                libsql::params![agent_id],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(JobReceiverStatRow {
                source: row.get(0).map_err(store_err)?,
                agent_id: row.get(1).map_err(store_err)?,
                kind: row.get(2).map_err(store_err)?,
                from_outside: row.get::<i64>(3).map_err(store_err)? != 0,
                title: row.get(4).map_err(store_err)?,
                summary: row.get(5).map_err(store_err)?,
                proven_sender: row.get::<i64>(6).map_err(store_err)? != 0,
                last_delivered_at_ms: row.get(7).map_err(store_err)?,
                last_seen_at_ms: row.get(8).map_err(store_err)?,
                delivered_day: row.get(9).map_err(store_err)?,
                delivered_today: row.get(10).map_err(store_err)?,
                failure_since_ms: row.get(11).map_err(store_err)?,
                failure_consecutive_count: row.get(12).map_err(store_err)?,
                failure_last_reason: row.get(13).map_err(store_err)?,
            });
        }
        Ok(out)
    }

    pub async fn list_stats_for_source(
        &self,
        source: &str,
    ) -> Result<Vec<JobReceiverStatRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT source, agent_id, kind, from_outside, title, summary, proven_sender,
                        last_delivered_at_ms, last_seen_at_ms, delivered_day, delivered_today,
                        failure_since_ms, failure_consecutive_count, failure_last_reason
                 FROM job_receiver_stats
                 WHERE source = ?1
                 ORDER BY agent_id ASC",
                libsql::params![source],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(JobReceiverStatRow {
                source: row.get(0).map_err(store_err)?,
                agent_id: row.get(1).map_err(store_err)?,
                kind: row.get(2).map_err(store_err)?,
                from_outside: row.get::<i64>(3).map_err(store_err)? != 0,
                title: row.get(4).map_err(store_err)?,
                summary: row.get(5).map_err(store_err)?,
                proven_sender: row.get::<i64>(6).map_err(store_err)? != 0,
                last_delivered_at_ms: row.get(7).map_err(store_err)?,
                last_seen_at_ms: row.get(8).map_err(store_err)?,
                delivered_day: row.get(9).map_err(store_err)?,
                delivered_today: row.get(10).map_err(store_err)?,
                failure_since_ms: row.get(11).map_err(store_err)?,
                failure_consecutive_count: row.get(12).map_err(store_err)?,
                failure_last_reason: row.get(13).map_err(store_err)?,
            });
        }
        Ok(out)
    }

    pub async fn recent_messages(
        &self,
        source: &str,
        agent_id: &str,
        limit: i64,
    ) -> Result<Vec<JobReceiverMessageRow>, NexusError> {
        let clamped = limit.clamp(1, MAX_RECENT_MESSAGES_PER_PAIR);
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT id, source, agent_id, message_id, at_ms, text, status, reason
                 FROM job_receiver_messages
                 WHERE source = ?1 AND agent_id = ?2
                 ORDER BY at_ms DESC, id DESC
                 LIMIT ?3",
                libsql::params![source, agent_id, clamped],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(JobReceiverMessageRow {
                id: row.get(0).map_err(store_err)?,
                source: row.get(1).map_err(store_err)?,
                agent_id: row.get(2).map_err(store_err)?,
                message_id: row.get(3).map_err(store_err)?,
                at_ms: row.get(4).map_err(store_err)?,
                text: row.get(5).map_err(store_err)?,
                status: row.get(6).map_err(store_err)?,
                reason: row.get(7).map_err(store_err)?,
            });
        }
        Ok(out)
    }
}
