//! The `stream_events` repo — the volatile ACP/session stream lane.
//!
//! The daemon appends one row per `agent.update` (text / thinking / tool_call / plan / commands /
//! turn_end) as the turn streams. The rows live in the attached volatile `mem.stream_events`
//! database (tmpfs for local stores, anonymous memory for pure test stores) so token deltas never
//! fsync into the durable Nexus file. Final `/agent` history is materialized into
//! `agent_session_messages` at turn end.

use std::collections::{HashMap, VecDeque};

use libsql::params;

use nexus_common::{now, NexusError};
use nexus_contracts::ids::SessionId;

use crate::error::store_err;
use crate::repos::{DeveloperEvents, Sessions};
use crate::state::Store;

/// Default maximum retained volatile stream rows per session.
pub const DEFAULT_MAX_ROWS_PER_SESSION: usize = 2_000;
/// Default maximum retained volatile stream payload bytes per session (4 MiB).
pub const DEFAULT_MAX_BYTES_PER_SESSION: usize = 4 * 1024 * 1024;
/// Default maximum retained volatile stream rows globally across all sessions.
pub const DEFAULT_MAX_GLOBAL_ROWS: usize = 20_000;
/// Default maximum retained volatile stream payload bytes globally across all sessions (32 MiB).
pub const DEFAULT_MAX_GLOBAL_BYTES: usize = 32 * 1024 * 1024;

const SHRINK_MEMORY_EVERY_EVICTIONS: usize = 256;
const MAX_EVICTED_THROUGH_SESSIONS: usize = 8_192;
const BYTE_EVICTION_BATCH: usize = 128;
const ROW_EVICTION_BATCH: usize = 512;

/// Snapshot of currently retained rows, payload bytes, and active sessions in `mem.stream_events`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StreamEventsStats {
    pub rows: usize,
    pub bytes: usize,
    pub sessions: usize,
}

/// Retention bounds for the volatile `mem.stream_events` lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamEventsBounds {
    pub max_rows_per_session: usize,
    pub max_bytes_per_session: usize,
    pub max_global_rows: usize,
    pub max_global_bytes: usize,
}

impl Default for StreamEventsBounds {
    fn default() -> Self {
        Self {
            max_rows_per_session: DEFAULT_MAX_ROWS_PER_SESSION,
            max_bytes_per_session: DEFAULT_MAX_BYTES_PER_SESSION,
            max_global_rows: DEFAULT_MAX_GLOBAL_ROWS,
            max_global_bytes: DEFAULT_MAX_GLOBAL_BYTES,
        }
    }
}

/// In-memory accounting, eviction watermarks, and mutation gate for `mem.stream_events`.
#[derive(Debug, Default)]
pub(crate) struct StreamEventsTracker {
    initialized: bool,
    per_session: HashMap<String, (usize, usize)>,
    global_rows: usize,
    global_bytes: usize,
    evicted_through: HashMap<String, i64>,
    evicted_order: VecDeque<String>,
    /// Conservative floor preserved when an idle session key is trimmed from `evicted_through`
    /// above `MAX_EVICTED_THROUGH_SESSIONS`, so ancient pruned cursors still emit a `Gap`.
    dropped_evicted_floor: Option<i64>,
    evictions_since_shrink: usize,
}

impl StreamEventsTracker {
    fn session_stats(&self, session_id: &str) -> (usize, usize) {
        self.per_session.get(session_id).copied().unwrap_or((0, 0))
    }

    fn record_insert(&mut self, session_id: &str, data_bytes: usize) {
        if let Some(entry) = self.per_session.get_mut(session_id) {
            entry.0 += 1;
            entry.1 = entry.1.saturating_add(data_bytes);
        } else {
            self.per_session
                .insert(session_id.to_string(), (1, data_bytes));
        }
        self.global_rows += 1;
        self.global_bytes = self.global_bytes.saturating_add(data_bytes);
    }

    fn record_delete(&mut self, session_id: &str, deleted_id: i64, deleted_bytes: usize) {
        self.record_evicted(session_id, deleted_id);
        self.evictions_since_shrink += 1;
        if !self.initialized {
            return;
        }
        if let Some(entry) = self.per_session.get_mut(session_id) {
            entry.0 = entry.0.saturating_sub(1);
            entry.1 = entry.1.saturating_sub(deleted_bytes);
            if entry.0 == 0 {
                self.per_session.remove(session_id);
            }
        }
        self.global_rows = self.global_rows.saturating_sub(1);
        self.global_bytes = self.global_bytes.saturating_sub(deleted_bytes);
    }

    fn record_evicted(&mut self, session_id: &str, deleted_id: i64) {
        let is_new = !self.evicted_through.contains_key(session_id);
        let entry = self
            .evicted_through
            .entry(session_id.to_string())
            .or_insert(deleted_id);
        if deleted_id > *entry {
            *entry = deleted_id;
        }
        if is_new {
            self.evicted_order.push_back(session_id.to_string());
            self.trim_evicted_through();
        }
    }

    fn trim_evicted_through(&mut self) {
        let mut remaining = self.evicted_order.len();
        while self.evicted_through.len() > MAX_EVICTED_THROUGH_SESSIONS && remaining > 0 {
            remaining -= 1;
            let Some(candidate) = self.evicted_order.pop_front() else {
                break;
            };
            if self.per_session.contains_key(&candidate) {
                self.evicted_order.push_back(candidate);
            } else if let Some(evicted_id) = self.evicted_through.remove(&candidate) {
                self.dropped_evicted_floor = Some(
                    self.dropped_evicted_floor
                        .map_or(evicted_id, |floor| floor.max(evicted_id)),
                );
            }
        }
    }

    fn evicted_through_for(&self, session_id: &str) -> Option<i64> {
        self.evicted_through
            .get(session_id)
            .copied()
            .or(self.dropped_evicted_floor)
    }
}

/// One volatile stream event (as read back from `mem.stream_events`).
#[derive(Debug, Clone, PartialEq)]
pub struct StreamEventRow {
    pub id: i64,
    pub session_id: String,
    pub kind: String,
    pub data: String,
    pub created_at: i64,
}

/// Accessor for the attached volatile `mem.stream_events` table.
pub struct StreamEvents<'a> {
    store: &'a Store,
}

impl<'a> StreamEvents<'a> {
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        StreamEvents { store }
    }

    /// Append one `agent.update` to the volatile lane (`created_at = now()`) and return its row id.
    ///
    /// Split-authority stores enforce [`StreamEventsBounds::default`] because the Gateway owns
    /// durable history and `mem.stream_events` is a bounded live-only buffer. Unified stores retain
    /// full open turns until `TurnEnd` materialization folds and evicts them.
    ///
    /// The durable `main` database must never receive these token-level rows; completed turns are
    /// recorded separately in `agent_session_messages`.
    /// `kind` is the wire `AgentUpdateKind` (`text`/`thinking`/…/`turn_end`); `data` is the
    /// JSON-encoded payload.
    pub async fn append(
        &self,
        session_id: &SessionId,
        kind: &str,
        data: &str,
    ) -> Result<i64, NexusError> {
        self.append_at(session_id, kind, data, now()).await
    }

    /// Append one `agent.update` to the volatile lane with an explicit `created_at` timestamp
    /// (falling back to `now()` if `created_at <= 0`) and return its row id.
    pub async fn append_at(
        &self,
        session_id: &SessionId,
        kind: &str,
        data: &str,
        created_at: i64,
    ) -> Result<i64, NexusError> {
        let bounds = self
            .store
            .has_split_authority()
            .then(StreamEventsBounds::default);
        let ts = if created_at > 0 { created_at } else { now() };
        self.append_inner(session_id, kind, data, bounds, ts).await
    }

    /// Append one `agent.update` to the volatile lane and enforce `bounds` by evicting oldest
    /// rows per-session and globally without ever self-evicting the newly inserted row.
    pub async fn append_with_bounds(
        &self,
        session_id: &SessionId,
        kind: &str,
        data: &str,
        bounds: StreamEventsBounds,
    ) -> Result<i64, NexusError> {
        self.append_inner(session_id, kind, data, Some(bounds), now())
            .await
    }

    async fn append_inner(
        &self,
        session_id: &SessionId,
        kind: &str,
        data: &str,
        bounds: Option<StreamEventsBounds>,
        ts: i64,
    ) -> Result<i64, NexusError> {
        let conn = self.store.stream_conn();
        let id = {
            let tracker_lock = self.store.stream_events_tracker();
            let mut tracker = tracker_lock.lock().await;
            hydrate_if_needed(&conn, &mut tracker).await?;

            let mut rows = conn
                .query(
                    "INSERT INTO mem.stream_events (session_id, kind, data, created_at) \
                     VALUES (?1, ?2, ?3, ?4) RETURNING id",
                    params![session_id.0.clone(), kind.to_string(), data.to_string(), ts],
                )
                .await
                .map_err(store_err)?;
            let id: i64 = rows
                .next()
                .await
                .map_err(store_err)?
                .ok_or_else(|| NexusError::Store("stream_events insert returned no id".into()))?
                .get(0)
                .map_err(store_err)?;
            drop(rows);

            tracker.record_insert(&session_id.0, data.len());
            if let Some(bounds) = bounds {
                prune_per_session(&conn, &mut tracker, &session_id.0, id, bounds).await?;
                prune_global(&conn, &mut tracker, id, bounds).await?;
                maybe_shrink_memory(&conn, &mut tracker).await?;
            }
            id
        };

        self.store.events().stream_row_appended().signal();
        if kind == "turn_end" {
            self.append_turn_end_lifecycle(session_id, ts).await?;
            self.store.events().turn_end_appended().signal();
        }
        Ok(id)
    }

    /// Snapshot retained row count, payload byte total, and active session count in
    /// `mem.stream_events`.
    pub async fn stats(&self) -> Result<StreamEventsStats, NexusError> {
        let conn = self.store.stream_conn();
        let tracker_lock = self.store.stream_events_tracker();
        let mut tracker = tracker_lock.lock().await;
        hydrate_if_needed(&conn, &mut tracker).await?;
        Ok(StreamEventsStats {
            rows: tracker.global_rows,
            bytes: tracker.global_bytes,
            sessions: tracker.per_session.len(),
        })
    }

    /// Read a session's volatile events with `id` greater than `after_id`, in order. `after_id = 0`
    /// returns the whole active in-memory turn buffer.
    pub async fn since(
        &self,
        session_id: &SessionId,
        after_id: i64,
    ) -> Result<Vec<StreamEventRow>, NexusError> {
        let tracker_lock = self.store.stream_events_tracker();
        let _tracker = tracker_lock.lock().await;
        query_since(&self.store.stream_conn(), session_id, after_id).await
    }

    /// Atomically read a session's retained volatile events after `after_id` together with the
    /// highest evicted row id for that session, if any rows were evicted.
    pub async fn since_with_eviction(
        &self,
        session_id: &SessionId,
        after_id: i64,
    ) -> Result<(Vec<StreamEventRow>, Option<i64>), NexusError> {
        let tracker_lock = self.store.stream_events_tracker();
        let tracker = tracker_lock.lock().await;
        let evicted = tracker.evicted_through_for(&session_id.0);
        let rows = query_since(&self.store.stream_conn(), session_id, after_id).await?;
        Ok((rows, evicted))
    }

    /// Highest row id evicted from `mem.stream_events` for `session_id`, if any.
    pub async fn evicted_through(&self, session_id: &SessionId) -> Option<i64> {
        let tracker_lock = self.store.stream_events_tracker();
        let tracker = tracker_lock.lock().await;
        tracker.evicted_through_for(&session_id.0)
    }

    /// Total retained rows in `mem.stream_events` across all sessions.
    pub async fn count_all(&self) -> Result<usize, NexusError> {
        let tracker_lock = self.store.stream_events_tracker();
        let mut tracker = tracker_lock.lock().await;
        hydrate_if_needed(&self.store.stream_conn(), &mut tracker).await?;
        Ok(tracker.global_rows)
    }

    /// Retained rows in `mem.stream_events` for `session_id`.
    pub async fn count_session(&self, session_id: &SessionId) -> Result<usize, NexusError> {
        let tracker_lock = self.store.stream_events_tracker();
        let mut tracker = tracker_lock.lock().await;
        hydrate_if_needed(&self.store.stream_conn(), &mut tracker).await?;
        Ok(tracker.session_stats(&session_id.0).0)
    }

    /// Evict a session's volatile rows up through `through_id`, normally after `turn_end` has
    /// committed the finalized `/agent` turn to the durable projection.
    pub async fn evict_session_through(
        &self,
        session_id: &SessionId,
        through_id: i64,
    ) -> Result<u64, NexusError> {
        self.evict_session_with_sql(
            session_id,
            through_id,
            "DELETE FROM mem.stream_events WHERE session_id = ?1 AND id <= ?2 \
             RETURNING id, length(CAST(data AS BLOB))",
        )
        .await
    }

    /// Evict a session's volatile rows strictly before `before_id`.
    pub(crate) async fn evict_session_before(
        &self,
        session_id: &SessionId,
        before_id: i64,
    ) -> Result<u64, NexusError> {
        self.evict_session_with_sql(
            session_id,
            before_id,
            "DELETE FROM mem.stream_events WHERE session_id = ?1 AND id < ?2 \
             RETURNING id, length(CAST(data AS BLOB))",
        )
        .await
    }

    async fn evict_session_with_sql(
        &self,
        session_id: &SessionId,
        bound_id: i64,
        sql: &str,
    ) -> Result<u64, NexusError> {
        let conn = self.store.stream_conn();
        let tracker_lock = self.store.stream_events_tracker();
        let mut tracker = tracker_lock.lock().await;
        let rows = conn
            .query(sql, params![session_id.0.clone(), bound_id])
            .await
            .map_err(store_err)?;
        let deleted = consume_deleted_rows(rows, &mut tracker, Some(&session_id.0)).await?;
        maybe_shrink_memory(&conn, &mut tracker).await?;
        Ok(deleted as u64)
    }

    async fn append_turn_end_lifecycle(
        &self,
        session_id: &SessionId,
        created_at: i64,
    ) -> Result<(), NexusError> {
        let Some(row) = Sessions::new(self.store)
            .find_by_session_id(session_id)
            .await?
        else {
            return Ok(());
        };
        if let Some(name) = row.name.as_deref() {
            let mode = match row.transport.as_deref() {
                Some("pty") => "headed",
                _ => "headless",
            };
            let data = serde_json::json!({
                "agentId": row.agent_id.as_deref(),
                "sessionId": session_id.0,
                "harness": row.agent.as_deref(),
                "mode": mode,
                "phase": "turn_end",
                "ts": created_at,
            })
            .to_string();
            DeveloperEvents::new(self.store)
                .append_agent_lifecycle_with_data(
                    name,
                    session_id,
                    "turn_end",
                    None,
                    Some(&data),
                    created_at,
                )
                .await?;
        }
        Ok(())
    }
}

async fn query_since(
    conn: &libsql::Connection,
    session_id: &SessionId,
    after_id: i64,
) -> Result<Vec<StreamEventRow>, NexusError> {
    let mut rows = conn
        .query(
            "SELECT id, session_id, kind, data, created_at FROM mem.stream_events \
             WHERE session_id = ?1 AND id > ?2 ORDER BY id ASC",
            params![session_id.0.clone(), after_id],
        )
        .await
        .map_err(store_err)?;

    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        out.push(StreamEventRow {
            id: row.get(0).map_err(store_err)?,
            session_id: row.get(1).map_err(store_err)?,
            kind: row.get(2).map_err(store_err)?,
            data: row.get(3).map_err(store_err)?,
            created_at: row.get(4).map_err(store_err)?,
        });
    }
    Ok(out)
}

async fn hydrate_if_needed(
    conn: &libsql::Connection,
    tracker: &mut StreamEventsTracker,
) -> Result<(), NexusError> {
    if tracker.initialized {
        return Ok(());
    }
    let mut rows = conn
        .query(
            "SELECT session_id, COUNT(*), COALESCE(SUM(length(CAST(data AS BLOB))), 0) \
             FROM mem.stream_events GROUP BY session_id",
            (),
        )
        .await
        .map_err(store_err)?;
    tracker.per_session.clear();
    tracker.global_rows = 0;
    tracker.global_bytes = 0;
    while let Some(row) = rows.next().await.map_err(store_err)? {
        let sid: String = row.get(0).map_err(store_err)?;
        let count = usize::try_from(row.get::<i64>(1).map_err(store_err)?.max(0))
            .unwrap_or(usize::MAX);
        let bytes = usize::try_from(row.get::<i64>(2).map_err(store_err)?.max(0))
            .unwrap_or(usize::MAX);
        if count > 0 {
            tracker.per_session.insert(sid, (count, bytes));
            tracker.global_rows = tracker.global_rows.saturating_add(count);
            tracker.global_bytes = tracker.global_bytes.saturating_add(bytes);
        }
    }
    tracker.initialized = true;
    Ok(())
}

async fn prune_per_session(
    conn: &libsql::Connection,
    tracker: &mut StreamEventsTracker,
    session_id: &str,
    new_id: i64,
    bounds: StreamEventsBounds,
) -> Result<(), NexusError> {
    loop {
        let (sess_rows, sess_bytes) = tracker.session_stats(session_id);
        let over_rows = sess_rows > bounds.max_rows_per_session;
        let over_bytes = sess_bytes > bounds.max_bytes_per_session;
        if (!over_rows && !over_bytes) || sess_rows <= 1 {
            break;
        }
        let batch_limit = if over_rows {
            (sess_rows - bounds.max_rows_per_session)
                .min(sess_rows - 1)
                .min(ROW_EVICTION_BATCH)
        } else {
            let excess_bytes = sess_bytes - bounds.max_bytes_per_session;
            select_byte_eviction_count(
                conn,
                Some(session_id),
                new_id,
                excess_bytes,
                sess_rows - 1,
            )
            .await?
        };
        if batch_limit == 0 {
            break;
        }
        let limit_i64 = i64::try_from(batch_limit).unwrap_or(i64::MAX);
        let rows = conn
            .query(
                "DELETE FROM mem.stream_events \
                 WHERE id IN ( \
                   SELECT id FROM mem.stream_events \
                   WHERE session_id = ?1 AND id < ?2 ORDER BY id ASC LIMIT ?3 \
                 ) RETURNING id, length(CAST(data AS BLOB))",
                params![session_id.to_string(), new_id, limit_i64],
            )
            .await
            .map_err(store_err)?;
        let deleted = consume_deleted_rows(rows, tracker, Some(session_id)).await?;
        if deleted == 0 {
            break;
        }
    }
    Ok(())
}

async fn prune_global(
    conn: &libsql::Connection,
    tracker: &mut StreamEventsTracker,
    new_id: i64,
    bounds: StreamEventsBounds,
) -> Result<(), NexusError> {
    loop {
        let over_rows = tracker.global_rows > bounds.max_global_rows;
        let over_bytes = tracker.global_bytes > bounds.max_global_bytes;
        if (!over_rows && !over_bytes) || tracker.global_rows <= 1 {
            break;
        }
        let batch_limit = if over_rows {
            (tracker.global_rows - bounds.max_global_rows)
                .min(tracker.global_rows - 1)
                .min(ROW_EVICTION_BATCH)
        } else {
            let excess_bytes = tracker.global_bytes - bounds.max_global_bytes;
            select_byte_eviction_count(
                conn,
                None,
                new_id,
                excess_bytes,
                tracker.global_rows - 1,
            )
            .await?
        };
        if batch_limit == 0 {
            break;
        }
        let limit_i64 = i64::try_from(batch_limit).unwrap_or(i64::MAX);
        let rows = conn
            .query(
                "DELETE FROM mem.stream_events \
                 WHERE id IN ( \
                   SELECT id FROM mem.stream_events \
                   WHERE id < ?1 ORDER BY id ASC LIMIT ?2 \
                 ) RETURNING session_id, id, length(CAST(data AS BLOB))",
                params![new_id, limit_i64],
            )
            .await
            .map_err(store_err)?;
        let deleted = consume_deleted_rows(rows, tracker, None).await?;
        if deleted == 0 {
            break;
        }
    }
    Ok(())
}

async fn select_byte_eviction_count(
    conn: &libsql::Connection,
    session_id: Option<&str>,
    new_id: i64,
    excess_bytes: usize,
    max_deletable: usize,
) -> Result<usize, NexusError> {
    let inspect_limit = i64::try_from(max_deletable.min(BYTE_EVICTION_BATCH)).unwrap_or(i64::MAX);
    if inspect_limit <= 0 {
        return Ok(0);
    }
    let mut rows = match session_id {
        Some(sid) => {
            conn.query(
                "SELECT length(CAST(data AS BLOB)) FROM mem.stream_events \
                 WHERE session_id = ?1 AND id < ?2 ORDER BY id ASC LIMIT ?3",
                params![sid.to_string(), new_id, inspect_limit],
            )
            .await
            .map_err(store_err)?
        }
        None => {
            conn.query(
                "SELECT length(CAST(data AS BLOB)) FROM mem.stream_events \
                 WHERE id < ?1 ORDER BY id ASC LIMIT ?2",
                params![new_id, inspect_limit],
            )
            .await
            .map_err(store_err)?
        }
    };
    let mut freed = 0usize;
    let mut count = 0usize;
    while let Some(row) = rows.next().await.map_err(store_err)? {
        let row_bytes = usize::try_from(row.get::<i64>(0).map_err(store_err)?.max(0))
            .unwrap_or(usize::MAX);
        count += 1;
        freed = freed.saturating_add(row_bytes);
        if freed >= excess_bytes {
            break;
        }
    }
    Ok(count)
}

async fn consume_deleted_rows(
    mut rows: libsql::Rows,
    tracker: &mut StreamEventsTracker,
    fixed_session: Option<&str>,
) -> Result<usize, NexusError> {
    let mut deleted = 0usize;
    loop {
        let next = rows.next().await.map_err(|err| {
            tracker.initialized = false;
            store_err(err)
        })?;
        let Some(row) = next else {
            break;
        };
        let (sid, id_idx, bytes_idx) = match fixed_session {
            Some(sid) => (sid.to_string(), 0, 1),
            None => {
                let sid: String = row.get(0).map_err(|err| {
                    tracker.initialized = false;
                    store_err(err)
                })?;
                (sid, 1, 2)
            }
        };
        let deleted_id: i64 = row.get(id_idx).map_err(|err| {
            tracker.initialized = false;
            store_err(err)
        })?;
        let row_bytes: i64 = row.get(bytes_idx).map_err(|err| {
            tracker.initialized = false;
            store_err(err)
        })?;
        let deleted_bytes = usize::try_from(row_bytes.max(0)).unwrap_or(usize::MAX);
        tracker.record_delete(&sid, deleted_id, deleted_bytes);
        deleted += 1;
    }
    Ok(deleted)
}

async fn maybe_shrink_memory(
    conn: &libsql::Connection,
    tracker: &mut StreamEventsTracker,
) -> Result<(), NexusError> {
    if tracker.evictions_since_shrink < SHRINK_MEMORY_EVERY_EVICTIONS {
        return Ok(());
    }
    tracker.evictions_since_shrink = 0;
    let mut rows = conn
        .query("PRAGMA shrink_memory", ())
        .await
        .map_err(store_err)?;
    while rows.next().await.map_err(store_err)?.is_some() {}
    Ok(())
}
