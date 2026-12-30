//! The `threads` + `thread_members` repos — named threads (ids hidden from agents). Membership
//! drives fan-out and the search scope (context hygiene §9). The persisted `project` value is
//! legacy metadata; thread names are globally unique.

use libsql::params;

use nexus_common::{now, NexusError};
use nexus_contracts::ids::ThreadId;

use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::repos::{Agents, RoutingThreads};
use crate::state::Store;

/// A `threads` row.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadRow {
    pub thread_id: ThreadId,
    pub name: String,
    pub project: String,
    pub topic: Option<String>,
    pub description: Option<String>,
    pub created_by: Option<String>,
    pub created_at: i64,
    pub archived_at: Option<i64>,
}

/// A stored thread membership edge.
///
/// `agent_id` is the stable routing key when available; `session_name` is the compatibility display
/// and legacy fallback key for old rows that predate the identity-by-id migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadMemberRef {
    pub session_name: String,
    pub agent_id: Option<String>,
}

/// Persistence for `threads` + `thread_members`.
pub enum ThreadIdempotentCreate {
    Created,
    ExistingOutcome {
        target_digest: String,
        outcome_json: String,
    },
}

pub struct Threads<'a> {
    store: &'a Store,
}

impl<'a> Threads<'a> {
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        Threads { store }
    }

    /// Create a named thread. The `name` is globally `UNIQUE`; `project` is retained as legacy
    /// metadata for older rows/readers.
    pub async fn create(
        &self,
        thread_id: &ThreadId,
        name: &str,
        project: &str,
        created_by: &str,
    ) -> Result<(), NexusError> {
        let _transport = self.store.write_lock().lock_owned().await;
        let _identity = self.store.lock_split_identity_write().await;
        self.store
            .conn
            .execute(
                "INSERT INTO threads (thread_id, name, project, created_by, created_at, \
                 archived_at) VALUES (?1, ?2, ?3, ?4, ?5, NULL)",
                params![thread_id.0.clone(), name, project, created_by, now()],
            )
            .await
            .map_err(store_err)?;
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .upsert_thread(thread_id, name, project, Some(created_by), None)
                .await?;
        }
        Ok(())
    }

    /// Create a named thread, enroll its creator + initial members, and record its `live.command`
    /// outcome atomically in the same SQLite write transaction so a crash or restart between
    /// creation and receipt persistence can never leave a duplicate-name failure on retry.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_with_live_command_outcome(
        &self,
        thread_id: &ThreadId,
        name: &str,
        project: &str,
        created_by: &str,
        initial_members: &[String],
        call_id: &str,
        target_digest: &str,
    ) -> Result<ThreadIdempotentCreate, NexusError> {
        let mut resolved_members: Vec<(String, Option<String>)> =
            Vec::with_capacity(1 + initial_members.len());
        let mut seen = std::collections::HashSet::new();
        for member in std::iter::once(created_by).chain(initial_members.iter().map(String::as_str))
        {
            if !seen.insert(member.to_string()) {
                continue;
            }
            let agent_id = Agents::new(self.store)
                .find_by_name(member)
                .await?
                .map(|agent| agent.agent_id);
            resolved_members.push((member.to_string(), agent_id));
        }

        let ts = now();
        let initial_status = if self.store.has_split_authority() {
            "syncing"
        } else {
            "done"
        };
        let initial_outcome_json = serde_json::to_string(&serde_json::json!({
            "ok": true,
            "callId": call_id,
            "status": initial_status,
            "result": serde_json::Value::Null,
        }))
        .map_err(|e| NexusError::Store(e.to_string()))?;
        let done_outcome_json = serde_json::to_string(&serde_json::json!({
            "ok": true,
            "callId": call_id,
            "status": "done",
            "result": serde_json::Value::Null,
        }))
        .map_err(|e| NexusError::Store(e.to_string()))?;

        let tx = self
            .store
            .begin_write_txn("threads.create_idempotent")
            .await?;

        let existing = {
            let mut rows = match tx
                .query(
                    "SELECT target_digest, outcome_json FROM live_command_outcomes WHERE call_id = ?1",
                    params![call_id],
                )
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            };
            match rows.next().await.map_err(store_err) {
                Ok(Some(row)) => {
                    let stored_digest: String = match row.get(0).map_err(store_err) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = tx.rollback(&err).await;
                            return Err(err);
                        }
                    };
                    let stored_outcome: String = match row.get(1).map_err(store_err) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = tx.rollback(&err).await;
                            return Err(err);
                        }
                    };
                    Some((stored_digest, stored_outcome))
                }
                Ok(None) => None,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            }
        };

        if let Some((stored_digest, stored_outcome)) = existing {
            tx.commit().await?;
            return Ok(ThreadIdempotentCreate::ExistingOutcome {
                target_digest: stored_digest,
                outcome_json: stored_outcome,
            });
        }

        let dup_exists = {
            let mut rows = match tx
                .query("SELECT 1 FROM threads WHERE name = ?1 LIMIT 1", params![name])
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            };
            match rows.next().await.map_err(store_err) {
                Ok(Some(_)) => true,
                Ok(None) => false,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            }
        };
        if dup_exists {
            let err = NexusError::DuplicateName(name.to_string());
            let _ = tx.rollback(&err).await;
            return Err(err);
        }

        if let Err(err) = tx
            .execute(
                "INSERT INTO threads (thread_id, name, project, created_by, created_at, archived_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, NULL)",
                params![thread_id.0.clone(), name, project, created_by, ts],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }

        for (member_name, agent_id) in &resolved_members {
            if let Err(err) = tx
                .execute(
                    "INSERT OR IGNORE INTO thread_members (thread_id, session_name, agent_id, joined_at) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![thread_id.0.clone(), member_name.as_str(), agent_id.clone(), ts],
                )
                .await
            {
                let _ = tx.rollback(&err).await;
                return Err(err);
            }
        }

        if let Err(err) = tx
            .execute(
                "INSERT INTO live_command_outcomes (
                    call_id, method, target_digest, resource_id, outcome_json, created_at_ms
                 ) VALUES (?1, 'thread.new', ?2, ?3, ?4, ?5)",
                params![
                    call_id,
                    target_digest,
                    thread_id.0.as_str(),
                    initial_outcome_json.as_str(),
                    ts,
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }

        tx.commit().await?;

        if self.store.has_split_authority() {
            if !self.sync_thread_to_split_routing(thread_id).await? {
                return Err(NexusError::Store(format!(
                    "thread {} committed but split routing sync could not locate it",
                    thread_id.0
                )));
            }
            let tx_done = self
                .store
                .begin_write_txn("threads.create_idempotent_mark_done")
                .await?;
            if let Err(err) = tx_done
                .execute(
                    "UPDATE live_command_outcomes SET outcome_json = ?1 WHERE call_id = ?2",
                    params![done_outcome_json.as_str(), call_id],
                )
                .await
            {
                let _ = tx_done.rollback(&err).await;
                return Err(err);
            }
            tx_done.commit().await?;
        }

        Ok(ThreadIdempotentCreate::Created)
    }

    /// Idempotently copy a committed `threads` row and all of its `thread_members` rows from
    /// `transport.db` into `identity.db`'s `routing_threads` / `routing_thread_members` tables
    /// on split stores. Safe to call repeatedly after crashes or replays.
    pub async fn sync_thread_to_split_routing(
        &self,
        thread_id: &ThreadId,
    ) -> Result<bool, NexusError> {
        if !self.store.has_split_authority() {
            return Ok(true);
        }
        let mut t_rows = self
            .store
            .conn
            .query(
                "SELECT name, project, created_by, archived_at FROM threads WHERE thread_id = ?1 LIMIT 1",
                params![thread_id.0.as_str()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = t_rows.next().await.map_err(store_err)? else {
            return Ok(false);
        };
        let name: String = row.get(0).map_err(store_err)?;
        let project: String = row.get(1).map_err(store_err)?;
        let created_by: Option<String> = row.get(2).ok();
        let archived_at: Option<i64> = row.get(3).ok();
        drop(t_rows);

        let mut m_rows = self
            .store
            .conn
            .query(
                "SELECT session_name, agent_id FROM thread_members WHERE thread_id = ?1",
                params![thread_id.0.as_str()],
            )
            .await
            .map_err(store_err)?;
        let mut members: Vec<(String, Option<String>)> = Vec::new();
        while let Some(mrow) = m_rows.next().await.map_err(store_err)? {
            let member_name: String = mrow.get(0).map_err(store_err)?;
            let agent_id: Option<String> = mrow.get(1).ok();
            members.push((member_name, agent_id));
        }
        drop(m_rows);

        let routing = RoutingThreads::new(self.store);
        routing
            .upsert_thread(
                thread_id,
                &name,
                &project,
                created_by.as_deref(),
                archived_at,
            )
            .await?;
        for (member_name, agent_id) in &members {
            routing
                .add_member(thread_id, member_name, agent_id.as_deref())
                .await?;
        }
        Ok(true)
    }

    /// Reconcile any split-store `thread.new` rows whose crash interrupted writing into
    /// `routing_threads` / `routing_thread_members` after `transport.db` committed.
    pub async fn sync_pending_split_threads(&self) -> Result<(), NexusError> {
        if !self.store.has_split_authority() {
            return Ok(());
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT call_id, resource_id FROM live_command_outcomes \
                 WHERE method = 'thread.new' AND resource_id IS NOT NULL \
                   AND outcome_json LIKE '%\"syncing\"%'",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut pending: Vec<(String, String)> = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let call_id: String = row.get(0).map_err(store_err)?;
            let resource_id: String = row.get(1).map_err(store_err)?;
            pending.push((call_id, resource_id));
        }
        drop(rows);

        for (call_id, tid) in pending {
            if self.sync_thread_to_split_routing(&ThreadId(tid)).await? {
                let done_json = serde_json::to_string(&serde_json::json!({
                    "ok": true,
                    "callId": call_id,
                    "status": "done",
                    "result": serde_json::Value::Null,
                }))
                .map_err(|e| NexusError::Store(e.to_string()))?;
                let tx = self
                    .store
                    .begin_write_txn("threads.sync_pending_mark_done")
                    .await?;
                if let Err(err) = tx
                    .execute(
                        "UPDATE live_command_outcomes SET outcome_json = ?1 WHERE call_id = ?2",
                        params![done_json.as_str(), call_id.as_str()],
                    )
                    .await
                {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
                tx.commit().await?;
            }
        }
        Ok(())
    }

    /// Legacy scoped lookup. Runtime thread identity should use `find_any_by_name` because thread
    /// names are globally unique and `project` is metadata.
    pub async fn find_by_name(
        &self,
        project: &str,
        name: &str,
    ) -> Result<Option<ThreadRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                 FROM threads \
                 WHERE project = ?1 AND name = ?2",
                params![project, name],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_thread(&row)?)),
            None => Ok(None),
        }
    }

    /// Resolve a thread by its display name across all projects.
    ///
    /// Thread names are globally unique in the current schema, so rename collision checks need
    /// the unscoped lookup.
    pub async fn find_any_by_name(&self, name: &str) -> Result<Option<ThreadRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                 FROM threads WHERE name = ?1",
                params![name],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_thread(&row)?)),
            None => Ok(None),
        }
    }

    /// Resolve a non-archived thread by global display name.
    pub async fn find_active_any_by_name(
        &self,
        name: &str,
    ) -> Result<Option<ThreadRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                 FROM threads WHERE name = ?1 AND archived_at IS NULL",
                params![name],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_thread(&row)?)),
            None => Ok(None),
        }
    }

    /// Resolve a non-archived thread by immutable thread id.
    pub async fn find_active_by_id(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<ThreadRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                 FROM threads WHERE thread_id = ?1 AND archived_at IS NULL",
                params![thread_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_thread(&row)?)),
            None => Ok(None),
        }
    }

    /// Legacy scoped active lookup. Prefer `find_active_any_by_name` for runtime identity.
    pub async fn find_active_by_name(
        &self,
        project: &str,
        name: &str,
    ) -> Result<Option<ThreadRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                 FROM threads WHERE project = ?1 AND name = ?2 AND archived_at IS NULL",
                params![project, name],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_thread(&row)?)),
            None => Ok(None),
        }
    }

    /// Archive a named thread. Archived threads keep their registry row and memberships for audit
    /// and future unarchive work, but active reads/routing/search treat them as absent.
    pub async fn archive(&self, name: &str) -> Result<(), NexusError> {
        let row = self
            .find_any_by_name(name)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("thread:{name}")))?;
        self.store
            .conn
            .execute(
                "UPDATE threads SET archived_at = COALESCE(archived_at, ?2) \
                 WHERE thread_id = ?1",
                params![row.thread_id.0.clone(), now()],
            )
            .await
            .map_err(store_err)?;
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .archive(&row.thread_id)
                .await?;
        }
        Ok(())
    }

    /// Validate a caller-supplied conditional `expectedThreadId` fence.
    /// Accepts non-empty printable ASCII tokens up to 128 bytes without whitespace or control chars.
    pub fn validate_expected_thread_id(expected: &str) -> Result<(), NexusError> {
        if expected.is_empty()
            || expected.len() > 128
            || !expected.bytes().all(|b| (0x21..=0x7e).contains(&b))
        {
            return Err(NexusError::Invalid("invalid expectedThreadId".into()));
        }
        Ok(())
    }

    /// Delete a named thread registry and memberships. Durable message rows are not mutated; once
    /// the registry/membership is gone, scoped history/search can no longer reach those rows.
    pub async fn delete(&self, name: &str) -> Result<(), NexusError> {
        self.delete_checked(name, None).await.map(|_| ())
    }

    /// Atomically verify (when `expected_thread_id` is supplied) and delete a named thread registry
    /// and its memberships inside one write transaction. Returns the deleted row on success,
    /// `NotFound` when the name does not exist, `Conflict` (zero side effects) when the current
    /// row's durable `thread_id` differs from `expected_thread_id`, or `Invalid` when a supplied
    /// `expected_thread_id` is malformed.
    pub async fn delete_checked(
        &self,
        name: &str,
        expected_thread_id: Option<&str>,
    ) -> Result<ThreadRow, NexusError> {
        if let Some(expected) = expected_thread_id {
            Self::validate_expected_thread_id(expected)?;
        }
        let tx = self.store.begin_write_txn("threads_delete").await?;
        let outcome: Result<ThreadRow, NexusError> = async {
            let mut rows = tx
                .query(
                    "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                     FROM threads \
                     WHERE name = ?1",
                    params![name],
                )
                .await?;
            let row = match rows.next().await.map_err(store_err)? {
                Some(r) => row_to_thread(&r)?,
                None => return Err(NexusError::NotFound(format!("thread:{name}"))),
            };
            drop(rows);
            if let Some(expected) = expected_thread_id {
                if row.thread_id.0 != expected {
                    return Err(NexusError::Conflict(format!(
                        "thread:{name} expectedThreadId mismatch"
                    )));
                }
            }
            tx.execute(
                "DELETE FROM thread_members WHERE thread_id = ?1",
                params![row.thread_id.0.clone()],
            )
            .await?;
            let deleted = tx
                .execute(
                    "DELETE FROM threads WHERE thread_id = ?1 AND name = ?2",
                    params![row.thread_id.0.clone(), name],
                )
                .await?;
            if deleted != 1 {
                return Err(NexusError::Conflict(format!(
                    "thread:{name} changed during delete"
                )));
            }
            Ok(row)
        }
        .await;
        let row = match outcome {
            Ok(row) => {
                tx.commit().await?;
                row
            }
            Err(err) => {
                tx.rollback(&err).await?;
                return Err(err);
            }
        };
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .delete(&row.thread_id)
                .await?;
        }
        Ok(row)
    }

    /// Rename a thread's display name. The `thread_id` is preserved, so all members and
    /// messages (which key on `thread_id`, not the name) survive the rename untouched.
    /// Errors if `name` does not exist. Caller enforces admin + collision.
    pub async fn rename(&self, name: &str, new_name: &str) -> Result<(), NexusError> {
        let row = self
            .find_any_by_name(name)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("thread:{name}")))?;
        self.rename_checked(&row.thread_id, name, new_name).await
    }

    pub async fn rename_checked(&self, id: &ThreadId, name: &str, new_name: &str) -> Result<(), NexusError> {
        // StoreConnection clones share transaction state. Never leave a transaction
        // open across authorities. The durable directory owns the name on split stores.
        let _transport = self.store.write_lock().lock_owned().await;
        let split = self.store.has_split_authority();
        let _identity = self.store.lock_split_identity_write().await;
        if split {
            if self.find_any_by_name(name).await?.as_ref().map(|row| &row.thread_id) != Some(id) {
                return Err(NexusError::Conflict("thread identity changed".into()));
            }
            if new_name != name && self.find_any_by_name(new_name).await?.is_some() {
                return Err(NexusError::DuplicateName(new_name.into()));
            }
            let changed = self.store.identity_conn().execute(
                "UPDATE routing_threads SET name = ?2, updated_at = ?3 WHERE thread_id = ?1 AND name = ?4",
                params![id.0.clone(), new_name, now(), name],
            ).await.map_err(store_err)?;
            if changed != 1 {
                return Err(NexusError::Conflict("thread routing identity changed".into()));
            }
        }
        let updated = self.store.conn.execute(
            "UPDATE threads SET name = ?2 WHERE thread_id = ?1 AND name = ?3",
            params![id.0.clone(), new_name, name],
        ).await.map_err(store_err);
        match updated {
            Ok(1) => Ok(()),
            outcome if split => {
                tracing::error!(?outcome, "rename committed in routing, transport view needs recovery");
                Ok(())
            }
            Ok(_) => Err(NexusError::Conflict("thread identity changed".into())),
            Err(error) => Err(error),
        }
    }

    /// Resolve an active thread by name and, when `expected_thread_id` is supplied, require an
    /// exact immutable `thread_id` match (`Conflict` on mismatch, `NotFound` when absent).
    pub async fn find_active_checked(
        &self,
        name: &str,
        expected_thread_id: Option<&str>,
    ) -> Result<ThreadRow, NexusError> {
        if let Some(expected) = expected_thread_id {
            Self::validate_expected_thread_id(expected)?;
        }
        let row = self
            .find_active_any_by_name(name)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("thread:{name}")))?;
        if let Some(expected) = expected_thread_id {
            if row.thread_id.0 != expected {
                return Err(NexusError::Conflict(format!(
                    "thread:{name} expectedThreadId mismatch"
                )));
            }
        }
        Ok(row)
    }

    /// Add a member (by session name) to a thread. Idempotent on `(thread_id, session_name)`.
    /// Returns `true` only when the membership row was newly inserted.
    pub async fn add_member(
        &self,
        thread_id: &ThreadId,
        session_name: &str,
    ) -> Result<bool, NexusError> {
        let agent_id = Agents::new(self.store)
            .find_by_name(session_name)
            .await?
            .map(|agent| agent.agent_id);
        let changed = self
            .store
            .conn
            .execute(
                "INSERT OR IGNORE INTO thread_members (thread_id, session_name, agent_id, \
                 joined_at) VALUES (?1, ?2, ?3, ?4)",
                params![thread_id.0.clone(), session_name, agent_id.clone(), now()],
            )
            .await
            .map_err(store_err)?;
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .add_member(thread_id, session_name, agent_id.as_deref())
                .await?;
        }
        Ok(changed > 0)
    }

    /// Rehydrate one boot-scoped routing edge from the persistent continuity capsule.
    ///
    /// Unlike [`Self::add_member`], this keeps the already-resolved stable `agent_id` even when a
    /// display name changed while the daemon was down, and it deliberately does not write back to
    /// the capsule it is reading.
    pub async fn restore_member_ref(
        &self,
        thread_id: &ThreadId,
        session_name: &str,
        agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        self.store
            .conn
            .execute(
                "INSERT OR IGNORE INTO thread_members
                 (thread_id, session_name, agent_id, joined_at) VALUES (?1, ?2, ?3, ?4)",
                params![thread_id.0.clone(), session_name, agent_id, now()],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// Remove a member from a thread.
    pub async fn remove_member(
        &self,
        thread_id: &ThreadId,
        session_name: &str,
    ) -> Result<(), NexusError> {
        let agent_id = Agents::new(self.store)
            .find_by_name(session_name)
            .await?
            .map(|agent| agent.agent_id);
        self.store
            .conn
            .execute(
                "DELETE FROM thread_members WHERE thread_id = ?1 AND (session_name = ?2 OR \
                 (?3 IS NOT NULL AND agent_id = ?3))",
                params![thread_id.0.clone(), session_name, agent_id.clone()],
            )
            .await
            .map_err(store_err)?;
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .remove_member(thread_id, session_name, agent_id.as_deref())
                .await?;
        }
        Ok(())
    }

    /// Atomically verify an active thread's immutable `thread_id` (when `expected_thread_id` is
    /// supplied) and add `session_name` inside one write transaction.
    pub async fn add_member_checked(
        &self,
        name: &str,
        session_name: &str,
        expected_thread_id: Option<&str>,
    ) -> Result<(ThreadRow, bool), NexusError> {
        if let Some(expected) = expected_thread_id {
            Self::validate_expected_thread_id(expected)?;
        }
        let agent_id = Agents::new(self.store)
            .find_by_name(session_name)
            .await?
            .map(|agent| agent.agent_id);
        let tx = self.store.begin_write_txn("threads_add_member").await?;
        let outcome: Result<(ThreadRow, bool), NexusError> = async {
            let mut rows = tx
                .query(
                    "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                     FROM threads \
                     WHERE name = ?1 AND archived_at IS NULL",
                    params![name],
                )
                .await?;
            let row = match rows.next().await.map_err(store_err)? {
                Some(r) => row_to_thread(&r)?,
                None => return Err(NexusError::NotFound(format!("thread:{name}"))),
            };
            drop(rows);
            if let Some(expected) = expected_thread_id {
                if row.thread_id.0 != expected {
                    return Err(NexusError::Conflict(format!(
                        "thread:{name} expectedThreadId mismatch"
                    )));
                }
            }
            let changed = tx
                .execute(
                    "INSERT OR IGNORE INTO thread_members (thread_id, session_name, agent_id, \
                     joined_at) VALUES (?1, ?2, ?3, ?4)",
                    params![row.thread_id.0.clone(), session_name, agent_id.clone(), now()],
                )
                .await?;
            Ok((row, changed > 0))
        }
        .await;
        let (row, added) = match outcome {
            Ok(result) => {
                tx.commit().await?;
                result
            }
            Err(err) => {
                tx.rollback(&err).await?;
                return Err(err);
            }
        };
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .add_member(&row.thread_id, session_name, agent_id.as_deref())
                .await?;
        }
        Ok((row, added))
    }

    /// Atomically verify an active thread's immutable `thread_id` (when `expected_thread_id` is
    /// supplied) and remove `session_name` inside one write transaction.
    pub async fn remove_member_checked(
        &self,
        name: &str,
        session_name: &str,
        expected_thread_id: Option<&str>,
    ) -> Result<ThreadRow, NexusError> {
        if let Some(expected) = expected_thread_id {
            Self::validate_expected_thread_id(expected)?;
        }
        let agent_id = Agents::new(self.store)
            .find_by_name(session_name)
            .await?
            .map(|agent| agent.agent_id);
        let tx = self.store.begin_write_txn("threads_remove_member").await?;
        let outcome: Result<ThreadRow, NexusError> = async {
            let mut rows = tx
                .query(
                    "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                     FROM threads \
                     WHERE name = ?1 AND archived_at IS NULL",
                    params![name],
                )
                .await?;
            let row = match rows.next().await.map_err(store_err)? {
                Some(r) => row_to_thread(&r)?,
                None => return Err(NexusError::NotFound(format!("thread:{name}"))),
            };
            drop(rows);
            if let Some(expected) = expected_thread_id {
                if row.thread_id.0 != expected {
                    return Err(NexusError::Conflict(format!(
                        "thread:{name} expectedThreadId mismatch"
                    )));
                }
            }
            tx.execute(
                "DELETE FROM thread_members WHERE thread_id = ?1 AND (session_name = ?2 OR \
                 (?3 IS NOT NULL AND agent_id = ?3))",
                params![row.thread_id.0.clone(), session_name, agent_id.clone()],
            )
            .await?;
            Ok(row)
        }
        .await;
        let row = match outcome {
            Ok(row) => {
                tx.commit().await?;
                row
            }
            Err(err) => {
                tx.rollback(&err).await?;
                return Err(err);
            }
        };
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .remove_member(&row.thread_id, session_name, agent_id.as_deref())
                .await?;
        }
        Ok(row)
    }

    /// Remove a member from EVERY thread it belongs to (the `evict` op).
    pub async fn remove_member_all(&self, session_name: &str) -> Result<(), NexusError> {
        let agent_id = Agents::new(self.store)
            .find_by_name(session_name)
            .await?
            .map(|agent| agent.agent_id);
        self.remove_member_all_ref(Some(session_name), agent_id.as_deref())
            .await
    }

    /// Remove every membership matching the stable identity and/or legacy display name.
    /// Explicit-id admin paths pass only `agent_id`, making the mutable request label inert.
    pub async fn remove_member_all_ref(
        &self,
        session_name: Option<&str>,
        agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        self.store
            .conn
            .execute(
                "DELETE FROM thread_members WHERE (?1 IS NOT NULL AND session_name = ?1) OR \
                 (?2 IS NOT NULL AND agent_id = ?2)",
                params![session_name, agent_id],
            )
            .await
            .map_err(store_err)?;
        if self.store.has_split_authority() {
            RoutingThreads::new(self.store)
                .remove_member_all_ref(session_name, agent_id)
                .await?;
        }
        Ok(())
    }

    /// The member names of a thread for display/roster APIs.
    ///
    /// Routing code should use [`Self::member_refs`] so it can prefer the stable member
    /// `agent_id` and only fall back to `session_name` for legacy rows.
    pub async fn members(&self, thread_id: &ThreadId) -> Result<Vec<String>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT session_name, agent_id FROM thread_members \
                 WHERE thread_id = ?1 ORDER BY joined_at, rowid",
                params![thread_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let fallback = get_text(&row, 0)?;
            let name = match get_opt_text(&row, 1)? {
                Some(agent_id) => Agents::new(self.store)
                    .find_by_id(&agent_id)
                    .await?
                    .and_then(|agent| agent.name)
                    .unwrap_or(fallback),
                None => fallback,
            };
            out.push(name);
        }
        Ok(out)
    }

    /// The stored member identity refs of a thread for routing fan-out.
    ///
    /// New rows carry `agent_id`; fossil rows may still have only `session_name`, so callers must
    /// retain name fallback until the compatibility window closes.
    pub async fn member_refs(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<ThreadMemberRef>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT session_name, agent_id FROM thread_members \
                 WHERE thread_id = ?1 ORDER BY joined_at, rowid",
                params![thread_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(ThreadMemberRef {
                session_name: get_text(&row, 0)?,
                agent_id: get_opt_text(&row, 1)?,
            });
        }
        Ok(out)
    }

    /// Whether `session_name` is a member of the thread.
    pub async fn is_member(
        &self,
        thread_id: &ThreadId,
        session_name: &str,
    ) -> Result<bool, NexusError> {
        let agent_id = Agents::new(self.store)
            .find_by_name(session_name)
            .await?
            .map(|agent| agent.agent_id);
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT 1 FROM thread_members WHERE thread_id = ?1 AND (session_name = ?2 OR \
                 (?3 IS NOT NULL AND agent_id = ?3))",
                params![thread_id.0.clone(), session_name, agent_id],
            )
            .await
            .map_err(store_err)?;
        Ok(rows.next().await.map_err(store_err)?.is_some())
    }

    /// Whether two durable agent identities are current co-members of any active thread. Archived
    /// threads do not grant policy, and the query always reads current `thread_members` state so
    /// removing either member immediately revokes this relationship.
    pub async fn share_active_thread_by_agent(
        &self,
        left_agent_id: &str,
        right_agent_id: &str,
    ) -> Result<bool, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT 1 FROM thread_members l \
                 JOIN thread_members r ON r.thread_id = l.thread_id \
                 JOIN threads t ON t.thread_id = l.thread_id \
                 WHERE t.archived_at IS NULL \
                   AND l.agent_id = ?1 AND r.agent_id = ?2 LIMIT 1",
                params![left_agent_id, right_agent_id],
            )
            .await
            .map_err(store_err)?;
        Ok(rows.next().await.map_err(store_err)?.is_some())
    }

    /// List every active thread. The legacy `project` column is returned as metadata.
    pub async fn list(&self) -> Result<Vec<ThreadRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT thread_id, name, project, topic, description, created_by, created_at, archived_at \
                 FROM threads WHERE archived_at IS NULL ORDER BY created_at",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_thread(&row)?);
        }
        Ok(out)
    }
}

fn row_to_thread(row: &libsql::Row) -> Result<ThreadRow, NexusError> {
    Ok(ThreadRow {
        thread_id: ThreadId(get_text(row, 0)?),
        name: get_text(row, 1)?,
        project: get_text(row, 2)?,
        topic: crate::repos::sessions::get_opt_text(row, 3)?,
        description: crate::repos::sessions::get_opt_text(row, 4)?,
        created_by: crate::repos::sessions::get_opt_text(row, 5)?,
        created_at: get_opt_int(row, 6)?.unwrap_or(0),
        archived_at: get_opt_int(row, 7)?,
    })
}
