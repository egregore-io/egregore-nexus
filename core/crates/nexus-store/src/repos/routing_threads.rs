//! Persistent minimal thread-routing capsules.
//!
//! Gateway owns durable thread messages, history, search and presentation. The daemon retains only
//! stable thread ids/names plus member identity edges so a post can still fan out and auto-wake its
//! intended Nexus agents after a daemon restart.

use libsql::params;

use nexus_common::{now, NexusError};
use nexus_contracts::ids::ThreadId;

use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::Store;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingThreadRow {
    pub thread_id: ThreadId,
    pub name: String,
    pub project: String,
    pub created_by: Option<String>,
    pub created_at: i64,
    pub archived_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingThreadMemberRow {
    pub session_name: String,
    pub agent_id: Option<String>,
    pub joined_at: i64,
}

pub struct RoutingThreads<'a> {
    store: &'a Store,
}

impl<'a> RoutingThreads<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn upsert_thread(
        &self,
        thread_id: &ThreadId,
        name: &str,
        project: &str,
        created_by: Option<&str>,
        created_at: Option<i64>,
    ) -> Result<(), NexusError> {
        let ts = now();
        let created = created_at.unwrap_or(ts);
        self.store
            .identity_conn()
            .execute(
                "INSERT INTO routing_threads
                 (thread_id, name, project, created_by, created_at, archived_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6)
                 ON CONFLICT(thread_id) DO UPDATE SET
                   name = excluded.name,
                   project = excluded.project,
                   created_by = COALESCE(routing_threads.created_by, excluded.created_by),
                   updated_at = excluded.updated_at",
                params![thread_id.0.clone(), name, project, created_by, created, ts],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    pub async fn rename(&self, thread_id: &ThreadId, name: &str) -> Result<(), NexusError> {
        self.store
            .identity_conn()
            .execute(
                "UPDATE routing_threads SET name = ?2, updated_at = ?3 WHERE thread_id = ?1",
                params![thread_id.0.clone(), name, now()],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    pub async fn archive(&self, thread_id: &ThreadId) -> Result<(), NexusError> {
        let ts = now();
        self.store
            .identity_conn()
            .execute(
                "UPDATE routing_threads
                 SET archived_at = COALESCE(archived_at, ?2), updated_at = ?2
                 WHERE thread_id = ?1",
                params![thread_id.0.clone(), ts],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    pub async fn delete(&self, thread_id: &ThreadId) -> Result<(), NexusError> {
        self.store
            .identity_conn()
            .execute(
                "DELETE FROM routing_thread_members WHERE thread_id = ?1",
                params![thread_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        self.store
            .identity_conn()
            .execute(
                "DELETE FROM routing_threads WHERE thread_id = ?1",
                params![thread_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    pub async fn add_member(
        &self,
        thread_id: &ThreadId,
        session_name: &str,
        agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        let ts = now();
        if let Some(aid) = agent_id {
            // Re-joining after a rename must reactivate the existing stable agent row rather than
            // colliding with idx_routing_thread_members_agent.
            let updated = self
                .store
                .identity_conn()
                .execute(
                    "UPDATE routing_thread_members
                     SET session_name = ?2,
                         joined_at = CASE WHEN left_at IS NOT NULL THEN ?4 ELSE joined_at END,
                         left_at = NULL
                     WHERE thread_id = ?1 AND agent_id = ?3",
                    params![thread_id.0.clone(), session_name, aid, ts],
                )
                .await
                .map_err(store_err)?;
            if updated > 0 {
                return Ok(());
            }
        }
        self.store
            .identity_conn()
            .execute(
                "INSERT INTO routing_thread_members
                 (thread_id, session_name, agent_id, joined_at, left_at)
                 VALUES (?1, ?2, ?3, ?4, NULL)
                 ON CONFLICT(thread_id, session_name) DO UPDATE SET
                   agent_id = CASE
                     WHEN routing_thread_members.left_at IS NOT NULL THEN excluded.agent_id
                     ELSE COALESCE(excluded.agent_id, routing_thread_members.agent_id)
                   END,
                   joined_at = CASE
                     WHEN routing_thread_members.left_at IS NOT NULL THEN excluded.joined_at
                     ELSE routing_thread_members.joined_at
                   END,
                   left_at = NULL
                 WHERE routing_thread_members.left_at IS NULL
                    OR routing_thread_members.agent_id IS NULL
                    OR excluded.agent_id IS NOT NULL",
                params![thread_id.0.clone(), session_name, agent_id, ts],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// Record a soft departure (`left_at`) so `core_shared_thread_members_v1` preserves membership
    /// history while excluding departed members from active fan-out and thread-history reads.
    pub async fn remove_member(
        &self,
        thread_id: &ThreadId,
        session_name: &str,
        agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        self.store
            .identity_conn()
            .execute(
                "UPDATE routing_thread_members
                 SET left_at = COALESCE(left_at, ?4)
                 WHERE thread_id = ?1 AND left_at IS NULL AND (session_name = ?2 OR
                   (?3 IS NOT NULL AND agent_id = ?3))",
                params![thread_id.0.clone(), session_name, agent_id, now()],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    pub async fn remove_member_all(
        &self,
        session_name: &str,
        agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        self.remove_member_all_ref(Some(session_name), agent_id)
            .await
    }

    /// Soft-remove every active routing membership matching the stable identity and/or legacy
    /// display name. Callers with an explicit stable id pass no name so stale aliases cannot widen
    /// removal.
    pub async fn remove_member_all_ref(
        &self,
        session_name: Option<&str>,
        agent_id: Option<&str>,
    ) -> Result<(), NexusError> {
        self.store
            .identity_conn()
            .execute(
                "UPDATE routing_thread_members
                 SET left_at = COALESCE(left_at, ?3)
                 WHERE left_at IS NULL
                   AND ((?1 IS NOT NULL AND session_name = ?1)
                     OR (?2 IS NOT NULL AND agent_id = ?2))",
                params![session_name, agent_id, now()],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// Look up a durable thread strictly by immutable `thread_id` (zero name-collision risk).
    pub async fn find_by_id(
        &self,
        thread_id: &str,
    ) -> Result<Option<RoutingThreadRow>, NexusError> {
        let key = thread_id.trim();
        if key.is_empty() {
            return Ok(None);
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT thread_id, name, project, created_by, created_at, archived_at
                 FROM routing_threads
                 WHERE thread_id = ?1
                 LIMIT 1",
                params![key],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(RoutingThreadRow {
            thread_id: ThreadId(get_text(&row, 0)?),
            name: get_text(&row, 1)?,
            project: get_text(&row, 2)?,
            created_by: get_opt_text(&row, 3)?,
            created_at: get_opt_int(&row, 4)?.unwrap_or(0),
            archived_at: get_opt_int(&row, 5)?,
        }))
    }

    /// Look up a durable thread strictly by public `name` (never falls back to `thread_id`).
    pub async fn find_by_name(
        &self,
        name: &str,
    ) -> Result<Option<RoutingThreadRow>, NexusError> {
        let key = name.trim();
        if key.is_empty() {
            return Ok(None);
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT thread_id, name, project, created_by, created_at, archived_at
                 FROM routing_threads
                 WHERE name = ?1
                 LIMIT 2",
                params![key],
            )
            .await
            .map_err(store_err)?;
        let Some(first) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        let out = RoutingThreadRow {
            thread_id: ThreadId(get_text(&first, 0)?),
            name: get_text(&first, 1)?,
            project: get_text(&first, 2)?,
            created_by: get_opt_text(&first, 3)?,
            created_at: get_opt_int(&first, 4)?.unwrap_or(0),
            archived_at: get_opt_int(&first, 5)?,
        };
        if rows.next().await.map_err(store_err)?.is_some() {
            return Err(NexusError::Ambiguous(format!(
                "thread name {key:?} matches multiple threads; pass threadId explicitly"
            )));
        }
        Ok(Some(out))
    }

    /// Look up a durable thread by an untyped string, refusing ambiguous `thread_id`-vs-`name`
    /// collisions instead of silently preferring one over the other.
    pub async fn find_by_name_or_id_strict(
        &self,
        raw: &str,
    ) -> Result<Option<RoutingThreadRow>, NexusError> {
        let key = raw.trim();
        if key.is_empty() {
            return Ok(None);
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT thread_id, name, project, created_by, created_at, archived_at
                 FROM routing_threads
                 WHERE thread_id = ?1 OR name = ?1
                 LIMIT 2",
                params![key],
            )
            .await
            .map_err(store_err)?;
        let Some(first) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        let out = RoutingThreadRow {
            thread_id: ThreadId(get_text(&first, 0)?),
            name: get_text(&first, 1)?,
            project: get_text(&first, 2)?,
            created_by: get_opt_text(&first, 3)?,
            created_at: get_opt_int(&first, 4)?.unwrap_or(0),
            archived_at: get_opt_int(&first, 5)?,
        };
        if rows.next().await.map_err(store_err)?.is_some() {
            return Err(NexusError::Ambiguous(format!(
                "thread selector {key:?} is ambiguous; pass threadId or name explicitly"
            )));
        }
        Ok(Some(out))
    }

    /// Look up a durable thread by exact `thread_id` or global `name` in `routing_threads`.
    pub async fn find_by_name_or_id(
        &self,
        name_or_id: &str,
    ) -> Result<Option<RoutingThreadRow>, NexusError> {
        let key = name_or_id.trim();
        if key.is_empty() {
            return Ok(None);
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT thread_id, name, project, created_by, created_at, archived_at
                 FROM routing_threads
                 WHERE thread_id = ?1 OR name = ?1
                 ORDER BY CASE WHEN thread_id = ?1 THEN 0 ELSE 1 END
                 LIMIT 1",
                params![key],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(RoutingThreadRow {
            thread_id: ThreadId(get_text(&row, 0)?),
            name: get_text(&row, 1)?,
            project: get_text(&row, 2)?,
            created_by: get_opt_text(&row, 3)?,
            created_at: get_opt_int(&row, 4)?.unwrap_or(0),
            archived_at: get_opt_int(&row, 5)?,
        }))
    }

    pub async fn list_active(&self) -> Result<Vec<RoutingThreadRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT thread_id, name, project, created_by, created_at, archived_at
                 FROM routing_threads WHERE archived_at IS NULL ORDER BY created_at, thread_id",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut threads = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            threads.push(RoutingThreadRow {
                thread_id: ThreadId(get_text(&row, 0)?),
                name: get_text(&row, 1)?,
                project: get_text(&row, 2)?,
                created_by: get_opt_text(&row, 3)?,
                created_at: get_opt_int(&row, 4)?.unwrap_or(0),
                archived_at: get_opt_int(&row, 5)?,
            });
        }
        Ok(threads)
    }

    pub async fn members(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<RoutingThreadMemberRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT session_name, agent_id, joined_at
                 FROM routing_thread_members WHERE thread_id = ?1 AND left_at IS NULL
                 ORDER BY joined_at, session_name",
                params![thread_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let mut members = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            members.push(RoutingThreadMemberRow {
                session_name: get_text(&row, 0)?,
                agent_id: get_opt_text(&row, 1)?,
                joined_at: get_opt_int(&row, 2)?.unwrap_or(0),
            });
        }
        Ok(members)
    }
}
