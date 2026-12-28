//! Compatibility facade for topic pub/sub. In the daemon, identity.db owns the channel,
//! subscription and settlement cursor; transport rows serve search and old projections only.

use libsql::params;

use nexus_common::{now, NexusError};

use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::repos::{AgentRuntimes, Agents};
use crate::state::Store;

/// A stored topic subscription edge.
///
/// `subscriber_agent_id` is the stable delivery key when available; `subscriber_session` remains
/// the compatibility runtime snapshot for legacy rows and immediate wake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicSubscriberRef {
    pub subscriber_session: String,
    pub subscriber_agent_id: Option<String>,
}

/// Persistence for `topics` + `subscriptions`.
pub struct Topics<'a> {
    store: &'a Store,
}

impl<'a> Topics<'a> {
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        Topics { store }
    }

    /// Rebuild the volatile search/roster compatibility tables on cold daemon startup.
    /// No queue is reconstructed from those tables.
    pub async fn restore_projection(&self) -> Result<(), NexusError> {
        if !self.store.has_split_authority() {
            return Ok(());
        }
        let mut rows = self
            .store
            .identity_conn()
            .query("SELECT channel FROM bus_channels WHERE kind='normal'", ())
            .await
            .map_err(store_err)?;
        while let Some(row) = rows.next().await.map_err(store_err)? {
            self.project_topic(&get_text(&row, 0)?).await?;
        }
        Ok(())
    }

    async fn project_topic(&self, topic: &str) -> Result<(), NexusError> {
        let mut rows = self.store.identity_conn().query(
            "SELECT coalesce(t.project,'default'),coalesce(t.created_at,0),c.runtime,
                    CASE WHEN c.consumer<>c.runtime OR substr(c.consumer,1,2)='a_' THEN c.consumer END,
                    s.team,c.cursor,coalesce(s.subscribed_at,0)
             FROM bus_channels t LEFT JOIN bus_subscribers s ON s.channel=t.channel
             LEFT JOIN bus_consumers c ON c.consumer=s.consumer
             WHERE t.channel=?1 AND t.kind='normal'", params![topic],
        ).await.map_err(store_err)?;
        let mut descriptor = None;
        let mut edges = vec![];
        while let Some(row) = rows.next().await.map_err(store_err)? {
            if descriptor.is_none() {
                descriptor = Some((get_text(&row, 0)?, get_opt_int(&row, 1)?.unwrap_or(0)));
            }
            if let Some(runtime) = get_opt_text(&row, 2)? {
                edges.push((
                    runtime,
                    get_opt_text(&row, 3)?,
                    get_opt_text(&row, 4)?,
                    get_opt_int(&row, 5)?.unwrap_or(0),
                    get_opt_int(&row, 6)?.unwrap_or(0),
                ));
            }
        }
        drop(rows);
        let Some((project, created)) = descriptor else {
            return Ok(());
        };
        let tx = self.store.begin_write_txn("topic_projection").await?;
        let result: Result<(),NexusError> = async {
            tx.execute("INSERT OR IGNORE INTO topics(topic,project,created_at) VALUES (?1,?2,?3)",
                params![topic,project,created]).await?;
            tx.execute("DELETE FROM subscriptions WHERE topic=?1",params![topic]).await?;
            for (runtime, agent, group, cursor, since) in edges {
                tx.execute(
                    "INSERT INTO subscriptions(topic,subscriber_session,subscriber_agent_id,sub_group,cursor,subscribed_at)
                     VALUES(?1,?2,?3,?4,?5,?6)",params![topic,runtime,agent,group,cursor,since],
                ).await?;
            }
            Ok(())
        }.await;
        match result {
            Ok(()) => tx.commit().await,
            Err(e) => {
                tx.rollback(&e).await?;
                Err(e)
            }
        }
    }

    /// Native adapters carry a real session. Pull endpoints carry only their durable
    /// consumer id, never a synthetic runtime. Exclude the sender before choosing a team.
    pub async fn delivery_targets(
        &self,
        topic: &str,
        sender_session: Option<&str>,
        sender_agent: Option<&str>,
    ) -> Result<(Vec<TopicSubscriberRef>, Vec<String>), NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT c.runtime,c.consumer,s.team FROM bus_subscribers s
             JOIN bus_consumers c ON c.consumer=s.consumer
             WHERE s.channel=?1 ORDER BY c.high_water,c.consumer",
                params![topic],
            )
            .await
            .map_err(store_err)?;
        let mut native = vec![];
        let mut pull = vec![];
        let mut teams = std::collections::HashSet::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let runtime = get_opt_text(&row, 0)?;
            let id = get_text(&row, 1)?;
            if sender_session.is_some() {
                if sender_session == runtime.as_deref() || Some(id.as_str()) == sender_agent {
                    continue;
                }
                if get_opt_text(&row, 2)?.is_some_and(|team| !teams.insert(team)) {
                    continue;
                }
            }
            if let Some(runtime) = runtime {
                native.push(TopicSubscriberRef {
                    subscriber_agent_id: (runtime != id || id.starts_with("a_")).then_some(id),
                    subscriber_session: runtime,
                });
            } else {
                pull.push(id);
            }
        }
        Ok((native, pull))
    }

    /// Counts include non-runtime pull consumers and all members of a competing group.
    pub async fn subscriber_count(&self, topic: &str) -> Result<u32, NexusError> {
        if !self.store.has_split_authority() {
            return Ok(self.subscribers(topic).await?.len() as u32);
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT count(*) FROM bus_subscribers WHERE channel=?1",
                params![topic],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(get_opt_int(&row, 0)?.unwrap_or(0) as u32),
            None => Ok(0),
        }
    }

    /// Ensure a topic row exists in a project (idempotent).
    pub async fn ensure(&self, topic: &str, project: &str) -> Result<(), NexusError> {
        if self.store.has_split_authority() {
            self.store
                .execute_identity_parameterized_write(
                    "topic_channel",
                    "INSERT OR IGNORE INTO bus_channels(channel,kind,owner,project,created_at,updated_at)
                   VALUES(?1,'normal','legacy',?2,?3,?3)",
                    params![topic, project, now()],
                )
                .await?;
            if !self.exists(topic).await? {
                return Err(NexusError::Conflict("channel is not acknowledged".into()));
            }
        }
        self.store
            .conn
            .execute(
                "INSERT OR IGNORE INTO topics (topic, project, created_at) VALUES (?1, ?2, ?3)",
                params![topic, project, now()],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// Whether a globally named topic exists. `project` is descriptive metadata and never gates
    /// publish routing.
    pub async fn exists(&self, topic: &str) -> Result<bool, NexusError> {
        if self.store.has_split_authority() {
            let mut rows = self
                .store
                .identity_conn()
                .query(
                    "SELECT 1 FROM bus_channels WHERE channel=?1 AND kind='normal'",
                    params![topic],
                )
                .await
                .map_err(store_err)?;
            return Ok(rows.next().await.map_err(store_err)?.is_some());
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT 1 FROM topics WHERE topic = ?1 LIMIT 1",
                params![topic],
            )
            .await
            .map_err(store_err)?;
        Ok(rows.next().await.map_err(store_err)?.is_some())
    }

    /// Every topic, whatever its project label: the same set [`Self::exists`] answers from.
    pub async fn list_all(&self) -> Result<Vec<String>, NexusError> {
        let rows = if self.store.has_split_authority() {
            let sql = "SELECT channel FROM bus_channels WHERE kind='normal' ORDER BY channel";
            self.store.identity_conn().query(sql, ()).await
        } else {
            let sql = "SELECT topic FROM topics ORDER BY topic";
            self.store.conn.query(sql, ()).await
        };
        let mut rows = rows.map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(get_text(&row, 0)?);
        }
        Ok(out)
    }

    /// Subscribe a session to a topic (idempotent on `(topic, subscriber_session)`); returns the
    /// subscriber's current cursor.
    pub async fn subscribe(
        &self,
        topic: &str,
        session: &str,
        group: Option<&str>,
    ) -> Result<i64, NexusError> {
        let agent_id = AgentRuntimes::new(self.store)
            .find_by_runtime_id(session)
            .await?
            .map(|runtime| runtime.agent_id);
        if self.store.has_split_authority() {
            let consumer = agent_id.as_deref().unwrap_or(session);
            let alias = match agent_id.as_deref() {
                Some(id) => Agents::new(self.store)
                    .find_by_id(id)
                    .await?
                    .and_then(|a| a.name),
                None => None,
            };
            let tx = self
                .store
                .begin_identity_write_txn("legacy_subscribe")
                .await?;
            let result: Result<i64, NexusError> =
                async {
                    // A registered pull endpoint keeps its alias. The reserved fallback cannot
                    // be claimed as an unqualified consumer name through register().
                    tx.execute(
                        "INSERT INTO bus_consumers(name,owner,consumer,runtime)
                     VALUES(coalesce((SELECT name FROM bus_consumers WHERE consumer=?1),
                       (SELECT ?3 WHERE NOT EXISTS (SELECT 1 FROM bus_consumers WHERE name=?3)),
                       'runtime@'||?1),?1,?1,?2)
                     ON CONFLICT(consumer) DO UPDATE SET runtime=excluded.runtime
                       WHERE owner=excluded.owner AND runtime IS NOT NULL",
                        params![consumer, session, alias],
                    )
                    .await?;
                    let mut rows = tx.query(
                    "SELECT c.cursor FROM bus_consumers c JOIN bus_channels t ON t.channel=?2
                     WHERE c.consumer=?1 AND c.owner=?1 AND (c.runtime=?3 OR c.runtime IS NULL)
                       AND t.kind='normal'",
                    params![consumer,topic,session],
                ).await?;
                    let row = rows.next().await.map_err(store_err)?.ok_or_else(|| {
                        NexusError::Conflict("unavailable topic or consumer".into())
                    })?;
                    let cursor = row.get::<i64>(0).map_err(store_err)?;
                    drop(rows);
                    tx.execute(
                        "INSERT OR IGNORE INTO bus_subscribers(channel,consumer,team,subscribed_at,updated_at)
                     VALUES(?1,?2,?3,?4,?4)",
                        params![topic, consumer, group, now()],
                    )
                    .await?;
                    Ok(cursor)
                }
                .await;
            return match result {
                Ok(cursor) => {
                    tx.commit().await?;
                    self.project_topic(topic).await?;
                    Ok(cursor)
                }
                Err(error) => {
                    tx.rollback(&error).await?;
                    Err(error)
                }
            };
        }
        self.store
            .conn
            .execute(
                "INSERT OR IGNORE INTO subscriptions \
                 (topic, subscriber_session, subscriber_agent_id, sub_group, cursor, \
                 subscribed_at) VALUES (?1, ?2, ?3, ?4, 0, ?5)",
                params![topic, session, agent_id.clone(), group, now()],
            )
            .await
            .map_err(store_err)?;
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT cursor FROM subscriptions WHERE topic = ?1 AND (subscriber_session = ?2 OR \
                 (?3 IS NOT NULL AND subscriber_agent_id = ?3))",
                params![topic, session, agent_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(get_opt_int(&row, 0)?.unwrap_or(0)),
            None => Ok(0),
        }
    }

    /// Unsubscribe a session from a topic.
    pub async fn unsubscribe(&self, topic: &str, session: &str) -> Result<(), NexusError> {
        let agent_id = AgentRuntimes::new(self.store)
            .find_by_runtime_id(session)
            .await?
            .map(|runtime| runtime.agent_id);
        if self.store.has_split_authority() {
            self.store
                .execute_identity_parameterized_write(
                    "legacy_unsubscribe",
                    "DELETE FROM bus_subscribers WHERE channel=?1 AND consumer=?2",
                    params![topic, agent_id.as_deref().unwrap_or(session)],
                )
                .await?;
            return self.project_topic(topic).await;
        }
        self.store
            .conn
            .execute(
                "DELETE FROM subscriptions WHERE topic = ?1 AND (subscriber_session = ?2 OR \
                 (?3 IS NOT NULL AND subscriber_agent_id = ?3))",
                params![topic, session, agent_id],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// The subscriber session snapshots of a topic for counts and compatibility views.
    ///
    /// Routing code should use [`Self::subscriber_refs`] so it can carry
    /// `subscriber_agent_id` into durable delivery rows even when the session snapshot is stale.
    pub async fn subscribers(&self, topic: &str) -> Result<Vec<String>, NexusError> {
        let mut out = Vec::new();
        for subscriber in self.subscriber_refs(topic).await? {
            let fallback = subscriber.subscriber_session;
            let runtime_id = match subscriber.subscriber_agent_id {
                Some(agent_id) => AgentRuntimes::new(self.store)
                    .active_for_agent(&agent_id)
                    .await?
                    .map(|runtime| runtime.runtime_id)
                    .unwrap_or(fallback),
                None => fallback,
            };
            out.push(runtime_id);
        }
        Ok(out)
    }

    /// The stored subscriber refs of a topic for routing fan-out.
    ///
    /// New rows carry `subscriber_agent_id`; fossil rows may still have only
    /// `subscriber_session`, so callers must retain session fallback until the compatibility
    /// window closes.
    pub async fn subscriber_refs(
        &self,
        topic: &str,
    ) -> Result<Vec<TopicSubscriberRef>, NexusError> {
        if self.store.has_split_authority() {
            return Ok(self.delivery_targets(topic, None, None).await?.0);
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT subscriber_session, subscriber_agent_id FROM subscriptions \
                 WHERE topic = ?1 ORDER BY subscribed_at",
                params![topic],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(TopicSubscriberRef {
                subscriber_session: get_text(&row, 0)?,
                subscriber_agent_id: get_opt_text(&row, 1)?,
            });
        }
        Ok(out)
    }

    /// Advance a subscriber's cursor to `cursor`.
    pub async fn advance_cursor(
        &self,
        topic: &str,
        session: &str,
        cursor: i64,
    ) -> Result<(), NexusError> {
        if self.store.has_split_authority() {
            // Only a real obligation settlement may move the durable cursor.
            return self.project_topic(topic).await;
        }
        let agent_id = AgentRuntimes::new(self.store)
            .find_by_runtime_id(session)
            .await?
            .map(|runtime| runtime.agent_id);
        self.store
            .conn
            .execute(
                "UPDATE subscriptions SET cursor = ?3 WHERE topic = ?1 AND (subscriber_session = ?2 \
                 OR (?4 IS NOT NULL AND subscriber_agent_id = ?4))",
                params![topic, session, cursor, agent_id],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// List every topic in a project.
    pub async fn list(&self, project: &str) -> Result<Vec<String>, NexusError> {
        if self.store.has_split_authority() {
            let mut rows = self
                .store
                .identity_conn()
                .query(
                    "SELECT channel FROM bus_channels WHERE kind='normal'
                 AND coalesce(project,'default')=?1 ORDER BY created_at,channel",
                    params![project],
                )
                .await
                .map_err(store_err)?;
            let mut out = vec![];
            while let Some(row) = rows.next().await.map_err(store_err)? {
                out.push(get_text(&row, 0)?);
            }
            return Ok(out);
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT topic FROM topics WHERE project = ?1 ORDER BY created_at",
                params![project],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(get_text(&row, 0)?);
        }
        Ok(out)
    }
}
