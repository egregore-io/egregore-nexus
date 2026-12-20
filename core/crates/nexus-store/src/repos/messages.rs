//! The `messages` repo — the durable, immutable message log (one row per send, even on
//! fan-out). Reads are project-scoped. Provenance is stored as JSON in `messages.provenance`.

use libsql::params;

use nexus_common::NexusError;
use nexus_contracts::enums::Scope;
use nexus_contracts::ids::{MessageId, ProjectId, ThreadId, TopicId};
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::{GatewayProjectionEffect, GatewayProjectionKind, Kind};

use crate::error::{store_err, store_msg};
use crate::repos::metadata::{
    message_metadata_is_auto_reply, message_metadata_relay, MESSAGE_AUTO_REPLY_METADATA_KEY,
    MESSAGE_RELAY_METADATA_KEY,
};
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::repos::Agents;
use crate::state::Store;

/// Persistence for the canonical `messages` table.
pub struct Messages<'a> {
    store: &'a Store,
}

/// Map a [`Scope`] to its `messages.kind` token (the spec's `'dm'|'thread'|'topic'`).
fn scope_token(s: Scope) -> &'static str {
    match s {
        Scope::Dm => "dm",
        Scope::Thread => "thread",
        Scope::Topic => "topic",
    }
}
fn token_scope(t: &str) -> Scope {
    match t {
        "thread" => Scope::Thread,
        "topic" => Scope::Topic,
        _ => Scope::Dm,
    }
}

impl<'a> Messages<'a> {
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        Messages { store }
    }

    /// Insert the canonical message row + its external-content FTS5 entry, returning its id.
    pub async fn insert(&self, msg: &Message) -> Result<MessageId, NexusError> {
        self.insert_with_agents(msg, None, None).await
    }

    /// Insert a message while also storing stable sender/DM recipient identities when the caller
    /// has already resolved them. The legacy [`Message`] shape remains unchanged; reads still
    /// return the display-name contract.
    pub async fn insert_with_agents(
        &self,
        msg: &Message,
        from_agent_id: Option<&str>,
        to_agent_id: Option<&str>,
    ) -> Result<MessageId, NexusError> {
        let provenance_json = serde_json::to_string(&msg.provenance).map_err(store_msg)?;
        let resolved_from_agent_id = match from_agent_id {
            Some(agent_id) => Some(agent_id.to_string()),
            None => Agents::new(self.store)
                .find_by_name(&msg.from)
                .await?
                .map(|agent| agent.agent_id),
        };
        // `messages.to_name` is the display target used by UI/read models: thread/topic rows must
        // carry the named conversation, not the sender.
        let to_name = match msg.scope {
            Scope::Thread => msg.provenance.thread.clone(),
            Scope::Topic => msg.provenance.topic.clone(),
            Scope::Dm => None,
        }
        .unwrap_or_else(|| msg.provenance.from.clone());
        let metadata_json = {
            let mut map = serde_json::Map::new();
            if msg.auto_reply {
                map.insert(
                    MESSAGE_AUTO_REPLY_METADATA_KEY.to_string(),
                    serde_json::Value::Bool(true),
                );
            }
            if let Some(relay) = &msg.relay {
                if let Ok(value) = serde_json::to_value(relay) {
                    map.insert(MESSAGE_RELAY_METADATA_KEY.to_string(), value);
                }
            }
            (!map.is_empty()).then(|| serde_json::Value::Object(map).to_string())
        };
        let txn = self.store.begin_write_txn("messages.insert").await?;
        let result = async {
            txn.execute(
                "INSERT INTO messages (message_id, from_name, kind, to_name, thread_id, topic, \
                     summary, body, provenance, project, created_at, from_agent_id, to_agent_id, \
                     metadata_json) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    msg.id.0.clone(),
                    msg.from.clone(),
                    scope_token(msg.scope),
                    to_name,
                    msg.thread.as_ref().map(|t| t.0.clone()),
                    msg.topic.as_ref().map(|t| t.0.clone()),
                    msg.summary.clone(),
                    msg.body.clone(),
                    provenance_json,
                    msg.project.0.clone(),
                    msg.created_at,
                    resolved_from_agent_id,
                    to_agent_id.map(str::to_string),
                    metadata_json
                ],
            )
            .await?;

            // Compatibility stores retain the legacy local FTS index. In split daemon mode,
            // search/history are Gateway-owned and `messages_fts` intentionally does not exist.
            if !self.store.has_split_authority() {
                let rowid = txn.last_insert_rowid();
                txn.execute(
                    "INSERT INTO messages_fts (rowid, summary, body) VALUES (?1, ?2, ?3)",
                    params![rowid, msg.summary.clone(), msg.body.clone()],
                )
                .await?;
            }
            Ok::<(), NexusError>(())
        }
        .await;
        match result {
            Ok(()) => txn.commit().await?,
            Err(error) => {
                txn.rollback(&error).await?;
                return Err(error);
            }
        }
        if msg.scope == Scope::Thread {
            super::thread_history::flush(self.store).await;
        }
        Ok(msg.id.clone())
    }

    /// Fetch a message by id, scoped to the project. `None` if missing or in another project.
    pub async fn get(&self, project: &str, id: &MessageId) -> Result<Option<Message>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT message_id, from_name, kind, thread_id, topic, summary, body, \
                 provenance, project, created_at, metadata_json FROM messages \
                 WHERE message_id = ?1 AND project = ?2",
                params![id.0.clone(), project],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_message(&row)?)),
            None => Ok(None),
        }
    }

    /// Build the immutable Gateway facts for one already-committed message.
    ///
    /// This is called synchronously from the domain commit boundary; it is not a poller or a
    /// recovery scan. The stable message id is the projection idempotency key, while `project`
    /// remains ordinary metadata rather than a routing or authorization partition.
    pub async fn gateway_projection_effects(
        &self,
        id: &MessageId,
    ) -> Result<Vec<GatewayProjectionEffect>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT message_id, from_name, from_agent_id, to_name, to_agent_id, kind, \
                 thread_id, topic, summary, body, provenance, project, created_at, metadata_json, \
                 mention_json \
                 FROM messages WHERE message_id = ?1 LIMIT 1",
                params![id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(Vec::new());
        };
        let message_id = get_text(&row, 0)?;
        let provenance_raw = get_text(&row, 10)?;
        let provenance: Provenance = serde_json::from_str(&provenance_raw).map_err(store_msg)?;
        let occurred_at = get_opt_int(&row, 12)?.unwrap_or(0);
        let metadata_raw = get_opt_text(&row, 13)?;
        let auto_reply = message_metadata_is_auto_reply(metadata_raw.as_deref());
        let metadata = metadata_raw
            .map(|raw| serde_json::from_str::<serde_json::Value>(&raw))
            .transpose()
            .map_err(store_msg)?
            .unwrap_or_else(|| serde_json::json!({}));
        let mention = get_opt_text(&row, 14)?
            .map(|raw| serde_json::from_str::<Vec<String>>(&raw))
            .transpose()
            .map_err(store_msg)?
            .unwrap_or_default();
        let payload = serde_json::json!({
            "messageId": message_id,
            "fromName": get_text(&row, 1)?,
            "fromAgentId": get_opt_text(&row, 2)?,
            "toName": get_opt_text(&row, 3)?,
            "toAgentId": get_opt_text(&row, 4)?,
            "scope": get_text(&row, 5)?,
            "threadId": get_opt_text(&row, 6)?,
            "topic": get_opt_text(&row, 7)?,
            "summary": get_opt_text(&row, 8)?,
            "body": get_text(&row, 9)?,
            "provenance": serde_json::from_str::<serde_json::Value>(&provenance_raw)
                .map_err(store_msg)?,
            "project": get_text(&row, 11)?,
            "createdAt": occurred_at,
            "metadata": metadata,
            "autoReply": auto_reply,
            "mention": mention,
        });
        let mut effects = vec![GatewayProjectionEffect {
            event_id: format!("message:{message_id}"),
            occurred_at,
            kind: GatewayProjectionKind::MessageAccepted,
            payload: payload.clone(),
        }];
        if provenance.kind == Kind::Notification {
            effects.push(GatewayProjectionEffect {
                event_id: format!("notification:{message_id}"),
                occurred_at,
                kind: GatewayProjectionKind::NotificationEmitted,
                payload,
            });
        }
        Ok(effects)
    }

    /// Map a row whose message columns start at index 1 (used by joined queries that select an
    /// extra column at index 0, e.g. the `in_flight` join in [`Inbox::pending_for`]).
    ///
    /// [`Inbox::pending_for`]: crate::repos::inbox::Inbox::pending_for
    pub(crate) fn row_to_message_joined_with_metadata(
        row: &libsql::Row,
        metadata_col: Option<i32>,
    ) -> Result<Message, NexusError> {
        let provenance: Provenance = serde_json::from_str(&get_text(row, 8)?).map_err(store_msg)?;
        let metadata_raw = match metadata_col {
            Some(col) => get_opt_text(row, col)?,
            None => None,
        };
        let auto_reply = message_metadata_is_auto_reply(metadata_raw.as_deref());
        let relay = message_metadata_relay(metadata_raw.as_deref());
        Ok(Message {
            id: MessageId(get_text(row, 1)?),
            from: get_text(row, 2)?,
            scope: token_scope(&get_text(row, 3)?),
            thread: get_opt_text(row, 4)?.map(ThreadId),
            topic: get_opt_text(row, 5)?.map(TopicId),
            summary: get_opt_text(row, 6)?,
            body: get_text(row, 7)?,
            provenance,
            project: ProjectId(get_text(row, 9)?),
            created_at: get_opt_int(row, 10)?.unwrap_or(0),
            auto_reply,
            relay,
        })
    }

    /// Return `(project, from_name)` pairs for non-notification, non-remote DM/thread messages in
    /// `message_ids` so pre-injection terminal settlements can notify local agent senders without
    /// looping on `Kind::Notification` or double-reporting remote peer deliveries.
    pub async fn local_failure_notice_senders(
        &self,
        message_ids: &[MessageId],
    ) -> Result<Vec<(String, String)>, NexusError> {
        if message_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids_json = serde_json::to_string(
            &message_ids
                .iter()
                .map(|id| id.0.as_str())
                .collect::<Vec<_>>(),
        )
        .map_err(store_msg)?;
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT project, from_name, kind, provenance, metadata_json
                 FROM messages
                 WHERE message_id IN (SELECT value FROM json_each(?1))",
                params![ids_json],
            )
            .await
            .map_err(store_err)?;

        let mut results = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let project = get_text(&row, 0)?;
            let from_name = get_text(&row, 1)?;
            let kind = get_text(&row, 2)?;
            if !matches!(kind.as_str(), "dm" | "thread") {
                continue;
            }
            let provenance_raw = get_text(&row, 3)?;
            let Ok(provenance) = serde_json::from_str::<Provenance>(&provenance_raw) else {
                continue;
            };
            if provenance.kind == Kind::Notification {
                continue;
            }
            if let Some(meta_raw) = get_opt_text(&row, 4)? {
                if let Ok(meta) = serde_json::from_str::<serde_json::Value>(&meta_raw) {
                    if meta.get("peer").is_some_and(|v| !v.is_null()) {
                        continue;
                    }
                }
            }
            results.push((project, from_name));
        }
        Ok(results)
    }

    /// Keyset-paginated read of canonical `messages` rows (primarily for Gateway DM/topic reads
    /// via `local.messages.page` where `core_shared_thread_messages_v1` only stores threads).
    pub async fn page_local_messages(
        &self,
        query: &LocalMessagePageQuery,
    ) -> Result<Vec<LocalMessageRow>, NexusError> {
        let mut clauses: Vec<String> = Vec::new();
        let mut args: Vec<libsql::Value> = Vec::new();

        if let Some(ref mid) = query.message_id {
            args.push(libsql::Value::Text(mid.clone()));
            clauses.push(format!("message_id = ?{}", args.len()));
        }
        if let Some(ref kind) = query.kind {
            args.push(libsql::Value::Text(kind.clone()));
            clauses.push(format!("kind = ?{}", args.len()));
        }
        if let Some(ref topic) = query.topic {
            args.push(libsql::Value::Text(topic.clone()));
            clauses.push(format!("topic = ?{}", args.len()));
        }
        if let Some(ref thread_id) = query.thread_id {
            args.push(libsql::Value::Text(thread_id.clone()));
            clauses.push(format!("thread_id = ?{}", args.len()));
        }
        if let Some(ref project) = query.project {
            args.push(libsql::Value::Text(project.clone()));
            clauses.push(format!("project = ?{}", args.len()));
        }
        if let Some(ref participant) = query.participant {
            args.push(libsql::Value::Text(participant.clone()));
            let idx = args.len();
            clauses.push(format!(
                "(from_name = ?{idx} OR from_agent_id = ?{idx} OR to_name = ?{idx} OR to_agent_id = ?{idx})"
            ));
        }
        if let Some(ref peer) = query.peer {
            args.push(libsql::Value::Text(peer.clone()));
            let idx = args.len();
            clauses.push(format!(
                "(from_name = ?{idx} OR from_agent_id = ?{idx} OR to_name = ?{idx} OR to_agent_id = ?{idx})"
            ));
        }
        if let Some((ts, ref mid)) = query.before {
            args.push(libsql::Value::Integer(ts));
            let ts_idx = args.len();
            if let Some(m) = mid {
                args.push(libsql::Value::Text(m.clone()));
                let mid_idx = args.len();
                clauses.push(format!(
                    "(created_at < ?{ts_idx} OR (created_at = ?{ts_idx} AND message_id < ?{mid_idx}))"
                ));
            } else {
                clauses.push(format!("created_at < ?{ts_idx}"));
            }
        }
        if let Some((ts, ref mid)) = query.after {
            args.push(libsql::Value::Integer(ts));
            let ts_idx = args.len();
            if let Some(m) = mid {
                args.push(libsql::Value::Text(m.clone()));
                let mid_idx = args.len();
                clauses.push(format!(
                    "(created_at > ?{ts_idx} OR (created_at = ?{ts_idx} AND message_id > ?{mid_idx}))"
                ));
            } else {
                clauses.push(format!("created_at > ?{ts_idx}"));
            }
        }

        let limit = query.limit.clamp(1, 500);
        let order = if query.ascending {
            "ORDER BY created_at ASC, message_id ASC"
        } else {
            "ORDER BY created_at DESC, message_id DESC"
        };
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        let sql = format!(
            "SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id, \
                    thread_id, topic, summary, body, provenance, created_at, \
                    metadata_json, mention_json, project \
             FROM messages {where_sql} {order} LIMIT {limit}"
        );

        let mut rows = self
            .store
            .conn
            .query(&sql, libsql::params_from_iter(args))
            .await
            .map_err(store_err)?;

        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(LocalMessageRow {
                message_id: get_text(&row, 0)?,
                kind: get_text(&row, 1)?,
                from_name: get_opt_text(&row, 2)?,
                from_agent_id: get_opt_text(&row, 3)?,
                to_name: get_opt_text(&row, 4)?,
                to_agent_id: get_opt_text(&row, 5)?,
                thread_id: get_opt_text(&row, 6)?,
                topic: get_opt_text(&row, 7)?,
                summary: get_opt_text(&row, 8)?,
                body: get_text(&row, 9)?,
                provenance_json: get_text(&row, 10)?,
                created_at: get_opt_int(&row, 11)?.unwrap_or(0),
                metadata_json: get_opt_text(&row, 12)?.unwrap_or_else(|| "{}".to_string()),
                mention_json: get_opt_text(&row, 13)?.unwrap_or_else(|| "[]".to_string()),
                project: get_opt_text(&row, 14)?,
            });
        }
        Ok(out)
    }
}

/// Filter & stable `(created_at, message_id)` keyset cursor for [`Messages::page_local_messages`].
#[derive(Debug, Clone, Default)]
pub struct LocalMessagePageQuery {
    pub message_id: Option<String>,
    pub kind: Option<String>,
    pub topic: Option<String>,
    pub thread_id: Option<String>,
    pub project: Option<String>,
    pub participant: Option<String>,
    pub peer: Option<String>,
    pub before: Option<(i64, Option<String>)>,
    pub after: Option<(i64, Option<String>)>,
    pub ascending: bool,
    pub limit: usize,
}

/// Canonical message projection returned by [`Messages::page_local_messages`].
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalMessageRow {
    pub message_id: String,
    pub kind: String,
    pub from_name: Option<String>,
    pub from_agent_id: Option<String>,
    pub to_name: Option<String>,
    pub to_agent_id: Option<String>,
    pub thread_id: Option<String>,
    pub topic: Option<String>,
    pub summary: Option<String>,
    pub body: String,
    pub provenance_json: String,
    pub created_at: i64,
    pub metadata_json: String,
    pub mention_json: String,
    pub project: Option<String>,
}

fn row_to_message(row: &libsql::Row) -> Result<Message, NexusError> {
    let provenance: Provenance = serde_json::from_str(&get_text(row, 7)?).map_err(store_msg)?;
    let metadata_raw = get_opt_text(row, 10)?;
    let auto_reply = message_metadata_is_auto_reply(metadata_raw.as_deref());
    let relay = message_metadata_relay(metadata_raw.as_deref());
    Ok(Message {
        id: MessageId(get_text(row, 0)?),
        from: get_text(row, 1)?,
        scope: token_scope(&get_text(row, 2)?),
        thread: get_opt_text(row, 3)?.map(ThreadId),
        topic: get_opt_text(row, 4)?.map(TopicId),
        summary: get_opt_text(row, 5)?,
        body: get_text(row, 6)?,
        provenance,
        project: ProjectId(get_text(row, 8)?),
        created_at: get_opt_int(row, 9)?.unwrap_or(0),
        auto_reply,
        relay,
    })
}
