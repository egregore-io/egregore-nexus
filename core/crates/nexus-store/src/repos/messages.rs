//! The `messages` repo — the durable, immutable message log (one row per send, even on
//! fan-out). Reads are project-scoped. Provenance is stored as JSON in `messages.provenance`.

use libsql::params;

use nexus_common::NexusError;
use nexus_contracts::enums::Scope;
use nexus_contracts::ids::{AgentId, MessageId, ProjectId, ThreadId, TopicId};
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
        super::thread_history::flush(self.store).await;
        Ok(msg.id.clone())
    }

    /// Ensure the lazily-created `committed_message_pushes` helper table has the two-phase
    /// `(state, boot_id)` columns without bumping `schema_marker`. Existing 2-column rows default
    /// to `state = 'pushed'`.
    async fn ensure_committed_push_table(txn: &crate::state::WriteTxn) -> Result<(), NexusError> {
        txn.execute(
            "CREATE TABLE IF NOT EXISTS committed_message_pushes (\
                 message_id TEXT PRIMARY KEY,\
                 pushed_at INTEGER NOT NULL,\
                 state TEXT NOT NULL DEFAULT 'pushed',\
                 boot_id TEXT\
             )",
            (),
        )
        .await?;
        let mut has_state = false;
        let mut has_boot_id = false;
        let mut cols = txn
            .query("PRAGMA table_info(committed_message_pushes)", ())
            .await?;
        while let Some(row) = cols.next().await.map_err(store_err)? {
            let name: String = row.get(1).map_err(store_err)?;
            if name == "state" {
                has_state = true;
            } else if name == "boot_id" {
                has_boot_id = true;
            }
        }
        drop(cols);
        if !has_state {
            txn.execute(
                "ALTER TABLE committed_message_pushes ADD COLUMN state TEXT NOT NULL DEFAULT 'pushed'",
                (),
            )
            .await?;
        }
        if !has_boot_id {
            txn.execute(
                "ALTER TABLE committed_message_pushes ADD COLUMN boot_id TEXT",
                (),
            )
            .await?;
        }
        Ok(())
    }

    /// Begin a boot-scoped two-phase claim for pushing a committed message to the live observer.
    ///
    /// - Inserts `(message_id, pushed_at, 'pending', boot_id)` when no row exists -> `Ok(true)`.
    /// - Returns `Ok(false)` if `state == 'pushed'` (already confirmed) or `state == 'pending'`
    ///   for the same `boot_id` (already in flight on this boot).
    /// - Reclaims a stale `'pending'` row left by a different (crashed) `boot_id` -> `Ok(true)`.
    ///
    /// Callers MUST NOT push on `Err(...)` and MUST call [`confirm_committed_message_push`]
    /// immediately after the observer finishes so retries after restart never suppress an
    /// unpushed message nor double-push a confirmed one.
    pub async fn begin_committed_message_push_claim(
        &self,
        message_id: &MessageId,
        pushed_at: i64,
        boot_id: &str,
    ) -> Result<bool, NexusError> {
        let txn = self
            .store
            .begin_write_txn("messages.begin_committed_push_claim")
            .await?;
        let outcome = async {
            Self::ensure_committed_push_table(&txn).await?;
            let existing: Option<(String, Option<String>)> = {
                let mut rows = txn
                    .query(
                        "SELECT state, boot_id FROM committed_message_pushes \
                         WHERE message_id = ?1 LIMIT 1",
                        params![message_id.0.clone()],
                    )
                    .await?;
                match rows.next().await.map_err(store_err)? {
                    Some(row) => {
                        let st: String = row.get(0).map_err(store_err)?;
                        let bid: Option<String> = row.get(1).ok();
                        Some((st, bid))
                    }
                    None => None,
                }
            };
            match existing {
                None => {
                    txn.execute(
                        "INSERT INTO committed_message_pushes (message_id, pushed_at, state, boot_id) \
                         VALUES (?1, ?2, 'pending', ?3)",
                        params![message_id.0.clone(), pushed_at, boot_id],
                    )
                    .await?;
                    Ok::<bool, NexusError>(true)
                }
                Some((state, _)) if state == "pushed" => Ok(false),
                Some((_, Some(existing_boot))) if existing_boot == boot_id => Ok(false),
                Some(_) => {
                    let updated = txn
                        .execute(
                            "UPDATE committed_message_pushes \
                             SET pushed_at = ?2, state = 'pending', boot_id = ?3 \
                             WHERE message_id = ?1 AND state != 'pushed'",
                            params![message_id.0.clone(), pushed_at, boot_id],
                        )
                        .await?;
                    Ok(updated > 0)
                }
            }
        }
        .await;
        match outcome {
            Ok(claimed) => {
                txn.commit().await?;
                Ok(claimed)
            }
            Err(error) => {
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Mark a boot-scoped committed message push claim as durably `'pushed'` after the observer
    /// has run.
    pub async fn confirm_committed_message_push(
        &self,
        message_id: &MessageId,
        boot_id: &str,
    ) -> Result<(), NexusError> {
        let txn = self
            .store
            .begin_write_txn("messages.confirm_committed_push")
            .await?;
        let outcome = async {
            Self::ensure_committed_push_table(&txn).await?;
            txn.execute(
                "UPDATE committed_message_pushes SET state = 'pushed' \
                 WHERE message_id = ?1 AND boot_id = ?2",
                params![message_id.0.clone(), boot_id],
            )
            .await?;
            Ok::<(), NexusError>(())
        }
        .await;
        match outcome {
            Ok(()) => {
                txn.commit().await?;
                Ok(())
            }
            Err(error) => {
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Atomically begin an unconfirmed one-time live-event push claim for a committed message.
    /// Kept for direct callers/tests; leaves `state = 'pending'` until confirmed so a crash
    /// before observer delivery is recoverable on a fresh boot.
    pub async fn claim_committed_message_push(
        &self,
        message_id: &MessageId,
        pushed_at: i64,
    ) -> Result<bool, NexusError> {
        self.begin_committed_message_push_claim(message_id, pushed_at, "unconfirmed-claim")
            .await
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

    /// Fetch the committed post-hook `(body, summary, mention)` for a message by id across
    /// projects. Used after `send_in_context` so downstream wake/handoff paths observe the
    /// exact post-hook text and mentions rather than pre-hook input.
    pub async fn get_committed_content(
        &self,
        id: &MessageId,
    ) -> Result<Option<(String, Option<String>, Vec<String>)>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT body, summary, mention_json FROM messages WHERE message_id = ?1 LIMIT 1",
                params![id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        let body = get_text(&row, 0)?;
        let summary = get_opt_text(&row, 1)?;
        let mention = get_opt_text(&row, 2)?
            .map(|raw| serde_json::from_str::<Vec<String>>(&raw))
            .transpose()
            .map_err(store_msg)?
            .unwrap_or_default();
        Ok(Some((body, summary, mention)))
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
        let mut payload = serde_json::json!({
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
        drop(rows);
        if let Some(answers) = self.answers(id).await? {
            payload["answers"] = answers;
        }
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

    /// The messages this one answers, as Nexus found when it accepted it.
    async fn answers(&self, id: &MessageId) -> Result<Option<serde_json::Value>, NexusError> {
        if !self.store.has_split_authority() {
            return Ok(None);
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT answers_json FROM message_answers WHERE message_id = ?1",
                params![id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => serde_json::from_str(&get_text(&row, 0)?)
                .map(Some)
                .map_err(store_msg),
            None => Ok(None),
        }
    }

    /// Whether `id` is part of the conversation between these two, or of this thread.
    pub async fn is_in_conversation(
        &self,
        id: &MessageId,
        between: Option<(&AgentId, &AgentId)>,
        thread: Option<&ThreadId>,
    ) -> Result<bool, NexusError> {
        let (sources, args) = match (between, thread) {
            (Some((one, other)), _) => (
                [
                    (self.store.conn.clone(), "messages"),
                    (self.store.identity_conn(), "core_non_thread_messages"),
                ],
                [one.0.clone(), other.0.clone()],
            ),
            (None, Some(thread)) => (
                [
                    (self.store.conn.clone(), "messages"),
                    (self.store.identity_conn(), "core_thread_messages"),
                ],
                [thread.0.clone(), String::new()],
            ),
            (None, None) => return Ok(false),
        };
        let condition = if between.is_some() {
            "kind = 'dm' AND ((from_agent_id = ?2 AND to_agent_id = ?3)
              OR (from_agent_id = ?3 AND to_agent_id = ?2))"
        } else {
            "thread_id = ?2 AND ?3 = ''"
        };
        for (conn, table) in sources {
            if table != "messages" && !self.store.has_split_authority() {
                continue;
            }
            let mut rows = conn
                .query(
                    &format!("SELECT 1 FROM {table} WHERE message_id = ?1 AND {condition}"),
                    params![id.0.clone(), args[0].clone(), args[1].clone()],
                )
                .await
                .map_err(store_err)?;
            if rows.next().await.map_err(store_err)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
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

    /// Keyset-paginated read of canonical `messages` rows in `transport.db`.
    pub async fn page_local_messages(
        &self,
        query: &LocalMessagePageQuery,
    ) -> Result<Vec<LocalMessageRow>, NexusError> {
        query_local_message_rows(&self.store.conn, "messages", "provenance", query).await
    }

    /// Keyset-paginated read of durable non-thread history (`dm`, `topic`, `notification`) in
    /// `nexus.db` (`core_non_thread_messages`).
    pub async fn page_durable_non_thread_messages(
        &self,
        query: &LocalMessagePageQuery,
    ) -> Result<Vec<LocalMessageRow>, NexusError> {
        query_local_message_rows(
            &self.store.identity_conn(),
            "core_non_thread_messages",
            "provenance_json",
            query,
        )
        .await
    }

    /// Keyset-paginated read of durable thread history (`kind = 'thread'`) in `nexus.db`
    /// (`core_thread_messages`), sharing the same filter/search/keyset engine.
    pub async fn page_durable_thread_messages(
        &self,
        query: &LocalMessagePageQuery,
    ) -> Result<Vec<LocalMessageRow>, NexusError> {
        query_local_message_rows(
            &self.store.identity_conn(),
            "core_thread_messages",
            "provenance_json",
            query,
        )
        .await
    }
}

fn push_actor_side_expr(
    args: &mut Vec<libsql::Value>,
    name_col: &str,
    id_col: &str,
    proven_agent_id: Option<&str>,
    legacy_keys: &[String],
) -> Option<String> {
    if let Some(pid) = proven_agent_id.map(str::trim).filter(|s| !s.is_empty()) {
        args.push(libsql::Value::Text(pid.to_string()));
        let pid_ph = format!("?{}", args.len());
        if legacy_keys.is_empty() {
            Some(format!("{id_col} = {pid_ph}"))
        } else {
            let mut key_ph = Vec::with_capacity(legacy_keys.len());
            for v in legacy_keys {
                args.push(libsql::Value::Text(v.clone()));
                key_ph.push(format!("?{}", args.len()));
            }
            let key_list = key_ph.join(", ");
            Some(format!(
                "({id_col} = {pid_ph} OR (({id_col} IS NULL OR {id_col} = '') AND {name_col} IN ({key_list})))"
            ))
        }
    } else if !legacy_keys.is_empty() {
        let mut key_ph = Vec::with_capacity(legacy_keys.len());
        for v in legacy_keys {
            args.push(libsql::Value::Text(v.clone()));
            key_ph.push(format!("?{}", args.len()));
        }
        let key_list = key_ph.join(", ");
        Some(format!(
            "({name_col} IN ({key_list}) OR {id_col} IN ({key_list}))"
        ))
    } else {
        None
    }
}

fn collect_actor_keys(primary: Option<&str>, aliases: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(p) = primary.map(str::trim).filter(|s| !s.is_empty()) {
        out.push(p.to_string());
    }
    for a in aliases {
        let trimmed = a.trim();
        if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

fn escape_sql_like(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

async fn query_local_message_rows(
    conn: &crate::state::StoreConnection,
    table: &str,
    provenance_col: &str,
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

    let p_aid = query
        .participant_agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let q_aid = query
        .peer_agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let p_keys = collect_actor_keys(query.participant.as_deref(), &query.participant_aliases);
    let q_keys = collect_actor_keys(query.peer.as_deref(), &query.peer_aliases);
    let p_has = p_aid.is_some() || !p_keys.is_empty();
    let q_has = q_aid.is_some() || !q_keys.is_empty();
    match (p_has, q_has) {
        (true, true) => {
            let p_from = push_actor_side_expr(
                &mut args,
                "from_name",
                "from_agent_id",
                p_aid,
                &p_keys,
            )
            .expect("p_has");
            let q_to =
                push_actor_side_expr(&mut args, "to_name", "to_agent_id", q_aid, &q_keys)
                    .expect("q_has");
            let q_from = push_actor_side_expr(
                &mut args,
                "from_name",
                "from_agent_id",
                q_aid,
                &q_keys,
            )
            .expect("q_has");
            let p_to =
                push_actor_side_expr(&mut args, "to_name", "to_agent_id", p_aid, &p_keys)
                    .expect("p_has");
            clauses.push(format!("(({p_from} AND {q_to}) OR ({q_from} AND {p_to}))"));
        }
        (true, false) => {
            let p_from = push_actor_side_expr(
                &mut args,
                "from_name",
                "from_agent_id",
                p_aid,
                &p_keys,
            )
            .expect("p_has");
            let p_to =
                push_actor_side_expr(&mut args, "to_name", "to_agent_id", p_aid, &p_keys)
                    .expect("p_has");
            clauses.push(format!("({p_from} OR {p_to})"));
        }
        (false, true) => {
            let q_from = push_actor_side_expr(
                &mut args,
                "from_name",
                "from_agent_id",
                q_aid,
                &q_keys,
            )
            .expect("q_has");
            let q_to =
                push_actor_side_expr(&mut args, "to_name", "to_agent_id", q_aid, &q_keys)
                    .expect("q_has");
            clauses.push(format!("({q_from} OR {q_to})"));
        }
        (false, false) => {}
    }

    let vis_aid = query
        .visibility_participant_agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let vis_keys = collect_actor_keys(
        query.visibility_participant.as_deref(),
        &query.visibility_participant_aliases,
    );
    if query.exclude_dms {
        clauses.push("kind != 'dm'".to_string());
    } else if vis_aid.is_some() || !vis_keys.is_empty() {
        let v_from = push_actor_side_expr(
            &mut args,
            "from_name",
            "from_agent_id",
            vis_aid,
            &vis_keys,
        )
        .expect("vis_has");
        let v_to =
            push_actor_side_expr(&mut args, "to_name", "to_agent_id", vis_aid, &vis_keys)
                .expect("vis_has");
        clauses.push(format!(
            "(kind NOT IN ('dm', 'notification') OR {v_from} OR {v_to})"
        ));
    }

    if let Some(ref search) = query.search {
        let lower = search.to_lowercase();
        let pattern = format!("%{}%", escape_sql_like(&lower));
        args.push(libsql::Value::Text(pattern));
        clauses.push(format!(
            "lower(COALESCE(summary, '') || ' ' || body) LIKE ?{} ESCAPE '\\'",
            args.len()
        ));
    }
    if let Some(since_ts) = query.since {
        args.push(libsql::Value::Integer(since_ts));
        clauses.push(format!("created_at >= ?{}", args.len()));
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
                thread_id, topic, summary, body, {provenance_col}, created_at, \
                metadata_json, mention_json, project \
         FROM {table} {where_sql} {order} LIMIT {limit}"
    );

    let mut rows = conn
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

/// Filter & stable `(created_at, message_id)` keyset cursor for [`Messages::page_local_messages`]
/// and [`Messages::page_durable_non_thread_messages`].
#[derive(Debug, Clone, Default)]
pub struct LocalMessagePageQuery {
    pub message_id: Option<String>,
    pub kind: Option<String>,
    pub topic: Option<String>,
    pub thread_id: Option<String>,
    pub project: Option<String>,
    pub participant: Option<String>,
    pub participant_agent_id: Option<String>,
    pub participant_aliases: Vec<String>,
    pub peer: Option<String>,
    pub peer_agent_id: Option<String>,
    pub peer_aliases: Vec<String>,
    pub visibility_participant: Option<String>,
    pub visibility_participant_agent_id: Option<String>,
    pub visibility_participant_aliases: Vec<String>,
    pub exclude_dms: bool,
    pub search: Option<String>,
    pub since: Option<i64>,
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
