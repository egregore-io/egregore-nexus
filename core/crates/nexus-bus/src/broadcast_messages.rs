//! Broadcast a message to its recipients + atomicity (backend §3, §11). One send = **one** durable
//! `messages` row, then **N** `in_flight` enqueues (one per recipient), then a bell per recipient.
//! The message row + every `in_flight` row are written in **one explicit atomic store
//! unit** so a partial broadcast is impossible (§11), even when a caller already owns the outer
//! transaction; the bells are rung after the commit via [`DispatchPort::enqueue`] (the
//! realtime layer owns the bell — but the durable rows have already been written atomically, making
//! each enqueue an idempotent no-op on the already-written row). Producer idempotency keys are
//! stored on the message row and uniquely scoped to the sender session.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine};
use futures::future::join_all;
use libsql::params;

use nexus_common::{new_message_id, NexusError};
use nexus_contracts::enums::{Kind, Scope};
use nexus_contracts::ids::{AgentId, MessageId, ProjectId, ThreadId, TopicId};
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::ports::{
    Caller, CommittedExplicitSend, DispatchPort, EventSink, ExplicitSendObserver,
};
use nexus_contracts::DeliveryTiming;
use nexus_store::repos::{DeliveryObligations, Messages, NewDeliveryObligation};
use nexus_store::Store;

use crate::router::Recipient;
use crate::sql_batch::BROADCAST_INGRESS_SQL;

/// The durable scope-specific fields of a single send, resolved from the `to` contract.
pub(crate) struct WriteSpec<'a> {
    pub scope: Scope,
    pub thread: Option<ThreadId>,
    pub topic: Option<TopicId>,
    /// DM display recipient. Normal runtime DMs derive this from the resolved recipient; local
    /// operator DMs have no runtime recipient, so they set it explicitly for read views.
    pub dm_name: Option<String>,
    /// Durable DM recipient identity id for human-owner / local-operator DMs that carry no runtime
    /// recipients.
    pub dm_agent_id: Option<AgentId>,
    /// Thread NAME (for the in-band provenance tag); `None` for DMs/topics.
    pub thread_name: Option<String>,
    /// Topic name (for provenance); `None` otherwise.
    pub topic_name: Option<String>,
    /// The CONVERSATION's project, when it differs from the caller's. Thread posts must stamp
    /// the thread's project on the durable row: recipients drain project-scoped, so a row
    /// stamped with a cross-project CALLER's project is undeliverable by construction and ages
    /// to DLQ (operator WS posts into a load-project thread).
    pub project: Option<String>,
    /// Optional immutable thread identity fence verified inside the broadcast write transaction.
    pub expected_thread_id: Option<String>,
    pub recipients: &'a [Recipient],
}

/// Write the canonical message row plus every recipient's `in_flight` row in one transaction,
/// then ring each recipient's bell. Returns the new message id and the number of recipients
/// actually delivered to.
///
/// The fan-out spine is shared by DM, thread, and topic: a sender is **never** delivered its own
/// message (the durable `messages` row still records it as the sender). The caller's own session is
/// filtered out of the recipient set here — one rule, every scope — so a DM, a thread post, and a
/// publish all behave identically (a DM already names only the other party, so this is a no-op there;
/// a thread/topic drops the sender if it is a member/subscriber).
///
/// Atomicity (§11): the `messages` row and all `in_flight` rows release together — a crash or error
/// mid-write leaves either nothing or the whole broadcast, never a partial set. The write goes
/// through [`Store::begin_write_txn`] — a real `BEGIN IMMEDIATE` serialized on the process-wide
/// write lock (no caller opens an outer transaction; the sole caller is `service.rs`). The bell
/// ring (`enqueue`) runs after commit; because the `in_flight` row already exists,
/// `DispatchPort::enqueue`'s `INSERT OR IGNORE` is a no-op and only the bell fires.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn broadcast_messages(
    store: &Arc<Store>,
    realtime: &Arc<dyn DispatchPort>,
    events: Option<&Arc<dyn EventSink>>,
    caller: &Caller,
    pull_consumers: &[String],
    spec: WriteSpec<'_>,
    summary: Option<String>,
    body: String,
    metadata: Option<serde_json::Map<String, serde_json::Value>>,
    auto_reply: bool,
    mention: Vec<String>,
    delivery_timing: DeliveryTiming,
    created_at: i64,
    idempotency_key: Option<&str>,
    sender_kind: Kind,
    sender_via: Option<String>,
    sender_node: Option<String>,
    from_agent_id: Option<AgentId>,
    explicit_send_commit: Option<(Arc<dyn ExplicitSendObserver>, CommittedExplicitSend)>,
) -> Result<(MessageId, u32), NexusError> {
    let message_id = new_message_id();
    let provenance = Provenance {
        from: caller.name.clone(),
        kind: sender_kind,
        locality: caller.locality,
        access: caller.access.clone(),
        via: sender_via,
        node: sender_node,
        thread: spec.thread_name.clone(),
        topic: spec.topic_name.clone(),
        stamp: None,
    };
    let mut effective_metadata = metadata;
    if auto_reply {
        let map = effective_metadata.get_or_insert_with(serde_json::Map::new);
        map.insert(
            nexus_store::repos::MESSAGE_AUTO_REPLY_METADATA_KEY.to_string(),
            serde_json::Value::Bool(true),
        );
    }
    crate::agent::normalize_admission(effective_metadata.as_mut())
        .map_err(|error| NexusError::Invalid(error.message))?;
    let bus_envelope = crate::agent::envelope(effective_metadata.as_ref()).cloned();
    let metadata_json = effective_metadata
        .map(|value| serde_json::to_string(&value))
        .transpose()
        .map_err(|error| NexusError::Store(error.to_string()))?;
    let relay = nexus_store::repos::message_metadata_relay(metadata_json.as_deref());
    let msg = Message {
        id: message_id.clone(),
        project: ProjectId(
            spec.project
                .clone()
                .unwrap_or_else(|| caller.project.clone()),
        ),
        from: caller.name.clone(),
        scope: spec.scope,
        thread: spec.thread.clone(),
        topic: spec.topic.clone(),
        body,
        summary,
        provenance,
        created_at,
        auto_reply,
        relay,
    };

    // ---- Single atomic unit: messages row + all in_flight rows (broadcast atomicity, §11). ----
    let provenance_json =
        serde_json::to_string(&msg.provenance).map_err(|e| NexusError::Store(e.to_string()))?;
    let mention_json = (!mention.is_empty())
        .then(|| serde_json::to_string(&mention))
        .transpose()
        .map_err(|error| NexusError::Store(error.to_string()))?;
    // `messages.to_name` is the display target used by UI/read models: DM rows carry the recipient
    // name when known; thread/topic rows carry the named conversation.
    let to_agent_id = match msg.scope {
        Scope::Dm if spec.recipients.len() == 1 => spec
            .recipients
            .first()
            .and_then(|r| r.agent_id.as_ref().map(|id| id.0.clone())),
        Scope::Dm => spec.dm_agent_id.as_ref().map(|id| id.0.clone()),
        Scope::Thread | Scope::Topic => None,
    };
    let to_name = match msg.scope {
        Scope::Thread => msg.provenance.thread.clone(),
        Scope::Topic => msg.provenance.topic.clone(),
        Scope::Dm => spec
            .dm_name
            .clone()
            .or_else(|| spec.recipients.first().and_then(|r| r.name.clone())),
    };
    // `to_name` is optional display metadata. ID-addressed messages to unnamed agents must not
    // substitute the sender as the recipient; developer-event topic labels can use the stable id
    // without changing the canonical message row.
    let to_display = to_name
        .as_deref()
        .or(to_agent_id.as_deref())
        .unwrap_or("unnamed");
    // A sender is never delivered its own message — drop the caller's session from the recipient set
    // (one rule, shared by DM/thread/topic). This is what `Ack.fanout` counts.
    let delivered: Vec<&Recipient> = spec
        .recipients
        .iter()
        .filter(|r| {
            r.session != caller.session
                && match (&r.agent_id, &caller.agent_id) {
                    (Some(a), Some(c)) => a != c,
                    _ => true,
                }
        })
        .collect();

    // Persist the minimum restart capsule before exposing acceptance. This is intentionally
    // separate from the boot-scoped rich message row: after a daemon restart only this payload,
    // stable recipient and idempotency identity are needed to resume unsettled delivery.
    let continuity_payload = if store.has_split_authority() {
        let mut capsule = serde_json::json!({
            "message": msg,
            "deliveryTiming": delivery_timing,
            "producer": crate::agent::producer(caller),
        });
        if let Some(envelope) = bus_envelope {
            if let Some(key) = idempotency_key.filter(|k| k.starts_with("bus:")) {
                // Transport-owned fields, never copied from client metadata. Persist the
                // replay witness in the same transaction as the admission, not on wake.
                capsule["admission"] = serde_json::json!({
                    "owner": crate::agent::receipt_owner(caller), "key": key, "at": created_at,
                });
            }
            capsule["busEnvelope"] = envelope;
        }
        Some(
            serde_json::to_string(&capsule)
                .map_err(|error| NexusError::Store(error.to_string()))?,
        )
    } else {
        None
    };
    let obligations = store
        .has_split_authority()
        .then(|| DeliveryObligations::new(store));
    let mut inserted_obligations: Vec<String> = Vec::new();
    let mut archived_recipients: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    let mut offline_recipients: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    let mut bound_sessions: std::collections::HashMap<String, nexus_contracts::SessionId> =
        std::collections::HashMap::new();
    let bindings = nexus_store::repos::SessionBindings::new(store);
    for recipient in &delivered {
        if let Some(agent_id) = recipient.agent_id.as_ref() {
            if let Some(b) = bindings.get(&agent_id.0).await? {
                match b.status {
                    nexus_store::repos::SessionBindingStatus::Archived => {
                        archived_recipients.insert(agent_id.0.clone());
                    }
                    nexus_store::repos::SessionBindingStatus::Offline => {
                        offline_recipients.insert(agent_id.0.clone());
                    }
                    nexus_store::repos::SessionBindingStatus::Active => {
                        if let Some(sid) = b.active_session_id {
                            bound_sessions.insert(agent_id.0.clone(), nexus_contracts::SessionId(sid));
                        }
                    }
                }
            }
        }
    }
    if let (Some(obligations), Some(continuity_payload)) = (&obligations, continuity_payload) {
        let mut batch = Vec::with_capacity(delivered.len() + pull_consumers.len());
        let mut archived_batch = Vec::new();
        for recipient in &delivered {
            let recipient_agent_id = recipient
                .agent_id
                .as_ref()
                .map(|id| id.0.clone())
                .unwrap_or_else(|| recipient.session.0.clone());
            // T-1333 Seam 2: durable agents bind at delivery time (mark_injecting), never at send time.
            // Legacy session-only rows without an agent_id retain their direct session id.
            let recipient_runtime_id = if recipient.agent_id.is_some() {
                None
            } else {
                Some(recipient.session.0.clone())
            };
            let obligation = NewDeliveryObligation {
                message_id: msg.id.0.clone(),
                dedupe_key: format!("delivery:{}:{recipient_agent_id}", msg.id.0),
                recipient_agent_id: recipient_agent_id.clone(),
                recipient_runtime_id,
                payload_json: continuity_payload.clone(),
                attempt: 0,
                state: "pending".into(),
                created_at,
            };
            if archived_recipients.contains(&recipient_agent_id) {
                archived_batch.push(obligation);
            } else {
                batch.push(obligation);
            }
        }
        if !archived_batch.is_empty() {
            obligations.insert_batch(&archived_batch).await?;
            for ob in &archived_batch {
                let _ = obligations
                    .dead_letter_for_archived_agent(&ob.recipient_agent_id, created_at)
                    .await?;
            }
        }
        if !pull_consumers.is_empty() {
            // A legacy publish has a text body. Convert it at the producer boundary;
            // the durable bus treats the envelope as opaque from here on. The
            // allocation trigger applies each consumer's own default TTL.
            let payload =
                serde_json::json!({"producer":crate::agent::producer(caller),"busEnvelope":{
                    "id": msg.id.0, "messageId": msg.id.0, "origin": msg.from,
                    "channel": spec.topic_name, "acceptedAt": created_at,
                    "contentType": "text/plain; charset=utf-8",
                    "payload": STANDARD.encode(msg.body.as_bytes()),
                }})
                .to_string();
            batch.extend(pull_consumers.iter().map(|id| NewDeliveryObligation {
                message_id: msg.id.0.clone(),
                recipient_agent_id: id.clone(),
                recipient_runtime_id: None,
                payload_json: payload.clone(),
                dedupe_key: format!("delivery:{}:{id}", msg.id.0),
                attempt: 0,
                state: "queued".into(),
                created_at,
            }));
        }
        obligations.insert_batch(&batch).await?;
        inserted_obligations.extend(batch.into_iter().map(|o| o.recipient_agent_id));
    }

    // libsql's public transactional-batch API is string-only. The schema-owned write-only view
    // expands these two internal JSON arrays in one INSTEAD OF trigger, so message + FTS + every
    // in_flight row + developer events remain one request/implicit transaction while the 64 KiB
    // class body is bound exactly once and no caller-controlled value is interpolated into SQL.
    let recipients_json = serde_json::to_string(
        &delivered
            .iter()
            .filter(|recipient| {
                recipient
                    .agent_id
                    .as_ref()
                    .is_none_or(|id| !archived_recipients.contains(&id.0))
            })
            .map(|recipient| {
                let target_session = recipient
                    .agent_id
                    .as_ref()
                    .and_then(|id| bound_sessions.get(&id.0))
                    .map(|s| s.0.as_str())
                    .unwrap_or(recipient.session.0.as_str());
                serde_json::json!({
                    "inFlightId": new_message_id().0,
                    "session": target_session,
                    "agentId": recipient.agent_id.as_ref().map(|id| id.0.clone()),
                })
            })
            .collect::<Vec<_>>(),
    )
    .map_err(|error| NexusError::Store(error.to_string()))?;
    let events_json = serde_json::to_string(&developer_message_events(
        caller,
        msg.scope,
        to_display,
        msg.provenance.thread.as_deref(),
        spec.recipients,
        &delivered,
    ))
    .map_err(|error| NexusError::Store(error.to_string()))?;
    let write_result: Result<(), NexusError> = if let Some(expected_thread_id) =
        spec.expected_thread_id.as_deref()
    {
        let expected_name = msg.provenance.thread.clone().unwrap_or_default();
        let tx = store.begin_write_txn("broadcast_checked").await?;
        let outcome: Result<(), NexusError> = async {
            let mut rows = tx
                .query(
                    "SELECT thread_id FROM threads \
                     WHERE thread_id = ?1 AND name = ?2 AND archived_at IS NULL",
                    params![expected_thread_id.to_string(), expected_name.clone()],
                )
                .await?;
            let matched = rows
                .next()
                .await
                .map_err(|error| NexusError::Store(error.to_string()))?
                .is_some();
            drop(rows);
            if !matched {
                return Err(NexusError::Conflict(format!(
                    "thread:{expected_name} expectedThreadId mismatch"
                )));
            }
            tx.execute(
                BROADCAST_INGRESS_SQL,
                params![
                    msg.id.0.clone(),
                    msg.from.clone(),
                    scope_token(msg.scope),
                    to_name.clone(),
                    msg.thread.as_ref().map(|thread| thread.0.clone()),
                    msg.topic.as_ref().map(|topic| topic.0.clone()),
                    msg.summary.clone(),
                    msg.body.clone(),
                    provenance_json,
                    msg.project.0.clone(),
                    msg.created_at,
                    from_agent_id
                        .as_ref()
                        .or(caller.agent_id.as_ref())
                        .map(|id| id.0.clone()),
                    to_agent_id,
                    caller.session.0.clone(),
                    idempotency_key.map(str::to_string),
                    metadata_json,
                    mention_json,
                    delivery_timing.as_str(),
                    recipients_json,
                    events_json,
                ],
            )
            .await?;
            Ok(())
        }
        .await;
        match outcome {
            Ok(()) => {
                let store_clone = Arc::clone(store);
                let msg_id_for_cleanup = msg.id.0.clone();
                let cleanup_obligations = inserted_obligations.clone();
                // Commit + synchronous explicit-send observer notification execute in one
                // non-cancellable task with zero `.await` points between SQLite commit and
                // observer invocation so post-commit cancellation cannot drop the witness.
                tokio::spawn(async move {
                    let res = tx.commit().await;
                    if res.is_ok() {
                        store_clone.events().developer_event_appended().signal();
                        if let Some((observer, committed)) = explicit_send_commit {
                            observer.on_explicit_send(&committed);
                        }
                    } else if store_clone.has_split_authority() && !cleanup_obligations.is_empty() {
                        let obligations = DeliveryObligations::new(&store_clone);
                        for agent_id in &cleanup_obligations {
                            let _ = obligations
                                .abort_admission(&msg_id_for_cleanup, agent_id)
                                .await;
                        }
                    }
                    res
                })
                .await
                .map_err(|error| {
                    NexusError::Internal(format!("broadcast commit task failed: {error}"))
                })?
            }
            Err(err) => {
                let _ = tx.rollback(&err).await;
                if let Some(obligations) = &obligations {
                    for agent_id in &inserted_obligations {
                        let _ = obligations.abort_admission(&msg.id.0, agent_id).await;
                    }
                }
                Err(err)
            }
        }
    } else {
        let store_clone = Arc::clone(store);
        let msg_id_param = msg.id.0.clone();
        let msg_id_for_cleanup = msg.id.0.clone();
        let from_param = msg.from.clone();
        let scope_param = scope_token(msg.scope);
        let to_name_param = to_name.clone();
        let thread_param = msg.thread.as_ref().map(|thread| thread.0.clone());
        let topic_param = msg.topic.as_ref().map(|topic| topic.0.clone());
        let summary_param = msg.summary.clone();
        let body_param = msg.body.clone();
        let project_param = msg.project.0.clone();
        let created_at_param = msg.created_at;
        let from_agent_param = from_agent_id
            .as_ref()
            .or(caller.agent_id.as_ref())
            .map(|id| id.0.clone());
        let sender_session_param = caller.session.0.clone();
        let idempotency_param = idempotency_key.map(str::to_string);
        let delivery_timing_param = delivery_timing.as_str();
        let cleanup_obligations = inserted_obligations.clone();
        tokio::spawn(async move {
            let res = store_clone
                .execute_parameterized_write(
                    "broadcast",
                    BROADCAST_INGRESS_SQL,
                    params![
                        msg_id_param,
                        from_param,
                        scope_param,
                        to_name_param,
                        thread_param,
                        topic_param,
                        summary_param,
                        body_param,
                        provenance_json,
                        project_param,
                        created_at_param,
                        from_agent_param,
                        to_agent_id,
                        sender_session_param,
                        idempotency_param,
                        metadata_json,
                        mention_json,
                        delivery_timing_param,
                        recipients_json,
                        events_json,
                    ],
                )
                .await;
            if res.is_ok() {
                store_clone.events().developer_event_appended().signal();
                if let Some((observer, committed)) = explicit_send_commit {
                    observer.on_explicit_send(&committed);
                }
            } else if store_clone.has_split_authority() && !cleanup_obligations.is_empty() {
                let obligations = DeliveryObligations::new(&store_clone);
                for agent_id in &cleanup_obligations {
                    let _ = obligations
                        .abort_admission(&msg_id_for_cleanup, agent_id)
                        .await;
                }
            }
            res.map(|_| ())
        })
        .await
        .map_err(|error| NexusError::Internal(format!("broadcast commit task failed: {error}")))?
    };
    write_result?;
    if msg.scope == Scope::Thread {
        nexus_store::repos::thread_history::flush(store).await;
    }
    if !archived_recipients.is_empty() {
        let inbox = nexus_store::repos::Inbox::new(store);
        for aid in &archived_recipients {
            let _ = inbox.mark_archived_for_agent(aid, created_at).await?;
        }
    }

    // ---- Post-release: project message.accepted BEFORE waking recipients so ----
    // ---- any immediate delivery.settled error observes bus_messages on Gateway. ----
    if let Some(events) = events {
        for effect in Messages::new(store)
            .gateway_projection_effects(&msg.id)
            .await?
        {
            events.project(effect).await;
        }
    }

    // ---- Ring each recipient's bell (durable rows and projections already emitted). ----
    let bell_results = join_all(
        delivered
            .iter()
            .filter(|recipient| {
                recipient.agent_id.as_ref().is_none_or(|id| {
                    !archived_recipients.contains(&id.0) && !offline_recipients.contains(&id.0)
                })
            })
            .map(|recipient| {
                let realtime = realtime.clone();
                let session = recipient
                    .agent_id
                    .as_ref()
                    .and_then(|id| bound_sessions.get(&id.0))
                    .cloned()
                    .unwrap_or_else(|| recipient.session.clone());
                let message = msg.id.clone();
                async move {
                    let result = realtime.enqueue(&session, &message).await;
                    (session, result)
                }
            }),
    )
    .await;
    for (session, result) in bell_results {
        if let Err(error) = result {
            tracing::warn!(
                target: "nexus_bus::broadcast",
                recipient = %session,
                message = %msg.id,
                error = %error,
                "recipient bell failed after durable broadcast; continuing"
            );
        }
    }

    Ok((message_id, (delivered.len() + pull_consumers.len()) as u32))
}

fn scope_token(s: Scope) -> &'static str {
    match s {
        Scope::Dm => "dm",
        Scope::Thread => "thread",
        Scope::Topic => "topic",
    }
}

fn developer_message_events(
    caller: &Caller,
    scope: Scope,
    to_name: &str,
    thread_name: Option<&str>,
    recipients: &[Recipient],
    delivered: &[&Recipient],
) -> Vec<serde_json::Value> {
    let mut events: BTreeMap<String, (Option<String>, Option<String>)> = BTreeMap::new();
    match scope {
        Scope::Thread => {
            if let Some(thread) = thread_name {
                events.insert(
                    format!("sys.message.thread.{thread}"),
                    (Some(thread.to_string()), None),
                );
            }
            for name in visible_thread_names(&caller.name, recipients) {
                events.insert(
                    format!("sys.inbox.{name}"),
                    (thread_name.map(str::to_string), None),
                );
            }
        }
        Scope::Dm => {
            events.insert(
                format!("sys.dm.{}", caller.name),
                (None, Some(to_name.to_string())),
            );
            events.insert(
                format!("sys.dm.{to_name}"),
                (None, Some(caller.name.clone())),
            );
            for name in visible_dm_names(&caller.name, to_name, delivered) {
                let counterparty = if name == caller.name {
                    to_name
                } else {
                    &caller.name
                };
                events.insert(
                    format!("sys.inbox.{name}"),
                    (None, Some(counterparty.to_string())),
                );
            }
        }
        Scope::Topic => {
            for recipient in delivered {
                if let Some(name) = recipient.name.as_deref() {
                    events.insert(format!("sys.inbox.{name}"), (None, None));
                }
            }
        }
    }
    events
        .into_iter()
        .map(|(topic, (thread_name, dm_name))| {
            serde_json::json!({
                "topic": topic,
                "threadName": thread_name,
                "dmName": dm_name,
            })
        })
        .collect()
}

fn visible_thread_names(caller_name: &str, recipients: &[Recipient]) -> BTreeSet<String> {
    let mut names = BTreeSet::from([caller_name.to_string()]);
    for recipient in recipients {
        if let Some(name) = recipient.name.as_deref() {
            names.insert(name.to_string());
        }
    }
    names
}

fn visible_dm_names(
    caller_name: &str,
    to_name: &str,
    delivered: &[&Recipient],
) -> BTreeSet<String> {
    let mut names = BTreeSet::from([caller_name.to_string(), to_name.to_string()]);
    for recipient in delivered {
        if let Some(name) = recipient.name.as_deref() {
            names.insert(name.to_string());
        }
    }
    names
}
