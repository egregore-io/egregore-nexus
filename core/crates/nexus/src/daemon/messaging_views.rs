//! Direct Core messaging views & live-event helpers for Gateway-free local UI clients
//! (`channels.list`, `thread.history`, `dm.history`, `dm.recency`, `messages.read`,
//! `messages.search`, `thread.metadata.get`, and `unread.seen`).
//!
//! All reads come directly from `nexus.db` and `transport.db` (zero new store) and enforce
//! the same caller access boundary as [`crate::daemon::session_views`]:
//! - `Tier::Admin` (local operator) may read all channels, DMs, and search scopes.
//! - Non-admin callers may read only threads where they hold an active membership
//!   (`routing_thread_members.left_at IS NULL`) and DMs where they are a participant.
//! - Unread updates flow as pushed `live.unread` / `live.message` / `live.thread` events on
//!   [`crate::daemon::core_events::CoreEventHub`] rather than polling.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use nexus_common::now;
use nexus_contracts::enums::Scope;
use nexus_contracts::ids::{MessageId, ThreadId};
use nexus_contracts::metadata::{MetadataEntityKind, MetadataGetRequest};
use nexus_contracts::{codes, Caller, RpcError, Tier};
use nexus_store::repos::agents::Agents;
use nexus_store::repos::inbox::Inbox;
use nexus_store::repos::messages::{LocalMessagePageQuery, LocalMessageRow, Messages};
use nexus_store::repos::routing_threads::{RoutingThreadMemberRow, RoutingThreadRow, RoutingThreads};
use nexus_store::repos::threads::Threads;
use nexus_store::repos::topics::Topics;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::daemon::core_events::CoreEventHub;
use crate::daemon::AppState;

const DEFAULT_PAGE_LIMIT: usize = 50;
const MAX_PAGE_LIMIT: usize = 200;
const MAX_SEARCH_SNIPPET_CHARS: usize = 160;
const MAX_CURSOR_LEN: usize = 2048;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MessageCursor {
    v: u8,
    at: i64,
    id: String,
}

fn encode_cursor(created_at: i64, message_id: &str) -> String {
    let raw = serde_json::to_vec(&MessageCursor {
        v: 1,
        at: created_at,
        id: message_id.to_string(),
    })
    .unwrap_or_default();
    URL_SAFE_NO_PAD.encode(raw)
}

fn decode_cursor(raw: &str) -> Option<(i64, Option<String>)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_CURSOR_LEN {
        return None;
    }
    if trimmed == "origin" {
        return Some((0, Some(String::new())));
    }
    let bytes = URL_SAFE_NO_PAD.decode(trimmed.as_bytes()).ok()?;
    let parsed: MessageCursor = serde_json::from_slice(&bytes).ok()?;
    if parsed.v != 1 || parsed.id.len() > 512 {
        return None;
    }
    let id = if parsed.id.is_empty() {
        None
    } else {
        Some(parsed.id)
    };
    Some((parsed.at, id))
}

fn is_admin(caller: &Caller) -> bool {
    caller.tier == Tier::Admin
}

fn caller_matches_member(caller: &Caller, member: &RoutingThreadMemberRow) -> bool {
    if let Some(ref caller_aid) = caller.agent_id {
        if let Some(ref member_aid) = member.agent_id {
            return member_aid == &caller_aid.0;
        }
        return member.session_name == caller.name;
    }
    member.session_name == caller.name
}

async fn require_thread_access(
    state: &AppState,
    caller: &Caller,
    thread_id: &ThreadId,
    method: &str,
) -> Result<Vec<RoutingThreadMemberRow>, RpcError> {
    let members = RoutingThreads::new(&state.store)
        .members(thread_id)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to load thread members: {e}"),
            data: None,
        })?;
    if is_admin(caller) || members.iter().any(|m| caller_matches_member(caller, m)) {
        return Ok(members);
    }
    Err(RpcError {
        code: codes::FORBIDDEN,
        message: format!("{method} denied: caller is not a member of thread"),
        data: None,
    })
}

struct ActorAliasMap {
    id_to_name: HashMap<String, String>,
    active_name_to_ids: HashMap<String, Vec<String>>,
    all_name_to_ids: HashMap<String, Vec<String>>,
}

#[derive(Debug, Clone)]
struct ResolvedActor {
    label: String,
    proven_agent_id: Option<String>,
    legacy_names: Vec<String>,
}

async fn build_actor_aliases(state: &AppState, project: Option<&str>) -> ActorAliasMap {
    let mut id_to_name: HashMap<String, String> = HashMap::new();
    let mut active_name_to_ids: HashMap<String, Vec<String>> = HashMap::new();
    let mut all_name_to_ids: HashMap<String, Vec<String>> = HashMap::new();
    if let Ok(agents) = Agents::new(&state.store).list(None, true).await {
        for agent in agents {
            let in_project = project.is_none_or(|p| agent.project == p);
            if let Some(name) = agent.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                id_to_name.insert(agent.agent_id.clone(), name.to_string());
                if in_project {
                    all_name_to_ids
                        .entry(name.to_string())
                        .or_default()
                        .push(agent.agent_id.clone());
                    if agent.disabled_at.is_none() {
                        active_name_to_ids
                            .entry(name.to_string())
                            .or_default()
                            .push(agent.agent_id.clone());
                    }
                }
            }
        }
    }
    ActorAliasMap {
        id_to_name,
        active_name_to_ids,
        all_name_to_ids,
    }
}

fn resolve_actor(raw: &str, explicit_agent_id: bool, aliases: &ActorAliasMap) -> ResolvedActor {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return ResolvedActor {
            label: String::new(),
            proven_agent_id: None,
            legacy_names: Vec::new(),
        };
    }
    if explicit_agent_id
        || aliases.id_to_name.contains_key(trimmed)
        || trimmed.starts_with("a_")
    {
        let display_name = aliases.id_to_name.get(trimmed).cloned();
        let mut legacy_names = Vec::new();
        if let Some(ref name) = display_name {
            let reused = aliases
                .all_name_to_ids
                .get(name)
                .is_some_and(|ids| ids.len() > 1);
            if !reused {
                legacy_names.push(name.clone());
            }
        }
        return ResolvedActor {
            label: display_name.unwrap_or_else(|| trimmed.to_string()),
            proven_agent_id: Some(trimmed.to_string()),
            legacy_names,
        };
    }

    let active_ids = aliases.active_name_to_ids.get(trimmed);
    let all_ids = aliases.all_name_to_ids.get(trimmed);
    let proven_agent_id = match active_ids.map(Vec::as_slice) {
        Some([only]) => Some(only.clone()),
        _ => match all_ids.map(Vec::as_slice) {
            Some([only]) => Some(only.clone()),
            _ => None,
        },
    };
    let reused = all_ids.is_some_and(|ids| ids.len() > 1);
    let legacy_names = if proven_agent_id.is_some() && reused {
        Vec::new()
    } else {
        vec![trimmed.to_string()]
    };
    ResolvedActor {
        label: trimmed.to_string(),
        proven_agent_id,
        legacy_names,
    }
}

fn actor_matches_side(
    actor: &ResolvedActor,
    side_name: Option<&str>,
    side_agent_id: Option<&str>,
) -> bool {
    let side_aid = side_agent_id.map(str::trim).filter(|s| !s.is_empty());
    if let Some(ref proven) = actor.proven_agent_id {
        if let Some(row_aid) = side_aid {
            return row_aid == proven;
        }
        return side_name
            .map(str::trim)
            .is_some_and(|n| actor.legacy_names.iter().any(|k| k == n));
    }
    side_name
        .map(str::trim)
        .is_some_and(|n| actor.legacy_names.iter().any(|k| k == n))
        || side_aid.is_some_and(|id| actor.legacy_names.iter().any(|k| k == id))
}

fn resolve_viewer(
    caller: &Caller,
    requested_me: Option<&str>,
    aliases: &ActorAliasMap,
    method: &str,
) -> Result<ResolvedActor, RpcError> {
    let caller_actor = match caller.agent_id.as_ref() {
        Some(aid) => {
            let mut resolved = resolve_actor(&aid.0, true, aliases);
            if resolved.legacy_names.is_empty()
                && !caller.name.trim().is_empty()
                && aliases
                    .all_name_to_ids
                    .get(caller.name.trim())
                    .is_none_or(|ids| ids.len() <= 1)
            {
                resolved.legacy_names.push(caller.name.trim().to_string());
            }
            resolved
        }
        None => resolve_actor(&caller.name, false, aliases),
    };

    if let Some(me_raw) = requested_me.map(str::trim).filter(|s| !s.is_empty()) {
        let me_actor = resolve_actor(me_raw, false, aliases);
        let matches_caller = match (
            caller_actor.proven_agent_id.as_deref(),
            me_actor.proven_agent_id.as_deref(),
        ) {
            (Some(c_id), Some(m_id)) => c_id == m_id,
            (Some(c_id), None) => me_raw == c_id,
            (None, Some(_)) => false,
            (None, None) => me_raw == caller.name,
        };
        if !is_admin(caller) && !matches_caller {
            return Err(RpcError {
                code: codes::FORBIDDEN,
                message: format!("{method} denied: caller may not read another participant's DMs"),
                data: None,
            });
        }
        return Ok(me_actor);
    }

    Ok(caller_actor)
}

fn live_position_json(state: &AppState) -> (String, Value) {
    let (boot_id, live_seq) = state.core_events.current_live_position();
    let pos = json!({
        "bootId": boot_id,
        "liveSeq": live_seq,
    });
    (boot_id, pos)
}

fn merge_dedup_rows(
    durable_rows: Vec<LocalMessageRow>,
    transport_rows: Vec<LocalMessageRow>,
    ascending: bool,
    limit: usize,
) -> (Vec<LocalMessageRow>, bool) {
    let mut seen: HashSet<String> =
        HashSet::with_capacity(durable_rows.len() + transport_rows.len());
    let mut merged: Vec<LocalMessageRow> =
        Vec::with_capacity(durable_rows.len() + transport_rows.len());
    for row in durable_rows.into_iter().chain(transport_rows.into_iter()) {
        if seen.insert(row.message_id.clone()) {
            merged.push(row);
        }
    }
    if ascending {
        merged.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.message_id.cmp(&b.message_id))
        });
    } else {
        merged.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.message_id.cmp(&a.message_id))
        });
    }
    let has_more = merged.len() > limit;
    if has_more {
        merged.truncate(limit);
    }
    (merged, has_more)
}

fn format_history_row(row: &LocalMessageRow, viewer: &ResolvedActor) -> Value {
    let meta: Value = serde_json::from_str(&row.metadata_json).unwrap_or_else(|_| json!({}));
    let prov: Value = serde_json::from_str(&row.provenance_json).unwrap_or_else(|_| json!({}));
    let from = row
        .from_name
        .clone()
        .or_else(|| prov.get("from").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_default();
    let from_self = actor_matches_side(viewer, Some(&from), row.from_agent_id.as_deref());
    let from_kind = prov
        .get("kind")
        .and_then(Value::as_str)
        .map(str::to_string);
    let auto_reply = meta
        .get("_nexus")
        .and_then(|n| n.get("autoReply"))
        .and_then(Value::as_bool)
        .or_else(|| meta.get("autoReply").and_then(Value::as_bool))
        .unwrap_or(false);
    let client_message_id = if from_self {
        meta.get("clientMessageId")
            .or_else(|| meta.get("client_message_id"))
            .and_then(Value::as_str)
            .map(str::to_string)
    } else {
        None
    };

    let mut obj = Map::new();
    obj.insert("messageId".into(), Value::String(row.message_id.clone()));
    if let Some(cmid) = client_message_id {
        obj.insert("clientMessageId".into(), Value::String(cmid));
    }
    obj.insert("from".into(), Value::String(from));
    if let Some(ref faid) = row.from_agent_id {
        obj.insert("fromAgentId".into(), Value::String(faid.clone()));
    }
    obj.insert("fromSelf".into(), Value::Bool(from_self));
    if let Some(fk) = from_kind {
        obj.insert("fromKind".into(), Value::String(fk));
    }
    obj.insert("when".into(), json!(row.created_at));
    if let Some(ref s) = row.summary {
        obj.insert("summary".into(), Value::String(s.clone()));
    }
    obj.insert("body".into(), Value::String(row.body.clone()));
    if auto_reply {
        obj.insert("autoReply".into(), Value::Bool(true));
    }
    if meta.as_object().is_some_and(|m| !m.is_empty()) {
        obj.insert("metadata".into(), meta);
    }
    obj.insert(
        "cursor".into(),
        json!({
            "createdAt": row.created_at,
            "rowid": 0,
            "opaque": encode_cursor(row.created_at, &row.message_id),
        }),
    );
    Value::Object(obj)
}

async fn load_thread_head(
    state: &AppState,
    thread_id: &str,
) -> (Option<i64>, Option<String>) {
    let q = LocalMessagePageQuery {
        kind: Some("thread".to_string()),
        thread_id: Some(thread_id.to_string()),
        ascending: false,
        limit: 1,
        ..Default::default()
    };
    let repo = Messages::new(&state.store);
    let durable = repo.page_durable_thread_messages(&q).await.unwrap_or_default();
    let transport = repo.page_local_messages(&q).await.unwrap_or_default();
    let (merged, _) = merge_dedup_rows(durable, transport, false, 1);
    match merged.first() {
        Some(row) => (Some(row.created_at), Some(row.message_id.clone())),
        None => (None, None),
    }
}

async fn load_all_threads(
    state: &AppState,
    include_archived: bool,
    project: Option<&str>,
) -> Result<Vec<RoutingThreadRow>, RpcError> {
    if state.store.has_split_authority() {
        let _ = Threads::new(&state.store).sync_pending_split_threads().await;
    }
    let sql = if include_archived {
        "SELECT thread_id, name, project, created_by, created_at, archived_at
         FROM routing_threads ORDER BY created_at, thread_id"
    } else {
        "SELECT thread_id, name, project, created_by, created_at, archived_at
         FROM routing_threads WHERE archived_at IS NULL ORDER BY created_at, thread_id"
    };
    let mut rows = state
        .store
        .identity_conn()
        .query(sql, ())
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to query threads: {e}"),
            data: None,
        })?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(|e| RpcError {
        code: codes::INTERNAL_ERROR,
        message: format!("failed to scan threads: {e}"),
        data: None,
    })? {
        let thread_id: String = row.get(0).unwrap_or_default();
        let name: String = row.get(1).unwrap_or_default();
        let row_project: String = row.get(2).unwrap_or_default();
        let created_by: Option<String> = row.get(3).ok();
        let created_at: i64 = row.get(4).unwrap_or(0);
        let archived_at: Option<i64> = row.get(5).ok();
        if let Some(p) = project {
            if !p.is_empty() && row_project != p {
                continue;
            }
        }
        out.push(RoutingThreadRow {
            thread_id: ThreadId(thread_id),
            name,
            project: row_project,
            created_by,
            created_at,
            archived_at,
        });
    }
    Ok(out)
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChannelsListRequest {
    #[serde(default)]
    include_archived: bool,
    #[serde(default)]
    project: Option<String>,
}

/// `channels.list`: return active channels/threads (with members, latest message head, and
/// metadata) plus topics from `nexus.db` and `transport.db`.
pub async fn handle_channels_list(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: ChannelsListRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid channels.list params: {e}"),
            data: None,
        })?,
        _ => ChannelsListRequest::default(),
    };
    let (boot_id, live_pos) = live_position_json(state);
    let project_filter = req
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let raw_threads = load_all_threads(state, req.include_archived, project_filter).await?;
    let rt_repo = RoutingThreads::new(&state.store);
    let mut threads_out = Vec::with_capacity(raw_threads.len());
    for th in raw_threads {
        let members = rt_repo.members(&th.thread_id).await.unwrap_or_default();
        if !is_admin(caller) && !members.iter().any(|m| caller_matches_member(caller, m)) {
            continue;
        }
        let member_names: Vec<String> = members.iter().map(|m| m.session_name.clone()).collect();
        let (last_at, last_message_id) = load_thread_head(state, &th.thread_id.0).await;
        let meta_resp = state
            .get_entity_metadata(
                caller,
                MetadataGetRequest {
                    entity: MetadataEntityKind::Thread,
                    id: th.thread_id.0.clone(),
                    id_kind: Some("id".to_string()),
                },
            )
            .await
            .ok();
        let metadata = meta_resp
            .as_ref()
            .map(|r| r.metadata.clone())
            .filter(|v| v.is_object())
            .unwrap_or_else(|| json!({}));
        let topic = metadata
            .get("topic")
            .and_then(Value::as_str)
            .map(str::to_string);
        let description = metadata
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string);

        threads_out.push(json!({
            "threadId": th.thread_id.0,
            "name": th.name,
            "project": th.project,
            "topic": topic,
            "description": description,
            "members": member_names,
            "lastAt": last_at,
            "lastMessageId": last_message_id,
            "archivedAt": th.archived_at,
            "metadata": metadata,
        }));
    }

    let topics_repo = Topics::new(&state.store);
    let topic_names = match project_filter {
        Some(p) => topics_repo.list(p).await.unwrap_or_default(),
        None => topics_repo.list_all().await.unwrap_or_default(),
    };
    let mut topics_out = Vec::with_capacity(topic_names.len());
    for topic in topic_names {
        let count = topics_repo.subscriber_count(&topic).await.unwrap_or(0);
        topics_out.push(json!({
            "topic": topic,
            "subscribers": count,
        }));
    }

    Ok(json!({
        "daemonBootId": boot_id,
        "livePosition": live_pos,
        "threads": threads_out,
        "topics": topics_out,
    }))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ThreadHistoryRequest {
    #[serde(alias = "name", alias = "threadId")]
    thread: String,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    before: Option<String>,
    #[serde(default)]
    after: Option<String>,
}

/// `thread.history`: keyset-paginated thread messages from `nexus.db` (`core_thread_messages`)
/// merged with any not-yet-flushed `transport.db` (`messages`) rows.
pub async fn handle_thread_history(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: ThreadHistoryRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid thread.history params: {e}"),
            data: None,
        })?,
        _ => {
            return Err(RpcError {
                code: codes::INVALID_PARAMS,
                message: "thread.history requires thread".to_string(),
                data: None,
            })
        }
    };
    let target = req.thread.trim();
    if target.is_empty() {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "thread.history requires non-empty thread".to_string(),
            data: None,
        });
    }
    if req.before.is_some() && req.after.is_some() {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "thread.history cannot specify both before and after".to_string(),
            data: None,
        });
    }

    let thread_row = RoutingThreads::new(&state.store)
        .find_by_name_or_id(target)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to look up thread: {e}"),
            data: None,
        })?
        .ok_or_else(|| RpcError {
            code: codes::NOT_FOUND,
            message: format!("thread not found: {target}"),
            data: None,
        })?;

    require_thread_access(state, caller, &thread_row.thread_id, "thread.history").await?;

    let (boot_id, live_pos) = live_position_json(state);
    let limit = req
        .limit
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        .clamp(1, MAX_PAGE_LIMIT);
    let before = match req.before.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(decode_cursor(raw).ok_or_else(|| RpcError {
            code: codes::INVALID_PARAMS,
            message: "invalid thread.history before cursor".to_string(),
            data: None,
        })?),
        None => None,
    };
    let after = match req.after.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(decode_cursor(raw).ok_or_else(|| RpcError {
            code: codes::INVALID_PARAMS,
            message: "invalid thread.history after cursor".to_string(),
            data: None,
        })?),
        None => None,
    };
    let ascending_query = after.is_some();

    let page_q = LocalMessagePageQuery {
        kind: Some("thread".to_string()),
        thread_id: Some(thread_row.thread_id.0.clone()),
        before,
        after,
        ascending: ascending_query,
        limit: limit + 1,
        ..Default::default()
    };

    let repo = Messages::new(&state.store);
    let durable = repo
        .page_durable_thread_messages(&page_q)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to query durable thread history: {e}"),
            data: None,
        })?;
    let transport = repo
        .page_local_messages(&page_q)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to query transport thread history: {e}"),
            data: None,
        })?;

    let (mut rows, has_more) = merge_dedup_rows(durable, transport, ascending_query, limit);
    if !ascending_query {
        rows.reverse();
    }

    let aliases = build_actor_aliases(state, None).await;
    let viewer = resolve_viewer(caller, None, &aliases, "thread.history")?;
    let items: Vec<Value> = rows
        .iter()
        .map(|r| format_history_row(r, &viewer))
        .collect();
    let next_before = rows
        .first()
        .map(|r| encode_cursor(r.created_at, &r.message_id));
    let next_after = rows
        .last()
        .map(|r| encode_cursor(r.created_at, &r.message_id));

    Ok(json!({
        "daemonBootId": boot_id,
        "livePosition": live_pos,
        "threadId": thread_row.thread_id.0,
        "thread": thread_row.name,
        "items": items,
        "hasMore": has_more,
        "nextBefore": next_before,
        "nextAfter": next_after,
    }))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DmHistoryRequest {
    #[serde(default, alias = "with")]
    peer: Option<String>,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    me: Option<String>,
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    before: Option<String>,
    #[serde(default)]
    after: Option<String>,
}

/// `dm.history`: keyset-paginated DM history from `nexus.db` (`core_non_thread_messages`) merged
/// with `transport.db` (`messages`).
pub async fn handle_dm_history(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: DmHistoryRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid dm.history params: {e}"),
            data: None,
        })?,
        _ => DmHistoryRequest::default(),
    };
    if req.before.is_some() && req.after.is_some() {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "dm.history cannot specify both before and after".to_string(),
            data: None,
        });
    }
    let explicit_peer_agent_id = req
        .agent_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    let peer_raw = req
        .agent_id
        .as_deref()
        .or(req.peer.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RpcError {
            code: codes::INVALID_PARAMS,
            message: "dm.history requires with, peer, or agentId".to_string(),
            data: None,
        })?;

    let project_filter = req
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let aliases = build_actor_aliases(state, project_filter).await;
    let viewer = resolve_viewer(caller, req.me.as_deref(), &aliases, "dm.history")?;
    let peer_actor = resolve_actor(peer_raw, explicit_peer_agent_id, &aliases);
    let peer_name = peer_actor.label.clone();
    let peer_agent_id = peer_actor.proven_agent_id.clone();

    let (boot_id, live_pos) = live_position_json(state);
    let limit = req
        .limit
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        .clamp(1, MAX_PAGE_LIMIT);
    let before = match req.before.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(decode_cursor(raw).ok_or_else(|| RpcError {
            code: codes::INVALID_PARAMS,
            message: "invalid dm.history before cursor".to_string(),
            data: None,
        })?),
        None => None,
    };
    let after = match req.after.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(decode_cursor(raw).ok_or_else(|| RpcError {
            code: codes::INVALID_PARAMS,
            message: "invalid dm.history after cursor".to_string(),
            data: None,
        })?),
        None => None,
    };
    let ascending_query = after.is_some();

    let page_q = LocalMessagePageQuery {
        kind: Some("dm".to_string()),
        project: project_filter.map(str::to_string),
        participant: None,
        participant_agent_id: viewer.proven_agent_id.clone(),
        participant_aliases: viewer.legacy_names.clone(),
        peer: None,
        peer_agent_id: peer_actor.proven_agent_id.clone(),
        peer_aliases: peer_actor.legacy_names.clone(),
        before,
        after,
        ascending: ascending_query,
        limit: limit + 1,
        ..Default::default()
    };

    let repo = Messages::new(&state.store);
    let durable = repo
        .page_durable_non_thread_messages(&page_q)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to query durable dm history: {e}"),
            data: None,
        })?;
    let transport = repo
        .page_local_messages(&page_q)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to query transport dm history: {e}"),
            data: None,
        })?;

    let (mut rows, has_more) = merge_dedup_rows(durable, transport, ascending_query, limit);
    if !ascending_query {
        rows.reverse();
    }

    let items: Vec<Value> = rows
        .iter()
        .map(|r| format_history_row(r, &viewer))
        .collect();
    let next_before = rows
        .first()
        .map(|r| encode_cursor(r.created_at, &r.message_id));
    let next_after = rows
        .last()
        .map(|r| encode_cursor(r.created_at, &r.message_id));

    Ok(json!({
        "daemonBootId": boot_id,
        "livePosition": live_pos,
        "peer": peer_name,
        "peerAgentId": peer_agent_id,
        "items": items,
        "hasMore": has_more,
        "nextBefore": next_before,
        "nextAfter": next_after,
    }))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DmRecencyRequest {
    #[serde(default)]
    me: Option<String>,
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

/// `dm.recency`: latest DM head per peer sorted descending by `(when, messageId)`.
pub async fn handle_dm_recency(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: DmRecencyRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid dm.recency params: {e}"),
            data: None,
        })?,
        _ => DmRecencyRequest::default(),
    };
    let project_filter = req
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let aliases = build_actor_aliases(state, project_filter).await;
    let viewer = resolve_viewer(caller, req.me.as_deref(), &aliases, "dm.recency")?;
    let (boot_id, live_pos) = live_position_json(state);
    let max_peers = req.limit.unwrap_or(100).clamp(1, MAX_PAGE_LIMIT);

    let page_q = LocalMessagePageQuery {
        kind: Some("dm".to_string()),
        project: project_filter.map(str::to_string),
        participant: None,
        participant_agent_id: viewer.proven_agent_id.clone(),
        participant_aliases: viewer.legacy_names.clone(),
        ascending: false,
        limit: 500,
        ..Default::default()
    };
    let repo = Messages::new(&state.store);
    let durable = repo
        .page_durable_non_thread_messages(&page_q)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to query durable dm recency: {e}"),
            data: None,
        })?;
    let transport = repo
        .page_local_messages(&page_q)
        .await
        .map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to query transport dm recency: {e}"),
            data: None,
        })?;

    let (rows, _) = merge_dedup_rows(durable, transport, false, 500);
    let mut seen_keys: HashSet<String> = HashSet::new();
    let mut peers: Vec<Value> = Vec::new();
    for row in rows {
        let from_me = actor_matches_side(&viewer, row.from_name.as_deref(), row.from_agent_id.as_deref());
        let (peer_name_opt, peer_aid_opt) = if from_me {
            (row.to_name.as_deref(), row.to_agent_id.as_deref())
        } else {
            (row.from_name.as_deref(), row.from_agent_id.as_deref())
        };
        let resolved_aid = peer_aid_opt
            .map(str::to_string)
            .or_else(|| {
                peer_name_opt.and_then(|n| {
                    aliases
                        .active_name_to_ids
                        .get(n)
                        .and_then(|v| (v.len() == 1).then(|| v[0].clone()))
                        .or_else(|| {
                            aliases
                                .all_name_to_ids
                                .get(n)
                                .and_then(|v| (v.len() == 1).then(|| v[0].clone()))
                        })
                })
            });
        let resolved_name = peer_name_opt
            .filter(|n| !n.trim().is_empty())
            .map(str::to_string)
            .or_else(|| {
                resolved_aid
                    .as_deref()
                    .and_then(|aid| aliases.id_to_name.get(aid).cloned())
            })
            .or_else(|| resolved_aid.clone());
        let Some(name) = resolved_name else {
            continue;
        };
        let dedup_key = resolved_aid
            .clone()
            .unwrap_or_else(|| format!("name:{name}"));
        if !seen_keys.insert(dedup_key) {
            continue;
        }
        peers.push(json!({
            "name": name,
            "agentId": resolved_aid,
            "when": row.created_at,
            "messageId": row.message_id,
            "fromMe": from_me,
        }));
        if peers.len() >= max_peers {
            break;
        }
    }

    Ok(json!({
        "daemonBootId": boot_id,
        "livePosition": live_pos,
        "peers": peers,
    }))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MessagesReadRequest {
    #[serde(alias = "messageId")]
    id: String,
}

/// `messages.read`: read a single message by ID across `core_thread_messages`,
/// `core_non_thread_messages`, and `transport.db.messages` with strict thread/DM access checks.
pub async fn handle_messages_read(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: MessagesReadRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid messages.read params: {e}"),
            data: None,
        })?,
        _ => {
            return Err(RpcError {
                code: codes::INVALID_PARAMS,
                message: "messages.read requires id".to_string(),
                data: None,
            })
        }
    };
    let mid = req.id.trim();
    if mid.is_empty() {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "messages.read requires non-empty id".to_string(),
            data: None,
        });
    }

    let q = LocalMessagePageQuery {
        message_id: Some(mid.to_string()),
        limit: 1,
        ..Default::default()
    };
    let repo = Messages::new(&state.store);
    let found = if let Some(r) = repo
        .page_durable_thread_messages(&q)
        .await
        .unwrap_or_default()
        .into_iter()
        .next()
    {
        Some(r)
    } else if let Some(r) = repo
        .page_durable_non_thread_messages(&q)
        .await
        .unwrap_or_default()
        .into_iter()
        .next()
    {
        Some(r)
    } else {
        repo.page_local_messages(&q)
            .await
            .unwrap_or_default()
            .into_iter()
            .next()
    };

    let Some(row) = found else {
        return Err(RpcError {
            code: codes::NOT_FOUND,
            message: format!("message not found: {mid}"),
            data: None,
        });
    };

    let mut thread_name: Option<String> = None;
    if row.kind == "thread" {
        if let Some(ref tid) = row.thread_id {
            require_thread_access(state, caller, &ThreadId(tid.clone()), "messages.read").await?;
            thread_name = RoutingThreads::new(&state.store)
                .find_by_id(tid)
                .await
                .ok()
                .flatten()
                .map(|t| t.name);
        } else if !is_admin(caller) {
            return Err(RpcError {
                code: codes::FORBIDDEN,
                message: "messages.read denied".to_string(),
                data: None,
            });
        }
    } else if matches!(row.kind.as_str(), "dm" | "notification") && !is_admin(caller) {
        let aliases = build_actor_aliases(state, None).await;
        let viewer = resolve_viewer(caller, None, &aliases, "messages.read")?;
        let is_participant = actor_matches_side(
            &viewer,
            row.from_name.as_deref(),
            row.from_agent_id.as_deref(),
        ) || actor_matches_side(
            &viewer,
            row.to_name.as_deref(),
            row.to_agent_id.as_deref(),
        );
        if !is_participant {
            return Err(RpcError {
                code: codes::FORBIDDEN,
                message: format!(
                    "messages.read denied: caller is not a {} participant",
                    row.kind
                ),
                data: None,
            });
        }
    } else if row.kind != "topic" && !is_admin(caller) {
        return Err(RpcError {
            code: codes::FORBIDDEN,
            message: format!("messages.read denied for message kind '{}'", row.kind),
            data: None,
        });
    }

    let meta: Value = serde_json::from_str(&row.metadata_json).unwrap_or_else(|_| json!({}));
    let prov: Value = serde_json::from_str(&row.provenance_json).unwrap_or_else(|_| json!({}));
    let from = row
        .from_name
        .clone()
        .or_else(|| prov.get("from").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_default();
    let auto_reply = meta
        .get("_nexus")
        .and_then(|n| n.get("autoReply"))
        .and_then(Value::as_bool)
        .or_else(|| meta.get("autoReply").and_then(Value::as_bool))
        .unwrap_or(false);

    Ok(json!({
        "id": row.message_id,
        "messageId": row.message_id,
        "project": row.project.unwrap_or_else(|| state.project.clone()),
        "from": from,
        "fromAgentId": row.from_agent_id,
        "scope": row.kind,
        "threadId": row.thread_id,
        "thread": thread_name.or_else(|| prov.get("thread").and_then(Value::as_str).map(str::to_string)),
        "topic": row.topic,
        "toName": row.to_name,
        "toAgentId": row.to_agent_id,
        "summary": row.summary,
        "body": row.body,
        "provenance": prov,
        "createdAt": row.created_at,
        "when": row.created_at,
        "autoReply": auto_reply,
        "metadata": meta,
    }))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MessagesSearchRequest {
    #[serde(default, alias = "q")]
    query: String,
    #[serde(default)]
    thread: Option<String>,
    #[serde(default)]
    topic: Option<String>,
    #[serde(default, alias = "peer")]
    with: Option<String>,
    #[serde(default)]
    since: Option<i64>,
    #[serde(default)]
    limit: Option<usize>,
}

fn build_snippet(summary: Option<&str>, body: &str, needle: &str) -> String {
    let combined = match summary.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => format!("{s} — {body}"),
        None => body.to_string(),
    };
    let trimmed = combined.trim();
    if trimmed.chars().count() <= MAX_SEARCH_SNIPPET_CHARS {
        return trimmed.to_string();
    }
    let lower_chars: Vec<char> = trimmed.to_lowercase().chars().collect();
    let orig_chars: Vec<char> = trimmed.chars().collect();
    let needle_chars: Vec<char> = needle.to_lowercase().chars().collect();
    let match_pos = if !needle_chars.is_empty() && needle_chars.len() <= lower_chars.len() {
        lower_chars
            .windows(needle_chars.len())
            .position(|w| w == needle_chars.as_slice())
            .unwrap_or(0)
    } else {
        0
    };
    let start = match_pos.saturating_sub(40);
    let end = (start + MAX_SEARCH_SNIPPET_CHARS).min(orig_chars.len());
    orig_chars[start..end].iter().collect()
}

/// `messages.search`: case-insensitive substring search across durable `core_thread_messages`,
/// `core_non_thread_messages`, and `transport.db.messages` with strict thread/DM visibility checks.
pub async fn handle_messages_search(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: MessagesSearchRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid messages.search params: {e}"),
            data: None,
        })?,
        _ => MessagesSearchRequest::default(),
    };
    let query = req.query.trim();
    if query.is_empty() {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "messages.search requires non-empty query".to_string(),
            data: None,
        });
    }

    let (boot_id, live_pos) = live_position_json(state);
    let limit = req
        .limit
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        .clamp(1, MAX_PAGE_LIMIT);

    let aliases = build_actor_aliases(state, None).await;
    let viewer = resolve_viewer(caller, None, &aliases, "messages.search")?;

    let rt_repo = RoutingThreads::new(&state.store);
    let mut thread_id_to_name: HashMap<String, String> = HashMap::new();
    let mut allowed_thread_ids: Option<HashSet<String>> = None;

    let explicit_thread_id: Option<String> = if let Some(th_ref) = req
        .thread
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let th = rt_repo
            .find_by_name_or_id(th_ref)
            .await
            .map_err(|e| RpcError {
                code: codes::INTERNAL_ERROR,
                message: format!("failed to resolve search thread: {e}"),
                data: None,
            })?
            .ok_or_else(|| RpcError {
                code: codes::NOT_FOUND,
                message: format!("thread not found: {th_ref}"),
                data: None,
            })?;
        require_thread_access(state, caller, &th.thread_id, "messages.search").await?;
        thread_id_to_name.insert(th.thread_id.0.clone(), th.name.clone());
        Some(th.thread_id.0)
    } else {
        let all_threads = load_all_threads(state, true, None).await?;
        let mut allowed = HashSet::new();
        for th in all_threads {
            thread_id_to_name.insert(th.thread_id.0.clone(), th.name.clone());
            if !is_admin(caller) {
                let members = rt_repo.members(&th.thread_id).await.unwrap_or_default();
                if members.iter().any(|m| caller_matches_member(caller, m)) {
                    allowed.insert(th.thread_id.0);
                }
            }
        }
        if !is_admin(caller) {
            allowed_thread_ids = Some(allowed);
        }
        None
    };

    let topic_filter = req
        .topic
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let with_filter = req
        .with
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let repo = Messages::new(&state.store);
    let mut combined_durable: Vec<LocalMessageRow> = Vec::new();
    let mut combined_transport: Vec<LocalMessageRow> = Vec::new();

    // 1. Thread messages (skip if topic or `with` DM filter is specified).
    if topic_filter.is_none() && with_filter.is_none() {
        if let Some(ref tid) = explicit_thread_id {
            let tq = LocalMessagePageQuery {
                kind: Some("thread".to_string()),
                thread_id: Some(tid.clone()),
                search: Some(query.to_string()),
                since: req.since,
                ascending: false,
                limit,
                ..Default::default()
            };
            combined_durable.extend(
                repo.page_durable_thread_messages(&tq)
                    .await
                    .unwrap_or_default(),
            );
            combined_transport.extend(repo.page_local_messages(&tq).await.unwrap_or_default());
        } else if is_admin(caller) {
            let tq = LocalMessagePageQuery {
                kind: Some("thread".to_string()),
                search: Some(query.to_string()),
                since: req.since,
                ascending: false,
                limit,
                ..Default::default()
            };
            combined_durable.extend(
                repo.page_durable_thread_messages(&tq)
                    .await
                    .unwrap_or_default(),
            );
            combined_transport.extend(repo.page_local_messages(&tq).await.unwrap_or_default());
        } else if let Some(ref allowed) = allowed_thread_ids {
            // Query each authorized thread explicitly so higher-volume unauthorized threads
            // cannot crowd out matches from a caller's own threads.
            for tid in allowed {
                let tq = LocalMessagePageQuery {
                    kind: Some("thread".to_string()),
                    thread_id: Some(tid.clone()),
                    search: Some(query.to_string()),
                    since: req.since,
                    ascending: false,
                    limit,
                    ..Default::default()
                };
                combined_durable.extend(
                    repo.page_durable_thread_messages(&tq)
                        .await
                        .unwrap_or_default(),
                );
                combined_transport.extend(repo.page_local_messages(&tq).await.unwrap_or_default());
            }
        }
    }

    // 2. Non-thread messages (DM / topic / notification) when no explicit thread filter was passed.
    if explicit_thread_id.is_none() {
        let (
            kind_filter,
            participant_agent_id,
            participant_aliases,
            peer_agent_id,
            peer_aliases,
        ) = if let Some(ref w) = with_filter {
            let peer_actor = resolve_actor(w, false, &aliases);
            (
                Some("dm".to_string()),
                viewer.proven_agent_id.clone(),
                viewer.legacy_names.clone(),
                peer_actor.proven_agent_id,
                peer_actor.legacy_names,
            )
        } else if topic_filter.is_some() {
            (
                Some("topic".to_string()),
                None,
                Vec::new(),
                None,
                Vec::new(),
            )
        } else {
            (None, None, Vec::new(), None, Vec::new())
        };

        let (vis_agent_id, vis_aliases) = if !is_admin(caller) && with_filter.is_none() {
            (viewer.proven_agent_id.clone(), viewer.legacy_names.clone())
        } else {
            (None, Vec::new())
        };

        let ntq = LocalMessagePageQuery {
            kind: kind_filter.clone(),
            topic: topic_filter,
            participant: None,
            participant_agent_id,
            participant_aliases,
            peer: None,
            peer_agent_id,
            peer_aliases,
            visibility_participant: None,
            visibility_participant_agent_id: vis_agent_id,
            visibility_participant_aliases: vis_aliases,
            search: Some(query.to_string()),
            since: req.since,
            ascending: false,
            limit,
            ..Default::default()
        };
        combined_durable.extend(
            repo.page_durable_non_thread_messages(&ntq)
                .await
                .unwrap_or_default(),
        );
        if kind_filter.is_some() {
            combined_transport.extend(repo.page_local_messages(&ntq).await.unwrap_or_default());
        } else {
            // Query each non-thread kind explicitly in transport.db so thread rows cannot fill
            // the LIMIT window and hide un-flushed DM/topic/notification hits.
            for kind_name in ["dm", "topic", "notification"] {
                let mut kind_q = ntq.clone();
                kind_q.kind = Some(kind_name.to_string());
                combined_transport.extend(
                    repo.page_local_messages(&kind_q).await.unwrap_or_default(),
                );
            }
        }
    }

    let (merged, _) = merge_dedup_rows(combined_durable, combined_transport, false, limit);
    let hits: Vec<Value> = merged
        .iter()
        .map(|row| {
            let thread_name = row
                .thread_id
                .as_deref()
                .and_then(|tid| thread_id_to_name.get(tid).cloned());
            let with_peer = if row.kind == "dm" {
                let from_me = actor_matches_side(
                    &viewer,
                    row.from_name.as_deref(),
                    row.from_agent_id.as_deref(),
                );
                if from_me {
                    row.to_name.clone().or_else(|| row.to_agent_id.clone())
                } else {
                    row.from_name.clone().or_else(|| row.from_agent_id.clone())
                }
            } else {
                None
            };
            json!({
                "messageId": row.message_id,
                "scope": row.kind,
                "threadId": row.thread_id,
                "thread": thread_name,
                "topic": row.topic,
                "with": with_peer,
                "from": row.from_name.clone().unwrap_or_default(),
                "fromAgentId": row.from_agent_id,
                "when": row.created_at,
                "snippet": build_snippet(row.summary.as_deref(), &row.body, query),
                "score": 1.0,
            })
        })
        .collect();

    Ok(json!({
        "daemonBootId": boot_id,
        "livePosition": live_pos,
        "hits": hits,
    }))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ThreadMetadataGetRequest {
    #[serde(default, alias = "thread")]
    name: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    id: Option<String>,
}

/// `thread.metadata.get`: read a thread's metadata bag with thread-membership / admin access check.
pub async fn handle_thread_metadata_get(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: ThreadMetadataGetRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid thread.metadata.get params: {e}"),
            data: None,
        })?,
        _ => ThreadMetadataGetRequest::default(),
    };
    let thread_id_sel = req
        .thread_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let name_sel = req.name.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let untyped_id_sel = req.id.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let selector_count = usize::from(thread_id_sel.is_some())
        + usize::from(name_sel.is_some())
        + usize::from(untyped_id_sel.is_some());
    if selector_count == 0 {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "thread.metadata.get requires name or threadId".to_string(),
            data: None,
        });
    }
    if selector_count > 1 {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "thread.metadata.get accepts only one thread selector (threadId, name, or id)"
                .to_string(),
            data: None,
        });
    }

    let rt_repo = RoutingThreads::new(&state.store);
    let (target_label, found) = if let Some(tid) = thread_id_sel {
        (tid, rt_repo.find_by_id(tid).await)
    } else if let Some(name) = name_sel {
        (name, rt_repo.find_by_name(name).await)
    } else {
        let raw = untyped_id_sel.unwrap();
        (raw, rt_repo.find_by_name_or_id_strict(raw).await)
    };
    let thread_row = found
        .map_err(|e| crate::error::nexus_error_to_rpc(&e))?
        .ok_or_else(|| RpcError {
            code: codes::NOT_FOUND,
            message: format!("thread not found: {target_label}"),
            data: None,
        })?;
    require_thread_access(state, caller, &thread_row.thread_id, "thread.metadata.get").await?;

    match state
        .get_entity_metadata(
            caller,
            MetadataGetRequest {
                entity: MetadataEntityKind::Thread,
                id: thread_row.thread_id.0.clone(),
                id_kind: Some("id".to_string()),
            },
        )
        .await
    {
        Ok(resp) => Ok(serde_json::to_value(resp).unwrap_or_else(|_| json!({}))),
        Err(err) if err.code == codes::NOT_FOUND => Ok(json!({
            "entity": "thread",
            "id": thread_row.thread_id.0,
            "agentId": null,
            "metadata": {},
            "revision": 0,
            "etag": null,
        })),
        Err(err) => Err(err),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct UnreadSeenRequest {
    pub scope: String,
    pub target: String,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub last_message_id: Option<String>,
    #[serde(default)]
    pub last_at: Option<i64>,
    #[serde(default)]
    pub message_ids: Vec<String>,
}

/// Operator-signed `unread.seen` handler: settles any matching pending operator `in_flight`
/// messages in `transport.db` and emits a `live.unread` (`action: "seen"`) event so every open
/// local window clears its badge immediately without polling.
pub(crate) async fn handle_unread_seen(
    state: &AppState,
    caller: &Caller,
    params: Value,
) -> Result<Value, RpcError> {
    let req: UnreadSeenRequest = serde_json::from_value(params).map_err(|e| RpcError {
        code: codes::INVALID_PARAMS,
        message: format!("invalid unread.seen params: {e}"),
        data: None,
    })?;
    let scope = req.scope.trim().to_ascii_lowercase();
    if !matches!(scope.as_str(), "thread" | "dm" | "agent" | "topic") {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: format!("unsupported unread.seen scope: {scope}"),
            data: None,
        });
    }
    let target = req.target.trim().to_string();
    if target.is_empty() || target.len() > 512 {
        return Err(RpcError {
            code: codes::INVALID_PARAMS,
            message: "unread.seen requires non-empty target".to_string(),
            data: None,
        });
    }

    let seen_at = now();
    let mut ack_ids: Vec<MessageId> = req
        .message_ids
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .take(200)
        .map(|s| MessageId(s.to_string()))
        .collect();
    if let Some(ref last_id) = req.last_message_id {
        let trimmed = last_id.trim();
        if !trimmed.is_empty() && !ack_ids.iter().any(|m| m.0 == trimmed) {
            ack_ids.push(MessageId(trimmed.to_string()));
        }
    }
    let acked = if !ack_ids.is_empty() {
        Inbox::new(&state.store)
            .mark_human_read_delivered(&caller.session.0, &ack_ids, seen_at)
            .await
            .map_err(|e| RpcError {
                code: codes::INTERNAL_ERROR,
                message: format!("failed to acknowledge read messages: {e}"),
                data: None,
            })?
    } else {
        0
    };

    let event_data = json!({
        "action": "seen",
        "scope": scope,
        "target": target,
        "threadId": req.thread_id,
        "lastMessageId": req.last_message_id,
        "lastAt": req.last_at,
        "seenAt": seen_at,
        "acked": acked,
    });
    state
        .core_events
        .publish_unread_event(&scope, &target, event_data.clone(), seen_at);

    Ok(json!({
        "ok": true,
        "scope": scope,
        "target": target,
        "seenAt": seen_at,
        "acked": acked,
    }))
}

/// Synchronous bus observer that emits `live.message` + `live.unread` (`action: "message"`)
/// strictly once per freshly committed bus message using its committed destination and timestamp.
pub(crate) struct CoreCommittedMessageObserver {
    core_events: Arc<CoreEventHub>,
}

impl CoreCommittedMessageObserver {
    pub(crate) fn new(core_events: Arc<CoreEventHub>) -> Self {
        Self { core_events }
    }
}

impl nexus_bus::CommittedMessageObserver for CoreCommittedMessageObserver {
    fn on_committed_message(&self, msg: nexus_bus::CommittedBusMessage) {
        publish_committed_bus_message_events(&self.core_events, msg);
    }

    fn on_committed_message_push_claim_failed(&self, _msg: &nexus_bus::CommittedBusMessage) {
        self.core_events.signal_message_resync_gap();
    }
}

fn publish_committed_bus_message_events(
    core_events: &CoreEventHub,
    msg: nexus_bus::CommittedBusMessage,
) {
    let scope = match msg.scope {
        Scope::Dm => "dm",
        Scope::Thread => "thread",
        Scope::Topic => "topic",
    };
    let ts = msg.created_at;
    let msg_data = json!({
        "scope": scope,
        "messageId": msg.message_id.0,
        "clientMessageId": msg.client_message_id,
        "threadId": msg.thread_id,
        "thread": msg.thread_name,
        "topic": msg.topic,
        "from": msg.from_name,
        "fromAgentId": msg.from_agent_id,
        "toName": msg.to_name,
        "toAgentId": msg.to_agent_id,
        "summary": msg.summary,
        "body": msg.body,
        "autoReply": msg.auto_reply,
        "metadata": msg.metadata,
        "createdAt": ts,
    });
    core_events.publish_message_event(
        &msg.message_id.0,
        msg.client_message_id.clone(),
        msg_data,
        ts,
    );

    let unread_target = match scope {
        "thread" => msg
            .thread_name
            .clone()
            .or_else(|| msg.thread_id.clone())
            .unwrap_or_default(),
        "dm" => {
            if msg.caller_had_agent_id || !msg.sender_is_admin {
                msg.from_agent_id
                    .clone()
                    .unwrap_or_else(|| msg.from_name.clone())
            } else {
                msg.to_agent_id
                    .clone()
                    .or_else(|| msg.to_name.clone())
                    .unwrap_or_else(|| msg.from_name.clone())
            }
        }
        "topic" => msg.topic.clone().unwrap_or_default(),
        _ => msg
            .to_name
            .clone()
            .unwrap_or_else(|| msg.from_name.clone()),
    };
    if !unread_target.is_empty() {
        let unread_data = json!({
            "action": "message",
            "scope": scope,
            "target": unread_target,
            "threadId": msg.thread_id,
            "thread": msg.thread_name,
            "topic": msg.topic,
            "peer": if scope == "dm" { Some(msg.from_name.clone()) } else { None },
            "peerAgentId": if scope == "dm" { msg.from_agent_id.clone() } else { None },
            "toName": msg.to_name,
            "toAgentId": msg.to_agent_id,
            "messageId": msg.message_id.0,
            "from": msg.from_name,
            "fromAgentId": msg.from_agent_id,
            "createdAt": ts,
        });
        core_events.publish_unread_event(scope, &unread_target, unread_data, ts);
    }
}

/// Emit a `live.thread` event for a channel/thread lifecycle, membership, or metadata change.
pub(crate) async fn publish_thread_lifecycle_event(
    state: &AppState,
    action: &str,
    name_or_id: &str,
    old_name: Option<&str>,
    member: Option<&str>,
) {
    publish_thread_lifecycle_event_with_id(state, action, name_or_id, None, old_name, member).await;
}

/// Emit a `live.thread` event with an optional pre-resolved `thread_id` (used for `deleted`
/// events where the row has already been removed from `routing_threads`).
pub(crate) async fn publish_thread_lifecycle_event_with_id(
    state: &AppState,
    action: &str,
    name_or_id: &str,
    known_thread_id: Option<String>,
    old_name: Option<&str>,
    member: Option<&str>,
) {
    let ts = now();
    let rt_repo = RoutingThreads::new(&state.store);
    let row = match known_thread_id.as_deref() {
        Some(tid) => rt_repo.find_by_id(tid).await.ok().flatten(),
        None => rt_repo.find_by_name_or_id(name_or_id).await.ok().flatten(),
    };
    let (thread_id, name, members) = match row {
        Some(r) => {
            let mems: Vec<String> = rt_repo
                .members(&r.thread_id)
                .await
                .unwrap_or_default()
                .into_iter()
                .map(|m| m.session_name)
                .collect();
            (Some(r.thread_id.0), r.name, Some(mems))
        }
        None => (known_thread_id, name_or_id.to_string(), None),
    };
    state.core_events.publish_thread_event(
        json!({
            "action": action,
            "threadId": thread_id,
            "name": name,
            "oldName": old_name,
            "member": member,
            "members": members,
            "occurredAt": ts,
        }),
        ts,
    );
}
