//! T-1868 daemon IPC bridge methods for Gateway boundary-clean reads/writes:
//! - `local.logs.emit`: emit structured Gateway log records into daemon-owned `$NEXUS_HOME/logs/logs.db`.
//! - `local.logs.query`: query daemon-owned `$NEXUS_HOME/logs/logs.db` (draining emergency spools first).
//! - `local.messages.page`: authoritative keyset-paginated DM & topic reads from Core `transport.db`
//!   merged with persistent `identities` inbox DMs (since `core_shared_thread_messages_v1` stores
//!   threads only).

use std::collections::{HashMap, HashSet};
use std::path::Path;

use nexus_common::event_catalog::{LogLevel, LogOutcome, StructuredLogRecord};
use nexus_store::logs_db::{nexus_logs_db_path, nexus_logs_dir, LogQuery, LogsDb};
use nexus_store::repos::agents::Agents;
use nexus_store::repos::messages::{LocalMessagePageQuery, LocalMessageRow, Messages};
use serde::Deserialize;
use serde_json::{json, Value};

use super::*;

pub(super) fn is_local_bridge_method(method: &str) -> bool {
    matches!(
        method,
        "local.logs.emit" | "local.logs.query" | "local.messages.page"
    )
}

fn is_gateway_or_local_operator(caller: Option<&DaemonIpcCaller>) -> bool {
    caller.is_some_and(|c| {
        is_local_operator(c)
            || (c.locality == Locality::Local
                && (c.access.as_deref() == Some("gateway")
                    || c.principal_id.as_deref() == Some("gateway")))
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LocalLogsEmitRequest {
    #[serde(default)]
    record: Option<StructuredLogRecord>,
    #[serde(default)]
    records: Vec<StructuredLogRecord>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LocalLogsQueryRequest {
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    events: Vec<String>,
    #[serde(default)]
    min_level: Option<String>,
    #[serde(default)]
    since_ms: Option<i64>,
    #[serde(default)]
    until_ms: Option<i64>,
    #[serde(default)]
    trace_id: Option<String>,
    #[serde(default)]
    client_message_id: Option<String>,
    #[serde(default)]
    components: Vec<String>,
    #[serde(default)]
    outcome: Option<String>,
    #[serde(default)]
    search: Option<String>,
    #[serde(default)]
    after_id: Option<i64>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    ascending: Option<bool>,
    #[serde(default)]
    drain_spools: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LocalMessagesPageRequest {
    #[serde(default)]
    message_id: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    topic: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    participant: Option<String>,
    #[serde(default)]
    peer: Option<String>,
    #[serde(default)]
    before_created_at: Option<i64>,
    #[serde(default)]
    before_message_id: Option<String>,
    #[serde(default)]
    after_created_at: Option<i64>,
    #[serde(default)]
    after_message_id: Option<String>,
    #[serde(default)]
    ascending: Option<bool>,
    #[serde(default)]
    limit: Option<usize>,
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    if !is_gateway_or_local_operator(caller.as_ref()) {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            format!("{method} requires local operator or gateway service authority"),
        );
    }

    match method {
        "local.logs.emit" => handle_logs_emit(state, request_id, params).await,
        "local.logs.query" => handle_logs_query(state, request_id, params).await,
        "local.messages.page" => handle_messages_page(state, request_id, params).await,
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown local bridge method: {method}"),
        ),
    }
}

async fn handle_logs_emit(
    state: &AppState,
    request_id: String,
    params: Value,
) -> DaemonIpcResponse {
    let req: LocalLogsEmitRequest = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local.logs.emit params: {err}"),
            );
        }
    };
    let mut records = req.records;
    if let Some(single) = req.record {
        records.push(single);
    }
    if records.is_empty() {
        return DaemonIpcResponse::success(request_id, json!({ "inserted": 0 }));
    }
    if records.len() > 1000 {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "local.logs.emit batch exceeds maximum 1000 records",
        );
    }
    let db_path = nexus_logs_db_path(Path::new(state.nexus_home()));
    let db = match LogsDb::open(&db_path).await {
        Ok(db) => db,
        Err(err) => {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("open logs store: {err}"),
            );
        }
    };
    match db.insert_batch(&records).await {
        Ok(inserted) => DaemonIpcResponse::success(request_id, json!({ "inserted": inserted })),
        Err(err) => failure(
            request_id,
            codes::INTERNAL_ERROR,
            format!("write logs store: {err}"),
        ),
    }
}

async fn handle_logs_query(
    state: &AppState,
    request_id: String,
    params: Value,
) -> DaemonIpcResponse {
    let req: LocalLogsQueryRequest = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local.logs.query params: {err}"),
            );
        }
    };
    let min_level = match req.min_level.as_deref() {
        Some(raw) if !raw.trim().is_empty() => match LogLevel::parse(raw) {
            Some(lvl) => Some(lvl),
            None => {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    format!("invalid minLevel: {raw}"),
                );
            }
        },
        _ => None,
    };
    let outcome = match req.outcome.as_deref() {
        Some(raw) if !raw.trim().is_empty() => match LogOutcome::parse(raw) {
            Some(o) => Some(o),
            None => {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    format!("invalid outcome: {raw}"),
                );
            }
        },
        _ => None,
    };

    let nexus_home = Path::new(state.nexus_home());
    let db_path = nexus_logs_db_path(nexus_home);
    let logs_dir = nexus_logs_dir(nexus_home);
    let db = match LogsDb::open(&db_path).await {
        Ok(db) => db,
        Err(err) => {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("open logs store: {err}"),
            );
        }
    };
    if req.drain_spools.unwrap_or(true) {
        let _ = db.drain_spools(&logs_dir).await;
    }

    let filter = LogQuery {
        agent: req.agent,
        events: req.events,
        min_level,
        since_ms: req.since_ms,
        until_ms: req.until_ms,
        trace_id: req.trace_id,
        client_message_id: req.client_message_id,
        components: req.components,
        outcome,
        search: req.search,
        after_id: req.after_id,
        limit: req.limit.unwrap_or(200).clamp(1, 2000),
        ascending: req.ascending.unwrap_or(false),
    };

    match db.query(&filter).await {
        Ok(records) => DaemonIpcResponse::success(request_id, json!({ "items": records })),
        Err(err) => failure(
            request_id,
            codes::INTERNAL_ERROR,
            format!("query logs store: {err}"),
        ),
    }
}

async fn handle_messages_page(
    state: &AppState,
    request_id: String,
    params: Value,
) -> DaemonIpcResponse {
    let req: LocalMessagesPageRequest = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local.messages.page params: {err}"),
            );
        }
    };
    if let Some(ref kind) = req.kind {
        if !matches!(kind.as_str(), "dm" | "topic" | "thread") {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid message kind: {kind}"),
            );
        }
    }
    let limit = req.limit.unwrap_or(50).clamp(1, 500);
    let ascending = req.ascending.unwrap_or(false);
    let page_query = LocalMessagePageQuery {
        message_id: req.message_id.clone(),
        kind: req.kind.clone(),
        topic: req.topic.clone(),
        thread_id: req.thread_id.clone(),
        project: req.project.clone(),
        participant: req.participant.clone(),
        peer: req.peer.clone(),
        before: req
            .before_created_at
            .map(|ts| (ts, req.before_message_id.clone())),
        after: req
            .after_created_at
            .map(|ts| (ts, req.after_message_id.clone())),
        ascending,
        limit,
    };

    let mut rows = match Messages::new(&state.store)
        .page_local_messages(&page_query)
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("query local messages: {err}"),
            );
        }
    };

    // Merge persistent DM rows from the enabled identities inbox plugin so DM history survives
    // transport.db pruning after settlement.
    let wants_dm = matches!(req.kind.as_deref(), None | Some("dm"))
        && req.topic.is_none()
        && req.thread_id.is_none();
    if wants_dm && state.plugin_runtime.has_identities_inbox() {
        let mut id_to_name: HashMap<String, String> = HashMap::new();
        let mut name_to_ids: HashMap<String, Vec<String>> = HashMap::new();
        if let Ok(agents) = Agents::new(&state.store)
            .list(req.project.as_deref(), true)
            .await
        {
            for agent in agents {
                if let Some(name) = agent.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    id_to_name.insert(agent.agent_id.clone(), name.to_string());
                    name_to_ids
                        .entry(name.to_string())
                        .or_default()
                        .push(agent.agent_id.clone());
                }
            }
        }
        let name_to_unique_id: HashMap<String, String> = name_to_ids
            .into_iter()
            .filter_map(|(name, mut ids)| {
                if ids.len() == 1 {
                    Some((name, ids.remove(0)))
                } else {
                    None
                }
            })
            .collect();

        let inbox_before_ms = compute_inbox_before_ms(&page_query);
        let page_size: usize = 500;
        let max_pages: usize = 20;
        let mut inbox_items: Vec<Value> = Vec::new();
        for page_idx in 0..max_pages {
            let offset = page_idx * page_size;
            let page = match state
                .plugin_runtime
                .dispatch_inbox_list_page(
                    None,
                    true,
                    None,
                    None,
                    None,
                    inbox_before_ms,
                    page_size,
                    offset,
                )
                .await
            {
                Ok(Some(items)) => items,
                Ok(None) => break,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INTERNAL_ERROR,
                        format!("query persistent inbox messages: {}", err.message),
                    );
                }
            };
            let page_len = page.len();
            let oldest_on_page = page
                .last()
                .and_then(|v| v.get("createdAtMs"))
                .and_then(|v| v.as_i64());
            inbox_items.extend(page);
            if page_len < page_size {
                break;
            }
            if let Some((after_ts, _)) = page_query.after {
                if oldest_on_page.is_some_and(|ts| ts < after_ts) {
                    break;
                }
            }
        }

        merge_inbox_dm_rows(
            &mut rows,
            &inbox_items,
            &page_query,
            &id_to_name,
            &name_to_unique_id,
        );
    }

    DaemonIpcResponse::success(request_id, json!({ "items": rows }))
}

/// Compute the exclusive `beforeMs` bound to pass to `inbox__list` (`created_at_ms < beforeMs`).
/// When a composite `(before_created_at, before_message_id)` cursor is supplied, add 1 ms so
/// rows sharing `before_created_at` with a smaller `message_id` are never dropped by the
/// timestamp-only SQL filter.
fn compute_inbox_before_ms(query: &LocalMessagePageQuery) -> Option<i64> {
    match query.before {
        Some((ts, Some(_))) => ts.checked_add(1),
        Some((ts, None)) => Some(ts),
        None => None,
    }
}

fn row_matches_actor(row: &LocalMessageRow, actor: &str) -> bool {
    row.from_name.as_deref() == Some(actor)
        || row.from_agent_id.as_deref() == Some(actor)
        || row.to_name.as_deref() == Some(actor)
        || row.to_agent_id.as_deref() == Some(actor)
}

fn merge_inbox_dm_rows(
    rows: &mut Vec<LocalMessageRow>,
    inbox_items: &[Value],
    query: &LocalMessagePageQuery,
    id_to_name: &HashMap<String, String>,
    name_to_unique_id: &HashMap<String, String>,
) {
    let mut seen: HashSet<String> = rows.iter().map(|r| r.message_id.clone()).collect();
    for item in inbox_items {
        let scope = item.get("scope").and_then(|v| v.as_str()).unwrap_or("dm");
        if scope != "dm" {
            continue;
        }
        let Some(mid) = item
            .get("messageId")
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
        else {
            continue;
        };
        if let Some(ref want_id) = query.message_id {
            if want_id != &mid {
                continue;
            }
        }
        let created_at = item
            .get("createdAtMs")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if let Some((bts, ref bmid)) = query.before {
            let ok = match bmid {
                Some(m) => created_at < bts || (created_at == bts && mid.as_str() < m.as_str()),
                None => created_at < bts,
            };
            if !ok {
                continue;
            }
        }
        if let Some((ats, ref amid)) = query.after {
            let ok = match amid {
                Some(m) => created_at > ats || (created_at == ats && mid.as_str() > m.as_str()),
                None => created_at > ats,
            };
            if !ok {
                continue;
            }
        }
        let project = item
            .get("project")
            .and_then(|v| v.as_str())
            .map(ToString::to_string);
        if let Some(ref want_project) = query.project {
            if let Some(ref row_project) = project {
                if row_project != want_project {
                    continue;
                }
            }
        }
        let from_name = item
            .get("fromName")
            .and_then(|v| v.as_str())
            .map(ToString::to_string);
        let from_agent_id = item
            .get("fromAgentId")
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
            .or_else(|| {
                from_name
                    .as_deref()
                    .and_then(|name| name_to_unique_id.get(name).cloned())
            });
        // `InboxMessage` serializes the recipient agent ID as `agentId`.
        let to_agent_id = item
            .get("agentId")
            .or_else(|| item.get("recipientAgentId"))
            .or_else(|| item.get("toAgentId"))
            .and_then(|v| v.as_str())
            .map(ToString::to_string);
        let to_name = item
            .get("toName")
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
            .or_else(|| {
                to_agent_id
                    .as_deref()
                    .and_then(|aid| id_to_name.get(aid).cloned())
            });
        let body = item
            .get("body")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let summary = item
            .get("summary")
            .and_then(|v| v.as_str())
            .map(ToString::to_string);
        let provenance_json = item
            .get("provenanceJson")
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
            .unwrap_or_else(|| {
                json!({
                    "from": from_name.as_deref().unwrap_or("unknown"),
                    "kind": "agent",
                    "locality": "local",
                })
                .to_string()
            });
        let metadata_json = item
            .get("metadataJson")
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
            .unwrap_or_else(|| "{}".to_string());
        let row = LocalMessageRow {
            message_id: mid.clone(),
            kind: "dm".to_string(),
            from_name,
            from_agent_id,
            to_name,
            to_agent_id,
            thread_id: None,
            topic: None,
            summary,
            body,
            provenance_json,
            created_at,
            metadata_json,
            mention_json: "[]".to_string(),
            project,
        };
        if let Some(ref participant) = query.participant {
            if !row_matches_actor(&row, participant) {
                continue;
            }
        }
        if let Some(ref peer) = query.peer {
            if !row_matches_actor(&row, peer) {
                continue;
            }
        }
        if !seen.insert(mid) {
            continue;
        }
        rows.push(row);
    }
    if query.ascending {
        rows.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.message_id.cmp(&b.message_id))
        });
    } else {
        rows.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.message_id.cmp(&a.message_id))
        });
    }
    if rows.len() > query.limit {
        rows.truncate(query.limit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_query() -> LocalMessagePageQuery {
        LocalMessagePageQuery {
            message_id: None,
            kind: Some("dm".to_string()),
            topic: None,
            thread_id: None,
            project: None,
            participant: None,
            peer: None,
            before: None,
            after: None,
            ascending: false,
            limit: 50,
        }
    }

    #[test]
    fn inbox_before_ms_includes_tied_timestamp_when_message_id_cursor_present() {
        let mut q = base_query();
        q.before = Some((1000, Some("m_b".to_string())));
        assert_eq!(compute_inbox_before_ms(&q), Some(1001));

        q.before = Some((1000, None));
        assert_eq!(compute_inbox_before_ms(&q), Some(1000));
    }

    #[test]
    fn merge_inbox_dm_rows_maps_agent_id_ties_and_bidirectional_peer_filters() {
        let mut id_to_name = HashMap::new();
        id_to_name.insert("a_alice".to_string(), "alice".to_string());
        id_to_name.insert("a_bravo".to_string(), "bravo".to_string());
        let mut name_to_id = HashMap::new();
        name_to_id.insert("alice".to_string(), "a_alice".to_string());
        name_to_id.insert("bravo".to_string(), "a_bravo".to_string());

        let inbox_items = vec![
            // Real InboxMessage shape: recipient is `agentId`!
            json!({
                "inboxId": "inb_1",
                "messageId": "m_a",
                "agentId": "a_bravo",
                "fromName": "alice",
                "scope": "dm",
                "body": "hello bravo",
                "createdAtMs": 1000,
            }),
            json!({
                "inboxId": "inb_2",
                "messageId": "m_b",
                "agentId": "a_alice",
                "fromName": "bravo",
                "scope": "dm",
                "body": "reply alice",
                "createdAtMs": 1000,
            }),
            // Thread inbox item must be excluded from DM merge.
            json!({
                "inboxId": "inb_3",
                "messageId": "m_thread",
                "agentId": "a_bravo",
                "fromName": "alice",
                "scope": "thread",
                "threadName": "ops",
                "body": "not a dm",
                "createdAtMs": 1000,
            }),
            // Unrelated DM must be excluded by participant/peer filter.
            json!({
                "inboxId": "inb_4",
                "messageId": "m_other",
                "agentId": "a_carol",
                "fromName": "dave",
                "scope": "dm",
                "body": "unrelated",
                "createdAtMs": 1000,
            }),
        ];

        // 1. Bidirectional filter by agent_id (`participant = a_alice`, `peer = a_bravo`) returns BOTH directions.
        let mut q_bidir = base_query();
        q_bidir.participant = Some("a_alice".to_string());
        q_bidir.peer = Some("a_bravo".to_string());
        q_bidir.ascending = true;
        let mut rows = Vec::new();
        merge_inbox_dm_rows(&mut rows, &inbox_items, &q_bidir, &id_to_name, &name_to_id);
        let ids: Vec<&str> = rows.iter().map(|r| r.message_id.as_str()).collect();
        assert_eq!(ids, vec!["m_a", "m_b"]);
        assert_eq!(rows[0].to_agent_id.as_deref(), Some("a_bravo"));
        assert_eq!(rows[0].to_name.as_deref(), Some("bravo"));
        assert_eq!(rows[0].from_agent_id.as_deref(), Some("a_alice"));
        assert_eq!(rows[1].to_agent_id.as_deref(), Some("a_alice"));
        assert_eq!(rows[1].to_name.as_deref(), Some("alice"));
        assert_eq!(rows[1].from_agent_id.as_deref(), Some("a_bravo"));

        // 2. Tied-timestamp before cursor (1000, "m_b") retains (1000, "m_a") without dropping it.
        let mut q_before = q_bidir.clone();
        q_before.before = Some((1000, Some("m_b".to_string())));
        q_before.ascending = false;
        let mut before_rows = Vec::new();
        merge_inbox_dm_rows(
            &mut before_rows,
            &inbox_items,
            &q_before,
            &id_to_name,
            &name_to_id,
        );
        assert_eq!(before_rows.len(), 1);
        assert_eq!(before_rows[0].message_id, "m_a");
    }
}
