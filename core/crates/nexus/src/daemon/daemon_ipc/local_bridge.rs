//! T-1868 daemon IPC bridge methods for Gateway boundary-clean reads/writes:
//! - `local.logs.emit`: emit structured Gateway log records into daemon-owned `$NEXUS_HOME/logs/logs.db`.
//! - `local.logs.query`: query daemon-owned `$NEXUS_HOME/logs/logs.db` (draining emergency spools first).
//! - `local.messages.page`: authoritative keyset-paginated non-thread history (`dm`, `topic`,
//!   `notification`) from Core `core_non_thread_messages` in `nexus.db`, merged with any
//!   not-yet-drained `transport.db.messages` rows (deduped by `message_id` before keyset limit;
//!   `inbox.db` is never message history).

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
        "local.logs.emit"
            | "local.logs.query"
            | "local.logs.settings.get"
            | "local.logs.settings.set"
            | "local.messages.page"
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
    visibility_participant: Option<String>,
    #[serde(default)]
    exclude_dms: Option<bool>,
    #[serde(default)]
    search: Option<String>,
    #[serde(default)]
    since: Option<i64>,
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

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LocalLogsSettingsSetRequest {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    archive_enabled: Option<bool>,
    #[serde(default)]
    archive_retention_days: Option<u64>,
    #[serde(default)]
    archive_max_size_bytes: Option<u64>,
}

fn build_log_settings_payload(nexus_home: &Path) -> Value {
    let (mode, source, channel) = nexus_common::resolve_effective_log_mode(nexus_home);
    let archive = nexus_common::read_log_archive_settings(nexus_home);
    let logs_dir = nexus_logs_dir(nexus_home);
    let archive_bytes = nexus_common::regular_dir_bytes(&logs_dir.join("archive"));
    let logs_db_bytes = std::fs::symlink_metadata(nexus_logs_db_path(nexus_home))
        .ok()
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .unwrap_or(0);
    let last_run = nexus_common::read_log_archive_last_run(nexus_home);
    let last_ok_at_ms = last_run
        .as_ref()
        .and_then(|lr| lr.last_ok_at_ms.or_else(|| lr.ok.then_some(lr.at_ms)));
    json!({
        "mode": mode.as_str(),
        "source": source,
        "channel": channel,
        "version": env!("CARGO_PKG_VERSION"),
        "archive": {
            "enabled": archive.enabled,
            "retentionDays": archive.retention_days,
            "maxSizeBytes": archive.max_size_bytes,
            "currentBytes": archive_bytes,
            "logsDbBytes": logs_db_bytes,
            "lastRun": last_run,
            "lastOkAtMs": last_ok_at_ms,
        },
    })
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
        "local.logs.settings.get" => handle_logs_settings_get(state, request_id).await,
        "local.logs.settings.set" => {
            if !caller.as_ref().is_some_and(is_local_operator) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "local.logs.settings.set requires local operator authority",
                );
            }
            handle_logs_settings_set(state, request_id, params).await
        }
        "local.messages.page" => handle_messages_page(state, request_id, params).await,
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown local bridge method: {method}"),
        ),
    }
}

async fn handle_logs_settings_get(state: &AppState, request_id: String) -> DaemonIpcResponse {
    DaemonIpcResponse::success(
        request_id,
        build_log_settings_payload(Path::new(state.nexus_home())),
    )
}

async fn handle_logs_settings_set(
    state: &AppState,
    request_id: String,
    params: Value,
) -> DaemonIpcResponse {
    let req: LocalLogsSettingsSetRequest = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local.logs.settings.set params: {err}"),
            );
        }
    };
    let home = Path::new(state.nexus_home());
    // Validate requested mode BEFORE any disk writes so an invalid mode never mutates archive settings.
    let parsed_mode_override: Option<Option<nexus_common::LogMode>> = match req.mode {
        None => None,
        Some(raw_mode) => {
            let raw = raw_mode.trim().to_ascii_lowercase();
            if matches!(raw.as_str(), "default" | "reset" | "channel") {
                Some(None)
            } else {
                match nexus_common::LogMode::parse(&raw) {
                    Some(m) => Some(Some(m)),
                    None => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid log mode '{raw}' (expected errors|everything|default)"),
                        );
                    }
                }
            }
        }
    };
    // Persist archive settings BEFORE log mode so an archive write failure never leaves `get`
    // reporting a different mode than the running process.
    if req.archive_enabled.is_some()
        || req.archive_retention_days.is_some()
        || req.archive_max_size_bytes.is_some()
    {
        let mut arch = nexus_common::read_log_archive_settings(home);
        if let Some(enabled) = req.archive_enabled {
            arch.enabled = enabled;
        }
        if let Some(days) = req.archive_retention_days {
            arch.retention_days = days;
        }
        if let Some(max_bytes) = req.archive_max_size_bytes {
            arch.max_size_bytes = max_bytes;
        }
        if let Err(err) = nexus_common::persist_log_archive_settings(home, &arch) {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("persist log archive settings: {err}"),
            );
        }
    }
    if let Some(override_mode) = parsed_mode_override {
        if let Err(err) = nexus_common::persist_log_mode(home, override_mode) {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("persist log mode: {err}"),
            );
        }
        let (effective, source, channel) = nexus_common::resolve_effective_log_mode(home);
        nexus_common::set_runtime_log_mode(effective);
        if let Some(publisher) = state.ws.gateway_stream_publisher() {
            publisher.publish_log_settings_changed(effective.as_str(), source, channel);
        }
        state.core_events.publish_log_settings_changed(
            effective.as_str(),
            source,
            channel,
            chrono::Utc::now().timestamp_millis(),
        );
    }
    DaemonIpcResponse::success(request_id, build_log_settings_payload(home))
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
    if nexus_common::is_errors_only() {
        records.retain(|rec| rec.level == LogLevel::Error);
        if records.is_empty() {
            return DaemonIpcResponse::success(request_id, json!({ "inserted": 0 }));
        }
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
        if !matches!(kind.as_str(), "dm" | "topic" | "thread" | "notification") {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid message kind: {kind}"),
            );
        }
    }
    let limit = req.limit.unwrap_or(50).clamp(1, 500);
    let ascending = req.ascending.unwrap_or(false);

    // Resolve durable agent_id <-> display name aliases so participant/peer/visibility filters
    // match both agent-ID rows and legacy name-only `.70` imported rows identically.
    let mut id_to_name: HashMap<String, String> = HashMap::new();
    let mut name_to_ids: HashMap<String, Vec<String>> = HashMap::new();
    if req.participant.is_some() || req.peer.is_some() || req.visibility_participant.is_some() {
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
    }
    let expand_aliases = |raw: Option<&str>| -> Vec<String> {
        let Some(actor) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Vec::new();
        };
        let scope = resolve_actor_scope(actor, &id_to_name, &name_to_ids);
        let mut out = Vec::new();
        for id in scope.agent_ids {
            if !out.contains(&id) {
                out.push(id);
            }
        }
        for name in scope.names {
            if !out.contains(&name) {
                out.push(name);
            }
        }
        out
    };

    let page_query = LocalMessagePageQuery {
        message_id: req.message_id.clone(),
        kind: req.kind.clone(),
        topic: req.topic.clone(),
        thread_id: req.thread_id.clone(),
        project: req.project.clone(),
        participant: req.participant.clone(),
        participant_aliases: expand_aliases(req.participant.as_deref()),
        peer: req.peer.clone(),
        peer_aliases: expand_aliases(req.peer.as_deref()),
        visibility_participant: req.visibility_participant.clone(),
        visibility_participant_aliases: expand_aliases(req.visibility_participant.as_deref()),
        exclude_dms: req.exclude_dms.unwrap_or(false),
        search: req
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        since: req.since,
        before: req
            .before_created_at
            .map(|ts| (ts, req.before_message_id.clone())),
        after: req
            .after_created_at
            .map(|ts| (ts, req.after_message_id.clone())),
        ascending,
        limit,
        ..Default::default()
    };

    let repo = Messages::new(&state.store);
    let wants_non_thread = req.kind.as_deref() != Some("thread") && req.thread_id.is_none();
    let durable_rows = if wants_non_thread {
        match repo.page_durable_non_thread_messages(&page_query).await {
            Ok(rows) => rows,
            Err(err) => {
                return failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    format!("query durable non-thread messages: {err}"),
                );
            }
        }
    } else {
        Vec::new()
    };

    let transport_rows = match repo.page_local_messages(&page_query).await {
        Ok(rows) => rows,
        Err(err) => {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("query local transport messages: {err}"),
            );
        }
    };

    let merged = merge_deduped_message_pages(durable_rows, transport_rows, ascending, limit);
    DaemonIpcResponse::success(request_id, json!({ "items": merged }))
}

fn merge_deduped_message_pages(
    durable_rows: Vec<LocalMessageRow>,
    transport_rows: Vec<LocalMessageRow>,
    ascending: bool,
    limit: usize,
) -> Vec<LocalMessageRow> {
    let mut seen: HashSet<String> =
        HashSet::with_capacity(durable_rows.len() + transport_rows.len());
    let mut merged: Vec<LocalMessageRow> =
        Vec::with_capacity(durable_rows.len() + transport_rows.len());
    // Prefer durable `core_non_thread_messages` rows on duplicate `message_id`, then include any
    // not-yet-drained `transport.db.messages` row.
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
    if merged.len() > limit {
        merged.truncate(limit);
    }
    merged
}

#[derive(Debug, Clone)]
struct ResolvedActorScope {
    agent_ids: Vec<String>,
    names: Vec<String>,
}

fn resolve_actor_scope(
    actor: &str,
    id_to_name: &HashMap<String, String>,
    name_to_ids: &HashMap<String, Vec<String>>,
) -> ResolvedActorScope {
    let mut agent_ids: Vec<String> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    if let Some(name) = id_to_name.get(actor) {
        agent_ids.push(actor.to_string());
        names.push(name.clone());
    } else if let Some(ids) = name_to_ids.get(actor) {
        agent_ids.extend(ids.iter().cloned());
        names.push(actor.to_string());
    } else if actor.starts_with("a_") || actor.starts_with("h_") || actor.starts_with("s_") {
        agent_ids.push(actor.to_string());
    } else {
        names.push(actor.to_string());
    }
    ResolvedActorScope { agent_ids, names }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_row(id: &str, kind: &str, created_at: i64, body: &str) -> LocalMessageRow {
        LocalMessageRow {
            message_id: id.to_string(),
            kind: kind.to_string(),
            from_name: Some("alice".to_string()),
            from_agent_id: Some("a_alice".to_string()),
            to_name: Some("bravo".to_string()),
            to_agent_id: Some("a_bravo".to_string()),
            thread_id: None,
            topic: None,
            summary: None,
            body: body.to_string(),
            provenance_json: "{}".to_string(),
            created_at,
            metadata_json: "{}".to_string(),
            mention_json: "[]".to_string(),
            project: Some("default".to_string()),
        }
    }

    #[test]
    fn merge_dedupes_by_message_id_before_limit_and_prefers_durable() {
        let durable = vec![
            mk_row("m_2", "dm", 2000, "durable-2"),
            mk_row("m_1", "dm", 1000, "durable-1"),
        ];
        let transport = vec![
            mk_row("m_3", "dm", 3000, "transport-3"),
            mk_row("m_2", "dm", 2000, "transport-stale-2"),
        ];
        let desc = merge_deduped_message_pages(durable.clone(), transport.clone(), false, 2);
        assert_eq!(desc.len(), 2);
        assert_eq!(desc[0].message_id, "m_3");
        assert_eq!(desc[1].message_id, "m_2");
        assert_eq!(desc[1].body, "durable-2");

        let asc = merge_deduped_message_pages(durable, transport, true, 2);
        assert_eq!(asc.len(), 2);
        assert_eq!(asc[0].message_id, "m_1");
        assert_eq!(asc[1].message_id, "m_2");
        assert_eq!(asc[1].body, "durable-2");
    }

    #[test]
    fn resolve_actor_scope_maps_agent_id_and_display_name() {
        let mut id_to_name = HashMap::new();
        id_to_name.insert("a_alice".to_string(), "alice".to_string());
        let mut name_to_ids = HashMap::new();
        name_to_ids.insert("alice".to_string(), vec!["a_alice".to_string()]);

        let by_id = resolve_actor_scope("a_alice", &id_to_name, &name_to_ids);
        assert_eq!(by_id.agent_ids, vec!["a_alice"]);
        assert_eq!(by_id.names, vec!["alice"]);

        let by_name = resolve_actor_scope("alice", &id_to_name, &name_to_ids);
        assert_eq!(by_name.agent_ids, vec!["a_alice"]);
        assert_eq!(by_name.names, vec!["alice"]);
    }
}
