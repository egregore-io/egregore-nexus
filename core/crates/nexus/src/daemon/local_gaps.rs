//! Daemon-native local IPC operations replacing Gateway-only endpoints for local callers:
//! - `permissions.autoApprove.get` / `permissions.autoApprove.set`
//! - `agent.activity`
//! - `notification.feed` / `notification.mark_read`

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use libsql::params;
use nexus_common::now;
use nexus_contracts::{codes, Caller, ContractError, Locality, Tier};
use nexus_store::repos::{
    parse_agent_auto_approve_permissions, resolve_agent_auto_approve_permissions,
    AgentMetadataWriter, Agents, Metadata, AGENT_AUTO_APPROVE_PERMISSIONS_METADATA_KEY,
};
use nexus_store::SqlStatement;
use serde_json::{json, Value};

use crate::daemon::system_identities::is_delegated_full_operator_caller;
use crate::daemon::AppState;

const DEFAULT_ACTIVITY_BUCKETS: usize = 42;
const MIN_ACTIVITY_BUCKETS: usize = 1;
const MAX_ACTIVITY_BUCKETS: usize = 168;

const DEFAULT_NOTIFICATION_FEED_LIMIT: usize = 50;
const MAX_NOTIFICATION_FEED_LIMIT: usize = 200;
const MAX_NOTIFICATION_BODY_CHARS: usize = 4_000;
const MAX_NOTIFICATION_ERROR_CHARS: usize = 300;
const MAX_NOTIFICATION_READ_IDS: usize = 200;
const MAX_SOURCE_SCAN_ROWS: i64 = 1_000;
const DEFAULT_MAX_SCAN_PAGES: usize = 50;
const OPERATOR_READER_SCOPE: &str = "operator";

fn sanitize_short_delivery_error(raw: &str) -> Option<String> {
    let mut cleaned = String::new();
    let mut prev_space = true;
    for ch in raw.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_space {
                cleaned.push(' ');
                prev_space = true;
            }
        } else {
            cleaned.push(ch);
            prev_space = false;
        }
    }
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.chars().count() <= MAX_NOTIFICATION_ERROR_CHARS {
        return Some(trimmed.to_string());
    }
    let mut bounded: String = trimmed
        .chars()
        .take(MAX_NOTIFICATION_ERROR_CHARS.saturating_sub(1))
        .collect();
    bounded.push('…');
    Some(bounded)
}

fn extract_short_delivery_error(raw: Option<&str>) -> Option<String> {
    let text = raw?.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(text) {
        for key in ["message", "error", "reason", "code"] {
            if let Some(candidate) = map
                .get(key)
                .and_then(Value::as_str)
                .and_then(sanitize_short_delivery_error)
            {
                return Some(candidate);
            }
        }
        return None;
    }
    sanitize_short_delivery_error(text)
}

fn require_operator_caller(caller: &Caller, op: &str) -> Result<(), ContractError> {
    let is_local_human_admin = caller.locality == Locality::Local
        && caller.tier == Tier::Admin
        && caller.agent_id.is_none();
    if is_local_human_admin || is_delegated_full_operator_caller(caller) {
        return Ok(());
    }
    Err(ContractError {
        code: codes::FORBIDDEN,
        message: format!("{op} requires local operator authority"),
    })
}

fn non_empty_opt_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn is_human_agent_row(agent_id: &str, tier: Option<&str>, metadata_json: Option<&str>) -> bool {
    if agent_id.starts_with("h_") {
        return true;
    }
    if tier
        .map(|t| t.trim().eq_ignore_ascii_case("human"))
        .unwrap_or(false)
    {
        return true;
    }
    if let Some(raw) = metadata_json {
        if let Ok(parsed) = serde_json::from_str::<Value>(raw) {
            let role = parsed
                .get("role")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase());
            let kind = parsed
                .get("kind")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase());
            if matches!(role.as_deref(), Some("human")) || matches!(kind.as_deref(), Some("human"))
            {
                return true;
            }
        }
    }
    false
}

async fn resolve_agent_row(
    state: &AppState,
    target: &str,
) -> Result<Option<nexus_store::types::AgentRow>, ContractError> {
    let agents = Agents::new(&state.store);
    let row = match agents
        .find_by_id(target)
        .await
        .map_err(|e| e.to_contract_error())?
    {
        Some(row) => Some(row),
        None => agents
            .find_by_name(target)
            .await
            .map_err(|e| e.to_contract_error())?,
    };
    Ok(row.filter(|r| {
        !is_human_agent_row(
            &r.agent_id,
            Some(r.tier.as_str()),
            r.metadata_json.as_deref(),
        )
    }))
}

fn extract_agent_target(params: &Value) -> Option<String> {
    non_empty_opt_str(
        params
            .get("agentId")
            .or_else(|| params.get("agent"))
            .or_else(|| params.get("name"))
            .or_else(|| params.get("id")),
    )
}

/// Read an agent's effective `autoApprovePermissions` setting (default `true`).
pub(crate) async fn handle_auto_approve_get(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, ContractError> {
    require_operator_caller(caller, "permissions.autoApprove.get")?;
    let Some(target) = extract_agent_target(params) else {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: "permissions.autoApprove.get requires agentId".into(),
        });
    };
    let Some(agent) = resolve_agent_row(state, &target).await? else {
        return Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("agent not found: {target}"),
        });
    };
    let explicit = parse_agent_auto_approve_permissions(agent.metadata_json.as_deref());
    let enabled = resolve_agent_auto_approve_permissions(agent.metadata_json.as_deref());
    Ok(json!({
        "agentId": agent.agent_id,
        "autoApprove": enabled,
        "enabled": enabled,
        "explicit": explicit,
        "defaultValue": true,
    }))
}

/// Update an agent's `autoApprovePermissions` setting and notify live listeners.
pub(crate) async fn handle_auto_approve_set(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, ContractError> {
    require_operator_caller(caller, "permissions.autoApprove.set")?;
    let Some(target) = extract_agent_target(params) else {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: "permissions.autoApprove.set requires agentId".into(),
        });
    };
    let Some(enabled) = params
        .get("autoApprove")
        .or_else(|| params.get("enabled"))
        .and_then(Value::as_bool)
    else {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: "permissions.autoApprove.set requires boolean autoApprove".into(),
        });
    };
    let Some(agent) = resolve_agent_row(state, &target).await? else {
        return Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("agent not found: {target}"),
        });
    };
    let patch = json!({
        AGENT_AUTO_APPROVE_PERMISSIONS_METADATA_KEY: enabled,
    });
    let actor_id = match (&caller.agent_id, &caller.principal_id) {
        (Some(aid), _) => format!("agent:{}", aid.0),
        (None, Some(pid)) => format!("principal:{pid}"),
        (None, None) => format!("session:{}", caller.session.0),
    };
    let writer = AgentMetadataWriter {
        operator: true,
        human_operator: true,
        actor: caller.name.clone(),
        actor_id,
        actor_project: caller.project.clone(),
        at: now(),
    };
    let updated = Metadata::new(&state.store)
        .write_agent_metadata_as(&agent.agent_id, &patch, None, false, &writer)
        .await
        .map_err(|e| e.to_contract_error())?;
    let resolved_id = updated
        .agent_id
        .as_deref()
        .unwrap_or(agent.agent_id.as_str());
    state
        .identity_admin
        .emit_agent_metadata_updated(
            resolved_id,
            agent.name.as_deref(),
            &updated.metadata,
            updated.revision,
        )
        .await;
    Ok(json!({
        "ok": true,
        "agentId": resolved_id,
        "autoApprove": enabled,
        "enabled": enabled,
        "revision": updated.revision,
    }))
}

fn parse_bucket_spec(raw: Option<&str>) -> Result<(&'static str, i64), ContractError> {
    let trimmed = raw.unwrap_or("1h").trim().to_ascii_lowercase();
    match trimmed.as_str() {
        "" | "1h" => Ok(("1h", 3_600_000)),
        "5m" => Ok(("5m", 300_000)),
        "4h" => Ok(("4h", 14_400_000)),
        other => Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid bucket size: {other} (expected 5m, 1h, or 4h)"),
        }),
    }
}

fn format_iso_ms(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .unwrap_or_else(|| DateTime::<Utc>::from_timestamp(0, 0).expect("unix epoch"))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Return bucketed sent-message activity history for a single agent across threads, DMs, and topics.
pub(crate) async fn handle_agent_activity(
    state: &AppState,
    params: &Value,
) -> Result<Value, ContractError> {
    let Some(target) = extract_agent_target(params) else {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: "agent.activity requires agentId".into(),
        });
    };
    let (bucket_label, bucket_ms) =
        parse_bucket_spec(params.get("bucket").and_then(Value::as_str))?;
    let buckets = params
        .get("buckets")
        .and_then(Value::as_i64)
        .map(|v| v.clamp(MIN_ACTIVITY_BUCKETS as i64, MAX_ACTIVITY_BUCKETS as i64) as usize)
        .unwrap_or(DEFAULT_ACTIVITY_BUCKETS);
    let end_ms = params
        .get("nowMs")
        .and_then(Value::as_i64)
        .unwrap_or_else(now);
    let Some(agent) = resolve_agent_row(state, &target).await? else {
        return Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("agent not found: {target}"),
        });
    };
    let from_ms = end_ms - bucket_ms * (buckets as i64);
    let mut counts = vec![0u64; buckets];
    let mut seen: HashSet<String> = HashSet::new();

    let mut rows = state
        .store
        .conn
        .query(
            "SELECT message_id, created_at FROM messages \
             WHERE from_agent_id = ?1 AND created_at >= ?2 AND created_at <= ?3",
            params![agent.agent_id.clone(), from_ms, end_ms],
        )
        .await
        .map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("query agent activity failed: {e}"),
        })?;
    while let Some(row) = rows.next().await.map_err(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("read agent activity row failed: {e}"),
    })? {
        let Ok(mid) = row.get::<String>(0) else {
            continue;
        };
        let Ok(raw_ts) = row.get::<i64>(1) else {
            continue;
        };
        if !seen.insert(mid) {
            continue;
        }
        let ts = if raw_ts > 0 && raw_ts < 10_000_000_000 {
            raw_ts.saturating_mul(1_000)
        } else {
            raw_ts
        };
        if ts < from_ms || ts > end_ms {
            continue;
        }
        let idx = ((ts - from_ms) / bucket_ms).clamp(0, (buckets - 1) as i64) as usize;
        counts[idx] = counts[idx].saturating_add(1);
    }

    let points: Vec<Value> = (0..buckets)
        .map(|i| {
            json!({
                "start": format_iso_ms(from_ms + bucket_ms * (i as i64)),
                "count": counts[i],
            })
        })
        .collect();
    Ok(json!({
        "agentId": agent.agent_id,
        "bucket": bucket_label,
        "end": format_iso_ms(end_ms),
        "points": points,
    }))
}

fn is_no_such_table(msg: &str) -> bool {
    msg.to_ascii_lowercase().contains("no such table")
}

fn opt_non_empty(raw: Option<String>) -> Option<String> {
    raw.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn bound_text(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let prefix: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{prefix}…")
}

fn normalize_delivery_state(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "failed" | "error" => "error",
        "unknown" => "unknown",
        "pending" => "pending",
        _ => "delivered",
    }
}

fn delivery_state_rank(state: &str) -> u8 {
    match state {
        "error" => 0,
        "unknown" => 1,
        _ => 2,
    }
}

fn delivery_failure_item_id(
    message_id: &str,
    recipient_agent_id: Option<&str>,
    recipient_session_id: Option<&str>,
) -> String {
    let key = recipient_agent_id
        .filter(|s| !s.is_empty())
        .or_else(|| recipient_session_id.filter(|s| !s.is_empty()))
        .unwrap_or("unknown");
    format!("df:{message_id}:{key}")
}

fn parse_target_json(raw: Option<&str>) -> Option<Value> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    serde_json::from_str::<Value>(trimmed).ok()
}

fn needs_attention(seen: bool, state: &str) -> bool {
    !seen || state == "error" || state == "unknown"
}

/// Query the operator notification and delivery-failure feed directly from `nexus.db`.
pub(crate) async fn handle_notification_feed(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, ContractError> {
    handle_notification_feed_with_scan_limit(
        state,
        caller,
        params,
        MAX_SOURCE_SCAN_ROWS,
        DEFAULT_MAX_SCAN_PAGES,
    )
    .await
}

#[doc(hidden)]
pub async fn handle_notification_feed_with_scan_limit(
    state: &AppState,
    caller: &Caller,
    params: &Value,
    max_scan_rows: i64,
    max_scan_pages: usize,
) -> Result<Value, ContractError> {
    let max_scan_rows = max_scan_rows.max(1);
    let max_scan_pages = max_scan_pages.max(1);
    require_operator_caller(caller, "notification.feed")?;
    let limit = params
        .get("limit")
        .and_then(Value::as_i64)
        .map(|v| v.clamp(1, MAX_NOTIFICATION_FEED_LIMIT as i64) as usize)
        .unwrap_or(DEFAULT_NOTIFICATION_FEED_LIMIT);
    let before = params.get("before").and_then(Value::as_i64);
    let before_id = non_empty_opt_str(params.get("beforeId"));
    let filter_agent_id = non_empty_opt_str(params.get("agentId"));
    let filter_source = non_empty_opt_str(params.get("source"));
    let filter_kind = match non_empty_opt_str(params.get("kind")) {
        None => None,
        Some(k) if k == "notification" || k == "delivery_failure" => Some(k),
        Some(_) => {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "kind must be 'notification' or 'delivery_failure'".into(),
            });
        }
    };
    let filter_needs_attention = match params.get("needsAttention") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "needsAttention must be a boolean".into(),
            });
        }
    };

    let mut read_map: HashMap<String, i64> = HashMap::new();
    match state
        .store
        .identity_conn()
        .query(
            "SELECT item_id, read_at FROM gateway_notification_reads WHERE reader_scope = ?1",
            params![OPERATOR_READER_SCOPE],
        )
        .await
    {
        Ok(mut rows) => {
            while let Some(row) = rows.next().await.map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("read notification reads failed: {e}"),
            })? {
                if let (Ok(id), Ok(read_at)) = (row.get::<String>(0), row.get::<i64>(1)) {
                    if !id.is_empty() && read_at > 0 {
                        read_map.insert(id, read_at);
                    }
                }
            }
        }
        Err(err) if is_no_such_table(&err.to_string()) => {}
        Err(err) => {
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("query notification reads failed: {err}"),
            });
        }
    }

    let mut name_by_agent: HashMap<String, String> = HashMap::new();
    let mut id_by_name: HashMap<String, String> = HashMap::new();
    if let Ok(mut rows) = state
        .store
        .identity_conn()
        .query("SELECT agent_id, name FROM agents", ())
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let (Ok(aid), Ok(Some(name))) = (row.get::<String>(0), row.get::<Option<String>>(1))
            {
                let trimmed = name.trim().to_string();
                if !trimmed.is_empty() {
                    id_by_name.insert(trimmed.to_ascii_lowercase(), aid.clone());
                    name_by_agent.insert(aid, trimmed);
                }
            }
        }
    }

    struct RawNotif {
        id: String,
        message_id: Option<String>,
        source: Option<String>,
        target_json: Option<String>,
        summary: Option<String>,
        body: String,
        created_at: i64,
    }
    let mut raw_notifs: Vec<RawNotif> = Vec::new();
    let mut notif_message_ids: HashSet<String> = HashSet::new();
    let mut notif_cursor_ts = before;
    let mut notif_cursor_id = before_id.clone();
    let mut notif_matches: usize = 0;
    let mut notif_exhausted = false;
    let mut notif_table_exists = true;
    let mut notif_last_watermark: Option<(i64, String)> = None;
    for _ in 0..max_scan_pages {
        let notif_query = match (notif_cursor_ts, notif_cursor_id.as_deref()) {
            (Some(b), Some(bid)) => {
                state
                    .store
                    .identity_conn()
                    .query(
                        "SELECT notification_id, message_id, source, target_json, summary, body, created_at \
                         FROM gateway_notifications \
                         WHERE (created_at < ?1 OR (created_at = ?1 AND notification_id < ?2)) \
                         ORDER BY created_at DESC, notification_id DESC \
                         LIMIT ?3",
                        params![b, bid, max_scan_rows],
                    )
                    .await
            }
            (Some(b), None) => {
                state
                    .store
                    .identity_conn()
                    .query(
                        "SELECT notification_id, message_id, source, target_json, summary, body, created_at \
                         FROM gateway_notifications \
                         WHERE created_at < ?1 \
                         ORDER BY created_at DESC, notification_id DESC \
                         LIMIT ?2",
                        params![b, max_scan_rows],
                    )
                    .await
            }
            (None, _) => {
                state
                    .store
                    .identity_conn()
                    .query(
                        "SELECT notification_id, message_id, source, target_json, summary, body, created_at \
                         FROM gateway_notifications \
                         ORDER BY created_at DESC, notification_id DESC \
                         LIMIT ?1",
                        params![max_scan_rows],
                    )
                    .await
            }
        };
        let mut page_rows: usize = 0;
        let mut last_ts: Option<i64> = None;
        let mut last_id: Option<String> = None;
        match notif_query {
            Ok(mut rows) => {
                while let Some(row) = rows.next().await.map_err(|e| ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!("read notification row failed: {e}"),
                })? {
                    page_rows += 1;
                    let id: String = row.get(0).unwrap_or_default();
                    let message_id = opt_non_empty(row.get::<Option<String>>(1).unwrap_or(None));
                    let source = opt_non_empty(row.get::<Option<String>>(2).unwrap_or(None));
                    let created_at = row.get::<Option<i64>>(6).unwrap_or(None).unwrap_or(0);
                    last_ts = Some(created_at);
                    last_id = Some(id.clone());
                    if let Some(ref mid) = message_id {
                        notif_message_ids.insert(mid.clone());
                    }
                    let source_ok = filter_source
                        .as_deref()
                        .map(|s| source.as_deref() == Some(s))
                        .unwrap_or(true);
                    if source_ok {
                        notif_matches += 1;
                    }
                    raw_notifs.push(RawNotif {
                        id,
                        message_id,
                        source,
                        target_json: opt_non_empty(row.get::<Option<String>>(3).unwrap_or(None)),
                        summary: opt_non_empty(row.get::<Option<String>>(4).unwrap_or(None)),
                        body: row
                            .get::<Option<String>>(5)
                            .unwrap_or(None)
                            .unwrap_or_default(),
                        created_at,
                    });
                }
            }
            Err(err) if is_no_such_table(&err.to_string()) => {
                notif_table_exists = false;
                notif_exhausted = true;
                break;
            }
            Err(err) => {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!("query notifications failed: {err}"),
                });
            }
        }
        if let (Some(ts), Some(id)) = (last_ts, last_id.clone()) {
            notif_last_watermark = Some((ts, id));
        }
        if page_rows < max_scan_rows as usize {
            notif_exhausted = true;
            break;
        }
        let has_extra_filter = filter_source.is_some()
            || filter_agent_id.is_some()
            || filter_needs_attention.is_some();
        if !has_extra_filter
            || (filter_source.is_some()
                && filter_agent_id.is_none()
                && filter_needs_attention.is_none()
                && notif_matches > limit)
        {
            break;
        }
        let (Some(ts), Some(id)) = (last_ts, last_id) else {
            notif_exhausted = true;
            break;
        };
        notif_cursor_ts = Some(ts);
        notif_cursor_id = Some(id);
    }

    #[derive(Clone)]
    struct DeliverySummary {
        recipient_agent_id: Option<String>,
        recipient_session_id: Option<String>,
        state: &'static str,
        error: Option<String>,
        rank: u8,
        ts: i64,
    }
    let mut delivery_by_msg: HashMap<String, DeliverySummary> = HashMap::new();
    let mut delivery_by_pair: HashMap<(String, String), DeliverySummary> = HashMap::new();
    match state
        .store
        .identity_conn()
        .query(
            "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, created_at, updated_at \
             FROM delivery_obligations",
            (),
        )
        .await
    {
        Ok(mut rows) => {
            while let Ok(Some(row)) = rows.next().await {
                let Ok(mid) = row.get::<String>(0) else {
                    continue;
                };
                if !notif_message_ids.contains(&mid) {
                    continue;
                }
                let recipient_agent_id = opt_non_empty(row.get::<Option<String>>(1).unwrap_or(None));
                let recipient_session_id =
                    opt_non_empty(row.get::<Option<String>>(2).unwrap_or(None));
                let raw_state = row.get::<Option<String>>(3).unwrap_or(None).unwrap_or_default();
                let error_raw = row.get::<Option<String>>(4).unwrap_or(None);
                let error = extract_short_delivery_error(error_raw.as_deref());
                let state_norm = normalize_delivery_state(&raw_state);
                let rank = delivery_state_rank(state_norm);
                let created_at = row.get::<Option<i64>>(5).unwrap_or(None).unwrap_or(0);
                let updated_at = row.get::<Option<i64>>(6).unwrap_or(None).unwrap_or(created_at);
                let summary = DeliverySummary {
                    recipient_agent_id: recipient_agent_id.clone(),
                    recipient_session_id,
                    state: state_norm,
                    error,
                    rank,
                    ts: updated_at,
                };
                let replace = delivery_by_msg
                    .get(&mid)
                    .map(|prev| rank < prev.rank || (rank == prev.rank && updated_at > prev.ts))
                    .unwrap_or(true);
                if replace {
                    delivery_by_msg.insert(mid.clone(), summary.clone());
                }
                if let Some(aid) = recipient_agent_id {
                    let pair_key = (mid, aid);
                    let replace_pair = delivery_by_pair
                        .get(&pair_key)
                        .map(|prev| rank < prev.rank || (rank == prev.rank && updated_at > prev.ts))
                        .unwrap_or(true);
                    if replace_pair {
                        delivery_by_pair.insert(pair_key, summary);
                    }
                }
            }
        }
        Err(err) if is_no_such_table(&err.to_string()) => {}
        Err(err) => {
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("query deliveries failed: {err}"),
            });
        }
    }

    struct FeedEntry {
        when: i64,
        id: String,
        kind: &'static str,
        source: Option<String>,
        agent_id: Option<String>,
        seen: bool,
        delivery_state: &'static str,
        json: Value,
    }
    let mut entries: Vec<FeedEntry> = Vec::new();

    for n in raw_notifs {
        let target_val = parse_target_json(n.target_json.as_deref());
        let topic = target_val
            .as_ref()
            .and_then(|v| v.get("topic"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let thread_id = target_val
            .as_ref()
            .and_then(|v| v.get("threadId").or_else(|| v.get("thread")))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let explicit_agent_id = target_val
            .as_ref()
            .and_then(|v| v.get("agentId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                target_val
                    .as_ref()
                    .and_then(|v| v.get("name"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|name| id_by_name.get(&name.to_ascii_lowercase()).cloned())
            });
        let matched = n.message_id.as_deref().and_then(|m| {
            explicit_agent_id
                .as_deref()
                .and_then(|aid| delivery_by_pair.get(&(m.to_string(), aid.to_string())))
                .or_else(|| delivery_by_msg.get(m))
        });
        let mut agent_id = explicit_agent_id
            .or_else(|| matched.and_then(|d| d.recipient_agent_id.clone()));
        let mut agent_name = target_val
            .as_ref()
            .and_then(|v| v.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if agent_id.is_none() {
            if let Some(ref name) = agent_name {
                agent_id = id_by_name.get(&name.to_ascii_lowercase()).cloned();
            }
        }
        if agent_name.is_none() {
            if let Some(ref aid) = agent_id {
                agent_name = name_by_agent.get(aid).cloned();
            }
        }
        let session_id = matched.and_then(|d| d.recipient_session_id.clone());
        let target_kind = if thread_id.is_some() {
            "thread"
        } else if agent_id.is_some() || agent_name.is_some() {
            "agent"
        } else {
            "dm"
        };
        let state_norm = matched.map(|d| d.state).unwrap_or("delivered");
        let retryable =
            n.message_id.is_some() && (state_norm == "error" || state_norm == "unknown");
        let read_at = read_map.get(&n.id).copied();
        let seen = read_at.is_some();
        let item = json!({
            "id": n.id,
            "kind": "notification",
            "source": n.source,
            "topic": topic,
            "summary": n.summary,
            "body": bound_text(&n.body, MAX_NOTIFICATION_BODY_CHARS),
            "when": n.created_at,
            "targetKind": target_kind,
            "agentId": agent_id,
            "agentName": agent_name,
            "sessionId": session_id,
            "threadId": thread_id,
            "node": Value::Null,
            "deliveryState": state_norm,
            "deliveryError": matched.and_then(|d| d.error.clone()),
            "retryable": retryable,
            "messageId": n.message_id,
            "readAt": read_at,
            "seen": seen,
        });
        entries.push(FeedEntry {
            when: n.created_at,
            id: n.id,
            kind: "notification",
            source: n.source,
            agent_id,
            seen,
            delivery_state: state_norm,
            json: item,
        });
    }

    struct RawDeliveryFailure {
        message_id: String,
        raw_agent: Option<String>,
        session_id: Option<String>,
        state_norm: &'static str,
        error: Option<String>,
        attempted_at: Option<i64>,
        settled_at: Option<i64>,
    }
    let mut notif_exists_cache: HashMap<String, bool> = notif_message_ids
        .iter()
        .map(|mid| (mid.clone(), true))
        .collect();
    let mut raw_failures: Vec<RawDeliveryFailure> = Vec::new();
    let mut fail_cursor_ts = before;
    let mut fail_cursor_id = before_id.clone();
    let mut fail_exhausted = false;
    let mut fail_last_watermark: Option<(i64, String)> = None;
    let mut fail_matches: usize = 0;
    const DERIVED_ID_SQL: &str = "('df:' || message_id || ':' || COALESCE(NULLIF(recipient_agent_id, ''), NULLIF(recipient_runtime_id, ''), 'unknown'))";
    for _ in 0..max_scan_pages {
        let fail_query = match (fail_cursor_ts, fail_cursor_id.as_deref()) {
            (Some(b), Some(bid)) => {
                let sql = format!(
                    "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, \
                            created_at, updated_at, {DERIVED_ID_SQL} AS derived_id \
                     FROM delivery_obligations \
                     WHERE state IN ('error', 'unknown', 'failed') \
                       AND (COALESCE(updated_at, created_at, 0) < ?1 \
                         OR (COALESCE(updated_at, created_at, 0) = ?1 AND {DERIVED_ID_SQL} < ?2)) \
                     ORDER BY COALESCE(updated_at, created_at, 0) DESC, derived_id DESC \
                     LIMIT ?3"
                );
                state
                    .store
                    .identity_conn()
                    .query(&sql, params![b, bid, max_scan_rows])
                    .await
            }
            (Some(b), None) => {
                let sql = format!(
                    "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, \
                            created_at, updated_at, {DERIVED_ID_SQL} AS derived_id \
                     FROM delivery_obligations \
                     WHERE state IN ('error', 'unknown', 'failed') \
                       AND COALESCE(updated_at, created_at, 0) < ?1 \
                     ORDER BY COALESCE(updated_at, created_at, 0) DESC, derived_id DESC \
                     LIMIT ?2"
                );
                state
                    .store
                    .identity_conn()
                    .query(&sql, params![b, max_scan_rows])
                    .await
            }
            (None, _) => {
                let sql = format!(
                    "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, \
                            created_at, updated_at, {DERIVED_ID_SQL} AS derived_id \
                     FROM delivery_obligations \
                     WHERE state IN ('error', 'unknown', 'failed') \
                     ORDER BY COALESCE(updated_at, created_at, 0) DESC, derived_id DESC \
                     LIMIT ?1"
                );
                state
                    .store
                    .identity_conn()
                    .query(&sql, params![max_scan_rows])
                    .await
            }
        };
        let mut page_rows: usize = 0;
        let mut last_key: Option<(i64, String)> = None;
        match fail_query {
            Ok(mut rows) => {
                while let Some(row) = rows.next().await.map_err(|e| ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!("read delivery failure row failed: {e}"),
                })? {
                    page_rows += 1;
                    let raw_mid = opt_non_empty(row.get::<Option<String>>(0).unwrap_or(None));
                    let raw_agent = opt_non_empty(row.get::<Option<String>>(1).unwrap_or(None));
                    let session_id = opt_non_empty(row.get::<Option<String>>(2).unwrap_or(None));
                    let error_raw = row.get::<Option<String>>(4).unwrap_or(None);
                    let error = extract_short_delivery_error(error_raw.as_deref());
                    let attempted_at = row.get::<Option<i64>>(5).unwrap_or(None);
                    let settled_at = row.get::<Option<i64>>(6).unwrap_or(None);
                    let when_key = settled_at.or(attempted_at).unwrap_or(0);
                    let Some(message_id) = raw_mid else {
                        continue;
                    };
                    let derived_id = row
                        .get::<Option<String>>(7)
                        .unwrap_or(None)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| {
                            delivery_failure_item_id(
                                &message_id,
                                raw_agent.as_deref(),
                                session_id.as_deref(),
                            )
                        });
                    last_key = Some((when_key, derived_id.clone()));
                    let cached_hit = notif_exists_cache.get(&message_id).copied();
                    let has_notification = if let Some(cached) = cached_hit {
                        cached
                    } else if !notif_table_exists {
                        false
                    } else {
                        match state
                            .store
                            .identity_conn()
                            .query(
                                "SELECT 1 FROM gateway_notifications WHERE message_id = ?1 LIMIT 1",
                                params![message_id.as_str()],
                            )
                            .await
                        {
                            Ok(mut exists_rows) => {
                                let found = exists_rows
                                    .next()
                                    .await
                                    .map_err(|e| ContractError {
                                        code: codes::INTERNAL_ERROR,
                                        message: format!(
                                            "check notification existence failed: {e}"
                                        ),
                                    })?
                                    .is_some();
                                notif_exists_cache.insert(message_id.clone(), found);
                                found
                            }
                            Err(err) if is_no_such_table(&err.to_string()) => {
                                notif_table_exists = false;
                                false
                            }
                            Err(err) => {
                                return Err(ContractError {
                                    code: codes::INTERNAL_ERROR,
                                    message: format!("check notification existence failed: {err}"),
                                });
                            }
                        }
                    };
                    if has_notification {
                        continue;
                    }
                    let raw_state = row
                        .get::<Option<String>>(3)
                        .unwrap_or(None)
                        .unwrap_or_default();
                    let agent_ok = filter_agent_id
                        .as_deref()
                        .map(|aid| {
                            raw_agent.as_deref().filter(|s| !s.starts_with("session:")) == Some(aid)
                        })
                        .unwrap_or(true);
                    if agent_ok {
                        fail_matches += 1;
                    }
                    raw_failures.push(RawDeliveryFailure {
                        message_id,
                        raw_agent,
                        session_id,
                        state_norm: normalize_delivery_state(&raw_state),
                        error,
                        attempted_at,
                        settled_at,
                    });
                }
            }
            Err(err) if is_no_such_table(&err.to_string()) => {
                fail_exhausted = true;
                break;
            }
            Err(err) => {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!("query delivery failures failed: {err}"),
                });
            }
        }
        if let Some((ts, ref did)) = last_key {
            fail_last_watermark = Some((ts, did.clone()));
        }
        if page_rows < max_scan_rows as usize {
            fail_exhausted = true;
            break;
        }
        let has_extra_filter = filter_source.is_some()
            || filter_agent_id.is_some()
            || filter_needs_attention.is_some();
        if !has_extra_filter
            || (filter_agent_id.is_some()
                && filter_source.is_none()
                && filter_needs_attention.is_none()
                && fail_matches > limit)
        {
            break;
        }
        let Some((next_ts, next_id)) = last_key else {
            fail_exhausted = true;
            break;
        };
        fail_cursor_ts = Some(next_ts);
        fail_cursor_id = Some(next_id);
    }

    struct MsgMeta {
        kind: Option<String>,
        from_name: Option<String>,
        to_name: Option<String>,
        to_agent_id: Option<String>,
        thread_id: Option<String>,
        topic: Option<String>,
        summary: Option<String>,
        body: String,
        created_at: i64,
    }
    let mut msg_by_id: HashMap<String, MsgMeta> = HashMap::new();
    for f in &raw_failures {
        if msg_by_id.contains_key(&f.message_id) {
            continue;
        }
        let mut found: Option<MsgMeta> = None;
        for (conn, sql) in [
            (
                &state.store.conn,
                "SELECT kind, from_name, to_name, to_agent_id, thread_id, topic, summary, body, created_at \
                 FROM messages WHERE message_id = ?1 LIMIT 1",
            ),
            (
                &state.store.identity_conn(),
                "SELECT kind, from_name, to_name, to_agent_id, thread_id, topic, summary, body, created_at \
                 FROM core_non_thread_messages WHERE message_id = ?1 LIMIT 1",
            ),
            (
                &state.store.identity_conn(),
                "SELECT kind, from_name, to_name, to_agent_id, thread_id, topic, summary, body, created_at \
                 FROM core_thread_messages WHERE message_id = ?1 LIMIT 1",
            ),
        ] {
            if let Ok(mut rows) = conn.query(sql, params![f.message_id.clone()]).await {
                if let Ok(Some(row)) = rows.next().await {
                    found = Some(MsgMeta {
                        kind: opt_non_empty(row.get::<Option<String>>(0).unwrap_or(None)),
                        from_name: opt_non_empty(row.get::<Option<String>>(1).unwrap_or(None)),
                        to_name: opt_non_empty(row.get::<Option<String>>(2).unwrap_or(None)),
                        to_agent_id: opt_non_empty(row.get::<Option<String>>(3).unwrap_or(None)),
                        thread_id: opt_non_empty(row.get::<Option<String>>(4).unwrap_or(None)),
                        topic: opt_non_empty(row.get::<Option<String>>(5).unwrap_or(None)),
                        summary: opt_non_empty(row.get::<Option<String>>(6).unwrap_or(None)),
                        body: row.get::<Option<String>>(7).unwrap_or(None).unwrap_or_default(),
                        created_at: row.get::<Option<i64>>(8).unwrap_or(None).unwrap_or(0),
                    });
                    break;
                }
            }
        }
        if let Some(meta) = found {
            msg_by_id.insert(f.message_id.clone(), meta);
        }
    }

    for f in raw_failures {
        let message_id = f.message_id;
        let raw_agent = f.raw_agent;
        let session_id = f.session_id;
        let state_norm = f.state_norm;
        let delivery_error = f.error;
        let attempted_at = f.attempted_at;
        let settled_at = f.settled_at;
        let id = delivery_failure_item_id(&message_id, raw_agent.as_deref(), session_id.as_deref());
        let msg = msg_by_id.get(&message_id);
        let msg_kind = msg.and_then(|m| m.kind.as_deref());
        let from_name = msg.and_then(|m| m.from_name.clone());
        let to_name = msg.and_then(|m| m.to_name.clone());
        let to_agent_id = msg.and_then(|m| m.to_agent_id.clone());
        let thread_id = msg.and_then(|m| m.thread_id.clone());
        let topic = msg.and_then(|m| m.topic.clone());
        let summary = msg.and_then(|m| m.summary.clone());
        let body = msg.map(|m| m.body.as_str()).unwrap_or("");
        let msg_created_at = msg.map(|m| m.created_at).unwrap_or(0);

        let agent_id = raw_agent
            .filter(|s| !s.starts_with("session:"))
            .or(to_agent_id);
        let agent_name = agent_id
            .as_deref()
            .and_then(|aid| name_by_agent.get(aid).cloned())
            .or(to_name);
        let target_kind = if thread_id.is_some() || msg_kind == Some("thread") {
            "thread"
        } else if msg_kind == Some("dm") {
            "dm"
        } else if session_id.is_some() && agent_id.is_none() {
            "session"
        } else {
            "agent"
        };
        let when = settled_at.or(attempted_at).unwrap_or(msg_created_at);
        let summary_out = summary
            .or_else(|| {
                agent_name
                    .as_deref()
                    .map(|n| format!("Delivery failed to {n}"))
            })
            .unwrap_or_else(|| "Delivery failed".to_string());
        let source = from_name.unwrap_or_else(|| "nexus".to_string());
        let read_at = read_map.get(&id).copied();
        let seen = read_at.is_some();
        let item = json!({
            "id": id,
            "kind": "delivery_failure",
            "source": source,
            "topic": topic,
            "summary": summary_out,
            "body": bound_text(body, MAX_NOTIFICATION_BODY_CHARS),
            "when": when,
            "targetKind": target_kind,
            "agentId": agent_id,
            "agentName": agent_name,
            "sessionId": session_id,
            "threadId": thread_id,
            "node": Value::Null,
            "deliveryState": state_norm,
            "deliveryError": delivery_error,
            "retryable": true,
            "messageId": message_id,
            "readAt": read_at,
            "seen": seen,
        });
        entries.push(FeedEntry {
            when,
            id,
            kind: "delivery_failure",
            source: Some(source),
            agent_id,
            seen,
            delivery_state: state_norm,
            json: item,
        });
    }

    entries.sort_by(|a, b| b.when.cmp(&a.when).then_with(|| b.id.cmp(&a.id)));

    let mut unread: usize = 0;
    let mut needs_attention_count: usize = 0;
    let mut notif_count: usize = 0;
    let mut failure_count: usize = 0;
    for entry in &entries {
        if entry.kind == "notification" {
            notif_count += 1;
        } else {
            failure_count += 1;
        }
        if !entry.seen {
            unread += 1;
        }
        if needs_attention(entry.seen, entry.delivery_state) {
            needs_attention_count += 1;
        }
    }

    let filtered: Vec<&FeedEntry> = entries
        .iter()
        .filter(|entry| {
            if let Some(b) = before {
                let before_ok = match before_id.as_deref() {
                    Some(bid) => (entry.when, entry.id.as_str()) < (b, bid),
                    None => entry.when < b,
                };
                if !before_ok {
                    return false;
                }
            }
            if let Some(ref aid) = filter_agent_id {
                if entry.agent_id.as_deref() != Some(aid.as_str()) {
                    return false;
                }
            }
            if let Some(ref src) = filter_source {
                if entry.source.as_deref() != Some(src.as_str()) {
                    return false;
                }
            }
            if let Some(ref k) = filter_kind {
                if entry.kind != k.as_str() {
                    return false;
                }
            }
            if let Some(want) = filter_needs_attention {
                if needs_attention(entry.seen, entry.delivery_state) != want {
                    return false;
                }
            }
            true
        })
        .collect();

    let notif_capped = !notif_exhausted;
    let fail_capped = !fail_exhausted;
    let incomplete = notif_capped || fail_capped;
    let safe_watermark: Option<(i64, String)> = match (
        notif_capped.then_some(notif_last_watermark).flatten(),
        fail_capped.then_some(fail_last_watermark).flatten(),
    ) {
        (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    let safe_filtered: Vec<&FeedEntry> = match safe_watermark.as_ref() {
        Some((wm_ts, wm_id)) => filtered
            .iter()
            .copied()
            .filter(|e| (e.when, e.id.as_str()) >= (*wm_ts, wm_id.as_str()))
            .collect(),
        None => filtered,
    };

    let has_more_in_window = safe_filtered.len() > limit;
    let has_more = has_more_in_window || incomplete;
    let page: Vec<Value> = safe_filtered
        .iter()
        .take(limit)
        .map(|e| e.json.clone())
        .collect();
    let (next_before, next_before_id) = if has_more_in_window {
        match safe_filtered.get(limit.saturating_sub(1)) {
            Some(e) => (Some(e.when), Some(e.id.clone())),
            None => (None, None),
        }
    } else if incomplete {
        match safe_watermark {
            Some((wm_ts, wm_id)) => (Some(wm_ts), Some(wm_id)),
            None => (None, None),
        }
    } else {
        (None, None)
    };

    Ok(json!({
        "items": page,
        "nextBefore": next_before,
        "nextBeforeId": next_before_id,
        "hasMore": has_more,
        "incomplete": incomplete,
        "counts": {
            "unread": unread,
            "needsAttention": needs_attention_count,
            "byKind": {
                "notification": notif_count,
                "delivery_failure": failure_count,
            }
        }
    }))
}

/// Mark 1..=200 notification/delivery-failure feed items read in `gateway_notification_reads`.
pub(crate) async fn handle_notification_mark_read(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, ContractError> {
    require_operator_caller(caller, "notification.mark_read")?;
    let raw_ids = params
        .get("ids")
        .and_then(Value::as_array)
        .ok_or_else(|| ContractError {
            code: codes::INVALID_PARAMS,
            message: "ids must be an array of non-empty strings".into(),
        })?;
    let mut seen: HashSet<String> = HashSet::new();
    let mut unique_ids: Vec<String> = Vec::new();
    for val in raw_ids {
        if let Some(s) = val.as_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
                unique_ids.push(trimmed.to_string());
            }
        }
    }
    if unique_ids.is_empty() || unique_ids.len() > MAX_NOTIFICATION_READ_IDS {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: format!(
                "ids must contain between 1 and {MAX_NOTIFICATION_READ_IDS} non-empty identifiers"
            ),
        });
    }

    let read_at = now();
    let create_sql = "CREATE TABLE IF NOT EXISTS gateway_notification_reads (\
        item_id TEXT NOT NULL, \
        reader_scope TEXT NOT NULL, \
        read_at BIGINT NOT NULL, \
        PRIMARY KEY (item_id, reader_scope))";
    let upsert_sql = "INSERT INTO gateway_notification_reads (item_id, reader_scope, read_at) \
        VALUES (?1, ?2, ?3) \
        ON CONFLICT(item_id, reader_scope) DO UPDATE SET \
        read_at = CASE WHEN gateway_notification_reads.read_at > 0 \
            THEN gateway_notification_reads.read_at \
            ELSE excluded.read_at END";

    if let Some(ref plugin_db) = state.plugin_db {
        let mut stmts = Vec::with_capacity(unique_ids.len() + 1);
        stmts.push(SqlStatement::new(create_sql, vec![]));
        for id in &unique_ids {
            stmts.push(SqlStatement::new(
                upsert_sql,
                vec![
                    nexus_store::SqlParam::Text(id.clone()),
                    nexus_store::SqlParam::Text(OPERATOR_READER_SCOPE.to_string()),
                    nexus_store::SqlParam::Integer(read_at),
                ],
            ));
        }
        plugin_db
            .core_write_batch(stmts)
            .await
            .map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("mark notifications read failed: {e}"),
            })?;
    } else {
        let txn = state
            .store
            .begin_identity_write_txn("notification.mark_read")
            .await
            .map_err(|e| e.to_contract_error())?;
        let res: Result<(), nexus_common::NexusError> = async {
            txn.execute(create_sql, ()).await?;
            for id in &unique_ids {
                txn.execute(
                    upsert_sql,
                    params![id.clone(), OPERATOR_READER_SCOPE, read_at],
                )
                .await?;
            }
            Ok(())
        }
        .await;
        if let Err(err) = res {
            let _ = txn.rollback(&err).await;
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("mark notifications read failed: {err}"),
            });
        }
        txn.commit().await.map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("commit notification reads failed: {e}"),
        })?;
    }

    Ok(json!({
        "ok": true,
        "readAt": read_at,
        "markedIds": unique_ids,
    }))
}
