//! Session-brief view of jobs and automated notification sources per receiving agent.
//!
//! Unifies Nexus-managed jobs (`scheduled_jobs` + `scheduled_script_jobs`) with external
//! `nexus notify --source` senders in one list per receiver. Direct messages from agents
//! or humans never enter these tables and cannot be muted.

use std::collections::{BTreeMap, BTreeSet};

use nexus_contracts::Caller;
use nexus_store::repos::agents::Agents;
use nexus_store::repos::job_receiver_prefs::{
    utc_day_key, JobReceiverMuteRow, JobReceiverPrefs, JobReceiverStatRow, JOB_SILENCE_EXPIRY_MS,
};
use nexus_store::repos::scheduled_jobs::{ScheduledJobRow, ScheduledJobs};
use nexus_store::repos::sessions::Sessions;
use serde_json::{json, Value};

use crate::daemon::app::AppState;
use crate::daemon::jobs::{is_local_operator, now_ms};

const MAX_OTHER_RECEIVER_AGENTS: usize = 20;

/// Resolve a job/notify target string to a durable `AgentRow` consistently across brief lookup,
/// project resolution, stopped checks, mute checks, and delivery even without an active session.
/// Precedence:
/// 1. Exact durable `agent_id`
/// 2. Exact durable `name` (case-sensitive; global unique, or project-scoped if duplicate exact
///    names exist across projects; returns `None` if exact name is ambiguous)
/// 3. Exact session `name` (project-scoped, then global) backed by a durable `agent_id`
/// 4. Globally unique case-insensitive durable `name` (returns `None` when ambiguous across
///    casing/projects so project-specific callers cannot each claim a different match)
/// Thread targets (`thread:...`, `#...`) return `None`.
pub async fn resolve_durable_target_agent(
    state: &AppState,
    project: Option<&str>,
    target: &str,
) -> Option<nexus_store::types::AgentRow> {
    let trimmed = target.trim();
    if trimmed.is_empty() || trimmed.starts_with("thread:") || trimmed.starts_with('#') {
        return None;
    }
    let clean = trimmed.strip_prefix("agent:").unwrap_or(trimmed).trim();
    if clean.is_empty() {
        return None;
    }
    let agents = Agents::new(&state.store);
    if let Ok(Some(agent)) = agents.find_by_id(clean).await {
        return Some(agent);
    }
    let ci_matches = agents
        .find_all_by_name_case_insensitive(clean)
        .await
        .unwrap_or_default();
    let exact: Vec<_> = ci_matches
        .iter()
        .filter(|a| a.name.as_deref() == Some(clean))
        .cloned()
        .collect();
    if exact.len() == 1 {
        return exact.into_iter().next();
    }
    if exact.len() > 1 {
        if let Some(proj) = project {
            let scoped: Vec<_> = exact.into_iter().filter(|a| a.project == proj).collect();
            if scoped.len() == 1 {
                return scoped.into_iter().next();
            }
        }
        return None;
    }
    if let Some(proj) = project {
        if let Ok(Some(session)) = Sessions::new(&state.store).find_by_name(proj, clean).await {
            if let Some(aid) = session.agent_id {
                if let Ok(Some(agent)) = agents.find_by_id(&aid).await {
                    return Some(agent);
                }
            }
        }
    }
    if let Ok(Some(session)) = Sessions::new(&state.store)
        .find_by_name_any_project(clean)
        .await
    {
        if let Some(aid) = session.agent_id {
            if let Ok(Some(agent)) = agents.find_by_id(&aid).await {
                return Some(agent);
            }
        }
    }
    if ci_matches.len() == 1 {
        return ci_matches.into_iter().next();
    }
    None
}

/// Resolve a job/notify target string to an immutable `agent_id` when it addresses one agent.
/// Thread targets (`thread:...`, `#...`) return `None` because they are not single-agent receivers.
pub async fn resolve_target_agent_id(
    state: &AppState,
    project: &str,
    target: &str,
) -> Option<String> {
    if let Some(agent) = resolve_durable_target_agent(state, Some(project), target).await {
        return Some(agent.agent_id);
    }
    let trimmed = target.trim();
    if trimmed.is_empty() || trimmed.starts_with("thread:") || trimmed.starts_with('#') {
        return None;
    }
    let clean = trimmed.strip_prefix("agent:").unwrap_or(trimmed).trim();
    if clean.starts_with("a_") {
        return Some(clean.to_string());
    }
    None
}

/// Convert a Nexus scheduled job's schedule fields into the structured data shape expected by Lens.
pub fn schedule_object_for_job(job: &ScheduledJobRow) -> Value {
    match job.schedule_kind.as_str() {
        "interval" => match job.interval_secs {
            Some(secs) if secs > 0 => json!({ "every": secs }),
            _ => Value::Null,
        },
        "daily" => match (job.clock_hour, job.clock_minute) {
            (Some(h), Some(m)) => json!({
                "at": [format!("{h:02}:{m:02}")],
                "tz": job.time_zone,
            }),
            _ => Value::Null,
        },
        "weekly" => match (job.clock_hour, job.clock_minute) {
            (Some(h), Some(m)) => json!({
                "at": [format!("{h:02}:{m:02}")],
                "tz": job.time_zone,
                "days": job.weekdays,
            }),
            _ => Value::Null,
        },
        "event" | "continuous" => json!({ "when": "event" }),
        "once" => match job.run_at_ms {
            Some(ms) => json!({ "at": [ms.to_string()], "tz": job.time_zone }),
            None => Value::Null,
        },
        _ => Value::Null,
    }
}

fn format_failure(stat: Option<&JobReceiverStatRow>) -> Value {
    let Some(s) = stat else {
        return Value::Null;
    };
    if s.failure_consecutive_count <= 0 {
        return Value::Null;
    }
    let Some(reason) = s.failure_last_reason.as_deref() else {
        return Value::Null;
    };
    json!({
        "since": s.failure_since_ms.unwrap_or(s.last_seen_at_ms),
        "consecutiveCount": s.failure_consecutive_count,
        "lastReason": reason,
    })
}

fn delivered_today_for_stat(stat: Option<&JobReceiverStatRow>, today_key: &str) -> i64 {
    let Some(s) = stat else {
        return 0;
    };
    if s.delivered_day == today_key {
        s.delivered_today
    } else {
        0
    }
}

fn summary_for_job(job: &ScheduledJobRow) -> String {
    let msg = job.message.trim();
    if !msg.is_empty() {
        return msg.chars().take(240).collect();
    }
    match job.kind.as_str() {
        "watcher" => "Watches a running command and reports matching lines.".to_string(),
        "script" => "Runs a scheduled command and reports results.".to_string(),
        _ => String::new(),
    }
}

async fn build_other_receivers(
    prefs: &JobReceiverPrefs<'_>,
    source: &str,
    current_agent_id: &str,
    known_job_receiver: Option<&str>,
) -> Result<Value, String> {
    let stats = prefs
        .list_stats_for_source(source)
        .await
        .map_err(|e| e.to_string())?;
    let mutes = prefs
        .list_mutes_for_source(source)
        .await
        .map_err(|e| e.to_string())?;

    let mut muted_map: BTreeMap<String, bool> = BTreeMap::new();
    for m in &mutes {
        muted_map.insert(m.agent_id.clone(), m.muted);
    }
    let mut receivers: BTreeSet<String> = BTreeSet::new();
    for s in &stats {
        receivers.insert(s.agent_id.clone());
    }
    for m in &mutes {
        receivers.insert(m.agent_id.clone());
    }
    if let Some(aid) = known_job_receiver {
        receivers.insert(aid.to_string());
    }
    receivers.remove(current_agent_id);

    let total = receivers.len();
    let mut muted_count = 0usize;
    let mut agents = Vec::new();
    for aid in receivers {
        let is_muted = muted_map.get(&aid).copied().unwrap_or(false);
        if is_muted {
            muted_count += 1;
        }
        if agents.len() < MAX_OTHER_RECEIVER_AGENTS {
            agents.push(json!({
                "agentId": aid,
                "muted": is_muted,
            }));
        }
    }
    Ok(json!({
        "total": total,
        "mutedCount": muted_count,
        "agents": agents,
    }))
}

fn require_nonempty_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, String> {
    params
        .get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("{key} is required"))
}

async fn caller_can_view_agent(state: &AppState, caller: &Caller, agent_id: &str) -> bool {
    if is_local_operator(state, caller).await {
        return true;
    }
    caller.agent_id.as_ref().map(|id| id.0.as_str()) == Some(agent_id)
}

/// `jobs.for_agent` `{ agentId }` -> `{ agentId, items }`.
pub async fn rpc_jobs_for_agent(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
    let agent_id = require_nonempty_str(params, "agentId")?;
    if !caller_can_view_agent(state, caller, agent_id).await {
        return Err("forbidden".into());
    }
    let now = now_ms();
    let today_key = utc_day_key(now);
    let cutoff = now.saturating_sub(JOB_SILENCE_EXPIRY_MS);

    let prefs = JobReceiverPrefs::new(&state.store);
    let stats_rows = prefs
        .list_stats_for_agent(agent_id)
        .await
        .map_err(|e| e.to_string())?;
    let mute_rows = prefs
        .list_mutes_for_agent(agent_id)
        .await
        .map_err(|e| e.to_string())?;

    let mut stats_by_source: BTreeMap<String, JobReceiverStatRow> = BTreeMap::new();
    for s in stats_rows {
        stats_by_source.insert(s.source.clone(), s);
    }
    let mut mutes_by_source: BTreeMap<String, JobReceiverMuteRow> = BTreeMap::new();
    for m in mute_rows {
        mutes_by_source.insert(m.source.clone(), m);
    }

    let all_jobs = ScheduledJobs::new(&state.store)
        .list()
        .await
        .map_err(|e| e.to_string())?;
    let mut jobs_by_id: BTreeMap<String, (ScheduledJobRow, Option<String>)> = BTreeMap::new();
    for job in all_jobs {
        let resolved_target = resolve_target_agent_id(state, &caller.project, &job.target).await;
        let targets_agent = resolved_target.as_deref() == Some(agent_id);
        let has_history =
            stats_by_source.contains_key(&job.id) || mutes_by_source.contains_key(&job.id);
        if targets_agent || has_history {
            jobs_by_id.insert(job.id.clone(), (job, resolved_target));
        }
    }

    let mut candidate_sources: BTreeSet<String> = BTreeSet::new();
    for id in jobs_by_id.keys() {
        candidate_sources.insert(id.clone());
    }
    for source in stats_by_source.keys() {
        candidate_sources.insert(source.clone());
    }

    let mut items = Vec::new();
    for source in candidate_sources {
        let stat = stats_by_source.get(&source);
        let mute = mutes_by_source.get(&source);
        let job_entry = jobs_by_id.get(&source);

        // Sources silent for > 30 days leave the list while keeping their mute row in DB.
        let last_seen = stat
            .map(|s| s.last_seen_at_ms)
            .or_else(|| job_entry.map(|(j, _)| j.updated_at_ms))
            .unwrap_or(0);
        if last_seen > 0 && last_seen < cutoff {
            continue;
        }

        let enabled = !mute.is_some_and(|m| m.muted);
        let muted_by = mute.and_then(|m| if m.muted { m.muted_by.clone() } else { None });
        let muted_at = mute.and_then(|m| if m.muted { m.muted_at_ms } else { None });

        let known_job_receiver = job_entry
            .and_then(|(_, aid)| aid.as_deref())
            .filter(|aid| *aid == agent_id);
        let other_receivers =
            build_other_receivers(&prefs, &source, agent_id, known_job_receiver).await?;

        if let Some((job, resolved_target)) = job_entry {
            let still_targets_agent = resolved_target.as_deref() == Some(agent_id);
            if still_targets_agent {
                items.push(json!({
                    "source": source,
                    "kind": "nexus_job",
                    "fromOutside": false,
                    "title": job.name,
                    "summary": summary_for_job(job),
                    "schedule": schedule_object_for_job(job),
                    "nextRunAt": job.next_run_at_ms,
                    "paused": !job.enabled,
                    "provenSender": true,
                    "enabled": enabled,
                    "mutedBy": muted_by,
                    "mutedAt": muted_at,
                    "lastDeliveredAt": stat.and_then(|s| s.last_delivered_at_ms),
                    "deliveredToday": delivered_today_for_stat(stat, &today_key),
                    "failure": format_failure(stat),
                    "otherReceivers": other_receivers,
                    "lastSeenAt": stat.map(|s| s.last_seen_at_ms).or(job.last_run_at_ms),
                }));
            } else if let Some(s) = stat {
                // Job was retargeted away from this agent: expose only this agent's own
                // delivery history so the new target's title, message, or schedule never leak.
                let title = s.title.clone().unwrap_or_else(|| source.clone());
                let summary = s.summary.clone().unwrap_or_default();
                items.push(json!({
                    "source": source,
                    "kind": "nexus_job",
                    "fromOutside": false,
                    "title": title,
                    "summary": summary,
                    "schedule": Value::Null,
                    "nextRunAt": Value::Null,
                    "paused": false,
                    "provenSender": s.proven_sender,
                    "enabled": enabled,
                    "mutedBy": muted_by,
                    "mutedAt": muted_at,
                    "lastDeliveredAt": s.last_delivered_at_ms,
                    "deliveredToday": delivered_today_for_stat(Some(s), &today_key),
                    "failure": format_failure(Some(s)),
                    "otherReceivers": other_receivers,
                    "lastSeenAt": s.last_seen_at_ms,
                }));
            }
        } else if let Some(s) = stat {
            let title = s.title.clone().unwrap_or_else(|| source.clone());
            let summary = s.summary.clone().unwrap_or_default();
            items.push(json!({
                "source": source,
                "kind": s.kind,
                "fromOutside": s.from_outside,
                "title": title,
                "summary": summary,
                "schedule": Value::Null,
                "nextRunAt": Value::Null,
                "paused": false,
                "provenSender": s.proven_sender,
                "enabled": enabled,
                "mutedBy": muted_by,
                "mutedAt": muted_at,
                "lastDeliveredAt": s.last_delivered_at_ms,
                "deliveredToday": delivered_today_for_stat(Some(s), &today_key),
                "failure": format_failure(Some(s)),
                "otherReceivers": other_receivers,
                "lastSeenAt": s.last_seen_at_ms,
            }));
        }
    }

    Ok(json!({
        "agentId": agent_id,
        "items": items,
    }))
}

/// `jobs.set_muted` `{ source, agentId, enabled }` — operator only, refuses agents.
pub async fn rpc_jobs_set_muted(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
    if !is_local_operator(state, caller).await {
        return Err("forbidden".into());
    }
    let source = require_nonempty_str(params, "source")?;
    let agent_id = require_nonempty_str(params, "agentId")?;
    let enabled = params
        .get("enabled")
        .and_then(|v| v.as_bool())
        .ok_or_else(|| "enabled boolean is required".to_string())?;
    let now = now_ms();
    let actor = if caller.name.trim().is_empty() {
        "operator"
    } else {
        caller.name.trim()
    };
    let row = JobReceiverPrefs::new(&state.store)
        .set_enabled(source, agent_id, enabled, actor, now)
        .await
        .map_err(|e| e.to_string())?;
    state
        .core_events
        .publish_jobs_updated(agent_id, source, "muted_changed", now);
    Ok(json!({
        "source": row.source,
        "agentId": row.agent_id,
        "enabled": !row.muted,
        "mutedBy": row.muted_by,
        "mutedAt": row.muted_at_ms,
    }))
}

/// `jobs.recent_messages` `{ source, agentId, limit?: 10 }` -> `{ source, agentId, messages }`.
pub async fn rpc_jobs_recent_messages(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
    let source = require_nonempty_str(params, "source")?;
    let agent_id = require_nonempty_str(params, "agentId")?;
    if !caller_can_view_agent(state, caller, agent_id).await {
        return Err("forbidden".into());
    }
    let limit = params
        .get("limit")
        .and_then(|v| v.as_i64())
        .unwrap_or(10)
        .clamp(1, 20);
    let rows = JobReceiverPrefs::new(&state.store)
        .recent_messages(source, agent_id, limit)
        .await
        .map_err(|e| e.to_string())?;
    let messages: Vec<Value> = rows
        .into_iter()
        .map(|m| {
            let mut obj = json!({
                "id": m.message_id.unwrap_or(m.id),
                "at": m.at_ms,
                "text": m.text,
                "status": m.status,
            });
            if let Some(reason) = m.reason {
                if let Some(map) = obj.as_object_mut() {
                    map.insert("reason".to_string(), Value::String(reason));
                }
            }
            obj
        })
        .collect();
    Ok(json!({
        "source": source,
        "agentId": agent_id,
        "messages": messages,
    }))
}
