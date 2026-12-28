//! Core scheduled reminder jobs in Nexus daemon.
//!
//! Cross-platform (Linux, macOS, Windows), backed by `scheduled_jobs` and
//! `scheduled_job_runs` in `nexus.db`. Uses one single alarm (`tokio::select!`
//! on `earliest_due_ms` + `jobs_wake` notify — zero polling) and delivers
//! reminders directly through Nexus's existing message bus.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{Datelike, Days, LocalResult, NaiveTime, TimeZone, Utc, Weekday};
use chrono_tz::Tz;
use nexus_contracts::{Caller, Request, RequestId, Tier};
use nexus_store::repos::agent_runtimes::AgentRuntimes;
use nexus_store::repos::agents::Agents;
use nexus_store::repos::scheduled_jobs::{
    NewScheduledJob, NewScheduledJobRun, ScheduledJobRow, ScheduledJobs,
};
use regex::Regex;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::daemon::app::AppState;
use crate::daemon::routing;

const MAX_NAME_LEN: usize = 256;
const MAX_MESSAGE_LEN: usize = 8192;
const MIN_INTERVAL_SECS: i64 = 1;
const MISFIRE_GRACE_MS: i64 = 60_000;

fn credential_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)-----BEGIN [^-]*PRIVATE KEY-----|\bBearer\s+[\w.+/-]{8,}|\b(?:[\w-]*(?:token|password|secret|api[_-]?key|credential))\s*(?:=|:)\s*[\x22']?[^\s'\x22$]{4,}|(?:gh[pousr]_|github_pat_|sk-(?:proj-)?)[\w-]{16,}|\bAKIA[A-Z0-9]{16}\b",
        )
        .expect("valid credential regex")
    })
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn parse_time_zone(raw: &str) -> Result<Tz, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(chrono_tz::UTC);
    }
    trimmed
        .parse::<Tz>()
        .map_err(|_| format!("unknown time zone: {trimmed}"))
}

pub fn parse_weekday(code: &str) -> Result<Weekday, String> {
    match code.trim().to_ascii_lowercase().as_str() {
        "mon" | "monday" => Ok(Weekday::Mon),
        "tue" | "tues" | "tuesday" => Ok(Weekday::Tue),
        "wed" | "wednesday" => Ok(Weekday::Wed),
        "thu" | "thur" | "thurs" | "thursday" => Ok(Weekday::Thu),
        "fri" | "friday" => Ok(Weekday::Fri),
        "sat" | "saturday" => Ok(Weekday::Sat),
        "sun" | "sunday" => Ok(Weekday::Sun),
        other => Err(format!("unknown weekday: {other}")),
    }
}

pub fn canonical_weekday(wd: Weekday) -> &'static str {
    match wd {
        Weekday::Mon => "mon",
        Weekday::Tue => "tue",
        Weekday::Wed => "wed",
        Weekday::Thu => "thu",
        Weekday::Fri => "fri",
        Weekday::Sat => "sat",
        Weekday::Sun => "sun",
    }
}

pub fn validate_job_fields(name: &str, target: &str, message: &str) -> Result<(), String> {
    let name = name.trim();
    let target = target.trim();
    let message = message.trim();
    if name.is_empty() || name.len() > MAX_NAME_LEN {
        return Err("job name must be 1..=256 characters".into());
    }
    if target.is_empty() || target.len() > MAX_NAME_LEN {
        return Err("job target must be 1..=256 characters".into());
    }
    if message.is_empty() || message.len() > MAX_MESSAGE_LEN {
        return Err("job message must be 1..=8192 characters".into());
    }
    if name.chars().any(|c| (c as u32) < 32) || target.chars().any(|c| (c as u32) < 32) {
        return Err("job name and target cannot contain control characters".into());
    }
    if message
        .chars()
        .any(|c| (c as u32) < 32 && c != '\n' && c != '\t' && c != '\r')
    {
        return Err("job message contains invalid control characters".into());
    }
    if credential_regex().is_match(name) || credential_regex().is_match(message) {
        return Err("credentials or secrets cannot be stored in a scheduled job".into());
    }
    Ok(())
}

/// Computes the next fire timestamp (UTC epoch ms) strictly after `after_ms`.
pub fn compute_next_run_ms(job: &ScheduledJobRow, after_ms: i64) -> Result<Option<i64>, String> {
    let tz = parse_time_zone(&job.time_zone)?;
    match job.schedule_kind.as_str() {
        "once" => {
            let run_at = job
                .run_at_ms
                .ok_or_else(|| "once schedule requires runAtMs".to_string())?;
            if run_at > after_ms {
                Ok(Some(run_at))
            } else {
                Ok(None)
            }
        }
        "interval" => {
            let secs = job
                .interval_secs
                .ok_or_else(|| "interval schedule requires intervalSecs".to_string())?;
            if secs < MIN_INTERVAL_SECS {
                return Err(format!("intervalSecs must be >= {MIN_INTERVAL_SECS}"));
            }
            Ok(Some(after_ms.saturating_add(secs.saturating_mul(1000))))
        }
        "daily" | "weekly" => {
            let hour = job
                .clock_hour
                .ok_or_else(|| "daily/weekly schedule requires clockHour".to_string())?;
            let minute = job
                .clock_minute
                .ok_or_else(|| "daily/weekly schedule requires clockMinute".to_string())?;
            if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) {
                return Err("clockHour must be 0..=23 and clockMinute 0..=59".into());
            }
            let target_time = NaiveTime::from_hms_opt(hour as u32, minute as u32, 0)
                .ok_or_else(|| "invalid clock time".to_string())?;
            let allowed_days: Option<Vec<Weekday>> = if job.schedule_kind == "weekly" {
                if job.weekdays.is_empty() {
                    return Err("weekly schedule requires at least one weekday".into());
                }
                let mut days = Vec::with_capacity(job.weekdays.len());
                for code in &job.weekdays {
                    days.push(parse_weekday(code)?);
                }
                Some(days)
            } else {
                None
            };

            let after_utc = Utc
                .timestamp_millis_opt(after_ms)
                .single()
                .ok_or_else(|| "invalid timestamp".to_string())?;
            let local_now = after_utc.with_timezone(&tz);
            let base_date = local_now.date_naive();

            for offset in 0..=8u64 {
                let date = base_date
                    .checked_add_days(Days::new(offset))
                    .ok_or_else(|| "date overflow".to_string())?;
                if let Some(ref days) = allowed_days {
                    if !days.contains(&date.weekday()) {
                        continue;
                    }
                }
                let naive_dt = date.and_time(target_time);
                let zoned = match tz.from_local_datetime(&naive_dt) {
                    LocalResult::Single(dt) => dt,
                    LocalResult::Ambiguous(earliest, _) => earliest,
                    LocalResult::None => {
                        // DST spring-forward gap: advance by 1 hour to the next valid local instant.
                        let shifted = naive_dt + chrono::Duration::hours(1);
                        match tz.from_local_datetime(&shifted) {
                            LocalResult::Single(dt) => dt,
                            LocalResult::Ambiguous(earliest, _) => earliest,
                            LocalResult::None => continue,
                        }
                    }
                };
                let candidate_ms = zoned.with_timezone(&Utc).timestamp_millis();
                if candidate_ms > after_ms {
                    return Ok(Some(candidate_ms));
                }
            }
            Err("could not compute next scheduled run".into())
        }
        other => Err(format!("unsupported scheduleKind: {other}")),
    }
}

pub fn caller_actor_id(caller: &Caller) -> String {
    if let Some(agent_id) = caller.agent_id.as_ref() {
        return agent_id.0.clone();
    }
    if caller.tier == Tier::Admin {
        return "operator".into();
    }
    caller.name.clone()
}

pub fn can_manage_job(caller: &Caller, job: &ScheduledJobRow) -> bool {
    if caller.tier == Tier::Admin && caller.agent_id.is_none() {
        return true;
    }
    let actor = caller_actor_id(caller);
    if job.owner_actor_id == actor {
        return true;
    }
    job.allowed_actors
        .iter()
        .any(|allowed| allowed == &actor || allowed == &caller.name)
}

async fn is_human_admin(state: &AppState, caller: &Caller) -> bool {
    state
        .identity_admin
        .caller_is_human_admin(caller)
        .await
        .unwrap_or(false)
}

async fn can_manage_job_authorized(
    state: &AppState,
    caller: &Caller,
    job: &ScheduledJobRow,
) -> bool {
    if is_human_admin(state, caller).await {
        return true;
    }
    let actor = caller_actor_id(caller);
    if job.owner_actor_id == actor {
        return true;
    }
    job.allowed_actors
        .iter()
        .any(|allowed| allowed == &actor || allowed == &caller.name)
}

fn build_send_target(target: &str) -> Value {
    let trimmed = target.trim();
    if let Some(thread_id) = trimmed.strip_prefix("thread:") {
        return json!({ "verb": "post", "thread": thread_id.trim() });
    }
    if trimmed.starts_with("th_") || trimmed.starts_with("TH-") {
        return json!({ "verb": "post", "thread": trimmed });
    }
    if trimmed.starts_with("a_") || trimmed.starts_with("agt_") {
        return json!({ "verb": "dm", "agentId": trimmed });
    }
    json!({ "verb": "dm", "name": trimmed })
}

fn is_channel_target(target: &str) -> bool {
    let trimmed = target.trim();
    trimmed.starts_with("thread:") || trimmed.starts_with("th_") || trimmed.starts_with("TH-")
}

/// Returns `Some(reason)` if a direct agent target was explicitly stopped/killed or deleted.
/// Live agents and away (not-killed) agents return `None` so reminders reach live agents
/// immediately and away agents in their return summary. Channel targets always return `None`.
async fn direct_target_killed_reason(state: &AppState, target: &str) -> Option<String> {
    if is_channel_target(target) {
        return None;
    }
    let trimmed = target.trim();
    if trimmed.eq_ignore_ascii_case("operator") {
        return None;
    }
    let agents = Agents::new(&state.store);
    let agent = if trimmed.starts_with("a_") || trimmed.starts_with("agt_") {
        agents.find_by_id(trimmed).await.ok().flatten()
    } else {
        agents.find_by_name(trimmed).await.ok().flatten()
    };
    let Some(agent_row) = agent else {
        // Target may be a human/non-agent session or a session-backed agent without an `agents`
        // row yet; only treat as missing when absent from both `agents` and `sessions`.
        if let Ok(Some(sess)) = nexus_store::repos::Sessions::new(&state.store)
            .find_by_name_any_project(trimmed)
            .await
        {
            if !sess.is_agent() {
                return None;
            }
            if sess.presence.as_deref() == Some("stopped") {
                return Some(format!("target agent '{trimmed}' is stopped"));
            }
            return None;
        }
        return Some(format!("target agent '{trimmed}' not found or removed"));
    };
    if agent_row.agent_id.starts_with("h_") {
        return None;
    }
    let runtimes = AgentRuntimes::new(&state.store)
        .list_for_agent(&agent_row.agent_id, true)
        .await
        .unwrap_or_default();
    if !runtimes.is_empty()
        && runtimes
            .iter()
            .all(|rt| !rt.active && rt.presence.as_deref() == Some("stopped"))
    {
        return Some(format!("target agent '{trimmed}' is stopped"));
    }
    None
}

async fn resolve_reminder_project(state: &AppState, target: &str) -> String {
    let trimmed = target.trim();
    if let Some(thread_name) = trimmed.strip_prefix("thread:") {
        if let Ok(Some(row)) = nexus_store::repos::Threads::new(&state.store)
            .find_active_any_by_name(thread_name.trim())
            .await
        {
            return row.project;
        }
    } else if !is_channel_target(trimmed) {
        let agents = Agents::new(&state.store);
        let agent = if trimmed.starts_with("a_") || trimmed.starts_with("agt_") {
            agents.find_by_id(trimmed).await.ok().flatten()
        } else {
            agents.find_by_name(trimmed).await.ok().flatten()
        };
        if let Some(row) = agent {
            if !row.project.trim().is_empty() {
                return row.project;
            }
        }
        if let Ok(Some(sess)) = nexus_store::repos::Sessions::new(&state.store)
            .find_by_name_any_project(trimmed)
            .await
        {
            if !sess.project.trim().is_empty() {
                return sess.project;
            }
        }
    }
    "default".into()
}

async fn deliver_reminder(state: &AppState, job: &ScheduledJobRow) -> Result<Option<String>, String> {
    let target_project = resolve_reminder_project(state, &job.target).await;
    let scheduler_caller = Caller {
        agent_id: None,
        session: nexus_contracts::SessionId("s_nexus_scheduler".into()),
        name: "nexus-scheduler".into(),
        project: target_project,
        tier: Tier::Admin,
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: None,
    };
    let req = Request {
        jsonrpc: "2.0".into(),
        id: Some(RequestId::Str(format!("job-{}", Uuid::new_v4()))),
        method: "send".into(),
        params: Some(json!({
            "to": build_send_target(&job.target),
            "body": job.message,
            "summary": format!("Reminder: {}", job.name),
            "priority": if job.delivery == "quiet" { "low" } else { "normal" },
            "metadata": {
                "delivery": job.delivery,
            },
        })),
    };
    let resp = Box::pin(routing::route_request(state, Some(scheduler_caller), req)).await;
    if let Some(err) = resp.error {
        return Err(err.message);
    }
    let message_id = resp
        .result
        .as_ref()
        .and_then(|v| v.get("messageId").or_else(|| v.get("id")))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    Ok(message_id)
}

pub async fn execute_due_job(
    state: &AppState,
    job: &ScheduledJobRow,
    now: i64,
    manual: bool,
) -> Result<String, String> {
    let scheduled_for = job.next_run_at_ms.unwrap_or(now);
    let is_misfire = !manual && (now - scheduled_for) > MISFIRE_GRACE_MS;
    let next_after = compute_next_run_ms(job, now)?;
    let disable_after = job.schedule_kind == "once" && next_after.is_none();

    if is_misfire && job.misfire_policy == "skip" {
        let run = NewScheduledJobRun {
            id: format!("jr_{}", Uuid::new_v4().simple()),
            job_id: job.id.clone(),
            scheduled_for_ms: scheduled_for,
            started_at_ms: now,
            finished_at_ms: now_ms(),
            status: "skipped".into(),
            message_id: None,
            error: Some("missed while offline; skipped per misfirePolicy".into()),
        };
        ScheduledJobs::new(&state.store)
            .record_run_and_advance(run, next_after, disable_after)
            .await
            .map_err(|e| e.to_string())?;
        return Ok("skipped".into());
    }

    if let Some(reason) = direct_target_killed_reason(state, &job.target).await {
        let finished = now_ms();
        let next_slot = if manual { job.next_run_at_ms } else { next_after };
        let disable = !manual && disable_after;
        let run = NewScheduledJobRun {
            id: format!("jr_{}", Uuid::new_v4().simple()),
            job_id: job.id.clone(),
            scheduled_for_ms: scheduled_for,
            started_at_ms: now,
            finished_at_ms: finished,
            status: "skipped".into(),
            message_id: None,
            error: Some(reason),
        };
        ScheduledJobs::new(&state.store)
            .record_run_and_advance(run, next_slot, disable)
            .await
            .map_err(|e| e.to_string())?;
        return Ok("skipped".into());
    }

    let started = now_ms();
    let (status, message_id, error) = match deliver_reminder(state, job).await {
        Ok(mid) => ("ok".to_string(), mid, None),
        Err(err) => ("failed".to_string(), None, Some(err)),
    };
    let finished = now_ms();
    let next_slot = if manual { job.next_run_at_ms } else { next_after };
    let disable = !manual && disable_after;

    let run = NewScheduledJobRun {
        id: format!("jr_{}", Uuid::new_v4().simple()),
        job_id: job.id.clone(),
        scheduled_for_ms: scheduled_for,
        started_at_ms: started,
        finished_at_ms: finished,
        status: status.clone(),
        message_id,
        error,
    };
    ScheduledJobs::new(&state.store)
        .record_run_and_advance(run, next_slot, disable)
        .await
        .map_err(|e| e.to_string())?;
    Ok(status)
}

/// Spawns the single-alarm Tokio scheduler loop. Sleeps until the next due job
/// or `state.jobs_wake` notification — zero polling.
pub fn spawn_job_scheduler(state: Arc<AppState>) {
    tokio::spawn(async move {
        loop {
            let now = now_ms();
            let repo = ScheduledJobs::new(&state.store);
            match repo.list_due(now, 32).await {
                Ok(due_jobs) if !due_jobs.is_empty() => {
                    for job in due_jobs {
                        if let Err(err) = execute_due_job(&state, &job, now, false).await {
                            tracing::warn!(job_id = %job.id, error = %err, "scheduled job execution failed");
                        }
                    }
                    continue;
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "scheduled job due lookup failed");
                }
            }

            let earliest = ScheduledJobs::new(&state.store)
                .earliest_due_ms()
                .await
                .ok()
                .flatten();

            let wake = state.jobs_wake.notified();
            let shutdown = state.shutdown_requested.notified();
            match earliest {
                Some(due_ms) => {
                    let wait_ms = (due_ms - now_ms()).max(0) as u64;
                    let sleep = tokio::time::sleep(Duration::from_millis(wait_ms));
                    tokio::select! {
                        _ = sleep => {}
                        _ = wake => {}
                        _ = shutdown => break,
                    }
                }
                None => {
                    tokio::select! {
                        _ = wake => {}
                        _ = shutdown => break,
                    }
                }
            }
        }
    });
}

// ---------------------------------------------------------------------------
// RPC handlers (wired in daemon/routing.rs)
// ---------------------------------------------------------------------------

pub async fn rpc_jobs_list(state: &AppState, caller: &Caller) -> Result<Value, String> {
    let jobs = ScheduledJobs::new(&state.store)
        .list()
        .await
        .map_err(|e| e.to_string())?;
    let human_admin = is_human_admin(state, caller).await;
    let actor = caller_actor_id(caller);
    let visible: Vec<ScheduledJobRow> = jobs
        .into_iter()
        .filter(|j| {
            human_admin
                || j.owner_actor_id == actor
                || j.allowed_actors
                    .iter()
                    .any(|allowed| allowed == &actor || allowed == &caller.name)
        })
        .collect();
    Ok(json!({ "jobs": visible }))
}

pub async fn rpc_jobs_get(state: &AppState, caller: &Caller, params: &Value) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    Ok(json!({ "job": job }))
}

pub enum JobsCreateIdempotentOutcome {
    Created(ScheduledJobRow),
    Existing(Value),
    TargetDigestMismatch,
}

async fn prepare_new_scheduled_job(
    _state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<NewScheduledJob, String> {
    let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let target = params.get("target").and_then(|v| v.as_str()).unwrap_or("");
    let message = params.get("message").and_then(|v| v.as_str()).unwrap_or("");
    validate_job_fields(name, target, message)?;

    let delivery = params
        .get("delivery")
        .and_then(|v| v.as_str())
        .unwrap_or("wake");
    if delivery != "wake" && delivery != "quiet" {
        return Err("delivery must be 'wake' or 'quiet'".into());
    }
    let schedule_kind = params
        .get("scheduleKind")
        .and_then(|v| v.as_str())
        .unwrap_or("interval");
    let interval_secs = params.get("intervalSecs").and_then(|v| v.as_i64());
    let clock_hour = params.get("clockHour").and_then(|v| v.as_i64());
    let clock_minute = params.get("clockMinute").and_then(|v| v.as_i64());
    let run_at_ms = params.get("runAtMs").and_then(|v| v.as_i64());
    let time_zone = params
        .get("timeZone")
        .and_then(|v| v.as_str())
        .unwrap_or("UTC");
    let _ = parse_time_zone(time_zone)?;

    let mut weekdays = Vec::new();
    if let Some(arr) = params.get("weekdays").and_then(|v| v.as_array()) {
        for item in arr {
            let code = item
                .as_str()
                .ok_or_else(|| "weekdays must be strings".to_string())?;
            let wd = parse_weekday(code)?;
            let canon = canonical_weekday(wd).to_string();
            if !weekdays.contains(&canon) {
                weekdays.push(canon);
            }
        }
    }

    let misfire_policy = params
        .get("misfirePolicy")
        .and_then(|v| v.as_str())
        .unwrap_or("skip");
    if misfire_policy != "skip" && misfire_policy != "run_once" {
        return Err("misfirePolicy must be 'skip' or 'run_once'".into());
    }

    let allowed_actors: Vec<String> = params
        .get("allowedActors")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.trim().to_string()))
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();

    let enabled = params
        .get("enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let now = now_ms();
    let id = format!("job_{}", Uuid::new_v4().simple());
    let owner = caller_actor_id(caller);

    let probe = ScheduledJobRow {
        id: id.clone(),
        name: name.trim().into(),
        kind: "reminder".into(),
        target: target.trim().into(),
        delivery: delivery.into(),
        message: message.trim().into(),
        schedule_kind: schedule_kind.into(),
        interval_secs,
        clock_hour,
        clock_minute,
        weekdays: weekdays.clone(),
        run_at_ms,
        time_zone: time_zone.trim().into(),
        misfire_policy: misfire_policy.into(),
        owner_actor_id: owner.clone(),
        allowed_actors: allowed_actors.clone(),
        enabled,
        next_run_at_ms: None,
        last_run_at_ms: None,
        last_status: None,
        last_error: None,
        created_at_ms: now,
        updated_at_ms: now,
    };
    let next_run_at_ms = if enabled {
        compute_next_run_ms(&probe, now)?
    } else {
        None
    };

    Ok(NewScheduledJob {
        id,
        name: probe.name,
        target: probe.target,
        delivery: probe.delivery,
        message: probe.message,
        schedule_kind: probe.schedule_kind,
        interval_secs,
        clock_hour,
        clock_minute,
        weekdays,
        run_at_ms,
        time_zone: probe.time_zone,
        misfire_policy: probe.misfire_policy,
        owner_actor_id: owner,
        allowed_actors,
        enabled,
        next_run_at_ms,
        now_ms: now,
    })
}

pub async fn rpc_jobs_create(state: &AppState, caller: &Caller, params: &Value) -> Result<Value, String> {
    let new_job = prepare_new_scheduled_job(state, caller, params).await?;
    let created = ScheduledJobs::new(&state.store)
        .create(new_job)
        .await
        .map_err(|e| e.to_string())?;
    state.jobs_wake.notify_one();
    Ok(json!({ "job": created }))
}

pub async fn rpc_jobs_create_idempotent(
    state: &AppState,
    caller: &Caller,
    params: &Value,
    call_id: &str,
    target_digest: &str,
) -> Result<JobsCreateIdempotentOutcome, String> {
    let new_job = prepare_new_scheduled_job(state, caller, params).await?;
    match ScheduledJobs::new(&state.store)
        .create_with_live_command_outcome(new_job, call_id, target_digest)
        .await
        .map_err(|e| e.to_string())?
    {
        nexus_store::repos::scheduled_jobs::ScheduledJobIdempotentCreate::Created(created) => {
            state.jobs_wake.notify_one();
            Ok(JobsCreateIdempotentOutcome::Created(created))
        }
        nexus_store::repos::scheduled_jobs::ScheduledJobIdempotentCreate::ExistingOutcome {
            target_digest: stored_digest,
            outcome_json,
        } => {
            if stored_digest != target_digest {
                return Ok(JobsCreateIdempotentOutcome::TargetDigestMismatch);
            }
            let parsed: Value = serde_json::from_str(&outcome_json)
                .map_err(|e| format!("corrupt persisted job outcome: {e}"))?;
            Ok(JobsCreateIdempotentOutcome::Existing(parsed))
        }
    }
}

pub async fn rpc_jobs_update(state: &AppState, caller: &Caller, params: &Value) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let mut job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    if let Some(name) = params.get("name").and_then(|v| v.as_str()) {
        job.name = name.trim().into();
    }
    if let Some(target) = params.get("target").and_then(|v| v.as_str()) {
        job.target = target.trim().into();
    }
    if let Some(message) = params.get("message").and_then(|v| v.as_str()) {
        job.message = message.trim().into();
    }
    validate_job_fields(&job.name, &job.target, &job.message)?;
    if let Some(delivery) = params.get("delivery").and_then(|v| v.as_str()) {
        if delivery != "wake" && delivery != "quiet" {
            return Err("delivery must be 'wake' or 'quiet'".into());
        }
        job.delivery = delivery.into();
    }
    if let Some(sk) = params.get("scheduleKind").and_then(|v| v.as_str()) {
        job.schedule_kind = sk.into();
    }
    if params.get("intervalSecs").is_some() {
        job.interval_secs = params.get("intervalSecs").and_then(|v| v.as_i64());
    }
    if params.get("clockHour").is_some() {
        job.clock_hour = params.get("clockHour").and_then(|v| v.as_i64());
    }
    if params.get("clockMinute").is_some() {
        job.clock_minute = params.get("clockMinute").and_then(|v| v.as_i64());
    }
    if params.get("runAtMs").is_some() {
        job.run_at_ms = params.get("runAtMs").and_then(|v| v.as_i64());
    }
    if let Some(tz) = params.get("timeZone").and_then(|v| v.as_str()) {
        let _ = parse_time_zone(tz)?;
        job.time_zone = tz.trim().into();
    }
    if let Some(arr) = params.get("weekdays").and_then(|v| v.as_array()) {
        let mut weekdays = Vec::new();
        for item in arr {
            let code = item.as_str().ok_or_else(|| "weekdays must be strings".to_string())?;
            let wd = parse_weekday(code)?;
            let canon = canonical_weekday(wd).to_string();
            if !weekdays.contains(&canon) {
                weekdays.push(canon);
            }
        }
        job.weekdays = weekdays;
    }
    if let Some(mp) = params.get("misfirePolicy").and_then(|v| v.as_str()) {
        if mp != "skip" && mp != "run_once" {
            return Err("misfirePolicy must be 'skip' or 'run_once'".into());
        }
        job.misfire_policy = mp.into();
    }
    if let Some(enabled) = params.get("enabled").and_then(|v| v.as_bool()) {
        job.enabled = enabled;
    }
    let now = now_ms();
    job.next_run_at_ms = if job.enabled {
        compute_next_run_ms(&job, now)?
    } else {
        None
    };
    job.updated_at_ms = now;
    let updated = ScheduledJobs::new(&state.store)
        .update(&job)
        .await
        .map_err(|e| e.to_string())?;
    state.jobs_wake.notify_one();
    Ok(json!({ "job": updated }))
}

pub async fn rpc_jobs_set_enabled(
    state: &AppState,
    caller: &Caller,
    params: &Value,
    enabled: bool,
) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let mut job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let now = now_ms();
    job.enabled = enabled;
    job.next_run_at_ms = if enabled {
        compute_next_run_ms(&job, now)?
    } else {
        None
    };
    job.updated_at_ms = now;
    let updated = ScheduledJobs::new(&state.store)
        .update(&job)
        .await
        .map_err(|e| e.to_string())?;
    state.jobs_wake.notify_one();
    Ok(json!({ "job": updated }))
}

pub async fn rpc_jobs_delete(state: &AppState, caller: &Caller, params: &Value) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let deleted = ScheduledJobs::new(&state.store)
        .delete(id)
        .await
        .map_err(|e| e.to_string())?;
    state.jobs_wake.notify_one();
    Ok(json!({ "deleted": deleted, "id": id }))
}

pub async fn rpc_jobs_run_now(state: &AppState, caller: &Caller, params: &Value) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let status = execute_due_job(state, &job, now_ms(), true).await?;
    Ok(json!({ "id": id, "status": status }))
}

pub async fn rpc_jobs_runs(state: &AppState, caller: &Caller, params: &Value) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let limit = params.get("limit").and_then(|v| v.as_i64()).unwrap_or(50);
    let runs = ScheduledJobs::new(&state.store)
        .list_runs(id, limit)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "runs": runs }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_job(schedule_kind: &str) -> ScheduledJobRow {
        ScheduledJobRow {
            id: "job_1".into(),
            name: "Hourly review".into(),
            kind: "reminder".into(),
            target: "coordinator".into(),
            delivery: "wake".into(),
            message: "Time for hourly review".into(),
            schedule_kind: schedule_kind.into(),
            interval_secs: Some(3600),
            clock_hour: Some(9),
            clock_minute: Some(30),
            weekdays: vec!["mon".into(), "wed".into(), "fri".into()],
            run_at_ms: None,
            time_zone: "Asia/Singapore".into(),
            misfire_policy: "skip".into(),
            owner_actor_id: "a_owner".into(),
            allowed_actors: vec!["a_helper".into()],
            enabled: true,
            next_run_at_ms: None,
            last_run_at_ms: None,
            last_status: None,
            last_error: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    #[test]
    fn rejects_inline_credentials() {
        assert!(validate_job_fields("ok", "coordinator", "hello").is_ok());
        assert!(validate_job_fields("ok", "coordinator", "Bearer supersecrettoken12345").is_err());
        assert!(validate_job_fields("ok", "coordinator", "api_key=abcdef123456").is_err());
        assert!(validate_job_fields("ok", "coordinator", "sk-proj-1234567890abcdef1234").is_err());
    }

    #[test]
    fn computes_weekly_schedule_with_timezone() {
        let job = sample_job("weekly");
        // 2026-12-25 is Friday; 09:00 Asia/Singapore (+08:00) = 01:00 UTC -> next run is 09:30 SGT same day (01:30 UTC).
        let after = Utc
            .with_ymd_and_hms(2026, 12, 25, 1, 0, 0)
            .unwrap()
            .timestamp_millis();
        let next = compute_next_run_ms(&job, after).unwrap().unwrap();
        let expected = Utc
            .with_ymd_and_hms(2026, 12, 25, 1, 30, 0)
            .unwrap()
            .timestamp_millis();
        assert_eq!(next, expected);

        // After Friday 09:30 SGT, next run jumps to Monday 2026-12-28 09:30 SGT (01:30 UTC).
        let next_mon = compute_next_run_ms(&job, expected).unwrap().unwrap();
        let expected_mon = Utc
            .with_ymd_and_hms(2026, 12, 28, 1, 30, 0)
            .unwrap()
            .timestamp_millis();
        assert_eq!(next_mon, expected_mon);
    }

    #[test]
    fn authorization_checks_owner_allowed_and_operator() {
        let job = sample_job("interval");
        let operator = Caller {
            agent_id: None,
            session: nexus_contracts::SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: nexus_contracts::Locality::Local,
            access: None,
            principal_id: None,
        };
        let owner = Caller {
            agent_id: Some(nexus_contracts::AgentId("a_owner".into())),
            session: nexus_contracts::SessionId("s_1".into()),
            name: "owner".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: nexus_contracts::Locality::Local,
            access: None,
            principal_id: None,
        };
        let helper = Caller {
            agent_id: Some(nexus_contracts::AgentId("a_helper".into())),
            session: nexus_contracts::SessionId("s_2".into()),
            name: "helper".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: nexus_contracts::Locality::Local,
            access: None,
            principal_id: None,
        };
        let stranger = Caller {
            agent_id: Some(nexus_contracts::AgentId("a_stranger".into())),
            session: nexus_contracts::SessionId("s_3".into()),
            name: "stranger".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: nexus_contracts::Locality::Local,
            access: None,
            principal_id: None,
        };
        assert!(can_manage_job(&operator, &job));
        assert!(can_manage_job(&owner, &job));
        assert!(can_manage_job(&helper, &job));
        assert!(!can_manage_job(&stranger, &job));
    }
}

#[cfg(test)]
mod send_target_tests {
    use super::build_send_target;
    use nexus_contracts::SendTarget;

    #[test]
    fn every_form_of_a_target_is_one_the_bus_understands() {
        for target in ["thread:due", "th_1", "a_s_1", "sender"] {
            let built = build_send_target(target);
            serde_json::from_value::<SendTarget>(built.clone())
                .unwrap_or_else(|error| panic!("{target} became {built}: {error}"));
        }
    }
}
