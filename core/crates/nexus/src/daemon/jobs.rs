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
    NewScheduledJob, NewScheduledJobRun, NewScriptJob, NewScriptJobRun, ScheduledJobRow,
    ScheduledJobs,
};
use regex::Regex;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::daemon::app::AppState;
use crate::daemon::jobs_exec::run_script_process;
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

fn validate_script_job_fields(
    name: &str,
    program: &str,
    args: &[String],
    cwd: Option<&str>,
    target: &str,
    notify_when: &str,
    message: &str,
) -> Result<(), String> {
    let name = name.trim();
    let program = program.trim();
    let target = target.trim();
    let message = message.trim();
    if name.is_empty() || name.len() > MAX_NAME_LEN {
        return Err("job name must be 1..=256 characters".into());
    }
    if program.is_empty() || program.len() > 1024 {
        return Err("job program must be 1..=1024 characters".into());
    }
    if name.chars().any(|c| (c as u32) < 32) || program.chars().any(|c| (c as u32) < 32) {
        return Err("job name and program cannot contain control characters".into());
    }
    if notify_when != "never" && (target.is_empty() || target.len() > MAX_NAME_LEN) {
        return Err("job target must be 1..=256 characters when notifications are enabled".into());
    }
    if target.chars().any(|c| (c as u32) < 32) {
        return Err("job target cannot contain control characters".into());
    }
    if message.len() > MAX_MESSAGE_LEN {
        return Err("job message must be <= 8192 characters".into());
    }
    if message
        .chars()
        .any(|c| (c as u32) < 32 && c != '\n' && c != '\t' && c != '\r')
    {
        return Err("job message contains invalid control characters".into());
    }
    if let Some(dir) = cwd.map(str::trim).filter(|s| !s.is_empty()) {
        if dir.chars().any(|c| (c as u32) < 32) {
            return Err("job cwd cannot contain control characters".into());
        }
        if !std::path::Path::new(dir).is_absolute() {
            return Err("job cwd must be an absolute path".into());
        }
    }
    if credential_regex().is_match(name)
        || credential_regex().is_match(program)
        || credential_regex().is_match(message)
    {
        return Err("credentials or secrets cannot be stored in a scheduled job".into());
    }
    for arg in args {
        if arg.len() > 4096 {
            return Err("job argument exceeds 4096 bytes".into());
        }
        if arg
            .chars()
            .any(|c| (c as u32) < 32 && c != '\n' && c != '\t' && c != '\r')
        {
            return Err("job argument contains invalid control characters".into());
        }
        if credential_regex().is_match(arg) {
            return Err("credentials or secrets cannot be stored in job arguments".into());
        }
    }
    Ok(())
}

/// Computes the next fire timestamp (UTC epoch ms) strictly after `after_ms`.
pub fn compute_next_run_ms(job: &ScheduledJobRow, after_ms: i64) -> Result<Option<i64>, String> {
    let tz = parse_time_zone(&job.time_zone)?;
    match job.schedule_kind.as_str() {
        "continuous" | "event" => Ok(None),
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

pub(crate) async fn is_local_operator(state: &AppState, caller: &Caller) -> bool {
    state
        .identity_admin
        .caller_is_local_operator(caller)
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
    let trimmed = trimmed.strip_prefix("agent:").unwrap_or(trimmed).trim();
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
    let trimmed = trimmed.strip_prefix("agent:").unwrap_or(trimmed).trim();
    if trimmed.eq_ignore_ascii_case("operator") {
        return None;
    }
    let agent = crate::daemon::jobs_brief::resolve_durable_target_agent(state, None, target).await;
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
    let trimmed = trimmed.strip_prefix("agent:").unwrap_or(trimmed).trim();
    if let Some(thread_name) = trimmed.strip_prefix("thread:") {
        if let Ok(Some(row)) = nexus_store::repos::Threads::new(&state.store)
            .find_active_any_by_name(thread_name.trim())
            .await
        {
            return row.project;
        }
    } else if !is_channel_target(trimmed) {
        if let Some(row) =
            crate::daemon::jobs_brief::resolve_durable_target_agent(state, None, target).await
        {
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

pub(crate) async fn deliver_job_message(
    state: &AppState,
    target: &str,
    summary: &str,
    body: &str,
    delivery: &str,
) -> Result<Option<String>, String> {
    deliver_job_message_for_source(state, None, None, None, target, summary, body, delivery).await
}

pub(crate) enum JobDeliveryOutcome {
    Delivered(Option<String>),
    MutedForAgent,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn deliver_job_message_for_source(
    state: &AppState,
    source_id: Option<&str>,
    job_title: Option<&str>,
    job_summary: Option<&str>,
    target: &str,
    summary: &str,
    body: &str,
    delivery: &str,
) -> Result<Option<String>, String> {
    match deliver_job_message_with_status(
        state,
        source_id,
        job_title,
        job_summary,
        target,
        summary,
        body,
        delivery,
    )
    .await?
    {
        JobDeliveryOutcome::Delivered(mid) => Ok(mid),
        JobDeliveryOutcome::MutedForAgent => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn deliver_job_message_with_status(
    state: &AppState,
    source_id: Option<&str>,
    job_title: Option<&str>,
    job_summary: Option<&str>,
    target: &str,
    summary: &str,
    body: &str,
    delivery: &str,
) -> Result<JobDeliveryOutcome, String> {
    let target_project = resolve_reminder_project(state, target).await;
    let durable_target = crate::daemon::jobs_brief::resolve_durable_target_agent(
        state,
        Some(&target_project),
        target,
    )
    .await;
    let target_agent_id = if source_id.is_some() {
        durable_target.as_ref().map(|a| a.agent_id.clone()).or(
            crate::daemon::jobs_brief::resolve_target_agent_id(state, &target_project, target)
                .await,
        )
    } else {
        None
    };
    let delivery_target = durable_target
        .as_ref()
        .map(|a| a.agent_id.as_str())
        .unwrap_or(target);
    if let (Some(source), Some(agent_id)) = (source_id, target_agent_id.as_deref()) {
        let muted = nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(&state.store)
            .is_muted(source, agent_id)
            .await
            .map_err(|e| format!("failed to read mute state: {e}"))?;
        if muted {
            return Ok(JobDeliveryOutcome::MutedForAgent);
        }
    }
    if let Some(reason) = direct_target_killed_reason(state, target).await {
        if let (Some(source), Some(agent_id)) = (source_id, target_agent_id.as_deref()) {
            let now = now_ms();
            let _ = nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(&state.store)
                .record_failure(nexus_store::repos::job_receiver_prefs::RecordJobFailure {
                    source,
                    agent_id,
                    kind: "nexus_job",
                    from_outside: false,
                    title: job_title,
                    summary: job_summary,
                    proven_sender: true,
                    text: body,
                    reason: &reason,
                    now_ms: now,
                })
                .await;
            state
                .core_events
                .publish_jobs_updated(agent_id, source, "failed", now);
        }
        return Err(reason);
    }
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
    let params = Some(json!({
        "to": build_send_target(delivery_target),
        "body": body,
        "summary": summary,
        "priority": if delivery == "quiet" { "low" } else { "normal" },
        "metadata": {
            "delivery": delivery,
        },
    }));
    let provenance = nexus_contracts::VerifiedMessageProvenance {
        kind: None,
        via: None,
        node: None,
        plugin: None,
    };
    let send_res = Box::pin(routing::route_send_request(
        state,
        &scheduler_caller,
        &params,
        provenance,
    ))
    .await
    .map_err(|err| err.message);
    match send_res {
        Ok(result) => {
            let message_id = result
                .get("messageId")
                .or_else(|| result.get("id"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            if let (Some(source), Some(agent_id)) = (source_id, target_agent_id.as_deref()) {
                let now = now_ms();
                let _ = nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(&state.store)
                    .record_delivery(nexus_store::repos::job_receiver_prefs::RecordJobDelivery {
                        source,
                        agent_id,
                        kind: "nexus_job",
                        from_outside: false,
                        title: job_title,
                        summary: job_summary,
                        proven_sender: true,
                        message_id: message_id.as_deref(),
                        text: body,
                        now_ms: now,
                    })
                    .await;
                state
                    .core_events
                    .publish_jobs_updated(agent_id, source, "delivered", now);
            }
            Ok(JobDeliveryOutcome::Delivered(message_id))
        }
        Err(reason) => {
            if let (Some(source), Some(agent_id)) = (source_id, target_agent_id.as_deref()) {
                let now = now_ms();
                let _ = nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(&state.store)
                    .record_failure(nexus_store::repos::job_receiver_prefs::RecordJobFailure {
                        source,
                        agent_id,
                        kind: "nexus_job",
                        from_outside: false,
                        title: job_title,
                        summary: job_summary,
                        proven_sender: true,
                        text: body,
                        reason: &reason,
                        now_ms: now,
                    })
                    .await;
                state
                    .core_events
                    .publish_jobs_updated(agent_id, source, "failed", now);
            }
            Err(reason)
        }
    }
}

async fn deliver_reminder(
    state: &AppState,
    job: &ScheduledJobRow,
) -> Result<JobDeliveryOutcome, String> {
    deliver_job_message_with_status(
        state,
        Some(&job.id),
        Some(&job.name),
        Some(&job.message),
        &job.target,
        &format!("Reminder: {}", job.name),
        &job.message,
        &job.delivery,
    )
    .await
}

async fn execute_due_script_job(
    state: &AppState,
    job: &ScheduledJobRow,
    now: i64,
    manual: bool,
) -> Result<String, String> {
    if job.approval_state.as_deref() != Some("approved") {
        return Err("job is pending operator approval".into());
    }
    let scheduled_for = job.next_run_at_ms.unwrap_or(now);
    let is_misfire = !manual && (now - scheduled_for) > MISFIRE_GRACE_MS;
    let next_after = compute_next_run_ms(job, now)?;
    let disable_after = job.schedule_kind == "once" && next_after.is_none();

    if is_misfire && job.misfire_policy == "skip" {
        let run = NewScriptJobRun {
            id: format!("jr_{}", Uuid::new_v4().simple()),
            job_id: job.id.clone(),
            scheduled_for_ms: scheduled_for,
            started_at_ms: now,
            finished_at_ms: now_ms(),
            status: "skipped".into(),
            exit_code: None,
            timed_out: false,
            duration_ms: Some(0),
            output_hash: None,
            output_excerpt: None,
            message_id: None,
            error: Some("missed while offline; skipped per misfirePolicy".into()),
        };
        ScheduledJobs::new(&state.store)
            .record_script_skip_and_advance(run, next_after, disable_after)
            .await
            .map_err(|e| e.to_string())?;
        return Ok("skipped".into());
    }

    if !state.job_exec.try_acquire_script_slot(&job.id) {
        let run = NewScriptJobRun {
            id: format!("jr_{}", Uuid::new_v4().simple()),
            job_id: job.id.clone(),
            scheduled_for_ms: scheduled_for,
            started_at_ms: now,
            finished_at_ms: now_ms(),
            status: "skipped".into(),
            exit_code: None,
            timed_out: false,
            duration_ms: Some(0),
            output_hash: None,
            output_excerpt: None,
            message_id: None,
            error: Some("previous run still in progress".into()),
        };
        let next_slot = if manual {
            job.next_run_at_ms
        } else {
            next_after
        };
        let disable = !manual && disable_after;
        ScheduledJobs::new(&state.store)
            .record_script_skip_and_advance(run, next_slot, disable)
            .await
            .map_err(|e| e.to_string())?;
        return Ok("skipped".into());
    }

    let run_id = format!("jr_{}", Uuid::new_v4().simple());
    let started = now_ms();
    let next_slot = if manual {
        job.next_run_at_ms
    } else {
        next_after
    };
    let disable = !manual && disable_after;
    if let Err(err) = ScheduledJobs::new(&state.store)
        .begin_script_run(&run_id, &job.id, scheduled_for, started, next_slot, disable)
        .await
    {
        state.job_exec.release_script_slot(&job.id);
        return Err(err.to_string());
    }

    let permit = state.job_exec.script_semaphore().acquire_owned().await.ok();
    // Recheck the job after waiting for a semaphore slot in case it was paused,
    // disabled, deleted, or unapproved while queued.
    let latest_job = match ScheduledJobs::new(&state.store).get(&job.id).await {
        Ok(found) => found,
        Err(e) => {
            drop(permit);
            state.job_exec.release_script_slot(&job.id);
            return Err(e.to_string());
        }
    };
    let should_skip_reason = match latest_job.as_ref() {
        None => Some("job was deleted while waiting for a script slot"),
        Some(j) if !j.enabled => Some("job was paused or disabled while waiting for a script slot"),
        Some(j) if j.approval_state.as_deref() != Some("approved") => {
            Some("job approval was revoked while waiting for a script slot")
        }
        Some(_) => None,
    };
    if let Some(reason) = should_skip_reason {
        drop(permit);
        state.job_exec.release_script_slot(&job.id);
        let run = NewScriptJobRun {
            id: run_id,
            job_id: job.id.clone(),
            scheduled_for_ms: scheduled_for,
            started_at_ms: started,
            finished_at_ms: now_ms(),
            status: "skipped".into(),
            exit_code: None,
            timed_out: false,
            duration_ms: Some(0),
            output_hash: None,
            output_excerpt: None,
            message_id: None,
            error: Some(reason.into()),
        };
        if latest_job.is_some() {
            let _ = ScheduledJobs::new(&state.store)
                .finish_script_run(run, false)
                .await;
        }
        return Ok("skipped".into());
    }
    let effective_job = latest_job.as_ref().unwrap_or(job);
    let outcome = Box::pin(run_script_process(
        effective_job,
        state.shutdown_requested.clone(),
    ))
    .await;
    drop(permit);
    state.job_exec.release_script_slot(&job.id);

    let finished = now_ms();
    let succeeded =
        outcome.spawn_error.is_none() && !outcome.timed_out && outcome.exit_code == Some(0);
    let status = if succeeded { "ok" } else { "failed" }.to_string();
    let run_error = outcome.spawn_error.clone().or_else(|| {
        if !succeeded {
            Some(match outcome.exit_code {
                Some(code) => format!("script exited with code {code}"),
                None => "script failed".to_string(),
            })
        } else {
            None
        }
    });

    let notify_when = effective_job.notify_when.as_deref().unwrap_or("on_error");
    let should_notify = match notify_when {
        "always" => true,
        "on_error" => !succeeded,
        "on_output" => outcome.output_non_empty || !succeeded,
        "on_change" => {
            let changed =
                effective_job.last_output_hash.as_deref() != Some(outcome.output_hash.as_str());
            changed && (outcome.output_non_empty || !succeeded)
        }
        "never" => false,
        _ => !succeeded,
    };

    let mut message_id = None;
    let mut delivery_error: Option<String> = None;
    if should_notify && !effective_job.target.trim().is_empty() {
        let summary = if outcome.timed_out {
            format!("Job {}: timed out", effective_job.name)
        } else if let Some(code) = outcome.exit_code {
            format!("Job {}: exit {code}", effective_job.name)
        } else if !succeeded {
            format!("Job {}: failed", effective_job.name)
        } else {
            format!("Job {}: completed", effective_job.name)
        };
        let mut body = String::new();
        if !effective_job.message.trim().is_empty() {
            body.push_str(effective_job.message.trim());
            body.push_str("\n\n");
        }
        if let Some(ref err) = run_error {
            body.push_str(err);
            body.push('\n');
        }
        if !outcome.output_excerpt.trim().is_empty() {
            body.push_str(outcome.output_excerpt.trim_end());
        }
        if body.trim().is_empty() {
            body = format!(
                "Job '{}' finished ({status}) in {}ms.",
                effective_job.name, outcome.duration_ms
            );
        }
        match deliver_job_message_for_source(
            state,
            Some(&effective_job.id),
            Some(&effective_job.name),
            Some(&effective_job.message),
            &effective_job.target,
            &summary,
            &body,
            &effective_job.delivery,
        )
        .await
        {
            Ok(mid) => message_id = mid,
            Err(err) => {
                tracing::warn!(job_id = %job.id, error = %err, "script job notification delivery skipped/failed");
                delivery_error = Some(format!("notification delivery failed: {err}"));
            }
        }
    }

    let final_status = if delivery_error.is_some() {
        "failed".to_string()
    } else {
        status
    };
    let final_error = run_error.or_else(|| delivery_error.clone());
    // Do NOT advance last_output_hash when delivery failed so on_change retries on the next run.
    let update_hash =
        outcome.spawn_error.is_none() && !outcome.timed_out && delivery_error.is_none();
    let run = NewScriptJobRun {
        id: run_id,
        job_id: job.id.clone(),
        scheduled_for_ms: scheduled_for,
        started_at_ms: started,
        finished_at_ms: finished,
        status: final_status.clone(),
        exit_code: outcome.exit_code,
        timed_out: outcome.timed_out,
        duration_ms: Some(outcome.duration_ms),
        output_hash: Some(outcome.output_hash),
        output_excerpt: Some(outcome.output_excerpt),
        message_id,
        error: final_error,
    };
    ScheduledJobs::new(&state.store)
        .finish_script_run(run, update_hash)
        .await
        .map_err(|e| e.to_string())?;
    Ok(final_status)
}

pub async fn execute_due_job(
    state: &AppState,
    job: &ScheduledJobRow,
    now: i64,
    manual: bool,
) -> Result<String, String> {
    if job.kind == "script" {
        return Box::pin(execute_due_script_job(state, job, now, manual)).await;
    }
    if job.kind == "watcher" || job.kind == "subscribed" {
        return Ok("skipped".into());
    }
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
        let next_slot = if manual {
            job.next_run_at_ms
        } else {
            next_after
        };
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
    let (status, db_status, message_id, error) = match deliver_reminder(state, job).await {
        Ok(JobDeliveryOutcome::Delivered(mid)) => ("ok".to_string(), "ok".to_string(), mid, None),
        Ok(JobDeliveryOutcome::MutedForAgent) => (
            "muted_for_agent".to_string(),
            "skipped".to_string(),
            None,
            Some("muted_for_agent".to_string()),
        ),
        Err(err) => ("failed".to_string(), "failed".to_string(), None, Some(err)),
    };
    let finished = now_ms();
    let next_slot = if manual {
        job.next_run_at_ms
    } else {
        next_after
    };
    let disable = !manual && disable_after;

    let run = NewScheduledJobRun {
        id: format!("jr_{}", Uuid::new_v4().simple()),
        job_id: job.id.clone(),
        scheduled_for_ms: scheduled_for,
        started_at_ms: started,
        finished_at_ms: finished,
        status: db_status,
        message_id,
        error,
    };
    ScheduledJobs::new(&state.store)
        .record_run_and_advance(run, next_slot, disable)
        .await
        .map_err(|e| e.to_string())?;
    Ok(status)
}

/// Spawns the single-alarm Tokio scheduler loop and supervised watcher reconciler.
/// Sleeps until the next due job or `state.jobs_wake` notification — zero polling.
pub fn spawn_job_scheduler(state: Arc<AppState>) {
    tokio::spawn(async move {
        if let Err(err) = ScheduledJobs::new(&state.store)
            .reconcile_interrupted_script_runs(now_ms())
            .await
        {
            tracing::warn!(error = %err, "failed to reconcile interrupted script job runs on boot");
        }
        loop {
            state.job_exec.reconcile_watchers(&state).await;

            let now = now_ms();
            let repo = ScheduledJobs::new(&state.store);
            match repo.list_due(now, 32).await {
                Ok(due_jobs) if !due_jobs.is_empty() => {
                    for job in due_jobs {
                        if job.kind == "script" {
                            let state_clone = state.clone();
                            tokio::spawn(async move {
                                if let Err(err) =
                                    execute_due_job(&state_clone, &job, now, false).await
                                {
                                    tracing::warn!(job_id = %job.id, error = %err, "scheduled script job execution failed");
                                }
                            });
                        } else if let Err(err) = execute_due_job(&state, &job, now, false).await {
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
                        _ = shutdown => {
                            state.job_exec.stop_all_watchers();
                            break;
                        }
                    }
                }
                None => {
                    tokio::select! {
                        _ = wake => {}
                        _ = shutdown => {
                            state.job_exec.stop_all_watchers();
                            break;
                        }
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

pub async fn rpc_jobs_get(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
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

enum PreparedNewJob {
    Reminder(NewScheduledJob),
    ScriptFamily(NewScriptJob),
}

fn publish_job_proposal_question(state: &AppState, job: &ScheduledJobRow) {
    let req_id = format!("job_proposal:{}", job.id);
    state.core_events.publish_question(
        None,
        "local-operator",
        None,
        json!({
            "requestId": req_id,
            "kind": "job_proposal",
            "promptKind": "job_proposal",
            "jobId": job.id,
            "jobKind": job.kind,
            "title": format!("Approve proposed {} job: {}", job.kind, job.name),
            "summary": job.name,
            "program": job.program,
            "args": job.args,
            "cwd": job.cwd,
            "target": job.target,
            "delivery": job.delivery,
            "notifyWhen": job.notify_when,
            "scheduleKind": job.schedule_kind,
            "schedule": {
                "kind": job.schedule_kind,
                "intervalSecs": job.interval_secs,
                "clockHour": job.clock_hour,
                "clockMinute": job.clock_minute,
                "weekdays": job.weekdays,
                "timeZone": job.time_zone,
                "runAtMs": job.run_at_ms,
            },
            "allowedActors": job.allowed_actors,
            "proposedBy": job.proposed_by_actor_id,
            "createdAtMs": job.created_at_ms,
        }),
        job.created_at_ms,
    );
}

fn publish_job_proposal_settled(state: &AppState, job_id: &str, resolution: &str) {
    let req_id = format!("job_proposal:{job_id}");
    state.core_events.publish_question_settled(
        None,
        "local-operator",
        &req_id,
        json!({
            "jobId": job_id,
            "resolution": resolution,
        }),
        now_ms(),
    );
}

async fn prepare_new_job(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<PreparedNewJob, String> {
    let kind = params
        .get("kind")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("reminder");
    if !matches!(kind, "reminder" | "script" | "watcher" | "subscribed") {
        return Err(format!("unsupported job kind: {kind}"));
    }

    let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let target = params.get("target").and_then(|v| v.as_str()).unwrap_or("");
    let message = params.get("message").and_then(|v| v.as_str()).unwrap_or("");
    let delivery = params
        .get("delivery")
        .and_then(|v| v.as_str())
        .unwrap_or("wake");
    if delivery != "wake" && delivery != "quiet" {
        return Err("delivery must be 'wake' or 'quiet'".into());
    }

    let default_schedule_kind = match kind {
        "watcher" => "continuous",
        "subscribed" => "event",
        _ => "interval",
    };
    let schedule_kind = params
        .get("scheduleKind")
        .and_then(|v| v.as_str())
        .unwrap_or(default_schedule_kind);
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

    let requested_enabled = params
        .get("enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let now = now_ms();
    let id = format!("job_{}", Uuid::new_v4().simple());
    let owner = caller_actor_id(caller);

    if kind == "reminder" {
        validate_job_fields(name, target, message)?;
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
            enabled: requested_enabled,
            next_run_at_ms: None,
            last_run_at_ms: None,
            last_status: None,
            last_error: None,
            created_at_ms: now,
            updated_at_ms: now,
            program: None,
            args: None,
            cwd: None,
            timeout_secs: None,
            notify_when: None,
            max_events_per_minute: None,
            restart_initial_backoff_ms: None,
            event_filter: None,
            proposed_by_actor_id: None,
            approval_state: None,
            last_output_hash: None,
            running_since_ms: None,
            last_line_seen_at_ms: None,
            last_line_excerpt: None,
            restart_count: None,
        };
        let next_run_at_ms = if requested_enabled {
            compute_next_run_ms(&probe, now)?
        } else {
            None
        };
        return Ok(PreparedNewJob::Reminder(NewScheduledJob {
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
            enabled: requested_enabled,
            next_run_at_ms,
            now_ms: now,
        }));
    }

    // Script, watcher, or subscribed job family.
    let program = params.get("program").and_then(|v| v.as_str()).unwrap_or("");
    let args: Vec<String> = match params.get("args") {
        Some(Value::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| "args must be an array of strings".to_string())?;
                out.push(s.to_string());
            }
            out
        }
        Some(_) => return Err("args must be an array of strings".into()),
        None => Vec::new(),
    };
    let cwd = params
        .get("cwd")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let default_notify = match kind {
        "watcher" => "on_output",
        _ => "on_error",
    };
    let notify_when = params
        .get("notifyWhen")
        .and_then(|v| v.as_str())
        .unwrap_or(default_notify);
    if !matches!(
        notify_when,
        "always" | "on_error" | "on_output" | "on_change" | "never"
    ) {
        return Err(
            "notifyWhen must be 'always', 'on_error', 'on_output', 'on_change', or 'never'".into(),
        );
    }
    let timeout_secs = params
        .get("timeoutSecs")
        .and_then(|v| v.as_i64())
        .unwrap_or(60)
        .clamp(1, 600);
    let max_events_per_minute = params
        .get("maxEventsPerMinute")
        .and_then(|v| v.as_i64())
        .unwrap_or(20)
        .clamp(1, 600);
    let restart_initial_backoff_ms = params
        .get("restartInitialBackoffMs")
        .and_then(|v| v.as_i64())
        .unwrap_or(1000)
        .clamp(100, 60_000);
    let event_filter = params.get("eventFilter").cloned();

    validate_script_job_fields(
        name,
        program,
        &args,
        cwd.as_deref(),
        target,
        notify_when,
        message,
    )?;

    let operator = is_local_operator(state, caller).await;
    if !operator && caller.locality != nexus_contracts::Locality::Local {
        return Err("forbidden".into());
    }
    if kind == "subscribed" && operator && requested_enabled {
        return Err(
            "subscribed event triggers are not yet active; create with enabled: false".into(),
        );
    }
    let (enabled, approval_state, proposed_by_actor_id) = if operator {
        (requested_enabled, "approved".to_string(), None)
    } else {
        let pending_count = ScheduledJobs::new(&state.store)
            .list_pending_proposals()
            .await
            .map_err(|e| e.to_string())?
            .len();
        if pending_count >= 64 {
            return Err("too many pending job proposals; wait for operator review".into());
        }
        // Agents may propose a script/watcher job; it is stored switched off in Needs you
        // until the local operator switches it on.
        (false, "pending".to_string(), Some(owner.clone()))
    };

    let effective_schedule_kind = match kind {
        "watcher" => "continuous",
        "subscribed" => "event",
        _ => schedule_kind,
    };

    let probe = ScheduledJobRow {
        id: id.clone(),
        name: name.trim().into(),
        kind: kind.into(),
        target: target.trim().into(),
        delivery: delivery.into(),
        message: message.trim().into(),
        schedule_kind: effective_schedule_kind.into(),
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
        program: Some(program.trim().into()),
        args: Some(args.clone()),
        cwd: cwd.clone(),
        timeout_secs: Some(timeout_secs),
        notify_when: Some(notify_when.into()),
        max_events_per_minute: Some(max_events_per_minute),
        restart_initial_backoff_ms: Some(restart_initial_backoff_ms),
        event_filter: event_filter.clone(),
        proposed_by_actor_id: proposed_by_actor_id.clone(),
        approval_state: Some(approval_state.clone()),
        last_output_hash: None,
        running_since_ms: None,
        last_line_seen_at_ms: None,
        last_line_excerpt: None,
        restart_count: Some(0),
    };
    let next_run_at_ms = if enabled && kind == "script" {
        compute_next_run_ms(&probe, now)?
    } else {
        None
    };

    Ok(PreparedNewJob::ScriptFamily(NewScriptJob {
        id,
        name: probe.name,
        kind: probe.kind,
        program: program.trim().into(),
        args,
        cwd,
        timeout_secs,
        notify_when: notify_when.into(),
        max_events_per_minute,
        restart_initial_backoff_ms,
        event_filter,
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
        proposed_by_actor_id,
        approval_state,
        allowed_actors,
        enabled,
        next_run_at_ms,
        now_ms: now,
    }))
}

pub async fn rpc_jobs_create(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
    let created = match prepare_new_job(state, caller, params).await? {
        PreparedNewJob::Reminder(new_job) => ScheduledJobs::new(&state.store)
            .create(new_job)
            .await
            .map_err(|e| e.to_string())?,
        PreparedNewJob::ScriptFamily(new_job) => ScheduledJobs::new(&state.store)
            .create_script(new_job)
            .await
            .map_err(|e| e.to_string())?,
    };
    if created.approval_state.as_deref() == Some("pending") {
        publish_job_proposal_question(state, &created);
    }
    state.jobs_wake.notify_one();
    if let Some(agent_id) =
        crate::daemon::jobs_brief::resolve_target_agent_id(state, &caller.project, &created.target)
            .await
    {
        state.core_events.publish_jobs_updated(
            &agent_id,
            &created.id,
            "source_changed",
            created.updated_at_ms,
        );
    }
    Ok(json!({ "job": created }))
}

pub async fn rpc_jobs_create_idempotent(
    state: &AppState,
    caller: &Caller,
    params: &Value,
    call_id: &str,
    target_digest: &str,
) -> Result<JobsCreateIdempotentOutcome, String> {
    let outcome = match prepare_new_job(state, caller, params).await? {
        PreparedNewJob::Reminder(new_job) => ScheduledJobs::new(&state.store)
            .create_with_live_command_outcome(new_job, call_id, target_digest)
            .await
            .map_err(|e| e.to_string())?,
        PreparedNewJob::ScriptFamily(new_job) => ScheduledJobs::new(&state.store)
            .create_script_with_live_command_outcome(new_job, call_id, target_digest)
            .await
            .map_err(|e| e.to_string())?,
    };
    match outcome {
        nexus_store::repos::scheduled_jobs::ScheduledJobIdempotentCreate::Created(created) => {
            if created.approval_state.as_deref() == Some("pending") {
                publish_job_proposal_question(state, &created);
            }
            state.jobs_wake.notify_one();
            if let Some(agent_id) = crate::daemon::jobs_brief::resolve_target_agent_id(
                state,
                &caller.project,
                &created.target,
            )
            .await
            {
                state.core_events.publish_jobs_updated(
                    &agent_id,
                    &created.id,
                    "source_changed",
                    created.updated_at_ms,
                );
            }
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

pub async fn rpc_jobs_update(
    state: &AppState,
    caller: &Caller,
    params: &Value,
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
    if job.is_script_family() {
        if !is_local_operator(state, caller).await {
            return Err("forbidden".into());
        }
    } else if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let was_pending = job.approval_state.as_deref() == Some("pending");
    let old_target = job.target.clone();
    if let Some(name) = params.get("name").and_then(|v| v.as_str()) {
        job.name = name.trim().into();
    }
    if let Some(target) = params.get("target").and_then(|v| v.as_str()) {
        job.target = target.trim().into();
    }
    if let Some(message) = params.get("message").and_then(|v| v.as_str()) {
        job.message = message.trim().into();
    }
    if job.is_script_family() {
        if let Some(program) = params.get("program").and_then(|v| v.as_str()) {
            job.program = Some(program.trim().into());
        }
        if let Some(arr) = params.get("args").and_then(|v| v.as_array()) {
            let mut parsed = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| "args must be an array of strings".to_string())?;
                parsed.push(s.to_string());
            }
            job.args = Some(parsed);
        }
        if params.get("cwd").is_some() {
            job.cwd = params
                .get("cwd")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }
        if let Some(timeout) = params.get("timeoutSecs").and_then(|v| v.as_i64()) {
            job.timeout_secs = Some(timeout.clamp(1, 600));
        }
        if let Some(nw) = params.get("notifyWhen").and_then(|v| v.as_str()) {
            if !matches!(
                nw,
                "always" | "on_error" | "on_output" | "on_change" | "never"
            ) {
                return Err("invalid notifyWhen".into());
            }
            job.notify_when = Some(nw.into());
        }
        if let Some(rate) = params.get("maxEventsPerMinute").and_then(|v| v.as_i64()) {
            job.max_events_per_minute = Some(rate.clamp(1, 600));
        }
        if let Some(backoff) = params
            .get("restartInitialBackoffMs")
            .and_then(|v| v.as_i64())
        {
            job.restart_initial_backoff_ms = Some(backoff.clamp(100, 60_000));
        }
        if params.get("eventFilter").is_some() {
            job.event_filter = params.get("eventFilter").cloned();
        }
        validate_script_job_fields(
            &job.name,
            job.program.as_deref().unwrap_or(""),
            job.args.as_deref().unwrap_or(&[]),
            job.cwd.as_deref(),
            &job.target,
            job.notify_when.as_deref().unwrap_or("on_error"),
            &job.message,
        )?;
    } else {
        validate_job_fields(&job.name, &job.target, &job.message)?;
    }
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
            let code = item
                .as_str()
                .ok_or_else(|| "weekdays must be strings".to_string())?;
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
        if enabled && job.kind == "subscribed" {
            return Err("subscribed event triggers are not yet active".into());
        }
        job.enabled = enabled;
        if enabled && was_pending {
            job.approval_state = Some("approved".into());
        }
    }
    let now = now_ms();
    job.next_run_at_ms = if job.enabled && matches!(job.kind.as_str(), "reminder" | "script") {
        compute_next_run_ms(&job, now)?
    } else {
        None
    };
    job.updated_at_ms = now;
    let updated = ScheduledJobs::new(&state.store)
        .update(&job)
        .await
        .map_err(|e| e.to_string())?;
    if was_pending && updated.approval_state.as_deref() == Some("approved") {
        publish_job_proposal_settled(state, &updated.id, "approved");
    }
    state.jobs_wake.notify_one();
    let new_agent_id =
        crate::daemon::jobs_brief::resolve_target_agent_id(state, &caller.project, &updated.target)
            .await;
    if old_target != updated.target {
        if let Some(old_agent_id) =
            crate::daemon::jobs_brief::resolve_target_agent_id(state, &caller.project, &old_target)
                .await
        {
            if new_agent_id.as_deref() != Some(old_agent_id.as_str()) {
                state.core_events.publish_jobs_updated(
                    &old_agent_id,
                    &updated.id,
                    "source_changed",
                    updated.updated_at_ms,
                );
            }
        }
    }
    if let Some(agent_id) = new_agent_id {
        state.core_events.publish_jobs_updated(
            &agent_id,
            &updated.id,
            "source_changed",
            updated.updated_at_ms,
        );
    }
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
    if job.is_script_family() {
        if !is_local_operator(state, caller).await {
            return Err("forbidden".into());
        }
        if enabled && job.kind == "subscribed" {
            return Err("subscribed event triggers are not yet active".into());
        }
    } else if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let was_pending = job.approval_state.as_deref() == Some("pending");
    let now = now_ms();
    job.enabled = enabled;
    if enabled && was_pending {
        job.approval_state = Some("approved".into());
    }
    job.next_run_at_ms = if enabled && matches!(job.kind.as_str(), "reminder" | "script") {
        compute_next_run_ms(&job, now)?
    } else {
        None
    };
    job.updated_at_ms = now;
    let updated = ScheduledJobs::new(&state.store)
        .update(&job)
        .await
        .map_err(|e| e.to_string())?;
    if was_pending && updated.approval_state.as_deref() == Some("approved") {
        publish_job_proposal_settled(state, &updated.id, "approved");
    }
    state.jobs_wake.notify_one();
    if let Some(agent_id) =
        crate::daemon::jobs_brief::resolve_target_agent_id(state, &caller.project, &updated.target)
            .await
    {
        state.core_events.publish_jobs_updated(
            &agent_id,
            &updated.id,
            "source_changed",
            updated.updated_at_ms,
        );
    }
    Ok(json!({ "job": updated }))
}

pub async fn rpc_jobs_delete(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if job.is_script_family() {
        if !is_local_operator(state, caller).await {
            return Err("forbidden".into());
        }
    } else if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let was_pending = job.approval_state.as_deref() == Some("pending");
    let deleted = ScheduledJobs::new(&state.store)
        .delete(id)
        .await
        .map_err(|e| e.to_string())?;
    if deleted && was_pending {
        publish_job_proposal_settled(state, id, "deleted");
    }
    state.jobs_wake.notify_one();
    if deleted {
        if let Some(agent_id) =
            crate::daemon::jobs_brief::resolve_target_agent_id(state, &caller.project, &job.target)
                .await
        {
            state
                .core_events
                .publish_jobs_updated(&agent_id, id, "source_changed", now_ms());
        }
    }
    Ok(json!({ "deleted": deleted, "id": id }))
}

pub async fn rpc_jobs_run_now(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "id is required".to_string())?;
    let job = ScheduledJobs::new(&state.store)
        .get(id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("job not found: {id}"))?;
    if job.is_script_family() {
        if !is_local_operator(state, caller).await {
            return Err("forbidden".into());
        }
        if job.approval_state.as_deref() != Some("approved") {
            return Err("job is pending operator approval".into());
        }
    } else if !can_manage_job_authorized(state, caller, &job).await {
        return Err("forbidden".into());
    }
    let status = Box::pin(execute_due_job(state, &job, now_ms(), true)).await?;
    Ok(json!({ "id": id, "status": status }))
}

pub async fn rpc_jobs_runs(
    state: &AppState,
    caller: &Caller,
    params: &Value,
) -> Result<Value, String> {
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
            program: None,
            args: None,
            cwd: None,
            timeout_secs: None,
            notify_when: None,
            max_events_per_minute: None,
            restart_initial_backoff_ms: None,
            event_filter: None,
            proposed_by_actor_id: None,
            approval_state: None,
            last_output_hash: None,
            running_since_ms: None,
            last_line_seen_at_ms: None,
            last_line_excerpt: None,
            restart_count: None,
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
