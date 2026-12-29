//! Durable scheduled reminder jobs and run history in `nexus.db`.
//!
//! Node-owned, cross-platform (Linux, macOS, Windows), with zero Lens/project/ticket
//! concepts: a job knows a schedule, a target (agent or thread), and a message.

use nexus_common::error::NexusError;
use serde::{Deserialize, Serialize};

use crate::Store;

pub const SCHEDULED_JOBS_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS scheduled_jobs (
    id                  TEXT PRIMARY KEY,
    name                TEXT NOT NULL,
    kind                TEXT NOT NULL DEFAULT 'reminder' CHECK (kind IN ('reminder')),
    target              TEXT NOT NULL,
    delivery            TEXT NOT NULL DEFAULT 'wake' CHECK (delivery IN ('wake', 'quiet')),
    message             TEXT NOT NULL,
    schedule_kind       TEXT NOT NULL CHECK (schedule_kind IN ('interval', 'daily', 'weekly', 'once')),
    interval_secs       INTEGER,
    clock_hour          INTEGER,
    clock_minute        INTEGER,
    weekdays_json       TEXT NOT NULL DEFAULT '[]',
    run_at_ms           INTEGER,
    time_zone           TEXT NOT NULL DEFAULT 'UTC',
    misfire_policy      TEXT NOT NULL DEFAULT 'skip' CHECK (misfire_policy IN ('skip', 'run_once')),
    owner_actor_id      TEXT NOT NULL,
    allowed_actors_json TEXT NOT NULL DEFAULT '[]',
    enabled             INTEGER NOT NULL DEFAULT 1,
    next_run_at_ms      INTEGER,
    last_run_at_ms      INTEGER,
    last_status         TEXT,
    last_error          TEXT,
    created_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_due
    ON scheduled_jobs(enabled, next_run_at_ms);

CREATE TABLE IF NOT EXISTS scheduled_job_runs (
    id               TEXT PRIMARY KEY,
    job_id           TEXT NOT NULL,
    scheduled_for_ms INTEGER NOT NULL,
    started_at_ms    INTEGER NOT NULL,
    finished_at_ms   INTEGER NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('ok', 'failed', 'skipped')),
    message_id       TEXT,
    error            TEXT
);
CREATE INDEX IF NOT EXISTS idx_scheduled_job_runs_job_time
    ON scheduled_job_runs(job_id, started_at_ms DESC);

CREATE TABLE IF NOT EXISTS live_command_outcomes (
    call_id       TEXT PRIMARY KEY,
    method        TEXT NOT NULL,
    target_digest TEXT NOT NULL,
    resource_id   TEXT,
    outcome_json  TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS scheduled_script_jobs (
    id                         TEXT PRIMARY KEY,
    name                       TEXT NOT NULL,
    kind                       TEXT NOT NULL CHECK (kind IN ('script', 'watcher', 'subscribed')),
    program                    TEXT NOT NULL,
    args_json                  TEXT NOT NULL DEFAULT '[]',
    cwd                        TEXT,
    timeout_secs               INTEGER NOT NULL DEFAULT 60,
    notify_when                TEXT NOT NULL DEFAULT 'on_error' CHECK (notify_when IN ('always', 'on_error', 'on_output', 'on_change', 'never')),
    max_events_per_minute      INTEGER NOT NULL DEFAULT 20,
    restart_initial_backoff_ms INTEGER NOT NULL DEFAULT 1000,
    event_filter_json          TEXT,
    target                     TEXT NOT NULL DEFAULT '',
    delivery                   TEXT NOT NULL DEFAULT 'wake' CHECK (delivery IN ('wake', 'quiet')),
    message                    TEXT NOT NULL DEFAULT '',
    schedule_kind              TEXT NOT NULL DEFAULT 'interval' CHECK (schedule_kind IN ('interval', 'daily', 'weekly', 'once', 'continuous', 'event')),
    interval_secs              INTEGER,
    clock_hour                 INTEGER,
    clock_minute               INTEGER,
    weekdays_json              TEXT NOT NULL DEFAULT '[]',
    run_at_ms                  INTEGER,
    time_zone                  TEXT NOT NULL DEFAULT 'UTC',
    misfire_policy             TEXT NOT NULL DEFAULT 'skip' CHECK (misfire_policy IN ('skip', 'run_once')),
    owner_actor_id             TEXT NOT NULL,
    proposed_by_actor_id       TEXT,
    approval_state             TEXT NOT NULL DEFAULT 'approved' CHECK (approval_state IN ('approved', 'pending')),
    allowed_actors_json        TEXT NOT NULL DEFAULT '[]',
    enabled                    INTEGER NOT NULL DEFAULT 1,
    next_run_at_ms             INTEGER,
    last_run_at_ms             INTEGER,
    last_status                TEXT,
    last_error                 TEXT,
    last_output_hash           TEXT,
    running_since_ms           INTEGER,
    last_line_seen_at_ms       INTEGER,
    last_line_excerpt          TEXT,
    restart_count              INTEGER NOT NULL DEFAULT 0,
    created_at_ms              INTEGER NOT NULL,
    updated_at_ms              INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_scheduled_script_jobs_due
    ON scheduled_script_jobs(enabled, kind, next_run_at_ms);

CREATE TABLE IF NOT EXISTS scheduled_script_job_runs (
    id               TEXT PRIMARY KEY,
    job_id           TEXT NOT NULL,
    scheduled_for_ms INTEGER NOT NULL,
    started_at_ms    INTEGER NOT NULL,
    finished_at_ms   INTEGER NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('running', 'ok', 'failed', 'skipped')),
    exit_code        INTEGER,
    timed_out        INTEGER NOT NULL DEFAULT 0,
    duration_ms      INTEGER,
    output_hash      TEXT,
    output_excerpt   TEXT,
    message_id       TEXT,
    error            TEXT
);
CREATE INDEX IF NOT EXISTS idx_scheduled_script_job_runs_job_time
    ON scheduled_script_job_runs(job_id, started_at_ms DESC);
"#;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledJobRow {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub target: String,
    pub delivery: String,
    pub message: String,
    pub schedule_kind: String,
    pub interval_secs: Option<i64>,
    pub clock_hour: Option<i64>,
    pub clock_minute: Option<i64>,
    pub weekdays: Vec<String>,
    pub run_at_ms: Option<i64>,
    pub time_zone: String,
    pub misfire_policy: String,
    pub owner_actor_id: String,
    pub allowed_actors: Vec<String>,
    pub enabled: bool,
    pub next_run_at_ms: Option<i64>,
    pub last_run_at_ms: Option<i64>,
    pub last_status: Option<String>,
    pub last_error: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_when: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_events_per_minute: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_initial_backoff_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_filter: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposed_by_actor_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_output_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_since_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_line_seen_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_line_excerpt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_count: Option<i64>,
}

impl ScheduledJobRow {
    pub fn is_script_family(&self) -> bool {
        matches!(self.kind.as_str(), "script" | "watcher" | "subscribed")
    }
}

#[derive(Debug, Clone)]
pub struct NewScriptJob {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub timeout_secs: i64,
    pub notify_when: String,
    pub max_events_per_minute: i64,
    pub restart_initial_backoff_ms: i64,
    pub event_filter: Option<serde_json::Value>,
    pub target: String,
    pub delivery: String,
    pub message: String,
    pub schedule_kind: String,
    pub interval_secs: Option<i64>,
    pub clock_hour: Option<i64>,
    pub clock_minute: Option<i64>,
    pub weekdays: Vec<String>,
    pub run_at_ms: Option<i64>,
    pub time_zone: String,
    pub misfire_policy: String,
    pub owner_actor_id: String,
    pub proposed_by_actor_id: Option<String>,
    pub approval_state: String,
    pub allowed_actors: Vec<String>,
    pub enabled: bool,
    pub next_run_at_ms: Option<i64>,
    pub now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct NewScheduledJob {
    pub id: String,
    pub name: String,
    pub target: String,
    pub delivery: String,
    pub message: String,
    pub schedule_kind: String,
    pub interval_secs: Option<i64>,
    pub clock_hour: Option<i64>,
    pub clock_minute: Option<i64>,
    pub weekdays: Vec<String>,
    pub run_at_ms: Option<i64>,
    pub time_zone: String,
    pub misfire_policy: String,
    pub owner_actor_id: String,
    pub allowed_actors: Vec<String>,
    pub enabled: bool,
    pub next_run_at_ms: Option<i64>,
    pub now_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledJobRunRow {
    pub id: String,
    pub job_id: String,
    pub scheduled_for_ms: i64,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    pub status: String,
    pub message_id: Option<String>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timed_out: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_excerpt: Option<String>,
}

pub struct NewScriptJobRun {
    pub id: String,
    pub job_id: String,
    pub scheduled_for_ms: i64,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    pub status: String,
    pub exit_code: Option<i64>,
    pub timed_out: bool,
    pub duration_ms: Option<i64>,
    pub output_hash: Option<String>,
    pub output_excerpt: Option<String>,
    pub message_id: Option<String>,
    pub error: Option<String>,
}

pub struct NewScheduledJobRun {
    pub id: String,
    pub job_id: String,
    pub scheduled_for_ms: i64,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    pub status: String,
    pub message_id: Option<String>,
    pub error: Option<String>,
}

pub struct ScheduledJobs<'a> {
    store: &'a Store,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveCommandOutcomeRow {
    pub call_id: String,
    pub method: String,
    pub target_digest: String,
    pub resource_id: Option<String>,
    pub outcome_json: String,
    pub created_at_ms: i64,
}

pub enum ScheduledJobIdempotentCreate {
    Created(ScheduledJobRow),
    ExistingOutcome {
        target_digest: String,
        outcome_json: String,
    },
}

pub struct LiveCommandOutcomes<'a> {
    store: &'a Store,
}

impl<'a> LiveCommandOutcomes<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn get(&self, call_id: &str) -> Result<Option<LiveCommandOutcomeRow>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT call_id, method, target_digest, resource_id, outcome_json, created_at_ms \
                 FROM live_command_outcomes WHERE call_id = ?1",
                libsql::params![call_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(LiveCommandOutcomeRow {
                call_id: row.get(0).map_err(store_err)?,
                method: row.get(1).map_err(store_err)?,
                target_digest: row.get(2).map_err(store_err)?,
                resource_id: row.get(3).map_err(store_err)?,
                outcome_json: row.get(4).map_err(store_err)?,
                created_at_ms: row.get(5).map_err(store_err)?,
            })),
            None => Ok(None),
        }
    }

    pub async fn record_if_absent(&self, row: &LiveCommandOutcomeRow) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("live_command_outcomes.record")
            .await?;
        let res = tx
            .execute(
                "INSERT OR IGNORE INTO live_command_outcomes (
                    call_id, method, target_digest, resource_id, outcome_json, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                libsql::params![
                    row.call_id.as_str(),
                    row.method.as_str(),
                    row.target_digest.as_str(),
                    row.resource_id.as_deref(),
                    row.outcome_json.as_str(),
                    row.created_at_ms,
                ],
            )
            .await;
        if let Err(err) = res {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    pub async fn upsert(&self, row: &LiveCommandOutcomeRow) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("live_command_outcomes.upsert")
            .await?;
        let res = tx
            .execute(
                "INSERT INTO live_command_outcomes (
                    call_id, method, target_digest, resource_id, outcome_json, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(call_id) DO UPDATE SET
                    outcome_json = excluded.outcome_json,
                    resource_id = COALESCE(excluded.resource_id, live_command_outcomes.resource_id)",
                libsql::params![
                    row.call_id.as_str(),
                    row.method.as_str(),
                    row.target_digest.as_str(),
                    row.resource_id.as_deref(),
                    row.outcome_json.as_str(),
                    row.created_at_ms,
                ],
            )
            .await;
        if let Err(err) = res {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    pub async fn delete(&self, call_id: &str) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("live_command_outcomes.delete")
            .await?;
        let res = tx
            .execute(
                "DELETE FROM live_command_outcomes WHERE call_id = ?1",
                libsql::params![call_id],
            )
            .await;
        if let Err(err) = res {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    /// Reconcile whether an operator send with `idempotency_key` already committed a row in
    /// `messages` (even if the daemon crashed before persisting its `live_command_outcomes` row).
    pub async fn find_committed_operator_message_by_idempotency_key(
        &self,
        sender_session_id: &str,
        idempotency_key: &str,
    ) -> Result<Option<String>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT message_id FROM messages \
                 WHERE sender_session_id = ?1 \
                   AND (idempotency_key = ?2 OR json_extract(metadata_json, '$.liveCommandCallId') = ?2) \
                 ORDER BY created_at DESC LIMIT 1",
                libsql::params![sender_session_id, idempotency_key],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row.get::<String>(0).map_err(store_err)?)),
            None => Ok(None),
        }
    }

    /// Reconcile whether an operator send committed under either its signed `call_id`
    /// (`metadata_json.liveCommandCallId` or `idempotency_key`) or a distinct `extra_key`
    /// (`clientMessageId` / explicit `idempotencyKey`).
    pub async fn find_committed_operator_message_by_call_or_key(
        &self,
        sender_session_id: &str,
        call_id: &str,
        extra_key: Option<&str>,
    ) -> Result<Option<String>, NexusError> {
        if let Some(mid) = self
            .find_committed_operator_message_by_idempotency_key(sender_session_id, call_id)
            .await?
        {
            return Ok(Some(mid));
        }
        if let Some(key) = extra_key.map(str::trim).filter(|k| !k.is_empty() && *k != call_id) {
            return self
                .find_committed_operator_message_by_idempotency_key(sender_session_id, key)
                .await;
        }
        Ok(None)
    }
}

fn store_err(e: impl std::fmt::Display) -> NexusError {
    NexusError::Store(e.to_string())
}

fn parse_string_vec(raw: &str) -> Vec<String> {
    serde_json::from_str::<Vec<String>>(raw).unwrap_or_default()
}

fn decode_job_row(row: &libsql::Row) -> Result<ScheduledJobRow, NexusError> {
    let weekdays_raw: String = row.get(10).map_err(store_err)?;
    let allowed_raw: String = row.get(15).map_err(store_err)?;
    let enabled_int: i64 = row.get(16).map_err(store_err)?;
    Ok(ScheduledJobRow {
        id: row.get(0).map_err(store_err)?,
        name: row.get(1).map_err(store_err)?,
        kind: row.get(2).map_err(store_err)?,
        target: row.get(3).map_err(store_err)?,
        delivery: row.get(4).map_err(store_err)?,
        message: row.get(5).map_err(store_err)?,
        schedule_kind: row.get(6).map_err(store_err)?,
        interval_secs: row.get(7).map_err(store_err)?,
        clock_hour: row.get(8).map_err(store_err)?,
        clock_minute: row.get(9).map_err(store_err)?,
        weekdays: parse_string_vec(&weekdays_raw),
        run_at_ms: row.get(11).map_err(store_err)?,
        time_zone: row.get(12).map_err(store_err)?,
        misfire_policy: row.get(13).map_err(store_err)?,
        owner_actor_id: row.get(14).map_err(store_err)?,
        allowed_actors: parse_string_vec(&allowed_raw),
        enabled: enabled_int != 0,
        next_run_at_ms: row.get(17).map_err(store_err)?,
        last_run_at_ms: row.get(18).map_err(store_err)?,
        last_status: row.get(19).map_err(store_err)?,
        last_error: row.get(20).map_err(store_err)?,
        created_at_ms: row.get(21).map_err(store_err)?,
        updated_at_ms: row.get(22).map_err(store_err)?,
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
    })
}

const SCRIPT_JOB_SELECT_COLS: &str = "\
    id, name, kind, program, args_json, cwd, timeout_secs, notify_when, \
    max_events_per_minute, restart_initial_backoff_ms, event_filter_json, \
    target, delivery, message, schedule_kind, interval_secs, clock_hour, \
    clock_minute, weekdays_json, run_at_ms, time_zone, misfire_policy, \
    owner_actor_id, proposed_by_actor_id, approval_state, allowed_actors_json, \
    enabled, next_run_at_ms, last_run_at_ms, last_status, last_error, \
    last_output_hash, running_since_ms, last_line_seen_at_ms, last_line_excerpt, \
    restart_count, created_at_ms, updated_at_ms";

fn decode_script_job_row(row: &libsql::Row) -> Result<ScheduledJobRow, NexusError> {
    let args_raw: String = row.get(4).map_err(store_err)?;
    let event_filter_raw: Option<String> = row.get(10).map_err(store_err)?;
    let weekdays_raw: String = row.get(18).map_err(store_err)?;
    let allowed_raw: String = row.get(25).map_err(store_err)?;
    let enabled_int: i64 = row.get(26).map_err(store_err)?;
    Ok(ScheduledJobRow {
        id: row.get(0).map_err(store_err)?,
        name: row.get(1).map_err(store_err)?,
        kind: row.get(2).map_err(store_err)?,
        program: Some(row.get(3).map_err(store_err)?),
        args: Some(parse_string_vec(&args_raw)),
        cwd: row.get(5).map_err(store_err)?,
        timeout_secs: Some(row.get(6).map_err(store_err)?),
        notify_when: Some(row.get(7).map_err(store_err)?),
        max_events_per_minute: Some(row.get(8).map_err(store_err)?),
        restart_initial_backoff_ms: Some(row.get(9).map_err(store_err)?),
        event_filter: event_filter_raw
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok()),
        target: row.get(11).map_err(store_err)?,
        delivery: row.get(12).map_err(store_err)?,
        message: row.get(13).map_err(store_err)?,
        schedule_kind: row.get(14).map_err(store_err)?,
        interval_secs: row.get(15).map_err(store_err)?,
        clock_hour: row.get(16).map_err(store_err)?,
        clock_minute: row.get(17).map_err(store_err)?,
        weekdays: parse_string_vec(&weekdays_raw),
        run_at_ms: row.get(19).map_err(store_err)?,
        time_zone: row.get(20).map_err(store_err)?,
        misfire_policy: row.get(21).map_err(store_err)?,
        owner_actor_id: row.get(22).map_err(store_err)?,
        proposed_by_actor_id: row.get(23).map_err(store_err)?,
        approval_state: Some(row.get(24).map_err(store_err)?),
        allowed_actors: parse_string_vec(&allowed_raw),
        enabled: enabled_int != 0,
        next_run_at_ms: row.get(27).map_err(store_err)?,
        last_run_at_ms: row.get(28).map_err(store_err)?,
        last_status: row.get(29).map_err(store_err)?,
        last_error: row.get(30).map_err(store_err)?,
        last_output_hash: row.get(31).map_err(store_err)?,
        running_since_ms: row.get(32).map_err(store_err)?,
        last_line_seen_at_ms: row.get(33).map_err(store_err)?,
        last_line_excerpt: row.get(34).map_err(store_err)?,
        restart_count: Some(row.get(35).map_err(store_err)?),
        created_at_ms: row.get(36).map_err(store_err)?,
        updated_at_ms: row.get(37).map_err(store_err)?,
    })
}

const JOB_SELECT_COLS: &str = "\
    id, name, kind, target, delivery, message, \
    schedule_kind, interval_secs, clock_hour, clock_minute, weekdays_json, \
    run_at_ms, time_zone, misfire_policy, owner_actor_id, allowed_actors_json, \
    enabled, next_run_at_ms, last_run_at_ms, last_status, last_error, \
    created_at_ms, updated_at_ms";

impl<'a> ScheduledJobs<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn create(&self, job: NewScheduledJob) -> Result<ScheduledJobRow, NexusError> {
        let weekdays_json = serde_json::to_string(&job.weekdays).map_err(store_err)?;
        let allowed_json = serde_json::to_string(&job.allowed_actors).map_err(store_err)?;
        let tx = self.store.begin_write_txn("scheduled_jobs.create").await?;
        let res = tx
            .execute(
                "INSERT INTO scheduled_jobs (
                    id, name, kind, target, delivery, message,
                    schedule_kind, interval_secs, clock_hour, clock_minute, weekdays_json,
                    run_at_ms, time_zone, misfire_policy, owner_actor_id, allowed_actors_json,
                    enabled, next_run_at_ms, created_at_ms, updated_at_ms
                 ) VALUES (
                    ?1, ?2, 'reminder', ?3, ?4, ?5,
                    ?6, ?7, ?8, ?9, ?10,
                    ?11, ?12, ?13, ?14, ?15,
                    ?16, ?17, ?18, ?19
                 )",
                libsql::params![
                    job.id.as_str(),
                    job.name.as_str(),
                    job.target.as_str(),
                    job.delivery.as_str(),
                    job.message.as_str(),
                    job.schedule_kind.as_str(),
                    job.interval_secs,
                    job.clock_hour,
                    job.clock_minute,
                    weekdays_json.as_str(),
                    job.run_at_ms,
                    job.time_zone.as_str(),
                    job.misfire_policy.as_str(),
                    job.owner_actor_id.as_str(),
                    allowed_json.as_str(),
                    if job.enabled { 1i64 } else { 0i64 },
                    job.next_run_at_ms,
                    job.now_ms,
                    job.now_ms,
                ],
            )
            .await;
        if let Err(err) = res {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await?;
        self.get(&job.id)
            .await?
            .ok_or_else(|| NexusError::Store("created scheduled job missing".into()))
    }

    /// Create a scheduled job and persist its `live.command` request identity (`call_id`,
    /// `target_digest`, and serialized outcome envelope) atomically in the same SQLite write
    /// transaction. If `call_id` already exists in `live_command_outcomes`, returns the stored
    /// digest and outcome without inserting a second job.
    pub async fn create_with_live_command_outcome(
        &self,
        job: NewScheduledJob,
        call_id: &str,
        target_digest: &str,
    ) -> Result<ScheduledJobIdempotentCreate, NexusError> {
        let weekdays_json = serde_json::to_string(&job.weekdays).map_err(store_err)?;
        let allowed_json = serde_json::to_string(&job.allowed_actors).map_err(store_err)?;
        let created_row = ScheduledJobRow {
            id: job.id.clone(),
            name: job.name.clone(),
            kind: "reminder".into(),
            target: job.target.clone(),
            delivery: job.delivery.clone(),
            message: job.message.clone(),
            schedule_kind: job.schedule_kind.clone(),
            interval_secs: job.interval_secs,
            clock_hour: job.clock_hour,
            clock_minute: job.clock_minute,
            weekdays: job.weekdays.clone(),
            run_at_ms: job.run_at_ms,
            time_zone: job.time_zone.clone(),
            misfire_policy: job.misfire_policy.clone(),
            owner_actor_id: job.owner_actor_id.clone(),
            allowed_actors: job.allowed_actors.clone(),
            enabled: job.enabled,
            next_run_at_ms: job.next_run_at_ms,
            last_run_at_ms: None,
            last_status: None,
            last_error: None,
            created_at_ms: job.now_ms,
            updated_at_ms: job.now_ms,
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
        let outcome_json = serde_json::to_string(&serde_json::json!({
            "ok": true,
            "callId": call_id,
            "status": "done",
            "result": { "job": &created_row },
        }))
        .map_err(store_err)?;

        let tx = self
            .store
            .begin_write_txn("scheduled_jobs.create_idempotent")
            .await?;

        let existing = {
            let mut rows = match tx
                .query(
                    "SELECT target_digest, outcome_json FROM live_command_outcomes WHERE call_id = ?1",
                    libsql::params![call_id],
                )
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            };
            match rows.next().await.map_err(store_err) {
                Ok(Some(row)) => {
                    let stored_digest: String = match row.get(0).map_err(store_err) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = tx.rollback(&err).await;
                            return Err(err);
                        }
                    };
                    let stored_outcome: String = match row.get(1).map_err(store_err) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = tx.rollback(&err).await;
                            return Err(err);
                        }
                    };
                    Some((stored_digest, stored_outcome))
                }
                Ok(None) => None,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            }
        };

        if let Some((stored_digest, stored_outcome)) = existing {
            tx.commit().await?;
            return Ok(ScheduledJobIdempotentCreate::ExistingOutcome {
                target_digest: stored_digest,
                outcome_json: stored_outcome,
            });
        }

        let insert_job = tx
            .execute(
                "INSERT INTO scheduled_jobs (
                    id, name, kind, target, delivery, message,
                    schedule_kind, interval_secs, clock_hour, clock_minute, weekdays_json,
                    run_at_ms, time_zone, misfire_policy, owner_actor_id, allowed_actors_json,
                    enabled, next_run_at_ms, created_at_ms, updated_at_ms
                 ) VALUES (
                    ?1, ?2, 'reminder', ?3, ?4, ?5,
                    ?6, ?7, ?8, ?9, ?10,
                    ?11, ?12, ?13, ?14, ?15,
                    ?16, ?17, ?18, ?19
                 )",
                libsql::params![
                    job.id.as_str(),
                    job.name.as_str(),
                    job.target.as_str(),
                    job.delivery.as_str(),
                    job.message.as_str(),
                    job.schedule_kind.as_str(),
                    job.interval_secs,
                    job.clock_hour,
                    job.clock_minute,
                    weekdays_json.as_str(),
                    job.run_at_ms,
                    job.time_zone.as_str(),
                    job.misfire_policy.as_str(),
                    job.owner_actor_id.as_str(),
                    allowed_json.as_str(),
                    if job.enabled { 1i64 } else { 0i64 },
                    job.next_run_at_ms,
                    job.now_ms,
                    job.now_ms,
                ],
            )
            .await;
        if let Err(err) = insert_job {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }

        let insert_outcome = tx
            .execute(
                "INSERT INTO live_command_outcomes (
                    call_id, method, target_digest, resource_id, outcome_json, created_at_ms
                 ) VALUES (?1, 'jobs.create', ?2, ?3, ?4, ?5)",
                libsql::params![
                    call_id,
                    target_digest,
                    job.id.as_str(),
                    outcome_json.as_str(),
                    job.now_ms,
                ],
            )
            .await;
        if let Err(err) = insert_outcome {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }

        tx.commit().await?;
        Ok(ScheduledJobIdempotentCreate::Created(created_row))
    }

    pub async fn create_script(&self, job: NewScriptJob) -> Result<ScheduledJobRow, NexusError> {
        let args_json = serde_json::to_string(&job.args).map_err(store_err)?;
        let weekdays_json = serde_json::to_string(&job.weekdays).map_err(store_err)?;
        let allowed_json = serde_json::to_string(&job.allowed_actors).map_err(store_err)?;
        let event_filter_json = job
            .event_filter
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(store_err)?;
        let tx = self
            .store
            .begin_write_txn("scheduled_script_jobs.create")
            .await?;
        let res = tx
            .execute(
                "INSERT INTO scheduled_script_jobs (
                    id, name, kind, program, args_json, cwd, timeout_secs, notify_when,
                    max_events_per_minute, restart_initial_backoff_ms, event_filter_json,
                    target, delivery, message, schedule_kind, interval_secs, clock_hour,
                    clock_minute, weekdays_json, run_at_ms, time_zone, misfire_policy,
                    owner_actor_id, proposed_by_actor_id, approval_state, allowed_actors_json,
                    enabled, next_run_at_ms, created_at_ms, updated_at_ms
                 ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                    ?9, ?10, ?11,
                    ?12, ?13, ?14, ?15, ?16, ?17,
                    ?18, ?19, ?20, ?21, ?22,
                    ?23, ?24, ?25, ?26,
                    ?27, ?28, ?29, ?30
                 )",
                libsql::params![
                    job.id.as_str(),
                    job.name.as_str(),
                    job.kind.as_str(),
                    job.program.as_str(),
                    args_json.as_str(),
                    job.cwd.as_deref(),
                    job.timeout_secs,
                    job.notify_when.as_str(),
                    job.max_events_per_minute,
                    job.restart_initial_backoff_ms,
                    event_filter_json.as_deref(),
                    job.target.as_str(),
                    job.delivery.as_str(),
                    job.message.as_str(),
                    job.schedule_kind.as_str(),
                    job.interval_secs,
                    job.clock_hour,
                    job.clock_minute,
                    weekdays_json.as_str(),
                    job.run_at_ms,
                    job.time_zone.as_str(),
                    job.misfire_policy.as_str(),
                    job.owner_actor_id.as_str(),
                    job.proposed_by_actor_id.as_deref(),
                    job.approval_state.as_str(),
                    allowed_json.as_str(),
                    if job.enabled { 1i64 } else { 0i64 },
                    job.next_run_at_ms,
                    job.now_ms,
                    job.now_ms,
                ],
            )
            .await;
        if let Err(err) = res {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await?;
        self.get(&job.id)
            .await?
            .ok_or_else(|| NexusError::Store("created scheduled script job missing".into()))
    }

    pub async fn create_script_with_live_command_outcome(
        &self,
        job: NewScriptJob,
        call_id: &str,
        target_digest: &str,
    ) -> Result<ScheduledJobIdempotentCreate, NexusError> {
        let args_json = serde_json::to_string(&job.args).map_err(store_err)?;
        let weekdays_json = serde_json::to_string(&job.weekdays).map_err(store_err)?;
        let allowed_json = serde_json::to_string(&job.allowed_actors).map_err(store_err)?;
        let event_filter_json = job
            .event_filter
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(store_err)?;
        let created_row = ScheduledJobRow {
            id: job.id.clone(),
            name: job.name.clone(),
            kind: job.kind.clone(),
            target: job.target.clone(),
            delivery: job.delivery.clone(),
            message: job.message.clone(),
            schedule_kind: job.schedule_kind.clone(),
            interval_secs: job.interval_secs,
            clock_hour: job.clock_hour,
            clock_minute: job.clock_minute,
            weekdays: job.weekdays.clone(),
            run_at_ms: job.run_at_ms,
            time_zone: job.time_zone.clone(),
            misfire_policy: job.misfire_policy.clone(),
            owner_actor_id: job.owner_actor_id.clone(),
            allowed_actors: job.allowed_actors.clone(),
            enabled: job.enabled,
            next_run_at_ms: job.next_run_at_ms,
            last_run_at_ms: None,
            last_status: None,
            last_error: None,
            created_at_ms: job.now_ms,
            updated_at_ms: job.now_ms,
            program: Some(job.program.clone()),
            args: Some(job.args.clone()),
            cwd: job.cwd.clone(),
            timeout_secs: Some(job.timeout_secs),
            notify_when: Some(job.notify_when.clone()),
            max_events_per_minute: Some(job.max_events_per_minute),
            restart_initial_backoff_ms: Some(job.restart_initial_backoff_ms),
            event_filter: job.event_filter.clone(),
            proposed_by_actor_id: job.proposed_by_actor_id.clone(),
            approval_state: Some(job.approval_state.clone()),
            last_output_hash: None,
            running_since_ms: None,
            last_line_seen_at_ms: None,
            last_line_excerpt: None,
            restart_count: Some(0),
        };
        let outcome_json = serde_json::to_string(&serde_json::json!({
            "ok": true,
            "callId": call_id,
            "status": "done",
            "result": { "job": &created_row },
        }))
        .map_err(store_err)?;

        let tx = self
            .store
            .begin_write_txn("scheduled_script_jobs.create_idempotent")
            .await?;

        let existing = {
            let mut rows = match tx
                .query(
                    "SELECT target_digest, outcome_json FROM live_command_outcomes WHERE call_id = ?1",
                    libsql::params![call_id],
                )
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            };
            match rows.next().await.map_err(store_err) {
                Ok(Some(row)) => {
                    let stored_digest: String = match row.get(0).map_err(store_err) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = tx.rollback(&err).await;
                            return Err(err);
                        }
                    };
                    let stored_outcome: String = match row.get(1).map_err(store_err) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = tx.rollback(&err).await;
                            return Err(err);
                        }
                    };
                    Some((stored_digest, stored_outcome))
                }
                Ok(None) => None,
                Err(err) => {
                    let _ = tx.rollback(&err).await;
                    return Err(err);
                }
            }
        };

        if let Some((stored_digest, stored_outcome)) = existing {
            tx.commit().await?;
            return Ok(ScheduledJobIdempotentCreate::ExistingOutcome {
                target_digest: stored_digest,
                outcome_json: stored_outcome,
            });
        }

        let insert_job = tx
            .execute(
                "INSERT INTO scheduled_script_jobs (
                    id, name, kind, program, args_json, cwd, timeout_secs, notify_when,
                    max_events_per_minute, restart_initial_backoff_ms, event_filter_json,
                    target, delivery, message, schedule_kind, interval_secs, clock_hour,
                    clock_minute, weekdays_json, run_at_ms, time_zone, misfire_policy,
                    owner_actor_id, proposed_by_actor_id, approval_state, allowed_actors_json,
                    enabled, next_run_at_ms, created_at_ms, updated_at_ms
                 ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                    ?9, ?10, ?11,
                    ?12, ?13, ?14, ?15, ?16, ?17,
                    ?18, ?19, ?20, ?21, ?22,
                    ?23, ?24, ?25, ?26,
                    ?27, ?28, ?29, ?30
                 )",
                libsql::params![
                    job.id.as_str(),
                    job.name.as_str(),
                    job.kind.as_str(),
                    job.program.as_str(),
                    args_json.as_str(),
                    job.cwd.as_deref(),
                    job.timeout_secs,
                    job.notify_when.as_str(),
                    job.max_events_per_minute,
                    job.restart_initial_backoff_ms,
                    event_filter_json.as_deref(),
                    job.target.as_str(),
                    job.delivery.as_str(),
                    job.message.as_str(),
                    job.schedule_kind.as_str(),
                    job.interval_secs,
                    job.clock_hour,
                    job.clock_minute,
                    weekdays_json.as_str(),
                    job.run_at_ms,
                    job.time_zone.as_str(),
                    job.misfire_policy.as_str(),
                    job.owner_actor_id.as_str(),
                    job.proposed_by_actor_id.as_deref(),
                    job.approval_state.as_str(),
                    allowed_json.as_str(),
                    if job.enabled { 1i64 } else { 0i64 },
                    job.next_run_at_ms,
                    job.now_ms,
                    job.now_ms,
                ],
            )
            .await;
        if let Err(err) = insert_job {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }

        let insert_outcome = tx
            .execute(
                "INSERT INTO live_command_outcomes (
                    call_id, method, target_digest, resource_id, outcome_json, created_at_ms
                 ) VALUES (?1, 'jobs.create', ?2, ?3, ?4, ?5)",
                libsql::params![
                    call_id,
                    target_digest,
                    job.id.as_str(),
                    outcome_json.as_str(),
                    job.now_ms,
                ],
            )
            .await;
        if let Err(err) = insert_outcome {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }

        tx.commit().await?;
        Ok(ScheduledJobIdempotentCreate::Created(created_row))
    }

    pub async fn get(&self, id: &str) -> Result<Option<ScheduledJobRow>, NexusError> {
        let sql = format!("SELECT {JOB_SELECT_COLS} FROM scheduled_jobs WHERE id = ?1");
        let mut rows = self
            .store
            .conn
            .query(&sql, libsql::params![id])
            .await
            .map_err(store_err)?;
        if let Some(row) = rows.next().await.map_err(store_err)? {
            return Ok(Some(decode_job_row(&row)?));
        }
        let script_sql =
            format!("SELECT {SCRIPT_JOB_SELECT_COLS} FROM scheduled_script_jobs WHERE id = ?1");
        let mut script_rows = self
            .store
            .conn
            .query(&script_sql, libsql::params![id])
            .await
            .map_err(store_err)?;
        match script_rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(decode_script_job_row(&row)?)),
            None => Ok(None),
        }
    }

    pub async fn list(&self) -> Result<Vec<ScheduledJobRow>, NexusError> {
        let sql = format!(
            "SELECT {JOB_SELECT_COLS} FROM scheduled_jobs ORDER BY created_at_ms ASC, id ASC"
        );
        let mut rows = self.store.conn.query(&sql, ()).await.map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(decode_job_row(&row)?);
        }
        let script_sql = format!(
            "SELECT {SCRIPT_JOB_SELECT_COLS} FROM scheduled_script_jobs ORDER BY created_at_ms ASC, id ASC"
        );
        let mut script_rows = self
            .store
            .conn
            .query(&script_sql, ())
            .await
            .map_err(store_err)?;
        while let Some(row) = script_rows.next().await.map_err(store_err)? {
            out.push(decode_script_job_row(&row)?);
        }
        out.sort_by(|a, b| a.created_at_ms.cmp(&b.created_at_ms).then_with(|| a.id.cmp(&b.id)));
        Ok(out)
    }

    pub async fn list_enabled_watchers(&self) -> Result<Vec<ScheduledJobRow>, NexusError> {
        let sql = format!(
            "SELECT {SCRIPT_JOB_SELECT_COLS} FROM scheduled_script_jobs
             WHERE kind = 'watcher' AND enabled = 1 AND approval_state = 'approved'
             ORDER BY created_at_ms ASC, id ASC"
        );
        let mut rows = self.store.conn.query(&sql, ()).await.map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(decode_script_job_row(&row)?);
        }
        Ok(out)
    }

    pub async fn list_pending_proposals(&self) -> Result<Vec<ScheduledJobRow>, NexusError> {
        let sql = format!(
            "SELECT {SCRIPT_JOB_SELECT_COLS} FROM scheduled_script_jobs
             WHERE approval_state = 'pending'
             ORDER BY created_at_ms ASC, id ASC"
        );
        let mut rows = self.store.conn.query(&sql, ()).await.map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(decode_script_job_row(&row)?);
        }
        Ok(out)
    }

    pub async fn update(&self, job: &ScheduledJobRow) -> Result<ScheduledJobRow, NexusError> {
        let weekdays_json = serde_json::to_string(&job.weekdays).map_err(store_err)?;
        let allowed_json = serde_json::to_string(&job.allowed_actors).map_err(store_err)?;
        if job.is_script_family() {
            let args_json =
                serde_json::to_string(job.args.as_deref().unwrap_or(&[])).map_err(store_err)?;
            let event_filter_json = job
                .event_filter
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(store_err)?;
            let tx = self
                .store
                .begin_write_txn("scheduled_script_jobs.update")
                .await?;
            let res = tx
                .execute(
                    "UPDATE scheduled_script_jobs SET
                        name = ?2, program = ?3, args_json = ?4, cwd = ?5, timeout_secs = ?6,
                        notify_when = ?7, max_events_per_minute = ?8, restart_initial_backoff_ms = ?9,
                        event_filter_json = ?10, target = ?11, delivery = ?12, message = ?13,
                        schedule_kind = ?14, interval_secs = ?15, clock_hour = ?16, clock_minute = ?17,
                        weekdays_json = ?18, run_at_ms = ?19, time_zone = ?20, misfire_policy = ?21,
                        approval_state = ?22, allowed_actors_json = ?23, enabled = ?24,
                        next_run_at_ms = ?25, updated_at_ms = ?26
                     WHERE id = ?1",
                    libsql::params![
                        job.id.as_str(),
                        job.name.as_str(),
                        job.program.as_deref().unwrap_or(""),
                        args_json.as_str(),
                        job.cwd.as_deref(),
                        job.timeout_secs.unwrap_or(60),
                        job.notify_when.as_deref().unwrap_or("on_error"),
                        job.max_events_per_minute.unwrap_or(20),
                        job.restart_initial_backoff_ms.unwrap_or(1000),
                        event_filter_json.as_deref(),
                        job.target.as_str(),
                        job.delivery.as_str(),
                        job.message.as_str(),
                        job.schedule_kind.as_str(),
                        job.interval_secs,
                        job.clock_hour,
                        job.clock_minute,
                        weekdays_json.as_str(),
                        job.run_at_ms,
                        job.time_zone.as_str(),
                        job.misfire_policy.as_str(),
                        job.approval_state.as_deref().unwrap_or("approved"),
                        allowed_json.as_str(),
                        if job.enabled { 1i64 } else { 0i64 },
                        job.next_run_at_ms,
                        job.updated_at_ms,
                    ],
                )
                .await;
            if let Err(err) = res {
                let _ = tx.rollback(&err).await;
                return Err(err);
            }
            tx.commit().await?;
            return self
                .get(&job.id)
                .await?
                .ok_or_else(|| NexusError::Store("updated scheduled script job missing".into()));
        }
        let tx = self.store.begin_write_txn("scheduled_jobs.update").await?;
        let res = tx
            .execute(
                "UPDATE scheduled_jobs SET
                    name = ?2, target = ?3, delivery = ?4, message = ?5,
                    schedule_kind = ?6, interval_secs = ?7, clock_hour = ?8, clock_minute = ?9,
                    weekdays_json = ?10, run_at_ms = ?11, time_zone = ?12, misfire_policy = ?13,
                    allowed_actors_json = ?14, enabled = ?15, next_run_at_ms = ?16, updated_at_ms = ?17
                 WHERE id = ?1",
                libsql::params![
                    job.id.as_str(),
                    job.name.as_str(),
                    job.target.as_str(),
                    job.delivery.as_str(),
                    job.message.as_str(),
                    job.schedule_kind.as_str(),
                    job.interval_secs,
                    job.clock_hour,
                    job.clock_minute,
                    weekdays_json.as_str(),
                    job.run_at_ms,
                    job.time_zone.as_str(),
                    job.misfire_policy.as_str(),
                    allowed_json.as_str(),
                    if job.enabled { 1i64 } else { 0i64 },
                    job.next_run_at_ms,
                    job.updated_at_ms,
                ],
            )
            .await;
        if let Err(err) = res {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await?;
        self.get(&job.id)
            .await?
            .ok_or_else(|| NexusError::Store("updated scheduled job missing".into()))
    }

    pub async fn delete(&self, id: &str) -> Result<bool, NexusError> {
        let tx = self.store.begin_write_txn("scheduled_jobs.delete").await?;
        let c1 = match tx
            .execute("DELETE FROM scheduled_jobs WHERE id = ?1", libsql::params![id])
            .await
        {
            Ok(count) => count,
            Err(err) => {
                let _ = tx.rollback(&err).await;
                return Err(err);
            }
        };
        let c2 = match tx
            .execute(
                "DELETE FROM scheduled_script_jobs WHERE id = ?1",
                libsql::params![id],
            )
            .await
        {
            Ok(count) => count,
            Err(err) => {
                let _ = tx.rollback(&err).await;
                return Err(err);
            }
        };
        tx.commit().await?;
        Ok(c1 > 0 || c2 > 0)
    }

    pub async fn earliest_due_ms(&self) -> Result<Option<i64>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT MIN(next_run_at_ms) FROM scheduled_jobs WHERE enabled = 1 AND next_run_at_ms IS NOT NULL",
                (),
            )
            .await
            .map_err(store_err)?;
        let reminder_min: Option<i64> = if let Some(row) = rows.next().await.map_err(store_err)? {
            row.get(0).map_err(store_err)?
        } else {
            None
        };
        let mut srows = self
            .store
            .conn
            .query(
                "SELECT MIN(next_run_at_ms) FROM scheduled_script_jobs
                 WHERE kind = 'script' AND enabled = 1 AND approval_state = 'approved' AND next_run_at_ms IS NOT NULL",
                (),
            )
            .await
            .map_err(store_err)?;
        let script_min: Option<i64> = if let Some(row) = srows.next().await.map_err(store_err)? {
            row.get(0).map_err(store_err)?
        } else {
            None
        };
        Ok(match (reminder_min, script_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    pub async fn list_due(&self, now_ms: i64, limit: i64) -> Result<Vec<ScheduledJobRow>, NexusError> {
        let sql = format!(
            "SELECT {JOB_SELECT_COLS} FROM scheduled_jobs
             WHERE enabled = 1 AND next_run_at_ms IS NOT NULL AND next_run_at_ms <= ?1
             ORDER BY next_run_at_ms ASC, id ASC
             LIMIT ?2"
        );
        let mut rows = self
            .store
            .conn
            .query(&sql, libsql::params![now_ms, limit])
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(decode_job_row(&row)?);
        }
        let script_sql = format!(
            "SELECT {SCRIPT_JOB_SELECT_COLS} FROM scheduled_script_jobs
             WHERE kind = 'script' AND enabled = 1 AND approval_state = 'approved'
               AND next_run_at_ms IS NOT NULL AND next_run_at_ms <= ?1
             ORDER BY next_run_at_ms ASC, id ASC
             LIMIT ?2"
        );
        let mut script_rows = self
            .store
            .conn
            .query(&script_sql, libsql::params![now_ms, limit])
            .await
            .map_err(store_err)?;
        while let Some(row) = script_rows.next().await.map_err(store_err)? {
            out.push(decode_script_job_row(&row)?);
        }
        out.sort_by(|a, b| {
            a.next_run_at_ms
                .cmp(&b.next_run_at_ms)
                .then_with(|| a.id.cmp(&b.id))
        });
        out.truncate(limit.max(0) as usize);
        Ok(out)
    }

    pub async fn reconcile_interrupted_script_runs(&self, now_ms: i64) -> Result<u64, NexusError> {
        let tx = self
            .store
            .begin_write_txn("scheduled_script_jobs.reconcile_interrupted")
            .await?;
        let count = match tx
            .execute(
                "UPDATE scheduled_script_job_runs SET
                    status = 'failed',
                    finished_at_ms = ?1,
                    error = COALESCE(error, 'interrupted by daemon restart')
                 WHERE status = 'running'",
                libsql::params![now_ms],
            )
            .await
        {
            Ok(c) => c,
            Err(err) => {
                let _ = tx.rollback(&err).await;
                return Err(err);
            }
        };
        if let Err(err) = tx
            .execute(
                "UPDATE scheduled_script_jobs SET running_since_ms = NULL WHERE running_since_ms IS NOT NULL",
                (),
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await?;
        Ok(count)
    }

    pub async fn begin_script_run(
        &self,
        run_id: &str,
        job_id: &str,
        scheduled_for_ms: i64,
        started_at_ms: i64,
        next_run_at_ms: Option<i64>,
        disable_after: bool,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("scheduled_script_jobs.begin_run")
            .await?;
        if let Err(err) = tx
            .execute(
                "INSERT INTO scheduled_script_job_runs (
                    id, job_id, scheduled_for_ms, started_at_ms, finished_at_ms, status
                 ) VALUES (?1, ?2, ?3, ?4, ?4, 'running')",
                libsql::params![run_id, job_id, scheduled_for_ms, started_at_ms],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        if let Err(err) = tx
            .execute(
                "UPDATE scheduled_script_jobs SET
                    next_run_at_ms = ?2,
                    running_since_ms = ?3,
                    enabled = CASE WHEN ?4 != 0 THEN 0 ELSE enabled END,
                    updated_at_ms = ?3
                 WHERE id = ?1",
                libsql::params![
                    job_id,
                    next_run_at_ms,
                    started_at_ms,
                    if disable_after { 1i64 } else { 0i64 },
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    pub async fn finish_script_run(
        &self,
        run: NewScriptJobRun,
        update_output_hash: bool,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("scheduled_script_jobs.finish_run")
            .await?;
        if let Err(err) = tx
            .execute(
                "INSERT INTO scheduled_script_job_runs (
                    id, job_id, scheduled_for_ms, started_at_ms, finished_at_ms, status,
                    exit_code, timed_out, duration_ms, output_hash, output_excerpt, message_id, error
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                 ON CONFLICT(id) DO UPDATE SET
                    finished_at_ms = excluded.finished_at_ms,
                    status = excluded.status,
                    exit_code = excluded.exit_code,
                    timed_out = excluded.timed_out,
                    duration_ms = excluded.duration_ms,
                    output_hash = excluded.output_hash,
                    output_excerpt = excluded.output_excerpt,
                    message_id = excluded.message_id,
                    error = excluded.error",
                libsql::params![
                    run.id.as_str(),
                    run.job_id.as_str(),
                    run.scheduled_for_ms,
                    run.started_at_ms,
                    run.finished_at_ms,
                    run.status.as_str(),
                    run.exit_code,
                    if run.timed_out { 1i64 } else { 0i64 },
                    run.duration_ms,
                    run.output_hash.as_deref(),
                    run.output_excerpt.as_deref(),
                    run.message_id.as_deref(),
                    run.error.as_deref(),
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        if let Err(err) = tx
            .execute(
                "UPDATE scheduled_script_jobs SET
                    last_run_at_ms = ?2,
                    last_status = ?3,
                    last_error = ?4,
                    last_output_hash = CASE WHEN ?5 != 0 THEN ?6 ELSE last_output_hash END,
                    running_since_ms = NULL,
                    updated_at_ms = ?2
                 WHERE id = ?1",
                libsql::params![
                    run.job_id.as_str(),
                    run.finished_at_ms,
                    run.status.as_str(),
                    run.error.as_deref(),
                    if update_output_hash { 1i64 } else { 0i64 },
                    run.output_hash.as_deref(),
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    pub async fn record_script_skip_and_advance(
        &self,
        run: NewScriptJobRun,
        next_run_at_ms: Option<i64>,
        disable_after: bool,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("scheduled_script_jobs.record_skip")
            .await?;
        if let Err(err) = tx
            .execute(
                "INSERT INTO scheduled_script_job_runs (
                    id, job_id, scheduled_for_ms, started_at_ms, finished_at_ms, status,
                    exit_code, timed_out, duration_ms, output_hash, output_excerpt, message_id, error
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                libsql::params![
                    run.id.as_str(),
                    run.job_id.as_str(),
                    run.scheduled_for_ms,
                    run.started_at_ms,
                    run.finished_at_ms,
                    run.status.as_str(),
                    run.exit_code,
                    if run.timed_out { 1i64 } else { 0i64 },
                    run.duration_ms,
                    run.output_hash.as_deref(),
                    run.output_excerpt.as_deref(),
                    run.message_id.as_deref(),
                    run.error.as_deref(),
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        if let Err(err) = tx
            .execute(
                "UPDATE scheduled_script_jobs SET
                    next_run_at_ms = ?2,
                    last_run_at_ms = ?3,
                    last_status = ?4,
                    last_error = ?5,
                    enabled = CASE WHEN ?6 != 0 THEN 0 ELSE enabled END,
                    updated_at_ms = ?3
                 WHERE id = ?1",
                libsql::params![
                    run.job_id.as_str(),
                    next_run_at_ms,
                    run.finished_at_ms,
                    run.status.as_str(),
                    run.error.as_deref(),
                    if disable_after { 1i64 } else { 0i64 },
                ],
            )
            .await
        {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn update_watcher_state(
        &self,
        job_id: &str,
        running_since_ms: Option<i64>,
        last_line_seen_at_ms: Option<i64>,
        last_line_excerpt: Option<&str>,
        restart_count: Option<i64>,
        last_status: Option<&str>,
        last_error: Option<&str>,
        now_ms: i64,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_write_txn("scheduled_script_jobs.watcher_state")
            .await?;
        let res = tx
            .execute(
                "UPDATE scheduled_script_jobs SET
                    running_since_ms = ?2,
                    last_line_seen_at_ms = COALESCE(?3, last_line_seen_at_ms),
                    last_line_excerpt = COALESCE(?4, last_line_excerpt),
                    restart_count = COALESCE(?5, restart_count),
                    last_status = COALESCE(?6, last_status),
                    last_error = ?7,
                    last_run_at_ms = ?8,
                    updated_at_ms = ?8
                 WHERE id = ?1",
                libsql::params![
                    job_id,
                    running_since_ms,
                    last_line_seen_at_ms,
                    last_line_excerpt,
                    restart_count,
                    last_status,
                    last_error,
                    now_ms,
                ],
            )
            .await;
        if let Err(err) = res {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    pub async fn record_run_and_advance(
        &self,
        run: NewScheduledJobRun,
        next_run_at_ms: Option<i64>,
        disable_after: bool,
    ) -> Result<(), NexusError> {
        let tx = self.store.begin_write_txn("scheduled_jobs.record_run").await?;
        let insert_run = tx
            .execute(
                "INSERT INTO scheduled_job_runs (
                    id, job_id, scheduled_for_ms, started_at_ms, finished_at_ms, status, message_id, error
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                libsql::params![
                    run.id.as_str(),
                    run.job_id.as_str(),
                    run.scheduled_for_ms,
                    run.started_at_ms,
                    run.finished_at_ms,
                    run.status.as_str(),
                    run.message_id.as_deref(),
                    run.error.as_deref(),
                ],
            )
            .await;
        if let Err(err) = insert_run {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        let update_job = tx
            .execute(
                "UPDATE scheduled_jobs SET
                    next_run_at_ms = ?2,
                    last_run_at_ms = ?3,
                    last_status = ?4,
                    last_error = ?5,
                    enabled = CASE WHEN ?6 != 0 THEN 0 ELSE enabled END,
                    updated_at_ms = ?3
                 WHERE id = ?1",
                libsql::params![
                    run.job_id.as_str(),
                    next_run_at_ms,
                    run.finished_at_ms,
                    run.status.as_str(),
                    run.error.as_deref(),
                    if disable_after { 1i64 } else { 0i64 },
                ],
            )
            .await;
        if let Err(err) = update_job {
            let _ = tx.rollback(&err).await;
            return Err(err);
        }
        tx.commit().await
    }

    pub async fn list_runs(&self, job_id: &str, limit: i64) -> Result<Vec<ScheduledJobRunRow>, NexusError> {
        let clamped = limit.clamp(1, 200);
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT id, job_id, scheduled_for_ms, started_at_ms, finished_at_ms, status, message_id, error
                 FROM scheduled_job_runs
                 WHERE job_id = ?1
                 ORDER BY started_at_ms DESC, id DESC
                 LIMIT ?2",
                libsql::params![job_id, clamped],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(ScheduledJobRunRow {
                id: row.get(0).map_err(store_err)?,
                job_id: row.get(1).map_err(store_err)?,
                scheduled_for_ms: row.get(2).map_err(store_err)?,
                started_at_ms: row.get(3).map_err(store_err)?,
                finished_at_ms: row.get(4).map_err(store_err)?,
                status: row.get(5).map_err(store_err)?,
                message_id: row.get(6).map_err(store_err)?,
                error: row.get(7).map_err(store_err)?,
                exit_code: None,
                timed_out: None,
                duration_ms: None,
                output_excerpt: None,
            });
        }
        let mut srows = self
            .store
            .conn
            .query(
                "SELECT id, job_id, scheduled_for_ms, started_at_ms, finished_at_ms, status,
                        message_id, error, exit_code, timed_out, duration_ms, output_excerpt
                 FROM scheduled_script_job_runs
                 WHERE job_id = ?1
                 ORDER BY started_at_ms DESC, id DESC
                 LIMIT ?2",
                libsql::params![job_id, clamped],
            )
            .await
            .map_err(store_err)?;
        while let Some(row) = srows.next().await.map_err(store_err)? {
            let timed_out_int: i64 = row.get(9).map_err(store_err)?;
            out.push(ScheduledJobRunRow {
                id: row.get(0).map_err(store_err)?,
                job_id: row.get(1).map_err(store_err)?,
                scheduled_for_ms: row.get(2).map_err(store_err)?,
                started_at_ms: row.get(3).map_err(store_err)?,
                finished_at_ms: row.get(4).map_err(store_err)?,
                status: row.get(5).map_err(store_err)?,
                message_id: row.get(6).map_err(store_err)?,
                error: row.get(7).map_err(store_err)?,
                exit_code: row.get(8).map_err(store_err)?,
                timed_out: Some(timed_out_int != 0),
                duration_ms: row.get(10).map_err(store_err)?,
                output_excerpt: row.get(11).map_err(store_err)?,
            });
        }
        out.sort_by(|a, b| b.started_at_ms.cmp(&a.started_at_ms).then_with(|| b.id.cmp(&a.id)));
        out.truncate(clamped as usize);
        Ok(out)
    }
}
