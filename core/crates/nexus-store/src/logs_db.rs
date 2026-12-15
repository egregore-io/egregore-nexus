//! Dedicated Nexus logs SQLite database (`$NEXUS_HOME/logs/logs.db`) with non-blocking batched
//! writer, emergency JSONL spool fallback, and 30-day archive compaction (T-1414, D-95).

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::Arc;
use std::time::Duration;

use libsql::{params, Builder, Connection, Database};
use nexus_common::{
    archive_month_bucket, event_matches_glob, now, LogErrorDetail, LogLevel, LogOutcome,
    StructuredLogRecord, StructuredLogSink, DEFAULT_LOG_ARCHIVE_DAYS, LOG_SCHEMA_VERSION,
};
use serde::{Deserialize, Serialize};

/// Canonical logs directory under `$NEXUS_HOME`.
pub fn nexus_logs_dir(nexus_home: &Path) -> PathBuf {
    nexus_home.join("logs")
}

/// Canonical dedicated logs SQLite database path (`$NEXUS_HOME/logs/logs.db`).
pub fn nexus_logs_db_path(nexus_home: &Path) -> PathBuf {
    nexus_logs_dir(nexus_home).join("logs.db")
}

/// Query filter shared by `nexus logs` CLI and Gateway `/api/v1/logs`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LogQuery {
    pub agent: Option<String>,
    pub events: Vec<String>,
    pub min_level: Option<LogLevel>,
    pub since_ms: Option<i64>,
    pub until_ms: Option<i64>,
    pub trace_id: Option<String>,
    pub client_message_id: Option<String>,
    pub components: Vec<String>,
    pub outcome: Option<LogOutcome>,
    pub search: Option<String>,
    pub after_id: Option<i64>,
    pub limit: usize,
    pub ascending: bool,
}

/// Result summary of one 30-day archive compaction pass.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ArchiveStats {
    pub archived_rows: usize,
    pub deleted_rows: usize,
    pub archive_files: Vec<String>,
    pub cutoff_ms: i64,
}

/// Handle to the isolated `$NEXUS_HOME/logs/logs.db` SQLite database.
pub struct LogsDb {
    _db: Database,
    conn: Connection,
    path: PathBuf,
}

impl LogsDb {
    /// Open (or create) `logs.db` with WAL mode, 5s busy timeout, incremental auto-vacuum, and indexes.
    pub async fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("create logs dir: {e}"))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
            }
        }
        let db = Builder::new_local(path)
            .build()
            .await
            .map_err(|e| format!("open logs.db: {e}"))?;
        let conn = db
            .connect()
            .map_err(|e| format!("connect logs.db: {e}"))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }

        // Pragmas tuned for high-throughput concurrent multi-process writes without locking `nexus.db`.
        for pragma in [
            "PRAGMA auto_vacuum = INCREMENTAL",
            "PRAGMA journal_mode = WAL",
            "PRAGMA synchronous = NORMAL",
            "PRAGMA busy_timeout = 5000",
            "PRAGMA temp_store = MEMORY",
        ] {
            let _ = conn.execute(pragma, ()).await;
        }

        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS log_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                v INTEGER NOT NULL DEFAULT 1,
                ts_ms INTEGER NOT NULL,
                ts TEXT NOT NULL,
                level TEXT NOT NULL,
                level_rank INTEGER NOT NULL DEFAULT 20,
                component TEXT NOT NULL,
                event TEXT NOT NULL,
                summary TEXT NOT NULL,
                outcome TEXT,
                trace_id TEXT,
                node TEXT NOT NULL,
                agent TEXT,
                session_id TEXT,
                client_message_id TEXT,
                duration_ms INTEGER,
                error_json TEXT,
                data_json TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_log_events_ts ON log_events (ts_ms DESC, id DESC);
            CREATE INDEX IF NOT EXISTS idx_log_events_trace ON log_events (trace_id, ts_ms);
            CREATE INDEX IF NOT EXISTS idx_log_events_agent ON log_events (agent, ts_ms DESC);
            CREATE INDEX IF NOT EXISTS idx_log_events_event ON log_events (event, ts_ms DESC);
            CREATE INDEX IF NOT EXISTS idx_log_events_level ON log_events (level_rank, ts_ms DESC);
            CREATE INDEX IF NOT EXISTS idx_log_events_component ON log_events (component, ts_ms DESC);
            CREATE INDEX IF NOT EXISTS idx_log_events_client_msg ON log_events (client_message_id, ts_ms);
            "#,
        )
        .await
        .map_err(|e| format!("init logs.db schema: {e}"))?;

        Ok(Self {
            _db: db,
            conn,
            path: path.to_path_buf(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Insert a batch of structured log records inside one transaction.
    pub async fn insert_batch(&self, records: &[StructuredLogRecord]) -> Result<usize, String> {
        if records.is_empty() {
            return Ok(0);
        }
        let tx = self
            .conn
            .transaction()
            .await
            .map_err(|e| format!("begin logs tx: {e}"))?;
        let mut inserted = 0usize;
        for rec in records {
            let clean = rec.clone().sanitized();
            let error_json = clean
                .error
                .as_ref()
                .and_then(|e| serde_json::to_string(e).ok());
            let data_json = clean
                .data
                .as_ref()
                .and_then(|d| serde_json::to_string(d).ok());
            tx.execute(
                r#"
                INSERT INTO log_events (
                    v, ts_ms, ts, level, level_rank, component, event, summary,
                    outcome, trace_id, node, agent, session_id, client_message_id,
                    duration_ms, error_json, data_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)
                "#,
                params![
                    clean.v as i64,
                    clean.ts_ms,
                    clean.ts,
                    clean.level.as_str(),
                    clean.level.rank() as i64,
                    clean.component,
                    clean.event,
                    clean.summary,
                    clean.outcome.map(|o| o.as_str().to_string()),
                    clean.trace_id,
                    clean.node,
                    clean.agent,
                    clean.session_id,
                    clean.client_message_id,
                    clean.duration_ms,
                    error_json,
                    data_json,
                ],
            )
            .await
            .map_err(|e| format!("insert log event: {e}"))?;
            inserted += 1;
        }
        tx.commit()
            .await
            .map_err(|e| format!("commit logs tx: {e}"))?;
        Ok(inserted)
    }

    /// Query structured log events matching `filter`.
    pub async fn query(&self, filter: &LogQuery) -> Result<Vec<StructuredLogRecord>, String> {
        let mut clauses: Vec<String> = Vec::new();
        let mut args: Vec<libsql::Value> = Vec::new();

        if let Some(after_id) = filter.after_id {
            args.push(libsql::Value::Integer(after_id));
            clauses.push(format!("id > ?{}", args.len()));
        }
        if let Some(since_ms) = filter.since_ms {
            args.push(libsql::Value::Integer(since_ms));
            clauses.push(format!("ts_ms >= ?{}", args.len()));
        }
        if let Some(until_ms) = filter.until_ms {
            args.push(libsql::Value::Integer(until_ms));
            clauses.push(format!("ts_ms <= ?{}", args.len()));
        }
        if let Some(min_level) = filter.min_level {
            args.push(libsql::Value::Integer(min_level.rank() as i64));
            clauses.push(format!("level_rank >= ?{}", args.len()));
        }
        if let Some(trace_id) = filter.trace_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            args.push(libsql::Value::Text(trace_id.to_string()));
            clauses.push(format!("trace_id = ?{}", args.len()));
        }
        if let Some(cmid) = filter
            .client_message_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            args.push(libsql::Value::Text(cmid.to_string()));
            clauses.push(format!("client_message_id = ?{}", args.len()));
        }
        if let Some(agent) = filter.agent.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let norm = agent.trim_start_matches('@').to_ascii_lowercase();
            args.push(libsql::Value::Text(norm.clone()));
            let idx_eq = args.len();
            args.push(libsql::Value::Text(format!("%\"{norm}\"%")));
            let idx_like = args.len();
            clauses.push(format!(
                "(LOWER(COALESCE(agent, '')) = ?{idx_eq} OR LOWER(COALESCE(data_json, '')) LIKE ?{idx_like})"
            ));
        }
        if !filter.components.is_empty() {
            let mut placeholders = Vec::with_capacity(filter.components.len());
            for comp in &filter.components {
                args.push(libsql::Value::Text(comp.trim().to_ascii_lowercase()));
                placeholders.push(format!("?{}", args.len()));
            }
            clauses.push(format!("LOWER(component) IN ({})", placeholders.join(",")));
        }
        if let Some(outcome) = filter.outcome {
            args.push(libsql::Value::Text(outcome.as_str().to_string()));
            clauses.push(format!("outcome = ?{}", args.len()));
        }
        if !filter.events.is_empty() {
            let mut event_ors = Vec::with_capacity(filter.events.len());
            for pat in &filter.events {
                let sql_like = pat
                    .trim()
                    .to_ascii_lowercase()
                    .replace('%', "\\%")
                    .replace('_', "\\_")
                    .replace('*', "%")
                    .replace('?', "_");
                args.push(libsql::Value::Text(sql_like));
                event_ors.push(format!("LOWER(event) LIKE ?{} ESCAPE '\\'", args.len()));
            }
            clauses.push(format!("({})", event_ors.join(" OR ")));
        }
        if let Some(search) = filter.search.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let needle = format!("%{}%", search.to_ascii_lowercase());
            args.push(libsql::Value::Text(needle));
            let idx = args.len();
            clauses.push(format!(
                "(LOWER(summary) LIKE ?{idx} OR LOWER(event) LIKE ?{idx} OR LOWER(COALESCE(error_json, '')) LIKE ?{idx} OR LOWER(COALESCE(data_json, '')) LIKE ?{idx})"
            ));
        }

        let limit = filter.limit.clamp(1, 5000);
        let order = if filter.ascending {
            "ORDER BY ts_ms ASC, id ASC"
        } else {
            "ORDER BY ts_ms DESC, id DESC"
        };
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        let sql = format!(
            "SELECT id, v, ts_ms, ts, level, component, event, summary, outcome, trace_id, node, agent, session_id, client_message_id, duration_ms, error_json, data_json \
             FROM log_events {where_sql} {order} LIMIT {limit}"
        );

        let mut rows = self
            .conn
            .query(&sql, libsql::params_from_iter(args))
            .await
            .map_err(|e| format!("query logs.db: {e}"))?;

        let mut results = Vec::new();
        while let Some(row) = rows.next().await.map_err(|e| format!("read log row: {e}"))? {
            let rec = row_to_record(&row)?;
            if !filter.events.is_empty()
                && !filter
                    .events
                    .iter()
                    .any(|pat| event_matches_glob(pat, &rec.event))
            {
                continue;
            }
            results.push(rec);
        }
        Ok(results)
    }

    /// Archive archival-worthy rows older than `retention_days` (default 30) into
    /// `$NEXUS_HOME/logs/archive/YYYY-MM.jsonl[.gz]`, delete expired rows from `logs.db`,
    /// and reclaim free pages via `PRAGMA incremental_vacuum`.
    pub async fn archive_older_than(
        &self,
        logs_dir: &Path,
        retention_days: u64,
        now_ms: i64,
    ) -> Result<ArchiveStats, String> {
        let retention_days = retention_days.max(1);
        let cutoff_ms = now_ms.saturating_sub((retention_days as i64) * 86_400_000);
        let archive_dir = logs_dir.join("archive");
        fs::create_dir_all(&archive_dir).map_err(|e| format!("create archive dir: {e}"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&archive_dir, fs::Permissions::from_mode(0o700));
        }

        let mut stats = ArchiveStats {
            archived_rows: 0,
            deleted_rows: 0,
            archive_files: Vec::new(),
            cutoff_ms,
        };
        let mut touched_files: BTreeMap<String, PathBuf> = BTreeMap::new();

        loop {
            let mut rows = self
                .conn
                .query(
                    "SELECT id, v, ts_ms, ts, level, component, event, summary, outcome, trace_id, node, agent, session_id, client_message_id, duration_ms, error_json, data_json \
                     FROM log_events WHERE ts_ms < ?1 ORDER BY id ASC LIMIT 5000",
                    params![cutoff_ms],
                )
                .await
                .map_err(|e| format!("select expired log rows: {e}"))?;

            let mut batch: Vec<StructuredLogRecord> = Vec::new();
            while let Some(row) = rows.next().await.map_err(|e| format!("read expired row: {e}"))? {
                batch.push(row_to_record(&row)?);
            }
            if batch.is_empty() {
                break;
            }

            let mut max_id = 0i64;
            let mut by_month: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for rec in &batch {
                if let Some(id) = rec.id {
                    max_id = max_id.max(id);
                }
                if should_archive_record(rec) {
                    if let Ok(line) = serde_json::to_string(rec) {
                        let bucket = archive_month_bucket(rec.ts_ms);
                        by_month.entry(bucket).or_default().push(line);
                        stats.archived_rows += 1;
                    }
                }
            }

            for (bucket, lines) in by_month {
                let path = archive_dir.join(format!("{bucket}.jsonl"));
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .map_err(|e| format!("open archive file {}: {e}", path.display()))?;
                for line in lines {
                    writeln!(file, "{line}")
                        .map_err(|e| format!("write archive file {}: {e}", path.display()))?;
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
                }
                touched_files.insert(bucket, path);
            }

            let deleted = self
                .conn
                .execute(
                    "DELETE FROM log_events WHERE ts_ms < ?1 AND id <= ?2",
                    params![cutoff_ms, max_id],
                )
                .await
                .map_err(|e| format!("delete archived log rows: {e}"))?;
            stats.deleted_rows += deleted as usize;
            if batch.len() < 5000 {
                break;
            }
        }

        if stats.deleted_rows > 0 {
            let _ = self.conn.execute("PRAGMA incremental_vacuum(1000)", ()).await;
        }
        stats.archive_files = touched_files
            .into_values()
            .map(|p| p.display().to_string())
            .collect();
        Ok(stats)
    }

    /// Drain emergency JSONL spool files (`$NEXUS_HOME/logs/spool-*.jsonl`) into `logs.db`.
    pub async fn drain_spools(&self, logs_dir: &Path) -> Result<usize, String> {
        let Ok(entries) = fs::read_dir(logs_dir) else {
            return Ok(0);
        };
        let mut total = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if !(name.starts_with("spool-") && name.ends_with(".jsonl")) || !path.is_file() {
                continue;
            }
            let draining = logs_dir.join(format!(".{name}.draining.{}", std::process::id()));
            if fs::rename(&path, &draining).is_err() {
                continue;
            }
            let mut records = Vec::new();
            if let Ok(file) = fs::File::open(&draining) {
                for line in BufReader::new(file).lines().map_while(Result::ok) {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Ok(rec) = serde_json::from_str::<StructuredLogRecord>(trimmed) {
                        records.push(rec);
                    }
                }
            }
            if !records.is_empty() {
                if self.insert_batch(&records).await.is_ok() {
                    total += records.len();
                    let _ = fs::remove_file(&draining);
                } else {
                    // Put back so no records are lost on transient DB failure.
                    let _ = fs::rename(&draining, &path);
                }
            } else {
                let _ = fs::remove_file(&draining);
            }
        }
        Ok(total)
    }
}

/// Archival filter (D-95): archive all `info`/`warn`/`error` records and lifecycle/error events;
/// expire noisy `debug` tick records after 30 days without bloating archive files.
fn should_archive_record(rec: &StructuredLogRecord) -> bool {
    rec.level.rank() >= LogLevel::Info.rank()
}

fn row_to_record(row: &libsql::Row) -> Result<StructuredLogRecord, String> {
    let id: i64 = row.get(0).map_err(|e| format!("col id: {e}"))?;
    let v: i64 = row.get(1).unwrap_or(LOG_SCHEMA_VERSION as i64);
    let ts_ms: i64 = row.get(2).map_err(|e| format!("col ts_ms: {e}"))?;
    let ts: String = row.get(3).map_err(|e| format!("col ts: {e}"))?;
    let level_s: String = row.get(4).unwrap_or_else(|_| "info".into());
    let component: String = row.get(5).unwrap_or_else(|_| "daemon".into());
    let event: String = row.get(6).unwrap_or_else(|_| "daemon.event".into());
    let summary: String = row.get(7).unwrap_or_default();
    let outcome_s: Option<String> = row.get(8).ok();
    let trace_id: Option<String> = row.get(9).ok();
    let node: String = row.get(10).unwrap_or_else(|_| "local".into());
    let agent: Option<String> = row.get(11).ok();
    let session_id: Option<String> = row.get(12).ok();
    let client_message_id: Option<String> = row.get(13).ok();
    let duration_ms: Option<i64> = row.get(14).ok();
    let error_json: Option<String> = row.get(15).ok();
    let data_json: Option<String> = row.get(16).ok();

    let error: Option<LogErrorDetail> = error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());
    let data: Option<serde_json::Value> = data_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());

    Ok(StructuredLogRecord {
        id: Some(id),
        v: v.max(1) as u32,
        ts_ms,
        ts,
        level: LogLevel::parse(&level_s).unwrap_or(LogLevel::Info),
        component,
        event,
        summary,
        outcome: outcome_s.as_deref().and_then(LogOutcome::parse),
        trace_id,
        node,
        agent,
        session_id,
        client_message_id,
        duration_ms,
        error,
        data,
    })
}

/// Append records to the emergency JSONL spool when `logs.db` is temporarily unreachable.
pub fn append_emergency_spool(
    logs_dir: &Path,
    component: &str,
    records: &[StructuredLogRecord],
) -> std::io::Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    fs::create_dir_all(logs_dir)?;
    let safe_comp: String = component
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let path = logs_dir.join(format!("spool-{safe_comp}.jsonl"));
    let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
    for rec in records {
        if let Ok(line) = serde_json::to_string(&rec.clone().sanitized()) {
            writeln!(file, "{line}")?;
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

enum WriterCmd {
    Record(StructuredLogRecord),
    Flush(mpsc::SyncSender<()>),
    Shutdown,
}

/// Handle to the dedicated background `logs.db` writer thread.
pub struct LogsDbWriterHandle {
    normal_tx: SyncSender<WriterCmd>,
    priority_tx: SyncSender<WriterCmd>,
    dropped_low_priority: Arc<AtomicU64>,
    component: String,
    node: String,
}

impl LogsDbWriterHandle {
    /// Build a [`StructuredLogSink`] closure suitable for [`nexus_common::register_structured_log_sink`].
    pub fn sink(&self) -> StructuredLogSink {
        let normal_tx = self.normal_tx.clone();
        let priority_tx = self.priority_tx.clone();
        let dropped = self.dropped_low_priority.clone();
        Arc::new(move |rec: StructuredLogRecord| {
            let is_high = rec.level.rank() >= LogLevel::Warn.rank();
            if is_high {
                if priority_tx.try_send(WriterCmd::Record(rec)).is_err() {
                    dropped.fetch_add(1, Ordering::Relaxed);
                }
            } else {
                match normal_tx.try_send(WriterCmd::Record(rec)) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                        dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        })
    }

    pub fn component(&self) -> &str {
        &self.component
    }

    pub fn node(&self) -> &str {
        &self.node
    }

    /// Block briefly until queued records have been flushed to `logs.db` (or emergency spool).
    pub fn flush(&self, timeout: Duration) {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self.priority_tx.try_send(WriterCmd::Flush(ack_tx)).is_ok() {
            let _ = ack_rx.recv_timeout(timeout);
        }
    }
}

impl Drop for LogsDbWriterHandle {
    fn drop(&mut self) {
        self.flush(Duration::from_secs(2));
        let _ = self.priority_tx.try_send(WriterCmd::Shutdown);
    }
}

/// Spawn a dedicated OS thread + single-threaded Tokio runtime that batches writes into
/// `$NEXUS_HOME/logs/logs.db` (flushing every 100ms or 128 records), drains spools every 60s,
/// runs 30-day archive compaction daily, and falls back to JSONL spool on DB failure.
pub fn spawn_logs_db_writer(
    logs_dir: PathBuf,
    component: impl Into<String>,
    node: impl Into<String>,
) -> LogsDbWriterHandle {
    let component = component.into();
    let node = node.into();
    let (normal_tx, normal_rx) = mpsc::sync_channel::<WriterCmd>(8192);
    let (priority_tx, priority_rx) = mpsc::sync_channel::<WriterCmd>(2048);
    let dropped_low_priority = Arc::new(AtomicU64::new(0));

    let bg_dir = logs_dir.clone();
    let bg_comp = component.clone();
    let bg_node = node.clone();
    let bg_dropped = dropped_low_priority.clone();

    let _ = std::thread::Builder::new()
        .name("nexus-logs-db".into())
        .spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async move {
                let db_path = bg_dir.join("logs.db");
                let mut db = LogsDb::open(&db_path).await.ok();
                if let Some(ref handle) = db {
                    if let Ok(drained) = handle.drain_spools(&bg_dir).await {
                        if drained > 0 {
                            let mut rec = StructuredLogRecord::new(
                                LogLevel::Info,
                                &bg_comp,
                                "log.spool_drained",
                                format!("Drained {drained} emergency spool records into logs.db"),
                                &bg_node,
                            );
                            rec.data = Some(serde_json::json!({ "drained": drained }));
                            let _ = handle.insert_batch(&[rec]).await;
                        }
                    }
                }

                let mut batch: Vec<StructuredLogRecord> = Vec::with_capacity(128);
                let mut last_maintenance_ms = now();
                let mut last_archive_ms = 0i64;
                let mut flush_waiters: Vec<mpsc::SyncSender<()>> = Vec::new();
                let mut shutdown = false;

                loop {
                    // Always drain priority (warn/error/control) first.
                    while let Ok(cmd) = priority_rx.try_recv() {
                        match cmd {
                            WriterCmd::Record(r) => batch.push(r),
                            WriterCmd::Flush(ack) => flush_waiters.push(ack),
                            WriterCmd::Shutdown => shutdown = true,
                        }
                        if batch.len() >= 128 {
                            break;
                        }
                    }
                    while batch.len() < 128 {
                        match normal_rx.try_recv() {
                            Ok(WriterCmd::Record(r)) => batch.push(r),
                            Ok(WriterCmd::Flush(ack)) => flush_waiters.push(ack),
                            Ok(WriterCmd::Shutdown) => {
                                shutdown = true;
                                break;
                            }
                            Err(_) => break,
                        }
                    }

                    // Surface any dropped records explicitly as a `log.dropped` event.
                    let dropped_cnt = bg_dropped.swap(0, Ordering::Relaxed)
                        + nexus_common::take_stderr_dropped_count();
                    if dropped_cnt > 0 {
                        let mut rec = StructuredLogRecord::new(
                            LogLevel::Warn,
                            &bg_comp,
                            "log.dropped",
                            format!("Log writer dropped {dropped_cnt} low-priority records under backpressure"),
                            &bg_node,
                        );
                        rec.data = Some(serde_json::json!({ "dropped": dropped_cnt }));
                        batch.push(rec);
                    }

                    if !batch.is_empty() {
                        if db.is_none() {
                            db = LogsDb::open(&db_path).await.ok();
                        }
                        if let Some(ref handle) = db {
                            if handle.insert_batch(&batch).await.is_err() {
                                let _ = append_emergency_spool(&bg_dir, &bg_comp, &batch);
                                db = None;
                            }
                        } else {
                            let _ = append_emergency_spool(&bg_dir, &bg_comp, &batch);
                        }
                        batch.clear();
                    }

                    for waiter in flush_waiters.drain(..) {
                        let _ = waiter.send(());
                    }

                    if shutdown {
                        break;
                    }

                    let cur_ms = now();
                    if cur_ms - last_maintenance_ms >= 60_000 {
                        last_maintenance_ms = cur_ms;
                        if let Some(ref handle) = db {
                            let _ = handle.drain_spools(&bg_dir).await;
                            // Run 30-day archive once on boot (after first minute) and every 24h.
                            if last_archive_ms == 0 || cur_ms - last_archive_ms >= 86_400_000 {
                                last_archive_ms = cur_ms;
                                if let Ok(stats) = handle
                                    .archive_older_than(&bg_dir, DEFAULT_LOG_ARCHIVE_DAYS, cur_ms)
                                    .await
                                {
                                    if stats.deleted_rows > 0 || stats.archived_rows > 0 {
                                        let mut rec = StructuredLogRecord::new(
                                            LogLevel::Info,
                                            &bg_comp,
                                            "log.archived",
                                            format!(
                                                "Archived {} and pruned {} log rows older than {} days",
                                                stats.archived_rows,
                                                stats.deleted_rows,
                                                DEFAULT_LOG_ARCHIVE_DAYS
                                            ),
                                            &bg_node,
                                        );
                                        rec.data = Some(serde_json::json!({
                                            "archived_rows": stats.archived_rows,
                                            "deleted_rows": stats.deleted_rows,
                                            "archive_files": stats.archive_files,
                                        }));
                                        let _ = handle.insert_batch(&[rec]).await;
                                    }
                                }
                            }
                        }
                    }

                    // Sleep briefly when idle; wake immediately on priority control/errors.
                    match priority_rx.recv_timeout(Duration::from_millis(100)) {
                        Ok(WriterCmd::Record(r)) => batch.push(r),
                        Ok(WriterCmd::Flush(ack)) => flush_waiters.push(ack),
                        Ok(WriterCmd::Shutdown) => shutdown = true,
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
            });
        });

    LogsDbWriterHandle {
        normal_tx,
        priority_tx,
        dropped_low_priority,
        component,
        node,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn insert_query_spool_and_archive_30_days() {
        let dir = std::env::temp_dir().join(format!("nexus-logsdb-test-{}", nexus_common::new_trace_id()));
        fs::create_dir_all(&dir).unwrap();
        let db = LogsDb::open(&dir.join("logs.db")).await.unwrap();

        let now_ms = 1_797_329_000_000i64;
        let old_ms = now_ms - 35 * 86_400_000;

        let mut old_info = StructuredLogRecord::new(
            LogLevel::Error,
            "gateway",
            "recording.child.exit",
            "Recording child exited with code 1",
            "node-1",
        );
        old_info.ts_ms = old_ms;
        old_info.agent = Some("vega".into());
        old_info.trace_id = Some("tr_old1".into());
        old_info.error = Some(LogErrorDetail {
            kind: "child_exit".into(),
            code: Some("recording_hook_child_exit".into()),
            message: "hook runner exited".into(),
            exit_code: Some(1),
            signal: None,
            http_status: None,
            stderr_tail: Some("Traceback: Bearer supersecret123456".into()),
            cause: None,
        });

        let mut old_debug = StructuredLogRecord::new(
            LogLevel::Debug,
            "daemon",
            "forwarder.scan.tick",
            "tick",
            "node-1",
        );
        old_debug.ts_ms = old_ms;

        let mut fresh = StructuredLogRecord::new(
            LogLevel::Warn,
            "daemon",
            "delivery.proxy.error",
            "Rate limited by upstream",
            "node-1",
        );
        fresh.ts_ms = now_ms - 5_000;
        fresh.agent = Some("vega".into());
        fresh.trace_id = Some("tr_live99".into());
        fresh.client_message_id = Some("cm_42".into());
        fresh.outcome = Some(LogOutcome::Retry);

        db.insert_batch(&[old_info, old_debug, fresh]).await.unwrap();

        // Filter by agent + event glob + level + trace_id
        let hit = db
            .query(&LogQuery {
                agent: Some("vega".into()),
                events: vec!["delivery.*".into()],
                min_level: Some(LogLevel::Warn),
                trace_id: Some("tr_live99".into()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(hit.len(), 1);
        assert_eq!(hit[0].event, "delivery.proxy.error");
        assert_eq!(hit[0].client_message_id.as_deref(), Some("cm_42"));

        // Verify secret scrubbing persisted on stderr_tail
        let old_hit = db
            .query(&LogQuery {
                events: vec!["recording.*".into()],
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(old_hit.len(), 1);
        let tail = old_hit[0].error.as_ref().unwrap().stderr_tail.as_deref().unwrap();
        assert!(!tail.contains("supersecret123456"));
        assert!(tail.contains("[REDACTED]"));

        // Archive > 30 days: old_info archived, old_debug pruned without archiving, fresh retained.
        let stats = db.archive_older_than(&dir, 30, now_ms).await.unwrap();
        assert_eq!(stats.archived_rows, 1);
        assert_eq!(stats.deleted_rows, 2);
        assert_eq!(stats.archive_files.len(), 1);
        let archive_text = fs::read_to_string(&stats.archive_files[0]).unwrap();
        assert!(archive_text.contains("recording.child.exit"));
        assert!(!archive_text.contains("forwarder.scan.tick"));

        let remaining = db
            .query(&LogQuery {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].trace_id.as_deref(), Some("tr_live99"));

        // Emergency spool drain
        let spool_rec = StructuredLogRecord::new(
            LogLevel::Info,
            "installer",
            "install.step.ok",
            "Symlink switched",
            "node-1",
        );
        append_emergency_spool(&dir, "installer", &[spool_rec]).unwrap();
        let drained = db.drain_spools(&dir).await.unwrap();
        assert_eq!(drained, 1);

        let _ = fs::remove_dir_all(&dir);
    }
}
