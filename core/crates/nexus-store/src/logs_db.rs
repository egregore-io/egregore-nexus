//! Dedicated Nexus logs SQLite database (`$NEXUS_HOME/logs/logs.db`) with non-blocking batched
//! writer, emergency JSONL spool fallback, and 30-day archive compaction (T-1414, D-95).

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::Arc;
use std::time::Duration;

use libsql::{params, Builder, Connection, Database};
use nexus_common::{
    archive_month_bucket, event_matches_glob, now, LogErrorDetail, LogLevel, LogOutcome,
    StructuredLogRecord, StructuredLogSink, DEFAULT_LOG_RETENTION_DAYS,
    DEFAULT_LOG_WARN_ERROR_RETENTION_DAYS, LOG_SCHEMA_VERSION,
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

/// Default interval between steady-state automatic retention passes (15 minutes).
pub const DEFAULT_LOG_RETENTION_INTERVAL_SECS: u64 = 900;
/// Catch-up interval when a retention pass hit its per-pass batch cap and more expired rows remain.
pub const DEFAULT_LOG_RETENTION_CATCHUP_INTERVAL_SECS: u64 = 15;
/// Initial delay after daemon start before the first automatic retention pass (30 seconds).
pub const DEFAULT_LOG_RETENTION_INITIAL_DELAY_SECS: u64 = 30;
/// Rows deleted per transaction batch so SQLite write locks stay tiny (<50ms Gateway busy_timeout).
pub const DEFAULT_LOG_RETENTION_BATCH_SIZE: usize = 500;
/// Maximum delete batches per scheduled pass (25,000 rows/pass max before yielding to next catch-up).
pub const DEFAULT_LOG_RETENTION_MAX_BATCHES_PER_PASS: usize = 50;
/// Maximum freelist pages reclaimed per pass via `PRAGMA incremental_vacuum(N)` (~16 MiB @ 4 KiB).
pub const DEFAULT_LOG_VACUUM_PAGES_PER_PASS: usize = 4_096;
/// Maximum existing `logs.db` size (64 MiB) eligible for automatic one-time `auto_vacuum=0 -> 2` VACUUM.
pub const DEFAULT_LOG_AUTO_VACUUM_MIGRATE_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Configurable tiered retention policy for `$NEXUS_HOME/logs/logs.db` (T-1901).
///
/// Defaults:
/// - `debug` / `info` (`level_rank < Warn`): retained 3 days, then pruned directly.
/// - `warn` / `error` (`level_rank >= Warn`): retained 30 days, then archived and pruned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogRetentionConfig {
    /// Enable automatic background retention pruning.
    pub enabled: bool,
    /// Retention window in days for `debug` and `info` rows (default 3).
    pub retention_days: u64,
    /// Retention window in days for `warn` and `error` rows (default 30, always >= `retention_days`).
    pub warn_error_retention_days: u64,
    /// Steady-state interval between automatic retention passes in seconds (default 900 = 15m).
    pub interval_secs: u64,
    /// Shorter catch-up interval in seconds when `has_more` is true (default 15s).
    pub catchup_interval_secs: u64,
    /// Initial delay after writer startup before the first automatic pass (default 30s).
    pub initial_delay_secs: u64,
    /// Maximum rows deleted per SQLite transaction batch (default 500).
    pub batch_size: usize,
    /// Maximum delete batches executed in a single maintenance pass (default 50).
    pub max_batches_per_pass: usize,
    /// Maximum freelist pages reclaimed via `PRAGMA incremental_vacuum(N)` per pass (0 disables).
    pub vacuum_pages_per_pass: usize,
    /// Archive expired `warn`/`error` rows to `$NEXUS_HOME/logs/archive/YYYY-MM.jsonl` before deleting.
    pub archive_warn_error: bool,
    /// Maximum DB size in bytes for automatic one-time `auto_vacuum=NONE -> INCREMENTAL` VACUUM (default 64 MiB).
    /// Larger DBs emit a clear warning and offline remediation command instead of blocking.
    pub auto_vacuum_migrate_max_bytes: u64,
}

impl Default for LogRetentionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            retention_days: DEFAULT_LOG_RETENTION_DAYS,
            warn_error_retention_days: DEFAULT_LOG_WARN_ERROR_RETENTION_DAYS,
            interval_secs: DEFAULT_LOG_RETENTION_INTERVAL_SECS,
            catchup_interval_secs: DEFAULT_LOG_RETENTION_CATCHUP_INTERVAL_SECS,
            initial_delay_secs: DEFAULT_LOG_RETENTION_INITIAL_DELAY_SECS,
            batch_size: DEFAULT_LOG_RETENTION_BATCH_SIZE,
            max_batches_per_pass: DEFAULT_LOG_RETENTION_MAX_BATCHES_PER_PASS,
            vacuum_pages_per_pass: DEFAULT_LOG_VACUUM_PAGES_PER_PASS,
            archive_warn_error: true,
            auto_vacuum_migrate_max_bytes: DEFAULT_LOG_AUTO_VACUUM_MIGRATE_MAX_BYTES,
        }
    }
}

impl LogRetentionConfig {
    /// Load retention policy from environment variables, falling back to safe defaults.
    pub fn from_env() -> Self {
        Self::from_env_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_env_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut cfg = Self::default();
        if let Some(raw) = lookup("NEXUS_LOG_RETENTION_ENABLED") {
            let trimmed = raw.trim().to_ascii_lowercase();
            cfg.enabled = !matches!(trimmed.as_str(), "0" | "false" | "no" | "off");
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_RETENTION_DAYS") {
            cfg.retention_days = v;
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_WARN_ERROR_RETENTION_DAYS") {
            cfg.warn_error_retention_days = v;
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_RETENTION_INTERVAL_SECS") {
            cfg.interval_secs = v;
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_RETENTION_CATCHUP_INTERVAL_SECS") {
            cfg.catchup_interval_secs = v;
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_RETENTION_BATCH_SIZE") {
            cfg.batch_size = v as usize;
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_RETENTION_MAX_BATCHES") {
            cfg.max_batches_per_pass = v as usize;
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_VACUUM_PAGES") {
            cfg.vacuum_pages_per_pass = v as usize;
        }
        if let Some(raw) = lookup("NEXUS_LOG_RETENTION_ARCHIVE_WARN_ERROR") {
            let trimmed = raw.trim().to_ascii_lowercase();
            cfg.archive_warn_error = !matches!(trimmed.as_str(), "0" | "false" | "no" | "off");
        }
        if let Some(v) = parse_env_u64(&lookup, "NEXUS_LOG_RETENTION_AUTO_VACUUM_MAX_BYTES") {
            cfg.auto_vacuum_migrate_max_bytes = v;
        }
        cfg.normalized()
    }

    /// Clamp fields to safe operational bounds (`warn_error_retention_days >= retention_days`).
    pub fn normalized(mut self) -> Self {
        self.retention_days = self.retention_days.clamp(1, 3650);
        self.warn_error_retention_days = self
            .warn_error_retention_days
            .clamp(self.retention_days, 3650);
        self.interval_secs = self.interval_secs.clamp(1, 86_400);
        self.catchup_interval_secs = self.catchup_interval_secs.clamp(1, self.interval_secs);
        self.initial_delay_secs = self.initial_delay_secs.min(self.interval_secs);
        self.batch_size = self.batch_size.clamp(50, 5_000);
        self.max_batches_per_pass = self.max_batches_per_pass.clamp(1, 500);
        self.vacuum_pages_per_pass = self.vacuum_pages_per_pass.min(65_536);
        self
    }
}

fn parse_env_u64<F>(lookup: &F, key: &str) -> Option<u64>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(key)?.trim().parse::<u64>().ok()
}

/// Result summary of one 30-day archive compaction pass.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ArchiveStats {
    pub archived_rows: usize,
    pub deleted_rows: usize,
    pub archive_files: Vec<String>,
    pub cutoff_ms: i64,
}

/// Result summary of one tiered automatic log retention pass (T-1901).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RetentionStats {
    pub deleted_info_debug_rows: usize,
    pub deleted_warn_error_rows: usize,
    pub deleted_total_rows: usize,
    pub archived_rows: usize,
    pub archive_files: Vec<String>,
    pub batches_run: usize,
    pub has_more: bool,
    pub info_debug_cutoff_ms: i64,
    pub warn_error_cutoff_ms: i64,
    pub retention_days: u64,
    pub warn_error_retention_days: u64,
    pub freelist_pages_before: i64,
    pub freelist_pages_after: i64,
    pub pages_reclaimed: i64,
    pub db_bytes_before: u64,
    pub db_bytes_after: u64,
    pub auto_vacuum_mode: String,
    pub auto_vacuum_migrated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_vacuum_warning: Option<String>,
    pub wal_checkpoint_busy: i64,
    pub wal_checkpoint_log_pages: i64,
    pub wal_checkpoint_pages: i64,
    pub duration_ms: i64,
}

/// Cross-process advisory lock (`$NEXUS_HOME/logs/.retention.lock`) shared by both
/// `enforce_retention` and `archive_older_than` so overlapping passes never contend or
/// double-archive rows. Always acquired OUTSIDE any SQLite write transaction.
struct RetentionFileLock {
    _file: File,
}

impl RetentionFileLock {
    fn try_acquire(logs_dir: &Path) -> Result<Self, String> {
        fs::create_dir_all(logs_dir).map_err(|e| format!("create logs dir: {e}"))?;
        let lock_path = logs_dir.join(".retention.lock");
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts
            .open(&lock_path)
            .map_err(|e| format!("open retention lock {}: {e}", lock_path.display()))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(std::fs::TryLockError::WouldBlock) => {
                Err("another log retention or archive pass is already running".into())
            }
            Err(err) => Err(format!("acquire retention lock: {err}")),
        }
    }
}

const ARCHIVE_JOURNAL_FILE: &str = ".archive-journal.json";

#[derive(Debug, Default, Serialize, Deserialize)]
struct ArchiveJournal {
    /// Pre-append byte offsets per month bucket (`YYYY-MM -> byte offset`) for an uncommitted batch.
    files: BTreeMap<String, u64>,
}

fn load_archive_journal_recovery(
    archive_dir: &Path,
) -> Result<(BTreeMap<String, u64>, HashSet<i64>), String> {
    let journal_path = archive_dir.join(ARCHIVE_JOURNAL_FILE);
    let raw = match fs::read_to_string(&journal_path) {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok((BTreeMap::new(), HashSet::new()));
        }
        Err(err) => return Err(format!("read archive journal: {err}")),
    };
    let journal: ArchiveJournal = serde_json::from_str(&raw).unwrap_or_default();
    let mut archived_ids = HashSet::new();
    for (bucket, offset) in &journal.files {
        let bucket_path = archive_dir.join(format!("{bucket}.jsonl"));
        let Ok(mut file) = File::open(&bucket_path) else {
            continue;
        };
        if file.seek(SeekFrom::Start(*offset)).is_err() {
            continue;
        }
        let reader = BufReader::new(file);
        for line in reader.lines().map_while(Result::ok) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line) {
                if let Some(id) = val.get("id").and_then(|v| v.as_i64()) {
                    archived_ids.insert(id);
                }
            }
        }
    }
    Ok((journal.files, archived_ids))
}

fn write_archive_journal(
    archive_dir: &Path,
    offsets: &BTreeMap<String, u64>,
) -> Result<(), String> {
    if offsets.is_empty() {
        return Ok(());
    }
    let tmp_path = archive_dir.join(format!("{ARCHIVE_JOURNAL_FILE}.tmp.{}", std::process::id()));
    let final_path = archive_dir.join(ARCHIVE_JOURNAL_FILE);
    let payload = serde_json::to_vec(&ArchiveJournal {
        files: offsets.clone(),
    })
    .map_err(|e| format!("serialize archive journal: {e}"))?;
    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(&tmp_path)
        .map_err(|e| format!("open archive journal tmp: {e}"))?;
    f.write_all(&payload)
        .map_err(|e| format!("write archive journal tmp: {e}"))?;
    f.sync_data()
        .map_err(|e| format!("sync archive journal tmp: {e}"))?;
    drop(f);
    fs::rename(&tmp_path, &final_path).map_err(|e| format!("commit archive journal: {e}"))
}

fn clear_archive_journal(archive_dir: &Path) {
    let _ = fs::remove_file(archive_dir.join(ARCHIVE_JOURNAL_FILE));
}

fn append_archive_batch_idempotent(
    archive_dir: &Path,
    by_month: BTreeMap<String, Vec<(Option<i64>, String)>>,
    journal_offsets: &mut BTreeMap<String, u64>,
    already_archived_ids: &mut HashSet<i64>,
    touched_files: &mut BTreeMap<String, PathBuf>,
) -> Result<usize, String> {
    if by_month.is_empty() {
        return Ok(0);
    }
    fs::create_dir_all(archive_dir).map_err(|e| format!("create archive dir: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(archive_dir, fs::Permissions::from_mode(0o700));
    }

    // Filter out any IDs already persisted to disk by an earlier interrupted batch.
    let mut pending: BTreeMap<String, Vec<(Option<i64>, String)>> = BTreeMap::new();
    for (bucket, entries) in by_month {
        let filtered: Vec<(Option<i64>, String)> = entries
            .into_iter()
            .filter(|(id, _)| id.map_or(true, |i| !already_archived_ids.contains(&i)))
            .collect();
        if !filtered.is_empty() {
            pending.insert(bucket, filtered);
        }
    }
    if pending.is_empty() {
        return Ok(0);
    }

    // Record pre-append byte offsets before writing any archive lines so a crash or SQLite
    // delete failure can recover exact IDs without ever duplicating archive entries.
    for bucket in pending.keys() {
        journal_offsets.entry(bucket.clone()).or_insert_with(|| {
            fs::metadata(archive_dir.join(format!("{bucket}.jsonl")))
                .map(|m| m.len())
                .unwrap_or(0)
        });
    }
    write_archive_journal(archive_dir, journal_offsets)?;

    let mut written = 0usize;
    for (bucket, entries) in pending {
        let path = archive_dir.join(format!("{bucket}.jsonl"));
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&path)
            .map_err(|e| format!("open archive file {}: {e}", path.display()))?;
        for (id, line) in entries {
            writeln!(file, "{line}")
                .map_err(|e| format!("write archive file {}: {e}", path.display()))?;
            if let Some(i) = id {
                already_archived_ids.insert(i);
            }
            written += 1;
        }
        file.sync_data()
            .map_err(|e| format!("sync archive file {}: {e}", path.display()))?;
        touched_files.insert(bucket, path);
    }
    Ok(written)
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
    /// `$NEXUS_HOME/logs/archive/YYYY-MM.jsonl`, delete expired rows from `logs.db` in small
    /// transactions without holding SQLite locks across file I/O, and reclaim free pages.
    /// Shares `.retention.lock` and the crash-safe archive journal with `enforce_retention`.
    pub async fn archive_older_than(
        &self,
        logs_dir: &Path,
        retention_days: u64,
        now_ms: i64,
    ) -> Result<ArchiveStats, String> {
        let _lock = RetentionFileLock::try_acquire(logs_dir)?;
        let retention_days = retention_days.max(1);
        let cutoff_ms = now_ms.saturating_sub((retention_days as i64) * 86_400_000);
        let archive_dir = logs_dir.join("archive");
        fs::create_dir_all(&archive_dir).map_err(|e| format!("create archive dir: {e}"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&archive_dir, fs::Permissions::from_mode(0o700));
        }

        let (mut journal_offsets, mut already_archived_ids) =
            load_archive_journal_recovery(&archive_dir)?;

        let mut stats = ArchiveStats {
            archived_rows: 0,
            deleted_rows: 0,
            archive_files: Vec::new(),
            cutoff_ms,
        };
        let mut touched_files: BTreeMap<String, PathBuf> = BTreeMap::new();
        let batch_size = DEFAULT_LOG_RETENTION_BATCH_SIZE;

        loop {
            let mut rows = self
                .conn
                .query(
                    "SELECT id, v, ts_ms, ts, level, component, event, summary, outcome, trace_id, node, agent, session_id, client_message_id, duration_ms, error_json, data_json \
                     FROM log_events WHERE ts_ms < ?1 ORDER BY ts_ms ASC, id ASC LIMIT ?2",
                    params![cutoff_ms, batch_size as i64],
                )
                .await
                .map_err(|e| format!("select expired log rows: {e}"))?;

            let mut batch: Vec<StructuredLogRecord> = Vec::new();
            while let Some(row) = rows
                .next()
                .await
                .map_err(|e| format!("read expired row: {e}"))?
            {
                batch.push(row_to_record(&row)?);
            }
            drop(rows);
            if batch.is_empty() {
                break;
            }

            let hit_full_batch = batch.len() >= batch_size;
            let mut ids = Vec::with_capacity(batch.len());
            let mut by_month: BTreeMap<String, Vec<(Option<i64>, String)>> = BTreeMap::new();
            for rec in &batch {
                if let Some(id) = rec.id {
                    ids.push(id);
                }
                if should_archive_record(rec) {
                    if let Ok(line) = serde_json::to_string(rec) {
                        let bucket = archive_month_bucket(rec.ts_ms);
                        by_month.entry(bucket).or_default().push((rec.id, line));
                    }
                }
            }

            // Perform archive disk I/O strictly OUTSIDE any SQLite write lock.
            let newly_archived = append_archive_batch_idempotent(
                &archive_dir,
                by_month,
                &mut journal_offsets,
                &mut already_archived_ids,
                &mut touched_files,
            )?;
            stats.archived_rows += newly_archived;

            // Delete exact IDs in a tiny SQLite write transaction.
            let deleted = self.delete_ids_in_txn(&ids).await?;
            clear_archive_journal(&archive_dir);
            journal_offsets.clear();
            already_archived_ids.clear();
            stats.deleted_rows += deleted;

            if !hit_full_batch {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        if stats.deleted_rows > 0 {
            let auto_vacuum_code = self.query_single_i64("PRAGMA auto_vacuum").await;
            if auto_vacuum_code == 2 {
                self.run_incremental_vacuum(1000).await?;
            }
            let _ = self.wal_checkpoint_passive().await?;
        }
        stats.archive_files = touched_files
            .into_values()
            .map(|p| p.display().to_string())
            .collect();
        Ok(stats)
    }

    async fn query_single_i64(&self, pragma: &str) -> i64 {
        let Ok(mut rows) = self.conn.query(pragma, ()).await else {
            return 0;
        };
        match rows.next().await {
            Ok(Some(row)) => row.get::<i64>(0).unwrap_or(0),
            _ => 0,
        }
    }

    async fn run_incremental_vacuum(&self, pages: usize) -> Result<(), String> {
        let pragma = format!("PRAGMA incremental_vacuum({pages})");
        let mut rows = self
            .conn
            .query(&pragma, ())
            .await
            .map_err(|e| format!("PRAGMA incremental_vacuum({pages}) failed: {e}"))?;
        while rows
            .next()
            .await
            .map_err(|e| format!("drain PRAGMA incremental_vacuum({pages}): {e}"))?
            .is_some()
        {}
        Ok(())
    }

    async fn wal_checkpoint_passive(&self) -> Result<(i64, i64, i64), String> {
        let mut rows = self
            .conn
            .query("PRAGMA wal_checkpoint(PASSIVE)", ())
            .await
            .map_err(|e| format!("wal_checkpoint(PASSIVE): {e}"))?;
        if let Some(row) = rows
            .next()
            .await
            .map_err(|e| format!("read wal_checkpoint(PASSIVE): {e}"))?
        {
            let busy = row.get::<i64>(0).unwrap_or(0);
            let log_pages = row.get::<i64>(1).unwrap_or(0);
            let checkpointed = row.get::<i64>(2).unwrap_or(0);
            Ok((busy, log_pages, checkpointed))
        } else {
            Ok((0, 0, 0))
        }
    }

    async fn delete_ids_in_txn(&self, ids: &[i64]) -> Result<usize, String> {
        if ids.is_empty() {
            return Ok(0);
        }
        let tx = self
            .conn
            .transaction_with_behavior(libsql::TransactionBehavior::Immediate)
            .await
            .map_err(|e| format!("begin retention delete tx: {e}"))?;
        let mut total = 0usize;
        for chunk in ids.chunks(500) {
            let placeholders = (1..=chunk.len())
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("DELETE FROM log_events WHERE id IN ({placeholders})");
            let values = chunk.iter().copied().map(libsql::Value::Integer);
            let deleted = tx
                .execute(&sql, libsql::params_from_iter(values))
                .await
                .map_err(|e| format!("delete expired log batch: {e}"))?;
            total += deleted as usize;
        }
        tx.commit()
            .await
            .map_err(|e| format!("commit retention delete tx: {e}"))?;
        Ok(total)
    }

    /// Enforce tiered log retention in small batches off the hot path (T-1901):
    /// - Protected by cross-process `.retention.lock` (outside SQLite locks) shared with `archive_older_than`.
    /// - `debug` / `info` (`level_rank < Warn`) older than `config.retention_days` (default 3d)
    ///   are pruned directly using `idx_log_events_level` in small transactions without archives.
    /// - `warn` / `error` (and any remaining rows) older than `config.warn_error_retention_days`
    ///   (default 30d) are archived via crash-safe journal OUTSIDE SQLite write locks, then pruned
    ///   by exact ID in tiny `BEGIN IMMEDIATE` batches.
    /// - Migrates small legacy `auto_vacuum=NONE` DBs to `INCREMENTAL` once, or reports a clear
    ///   remediation warning for large legacy DBs without blocking writers.
    /// - Reclaims freed pages via checked `PRAGMA incremental_vacuum(N)` and runs
    ///   `PRAGMA wal_checkpoint(PASSIVE)` via `.query()` so both `logs.db` and its WAL stay bounded.
    pub async fn enforce_retention(
        &self,
        logs_dir: &Path,
        config: &LogRetentionConfig,
        now_ms: i64,
    ) -> Result<RetentionStats, String> {
        let _lock = RetentionFileLock::try_acquire(logs_dir)?;
        let cfg = config.clone().normalized();
        let started_ms = now();
        let info_debug_cutoff_ms = now_ms.saturating_sub((cfg.retention_days as i64) * 86_400_000);
        let warn_error_cutoff_ms =
            now_ms.saturating_sub((cfg.warn_error_retention_days as i64) * 86_400_000);

        let mut auto_vacuum_code = self.query_single_i64("PRAGMA auto_vacuum").await;
        let freelist_before = self.query_single_i64("PRAGMA freelist_count").await;
        let db_bytes_before = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        let mut auto_vacuum_migrated = false;
        let mut auto_vacuum_warning = None;

        if auto_vacuum_code != 2 {
            let prev_mode = match auto_vacuum_code {
                0 => "none",
                1 => "full",
                _ => "unknown",
            };
            if db_bytes_before <= cfg.auto_vacuum_migrate_max_bytes {
                self.conn
                    .execute("PRAGMA auto_vacuum = INCREMENTAL", ())
                    .await
                    .map_err(|e| format!("set PRAGMA auto_vacuum=INCREMENTAL: {e}"))?;
                self.conn
                    .execute("VACUUM", ())
                    .await
                    .map_err(|e| format!("one-time VACUUM to enable incremental auto_vacuum: {e}"))?;
                auto_vacuum_code = self.query_single_i64("PRAGMA auto_vacuum").await;
                if auto_vacuum_code == 2 {
                    auto_vacuum_migrated = true;
                } else {
                    auto_vacuum_warning = Some(format!(
                        "logs.db remained auto_vacuum={auto_vacuum_code} after VACUUM; run: sqlite3 {} 'PRAGMA auto_vacuum=INCREMENTAL; VACUUM;'",
                        self.path.display()
                    ));
                }
            } else {
                auto_vacuum_warning = Some(format!(
                    "logs.db has auto_vacuum={prev_mode} ({db_bytes_before} bytes > {} byte auto-migrate limit); PRAGMA incremental_vacuum cannot reclaim disk space until a one-time offline VACUUM is run: sqlite3 {} 'PRAGMA auto_vacuum=INCREMENTAL; VACUUM;'",
                    cfg.auto_vacuum_migrate_max_bytes,
                    self.path.display()
                ));
            }
        }

        let auto_vacuum_mode = match auto_vacuum_code {
            0 => "none",
            1 => "full",
            2 => "incremental",
            _ => "unknown",
        }
        .to_string();

        let mut stats = RetentionStats {
            info_debug_cutoff_ms,
            warn_error_cutoff_ms,
            retention_days: cfg.retention_days,
            warn_error_retention_days: cfg.warn_error_retention_days,
            freelist_pages_before: freelist_before,
            db_bytes_before,
            auto_vacuum_mode,
            auto_vacuum_migrated,
            auto_vacuum_warning,
            ..Default::default()
        };

        let mut touched_files: BTreeMap<String, PathBuf> = BTreeMap::new();
        let batch_limit = cfg.batch_size as i64;
        let debug_rank = LogLevel::Debug.rank() as i64;
        let info_rank = LogLevel::Info.rank() as i64;
        let warn_rank = LogLevel::Warn.rank() as i64;

        // Phase 1: Prune debug/info rows older than `retention_days` (default 3d) via covering index.
        while stats.batches_run < cfg.max_batches_per_pass {
            let mut rows = self
                .conn
                .query(
                    "SELECT id FROM log_events \
                     WHERE level_rank IN (?1, ?2) AND ts_ms < ?3 \
                     LIMIT ?4",
                    params![debug_rank, info_rank, info_debug_cutoff_ms, batch_limit],
                )
                .await
                .map_err(|e| format!("select expired debug/info rows: {e}"))?;
            let mut ids = Vec::with_capacity(cfg.batch_size.min(4096));
            while let Some(row) = rows
                .next()
                .await
                .map_err(|e| format!("read expired debug/info id: {e}"))?
            {
                if let Ok(id) = row.get::<i64>(0) {
                    ids.push(id);
                }
            }
            drop(rows);
            if ids.is_empty() {
                break;
            }
            let hit_full_batch = ids.len() >= cfg.batch_size;
            let deleted = self.delete_ids_in_txn(&ids).await?;
            stats.deleted_info_debug_rows += deleted;
            stats.batches_run += 1;
            if !hit_full_batch {
                break;
            }
            if stats.batches_run >= cfg.max_batches_per_pass {
                stats.has_more = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Phase 2: Archive (if configured) and prune warn/error (and any remaining) rows older than
        // `warn_error_retention_days` (default 30d) using `idx_log_events_ts`.
        // Archive file I/O ALWAYS runs outside any SQLite transaction, guarded by `.retention.lock`
        // and the crash-safe `.archive-journal.json` so retries/crashes never duplicate archive rows.
        let archive_dir = logs_dir.join("archive");
        let (mut journal_offsets, mut already_archived_ids) =
            load_archive_journal_recovery(&archive_dir)?;

        while stats.batches_run < cfg.max_batches_per_pass {
            let mut rows = self
                .conn
                .query(
                    "SELECT id, v, ts_ms, ts, level, component, event, summary, outcome, trace_id, node, agent, session_id, client_message_id, duration_ms, error_json, data_json \
                     FROM log_events WHERE ts_ms < ?1 ORDER BY ts_ms ASC, id ASC LIMIT ?2",
                    params![warn_error_cutoff_ms, batch_limit],
                )
                .await
                .map_err(|e| format!("select expired warn/error rows: {e}"))?;
            let mut batch: Vec<StructuredLogRecord> = Vec::new();
            while let Some(row) = rows
                .next()
                .await
                .map_err(|e| format!("read expired warn/error row: {e}"))?
            {
                batch.push(row_to_record(&row)?);
            }
            drop(rows);
            if batch.is_empty() {
                break;
            }
            let hit_full_batch = batch.len() >= cfg.batch_size;
            let mut ids = Vec::with_capacity(batch.len());
            let mut warn_err_in_batch = 0usize;
            let mut other_in_batch = 0usize;
            let mut by_month: BTreeMap<String, Vec<(Option<i64>, String)>> = BTreeMap::new();

            for rec in &batch {
                if let Some(id) = rec.id {
                    ids.push(id);
                }
                let is_warn_or_err = (rec.level.rank() as i64) >= warn_rank;
                if is_warn_or_err {
                    warn_err_in_batch += 1;
                    if cfg.archive_warn_error {
                        if let Ok(line) = serde_json::to_string(rec) {
                            let bucket = archive_month_bucket(rec.ts_ms);
                            by_month.entry(bucket).or_default().push((rec.id, line));
                        }
                    }
                } else {
                    other_in_batch += 1;
                }
            }

            // Archive disk I/O runs strictly outside any SQLite write lock.
            if !by_month.is_empty() {
                let newly_archived = append_archive_batch_idempotent(
                    &archive_dir,
                    by_month,
                    &mut journal_offsets,
                    &mut already_archived_ids,
                    &mut touched_files,
                )?;
                stats.archived_rows += newly_archived;
            }

            // Tiny SQLite write transaction deleting only this batch's exact IDs.
            let deleted = self.delete_ids_in_txn(&ids).await?;
            clear_archive_journal(&archive_dir);
            journal_offsets.clear();
            already_archived_ids.clear();

            let deleted_warn = deleted.min(warn_err_in_batch);
            let deleted_other = deleted.saturating_sub(deleted_warn).min(other_in_batch);
            stats.deleted_warn_error_rows += deleted_warn;
            stats.deleted_info_debug_rows += deleted_other;
            stats.batches_run += 1;
            if !hit_full_batch {
                break;
            }
            if stats.batches_run >= cfg.max_batches_per_pass {
                stats.has_more = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        stats.deleted_total_rows = stats.deleted_info_debug_rows + stats.deleted_warn_error_rows;
        stats.archive_files = touched_files
            .into_values()
            .map(|p| p.display().to_string())
            .collect();

        // Phase 3: Checked incremental vacuum + passive WAL checkpoint via `.query()`.
        let freelist_post_delete = self.query_single_i64("PRAGMA freelist_count").await;
        if (stats.deleted_total_rows > 0 || freelist_post_delete > 0)
            && cfg.vacuum_pages_per_pass > 0
            && auto_vacuum_code == 2
        {
            self.run_incremental_vacuum(cfg.vacuum_pages_per_pass)
                .await?;
        }
        if stats.deleted_total_rows > 0 || freelist_post_delete > 0 || stats.auto_vacuum_migrated {
            let (busy, log_pages, checkpointed) = self.wal_checkpoint_passive().await?;
            stats.wal_checkpoint_busy = busy;
            stats.wal_checkpoint_log_pages = log_pages;
            stats.wal_checkpoint_pages = checkpointed;
        }

        let freelist_after = self.query_single_i64("PRAGMA freelist_count").await;
        stats.freelist_pages_after = freelist_after;
        stats.pages_reclaimed = freelist_post_delete.saturating_sub(freelist_after).max(0);
        if auto_vacuum_code == 2
            && cfg.vacuum_pages_per_pass > 0
            && freelist_after >= cfg.vacuum_pages_per_pass as i64
        {
            stats.has_more = true;
        }
        stats.db_bytes_after = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        stats.duration_ms = now().saturating_sub(started_ms).max(0);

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

/// Handle to the dedicated background `logs.db` writer thread (and optional retention thread).
pub struct LogsDbWriterHandle {
    normal_tx: SyncSender<WriterCmd>,
    priority_tx: SyncSender<WriterCmd>,
    retention_stop_tx: Option<SyncSender<()>>,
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
        if let Some(stop_tx) = self.retention_stop_tx.take() {
            let _ = stop_tx.try_send(());
        }
        self.flush(Duration::from_secs(2));
        let _ = self.priority_tx.try_send(WriterCmd::Shutdown);
    }
}

async fn emit_retention_record(
    db: Option<&LogsDb>,
    logs_dir: &Path,
    component: &str,
    rec: StructuredLogRecord,
) {
    // This writer bypasses the tracing sink. Gate new reports here so that
    // replay of older spool records remains independent of the current mode.
    if nexus_common::is_errors_only() && rec.level != LogLevel::Error {
        return;
    }
    if let Some(handle) = db {
        if handle.insert_batch(std::slice::from_ref(&rec)).await.is_ok() {
            return;
        }
    }
    let _ = append_emergency_spool(logs_dir, component, &[rec]);
}

/// Spawn a dedicated OS thread + single-threaded Tokio runtime that batches writes into
/// `$NEXUS_HOME/logs/logs.db` (flushing every 100ms or 128 records) and drains spools every 60s.
/// When `component == "daemon"` and retention is enabled, spawns a separate background OS thread
/// (`"nexus-logs-retention"`) with its own `LogsDb` connection so retention never stalls ingestion.
pub fn spawn_logs_db_writer(
    logs_dir: PathBuf,
    component: impl Into<String>,
    node: impl Into<String>,
) -> LogsDbWriterHandle {
    let component = component.into();
    let mut cfg = LogRetentionConfig::from_env();
    // Keep the Nexus daemon as the single automatic retention owner for shared logs.db so
    // auxiliary writers (e.g. mcp-hub) do not contend or duplicate archive passes.
    if component != "daemon" {
        cfg.enabled = false;
    }
    spawn_logs_db_writer_with_config(logs_dir, component, node, cfg)
}

/// Spawn the background `logs.db` writer with an explicit [`LogRetentionConfig`].
pub fn spawn_logs_db_writer_with_config(
    logs_dir: PathBuf,
    component: impl Into<String>,
    node: impl Into<String>,
    retention_config: LogRetentionConfig,
) -> LogsDbWriterHandle {
    let component = component.into();
    let node = node.into();
    let retention_cfg = retention_config.normalized();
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
                        if drained > 0 && !nexus_common::is_errors_only() {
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
                let mut last_spool_ms = now();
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
                    if dropped_cnt > 0 && !nexus_common::is_errors_only() {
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
                    if cur_ms - last_spool_ms >= 60_000 {
                        last_spool_ms = cur_ms;
                        if let Some(ref handle) = db {
                            let _ = handle.drain_spools(&bg_dir).await;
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

    let retention_stop_tx = if retention_cfg.enabled {
        let (stop_tx, stop_rx) = mpsc::sync_channel::<()>(1);
        let ret_dir = logs_dir;
        let ret_comp = component.clone();
        let ret_node = node.clone();
        let _ = std::thread::Builder::new()
            .name("nexus-logs-retention".into())
            .spawn(move || {
                let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                rt.block_on(async move {
                    let db_path = ret_dir.join("logs.db");
                    let mut db: Option<LogsDb> = None;
                    let mut wait_secs = retention_cfg.initial_delay_secs;

                    loop {
                        if wait_secs > 0 {
                            match stop_rx.recv_timeout(Duration::from_secs(wait_secs)) {
                                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                                Err(mpsc::RecvTimeoutError::Timeout) => {}
                            }
                        } else {
                            match stop_rx.try_recv() {
                                Ok(()) | Err(mpsc::TryRecvError::Disconnected) => break,
                                Err(mpsc::TryRecvError::Empty) => {}
                            }
                        }

                        if db.is_none() {
                            match LogsDb::open(&db_path).await {
                                Ok(opened) => db = Some(opened),
                                Err(err) => {
                                    let rec = retention_failure_log_record(
                                        &ret_comp,
                                        &ret_node,
                                        "open_failed",
                                        &format!("Automatic log retention could not open logs.db: {err}"),
                                    );
                                    emit_retention_record(None, &ret_dir, &ret_comp, rec).await;
                                    wait_secs = retention_cfg.interval_secs;
                                    continue;
                                }
                            }
                        }

                        let cur_ms = now();
                        let result = match db.as_ref() {
                            Some(handle) => {
                                handle
                                    .enforce_retention(&ret_dir, &retention_cfg, cur_ms)
                                    .await
                            }
                            None => unreachable!(),
                        };
                        match result {
                            Ok(stats) => {
                                wait_secs = if stats.has_more {
                                    retention_cfg.catchup_interval_secs
                                } else {
                                    retention_cfg.interval_secs
                                };
                                if !nexus_common::is_errors_only() {
                                    let rec = retention_log_record(&ret_comp, &ret_node, &stats);
                                    emit_retention_record(db.as_ref(), &ret_dir, &ret_comp, rec).await;
                                }
                            }
                            Err(err) => {
                                wait_secs = retention_cfg.interval_secs;
                                let rec = retention_failure_log_record(
                                    &ret_comp,
                                    &ret_node,
                                    "retention_failed",
                                    &err,
                                );
                                emit_retention_record(db.as_ref(), &ret_dir, &ret_comp, rec).await;
                                // Reopen connection on next cycle in case of DB error.
                                if !err.contains("already running") {
                                    db = None;
                                }
                            }
                        }
                    }
                });
            });
        Some(stop_tx)
    } else {
        None
    };

    LogsDbWriterHandle {
        normal_tx,
        priority_tx,
        retention_stop_tx,
        dropped_low_priority,
        component,
        node,
    }
}

/// Build the canonical structured `log.retention.run` record for a completed retention pass.
pub fn retention_log_record(
    component: &str,
    node: &str,
    stats: &RetentionStats,
) -> StructuredLogRecord {
    let level = if stats.auto_vacuum_warning.is_some() {
        LogLevel::Warn
    } else {
        LogLevel::Info
    };
    let warning_suffix = stats
        .auto_vacuum_warning
        .as_ref()
        .map(|w| format!(" [warning: {w}]"))
        .unwrap_or_default();
    let mut rec = StructuredLogRecord::new(
        level,
        component,
        "log.retention.run",
        format!(
            "Log retention pruned {} rows ({} debug/info >{}d, {} warn/error >{}d), archived {}, reclaimed {} pages ({} -> {} bytes){}{}",
            stats.deleted_total_rows,
            stats.deleted_info_debug_rows,
            stats.retention_days,
            stats.deleted_warn_error_rows,
            stats.warn_error_retention_days,
            stats.archived_rows,
            stats.pages_reclaimed,
            stats.db_bytes_before,
            stats.db_bytes_after,
            if stats.has_more { " [catch-up pending]" } else { "" },
            warning_suffix,
        ),
        node,
    );
    rec.outcome = Some(LogOutcome::Ok);
    rec.duration_ms = Some(stats.duration_ms);
    rec.data = Some(serde_json::json!({
        "deleted_info_debug_rows": stats.deleted_info_debug_rows,
        "deleted_warn_error_rows": stats.deleted_warn_error_rows,
        "deleted_total_rows": stats.deleted_total_rows,
        "archived_rows": stats.archived_rows,
        "archive_files": stats.archive_files,
        "batches_run": stats.batches_run,
        "has_more": stats.has_more,
        "retention_days": stats.retention_days,
        "warn_error_retention_days": stats.warn_error_retention_days,
        "freelist_pages_before": stats.freelist_pages_before,
        "freelist_pages_after": stats.freelist_pages_after,
        "pages_reclaimed": stats.pages_reclaimed,
        "db_bytes_before": stats.db_bytes_before,
        "db_bytes_after": stats.db_bytes_after,
        "auto_vacuum_mode": stats.auto_vacuum_mode,
        "auto_vacuum_migrated": stats.auto_vacuum_migrated,
        "auto_vacuum_warning": stats.auto_vacuum_warning,
        "wal_checkpoint_busy": stats.wal_checkpoint_busy,
        "wal_checkpoint_log_pages": stats.wal_checkpoint_log_pages,
        "wal_checkpoint_pages": stats.wal_checkpoint_pages,
    }));
    rec
}

/// Build the canonical structured `log.retention.run` failure record.
pub fn retention_failure_log_record(
    component: &str,
    node: &str,
    kind: &str,
    message: &str,
) -> StructuredLogRecord {
    let mut rec = StructuredLogRecord::new(
        LogLevel::Error,
        component,
        "log.retention.run",
        format!("Log retention pass failed: {message}"),
        node,
    );
    rec.outcome = Some(LogOutcome::Fail);
    rec.error = Some(LogErrorDetail {
        kind: kind.into(),
        code: Some("log_retention_error".into()),
        message: message.into(),
        ..Default::default()
    });
    rec
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_failure_is_an_error_even_in_quiet_mode() {
        let failed = retention_failure_log_record("daemon", "node", "open", "fixture");
        assert_eq!(failed.level, LogLevel::Error);
        let ok = retention_log_record("daemon", "node", &RetentionStats::default());
        assert_eq!(ok.level, LogLevel::Info);
    }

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
        old_info.agent = Some("vector".into());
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
        fresh.agent = Some("vector".into());
        fresh.trace_id = Some("tr_live99".into());
        fresh.client_message_id = Some("cm_42".into());
        fresh.outcome = Some(LogOutcome::Retry);

        db.insert_batch(&[old_info, old_debug, fresh]).await.unwrap();

        // Filter by agent + event glob + level + trace_id
        let hit = db
            .query(&LogQuery {
                agent: Some("vector".into()),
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

    #[tokio::test]
    async fn tiered_retention_3d_info_debug_and_30d_warn_error() {
        let dir = std::env::temp_dir().join(format!(
            "nexus-logsdb-t1901-tiered-{}",
            nexus_common::new_trace_id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let db = LogsDb::open(&dir.join("logs.db")).await.unwrap();

        let now_ms = 1_800_000_000_000i64;
        let day = 86_400_000i64;

        let make = |level: LogLevel, event: &str, age_days: i64| {
            let mut r = StructuredLogRecord::new(level, "daemon", event, event, "node-1");
            r.ts_ms = now_ms - age_days * day;
            r
        };

        let records = vec![
            make(LogLevel::Debug, "ev.debug.4d", 4),
            make(LogLevel::Info, "ev.info.4d", 4),
            make(LogLevel::Debug, "ev.debug.2d", 2),
            make(LogLevel::Info, "ev.info.2d", 2),
            make(LogLevel::Warn, "ev.warn.10d", 10),
            make(LogLevel::Error, "ev.error.10d", 10),
            make(LogLevel::Warn, "ev.warn.35d", 35),
            make(LogLevel::Error, "ev.error.35d", 35),
        ];
        db.insert_batch(&records).await.unwrap();

        let stats = db
            .enforce_retention(&dir, &LogRetentionConfig::default(), now_ms)
            .await
            .unwrap();

        assert_eq!(stats.retention_days, 3);
        assert_eq!(stats.warn_error_retention_days, 30);
        assert_eq!(stats.deleted_info_debug_rows, 2);
        assert_eq!(stats.deleted_warn_error_rows, 2);
        assert_eq!(stats.deleted_total_rows, 4);
        assert_eq!(stats.archived_rows, 2);
        assert!(!stats.has_more);
        assert_eq!(stats.auto_vacuum_mode, "incremental");

        // Only >30d warn/error rows were archived; >3d debug/info were pruned without bloating archives.
        assert_eq!(stats.archive_files.len(), 1);
        let archive = fs::read_to_string(&stats.archive_files[0]).unwrap();
        assert!(archive.contains("ev.warn.35d"));
        assert!(archive.contains("ev.error.35d"));
        assert!(!archive.contains("ev.info.4d"));
        assert!(!archive.contains("ev.debug.4d"));

        let remaining: Vec<String> = db
            .query(&LogQuery {
                limit: 50,
                ascending: true,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.event)
            .collect();
        assert_eq!(
            remaining,
            vec!["ev.warn.10d", "ev.error.10d", "ev.debug.2d", "ev.info.2d"]
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn batched_catchup_and_incremental_vacuum_reclaims_space() {
        let dir = std::env::temp_dir().join(format!(
            "nexus-logsdb-t1901-vacuum-{}",
            nexus_common::new_trace_id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("logs.db");
        let db = LogsDb::open(&db_path).await.unwrap();

        let now_ms = 1_800_000_000_000i64;
        let old_ms = now_ms - 5 * 86_400_000;
        let big_payload = "x".repeat(2048);

        // Insert 260 large old info rows (~530 KiB+) plus 10 fresh rows.
        let mut batch = Vec::with_capacity(270);
        for i in 0..260 {
            let mut r = StructuredLogRecord::new(
                LogLevel::Info,
                "gateway",
                "gateway.http.request",
                format!("req-{i} {big_payload}"),
                "node-1",
            );
            // Deliberately interleave out-of-order timestamps to verify exact-ID batch deletion.
            r.ts_ms = old_ms - ((i % 7) as i64) * 1000;
            batch.push(r);
        }
        for i in 0..10 {
            let mut r = StructuredLogRecord::new(
                LogLevel::Info,
                "gateway",
                "gateway.http.fresh",
                format!("fresh-{i}"),
                "node-1",
            );
            r.ts_ms = now_ms - 1000;
            batch.push(r);
        }
        db.insert_batch(&batch).await.unwrap();
        let _ = db.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)", ()).await;
        let size_before = fs::metadata(&db_path).unwrap().len();
        assert!(size_before > 200_000, "expected populated db >200 KiB, got {size_before}");

        // Cap pass 1 to 2 batches of 50 rows -> deletes 100 rows and signals has_more = true.
        let cfg = LogRetentionConfig {
            batch_size: 50,
            max_batches_per_pass: 2,
            vacuum_pages_per_pass: 4096,
            ..Default::default()
        };
        let pass1 = db.enforce_retention(&dir, &cfg, now_ms).await.unwrap();
        assert_eq!(pass1.deleted_info_debug_rows, 100);
        assert_eq!(pass1.batches_run, 2);
        assert!(pass1.has_more);

        // Drain remaining expired rows across subsequent bounded passes.
        let mut total_deleted = pass1.deleted_info_debug_rows;
        let mut total_reclaimed = pass1.pages_reclaimed;
        for _ in 0..10 {
            let p = db.enforce_retention(&dir, &cfg, now_ms).await.unwrap();
            total_deleted += p.deleted_total_rows;
            total_reclaimed += p.pages_reclaimed;
            if !p.has_more {
                break;
            }
        }
        assert_eq!(total_deleted, 260);
        assert!(total_reclaimed > 0, "incremental vacuum must reclaim pages");
        let size_after = fs::metadata(&db_path).unwrap().len();
        assert!(
            size_after < size_before,
            "logs.db must shrink after incremental vacuum ({size_before} -> {size_after})"
        );

        let remaining = db
            .query(&LogQuery {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(remaining.len(), 10);
        assert!(remaining.iter().all(|r| r.event == "gateway.http.fresh"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn config_from_env_and_normalization() {
        let mut vars = std::collections::HashMap::new();
        vars.insert("NEXUS_LOG_RETENTION_DAYS", "10");
        vars.insert("NEXUS_LOG_WARN_ERROR_RETENTION_DAYS", "5"); // clamped up to >= 10
        vars.insert("NEXUS_LOG_RETENTION_INTERVAL_SECS", "120");
        vars.insert("NEXUS_LOG_RETENTION_BATCH_SIZE", "500");
        vars.insert("NEXUS_LOG_RETENTION_MAX_BATCHES", "12");
        vars.insert("NEXUS_LOG_VACUUM_PAGES", "1024");
        vars.insert("NEXUS_LOG_RETENTION_ARCHIVE_WARN_ERROR", "false");

        let cfg = LogRetentionConfig::from_env_lookup(|k| vars.get(k).map(|v| (*v).to_string()));
        assert!(cfg.enabled);
        assert_eq!(cfg.retention_days, 10);
        assert_eq!(cfg.warn_error_retention_days, 10);
        assert_eq!(cfg.interval_secs, 120);
        assert_eq!(cfg.batch_size, 500);
        assert_eq!(cfg.max_batches_per_pass, 12);
        assert_eq!(cfg.vacuum_pages_per_pass, 1024);
        assert!(!cfg.archive_warn_error);

        vars.insert("NEXUS_LOG_RETENTION_ENABLED", "0");
        let disabled =
            LogRetentionConfig::from_env_lookup(|k| vars.get(k).map(|v| (*v).to_string()));
        assert!(!disabled.enabled);
    }

    #[tokio::test]
    async fn background_writer_runs_retention_off_hot_path_and_logs_run() {
        let dir = std::env::temp_dir().join(format!(
            "nexus-logsdb-t1901-bg-{}",
            nexus_common::new_trace_id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("logs.db");

        // Seed an expired 5-day-old info record + a 10-day-old warn record before starting writer.
        let seed_db = LogsDb::open(&db_path).await.unwrap();
        let cur = now();
        let mut old_info = StructuredLogRecord::new(
            LogLevel::Info,
            "daemon",
            "seed.old.info",
            "old info",
            "node-1",
        );
        old_info.ts_ms = cur - 5 * 86_400_000;
        let mut kept_warn = StructuredLogRecord::new(
            LogLevel::Warn,
            "daemon",
            "seed.kept.warn",
            "kept warn",
            "node-1",
        );
        kept_warn.ts_ms = cur - 10 * 86_400_000;
        seed_db.insert_batch(&[old_info, kept_warn]).await.unwrap();
        drop(seed_db);

        let cfg = LogRetentionConfig {
            initial_delay_secs: 0,
            interval_secs: 60,
            ..Default::default()
        };
        let handle = spawn_logs_db_writer_with_config(dir.clone(), "daemon", "node-1", cfg);
        handle.flush(Duration::from_secs(2));

        // Poll up to 3s for background retention thread to prune and emit `log.retention.run`.
        let reader = LogsDb::open(&db_path).await.unwrap();
        let mut saw_log = false;
        for _ in 0..30 {
            let runs = reader
                .query(&LogQuery {
                    events: vec!["log.retention.run".into()],
                    limit: 10,
                    ..Default::default()
                })
                .await
                .unwrap();
            if !runs.is_empty() {
                let data = runs[0].data.as_ref().expect("log.retention.run data");
                assert_eq!(data["deleted_info_debug_rows"], 1);
                assert_eq!(data["deleted_warn_error_rows"], 0);
                assert_eq!(data["retention_days"], 3);
                assert_eq!(data["warn_error_retention_days"], 30);
                saw_log = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(saw_log, "background writer must emit log.retention.run");

        let remaining: Vec<String> = reader
            .query(&LogQuery {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.event)
            .collect();
        assert!(remaining.contains(&"seed.kept.warn".to_string()));
        assert!(remaining.contains(&"log.retention.run".to_string()));
        assert!(!remaining.contains(&"seed.old.info".to_string()));

        drop(handle);
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn auto_vacuum_none_migration_and_large_db_warning() {
        let dir = std::env::temp_dir().join(format!(
            "nexus-logsdb-t1901-av0-{}",
            nexus_common::new_trace_id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("logs.db");

        // Create a legacy logs.db with auto_vacuum = NONE (0) BEFORE opening with LogsDb::open.
        {
            let raw_db = Builder::new_local(&db_path).build().await.unwrap();
            let conn = raw_db.connect().unwrap();
            let _ = conn.execute("PRAGMA auto_vacuum = NONE", ()).await;
            conn.execute("CREATE TABLE legacy_marker (id INTEGER PRIMARY KEY)", ())
                .await
                .unwrap();
            conn.execute("INSERT INTO legacy_marker (id) VALUES (1)", ())
                .await
                .unwrap();
        }

        let db = LogsDb::open(&db_path).await.unwrap();
        assert_eq!(
            db.query_single_i64("PRAGMA auto_vacuum").await,
            0,
            "existing non-empty DB must stay auto_vacuum=0 after LogsDb::open"
        );

        let now_ms = 1_797_660_000_000i64;
        let payload = "y".repeat(4096);
        let mut seed = Vec::new();
        for i in 0..80 {
            let mut r = StructuredLogRecord::new(
                LogLevel::Info,
                "gateway",
                "legacy.old.info",
                format!("legacy row {i}: {payload}"),
                "node-1",
            );
            r.ts_ms = now_ms - 5 * 86_400_000;
            seed.push(r);
        }
        db.insert_batch(&seed).await.unwrap();

        // 1. When DB exceeds auto_vacuum_migrate_max_bytes, emit a clear warning & remediation
        //    without running a blocking full VACUUM.
        let warn_cfg = LogRetentionConfig {
            auto_vacuum_migrate_max_bytes: 1,
            batch_size: 50,
            max_batches_per_pass: 1,
            ..Default::default()
        };
        let warn_stats = db.enforce_retention(&dir, &warn_cfg, now_ms).await.unwrap();
        assert_eq!(warn_stats.auto_vacuum_mode, "none");
        assert!(!warn_stats.auto_vacuum_migrated);
        let warning = warn_stats
            .auto_vacuum_warning
            .as_deref()
            .expect("must warn when legacy auto_vacuum=0 DB exceeds migrate limit");
        assert!(warning.contains("PRAGMA auto_vacuum=INCREMENTAL; VACUUM;"));
        let warn_rec = retention_log_record("daemon", "node-1", &warn_stats);
        assert_eq!(warn_rec.level, LogLevel::Warn);

        // 2. When DB fits within auto_vacuum_migrate_max_bytes, migrate once to INCREMENTAL and reclaim.
        let migrate_cfg = LogRetentionConfig {
            auto_vacuum_migrate_max_bytes: 64 * 1024 * 1024,
            ..Default::default()
        };
        let migrated = db
            .enforce_retention(&dir, &migrate_cfg, now_ms)
            .await
            .unwrap();
        assert_eq!(migrated.auto_vacuum_mode, "incremental");
        assert!(migrated.auto_vacuum_migrated);
        assert!(migrated.auto_vacuum_warning.is_none());
        assert_eq!(db.query_single_i64("PRAGMA auto_vacuum").await, 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn retention_lock_prevents_overlap_and_journal_prevents_double_archive() {
        let dir = std::env::temp_dir().join(format!(
            "nexus-logsdb-t1901-lock-{}",
            nexus_common::new_trace_id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let db = LogsDb::open(&dir.join("logs.db")).await.unwrap();

        let now_ms = 1_797_660_000_000i64;
        let old_ts = now_ms - 45 * 86_400_000;
        let mut w1 = StructuredLogRecord::new(
            LogLevel::Warn,
            "daemon",
            "crash.dup.test",
            "first expired warn",
            "node-1",
        );
        w1.ts_ms = old_ts;
        let mut w2 = StructuredLogRecord::new(
            LogLevel::Error,
            "daemon",
            "crash.dup.test",
            "second expired error",
            "node-1",
        );
        w2.ts_ms = old_ts + 1000;
        db.insert_batch(&[w1, w2]).await.unwrap();

        // 1. Cross-process flock prevents overlapping enforce_retention and archive_older_than.
        {
            let _held = RetentionFileLock::try_acquire(&dir).unwrap();
            let err_ret = db
                .enforce_retention(&dir, &LogRetentionConfig::default(), now_ms)
                .await
                .unwrap_err();
            assert!(err_ret.contains("already running"), "got: {err_ret}");
            let err_arch = db.archive_older_than(&dir, 30, now_ms).await.unwrap_err();
            assert!(err_arch.contains("already running"), "got: {err_arch}");
        }

        // 2. Simulate crash AFTER writing archive lines to YYYY-MM.jsonl and BEFORE SQLite DELETE:
        //    journal records pre-append offset 0 while rows remain in logs.db.
        let seeded = db
            .query(&LogQuery {
                limit: 10,
                ascending: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(seeded.len(), 2);
        let bucket = archive_month_bucket(old_ts);
        let archive_dir = dir.join("archive");
        fs::create_dir_all(&archive_dir).unwrap();
        let mut offsets = BTreeMap::new();
        offsets.insert(bucket.clone(), 0u64);
        write_archive_journal(&archive_dir, &offsets).unwrap();
        let archive_file = archive_dir.join(format!("{bucket}.jsonl"));
        {
            let mut f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&archive_file)
                .unwrap();
            for rec in &seeded {
                writeln!(f, "{}", serde_json::to_string(rec).unwrap()).unwrap();
            }
        }

        // Retry pass must delete both rows from logs.db WITHOUT duplicating them in YYYY-MM.jsonl.
        let stats = db
            .enforce_retention(&dir, &LogRetentionConfig::default(), now_ms)
            .await
            .unwrap();
        assert_eq!(stats.deleted_warn_error_rows, 2);
        assert_eq!(
            stats.archived_rows, 0,
            "already-journaled rows must not be appended a second time"
        );
        let lines: Vec<String> = fs::read_to_string(&archive_file)
            .unwrap()
            .lines()
            .map(String::from)
            .collect();
        assert_eq!(lines.len(), 2, "archive must contain exactly 2 unique lines");
        assert!(
            !archive_dir.join(ARCHIVE_JOURNAL_FILE).exists(),
            "archive journal must be cleared after successful delete"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn noop_pass_and_failures_logged_off_writer_thread() {
        // 1. Zero-change no-op pass logs `log.retention.run` with outcome=ok and deleted=0.
        let dir = std::env::temp_dir().join(format!(
            "nexus-logsdb-t1901-noop-{}",
            nexus_common::new_trace_id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("logs.db");

        let cfg = LogRetentionConfig {
            initial_delay_secs: 0,
            interval_secs: 60,
            ..Default::default()
        };
        let handle = spawn_logs_db_writer_with_config(dir.clone(), "daemon", "node-1", cfg.clone());
        handle.flush(Duration::from_secs(2));

        let reader = LogsDb::open(&db_path).await.unwrap();
        let mut saw_noop = false;
        for _ in 0..30 {
            let runs = reader
                .query(&LogQuery {
                    events: vec!["log.retention.run".into()],
                    limit: 10,
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(run) = runs.first() {
                assert_eq!(run.outcome, Some(LogOutcome::Ok));
                assert_eq!(run.data.as_ref().unwrap()["deleted_total_rows"], 0);
                saw_noop = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(saw_noop, "0-row no-op retention pass must still emit log.retention.run");
        drop(handle);
        let _ = fs::remove_dir_all(&dir);

        // 2. Open failure on retention thread logs failure `log.retention.run` to emergency spool.
        let fail_dir = std::env::temp_dir().join(format!(
            "nexus-logsdb-t1901-openfail-{}",
            nexus_common::new_trace_id()
        ));
        fs::create_dir_all(fail_dir.join("logs.db")).unwrap(); // directory blocks SQLite open
        let fail_handle =
            spawn_logs_db_writer_with_config(fail_dir.clone(), "daemon", "node-1", cfg);
        let spool_path = fail_dir.join("spool-daemon.jsonl");
        let mut saw_spooled_fail = false;
        for _ in 0..30 {
            if let Ok(content) = fs::read_to_string(&spool_path) {
                if content.contains("\"log.retention.run\"") && content.contains("\"fail\"") {
                    saw_spooled_fail = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            saw_spooled_fail,
            "retention open failure must log log.retention.run with outcome=fail to spool"
        );
        drop(fail_handle);
        let _ = fs::remove_dir_all(&fail_dir);
    }
}
