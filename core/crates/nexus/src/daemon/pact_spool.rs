//! Durable SQLite way-station spool for daemon-owned PACT recording.
//!
//! This database (`$NEXUS_HOME/pact-spool.db`) is strictly a transient write-ahead way station
//! between live agent output and `nexus-pact-recorder hook-runner`:
//! - Stores finished pieces only (never token deltas), keyed by `(agent_id, spool_seq)` for
//!   strict per-agent ordering across session rotations.
//! - Supports two piece sources from the start: `"seen"` (proxy raw stream, with `exchange_id`
//!   and `step_number`) and `"reported"` (agent hooks / native stream). A turn has one writer. Only the atomic
//!   recovery transaction may append a reported suffix and close the turn to proxy writes.
//! - Persists each immutable batch (`binding`, exact ordered `invocation_id`s, stamped payload,
//!   and `checkpoint`) BEFORE sending to `hook-runner`. On lost ACK or crash, retries that exact
//!   identical batch (matching `multi_batch_identity` deduplication) rather than splitting to
//!   single-event fallback or regrouping with newer pieces.
//! - Deletes rows immediately upon verified ACK and shrinks the file via
//!   `PRAGMA auto_vacuum = INCREMENTAL`, `PRAGMA incremental_vacuum`, and
//!   `PRAGMA wal_checkpoint(TRUNCATE)`.
//! - Never read by Lens or `session.history`.
//! - Separates the logical spool byte cap (256 MiB) from real disk-full (`ENOSPC` / `SQLITE_FULL`)
//!   failures so active PACT turns stay durably incomplete while only new turns fall back to plain
//!   SQLite history with one visible notice.

pub(crate) mod recovery;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use libsql::{params, Builder, Connection, Database, TransactionBehavior};
use nexus_contracts::AgentUpdateKind;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex as AsyncMutex;

use crate::daemon::core_events::TurnRecordedReceipt;
use crate::daemon::gateway_agent_hook::AgentHookBinding;
use crate::daemon::pact_recorder::RecorderBatchEvent;

pub const DEFAULT_SPOOL_CAP_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_SINGLE_SPOOL_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_TRACKED_SPOOL_OPEN_TURNS: usize = 1_024;
const VACUUM_PAGES_PER_PASS: usize = 1024;
const RECLAIM_THRESHOLD_BYTES: u64 = 256 * 1024;
const MAX_SEALED_TURN_SOURCES: i64 = 4096;

/// Provenance of a piece entering the PACT recorder feeder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecorderPieceSource {
    /// Observed directly from model proxy traffic (`raw_stream.rs`, carrying exchange ID and step).
    Seen,
    /// Reported by agent hooks, native transcripts, or ACP live streams (fallback without proxy).
    Reported,
}

impl RecorderPieceSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Seen => "seen",
            Self::Reported => "reported",
        }
    }

    pub fn from_db_str(raw: &str) -> Result<Self, SpoolEnqueueError> {
        match raw {
            "seen" => Ok(Self::Seen),
            "reported" => Ok(Self::Reported),
            other => Err(SpoolEnqueueError::StoreError(format!(
                "invalid recording piece source in spool: {other}"
            ))),
        }
    }
}

/// Result of attempting to enqueue a finished piece into the durable way-station spool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpoolEnqueueOutcome {
    Enqueued { spool_seq: u64 },
    DuplicateSourceRejected { existing_source: RecorderPieceSource },
    DuplicatePieceRejected,
}

/// Distinct failure modes when persisting a finished piece into the way-station spool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpoolEnqueueError {
    FrameTooLarge { bytes: usize },
    LogicalCapExceeded { current_bytes: u64, cap_bytes: u64 },
    DiskFull(String),
    StoreError(String),
}

impl std::fmt::Display for SpoolEnqueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FrameTooLarge { bytes } => {
                write!(f, "event size {bytes} exceeds maximum recorder frame limit")
            }
            Self::LogicalCapExceeded {
                current_bytes,
                cap_bytes,
            } => write!(
                f,
                "PACT way-station spool reached logical cap ({current_bytes}/{cap_bytes} bytes)"
            ),
            Self::DiskFull(msg) => write!(f, "PACT way-station spool disk full: {msg}"),
            Self::StoreError(msg) => write!(f, "PACT way-station spool store error: {msg}"),
        }
    }
}

impl std::error::Error for SpoolEnqueueError {}

/// One finished piece ready to enter the durable way-station spool.
#[derive(Debug, Clone)]
pub struct SpoolPieceInput {
    pub source: RecorderPieceSource,
    pub exchange_id: Option<String>,
    pub step_number: Option<u64>,
    pub invocation_id: String,
    pub binding: AgentHookBinding,
    pub helper_id: Option<String>,
    pub turn_id: Option<String>,
    pub client_message_id: Option<String>,
    pub piece_seq: Option<u64>,
    pub piece_count: Option<u64>,
    pub late_after_end: bool,
    pub kind: AgentUpdateKind,
    pub data: Value,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedTurnPieceMeta {
    pub source: RecorderPieceSource,
    pub exchange_id: Option<String>,
    pub step_number: Option<u64>,
    pub agent_id: String,
    pub session_id: String,
    pub helper_id: Option<String>,
    pub turn_id: Option<String>,
    pub client_message_id: Option<String>,
    pub piece_seq: Option<u64>,
    pub piece_count: Option<u64>,
    pub late_after_end: bool,
    #[serde(default)]
    pub explicit_incomplete: bool,
    pub kind: AgentUpdateKind,
}

/// Immutable batch persisted in `pact_spool_pending_batches` before first send.
///
/// Retrying this exact struct after a lost ACK or daemon restart preserves the exact `binding`,
/// ordered `invocation_id`s, stamped payload, and `checkpoint` required by `multi_batch_identity`.
#[derive(Debug, Clone)]
pub struct PersistedPendingBatch {
    pub agent_id: String,
    pub request_id: String,
    pub checkpoint: String,
    pub binding: AgentHookBinding,
    pub invocation_ids: Vec<String>,
    pub events: Vec<RecorderBatchEvent>,
    pub turn_meta: Vec<PersistedTurnPieceMeta>,
    pub approx_bytes: u64,
}

/// Verified complete turn ready to clear `chat_turn_owners.incomplete = 0` in `identity.db`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedTurnOutboxEntry {
    pub session_id: String,
    pub helper_id: String,
    pub turn_id: String,
    pub finished_at: i64,
}

/// Outcome returned after a verified `BatchWriteAck` commits to `pact-spool.db`.
#[derive(Debug, Clone)]
pub struct SpoolAckOutcome {
    pub receipts: Vec<TurnRecordedReceipt>,
    pub completed_turns: Vec<CompletedTurnOutboxEntry>,
    pub remaining_bytes: u64,
    pub vacuumed: bool,
}

/// Snapshot of way-station spool size and health.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolStats {
    pub pending_pieces: u64,
    pub pending_batches: u64,
    pub total_bytes: u64,
    pub cap_bytes: u64,
    pub disk_full_degraded: bool,
}

fn is_disk_full_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("database or disk is full")
        || lower.contains("sqlite_full")
        || lower.contains("no space left")
        || lower.contains("enospc")
        || lower.contains("disk i/o error")
        || lower.contains("sqlite_ioerr")
}

/// Dedicated private SQLite way-station spool (`$NEXUS_HOME/pact-spool.db`).
#[derive(Clone)]
pub struct PactWaystationSpool {
    path: PathBuf,
    _db: Arc<Database>,
    conn: Arc<AsyncMutex<Connection>>,
    cap_bytes: u64,
    tracked_bytes: Arc<AtomicU64>,
    open_turns: Arc<AtomicUsize>,
    cap_degraded: Arc<AtomicBool>,
    disk_full_degraded: Arc<AtomicBool>,
    fallback_notice_emitted: Arc<AtomicBool>,
    inject_enospc: Arc<AtomicBool>,
    checkpoint_seq: Arc<AtomicU64>,
    settled: tokio::sync::broadcast::Sender<(String, String, String)>,
}

impl PactWaystationSpool {
    pub async fn open(path: &Path) -> Result<Self, SpoolEnqueueError> {
        Self::open_with_cap(path, DEFAULT_SPOOL_CAP_BYTES).await
    }

    pub async fn open_with_cap(path: &Path, cap_bytes: u64) -> Result<Self, SpoolEnqueueError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| SpoolEnqueueError::StoreError(format!("mkdir spool parent: {e}")))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
        let db = Builder::new_local(path)
            .build()
            .await
            .map_err(|e| classify_libsql_err("open pact-spool.db", e))?;
        let conn = db
            .connect()
            .map_err(|e| classify_libsql_err("connect pact-spool.db", e))?;

        // SQLite stores user_version in its file header. Only an installation
        // that never had recovery data can initialize this format from zero.
        let version = conn.query("PRAGMA user_version", ()).await
            .map_err(|e| classify_libsql_err("read spool version", e))?
            .next().await.map_err(|e| classify_libsql_err("read spool version", e))?
            .and_then(|r| r.get::<i64>(0).ok());
        let fresh = if version == Some(0) {
            conn.query("SELECT 1 FROM sqlite_master WHERE name='pact_spool_proxy_prefix'", ())
                .await.map_err(|e| classify_libsql_err("inspect spool schema", e))?
                .next().await.map_err(|e| classify_libsql_err("inspect spool schema", e))?
                .is_none()
        } else {
            false
        };
        if version != Some(1) && !fresh {
            tracing::error!(path = %path.display(), ?version,
                "Unknown or missing proxy prefix version. Spool left untouched");
            return Err(SpoolEnqueueError::StoreError(
                "unknown or missing proxy prefix version".into()
            ));
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }

        for pragma in [
            "PRAGMA auto_vacuum = INCREMENTAL",
            "PRAGMA journal_mode = WAL",
            "PRAGMA synchronous = FULL",
            "PRAGMA busy_timeout = 5000",
            "PRAGMA temp_store = MEMORY",
        ] {
            let mut rows = conn
                .query(pragma, ())
                .await
                .map_err(|e| classify_libsql_err(pragma, e))?;
            while rows
                .next()
                .await
                .map_err(|e| classify_libsql_err(pragma, e))?
                .is_some()
            {}
        }

        if fresh {
            conn.execute_batch("PRAGMA user_version = 1;").await
                .map_err(|e| classify_libsql_err("initialize spool version", e))?;
        }
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS pact_spool_pieces (
                spool_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL DEFAULT 'reported' CHECK(source IN ('seen','reported')),
                exchange_id TEXT,
                step_number INTEGER,
                agent_id TEXT NOT NULL,
                runtime_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                helper_id TEXT NOT NULL,
                turn_id TEXT,
                client_message_id TEXT,
                piece_seq INTEGER,
                piece_count INTEGER,
                late_after_end INTEGER NOT NULL DEFAULT 0,
                explicit_incomplete INTEGER NOT NULL DEFAULT 0,
                invocation_id TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL,
                data_json TEXT NOT NULL,
                approx_bytes INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_pact_spool_agent_seq
                ON pact_spool_pieces(agent_id, spool_seq);
            CREATE INDEX IF NOT EXISTS idx_pact_spool_turn
                ON pact_spool_pieces(session_id, helper_id, turn_id);

            CREATE TABLE IF NOT EXISTS pact_spool_turn_source (
                session_id TEXT NOT NULL,
                helper_id TEXT NOT NULL,
                turn_id TEXT NOT NULL,
                source TEXT NOT NULL CHECK(source IN ('seen','reported')),
                exchange_id TEXT,
                sealed INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY(session_id, helper_id, turn_id)
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS idx_pact_spool_turn_source_sealed
                ON pact_spool_turn_source(sealed, updated_at);

            CREATE TABLE IF NOT EXISTS pact_spool_seen_pieces (
                session_id TEXT NOT NULL,
                helper_id TEXT NOT NULL,
                turn_id TEXT NOT NULL,
                piece_seq INTEGER NOT NULL,
                PRIMARY KEY(session_id, helper_id, turn_id, piece_seq)
            ) WITHOUT ROWID;

            CREATE TABLE IF NOT EXISTS pact_spool_proxy_prefix (
                session_id TEXT NOT NULL, helper_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                piece_seq INTEGER NOT NULL, identity TEXT NOT NULL,
                PRIMARY KEY(session_id, helper_id, turn_id, piece_seq)
            ) WITHOUT ROWID;
            CREATE TRIGGER IF NOT EXISTS forget_proxy_prefix AFTER DELETE ON pact_spool_seen_pieces
            BEGIN
                DELETE FROM pact_spool_proxy_prefix WHERE session_id=OLD.session_id
                    AND helper_id=OLD.helper_id AND turn_id=OLD.turn_id AND piece_seq=OLD.piece_seq;
            END;

            -- Survives piece ACK until the identity store has committed the prompt link.
            CREATE TABLE IF NOT EXISTS pact_spool_pending_inputs (
                session_id TEXT NOT NULL, helper_id TEXT NOT NULL,
                client TEXT NOT NULL, turn_id TEXT NOT NULL, piece_seq INTEGER,
                PRIMARY KEY(session_id, helper_id, client)
            ) WITHOUT ROWID;

            CREATE TABLE IF NOT EXISTS pact_spool_pending_batches (
                agent_id TEXT PRIMARY KEY,
                request_id TEXT NOT NULL,
                checkpoint TEXT NOT NULL,
                runtime_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                invocation_ids_json TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                turn_meta_json TEXT NOT NULL,
                approx_bytes INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS pact_spool_turn_coverage (
                session_id TEXT NOT NULL,
                helper_id TEXT NOT NULL,
                turn_id TEXT NOT NULL,
                piece_seq INTEGER NOT NULL,
                PRIMARY KEY(session_id, helper_id, turn_id, piece_seq)
            ) WITHOUT ROWID;

            CREATE TABLE IF NOT EXISTS pact_spool_turn_flags (
                session_id TEXT NOT NULL,
                helper_id TEXT NOT NULL,
                turn_id TEXT NOT NULL,
                dropped INTEGER NOT NULL DEFAULT 0,
                drop_reason TEXT,
                updated_at INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(session_id, helper_id, turn_id)
            ) WITHOUT ROWID;

            CREATE TABLE IF NOT EXISTS pact_spool_completed_turns (
                session_id TEXT NOT NULL,
                helper_id TEXT NOT NULL,
                turn_id TEXT NOT NULL,
                finished_at INTEGER NOT NULL,
                PRIMARY KEY(session_id, helper_id, turn_id)
            ) WITHOUT ROWID;

            CREATE TABLE IF NOT EXISTS pact_spool_health (
                id INTEGER PRIMARY KEY,
                probed_at INTEGER NOT NULL
            ) WITHOUT ROWID;
            "#,
        )
        .await
        .map_err(|e| classify_libsql_err("init pact-spool schema", e))?;

        ensure_spool_pieces_explicit_incomplete_column(&conn).await?;

        let initial_bytes = query_total_bytes(&conn).await?;
        let initial_open_turns = query_open_turn_count(&conn).await?;
        let max_seq = query_max_spool_seq(&conn).await?;

        Ok(Self {
            path: path.to_path_buf(),
            _db: Arc::new(db),
            conn: Arc::new(AsyncMutex::new(conn)),
            cap_bytes: cap_bytes.max(1024),
            tracked_bytes: Arc::new(AtomicU64::new(initial_bytes)),
            open_turns: Arc::new(AtomicUsize::new(initial_open_turns)),
            cap_degraded: Arc::new(AtomicBool::new(initial_bytes >= cap_bytes.max(1024))),
            disk_full_degraded: Arc::new(AtomicBool::new(false)),
            fallback_notice_emitted: Arc::new(AtomicBool::new(false)),
            inject_enospc: Arc::new(AtomicBool::new(false)),
            checkpoint_seq: Arc::new(AtomicU64::new(max_seq)),
            settled: tokio::sync::broadcast::channel(256).0,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn cap_bytes(&self) -> u64 {
        self.cap_bytes
    }

    pub fn tracked_bytes(&self) -> u64 {
        self.tracked_bytes.load(Ordering::Acquire)
    }

    pub fn open_turn_count(&self) -> usize {
        self.open_turns.load(Ordering::Acquire)
    }

    pub fn is_disk_full_degraded(&self) -> bool {
        self.disk_full_degraded.load(Ordering::Acquire)
    }

    /// True when the way-station spool has room and no active cap or disk-full degradation, so a
    /// brand new turn (`pieceSeq == 1`) may claim `owner = 'pact'`.
    pub fn accepts_new_turns(&self) -> bool {
        !self.disk_full_degraded.load(Ordering::Acquire)
            && !self.cap_degraded.load(Ordering::Acquire)
            && self.tracked_bytes.load(Ordering::Acquire) < self.cap_bytes
    }

    /// Emit at most one visible fallback notice per degraded episode (cap or `ENOSPC`), resetting
    /// only after backlog drains below 75% of cap and disk writes recover.
    pub fn take_fallback_notice_if_needed(&self) -> bool {
        if self.accepts_new_turns() {
            return false;
        }
        !self.fallback_notice_emitted.swap(true, Ordering::AcqRel)
    }

    /// Deterministic test fault hook to simulate OS `ENOSPC` / `SQLITE_FULL` independently of the
    /// logical 256 MiB cap. Clearing the fault does NOT directly clear `disk_full_degraded`: an
    /// independent background write probe ([`Self::probe_disk_recovery`]) must succeed first.
    pub fn set_simulated_enospc(&self, active: bool) {
        self.inject_enospc.store(active, Ordering::Release);
    }

    fn map_write_err(&self, ctx: &str, err: libsql::Error) -> SpoolEnqueueError {
        let mapped = classify_libsql_err(ctx, err);
        if matches!(mapped, SpoolEnqueueError::DiskFull(_)) {
            self.disk_full_degraded.store(true, Ordering::Release);
        }
        mapped
    }

    /// Independent disk-write recovery probe run at idle when `disk_full_degraded` is active.
    /// Commits a tiny durable write-and-delete probe in `pact-spool.db`; clears degradation only
    /// when a real SQLite transaction succeeds again.
    pub async fn probe_disk_recovery(&self) -> bool {
        if !self.disk_full_degraded.load(Ordering::Acquire) {
            return true;
        }
        if self.inject_enospc.load(Ordering::Acquire) {
            return false;
        }
        let conn = self.conn.lock().await;
        let Ok(tx) = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
        else {
            return false;
        };
        let now_ms = nexus_common::now();
        if tx
            .execute(
                "INSERT OR REPLACE INTO pact_spool_health(id, probed_at) VALUES(1, ?1)",
                params![now_ms],
            )
            .await
            .is_err()
        {
            let _ = tx.rollback().await;
            return false;
        }
        if tx
            .execute("DELETE FROM pact_spool_health WHERE id = 1", ())
            .await
            .is_err()
        {
            let _ = tx.rollback().await;
            return false;
        }
        if tx.commit().await.is_err() {
            return false;
        }
        self.disk_full_degraded.store(false, Ordering::Release);
        if !self.cap_degraded.load(Ordering::Acquire)
            && self.tracked_bytes.load(Ordering::Acquire) < (self.cap_bytes * 3 / 4)
        {
            self.fallback_notice_emitted.store(false, Ordering::Release);
        }
        true
    }

    async fn insert_piece(
        tx: &libsql::Transaction,
        piece: SpoolPieceInput,
        kind_str: String,
        data_json: String,
        approx_bytes: usize,
    ) -> Result<u64, libsql::Error> {
        let helper = piece.helper_id.as_deref().unwrap_or("");
        let explicit_incomplete = has_explicit_incomplete_flag(&piece.data);
        tx
            .execute(
                "INSERT INTO pact_spool_pieces (
                    source, exchange_id, step_number,
                    agent_id, runtime_id, session_id, helper_id, turn_id, client_message_id,
                    piece_seq, piece_count, late_after_end, explicit_incomplete, invocation_id,
                    kind, data_json, approx_bytes, created_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
                params![
                    piece.source.as_str(),
                    piece.exchange_id,
                    piece.step_number.map(|v| v as i64),
                    piece.binding.agent_id,
                    piece.binding.runtime_id,
                    piece.binding.session_id,
                    helper,
                    piece.turn_id,
                    piece.client_message_id,
                    piece.piece_seq.map(|v| v as i64),
                    piece.piece_count.map(|v| v as i64),
                    if piece.late_after_end { 1i64 } else { 0i64 },
                    if explicit_incomplete { 1i64 } else { 0i64 },
                    piece.invocation_id,
                    kind_str,
                    data_json,
                    approx_bytes as i64,
                    piece.created_at,
                ],
            )
            .await
    }

    pub(crate) async fn pending_input(&self, session: &str, helper: &str, client: &str)
        -> Result<Option<(String, Option<u64>)>, SpoolEnqueueError>
    {
        let conn = self.conn.lock().await;
        let mut rows = conn.query(
            "SELECT turn_id,piece_seq FROM pact_spool_pending_inputs WHERE session_id=? AND helper_id=? AND client=?",
            params![session,helper,client],
        ).await.map_err(|e| classify_libsql_err("read pending input", e))?;
        let Some(row) = rows.next().await.map_err(|e| classify_libsql_err("read pending input", e))? else {
            return Ok(None);
        };
        let owner = row.get::<String>(0).map_err(|e| classify_libsql_err("read pending owner", e))?;
        let seq = row.get::<Option<i64>>(1).map_err(|e| classify_libsql_err("read pending sequence", e))?;
        Ok(Some((owner, seq.map(|n| n as u64))))
    }

    pub(crate) async fn settle_input(&self, session: &str, helper: &str, client: &str, turn: &str)
        -> Result<(), SpoolEnqueueError>
    {
        self.conn.lock().await.execute(
            "DELETE FROM pact_spool_pending_inputs WHERE session_id=? AND helper_id=? AND client=? AND turn_id=?",
            params![session, helper, client, turn],
        ).await.map_err(|e| classify_libsql_err("settle pending input", e))?;
        Ok(())
    }

    /// Persist one finished piece into `pact_spool_pieces`.
    ///
    /// Atomically enforces:
    /// - Single owning source per `(session_id, helper_id, turn_id)` (`"seen"` vs `"reported"`):
    ///   never switches source mid-turn and never writes the same turn from both sources.
    /// - Exact per-piece deduplication on `(session_id, helper_id, turn_id, piece_seq)` so a piece
    ///   is never written twice.
    /// - Maximum single-frame byte limit and logical spool cap (256 MiB), distinguishing
    ///   `LogicalCapExceeded` from actual `DiskFull` (`ENOSPC` / `SQLITE_FULL`).
    pub async fn enqueue(
        &self,
        piece: SpoolPieceInput,
    ) -> Result<SpoolEnqueueOutcome, SpoolEnqueueError> {
        self.enqueue_with_link(piece, false).await
    }

    pub(crate) async fn enqueue_with_link(
        &self,
        mut piece: SpoolPieceInput,
        pending_link: bool,
    ) -> Result<SpoolEnqueueOutcome, SpoolEnqueueError> {
        if let Some(obj) = piece.data.as_object_mut() {
            obj.entry("recordingSource".to_string())
                .or_insert_with(|| Value::String(piece.source.as_str().to_string()));
            if let Some(ref exchange_id) = piece.exchange_id {
                obj.entry("exchangeId".to_string())
                    .or_insert_with(|| Value::String(exchange_id.clone()));
            }
            if let Some(step_number) = piece.step_number {
                obj.entry("stepNumber".to_string())
                    .or_insert_with(|| Value::from(step_number));
            }
        }

        let data_json = serde_json::to_string(&piece.data)
            .map_err(|e| SpoolEnqueueError::StoreError(format!("serialize piece data: {e}")))?;
        let approx_bytes = data_json.len().saturating_add(512);
        if approx_bytes >= MAX_SINGLE_SPOOL_FRAME_BYTES {
            return Err(SpoolEnqueueError::FrameTooLarge {
                bytes: approx_bytes,
            });
        }
        if self.inject_enospc.load(Ordering::Acquire) {
            self.disk_full_degraded.store(true, Ordering::Release);
            return Err(SpoolEnqueueError::DiskFull(
                "simulated ENOSPC / SQLITE_FULL".into(),
            ));
        }
        let kind_str = serde_json::to_value(piece.kind)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string))
            .ok_or_else(|| SpoolEnqueueError::StoreError("invalid AgentUpdateKind".into()))?;

        let conn = self.conn.lock().await;
        let current = self.tracked_bytes.load(Ordering::Acquire);
        let next_bytes = current.saturating_add(approx_bytes as u64);
        if next_bytes > self.cap_bytes {
            self.cap_degraded.store(true, Ordering::Release);
            return Err(SpoolEnqueueError::LogicalCapExceeded {
                current_bytes: current,
                cap_bytes: self.cap_bytes,
            });
        }

        let explicit_incomplete = has_explicit_incomplete_flag(&piece.data);
        let helper = piece.helper_id.as_deref().unwrap_or("");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|e| self.map_write_err("begin spool enqueue", e))?;

        // A native-only input scoped to a proxy owner is not a numbered
        // piece. Do not claim or replace the source of the adapter's stream.
        let supplement = pending_link && piece.kind == AgentUpdateKind::UserInput
            && piece.source == RecorderPieceSource::Reported && piece.piece_seq.is_none()
            && piece.data["scopedAfterEnd"] == true
            && piece.turn_id.as_deref().is_some_and(|id| id.starts_with("seen-turn-"));
        if let Some(turn_id) = piece.turn_id.as_deref().filter(|_| !supplement) {
            let mut src_rows = tx
                .query(
                    "SELECT source, sealed FROM pact_spool_turn_source
                     WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                    params![piece.binding.session_id.as_str(), helper, turn_id],
                )
                .await
                .map_err(|e| self.map_write_err("query turn source", e))?;
            if let Some(row) = src_rows
                .next()
                .await
                .map_err(|e| self.map_write_err("read turn source", e))?
            {
                let existing_raw: String = row
                    .get(0)
                    .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
                let existing_source = RecorderPieceSource::from_db_str(&existing_raw)?;
                let sealed = row.get::<i64>(1).unwrap_or(0) != 0;
                drop(src_rows);
                if existing_source != piece.source {
                    tx.rollback().await.ok();
                    return Ok(SpoolEnqueueOutcome::DuplicateSourceRejected { existing_source });
                }
                if sealed && !piece.late_after_end {
                    tx.rollback().await.ok();
                    return Ok(SpoolEnqueueOutcome::DuplicatePieceRejected);
                }
            } else {
                drop(src_rows);
                tx.execute(
                    "INSERT INTO pact_spool_turn_source (
                        session_id, helper_id, turn_id, source, exchange_id, sealed, updated_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6)",
                    params![
                        piece.binding.session_id.as_str(),
                        helper,
                        turn_id,
                        piece.source.as_str(),
                        piece.exchange_id.as_deref(),
                        piece.created_at,
                    ],
                )
                .await
                .map_err(|e| self.map_write_err("insert turn source", e))?;
            }

            if !piece.late_after_end {
                if let Some(piece_seq) = piece.piece_seq {
                    let inserted = tx
                        .execute(
                            "INSERT OR IGNORE INTO pact_spool_seen_pieces (
                                session_id, helper_id, turn_id, piece_seq
                            ) VALUES (?1, ?2, ?3, ?4)",
                            params![
                                piece.binding.session_id.as_str(),
                                helper,
                                turn_id,
                                piece_seq as i64,
                            ],
                        )
                        .await
                        .map_err(|e| self.map_write_err("insert seen piece", e))?;
                    if inserted == 0 {
                        tx.rollback().await.ok();
                        return Ok(SpoolEnqueueOutcome::DuplicatePieceRejected);
                    }
                }
            }

            if !piece.late_after_end {
                if let Some(seq) = piece.piece_seq {
                    tx.execute("INSERT INTO pact_spool_proxy_prefix VALUES (?1,?2,?3,?4,?5)",
                        params![piece.binding.session_id.as_str(), helper, turn_id, seq as i64,
                            if piece.source == RecorderPieceSource::Seen {
                                recovery::identity(piece.kind, &piece.data)
                            } else {
                                recovery::reported_identity(piece.kind, &piece.data)
                            }])
                        .await.map_err(|e| self.map_write_err("save turn prefix", e))?;
                }
            }

            if explicit_incomplete {
                tx.execute(
                    "INSERT INTO pact_spool_turn_flags(session_id, helper_id, turn_id, dropped, drop_reason, updated_at)
                     VALUES(?1, ?2, ?3, 1, 'marked_incomplete', ?4)
                     ON CONFLICT(session_id, helper_id, turn_id)
                     DO UPDATE SET dropped = 1,
                                   drop_reason = COALESCE(pact_spool_turn_flags.drop_reason, 'marked_incomplete'),
                                   updated_at = excluded.updated_at",
                    params![piece.binding.session_id.as_str(), helper, turn_id, piece.created_at],
                )
                .await
                .map_err(|e| self.map_write_err("persist explicit incomplete flag", e))?;
            }
        }

        if pending_link {
            tx.execute(
                "INSERT INTO pact_spool_pending_inputs(session_id,helper_id,client,turn_id,piece_seq)
                 VALUES (?1,?2,?3,?4,?5)",
                params![piece.binding.session_id.as_str(), helper, piece.client_message_id.as_deref(),
                    piece.turn_id.as_deref(), piece.piece_seq.map(|n| n as i64)],
            ).await.map_err(|e| self.map_write_err("queue native input link", e))?;
        }

        let res = Self::insert_piece(&tx, piece, kind_str, data_json, approx_bytes).await;
        match res {
            Ok(_) => {
                let seq = conn.last_insert_rowid() as u64;
                if let Err(err) = tx.commit().await {
                    return Err(self.map_write_err("commit pact_spool_pieces", err));
                }
                self.tracked_bytes.store(next_bytes, Ordering::Release);
                self.disk_full_degraded.store(false, Ordering::Release);
                Ok(SpoolEnqueueOutcome::Enqueued { spool_seq: seq })
            }
            Err(err) => {
                tx.rollback().await.ok();
                Err(self.map_write_err("insert pact_spool_pieces", err))
            }
        }
    }

    /// Durably mark an active PACT turn as dropped/incomplete so even across a daemon restart, a
    /// subsequent `TurnEnd` can never falsely clear `incomplete = 1` or emit `complete: true`.
    pub async fn mark_turn_dropped(
        &self,
        session_id: &str,
        helper_id: Option<&str>,
        turn_id: &str,
        reason: &str,
    ) -> Result<(), SpoolEnqueueError> {
        let helper = helper_id.unwrap_or("");
        let now_ms = nexus_common::now();
        let conn = self.conn.lock().await;
        conn.execute(
            "INSERT INTO pact_spool_turn_flags(session_id, helper_id, turn_id, dropped, drop_reason, updated_at)
             VALUES(?1, ?2, ?3, 1, ?4, ?5)
             ON CONFLICT(session_id, helper_id, turn_id)
             DO UPDATE SET dropped = 1,
                           drop_reason = COALESCE(pact_spool_turn_flags.drop_reason, excluded.drop_reason),
                           updated_at = excluded.updated_at",
            params![session_id, helper, turn_id, reason, now_ms],
        )
        .await
        .map_err(|e| classify_libsql_err("mark_turn_dropped", e))?;
        prune_open_turn_flags(&conn).await?;
        let open_turns = query_open_turn_count(&conn).await?;
        self.open_turns.store(open_turns, Ordering::Release);
        Ok(())
    }

    /// Permanently discard an unrecoverable poisoned pending batch (e.g. `InvalidRequest`,
    /// `BindingMismatch`) after durably marking non-terminal turns dropped and retiring terminal
    /// failed `TurnEnd` entries so failed turns never leak unbounded rows.
    pub async fn discard_poisoned_batch(
        &self,
        batch: &PersistedPendingBatch,
        reason: &str,
    ) -> Result<(), SpoolEnqueueError> {
        let conn = self.conn.lock().await;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|e| classify_libsql_err("begin discard_poisoned_batch", e))?;
        let now_ms = nexus_common::now();

        for item in &batch.turn_meta {
            if let Some(turn_id) = item.turn_id.as_deref() {
                let helper = item.helper_id.as_deref().unwrap_or("");
                if item.kind == AgentUpdateKind::TurnEnd && !item.late_after_end {
                    tx.execute(
                        "DELETE FROM pact_spool_turn_coverage
                         WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                        params![item.session_id.as_str(), helper, turn_id],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("retire poisoned turn coverage", e))?;
                    tx.execute(
                        "DELETE FROM pact_spool_turn_flags
                         WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                        params![item.session_id.as_str(), helper, turn_id],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("retire poisoned turn flag", e))?;
                    tx.execute(
                        "DELETE FROM pact_spool_seen_pieces
                         WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                        params![item.session_id.as_str(), helper, turn_id],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("retire poisoned seen pieces", e))?;
                } else {
                    tx.execute(
                        "INSERT INTO pact_spool_turn_flags(session_id, helper_id, turn_id, dropped, drop_reason, updated_at)
                         VALUES(?1, ?2, ?3, 1, ?4, ?5)
                         ON CONFLICT(session_id, helper_id, turn_id)
                         DO UPDATE SET dropped = 1,
                                       drop_reason = COALESCE(pact_spool_turn_flags.drop_reason, excluded.drop_reason),
                                       updated_at = excluded.updated_at",
                        params![item.session_id.as_str(), helper, turn_id, reason, now_ms],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("flag poisoned turn", e))?;
                }
            }
        }

        tx.execute(
            "DELETE FROM pact_spool_pending_batches WHERE agent_id = ?1 AND request_id = ?2",
            params![batch.agent_id.as_str(), batch.request_id.as_str()],
        )
        .await
        .map_err(|e| classify_libsql_err("delete poisoned pending batch", e))?;

        tx.commit()
            .await
            .map_err(|e| classify_libsql_err("commit discard_poisoned_batch", e))?;

        prune_open_turn_flags(&conn).await?;
        let remaining_bytes = query_total_bytes(&conn).await?;
        self.tracked_bytes.store(remaining_bytes, Ordering::Release);
        let open_turns = query_open_turn_count(&conn).await?;
        self.open_turns.store(open_turns, Ordering::Release);
        if remaining_bytes == 0 {
            let _ = reclaim_spool_space(&conn).await;
        }
        Ok(())
    }

    /// Return the next immutable batch ready to send to `hook-runner`.
    ///
    /// Critical lost-ACK recovery invariant:
    /// 1. If any unresolved row already exists in `pact_spool_pending_batches`, return THAT EXACT
    ///    immutable batch verbatim (never splitting to single-event fallback and never regrouping
    ///    with newer pieces in `pact_spool_pieces`).
    /// 2. Otherwise atomically claim contiguous pieces for the earliest `(agent_id, session_id)`
    ///    in `pact_spool_pieces` (preserving strict per-agent ordering across sessions!), write
    ///    the immutable batch to `pact_spool_pending_batches`, and delete those pieces from
    ///    `pact_spool_pieces` in one transaction.
    pub async fn prepare_next_batch(
        &self,
        max_events: usize,
        max_bytes: usize,
    ) -> Result<Option<PersistedPendingBatch>, SpoolEnqueueError> {
        let conn = self.conn.lock().await;

        // First retry any unresolved pending batch verbatim before claiming newer pieces.
        if let Some(existing) = read_oldest_pending_batch(&conn).await? {
            return Ok(Some(existing));
        }

        // Otherwise claim the earliest contiguous same-(agent_id, session_id) group in one txn.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|e| classify_libsql_err("begin prepare_next_batch", e))?;

        let mut head_rows = tx
            .query(
                "SELECT agent_id, runtime_id, session_id FROM pact_spool_pieces
                 ORDER BY spool_seq ASC LIMIT 1",
                (),
            )
            .await
            .map_err(|e| classify_libsql_err("select head spool piece", e))?;
        let Some(head) = head_rows
            .next()
            .await
            .map_err(|e| classify_libsql_err("read head spool piece", e))?
        else {
            drop(head_rows);
            tx.rollback().await.ok();
            return Ok(None);
        };
        let agent_id: String = head
            .get(0)
            .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
        let runtime_id: String = head
            .get(1)
            .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
        let session_id: String = head
            .get(2)
            .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
        drop(head_rows);

        // Select in strict per-agent `spool_seq ASC` order; stop at the first session change,
        // event count limit, or byte budget limit so cross-session ordering for the same agent is
        // never inverted.
        let mut rows = tx
            .query(
                "SELECT spool_seq, source, exchange_id, step_number,
                        runtime_id, session_id, helper_id, turn_id, client_message_id,
                        piece_seq, piece_count, late_after_end, explicit_incomplete,
                        invocation_id, kind, data_json, approx_bytes
                 FROM pact_spool_pieces
                 WHERE agent_id = ?1
                 ORDER BY spool_seq ASC
                 LIMIT ?2",
                params![agent_id.as_str(), max_events.max(1) as i64],
            )
            .await
            .map_err(|e| classify_libsql_err("select agent spool group", e))?;

        let mut claimed_seqs: Vec<i64> = Vec::new();
        let mut invocation_ids: Vec<String> = Vec::new();
        let mut events: Vec<RecorderBatchEvent> = Vec::new();
        let mut turn_meta: Vec<PersistedTurnPieceMeta> = Vec::new();
        let mut total_bytes: u64 = 0;

        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| classify_libsql_err("read agent spool row", e))?
        {
            let row_seq: i64 = row
                .get(0)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let source_raw: String = row
                .get(1)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let source = RecorderPieceSource::from_db_str(&source_raw)?;
            let exchange_id: Option<String> = row
                .get(2)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let step_number = row
                .get::<Option<i64>>(3)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?
                .and_then(|v| u64::try_from(v).ok());
            let row_runtime: String = row
                .get(4)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let row_session: String = row
                .get(5)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let row_bytes = row
                .get::<i64>(16)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?
                .max(0) as u64;

            // Keep single-(agent_id, session_id) binding per batch and stop before exceeding byte
            // budget (always admitting at least the first piece).
            if row_session != session_id || row_runtime != runtime_id {
                break;
            }
            if !claimed_seqs.is_empty() && total_bytes.saturating_add(row_bytes) > max_bytes as u64
            {
                break;
            }

            let helper_raw: String = row
                .get(6)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let helper_id = if helper_raw.is_empty() {
                None
            } else {
                Some(helper_raw)
            };
            let turn_id: Option<String> = row
                .get(7)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let client_message_id: Option<String> = row
                .get(8)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let piece_seq = row
                .get::<Option<i64>>(9)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?
                .and_then(|v| u64::try_from(v).ok());
            let piece_count = row
                .get::<Option<i64>>(10)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?
                .and_then(|v| u64::try_from(v).ok());
            let late_after_end = row
                .get::<i64>(11)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?
                != 0;
            let explicit_incomplete = row
                .get::<i64>(12)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?
                != 0;
            let invocation_id: String = row
                .get(13)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let kind_str: String = row
                .get(14)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let kind: AgentUpdateKind = serde_json::from_value(Value::String(kind_str))
                .map_err(|e| SpoolEnqueueError::StoreError(format!("decode kind: {e}")))?;
            let data_json: String = row
                .get(15)
                .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
            let data: Value = serde_json::from_str(&data_json)
                .map_err(|e| SpoolEnqueueError::StoreError(format!("decode piece JSON: {e}")))?;
            let explicit_incomplete = explicit_incomplete || has_explicit_incomplete_flag(&data);

            let binding = AgentHookBinding {
                agent_id: agent_id.clone(),
                runtime_id: row_runtime,
                session_id: row_session.clone(),
            };
            claimed_seqs.push(row_seq);
            invocation_ids.push(invocation_id.clone());
            events.push(RecorderBatchEvent {
                invocation_id,
                binding,
                kind,
                data,
            });
            turn_meta.push(PersistedTurnPieceMeta {
                source,
                exchange_id,
                step_number,
                agent_id: agent_id.clone(),
                session_id: row_session,
                helper_id,
                turn_id,
                client_message_id,
                piece_seq,
                piece_count,
                late_after_end,
                explicit_incomplete,
                kind,
            });
            total_bytes = total_bytes.saturating_add(row_bytes);
        }
        drop(rows);

        if claimed_seqs.is_empty() {
            tx.rollback().await.ok();
            return Ok(None);
        }

        let ckpt_num = self.checkpoint_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let request_id = format!("req_{}", uuid::Uuid::new_v4().simple());
        let checkpoint = format!("spool_ckpt_{ckpt_num}");
        let invocation_ids_json = serde_json::to_string(&invocation_ids)
            .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
        let payload_json = serde_json::to_string(&events)
            .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
        let turn_meta_json = serde_json::to_string(&turn_meta)
            .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
        let now_ms = nexus_common::now();

        tx.execute(
            "INSERT INTO pact_spool_pending_batches (
                agent_id, request_id, checkpoint, runtime_id, session_id,
                invocation_ids_json, payload_json, turn_meta_json, approx_bytes, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                agent_id.as_str(),
                request_id.as_str(),
                checkpoint.as_str(),
                runtime_id.as_str(),
                session_id.as_str(),
                invocation_ids_json,
                payload_json,
                turn_meta_json,
                total_bytes as i64,
                now_ms,
            ],
        )
        .await
        .map_err(|e| classify_libsql_err("insert pact_spool_pending_batches", e))?;

        let placeholders = vec!["?"; claimed_seqs.len()].join(",");
        let delete_sql = format!("DELETE FROM pact_spool_pieces WHERE spool_seq IN ({placeholders})");
        let delete_args = claimed_seqs.into_iter().map(libsql::Value::Integer);
        tx.execute(&delete_sql, libsql::params_from_iter(delete_args))
            .await
            .map_err(|e| classify_libsql_err("delete claimed pact_spool_pieces", e))?;

        tx.commit()
            .await
            .map_err(|e| classify_libsql_err("commit prepare_next_batch", e))?;

        Ok(Some(PersistedPendingBatch {
            agent_id: agent_id.clone(),
            request_id,
            checkpoint,
            binding: AgentHookBinding {
                agent_id,
                runtime_id,
                session_id,
            },
            invocation_ids,
            events,
            turn_meta,
            approx_bytes: total_bytes,
        }))
    }

    /// Commit a verified `BatchWriteAck` from `hook-runner`:
    /// - Deletes the immutable batch row from `pact_spool_pending_batches`.
    /// - Records durable per-piece coverage and emits `TurnRecordedReceipt` + outbox entries for
    ///   completed `TurnEnd` boundaries.
    /// - Runs `PRAGMA incremental_vacuum` + `PRAGMA wal_checkpoint(TRUNCATE)` when the way station
    ///   empties so the file shrinks back down on disk.
    pub async fn ack_batch(
        &self,
        batch: &PersistedPendingBatch,
    ) -> Result<SpoolAckOutcome, SpoolEnqueueError> {
        let conn = self.conn.lock().await;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|e| classify_libsql_err("begin ack_batch", e))?;

        let deleted = tx
            .execute(
                "DELETE FROM pact_spool_pending_batches WHERE agent_id = ?1 AND request_id = ?2",
                params![batch.agent_id.as_str(), batch.request_id.as_str()],
            )
            .await
            .map_err(|e| classify_libsql_err("delete acked pending batch", e))?;
        if deleted == 0 {
            tx.rollback().await.ok();
            return Ok(SpoolAckOutcome {
                receipts: Vec::new(),
                completed_turns: Vec::new(),
                remaining_bytes: self.tracked_bytes.load(Ordering::Acquire),
                vacuumed: false,
            });
        }

        let mut receipts = Vec::new();
        let mut completed_turns = Vec::new();
        let now_ms = nexus_common::now();

        for (idx, item) in batch.turn_meta.iter().enumerate() {
            let Some(turn_id) = item.turn_id.as_deref() else {
                continue;
            };
            let helper = item.helper_id.as_deref().unwrap_or("");
            let explicit_incomplete = item.explicit_incomplete
                || batch
                    .events
                    .get(idx)
                    .is_some_and(|ev| has_explicit_incomplete_flag(&ev.data));
            if explicit_incomplete {
                tx.execute(
                    "INSERT INTO pact_spool_turn_flags(session_id, helper_id, turn_id, dropped, drop_reason, updated_at)
                     VALUES(?1, ?2, ?3, 1, 'marked_incomplete', ?4)
                     ON CONFLICT(session_id, helper_id, turn_id)
                     DO UPDATE SET dropped = 1,
                                   drop_reason = COALESCE(pact_spool_turn_flags.drop_reason, 'marked_incomplete'),
                                   updated_at = excluded.updated_at",
                    params![item.session_id.as_str(), helper, turn_id, now_ms],
                )
                .await
                .map_err(|e| classify_libsql_err("persist ack explicit incomplete flag", e))?;
            }
            if !item.late_after_end {
                if let Some(piece_seq) = item.piece_seq {
                    tx.execute(
                        "INSERT OR IGNORE INTO pact_spool_turn_coverage(session_id, helper_id, turn_id, piece_seq)
                         VALUES(?1, ?2, ?3, ?4)",
                        params![item.session_id.as_str(), helper, turn_id, piece_seq as i64],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("insert turn coverage", e))?;
                }
            }
            if item.kind == AgentUpdateKind::TurnEnd && !item.late_after_end {
                let mut recorded = BTreeSet::new();
                let mut cov_rows = tx
                    .query(
                        "SELECT piece_seq FROM pact_spool_turn_coverage
                         WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                        params![item.session_id.as_str(), helper, turn_id],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("query turn coverage", e))?;
                while let Some(r) = cov_rows
                    .next()
                    .await
                    .map_err(|e| classify_libsql_err("read turn coverage", e))?
                {
                    if let Ok(seq) = r.get::<i64>(0) {
                        if let Ok(u) = u64::try_from(seq) {
                            recorded.insert(u);
                        }
                    }
                }
                drop(cov_rows);

                let mut flag_rows = tx
                    .query(
                        "SELECT dropped, drop_reason FROM pact_spool_turn_flags
                         WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                        params![item.session_id.as_str(), helper, turn_id],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("query turn flags", e))?;
                let (dropped, drop_reason) = if let Some(r) = flag_rows
                    .next()
                    .await
                    .map_err(|e| classify_libsql_err("read turn flags", e))?
                {
                    (
                        r.get::<i64>(0).unwrap_or(0) != 0,
                        r.get::<Option<String>>(1).unwrap_or(None),
                    )
                } else {
                    (false, None)
                };
                drop(flag_rows);

                tx.execute(
                    "DELETE FROM pact_spool_turn_coverage
                     WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                    params![item.session_id.as_str(), helper, turn_id],
                )
                .await
                .map_err(|e| classify_libsql_err("delete turn coverage", e))?;
                tx.execute(
                    "DELETE FROM pact_spool_turn_flags
                     WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                    params![item.session_id.as_str(), helper, turn_id],
                )
                .await
                .map_err(|e| classify_libsql_err("delete turn flags", e))?;
                tx.execute(
                    "DELETE FROM pact_spool_seen_pieces
                     WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                    params![item.session_id.as_str(), helper, turn_id],
                )
                .await
                .map_err(|e| classify_libsql_err("delete seen pieces", e))?;
                tx.execute(
                    "UPDATE pact_spool_turn_source
                     SET sealed = 1, updated_at = ?4
                     WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
                    params![item.session_id.as_str(), helper, turn_id, now_ms],
                )
                .await
                .map_err(|e| classify_libsql_err("seal turn source", e))?;

                if turn_id.starts_with("seen-turn-") {
                    tx.execute(
                        "DELETE FROM pact_spool_pending_inputs
                         WHERE session_id=? AND helper_id=? AND turn_id=? AND piece_seq IS NULL",
                        params![item.session_id.as_str(), helper, turn_id],
                    ).await.map_err(|e| classify_libsql_err("settle scoped inputs", e))?;
                }

                let expected_pieces = item.piece_count.or(item.piece_seq);
                let missing_pieces: Vec<u64> = match expected_pieces {
                    Some(expected) if expected >= 1 => (1..=expected)
                        .filter(|n| !recorded.contains(n))
                        .collect(),
                    _ => Vec::new(),
                };
                let recorded_pieces = Some(recorded.len() as u64);
                let complete = !dropped
                    && expected_pieces.is_some_and(|n| n >= 1)
                    && missing_pieces.is_empty()
                    && recorded_pieces == expected_pieces;

                if complete {
                    tx.execute(
                        "INSERT OR IGNORE INTO pact_spool_completed_turns(session_id, helper_id, turn_id, finished_at)
                         VALUES(?1, ?2, ?3, ?4)",
                        params![item.session_id.as_str(), helper, turn_id, now_ms],
                    )
                    .await
                    .map_err(|e| classify_libsql_err("insert completed turn outbox", e))?;
                    completed_turns.push(CompletedTurnOutboxEntry {
                        session_id: item.session_id.clone(),
                        helper_id: helper.to_string(),
                        turn_id: turn_id.to_string(),
                        finished_at: now_ms,
                    });
                }

                receipts.push(TurnRecordedReceipt {
                    agent_id: Some(item.agent_id.clone()),
                    session_id: item.session_id.clone(),
                    helper_id: item.helper_id.clone(),
                    step: item.step_number,
                    step_id: None,
                    turn_id: Some(turn_id.to_string()),
                    client_message_id: item.client_message_id.clone(),
                    complete,
                    expected_pieces,
                    recorded_pieces,
                    missing_pieces,
                    dropped,
                    reason: if complete {
                        "complete".to_string()
                    } else if let Some(r) = drop_reason {
                        r
                    } else if dropped {
                        "recorder_write_failed".to_string()
                    } else {
                        "incomplete".to_string()
                    },
                    occurred_at: now_ms,
                });
            }
        }

        // Keep sealed turn-source history bounded so the way-station file stays tiny.
        tx.execute(
            "DELETE FROM pact_spool_turn_source
             WHERE sealed = 1
               AND (session_id, helper_id, turn_id) NOT IN (
                   SELECT session_id, helper_id, turn_id
                   FROM pact_spool_turn_source
                   WHERE sealed = 1
                   ORDER BY updated_at DESC
                   LIMIT ?1
               )",
            params![MAX_SEALED_TURN_SOURCES],
        )
        .await
        .map_err(|e| classify_libsql_err("prune sealed turn sources", e))?;

        tx.commit()
            .await
            .map_err(|e| classify_libsql_err("commit ack_batch", e))?;

        let remaining_bytes = query_total_bytes(&conn).await?;
        self.tracked_bytes.store(remaining_bytes, Ordering::Release);
        let open_turns = query_open_turn_count(&conn).await?;
        self.open_turns.store(open_turns, Ordering::Release);
        if remaining_bytes < (self.cap_bytes * 3 / 4) {
            self.cap_degraded.store(false, Ordering::Release);
            if !self.disk_full_degraded.load(Ordering::Acquire) {
                self.fallback_notice_emitted.store(false, Ordering::Release);
            }
        }

        let vacuumed = if remaining_bytes == 0 && spool_file_footprint(&self.path) > RECLAIM_THRESHOLD_BYTES {
            reclaim_spool_space(&conn).await?;
            true
        } else {
            false
        };

        Ok(SpoolAckOutcome {
            receipts,
            completed_turns,
            remaining_bytes,
            vacuumed,
        })
    }

    /// List verified complete turns awaiting `chat_turn_owners.incomplete = 0` settlement in
    /// `identity.db` (replayed cleanly on startup after a crash between DBs).
    pub async fn pending_completed_turns(
        &self,
    ) -> Result<Vec<CompletedTurnOutboxEntry>, SpoolEnqueueError> {
        let conn = self.conn.lock().await;
        let mut rows = conn
            .query(
                "SELECT session_id, helper_id, turn_id, finished_at
                 FROM pact_spool_completed_turns
                 ORDER BY finished_at ASC",
                (),
            )
            .await
            .map_err(|e| classify_libsql_err("query completed turns", e))?;
        let mut out = Vec::new();
        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| classify_libsql_err("read completed turns", e))?
        {
            out.push(CompletedTurnOutboxEntry {
                session_id: row
                    .get(0)
                    .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?,
                helper_id: row
                    .get(1)
                    .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?,
                turn_id: row
                    .get(2)
                    .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?,
                finished_at: row
                    .get(3)
                    .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?,
            });
        }
        Ok(out)
    }

    /// Delete one settled entry from `pact_spool_completed_turns` after `identity.db` committed.
    pub async fn mark_completed_turn_settled(
        &self,
        session_id: &str,
        helper_id: &str,
        turn_id: &str,
    ) -> Result<(), SpoolEnqueueError> {
        let conn = self.conn.lock().await;
        conn.execute(
            "DELETE FROM pact_spool_completed_turns
             WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
            params![session_id, helper_id, turn_id],
        )
        .await
        .map_err(|e| classify_libsql_err("delete settled completed turn", e))?;
        let _ = self.settled.send((session_id.into(), helper_id.into(), turn_id.into()));
        Ok(())
    }

    pub async fn stats(&self) -> Result<SpoolStats, SpoolEnqueueError> {
        let conn = self.conn.lock().await;
        let pending_pieces = query_single_u64(&conn, "SELECT COUNT(*) FROM pact_spool_pieces").await?;
        let pending_batches =
            query_single_u64(&conn, "SELECT COUNT(*) FROM pact_spool_pending_batches").await?;
        let total_bytes = query_total_bytes(&conn).await?;
        self.tracked_bytes.store(total_bytes, Ordering::Release);
        Ok(SpoolStats {
            pending_pieces,
            pending_batches,
            total_bytes,
            cap_bytes: self.cap_bytes,
            disk_full_degraded: self.disk_full_degraded.load(Ordering::Acquire),
        })
    }
}

fn has_explicit_incomplete_flag(data: &Value) -> bool {
    ["incomplete", "incompleteContinuation", "dropped"]
        .iter()
        .any(|k| data[*k] == Value::Bool(true))
}

fn classify_libsql_err(ctx: &str, err: libsql::Error) -> SpoolEnqueueError {
    let msg = format!("{ctx}: {err}");
    if is_disk_full_error(&msg) {
        SpoolEnqueueError::DiskFull(msg)
    } else {
        SpoolEnqueueError::StoreError(msg)
    }
}

async fn query_single_u64(conn: &Connection, sql: &str) -> Result<u64, SpoolEnqueueError> {
    let mut rows = conn
        .query(sql, ())
        .await
        .map_err(|e| classify_libsql_err(sql, e))?;
    let val = if let Some(row) = rows
        .next()
        .await
        .map_err(|e| classify_libsql_err(sql, e))?
    {
        row.get::<i64>(0).unwrap_or(0).max(0) as u64
    } else {
        0
    };
    Ok(val)
}

async fn query_total_bytes(conn: &Connection) -> Result<u64, SpoolEnqueueError> {
    let pieces = query_single_u64(
        conn,
        "SELECT COALESCE(SUM(approx_bytes), 0) FROM pact_spool_pieces",
    )
    .await?;
    let pending = query_single_u64(
        conn,
        "SELECT COALESCE(SUM(approx_bytes), 0) FROM pact_spool_pending_batches",
    )
    .await?;
    Ok(pieces.saturating_add(pending))
}

async fn query_max_spool_seq(conn: &Connection) -> Result<u64, SpoolEnqueueError> {
    query_single_u64(conn, "SELECT COALESCE(MAX(spool_seq), 0) FROM pact_spool_pieces").await
}

async fn query_open_turn_count(conn: &Connection) -> Result<usize, SpoolEnqueueError> {
    let count = query_single_u64(
        conn,
        "SELECT COUNT(*) FROM (
            SELECT session_id, helper_id, turn_id FROM pact_spool_turn_coverage
            UNION
            SELECT session_id, helper_id, turn_id FROM pact_spool_turn_flags
        )",
    )
    .await?;
    Ok(count as usize)
}

async fn ensure_spool_pieces_explicit_incomplete_column(
    conn: &Connection,
) -> Result<(), SpoolEnqueueError> {
    let mut rows = conn
        .query("PRAGMA table_info(pact_spool_pieces)", ())
        .await
        .map_err(|e| classify_libsql_err("inspect pact_spool_pieces columns", e))?;
    let mut has_explicit_incomplete = false;
    while let Some(row) = rows
        .next()
        .await
        .map_err(|e| classify_libsql_err("read pact_spool_pieces column info", e))?
    {
        if row.get::<String>(1).ok().as_deref() == Some("explicit_incomplete") {
            has_explicit_incomplete = true;
            break;
        }
    }
    drop(rows);
    if !has_explicit_incomplete {
        conn.execute(
            "ALTER TABLE pact_spool_pieces ADD COLUMN explicit_incomplete INTEGER NOT NULL DEFAULT 0",
            (),
        )
        .await
        .map_err(|e| classify_libsql_err("migrate pact_spool_pieces explicit_incomplete", e))?;
    }
    Ok(())
}

async fn prune_open_turn_flags(conn: &Connection) -> Result<(), SpoolEnqueueError> {
    let total_flags =
        query_single_u64(conn, "SELECT COUNT(*) FROM pact_spool_turn_flags").await? as usize;
    if total_flags <= MAX_TRACKED_SPOOL_OPEN_TURNS {
        return Ok(());
    }

    // Collect turns currently referenced by any in-flight pending batch so their durable flags are
    // never pruned before ACK/settlement.
    let mut in_flight: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut pending_rows = conn
        .query("SELECT turn_meta_json FROM pact_spool_pending_batches", ())
        .await
        .map_err(|e| classify_libsql_err("query pending batch turns for prune", e))?;
    while let Some(row) = pending_rows
        .next()
        .await
        .map_err(|e| classify_libsql_err("read pending batch turns for prune", e))?
    {
        if let Ok(meta_json) = row.get::<String>(0) {
            if let Ok(metas) = serde_json::from_str::<Vec<PersistedTurnPieceMeta>>(&meta_json) {
                for m in metas {
                    if let Some(turn_id) = m.turn_id {
                        in_flight.insert((
                            m.session_id,
                            m.helper_id.unwrap_or_default(),
                            turn_id,
                        ));
                    }
                }
            }
        }
    }
    drop(pending_rows);

    // Preserve durable incomplete/dropped flags for every active turn (any turn with ACKed
    // coverage, queued spool pieces, or an in-flight pending batch). Only orphaned flag entries
    // whose turn has no active coverage or pending/queued pieces are bounded to
    // `MAX_TRACKED_SPOOL_OPEN_TURNS`.
    let mut orphan_rows = conn
        .query(
            "SELECT f.session_id, f.helper_id, f.turn_id
             FROM pact_spool_turn_flags f
             WHERE NOT EXISTS (
                 SELECT 1 FROM pact_spool_turn_coverage c
                 WHERE c.session_id = f.session_id
                   AND c.helper_id = f.helper_id
                   AND c.turn_id = f.turn_id
             )
             AND NOT EXISTS (
                 SELECT 1 FROM pact_spool_pieces p
                 WHERE p.session_id = f.session_id
                   AND p.helper_id = f.helper_id
                   AND COALESCE(p.turn_id, '') = f.turn_id
             )
             ORDER BY f.updated_at DESC",
            (),
        )
        .await
        .map_err(|e| classify_libsql_err("query orphan pact_spool_turn_flags", e))?;

    let mut kept_orphans = 0usize;
    let mut to_delete: Vec<(String, String, String)> = Vec::new();
    while let Some(row) = orphan_rows
        .next()
        .await
        .map_err(|e| classify_libsql_err("read orphan pact_spool_turn_flags", e))?
    {
        let key = (
            row.get::<String>(0).unwrap_or_default(),
            row.get::<String>(1).unwrap_or_default(),
            row.get::<String>(2).unwrap_or_default(),
        );
        if in_flight.contains(&key) {
            continue;
        }
        if kept_orphans < MAX_TRACKED_SPOOL_OPEN_TURNS {
            kept_orphans += 1;
        } else {
            to_delete.push(key);
        }
    }
    drop(orphan_rows);

    for (session_id, helper_id, turn_id) in to_delete {
        conn.execute(
            "DELETE FROM pact_spool_turn_flags
             WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3",
            params![session_id.as_str(), helper_id.as_str(), turn_id.as_str()],
        )
        .await
        .map_err(|e| classify_libsql_err("prune orphan pact_spool_turn_flags", e))?;
    }
    Ok(())
}

async fn read_oldest_pending_batch(
    conn: &Connection,
) -> Result<Option<PersistedPendingBatch>, SpoolEnqueueError> {
    let mut rows = conn
        .query(
            "SELECT agent_id, request_id, checkpoint, runtime_id, session_id,
                    invocation_ids_json, payload_json, turn_meta_json, approx_bytes
             FROM pact_spool_pending_batches
             ORDER BY created_at ASC
             LIMIT 1",
            (),
        )
        .await
        .map_err(|e| classify_libsql_err("select pending batch", e))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|e| classify_libsql_err("read pending batch", e))?
    else {
        return Ok(None);
    };
    let agent_id: String = row
        .get(0)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let request_id: String = row
        .get(1)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let checkpoint: String = row
        .get(2)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let runtime_id: String = row
        .get(3)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let session_id: String = row
        .get(4)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let inv_json: String = row
        .get(5)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let payload_json: String = row
        .get(6)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let meta_json: String = row
        .get(7)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?;
    let approx_bytes = row
        .get::<i64>(8)
        .map_err(|e| SpoolEnqueueError::StoreError(e.to_string()))?
        .max(0) as u64;

    let invocation_ids: Vec<String> = serde_json::from_str(&inv_json)
        .map_err(|e| SpoolEnqueueError::StoreError(format!("decode invocation_ids: {e}")))?;
    let events: Vec<RecorderBatchEvent> = serde_json::from_str(&payload_json)
        .map_err(|e| SpoolEnqueueError::StoreError(format!("decode batch payload: {e}")))?;
    let mut turn_meta: Vec<PersistedTurnPieceMeta> = serde_json::from_str(&meta_json)
        .map_err(|e| SpoolEnqueueError::StoreError(format!("decode turn_meta: {e}")))?;
    for (meta, ev) in turn_meta.iter_mut().zip(events.iter()) {
        if !meta.explicit_incomplete && has_explicit_incomplete_flag(&ev.data) {
            meta.explicit_incomplete = true;
        }
    }

    Ok(Some(PersistedPendingBatch {
        agent_id: agent_id.clone(),
        request_id,
        checkpoint,
        binding: AgentHookBinding {
            agent_id,
            runtime_id,
            session_id,
        },
        invocation_ids,
        events,
        turn_meta,
        approx_bytes,
    }))
}

fn spool_file_footprint(path: &Path) -> u64 {
    let main = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    let mut wal_os = path.as_os_str().to_os_string();
    wal_os.push("-wal");
    let wal = std::fs::metadata(PathBuf::from(wal_os))
        .map(|m| m.len())
        .unwrap_or(0);
    main.saturating_add(wal)
}

async fn reclaim_spool_space(conn: &Connection) -> Result<(), SpoolEnqueueError> {
    let pragma = format!("PRAGMA incremental_vacuum({VACUUM_PAGES_PER_PASS})");
    let mut vac_rows = conn
        .query(&pragma, ())
        .await
        .map_err(|e| classify_libsql_err("PRAGMA incremental_vacuum", e))?;
    while vac_rows
        .next()
        .await
        .map_err(|e| classify_libsql_err("drain incremental_vacuum", e))?
        .is_some()
    {}
    drop(vac_rows);

    let mut ckpt_rows = conn
        .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
        .await
        .map_err(|e| classify_libsql_err("PRAGMA wal_checkpoint(TRUNCATE)", e))?;
    while ckpt_rows
        .next()
        .await
        .map_err(|e| classify_libsql_err("drain wal_checkpoint(TRUNCATE)", e))?
        .is_some()
    {}
    Ok(())
}
