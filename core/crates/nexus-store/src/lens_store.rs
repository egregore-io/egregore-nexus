//! First-class embedded Lens storage engine (`$NEXUS_HOME/lens/lens.db`) behind a narrow,
//! database-agnostic [`LensStoreBackend`] trait.
//!
//! Architectural invariants:
//! - **Database-agnostic contract:** Nothing above this module sees SQL, SQLite types, pragmas,
//!   or SQLite error codes. Callers declare schemas, reads, guarded atomic batches, receipts, and
//!   resumable change streams using structured values only.
//! - **Replaceable backend:** [`SqliteLensStore`] is the default embedded implementation today;
//!   swapping in another embedded or served database requires implementing [`LensStoreBackend`]
//!   only.
//! - **Single-writer atomic batches:** All writes serialize through one dedicated writer thread
//!   with one `BEGIN IMMEDIATE` transaction per batch, enforcing revision predicates, unique
//!   `mutationId` + `intentDigest` receipts, per-operation expected-change assertions, and
//!   post-commit change-log persistence + broadcast.
//! - **Concurrent snapshot reads:** Reads run on a bounded concurrent read pool outside the
//!   writer lock, returning rows paired with the exact `(revision, seq)` WAL snapshot cursor.

use std::collections::{BTreeMap, VecDeque};
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use libsql_sys::ffi;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::sync::{broadcast, oneshot, Semaphore};

/// Maximum bytes allowed for an opaque `subject` identifier.
pub const MAX_LENS_SUBJECT_BYTES: usize = 1024;
/// Maximum bytes allowed for a `mutationId`.
pub const MAX_LENS_MUTATION_ID_BYTES: usize = 256;
/// Maximum operations allowed in one atomic guarded batch.
pub const MAX_LENS_BATCH_OPS: usize = 64;
/// Aggregate insert and upsert budget, including single-row operations.
pub const MAX_LENS_BATCH_ROWS: usize = 2000;
/// Maximum rows returned in a single `read` call.
pub const MAX_LENS_READ_ROWS: usize = 2000;
/// Default rows returned when `limit` is omitted.
pub const DEFAULT_LENS_READ_ROWS: usize = 500;
/// Maximum events returned in one `changes` page.
pub const MAX_LENS_CHANGES_LIMIT: usize = 500;
/// Bounded concurrent read pool size (outside the writer lock).
pub const MAX_LENS_CONCURRENT_READS: usize = 16;
/// Bounded writer queue depth.
pub const MAX_LENS_WRITER_QUEUE_DEPTH: usize = 256;
/// Default retained post-commit change-log rows (ring cap; triggers `cursor_behind` gap when pruned).
pub const DEFAULT_LENS_CHANGE_LOG_RETENTION: i64 = 4000;
/// Default retained mutation receipts (ring cap).
pub const DEFAULT_LENS_RECEIPT_RETENTION: i64 = 10_000;

const BUSY_RETRY_ATTEMPTS: usize = 20;
const READ_PERMIT_TIMEOUT: Duration = Duration::from_millis(1500);

/// Database-agnostic error returned by [`LensStoreBackend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LensStoreError {
    Invalid(String),
    Forbidden(String),
    Conflict {
        kind: &'static str,
        message: String,
        data: Option<Value>,
    },
    RateLimited(String),
    ResourceExhausted(String),
    Backend(String),
}

impl std::fmt::Display for LensStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(m) => write!(f, "invalid: {m}"),
            Self::Forbidden(m) => write!(f, "forbidden: {m}"),
            Self::Conflict { kind, message, .. } => write!(f, "conflict ({kind}): {message}"),
            Self::RateLimited(m) => write!(f, "rate limited: {m}"),
            Self::ResourceExhausted(m) => write!(f, "resource exhausted: {m}"),
            Self::Backend(m) => write!(f, "storage backend error: {m}"),
        }
    }
}

impl std::error::Error for LensStoreError {}

/// Embedded backend-private schema definitions for the SQLite Lens store (including
/// `comment_threads`, `comment_entries`, `comment_thread_recipients`, `comment_entry_recipients`,
/// `comment_thread_closures`, `comment_lifecycle_catch_up`, file review tables, CHECK constraints,
/// partial unique indexes, and append-only/tombstone triggers). Applied idempotently in one
/// writer transaction on open; other backends bring their own definitions behind `LensStoreBackend`.
const SQLITE_THREADS_SCHEMA_SQL: &str = include_str!("lens_store_sqlite/threads_schema.sql");
const SQLITE_REVIEWS_SCHEMA_SQL: &str = include_str!("lens_store_sqlite/reviews_schema.sql");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LensFilterOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    IsNull,
    IsNotNull,
    Like,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensFilter {
    pub col: String,
    pub op: LensFilterOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LensOrderDir {
    #[default]
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensOrderBy {
    /// The reserved order key insertion_order breaks equal timestamps by
    /// admission order without exposing a physical column to callers.
    pub col: String,
    #[serde(default)]
    pub dir: LensOrderDir,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensReadRequest {
    pub table: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter: Vec<LensFilter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub order_by: Vec<LensOrderBy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensReadResult {
    pub rows: Vec<Map<String, Value>>,
    pub truncated: bool,
    pub revision: i64,
    pub seq: i64,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LensWriteOpKind {
    Insert,
    Upsert,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensExpectChanges {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensWriteOp {
    pub op: LensWriteOpKind,
    pub table: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row: Option<Map<String, Value>>,
    /// Exclusive alternative to row. Changes are counted across the whole operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<Vec<Map<String, Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter: Vec<LensFilter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflict_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_changes: Option<LensExpectChanges>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LensChangeVisibility {
    #[default]
    Shared,
    Caller,
}

impl LensChangeVisibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Caller => "caller",
        }
    }
}

#[derive(Debug, Clone)]
pub struct LensBatchRequest {
    pub caller_principal: String,
    pub subject: String,
    pub mutation_id: String,
    pub intent_digest: String,
    pub expected_revision: Option<i64>,
    pub visibility: LensChangeVisibility,
    pub operation_label: String,
    pub operations: Vec<LensWriteOp>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensBatchResult {
    pub subject: String,
    pub mutation_id: String,
    pub revision: i64,
    pub seq: i64,
    pub operation_changes: Vec<u64>,
    pub queue_wait_ms: u64,
    pub elapsed_ms: u64,
    pub committed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensMutationReceipt {
    pub mutation_id: String,
    pub subject: String,
    pub intent_digest: String,
    pub revision: i64,
    pub seq: i64,
    pub result: Value,
    pub committed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensChangeEvent {
    pub seq: i64,
    pub subject: String,
    pub revision: i64,
    pub operation: String,
    pub mutation_id: String,
    pub committed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LensChangesPage {
    pub gap: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub events: Vec<LensChangeEvent>,
    pub next_seq: i64,
    pub latest_seq: i64,
    pub current_revision: i64,
}

#[derive(Debug, Clone)]
pub enum LensChangeSignal {
    Committed {
        event: LensChangeEvent,
        caller_principal: String,
        visibility: LensChangeVisibility,
    },
}

/// Narrow, database-agnostic storage interface for the first-class Lens store.
///
/// Implementations may be embedded (default: [`SqliteLensStore`]) or remote/served without
/// changing any caller, daemon IPC route, Gateway route, or client code.
pub trait LensStoreBackend: Send + Sync {
    fn read(
        &self,
        req: LensReadRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LensReadResult, LensStoreError>> + Send + '_>,
    >;

    fn batch(
        &self,
        req: LensBatchRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LensBatchResult, LensStoreError>> + Send + '_>,
    >;

    fn receipt(
        &self,
        caller_principal: String,
        mutation_id: String,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<LensMutationReceipt>, LensStoreError>>
                + Send
                + '_,
        >,
    >;

    fn changes(
        &self,
        caller_principal: String,
        subject: Option<String>,
        after_seq: i64,
        limit: usize,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LensChangesPage, LensStoreError>> + Send + '_>,
    >;

    fn subscribe_changes(&self) -> broadcast::Receiver<LensChangeSignal>;
}

/// Validate a user table, column, or index identifier: strictly `^[a-z][a-z0-9_]{0,63}$` and
/// never prefixed with `_` or `sqlite_`, preventing access to internal metadata tables or
/// SQL injection.
pub fn validate_lens_ident(ident: &str, label: &str) -> Result<(), LensStoreError> {
    let bytes = ident.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err(LensStoreError::Invalid(format!(
            "{label} '{ident}' must be 1..=64 ASCII characters"
        )));
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(LensStoreError::Invalid(format!(
            "{label} '{ident}' must start with a lowercase ASCII letter"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
    {
        return Err(LensStoreError::Invalid(format!(
            "{label} '{ident}' may only contain [a-z0-9_]"
        )));
    }
    if ident.starts_with("sqlite_") {
        return Err(LensStoreError::Invalid(format!(
            "{label} '{ident}' uses reserved prefix"
        )));
    }
    Ok(())
}

/// Default embedded SQLite implementation of [`LensStoreBackend`].
pub struct SqliteLensStore {
    db_path: PathBuf,
    read_semaphore: Arc<Semaphore>,
    queue: Arc<(Mutex<WriterQueue>, Condvar)>,
    change_tx: broadcast::Sender<LensChangeSignal>,
    writer_thread: Mutex<Option<JoinHandle<()>>>,
}

enum WriterCmd {
    Batch {
        req: LensBatchRequest,
        enqueued_at: Instant,
        reply: oneshot::Sender<Result<LensBatchResult, LensStoreError>>,
    },
}

struct WriterQueue {
    items: VecDeque<WriterCmd>,
    shutdown: bool,
}

impl SqliteLensStore {
    pub fn open(db_path: impl Into<PathBuf>) -> Result<Arc<Self>, LensStoreError> {
        Self::open_with_retention(
            db_path,
            DEFAULT_LENS_CHANGE_LOG_RETENTION,
            DEFAULT_LENS_RECEIPT_RETENTION,
        )
    }

    pub fn open_with_retention(
        db_path: impl Into<PathBuf>,
        change_log_retention: i64,
        receipt_retention: i64,
    ) -> Result<Arc<Self>, LensStoreError> {
        let db_path = db_path.into();
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| LensStoreError::Backend(format!("create lens store dir: {e}")))?;
        }
        let queue = Arc::new((
            Mutex::new(WriterQueue {
                items: VecDeque::new(),
                shutdown: false,
            }),
            Condvar::new(),
        ));
        let (change_tx, _) = broadcast::channel::<LensChangeSignal>(1024);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), LensStoreError>>();

        let thread_path = db_path.clone();
        let thread_queue = queue.clone();
        let thread_change_tx = change_tx.clone();
        let change_keep = change_log_retention.max(1);
        let receipt_keep = receipt_retention.max(1);

        let handle = thread::Builder::new()
            .name("nexus-lens-store-writer".into())
            .spawn(move || {
                let raw = match open_sqlite(&thread_path, false) {
                    Ok(conn) => {
                        if let Err(err) =
                            ensure_internal_tables(conn).and_then(|()| apply_backend_schemas(conn))
                        {
                            unsafe {
                                ffi::sqlite3_close_v2(conn);
                            }
                            let _ = ready_tx.send(Err(err));
                            return;
                        }
                        let _ = ready_tx.send(Ok(()));
                        conn
                    }
                    Err(err) => {
                        let _ = ready_tx.send(Err(err));
                        return;
                    }
                };
                run_writer_loop(
                    raw,
                    thread_queue,
                    thread_change_tx,
                    change_keep,
                    receipt_keep,
                );
                unsafe {
                    ffi::sqlite3_close_v2(raw);
                }
            })
            .map_err(|e| LensStoreError::Backend(format!("spawn lens writer thread: {e}")))?;

        ready_rx
            .recv()
            .map_err(|e| LensStoreError::Backend(format!("lens writer startup failed: {e}")))??;

        Ok(Arc::new(Self {
            db_path,
            read_semaphore: Arc::new(Semaphore::new(MAX_LENS_CONCURRENT_READS)),
            queue,
            change_tx,
            writer_thread: Mutex::new(Some(handle)),
        }))
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }
}

impl Drop for SqliteLensStore {
    fn drop(&mut self) {
        {
            let (lock, cv) = &*self.queue;
            let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
            guard.shutdown = true;
            cv.notify_all();
        }
        if let Some(handle) = self
            .writer_thread
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            let _ = handle.join();
        }
    }
}

impl LensStoreBackend for SqliteLensStore {
    fn read(
        &self,
        req: LensReadRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LensReadResult, LensStoreError>> + Send + '_>,
    > {
        Box::pin(async move {
            validate_read_request(&req)?;
            let _permit = tokio::time::timeout(
                READ_PERMIT_TIMEOUT,
                self.read_semaphore.clone().acquire_owned(),
            )
            .await
            .map_err(|_| LensStoreError::RateLimited("lens store read pool saturated".into()))?
            .map_err(|_| LensStoreError::Backend("lens read semaphore closed".into()))?;

            let db_path = self.db_path.clone();
            tokio::task::spawn_blocking(move || {
                let raw = open_sqlite(&db_path, true)?;
                let res = execute_read(raw, &req);
                unsafe {
                    ffi::sqlite3_close_v2(raw);
                }
                res
            })
            .await
            .map_err(|e| LensStoreError::Backend(format!("lens read worker panicked: {e}")))?
        })
    }

    fn batch(
        &self,
        req: LensBatchRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LensBatchResult, LensStoreError>> + Send + '_>,
    > {
        Box::pin(async move {
            validate_batch_request(&req)?;
            let (tx, rx) = oneshot::channel();
            {
                let (lock, cv) = &*self.queue;
                let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
                if guard.shutdown {
                    return Err(LensStoreError::Backend(
                        "lens store writer shut down".into(),
                    ));
                }
                if guard.items.len() >= MAX_LENS_WRITER_QUEUE_DEPTH {
                    return Err(LensStoreError::ResourceExhausted(
                        "lens store writer queue is full".into(),
                    ));
                }
                guard.items.push_back(WriterCmd::Batch {
                    req,
                    enqueued_at: Instant::now(),
                    reply: tx,
                });
                cv.notify_one();
            }
            rx.await
                .map_err(|_| LensStoreError::Backend("lens writer dropped response".into()))?
        })
    }

    fn receipt(
        &self,
        caller_principal: String,
        mutation_id: String,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<LensMutationReceipt>, LensStoreError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            if mutation_id.is_empty() || mutation_id.len() > MAX_LENS_MUTATION_ID_BYTES {
                return Err(LensStoreError::Invalid("invalid mutationId".into()));
            }
            let _permit = tokio::time::timeout(
                READ_PERMIT_TIMEOUT,
                self.read_semaphore.clone().acquire_owned(),
            )
            .await
            .map_err(|_| LensStoreError::RateLimited("lens store read pool saturated".into()))?
            .map_err(|_| LensStoreError::Backend("lens read semaphore closed".into()))?;

            let db_path = self.db_path.clone();
            tokio::task::spawn_blocking(move || {
                let raw = open_sqlite(&db_path, true)?;
                let res = read_receipt_for_caller(raw, &caller_principal, &mutation_id);
                unsafe {
                    ffi::sqlite3_close_v2(raw);
                }
                res
            })
            .await
            .map_err(|e| LensStoreError::Backend(format!("lens receipt worker panicked: {e}")))?
        })
    }

    fn changes(
        &self,
        caller_principal: String,
        subject: Option<String>,
        after_seq: i64,
        limit: usize,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LensChangesPage, LensStoreError>> + Send + '_>,
    > {
        Box::pin(async move {
            if let Some(ref s) = subject {
                if s.len() > MAX_LENS_SUBJECT_BYTES {
                    return Err(LensStoreError::Invalid("subject too long".into()));
                }
            }
            let _permit = tokio::time::timeout(
                READ_PERMIT_TIMEOUT,
                self.read_semaphore.clone().acquire_owned(),
            )
            .await
            .map_err(|_| LensStoreError::RateLimited("lens store read pool saturated".into()))?
            .map_err(|_| LensStoreError::Backend("lens read semaphore closed".into()))?;

            let bounded_limit = limit.clamp(1, MAX_LENS_CHANGES_LIMIT);
            let db_path = self.db_path.clone();
            tokio::task::spawn_blocking(move || {
                let raw = open_sqlite(&db_path, true)?;
                let res = read_changes_page(
                    raw,
                    &caller_principal,
                    subject.as_deref(),
                    after_seq.max(0),
                    bounded_limit,
                );
                unsafe {
                    ffi::sqlite3_close_v2(raw);
                }
                res
            })
            .await
            .map_err(|e| LensStoreError::Backend(format!("lens changes worker panicked: {e}")))?
        })
    }

    fn subscribe_changes(&self) -> broadcast::Receiver<LensChangeSignal> {
        self.change_tx.subscribe()
    }
}

fn validate_filters(filters: &[LensFilter]) -> Result<(), LensStoreError> {
    if filters.len() > 32 {
        return Err(LensStoreError::Invalid("too many filter predicates".into()));
    }
    for f in filters {
        validate_lens_ident(&f.col, "filter column")?;
        match f.op {
            LensFilterOp::IsNull | LensFilterOp::IsNotNull => {}
            LensFilterOp::In => match &f.value {
                Some(Value::Array(arr)) if !arr.is_empty() && arr.len() <= 256 => {}
                _ => {
                    return Err(LensStoreError::Invalid(format!(
                        "filter 'in' on '{}' requires a non-empty array (<= 256 items)",
                        f.col
                    )));
                }
            },
            _ => {
                if f.value.is_none() {
                    return Err(LensStoreError::Invalid(format!(
                        "filter on '{}' requires a value",
                        f.col
                    )));
                }
            }
        }
    }
    Ok(())
}

fn validate_read_request(req: &LensReadRequest) -> Result<(), LensStoreError> {
    validate_lens_ident(&req.table, "table")?;
    for c in &req.columns {
        validate_lens_ident(c, "column")?;
    }
    validate_filters(&req.filter)?;
    for o in &req.order_by {
        validate_lens_ident(&o.col, "orderBy column")?;
    }
    if let Some(ref s) = req.subject {
        if s.len() > MAX_LENS_SUBJECT_BYTES {
            return Err(LensStoreError::Invalid("subject exceeds max length".into()));
        }
    }
    Ok(())
}

fn validate_batch_request(req: &LensBatchRequest) -> Result<(), LensStoreError> {
    if req.subject.is_empty() || req.subject.len() > MAX_LENS_SUBJECT_BYTES {
        return Err(LensStoreError::Invalid(format!(
            "subject must be 1..={MAX_LENS_SUBJECT_BYTES} bytes"
        )));
    }
    if req.mutation_id.is_empty() || req.mutation_id.len() > MAX_LENS_MUTATION_ID_BYTES {
        return Err(LensStoreError::Invalid(format!(
            "mutationId must be 1..={MAX_LENS_MUTATION_ID_BYTES} bytes"
        )));
    }
    if req.operations.is_empty() || req.operations.len() > MAX_LENS_BATCH_OPS {
        return Err(LensStoreError::Invalid(format!(
            "batch must contain 1..={MAX_LENS_BATCH_OPS} operations"
        )));
    }
    let mut remaining = MAX_LENS_BATCH_ROWS;
    for (idx, op) in req.operations.iter().enumerate() {
        validate_lens_ident(&op.table, "table")?;
        validate_filters(&op.filter)?;
        for col in &op.conflict_columns {
            validate_lens_ident(col, "conflict column")?;
        }
        if let Some(rows) = &op.rows {
            if !matches!(op.op, LensWriteOpKind::Insert | LensWriteOpKind::Upsert)
                || op.row.is_some()
                || rows.is_empty()
            {
                return Err(LensStoreError::Invalid(format!(
                    "operation {idx} requires non-empty rows instead of row on insert or upsert"
                )));
            }
        }
        let count = op
            .rows
            .as_ref()
            .map_or(usize::from(op.row.is_some()), Vec::len);
        remaining = remaining.checked_sub(count).ok_or_else(|| {
            LensStoreError::Invalid(format!("batch exceeds {MAX_LENS_BATCH_ROWS} rows"))
        })?;
        for row in op.row.iter().chain(op.rows.iter().flatten()) {
            if row.is_empty() {
                return Err(LensStoreError::Invalid(format!(
                    "operation {idx} has an empty row"
                )));
            }
            for k in row.keys() {
                validate_lens_ident(k, "row column")?;
            }
        }
        if let Some(ref set) = op.set {
            for k in set.keys() {
                validate_lens_ident(k, "set column")?;
            }
        }
        match op.op {
            LensWriteOpKind::Insert | LensWriteOpKind::Upsert => {
                if op.row.is_none() && op.rows.is_none() {
                    return Err(LensStoreError::Invalid(format!(
                        "operation {idx} ({:?}) requires non-empty 'row' or 'rows'",
                        op.op
                    )));
                }
            }
            LensWriteOpKind::Update => {
                if op.set.as_ref().is_none_or(Map::is_empty) {
                    return Err(LensStoreError::Invalid(format!(
                        "operation {idx} (update) requires non-empty 'set'"
                    )));
                }
            }
            LensWriteOpKind::Delete => {}
        }
        if let Some(ref exp) = op.expect_changes {
            if let (Some(min), Some(max)) = (exp.min, exp.max) {
                if min > max {
                    return Err(LensStoreError::Invalid(format!(
                        "operation {idx} expectChanges.min > max"
                    )));
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Internal SQLite backend implementation (strictly private to this module)
// ---------------------------------------------------------------------------

struct StmtGuard(*mut ffi::sqlite3_stmt);
impl Drop for StmtGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                ffi::sqlite3_finalize(self.0);
            }
        }
    }
}

#[derive(Clone)]
enum SqlVal {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

fn json_to_sql_val(v: &Value) -> Result<SqlVal, LensStoreError> {
    match v {
        Value::Null => Ok(SqlVal::Null),
        Value::Bool(b) => Ok(SqlVal::Int(if *b { 1 } else { 0 })),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(SqlVal::Int(i))
            } else if let Some(f) = n.as_f64().filter(|f| f.is_finite()) {
                Ok(SqlVal::Real(f))
            } else {
                Err(LensStoreError::Invalid("unsupported numeric value".into()))
            }
        }
        Value::String(s) => Ok(SqlVal::Text(s.clone())),
        Value::Object(map) if map.len() == 1 && map.contains_key("$blobBase64") => {
            let b64 = map
                .get("$blobBase64")
                .and_then(Value::as_str)
                .ok_or_else(|| LensStoreError::Invalid("$blobBase64 must be a string".into()))?;
            let bytes = URL_SAFE_NO_PAD
                .decode(b64)
                .map_err(|e| LensStoreError::Invalid(format!("invalid $blobBase64: {e}")))?;
            Ok(SqlVal::Blob(bytes))
        }
        other => {
            let s = serde_json::to_string(other)
                .map_err(|e| LensStoreError::Invalid(format!("serialize json value: {e}")))?;
            Ok(SqlVal::Text(s))
        }
    }
}

fn open_sqlite(path: &Path, readonly: bool) -> Result<*mut ffi::sqlite3, LensStoreError> {
    let path_str = path
        .to_str()
        .ok_or_else(|| LensStoreError::Backend("non-UTF-8 lens store path".into()))?;
    let c_path = CString::new(path_str)
        .map_err(|_| LensStoreError::Backend("NUL byte in lens store path".into()))?;
    let mut raw: *mut ffi::sqlite3 = ptr::null_mut();
    let flags = if readonly {
        ffi::SQLITE_OPEN_READONLY | ffi::SQLITE_OPEN_NOMUTEX
    } else {
        ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_NOMUTEX
    };
    let rc = unsafe { ffi::sqlite3_open_v2(c_path.as_ptr(), &mut raw, flags, ptr::null()) };
    if rc != ffi::SQLITE_OK || raw.is_null() {
        let msg = if raw.is_null() {
            format!("sqlite open failed (rc={rc})")
        } else {
            let m = last_err(raw);
            unsafe {
                ffi::sqlite3_close_v2(raw);
            }
            m
        };
        return Err(LensStoreError::Backend(msg));
    }
    let pragmas: &[&str] = if readonly {
        &["PRAGMA busy_timeout = 5000;", "PRAGMA query_only = ON;"]
    } else {
        &[
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "PRAGMA busy_timeout = 5000;",
            "PRAGMA foreign_keys = ON;",
        ]
    };
    for p in pragmas {
        if let Err(e) = exec_sql_retry(raw, p) {
            unsafe {
                ffi::sqlite3_close_v2(raw);
            }
            return Err(e);
        }
    }
    Ok(raw)
}

fn last_err(raw: *mut ffi::sqlite3) -> String {
    unsafe {
        let p = ffi::sqlite3_errmsg(raw);
        if p.is_null() {
            "unknown storage error".into()
        } else {
            CStr::from_ptr(p).to_string_lossy().into_owned()
        }
    }
}

fn exec_sql_retry(raw: *mut ffi::sqlite3, sql: &str) -> Result<(), LensStoreError> {
    let c_sql = CString::new(sql).map_err(|_| LensStoreError::Backend("NUL in SQL".into()))?;
    for attempt in 0..=BUSY_RETRY_ATTEMPTS {
        let mut errmsg: *mut c_char = ptr::null_mut();
        let rc =
            unsafe { ffi::sqlite3_exec(raw, c_sql.as_ptr(), None, ptr::null_mut(), &mut errmsg) };
        if rc == ffi::SQLITE_OK {
            return Ok(());
        }
        let msg = if !errmsg.is_null() {
            let s = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
            unsafe {
                ffi::sqlite3_free(errmsg as *mut c_void);
            }
            s
        } else {
            last_err(raw)
        };
        let base = rc & 0xff;
        if (base == ffi::SQLITE_BUSY || base == ffi::SQLITE_LOCKED) && attempt < BUSY_RETRY_ATTEMPTS
        {
            thread::sleep(Duration::from_millis((5u64 << attempt.min(3)).min(50)));
            continue;
        }
        return Err(LensStoreError::Backend(msg));
    }
    unreachable!()
}

fn prepare_stmt(raw: *mut ffi::sqlite3, sql: &str) -> Result<StmtGuard, LensStoreError> {
    let c_sql = CString::new(sql).map_err(|_| LensStoreError::Backend("NUL in SQL".into()))?;
    let mut stmt: *mut ffi::sqlite3_stmt = ptr::null_mut();
    let rc =
        unsafe { ffi::sqlite3_prepare_v2(raw, c_sql.as_ptr(), -1, &mut stmt, ptr::null_mut()) };
    if rc != ffi::SQLITE_OK || stmt.is_null() {
        if !stmt.is_null() {
            unsafe {
                ffi::sqlite3_finalize(stmt);
            }
        }
        return Err(LensStoreError::Backend(last_err(raw)));
    }
    Ok(StmtGuard(stmt))
}

fn bind_vals(
    raw: *mut ffi::sqlite3,
    stmt: *mut ffi::sqlite3_stmt,
    vals: &[SqlVal],
) -> Result<(), LensStoreError> {
    for (idx, v) in vals.iter().enumerate() {
        let pos = (idx + 1) as c_int;
        let rc = match v {
            SqlVal::Null => unsafe { ffi::sqlite3_bind_null(stmt, pos) },
            SqlVal::Int(i) => unsafe { ffi::sqlite3_bind_int64(stmt, pos, *i) },
            SqlVal::Real(f) => unsafe { ffi::sqlite3_bind_double(stmt, pos, *f) },
            SqlVal::Text(s) => unsafe {
                ffi::sqlite3_bind_text(
                    stmt,
                    pos,
                    s.as_ptr() as *const c_char,
                    s.len() as c_int,
                    ffi::SQLITE_TRANSIENT(),
                )
            },
            SqlVal::Blob(b) => unsafe {
                ffi::sqlite3_bind_blob(
                    stmt,
                    pos,
                    b.as_ptr() as *const c_void,
                    b.len() as c_int,
                    ffi::SQLITE_TRANSIENT(),
                )
            },
        };
        if rc != ffi::SQLITE_OK {
            return Err(LensStoreError::Backend(last_err(raw)));
        }
    }
    Ok(())
}

fn col_text(stmt: *mut ffi::sqlite3_stmt, idx: c_int) -> String {
    unsafe {
        let p = ffi::sqlite3_column_text(stmt, idx);
        let len = ffi::sqlite3_column_bytes(stmt, idx).max(0) as usize;
        if p.is_null() || len == 0 {
            String::new()
        } else {
            let slice = std::slice::from_raw_parts(p, len);
            String::from_utf8_lossy(slice).into_owned()
        }
    }
}

fn ensure_internal_tables(raw: *mut ffi::sqlite3) -> Result<(), LensStoreError> {
    exec_sql_retry(
        raw,
        "
        CREATE TABLE IF NOT EXISTS _lens_revisions (
            subject TEXT PRIMARY KEY,
            revision INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS _lens_mutation_receipts (
            mutation_id TEXT PRIMARY KEY,
            caller_principal TEXT NOT NULL,
            subject TEXT NOT NULL,
            intent_digest TEXT NOT NULL,
            committed_revision INTEGER NOT NULL,
            seq INTEGER NOT NULL,
            result_json TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS _idx_lens_receipts_prune
            ON _lens_mutation_receipts (created_at_ms, mutation_id);
        CREATE TABLE IF NOT EXISTS _lens_change_log (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            subject TEXT NOT NULL,
            revision INTEGER NOT NULL,
            operation TEXT NOT NULL,
            mutation_id TEXT NOT NULL,
            caller_principal TEXT NOT NULL,
            visibility TEXT NOT NULL,
            committed_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS _idx_lens_change_log_subject_seq
            ON _lens_change_log (subject, seq);
        ",
    )
}

fn query_i64(
    raw: *mut ffi::sqlite3,
    sql: &str,
    vals: &[SqlVal],
) -> Result<Option<i64>, LensStoreError> {
    let stmt = prepare_stmt(raw, sql)?;
    bind_vals(raw, stmt.0, vals)?;
    match unsafe { ffi::sqlite3_step(stmt.0) } {
        ffi::SQLITE_ROW => {
            if unsafe { ffi::sqlite3_column_type(stmt.0, 0) } == ffi::SQLITE_NULL {
                Ok(None)
            } else {
                Ok(Some(unsafe { ffi::sqlite3_column_int64(stmt.0, 0) }))
            }
        }
        ffi::SQLITE_DONE => Ok(None),
        _ => Err(LensStoreError::Backend(last_err(raw))),
    }
}

fn read_subject_rev(raw: *mut ffi::sqlite3, subject: &str) -> Result<i64, LensStoreError> {
    Ok(query_i64(
        raw,
        "SELECT revision FROM _lens_revisions WHERE subject = ?1",
        &[SqlVal::Text(subject.to_string())],
    )?
    .unwrap_or(0))
}

fn read_max_rev(raw: *mut ffi::sqlite3) -> Result<i64, LensStoreError> {
    Ok(query_i64(raw, "SELECT MAX(revision) FROM _lens_revisions", &[])?.unwrap_or(0))
}

fn read_latest_seq(raw: *mut ffi::sqlite3) -> Result<i64, LensStoreError> {
    Ok(query_i64(raw, "SELECT MAX(seq) FROM _lens_change_log", &[])?.unwrap_or(0))
}

fn read_oldest_seq(raw: *mut ffi::sqlite3) -> Result<Option<i64>, LensStoreError> {
    query_i64(raw, "SELECT MIN(seq) FROM _lens_change_log", &[])
}

fn append_where_clause(
    filters: &[LensFilter],
    sql: &mut String,
    vals: &mut Vec<SqlVal>,
) -> Result<(), LensStoreError> {
    if filters.is_empty() {
        return Ok(());
    }
    sql.push_str(" WHERE ");
    for (idx, f) in filters.iter().enumerate() {
        if idx > 0 {
            sql.push_str(" AND ");
        }
        sql.push('"');
        sql.push_str(&f.col);
        sql.push('"');
        match f.op {
            LensFilterOp::IsNull => sql.push_str(" IS NULL"),
            LensFilterOp::IsNotNull => sql.push_str(" IS NOT NULL"),
            LensFilterOp::In => {
                let Some(Value::Array(items)) = &f.value else {
                    return Err(LensStoreError::Invalid("in filter requires array".into()));
                };
                sql.push_str(" IN (");
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        sql.push_str(", ");
                    }
                    vals.push(json_to_sql_val(item)?);
                    sql.push('?');
                    sql.push_str(&vals.len().to_string());
                }
                sql.push(')');
            }
            op => {
                let sym = match op {
                    LensFilterOp::Eq => " = ",
                    LensFilterOp::Ne => " != ",
                    LensFilterOp::Gt => " > ",
                    LensFilterOp::Gte => " >= ",
                    LensFilterOp::Lt => " < ",
                    LensFilterOp::Lte => " <= ",
                    LensFilterOp::Like => " LIKE ",
                    _ => unreachable!(),
                };
                let val = f
                    .value
                    .as_ref()
                    .ok_or_else(|| LensStoreError::Invalid("missing filter value".into()))?;
                vals.push(json_to_sql_val(val)?);
                sql.push_str(sym);
                sql.push('?');
                sql.push_str(&vals.len().to_string());
            }
        }
    }
    Ok(())
}

fn execute_read(
    raw: *mut ffi::sqlite3,
    req: &LensReadRequest,
) -> Result<LensReadResult, LensStoreError> {
    let started = Instant::now();
    exec_sql_retry(raw, "BEGIN DEFERRED;")?;
    let out = (|| {
        let mut sql = String::from("SELECT ");
        if req.columns.is_empty() {
            sql.push('*');
        } else {
            for (i, c) in req.columns.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push('"');
                sql.push_str(c);
                sql.push('"');
            }
        }
        sql.push_str(" FROM \"");
        sql.push_str(&req.table);
        sql.push('"');
        let mut vals = Vec::new();
        append_where_clause(&req.filter, &mut sql, &mut vals)?;
        if !req.order_by.is_empty() {
            sql.push_str(" ORDER BY ");
            for (i, o) in req.order_by.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push('"');
                sql.push_str(if o.col == "insertion_order" {
                    "rowid"
                } else {
                    &o.col
                });
                sql.push('"');
                sql.push_str(match o.dir {
                    LensOrderDir::Asc => " ASC",
                    LensOrderDir::Desc => " DESC",
                });
            }
        }
        let limit = req
            .limit
            .unwrap_or(DEFAULT_LENS_READ_ROWS)
            .clamp(1, MAX_LENS_READ_ROWS);
        vals.push(SqlVal::Int((limit + 1) as i64));
        sql.push_str(" LIMIT ?");
        sql.push_str(&vals.len().to_string());
        if let Some(off) = req.offset {
            vals.push(SqlVal::Int(off as i64));
            sql.push_str(" OFFSET ?");
            sql.push_str(&vals.len().to_string());
        }

        let stmt = prepare_stmt(raw, &sql)?;
        bind_vals(raw, stmt.0, &vals)?;
        let col_count = unsafe { ffi::sqlite3_column_count(stmt.0) };
        let mut col_names = Vec::with_capacity(col_count.max(0) as usize);
        for i in 0..col_count {
            let p = unsafe { ffi::sqlite3_column_name(stmt.0, i) };
            let name = if p.is_null() {
                format!("col_{i}")
            } else {
                unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
            };
            col_names.push(name);
        }

        let mut rows = Vec::new();
        let mut truncated = false;
        loop {
            match unsafe { ffi::sqlite3_step(stmt.0) } {
                ffi::SQLITE_ROW => {
                    if rows.len() >= limit {
                        truncated = true;
                        break;
                    }
                    let mut obj = Map::with_capacity(col_names.len());
                    for (i, name) in col_names.iter().enumerate() {
                        let cidx = i as c_int;
                        let val = match unsafe { ffi::sqlite3_column_type(stmt.0, cidx) } {
                            ffi::SQLITE_NULL => Value::Null,
                            ffi::SQLITE_INTEGER => {
                                json!(unsafe { ffi::sqlite3_column_int64(stmt.0, cidx) })
                            }
                            ffi::SQLITE_FLOAT => {
                                json!(unsafe { ffi::sqlite3_column_double(stmt.0, cidx) })
                            }
                            ffi::SQLITE_TEXT => Value::String(col_text(stmt.0, cidx)),
                            ffi::SQLITE_BLOB => {
                                let p = unsafe { ffi::sqlite3_column_blob(stmt.0, cidx) };
                                let len = unsafe { ffi::sqlite3_column_bytes(stmt.0, cidx) }.max(0)
                                    as usize;
                                let bytes = if p.is_null() || len == 0 {
                                    &[][..]
                                } else {
                                    unsafe { std::slice::from_raw_parts(p as *const u8, len) }
                                };
                                json!({ "$blobBase64": URL_SAFE_NO_PAD.encode(bytes) })
                            }
                            _ => Value::Null,
                        };
                        obj.insert(name.clone(), val);
                    }
                    rows.push(obj);
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(LensStoreError::Backend(last_err(raw))),
            }
        }

        let revision = match req.subject.as_deref() {
            Some(s) => read_subject_rev(raw, s)?,
            None => read_max_rev(raw)?,
        };
        let seq = read_latest_seq(raw)?;
        Ok(LensReadResult {
            rows,
            truncated,
            revision,
            seq,
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    })();
    let _ = exec_sql_retry(raw, "COMMIT;");
    out
}

fn read_receipt_for_caller(
    raw: *mut ffi::sqlite3,
    caller_principal: &str,
    mutation_id: &str,
) -> Result<Option<LensMutationReceipt>, LensStoreError> {
    let stmt = prepare_stmt(
        raw,
        "SELECT caller_principal, subject, intent_digest, committed_revision, seq, result_json, created_at_ms
         FROM _lens_mutation_receipts
         WHERE mutation_id = ?1",
    )?;
    bind_vals(raw, stmt.0, &[SqlVal::Text(mutation_id.to_string())])?;
    match unsafe { ffi::sqlite3_step(stmt.0) } {
        ffi::SQLITE_ROW => {
            let stored_caller = col_text(stmt.0, 0);
            if stored_caller != caller_principal {
                return Err(LensStoreError::Forbidden(
                    "mutation receipt belongs to a different caller".into(),
                ));
            }
            let subject = col_text(stmt.0, 1);
            let intent_digest = col_text(stmt.0, 2);
            let revision = unsafe { ffi::sqlite3_column_int64(stmt.0, 3) };
            let seq = unsafe { ffi::sqlite3_column_int64(stmt.0, 4) };
            let result_raw = col_text(stmt.0, 5);
            let committed_at_ms = unsafe { ffi::sqlite3_column_int64(stmt.0, 6) };
            let result = serde_json::from_str(&result_raw).unwrap_or(Value::Null);
            Ok(Some(LensMutationReceipt {
                mutation_id: mutation_id.to_string(),
                subject,
                intent_digest,
                revision,
                seq,
                result,
                committed_at_ms,
            }))
        }
        ffi::SQLITE_DONE => Ok(None),
        _ => Err(LensStoreError::Backend(last_err(raw))),
    }
}

fn read_changes_page(
    raw: *mut ffi::sqlite3,
    caller_principal: &str,
    subject: Option<&str>,
    after_seq: i64,
    limit: usize,
) -> Result<LensChangesPage, LensStoreError> {
    exec_sql_retry(raw, "BEGIN DEFERRED;")?;
    let out = (|| {
        let latest_seq = read_latest_seq(raw)?;
        let oldest_seq = read_oldest_seq(raw)?;
        let current_revision = match subject {
            Some(s) => read_subject_rev(raw, s)?,
            None => read_max_rev(raw)?,
        };
        if after_seq > latest_seq {
            return Ok(LensChangesPage {
                gap: true,
                reason: Some("cursor_ahead".into()),
                events: Vec::new(),
                next_seq: latest_seq,
                latest_seq,
                current_revision,
            });
        }
        if let Some(oldest) = oldest_seq {
            if after_seq < oldest.saturating_sub(1) {
                return Ok(LensChangesPage {
                    gap: true,
                    reason: Some("cursor_behind".into()),
                    events: Vec::new(),
                    next_seq: latest_seq,
                    latest_seq,
                    current_revision,
                });
            }
        }
        let (sql, vals) = match subject {
            Some(sub) => (
                "SELECT seq, subject, revision, operation, mutation_id, committed_at_ms
                 FROM _lens_change_log
                 WHERE seq > ?1
                   AND subject = ?2
                   AND (visibility = 'shared' OR caller_principal = ?3)
                 ORDER BY seq ASC
                 LIMIT ?4",
                vec![
                    SqlVal::Int(after_seq),
                    SqlVal::Text(sub.to_string()),
                    SqlVal::Text(caller_principal.to_string()),
                    SqlVal::Int(limit as i64),
                ],
            ),
            None => (
                "SELECT seq, subject, revision, operation, mutation_id, committed_at_ms
                 FROM _lens_change_log
                 WHERE seq > ?1
                   AND (visibility = 'shared' OR caller_principal = ?2)
                 ORDER BY seq ASC
                 LIMIT ?3",
                vec![
                    SqlVal::Int(after_seq),
                    SqlVal::Text(caller_principal.to_string()),
                    SqlVal::Int(limit as i64),
                ],
            ),
        };
        let stmt = prepare_stmt(raw, sql)?;
        bind_vals(raw, stmt.0, &vals)?;
        let mut events = Vec::new();
        loop {
            match unsafe { ffi::sqlite3_step(stmt.0) } {
                ffi::SQLITE_ROW => {
                    events.push(LensChangeEvent {
                        seq: unsafe { ffi::sqlite3_column_int64(stmt.0, 0) },
                        subject: col_text(stmt.0, 1),
                        revision: unsafe { ffi::sqlite3_column_int64(stmt.0, 2) },
                        operation: col_text(stmt.0, 3),
                        mutation_id: col_text(stmt.0, 4),
                        committed_at_ms: unsafe { ffi::sqlite3_column_int64(stmt.0, 5) },
                    });
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(LensStoreError::Backend(last_err(raw))),
            }
        }
        let next_seq = events
            .last()
            .map(|e| e.seq)
            .unwrap_or(after_seq.max(latest_seq));
        Ok(LensChangesPage {
            gap: false,
            reason: None,
            events,
            next_seq,
            latest_seq,
            current_revision,
        })
    })();
    let _ = exec_sql_retry(raw, "COMMIT;");
    out
}

fn check_file_schema(raw: *mut ffi::sqlite3) -> Result<(), LensStoreError> {
    // The unreleased path-keyed store cannot establish continuity of a file.
    // Fail before creating any new file tables or indexes in that store.
    if query_i64(
        raw,
        "SELECT 1 FROM sqlite_master AS t, pragma_table_info(t.name) AS c
         WHERE t.type = 'table' AND t.name IN
            ('file_comment_anchors', 'file_comment_baselines', 'file_change_log', 'file_owners')
         AND c.name = 'path' LIMIT 1",
        &[],
    )?
    .is_some()
    {
        return Err(LensStoreError::Backend(
            "incompatible path-based Lens file schema; file identities require a fresh Lens store"
                .into(),
        ));
    }
    // Fail closed if an existing pre-address store has `comment_entries` without `address`.
    if query_i64(
        raw,
        "SELECT 1 FROM sqlite_master
         WHERE type = 'table' AND name = 'comment_entries'
           AND NOT EXISTS (
               SELECT 1 FROM pragma_table_info('comment_entries') WHERE name = 'address'
           )
         LIMIT 1",
        &[],
    )?
    .is_some()
    {
        return Err(LensStoreError::Backend(
            "incompatible pre-address Lens threads schema; comment_entries.address requires a fresh Lens store"
                .into(),
        ));
    }
    Ok(())
}

fn apply_backend_schemas(raw: *mut ffi::sqlite3) -> Result<(), LensStoreError> {
    exec_sql_retry(raw, "BEGIN IMMEDIATE;")?;
    match check_file_schema(raw)
        .and_then(|()| exec_sql_retry(raw, SQLITE_THREADS_SCHEMA_SQL))
        .and_then(|()| exec_sql_retry(raw, SQLITE_REVIEWS_SCHEMA_SQL))
    {
        Ok(()) => exec_sql_retry(raw, "COMMIT;"),
        Err(err) => {
            let _ = exec_sql_retry(raw, "ROLLBACK;");
            Err(err)
        }
    }
}

fn execute_write_op(raw: *mut ffi::sqlite3, op: &LensWriteOp) -> Result<u64, LensStoreError> {
    // Keep every row inside execute_batch's transaction and its rollback path.
    // Per-row binding also avoids a dependency on a backend parameter limit.
    if let Some(rows) = &op.rows {
        return rows.iter().try_fold(0, |total, row| {
            execute_one_write(raw, op, Some(row)).map(|n| total + n)
        });
    }
    execute_one_write(raw, op, op.row.as_ref())
}

fn execute_one_write(
    raw: *mut ffi::sqlite3,
    op: &LensWriteOp,
    row: Option<&Map<String, Value>>,
) -> Result<u64, LensStoreError> {
    let mut vals = Vec::new();
    let mut sql = String::new();
    match op.op {
        LensWriteOpKind::Insert | LensWriteOpKind::Upsert => {
            let row = row.ok_or_else(|| LensStoreError::Invalid("missing row".into()))?;
            let sorted: BTreeMap<&String, &Value> = row.iter().collect();
            let cols: Vec<String> = sorted.keys().map(|k| format!("\"{k}\"")).collect();
            let mut placeholders = Vec::with_capacity(sorted.len());
            for v in sorted.values() {
                vals.push(json_to_sql_val(v)?);
                placeholders.push(format!("?{}", vals.len()));
            }
            sql.push_str("INSERT INTO \"");
            sql.push_str(&op.table);
            sql.push_str("\" (");
            sql.push_str(&cols.join(", "));
            sql.push_str(") VALUES (");
            sql.push_str(&placeholders.join(", "));
            sql.push(')');
            if op.op == LensWriteOpKind::Upsert {
                if !op.conflict_columns.is_empty() {
                    let conf: Vec<String> = op
                        .conflict_columns
                        .iter()
                        .map(|c| format!("\"{c}\""))
                        .collect();
                    let updates: Vec<String> = sorted
                        .keys()
                        .filter(|k| !op.conflict_columns.iter().any(|c| c == **k))
                        .map(|k| format!("\"{k}\" = excluded.\"{k}\""))
                        .collect();
                    sql.push_str(" ON CONFLICT (");
                    sql.push_str(&conf.join(", "));
                    if updates.is_empty() {
                        sql.push_str(") DO NOTHING");
                    } else {
                        sql.push_str(") DO UPDATE SET ");
                        sql.push_str(&updates.join(", "));
                    }
                } else {
                    sql = sql.replacen("INSERT INTO", "INSERT OR REPLACE INTO", 1);
                }
            }
        }
        LensWriteOpKind::Update => {
            let set = op
                .set
                .as_ref()
                .ok_or_else(|| LensStoreError::Invalid("missing set".into()))?;
            let sorted: BTreeMap<&String, &Value> = set.iter().collect();
            sql.push_str("UPDATE \"");
            sql.push_str(&op.table);
            sql.push_str("\" SET ");
            for (i, (k, v)) in sorted.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                vals.push(json_to_sql_val(v)?);
                sql.push('"');
                sql.push_str(k);
                sql.push_str("\" = ?");
                sql.push_str(&vals.len().to_string());
            }
            append_where_clause(&op.filter, &mut sql, &mut vals)?;
        }
        LensWriteOpKind::Delete => {
            sql.push_str("DELETE FROM \"");
            sql.push_str(&op.table);
            sql.push('"');
            append_where_clause(&op.filter, &mut sql, &mut vals)?;
        }
    }

    let stmt = prepare_stmt(raw, &sql)?;
    bind_vals(raw, stmt.0, &vals)?;
    let rc = unsafe { ffi::sqlite3_step(stmt.0) };
    if rc != ffi::SQLITE_DONE {
        let base = rc & 0xff;
        let msg = last_err(raw);
        drop(stmt);
        if base == ffi::SQLITE_CONSTRAINT || base == ffi::SQLITE_ABORT {
            let is_ref_counter_unique = op.table == "ref_counters"
                && op.op == LensWriteOpKind::Insert
                && base == ffi::SQLITE_CONSTRAINT
                && (msg.contains("UNIQUE constraint failed: ref_counters.name")
                    || msg.contains("PRIMARY KEY constraint failed"));
            if is_ref_counter_unique {
                return Err(LensStoreError::Conflict {
                    kind: "ref_counter_conflict",
                    message: msg,
                    data: Some(json!({
                        "table": op.table,
                        "cause": "unique_name",
                    })),
                });
            }
            if op.table == "file_identities"
                && is_file_identity_location_collision(raw, op, row, base, &msg)?
            {
                return Err(LensStoreError::Conflict {
                    kind: "file_identity_conflict",
                    message: msg,
                    data: Some(json!({
                        "table": op.table,
                        "cause": "location_conflict",
                    })),
                });
            }
            return Err(LensStoreError::Conflict {
                kind: "constraint_violation",
                message: msg,
                data: None,
            });
        }
        return Err(LensStoreError::Backend(msg));
    }
    let changes = unsafe { ffi::sqlite3_changes64(raw) }.max(0) as u64;
    Ok(changes)
}

fn is_valid_file_identity_id(id: &str) -> bool {
    id.len() == 37
        && id.starts_with("file_")
        && id[5..]
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_file_identity_location_collision(
    raw: *mut ffi::sqlite3,
    op: &LensWriteOp,
    row: Option<&Map<String, Value>>,
    base: c_int,
    msg: &str,
) -> Result<bool, LensStoreError> {
    if base == ffi::SQLITE_CONSTRAINT && msg.contains("idx_file_identities_location") {
        return Ok(true);
    }
    if op.op == LensWriteOpKind::Update
        && msg.contains("an unscoped file cannot share a location with another identity")
    {
        return Ok(true);
    }
    if matches!(op.op, LensWriteOpKind::Insert | LensWriteOpKind::Upsert)
        && msg.contains("expected a new file identity and available location")
    {
        let Some(row) = row else {
            return Ok(false);
        };
        if row.get("revision").and_then(Value::as_i64) != Some(1) {
            return Ok(false);
        }
        let Some(file_id) = row.get("file_id").and_then(Value::as_str) else {
            return Ok(false);
        };
        if !is_valid_file_identity_id(file_id) {
            return Ok(false);
        }
        let Some(path) = row
            .get("path")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return Ok(false);
        };
        let _ = path;
        let Some(location) = row
            .get("location")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return Ok(false);
        };
        let project_sql = match row.get("project_id") {
            None | Some(Value::Null) => SqlVal::Null,
            Some(Value::String(s)) if !s.is_empty() => SqlVal::Text(s.clone()),
            _ => return Ok(false),
        };
        let id_exists = query_i64(
            raw,
            "SELECT 1 FROM file_identities WHERE file_id = ?1 LIMIT 1",
            &[SqlVal::Text(file_id.to_string())],
        )?
        .is_some();
        if id_exists {
            return Ok(false);
        }
        let loc_exists = query_i64(
            raw,
            "SELECT 1 FROM file_identities
             WHERE location = ?1
               AND (project_id IS NULL OR ?2 IS NULL OR project_id = ?2)
             LIMIT 1",
            &[SqlVal::Text(location.to_string()), project_sql],
        )?
        .is_some();
        return Ok(loc_exists);
    }
    Ok(false)
}

fn execute_batch(
    raw: *mut ffi::sqlite3,
    req: &LensBatchRequest,
    queue_wait_ms: u64,
    change_keep: i64,
    receipt_keep: i64,
) -> Result<LensBatchResult, LensStoreError> {
    let started = Instant::now();
    exec_sql_retry(raw, "BEGIN IMMEDIATE;")?;

    // 1. Check mutationId receipt inside write txn.
    let existing =
        (|| -> Result<Option<(String, String, String, i64, i64, String, i64)>, LensStoreError> {
            let stmt = prepare_stmt(
            raw,
            "SELECT caller_principal, subject, intent_digest, committed_revision, seq, result_json, created_at_ms
             FROM _lens_mutation_receipts WHERE mutation_id = ?1",
        )?;
            bind_vals(raw, stmt.0, &[SqlVal::Text(req.mutation_id.clone())])?;
            match unsafe { ffi::sqlite3_step(stmt.0) } {
                ffi::SQLITE_ROW => Ok(Some((
                    col_text(stmt.0, 0),
                    col_text(stmt.0, 1),
                    col_text(stmt.0, 2),
                    unsafe { ffi::sqlite3_column_int64(stmt.0, 3) },
                    unsafe { ffi::sqlite3_column_int64(stmt.0, 4) },
                    col_text(stmt.0, 5),
                    unsafe { ffi::sqlite3_column_int64(stmt.0, 6) },
                ))),
                ffi::SQLITE_DONE => Ok(None),
                _ => Err(LensStoreError::Backend(last_err(raw))),
            }
        })();

    match existing {
        Err(err) => {
            let _ = exec_sql_retry(raw, "ROLLBACK;");
            return Err(err);
        }
        Ok(Some((
            stored_caller,
            stored_subject,
            stored_digest,
            rev,
            seq,
            result_raw,
            created_ms,
        ))) => {
            let _ = exec_sql_retry(raw, "ROLLBACK;");
            if stored_caller != req.caller_principal {
                return Err(LensStoreError::Forbidden(
                    "mutationId belongs to a different caller".into(),
                ));
            }
            if stored_subject != req.subject || stored_digest != req.intent_digest {
                return Err(LensStoreError::Conflict {
                    kind: "mutation_id_conflict",
                    message: "mutationId was already committed for a different subject or intent"
                        .into(),
                    data: None,
                });
            }
            let receipt = LensMutationReceipt {
                mutation_id: req.mutation_id.clone(),
                subject: stored_subject,
                intent_digest: stored_digest,
                revision: rev,
                seq,
                result: serde_json::from_str(&result_raw).unwrap_or(Value::Null),
                committed_at_ms: created_ms,
            };
            return Err(LensStoreError::Conflict {
                kind: "duplicate_mutation_id",
                message: format!("mutationId '{}' was already committed", req.mutation_id),
                data: Some(json!({ "receipt": receipt })),
            });
        }
        Ok(None) => {}
    }

    // 2. Check revision predicate.
    let current_rev = match read_subject_rev(raw, &req.subject) {
        Ok(r) => r,
        Err(err) => {
            let _ = exec_sql_retry(raw, "ROLLBACK;");
            return Err(err);
        }
    };
    if let Some(expected) = req.expected_revision {
        if expected != current_rev {
            let _ = exec_sql_retry(raw, "ROLLBACK;");
            return Err(LensStoreError::Conflict {
                kind: "stale_revision",
                message: format!(
                    "stale revision for subject '{}': expected {}, actual {}",
                    req.subject, expected, current_rev
                ),
                data: Some(json!({ "expected": expected, "actual": current_rev })),
            });
        }
    }

    // 3. Execute structured write operations & enforce expected-change assertions.
    let mut operation_changes = Vec::with_capacity(req.operations.len());
    for (idx, op) in req.operations.iter().enumerate() {
        let changes = match execute_write_op(raw, op) {
            Ok(c) => c,
            Err(mut err) => {
                let _ = exec_sql_retry(raw, "ROLLBACK;");
                if let LensStoreError::Conflict {
                    kind: "ref_counter_conflict" | "file_identity_conflict",
                    data: Some(Value::Object(ref mut map)),
                    ..
                } = err
                {
                    map.insert("operationIndex".to_string(), json!(idx));
                }
                return Err(err);
            }
        };
        if let Some(ref exp) = op.expect_changes {
            if let Some(min) = exp.min {
                if changes < min {
                    let _ = exec_sql_retry(raw, "ROLLBACK;");
                    if op.table == "ref_counters" && op.op == LensWriteOpKind::Update {
                        return Err(LensStoreError::Conflict {
                            kind: "ref_counter_conflict",
                            message: format!(
                                "operation {idx} ref_counters compare affected {changes} row(s), below required minimum {min}"
                            ),
                            data: Some(json!({
                                "operationIndex": idx,
                                "table": op.table,
                                "cause": "compare_mismatch",
                                "actual": changes,
                                "min": min,
                            })),
                        });
                    }
                    if op.table == "file_identities" && op.op == LensWriteOpKind::Update {
                        return Err(LensStoreError::Conflict {
                            kind: "file_identity_conflict",
                            message: format!(
                                "operation {idx} file_identities compare affected {changes} row(s), below required minimum {min}"
                            ),
                            data: Some(json!({
                                "operationIndex": idx,
                                "table": op.table,
                                "cause": "compare_mismatch",
                                "actual": changes,
                                "min": min,
                            })),
                        });
                    }
                    return Err(LensStoreError::Forbidden(format!(
                        "operation {idx} affected {changes} row(s), below required minimum {min}"
                    )));
                }
            }
            if let Some(max) = exp.max {
                if changes > max {
                    let _ = exec_sql_retry(raw, "ROLLBACK;");
                    return Err(LensStoreError::Conflict {
                        kind: "precondition_failed",
                        message: format!(
                            "operation {idx} affected {changes} row(s), above allowed maximum {max}"
                        ),
                        data: Some(json!({ "operationIndex": idx, "actual": changes, "max": max })),
                    });
                }
            }
        }
        operation_changes.push(changes);
    }

    // 4. Bump revision, append change log, persist receipt, and prune bounded rings.
    let new_rev = current_rev.saturating_add(1);
    let committed_at_ms = nexus_common::now();
    let seq_res: Result<i64, LensStoreError> = (|| {
        let rev_stmt = prepare_stmt(
            raw,
            "INSERT INTO _lens_revisions (subject, revision, updated_at_ms)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(subject) DO UPDATE SET
               revision = excluded.revision,
               updated_at_ms = excluded.updated_at_ms",
        )?;
        bind_vals(
            raw,
            rev_stmt.0,
            &[
                SqlVal::Text(req.subject.clone()),
                SqlVal::Int(new_rev),
                SqlVal::Int(committed_at_ms),
            ],
        )?;
        if unsafe { ffi::sqlite3_step(rev_stmt.0) } != ffi::SQLITE_DONE {
            return Err(LensStoreError::Backend(last_err(raw)));
        }

        let log_stmt = prepare_stmt(
            raw,
            "INSERT INTO _lens_change_log
                (subject, revision, operation, mutation_id, caller_principal, visibility, committed_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )?;
        bind_vals(
            raw,
            log_stmt.0,
            &[
                SqlVal::Text(req.subject.clone()),
                SqlVal::Int(new_rev),
                SqlVal::Text(req.operation_label.clone()),
                SqlVal::Text(req.mutation_id.clone()),
                SqlVal::Text(req.caller_principal.clone()),
                SqlVal::Text(req.visibility.as_str().to_string()),
                SqlVal::Int(committed_at_ms),
            ],
        )?;
        if unsafe { ffi::sqlite3_step(log_stmt.0) } != ffi::SQLITE_DONE {
            return Err(LensStoreError::Backend(last_err(raw)));
        }
        let seq = unsafe { ffi::sqlite3_last_insert_rowid(raw) };

        let result_json = serde_json::to_string(&json!({
            "operationChanges": operation_changes,
        }))
        .unwrap_or_else(|_| "{}".to_string());
        let rcpt_stmt = prepare_stmt(
            raw,
            "INSERT INTO _lens_mutation_receipts
                (mutation_id, caller_principal, subject, intent_digest, committed_revision, seq, result_json, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )?;
        bind_vals(
            raw,
            rcpt_stmt.0,
            &[
                SqlVal::Text(req.mutation_id.clone()),
                SqlVal::Text(req.caller_principal.clone()),
                SqlVal::Text(req.subject.clone()),
                SqlVal::Text(req.intent_digest.clone()),
                SqlVal::Int(new_rev),
                SqlVal::Int(seq),
                SqlVal::Text(result_json),
                SqlVal::Int(committed_at_ms),
            ],
        )?;
        if unsafe { ffi::sqlite3_step(rcpt_stmt.0) } != ffi::SQLITE_DONE {
            return Err(LensStoreError::Backend(last_err(raw)));
        }

        let prune_log = prepare_stmt(
            raw,
            "DELETE FROM _lens_change_log
             WHERE seq <= (
               SELECT seq FROM _lens_change_log
               ORDER BY seq DESC
               LIMIT 1 OFFSET ?1
             )",
        )?;
        bind_vals(raw, prune_log.0, &[SqlVal::Int(change_keep)])?;
        let _ = unsafe { ffi::sqlite3_step(prune_log.0) };

        let prune_rcpts = prepare_stmt(
            raw,
            "DELETE FROM _lens_mutation_receipts
             WHERE mutation_id IN (
               SELECT mutation_id FROM _lens_mutation_receipts
               ORDER BY created_at_ms DESC, mutation_id DESC
               LIMIT -1 OFFSET ?1
             )",
        )?;
        bind_vals(raw, prune_rcpts.0, &[SqlVal::Int(receipt_keep)])?;
        let _ = unsafe { ffi::sqlite3_step(prune_rcpts.0) };

        Ok(seq)
    })();

    let seq = match seq_res {
        Ok(s) => s,
        Err(err) => {
            let _ = exec_sql_retry(raw, "ROLLBACK;");
            return Err(err);
        }
    };

    if let Err(err) = exec_sql_retry(raw, "COMMIT;") {
        let _ = exec_sql_retry(raw, "ROLLBACK;");
        return Err(err);
    }

    Ok(LensBatchResult {
        subject: req.subject.clone(),
        mutation_id: req.mutation_id.clone(),
        revision: new_rev,
        seq,
        operation_changes,
        queue_wait_ms,
        elapsed_ms: started.elapsed().as_millis() as u64,
        committed_at_ms,
    })
}

fn run_writer_loop(
    raw: *mut ffi::sqlite3,
    queue: Arc<(Mutex<WriterQueue>, Condvar)>,
    change_tx: broadcast::Sender<LensChangeSignal>,
    change_keep: i64,
    receipt_keep: i64,
) {
    let (lock, cv) = &*queue;
    loop {
        let cmd = {
            let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
            while guard.items.is_empty() && !guard.shutdown {
                guard = cv.wait(guard).unwrap_or_else(|p| p.into_inner());
            }
            if guard.shutdown && guard.items.is_empty() {
                return;
            }
            guard.items.pop_front()
        };
        let Some(cmd) = cmd else { continue };
        match cmd {
            WriterCmd::Batch {
                req,
                enqueued_at,
                reply,
            } => {
                let wait_ms = enqueued_at.elapsed().as_millis() as u64;
                let res = execute_batch(raw, &req, wait_ms, change_keep, receipt_keep);
                if let Ok(ref committed) = res {
                    let _ = change_tx.send(LensChangeSignal::Committed {
                        event: LensChangeEvent {
                            seq: committed.seq,
                            subject: committed.subject.clone(),
                            revision: committed.revision,
                            operation: req.operation_label.clone(),
                            mutation_id: committed.mutation_id.clone(),
                            committed_at_ms: committed.committed_at_ms,
                        },
                        caller_principal: req.caller_principal.clone(),
                        visibility: req.visibility,
                    });
                }
                let _ = reply.send(res);
            }
        }
    }
}
