//! Dedicated `nexus.db` plugin storage engine: core-first writer queue, per-plugin SQLite
//! authorizer (`sqlite3_set_authorizer`), progress-handler deadlines, per-plugin write budgets,
//! and boot-scoped plugin credentials (`T-1866` Slice 2).
//!
//! Security & isolation invariants:
//! - Plugins never open `nexus.db` directly; they authenticate with a boot-scoped CSPRNG bearer
//!   token minted by the daemon on enable and call daemon storage RPCs (`plugin.db.*`).
//! - Every plugin read and write installs `sqlite3_set_authorizer` scoped strictly to that
//!   plugin's table prefix and its automatically derived read-only grants (`exports` ∩ `consumes`
//!   plus core declared read-only shared views). Cross-plugin writes are denied in 0.3.0.
//! - Every `SQLITE_DENY` is captured without performing I/O inside the C callback and logged via
//!   structured tracing immediately after SQLite unwinds.
//! - All writes to `nexus.db` serialize through one dedicated OS writer thread with a core-first
//!   priority queue, short atomic single-batch transactions (no interactive cross-IPC txns),
//!   per-plugin write budgets, and `sqlite3_progress_handler` wall-clock interrupts.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use libsql_sys::ffi;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;

use crate::daemon_store::{
    CORE_SHARED_READ_VIEWS, GATEWAY_ONLY_PRODUCT_TABLES, PERSISTENT_CONTINUITY_TABLES,
    VOLATILE_TRANSPORT_TABLES,
};
use crate::retention::is_safe_sql_ident;

/// Prefix for boot-scoped plugin database credentials.
pub const PLUGIN_CREDENTIAL_PREFIX: &str = "nx_plg_";

/// Maximum rows returned by a single `plugin.db.query` call.
pub const DEFAULT_MAX_QUERY_ROWS: usize = 1000;
/// Hard ceiling on rows returned by `plugin.db.query`.
pub const HARD_MAX_QUERY_ROWS: usize = 5000;
/// Maximum serialized result bytes from `plugin.db.query` (1 MiB).
pub const MAX_QUERY_RESULT_BYTES: usize = 1024 * 1024;
/// Default read query deadline in milliseconds for standard plugins.
/// Kept at 2000 ms so a fail-closed 5000 ms hook can retry one timed-out read within budget.
pub const DEFAULT_READ_DEADLINE_MS: u64 = 2000;
/// Default read query deadline in milliseconds for privileged plugins (e.g. Gateway).
pub const DEFAULT_READ_DEADLINE_MS_PRIVILEGED: u64 = 2000;
/// Default global cap on combined plugin write-lock hold time per second (ms).
pub const DEFAULT_GLOBAL_PLUGIN_WRITE_MS_PER_SEC: u64 = 400;
/// Maximum concurrent plugin read queries across the entire daemon.
pub const MAX_CONCURRENT_PLUGIN_READS: usize = 32;
/// Maximum concurrent plugin read queries per standard plugin.
pub const MAX_CONCURRENT_READS_PER_PLUGIN: usize = 4;
/// Maximum concurrent plugin read queries per privileged plugin (e.g. Gateway).
pub const MAX_CONCURRENT_READS_PRIVILEGED: usize = 16;
/// Maximum idle read-only SQLite connections retained in `PluginDbEngine`'s read pool.
const MAX_IDLE_READ_CONNS: usize = MAX_CONCURRENT_READS_PRIVILEGED;
/// Maximum concurrent readiness probes (`SELECT 1`) served off the main read-concurrency queue.
const MAX_CONCURRENT_READINESS_PROBES: usize = 2;
/// Bounded wait before failing a readiness probe when both readiness slots are busy.
const READINESS_PROBE_WAIT_TIMEOUT: Duration = Duration::from_millis(250);
/// Default wall-clock deadline for readiness probes (`SELECT 1`).
const READINESS_PROBE_DEADLINE_MS: u64 = 250;
/// Bounded wait before failing a read query when a plugin's read semaphore is momentarily full.
const READ_PERMIT_WAIT_TIMEOUT: Duration = Duration::from_millis(1500);
/// Core writes serviced before yielding one turn to a waiting plugin (anti-starvation).
const CORE_PRIORITY_BURST_BEFORE_YIELD: usize = 8;
/// Maximum denials captured per single SQL call.
const MAX_DENIALS_PER_CALL: usize = 16;

/// Reserved prefixes plugins may never claim in `storage.prefix`.
///
/// Note: `"account_"` and `"identity_"` block core tables (`account_bindings`, `identity_sessions`)
/// while still allowing the plural first-party plugin prefixes `"accounts_"` and `"identities_"`.
/// `"gateway_"` is additionally reserved for `PluginStorageTier::Privileged` only.
pub const RESERVED_PLUGIN_PREFIXES: &[&str] = &[
    "sqlite_",
    "idx_",
    "trg_",
    "vw_",
    "tmp_",
    "temp_",
    "nexus_",
    "core_",
    "bus_",
    "command_",
    "session_",
    "sessions_",
    "agent_",
    "agents_",
    "identity_",
    "routing_",
    "delivery_",
    "remote_",
    "account_",
    "initial_",
    "native_",
    "producer_",
    "retired_",
    "schema_",
    "inbox_",
    "live_",
    "developer_",
    "settled_",
    "stream_",
    "thread_",
    "threads_",
    "topic_",
    "topics_",
    "subscription_",
    "subscriptions_",
    "message_",
    "messages_",
    "reply_",
    "transcript_",
    "notification_",
    "notifications_",
    "project_",
    "projects_",
    "source_",
    "sources_",
    "in_flight_",
    "daemon_",
];

/// Prefixes reserved exclusively for `PluginStorageTier::Privileged` plugins.
pub const PRIVILEGED_ONLY_PREFIXES: &[&str] = &["gateway_"];

/// Explicit core-table deny list derived directly from `daemon_store.rs` authoritative table sets
/// (plus `schema_migrations`), checked unconditionally in the SQLite authorizer and purge helpers.
pub fn is_core_protected_table(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let s = lower.as_str();
    s == "schema_migrations"
        || PERSISTENT_CONTINUITY_TABLES.iter().any(|t| *t == s)
        || VOLATILE_TRANSPORT_TABLES.iter().any(|t| *t == s)
        || GATEWAY_ONLY_PRODUCT_TABLES.iter().any(|t| *t == s)
}

/// Validate a standard plugin table prefix (`^[a-z][a-z0-9_]{1,23}_$`, non-reserved).
pub fn validate_table_prefix(prefix: &str) -> Result<(), PluginDbError> {
    validate_table_prefix_for_tier(prefix, PluginStorageTier::Standard)
}

/// Validate a plugin table prefix for a specific [`PluginStorageTier`].
pub fn validate_table_prefix_for_tier(
    prefix: &str,
    tier: PluginStorageTier,
) -> Result<(), PluginDbError> {
    let bytes = prefix.as_bytes();
    if bytes.len() < 3 || bytes.len() > 25 || !prefix.ends_with('_') {
        return Err(PluginDbError::Invalid(format!(
            "invalid plugin storage prefix '{prefix}': must be 3..=25 lowercase chars ending with '_'"
        )));
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(PluginDbError::Invalid(format!(
            "invalid plugin storage prefix '{prefix}': must start with a lowercase ASCII letter"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
    {
        return Err(PluginDbError::Invalid(format!(
            "invalid plugin storage prefix '{prefix}': only [a-z0-9_] allowed"
        )));
    }
    for reserved in RESERVED_PLUGIN_PREFIXES {
        if prefix.starts_with(reserved) || reserved.starts_with(prefix) {
            return Err(PluginDbError::Invalid(format!(
                "plugin storage prefix '{prefix}' conflicts with reserved prefix '{reserved}'"
            )));
        }
    }
    if tier != PluginStorageTier::Privileged {
        for priv_prefix in PRIVILEGED_ONLY_PREFIXES {
            if prefix.starts_with(priv_prefix) || priv_prefix.starts_with(prefix) {
                return Err(PluginDbError::Invalid(format!(
                    "plugin storage prefix '{prefix}' is reserved for privileged plugins ('{priv_prefix}')"
                )));
            }
        }
    }
    // Reject any prefix matching `<core_table>_` (e.g., `agents_`, `sessions_`, `sources_`)
    // OR that is a prefix of a known core table name!
    if prefix
        .strip_suffix('_')
        .is_some_and(is_core_protected_table)
    {
        return Err(PluginDbError::Invalid(format!(
            "plugin storage prefix '{prefix}' matches protected core table name"
        )));
    }
    for core_tbl in PERSISTENT_CONTINUITY_TABLES
        .iter()
        .chain(VOLATILE_TRANSPORT_TABLES.iter())
        .chain(GATEWAY_ONLY_PRODUCT_TABLES.iter())
    {
        if core_tbl.starts_with(prefix) {
            return Err(PluginDbError::Invalid(format!(
                "plugin storage prefix '{prefix}' overlaps protected core table '{core_tbl}'"
            )));
        }
    }
    Ok(())
}

/// Plugin privilege tier determining default `nexus.db` writer queue budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PluginStorageTier {
    #[default]
    Standard,
    Privileged,
}

/// Per-plugin write budget enforced on `nexus.db`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PluginWriteBudget {
    pub max_queue_depth: usize,
    pub max_statements: usize,
    pub max_payload_bytes: usize,
    pub max_txn_ms: u64,
    pub max_writes_per_sec: u32,
    pub burst_writes: u32,
    pub max_bytes_per_min: usize,
}

impl PluginWriteBudget {
    pub fn for_tier(tier: PluginStorageTier) -> Self {
        match tier {
            PluginStorageTier::Standard => Self {
                max_queue_depth: 64,
                max_statements: 32,
                max_payload_bytes: 256 * 1024,
                max_txn_ms: 25,
                max_writes_per_sec: 100,
                burst_writes: 200,
                max_bytes_per_min: 4 * 1024 * 1024,
            },
            PluginStorageTier::Privileged => Self {
                max_queue_depth: 128,
                max_statements: 64,
                max_payload_bytes: 512 * 1024,
                max_txn_ms: 150,
                max_writes_per_sec: 250,
                burst_writes: 500,
                max_bytes_per_min: 16 * 1024 * 1024,
            },
        }
    }

    pub fn migration() -> Self {
        Self {
            max_queue_depth: 32,
            max_statements: 1_000,
            max_payload_bytes: 8 * 1024 * 1024,
            max_txn_ms: 2_000,
            max_writes_per_sec: u32::MAX,
            burst_writes: u32::MAX,
            max_bytes_per_min: usize::MAX,
        }
    }
}

/// Runtime storage policy associated with an authenticated plugin credential.
#[derive(Debug, Clone)]
pub struct PluginDbPolicy {
    pub plugin_id: String,
    pub prefix: String,
    pub tier: PluginStorageTier,
    /// Read-only tables and views derived automatically from producer `exports` ∩ consumer
    /// `consumes` plus core declared read-only shared views requested in `consumes`.
    pub derived_read_tables: HashSet<String>,
    /// Maps each non-core exported view in `derived_read_tables` to its producer's storage prefix
    /// so view expansion can only read underlying tables owned by that producer (never core tables
    /// or another plugin's private tables).
    pub derived_read_view_prefixes: HashMap<String, String>,
    /// True only while the daemon is actively executing this plugin's `onEnable` or `onUpgrade`
    /// lifecycle hook, unlocking migration batch limits.
    pub in_migration_hook: bool,
    /// Optional custom budget override (mainly for tests).
    pub budget_override: Option<PluginWriteBudget>,
    /// Optional read query timeout override in ms.
    pub read_deadline_ms: Option<u64>,
}

impl PluginDbPolicy {
    pub fn effective_write_budget(
        &self,
        mode: PluginBatchMode,
    ) -> Result<PluginWriteBudget, PluginDbError> {
        match mode {
            PluginBatchMode::Normal => Ok(self
                .budget_override
                .unwrap_or_else(|| PluginWriteBudget::for_tier(self.tier))),
            PluginBatchMode::Migration => {
                if !self.in_migration_hook {
                    return Err(PluginDbError::Unauthorized(format!(
                        "plugin '{}' requested migration batch mode outside active onEnable/onUpgrade hook",
                        self.plugin_id
                    )));
                }
                Ok(PluginWriteBudget::migration())
            }
        }
    }
}

/// Execution mode for `plugin.db.batch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PluginBatchMode {
    #[default]
    Normal,
    Migration,
}

/// Parameter value bound safely via `sqlite3_bind_*`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SqlParam {
    Null,
    Bool(bool),
    Integer(i64),
    Real(f64),
    Text(String),
    Blob {
        #[serde(rename = "$blobBase64")]
        base64: String,
    },
}

impl SqlParam {
    pub fn from_json(value: &Value) -> Result<Self, PluginDbError> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Bool(b) => Ok(Self::Bool(*b)),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Self::Integer(i))
                } else if let Some(f) = n.as_f64() {
                    if !f.is_finite() {
                        return Err(PluginDbError::Invalid("non-finite float SQL param".into()));
                    }
                    Ok(Self::Real(f))
                } else {
                    Err(PluginDbError::Invalid(
                        "unsupported numeric SQL param".into(),
                    ))
                }
            }
            Value::String(s) => Ok(Self::Text(s.clone())),
            Value::Object(map) => {
                if map.len() == 1 {
                    if let Some(Value::String(b64)) = map.get("$blobBase64") {
                        return Ok(Self::Blob {
                            base64: b64.clone(),
                        });
                    }
                }
                Err(PluginDbError::Invalid(
                    "unsupported object SQL param (serialize JSON to text or use {$blobBase64})"
                        .into(),
                ))
            }
            Value::Array(_) => Err(PluginDbError::Invalid(
                "unsupported array SQL param (serialize JSON to text)".into(),
            )),
        }
    }

    fn approx_bytes(&self) -> usize {
        match self {
            Self::Null | Self::Bool(_) | Self::Integer(_) | Self::Real(_) => 8,
            Self::Text(s) => s.len(),
            Self::Blob { base64 } => base64.len(),
        }
    }
}

/// One parameterized SQL statement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SqlStatement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<SqlParam>,
}

impl SqlStatement {
    pub fn new(sql: impl Into<String>, params: Vec<SqlParam>) -> Self {
        Self {
            sql: sql.into(),
            params,
        }
    }

    fn approx_bytes(&self) -> usize {
        self.sql.len()
            + self
                .params
                .iter()
                .map(SqlParam::approx_bytes)
                .sum::<usize>()
    }
}

/// Structured record of a single SQLite authorizer refusal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizerDenial {
    pub plugin_id: String,
    pub action_code: i32,
    pub action_name: String,
    pub arg1: Option<String>,
    pub arg2: Option<String>,
    pub db_name: Option<String>,
    pub context: Option<String>,
}

/// Result of a parameterized read-only `plugin.db.query`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginQueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub truncated: bool,
}

/// Result of an atomic `plugin.db.execute` or `plugin.db.batch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginBatchResult {
    pub total_changes: u64,
    pub statement_changes: Vec<u64>,
    pub elapsed_ms: u64,
}

/// Scoped metadata row returned by `plugin.db.tables`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginTableInfo {
    pub name: String,
    pub kind: String,
    pub access: String,
}

/// Structured error returned by the plugin storage engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PluginDbError {
    Unauthorized(String),
    Invalid(String),
    AuthorizerDenied {
        message: String,
        denials: Vec<AuthorizerDenial>,
    },
    RateLimited(String),
    ResourceExhausted(String),
    Timeout(String),
    Store(String),
}

impl std::fmt::Display for PluginDbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unauthorized(m) => write!(f, "unauthorized: {m}"),
            Self::Invalid(m) => write!(f, "invalid: {m}"),
            Self::AuthorizerDenied { message, .. } => write!(f, "authorizer denied: {message}"),
            Self::RateLimited(m) => write!(f, "rate limited: {m}"),
            Self::ResourceExhausted(m) => write!(f, "resource exhausted: {m}"),
            Self::Timeout(m) => write!(f, "timeout: {m}"),
            Self::Store(m) => write!(f, "store error: {m}"),
        }
    }
}

impl std::error::Error for PluginDbError {}

struct TokenRecord {
    token_hash: [u8; 32],
}

#[derive(Default)]
struct CredentialState {
    by_hash: HashMap<[u8; 32], String>,
    by_plugin: HashMap<String, TokenRecord>,
    policies: HashMap<String, PluginDbPolicy>,
}

struct PluginRateWindow {
    tokens: f64,
    last_refill: Instant,
    minute_start: Instant,
    bytes_in_minute: usize,
}

impl PluginRateWindow {
    fn new(budget: &PluginWriteBudget, now: Instant) -> Self {
        Self {
            tokens: budget.burst_writes as f64,
            last_refill: now,
            minute_start: now,
            bytes_in_minute: 0,
        }
    }

    fn admit(
        &mut self,
        budget: &PluginWriteBudget,
        bytes: usize,
        now: Instant,
    ) -> Result<(), PluginDbError> {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.tokens = (self.tokens + elapsed * (budget.max_writes_per_sec as f64))
            .min(budget.burst_writes as f64);
        self.last_refill = now;

        if now.saturating_duration_since(self.minute_start) >= Duration::from_secs(60) {
            self.minute_start = now;
            self.bytes_in_minute = 0;
        }
        if self.tokens < 1.0 {
            return Err(PluginDbError::RateLimited(format!(
                "write rate limit exceeded ({} writes/sec)",
                budget.max_writes_per_sec
            )));
        }
        if self.bytes_in_minute.saturating_add(bytes) > budget.max_bytes_per_min {
            return Err(PluginDbError::RateLimited(format!(
                "write byte budget exceeded ({} bytes/min)",
                budget.max_bytes_per_min
            )));
        }
        self.tokens -= 1.0;
        self.bytes_in_minute += bytes;
        Ok(())
    }
}

enum CoreWriteOp {
    ExecuteBatch {
        statements: Vec<SqlStatement>,
        enqueued_at: Instant,
        reply: oneshot::Sender<Result<PluginBatchResult, PluginDbError>>,
    },
    DropPluginPrefix {
        prefix: String,
        enqueued_at: Instant,
        reply: oneshot::Sender<Result<Vec<String>, PluginDbError>>,
    },
    ClearVolatilePrefix {
        prefix: String,
        enqueued_at: Instant,
        reply: oneshot::Sender<Result<u64, PluginDbError>>,
    },
}

struct PluginWriteOp {
    policy: PluginDbPolicy,
    statements: Vec<SqlStatement>,
    max_txn_ms: u64,
    is_migration: bool,
    enqueued_at: Instant,
    reply: oneshot::Sender<Result<PluginBatchResult, PluginDbError>>,
}

struct GlobalWriteWindow {
    window_start: Instant,
    used_write_ms: u64,
    cap_ms_per_sec: u64,
}

impl GlobalWriteWindow {
    fn new(cap_ms_per_sec: u64) -> Self {
        Self {
            window_start: Instant::now(),
            used_write_ms: 0,
            cap_ms_per_sec,
        }
    }

    fn reset_if_expired(&mut self, now: Instant) {
        if now.saturating_duration_since(self.window_start) >= Duration::from_secs(1) {
            self.window_start = now;
            self.used_write_ms = 0;
        }
    }

    fn check_available(&mut self, now: Instant) -> Result<(), u64> {
        self.reset_if_expired(now);
        if self.used_write_ms >= self.cap_ms_per_sec {
            Err(self.cap_ms_per_sec)
        } else {
            Ok(())
        }
    }

    fn record_ms(&mut self, elapsed_ms: u64, now: Instant) {
        self.reset_if_expired(now);
        self.used_write_ms = self.used_write_ms.saturating_add(elapsed_ms.max(1));
    }
}

struct WriterQueueState {
    core_queue: VecDeque<CoreWriteOp>,
    plugin_queues: BTreeMap<String, VecDeque<PluginWriteOp>>,
    plugin_order: VecDeque<String>,
    consecutive_core: usize,
    shutdown: bool,
}

impl WriterQueueState {
    fn new() -> Self {
        Self {
            core_queue: VecDeque::new(),
            plugin_queues: BTreeMap::new(),
            plugin_order: VecDeque::new(),
            consecutive_core: 0,
            shutdown: false,
        }
    }

    fn has_work(&self) -> bool {
        !self.core_queue.is_empty() || self.plugin_queues.values().any(|q| !q.is_empty())
    }

    fn pop_next(&mut self) -> Option<QueuedOp> {
        let has_plugin = self.plugin_queues.values().any(|q| !q.is_empty());
        let yield_to_plugin =
            has_plugin && self.consecutive_core >= CORE_PRIORITY_BURST_BEFORE_YIELD;

        if !yield_to_plugin {
            if let Some(op) = self.core_queue.pop_front() {
                self.consecutive_core += 1;
                return Some(QueuedOp::Core(op));
            }
        }
        if let Some(op) = self.pop_next_plugin() {
            self.consecutive_core = 0;
            return Some(QueuedOp::Plugin(op));
        }
        if let Some(op) = self.core_queue.pop_front() {
            self.consecutive_core += 1;
            return Some(QueuedOp::Core(op));
        }
        None
    }

    fn pop_next_plugin(&mut self) -> Option<PluginWriteOp> {
        let len = self.plugin_order.len();
        for _ in 0..len {
            let pid = self.plugin_order.pop_front()?;
            if let Some(queue) = self.plugin_queues.get_mut(&pid) {
                if let Some(op) = queue.pop_front() {
                    if !queue.is_empty() {
                        self.plugin_order.push_back(pid);
                    }
                    return Some(op);
                }
            }
        }
        None
    }
}

enum QueuedOp {
    Core(CoreWriteOp),
    Plugin(PluginWriteOp),
}

/// Which published tables and views are watched, by the plugin that owns them, and who is told.
pub struct PublishedDataWatch {
    pub names: HashMap<String, BTreeSet<String>>,
    /// Called by the writer thread after the commit, with the owner and what has changed. Must
    /// not wait for anything.
    pub changed: Box<dyn Fn(&str, BTreeSet<String>) + Send + Sync>,
}

struct PublishedData {
    watch: Arc<RwLock<Option<PublishedDataWatch>>>,
    /// The tables behind each view, until a table or view changes its shape.
    read_by_view: HashMap<String, HashSet<String>>,
}

impl PublishedData {
    fn report(
        &mut self,
        raw: *mut ffi::sqlite3,
        policy: &PluginDbPolicy,
        batch: &AuthorizerContext,
    ) {
        if batch.changed_schema {
            self.read_by_view.clear();
        }
        if batch.changed_objects.is_empty() {
            return;
        }
        let watch = self.watch.read().unwrap_or_else(|p| p.into_inner());
        let Some(watch) = watch.as_ref() else { return };
        let Some(names) = watch.names.get(&policy.plugin_id) else {
            return;
        };
        let mut changed = BTreeSet::new();
        for name in names {
            let behind = self
                .read_by_view
                .entry(name.clone())
                .or_insert_with(|| tables_behind(raw, name));
            if batch.changed_objects.contains(name) || !behind.is_disjoint(&batch.changed_objects) {
                changed.insert(name.clone());
            }
        }
        if !changed.is_empty() {
            (watch.changed)(&policy.plugin_id, changed);
        }
    }
}

/// Daemon-owned storage engine for `nexus.db` enforcing per-plugin credentials, SQLite authorizer
/// policies, progress-handler interrupts, per-plugin and global write budgets, bounded read
/// concurrency, and a core-first writer queue.
pub struct PluginDbEngine {
    db_path: PathBuf,
    credentials: RwLock<CredentialState>,
    budgets: Mutex<HashMap<String, PluginRateWindow>>,
    global_write_budget: Arc<Mutex<GlobalWriteWindow>>,
    read_semaphore: Arc<tokio::sync::Semaphore>,
    readiness_semaphore: Arc<tokio::sync::Semaphore>,
    read_pool: Arc<Mutex<ReadPoolState>>,
    read_connections_opened: Arc<AtomicU64>,
    per_plugin_reads: Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>,
    queue: Arc<(Mutex<WriterQueueState>, Condvar)>,
    denial_log: Arc<Mutex<VecDeque<AuthorizerDenial>>>,
    writer_thread: Mutex<Option<JoinHandle<()>>>,
    watch: Arc<RwLock<Option<PublishedDataWatch>>>,
}

impl PluginDbEngine {
    /// Start the dedicated `nexus.db` single-writer engine on `db_path`.
    pub fn open(db_path: impl Into<PathBuf>) -> Result<Arc<Self>, PluginDbError> {
        Self::open_with_core_writers(db_path, None)
    }

    /// Start the dedicated `nexus.db` single-writer engine on `db_path`, optionally wired to
    /// `DaemonStore`'s active-core-writer counter so plugin writes yield briefly when Core
    /// writers are actively contending on `nexus.db`.
    pub fn open_with_core_writers(
        db_path: impl Into<PathBuf>,
        core_writers_active: Option<Arc<std::sync::atomic::AtomicUsize>>,
    ) -> Result<Arc<Self>, PluginDbError> {
        let db_path = db_path.into();
        let queue = Arc::new((Mutex::new(WriterQueueState::new()), Condvar::new()));
        let denial_log = Arc::new(Mutex::new(VecDeque::with_capacity(256)));
        let global_write_budget = Arc::new(Mutex::new(GlobalWriteWindow::new(
            DEFAULT_GLOBAL_PLUGIN_WRITE_MS_PER_SEC,
        )));

        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), PluginDbError>>();
        let thread_path = db_path.clone();
        let thread_queue = queue.clone();
        let thread_denials = denial_log.clone();
        let thread_global_budget = global_write_budget.clone();
        let watch = Arc::new(RwLock::new(None));
        let thread_watch = Arc::clone(&watch);

        let handle = thread::Builder::new()
            .name("nexus-plugin-db-writer".into())
            .spawn(move || {
                let raw = match open_raw_sqlite(&thread_path, false) {
                    Ok(conn) => {
                        let _ = ready_tx.send(Ok(()));
                        conn
                    }
                    Err(err) => {
                        let _ = ready_tx.send(Err(err));
                        return;
                    }
                };
                writer_loop(
                    raw,
                    thread_queue,
                    thread_denials,
                    thread_global_budget,
                    core_writers_active,
                    PublishedData {
                        watch: thread_watch,
                        read_by_view: HashMap::new(),
                    },
                );
                unsafe {
                    ffi::sqlite3_close_v2(raw);
                }
            })
            .map_err(|e| PluginDbError::Store(format!("spawn writer thread: {e}")))?;

        ready_rx
            .recv()
            .map_err(|e| PluginDbError::Store(format!("writer startup channel failed: {e}")))??;

        Ok(Arc::new(Self {
            db_path,
            credentials: RwLock::new(CredentialState::default()),
            budgets: Mutex::new(HashMap::new()),
            global_write_budget,
            read_semaphore: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_PLUGIN_READS)),
            readiness_semaphore: Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_READINESS_PROBES,
            )),
            read_pool: Arc::new(Mutex::new(ReadPoolState::default())),
            read_connections_opened: Arc::new(AtomicU64::new(0)),
            per_plugin_reads: Mutex::new(HashMap::new()),
            queue,
            denial_log,
            writer_thread: Mutex::new(Some(handle)),
            watch,
        }))
    }

    /// Override the combined global plugin write-lock hold cap (ms/sec), mainly for tests.
    pub fn set_global_write_budget_ms_per_sec(&self, cap_ms_per_sec: u64) {
        let mut guard = self
            .global_write_budget
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        guard.cap_ms_per_sec = cap_ms_per_sec.max(1);
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Total number of read-only SQLite connections opened by `plugin_query` on this engine.
    pub fn read_connections_opened(&self) -> u64 {
        self.read_connections_opened.load(Ordering::Relaxed)
    }

    /// Number of idle read-only SQLite connections currently held in the read pool.
    pub fn idle_read_connections(&self) -> usize {
        self.read_pool
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .idle
            .len()
    }

    /// Close all currently idle pooled read connections immediately (without shutting down the pool).
    pub fn close_idle_read_connections(&self) {
        let drained = {
            let mut guard = self.read_pool.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::take(&mut guard.idle)
        };
        drop(drained);
    }

    /// Mark the read connection pool shut down and close every idle read connection immediately so
    /// no open file handles remain on shutdown (required on Windows for updates and restores).
    pub fn shutdown_read_pool(&self) {
        let drained = {
            let mut guard = self.read_pool.lock().unwrap_or_else(|p| p.into_inner());
            guard.shutdown = true;
            std::mem::take(&mut guard.idle)
        };
        drop(drained);
    }

    /// Say from now on when one of these published tables or views has changed.
    pub fn watch_published_data(&self, watch: PublishedDataWatch) {
        *self.watch.write().unwrap_or_else(|p| p.into_inner()) = Some(watch);
    }

    /// Issue a fresh boot-scoped CSPRNG credential for `policy` (revoking any prior token for the
    /// same `plugin_id`). Validates tier-aware reserved prefixes and rejects prefix overlaps
    /// (`ab_` vs `ab_c_`) across registered plugins.
    pub fn issue_credential(&self, policy: PluginDbPolicy) -> Result<String, PluginDbError> {
        validate_table_prefix_for_tier(&policy.prefix, policy.tier)?;
        let token = generate_plugin_token(&policy.plugin_id);
        let token_hash = sha256_bytes(token.as_bytes());
        let mut state = self.credentials.write().unwrap_or_else(|p| p.into_inner());
        // Reject prefix overlap with any other registered plugin (`ab_` vs `ab_c_`).
        for (other_id, other_pol) in &state.policies {
            if other_id == &policy.plugin_id {
                continue;
            }
            if policy.prefix.starts_with(&other_pol.prefix)
                || other_pol.prefix.starts_with(&policy.prefix)
            {
                return Err(PluginDbError::Invalid(format!(
                    "plugin '{}' storage prefix '{}' overlaps with registered plugin '{}' prefix '{}'",
                    policy.plugin_id, policy.prefix, other_id, other_pol.prefix
                )));
            }
        }
        if let Some(old) = state.by_plugin.remove(&policy.plugin_id) {
            state.by_hash.remove(&old.token_hash);
        }
        state.by_hash.insert(token_hash, policy.plugin_id.clone());
        state
            .by_plugin
            .insert(policy.plugin_id.clone(), TokenRecord { token_hash });
        state.policies.insert(policy.plugin_id.clone(), policy);
        Ok(token)
    }

    /// Update derived read grants or migration-hook state for an already-issued plugin credential.
    pub fn update_policy(
        &self,
        plugin_id: &str,
        updater: impl FnOnce(&mut PluginDbPolicy),
    ) -> Result<(), PluginDbError> {
        let mut state = self.credentials.write().unwrap_or_else(|p| p.into_inner());
        let policy = state.policies.get_mut(plugin_id).ok_or_else(|| {
            PluginDbError::Unauthorized(format!("no active credential for plugin '{plugin_id}'"))
        })?;
        updater(policy);
        Ok(())
    }

    /// Toggle whether a plugin is currently inside its `onEnable`/`onUpgrade` migration hook.
    pub fn set_migration_mode(&self, plugin_id: &str, active: bool) -> Result<(), PluginDbError> {
        self.update_policy(plugin_id, |p| p.in_migration_hook = active)
    }

    /// Revoke a plugin's boot-scoped DB credential immediately (on disable/remove).
    pub fn revoke_credential(&self, plugin_id: &str) {
        let mut state = self.credentials.write().unwrap_or_else(|p| p.into_inner());
        if let Some(old) = state.by_plugin.remove(plugin_id) {
            state.by_hash.remove(&old.token_hash);
        }
        state.policies.remove(plugin_id);
        self.budgets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(plugin_id);
        self.per_plugin_reads
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(plugin_id);
    }

    /// Authenticate a plugin bearer token and return a snapshot of its current policy.
    pub fn authenticate(&self, token: &str) -> Result<PluginDbPolicy, PluginDbError> {
        if !token.starts_with(PLUGIN_CREDENTIAL_PREFIX) {
            return Err(PluginDbError::Unauthorized(
                "invalid plugin credential format".into(),
            ));
        }
        let hash = sha256_bytes(token.as_bytes());
        let state = self.credentials.read().unwrap_or_else(|p| p.into_inner());
        let plugin_id = state.by_hash.get(&hash).ok_or_else(|| {
            PluginDbError::Unauthorized("unknown or revoked plugin credential".into())
        })?;
        state.policies.get(plugin_id).cloned().ok_or_else(|| {
            PluginDbError::Unauthorized("plugin credential policy unavailable".into())
        })
    }

    /// Recent authorizer denials captured by this engine (for diagnostics and tests).
    pub fn recent_denials(&self) -> Vec<AuthorizerDenial> {
        self.denial_log
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    /// Execute a parameterized read-only SQL query for the plugin authenticated by `token`.
    pub async fn plugin_query(
        self: &Arc<Self>,
        token: &str,
        stmt: SqlStatement,
        max_rows: Option<usize>,
    ) -> Result<PluginQueryResult, PluginDbError> {
        let policy = self.authenticate(token)?;
        if is_read_pool_shutdown(&self.read_pool) {
            return Err(PluginDbError::Store("plugin read pool is shut down".into()));
        }
        let readiness_probe = is_readiness_probe(&stmt);
        let default_deadline = match policy.tier {
            PluginStorageTier::Privileged => DEFAULT_READ_DEADLINE_MS_PRIVILEGED,
            PluginStorageTier::Standard => DEFAULT_READ_DEADLINE_MS,
        };
        let deadline_ms = if readiness_probe {
            policy
                .read_deadline_ms
                .unwrap_or(READINESS_PROBE_DEADLINE_MS)
                .min(default_deadline)
        } else {
            policy.read_deadline_ms.unwrap_or(default_deadline)
        };

        let permits = if readiness_probe {
            let permit = tokio::time::timeout(
                READINESS_PROBE_WAIT_TIMEOUT,
                self.readiness_semaphore.clone().acquire_owned(),
            )
            .await
            .map_err(|_| {
                log_budget_hit(&policy.plugin_id, "readiness_probe_concurrency");
                PluginDbError::RateLimited(format!(
                    "plugin '{}' readiness probe limit exceeded (max {})",
                    policy.plugin_id, MAX_CONCURRENT_READINESS_PROBES
                ))
            })?
            .map_err(|_| PluginDbError::Store("readiness semaphore closed".into()))?;
            (None, None, Some(permit))
        } else {
            let per_plugin_limit = match policy.tier {
                PluginStorageTier::Privileged => MAX_CONCURRENT_READS_PRIVILEGED,
                PluginStorageTier::Standard => MAX_CONCURRENT_READS_PER_PLUGIN,
            };
            let plugin_sem = {
                let mut map = self
                    .per_plugin_reads
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                map.entry(policy.plugin_id.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(per_plugin_limit)))
                    .clone()
            };
            let plugin_permit =
                tokio::time::timeout(READ_PERMIT_WAIT_TIMEOUT, plugin_sem.acquire_owned())
                    .await
                    .map_err(|_| {
                        log_budget_hit(&policy.plugin_id, "read_concurrency_per_plugin");
                        PluginDbError::RateLimited(format!(
                            "plugin '{}' concurrent read limit exceeded (max {})",
                            policy.plugin_id, per_plugin_limit
                        ))
                    })?
                    .map_err(|_| PluginDbError::Store("plugin read semaphore closed".into()))?;
            let global_permit = tokio::time::timeout(
                READ_PERMIT_WAIT_TIMEOUT,
                self.read_semaphore.clone().acquire_owned(),
            )
            .await
            .map_err(|_| {
                log_budget_hit(&policy.plugin_id, "read_concurrency_global");
                PluginDbError::RateLimited(format!(
                    "global plugin read concurrency limit exceeded (max {})",
                    MAX_CONCURRENT_PLUGIN_READS
                ))
            })?
            .map_err(|_| PluginDbError::Store("global read semaphore closed".into()))?;
            (Some(plugin_permit), Some(global_permit), None)
        };

        let row_limit = max_rows
            .unwrap_or(DEFAULT_MAX_QUERY_ROWS)
            .clamp(1, HARD_MAX_QUERY_ROWS);
        let db_path = self.db_path.clone();
        let denial_log = self.denial_log.clone();
        let read_pool = self.read_pool.clone();
        let opened_counter = self.read_connections_opened.clone();
        let timeout_plugin_id = policy.plugin_id.clone();
        // Start the read deadline BEFORE opening or checking out a connection so slow filesystem
        // opens count against the query budget instead of extending it unboundedly.
        let deadline = Instant::now() + Duration::from_millis(deadline_ms);

        let res = match tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline + Duration::from_millis(50)),
            tokio::task::spawn_blocking(move || {
                // Hold permits inside the blocking worker through completion so caller timeout or
                // cancellation never releases concurrency slots while detached work is still active.
                let _permits = permits;
                if Instant::now() >= deadline {
                    log_deadline_hit(&policy.plugin_id, "query", deadline_ms);
                    return Err(PluginDbError::Timeout(format!(
                        "plugin '{}' read query exceeded {} ms deadline before open",
                        policy.plugin_id, deadline_ms
                    )));
                }
                let current_file_id = db_file_identity(&db_path);
                let conn = match take_idle_read_conn(&read_pool, current_file_id) {
                    TakeIdleOutcome::Hit(conn) => conn,
                    TakeIdleOutcome::Shutdown => {
                        return Err(PluginDbError::Store("plugin read pool is shut down".into()));
                    }
                    TakeIdleOutcome::Miss => {
                        if Instant::now() >= deadline {
                            log_deadline_hit(&policy.plugin_id, "query", deadline_ms);
                            return Err(PluginDbError::Timeout(format!(
                                "plugin '{}' read query exceeded {} ms deadline before open",
                                policy.plugin_id, deadline_ms
                            )));
                        }
                        if is_read_pool_shutdown(&read_pool) {
                            return Err(PluginDbError::Store(
                                "plugin read pool is shut down".into(),
                            ));
                        }
                        let open_busy_ms = deadline
                            .saturating_duration_since(Instant::now())
                            .as_millis()
                            .min(deadline_ms as u128)
                            .clamp(1, i32::MAX as u128)
                            as u64;
                        opened_counter.fetch_add(1, Ordering::Relaxed);
                        let raw = open_raw_sqlite_with_busy_timeout(&db_path, true, open_busy_ms)?;
                        // Re-read file identity after open so a concurrent replacement before open
                        // binds the handle to the exact inode/file it opened.
                        let opened_file_id = db_file_identity(&db_path);
                        PooledReadConn {
                            raw,
                            file_id: opened_file_id,
                        }
                    }
                };
                if Instant::now() >= deadline {
                    log_deadline_hit(&policy.plugin_id, "query", deadline_ms);
                    drop(conn);
                    return Err(PluginDbError::Timeout(format!(
                        "plugin '{}' read query exceeded {} ms deadline before execution",
                        policy.plugin_id, deadline_ms
                    )));
                }
                if is_read_pool_shutdown(&read_pool) {
                    drop(conn);
                    return Err(PluginDbError::Store("plugin read pool is shut down".into()));
                }
                // Bound SQLite's internal busy wait strictly to the remaining query deadline.
                let remaining_busy_ms = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(deadline_ms as u128)
                    .clamp(1, i32::MAX as u128) as c_int;
                unsafe {
                    ffi::sqlite3_busy_timeout(conn.raw, remaining_busy_ms);
                }
                let res = execute_readonly_query(
                    conn.raw,
                    &policy,
                    &stmt,
                    row_limit,
                    deadline,
                    deadline_ms,
                    &denial_log,
                );
                if res.is_ok() && Instant::now() < deadline {
                    return_idle_read_conn(&read_pool, conn, &db_path);
                } else {
                    drop(conn);
                }
                res
            }),
        )
        .await
        {
            Ok(joined) => {
                joined.map_err(|e| PluginDbError::Store(format!("query worker panicked: {e}")))?
            }
            Err(_) => {
                log_deadline_hit(&timeout_plugin_id, "query", deadline_ms);
                Err(PluginDbError::Timeout(format!(
                    "plugin '{}' read query exceeded {} ms deadline",
                    timeout_plugin_id, deadline_ms
                )))
            }
        };
        res
    }

    /// Execute a single parameterized write statement for the plugin authenticated by `token`.
    pub async fn plugin_execute(
        &self,
        token: &str,
        stmt: SqlStatement,
    ) -> Result<PluginBatchResult, PluginDbError> {
        self.plugin_batch(token, vec![stmt], PluginBatchMode::Normal)
            .await
    }

    /// Execute an atomic parameterized write batch through the core-first writer queue.
    pub async fn plugin_batch(
        &self,
        token: &str,
        statements: Vec<SqlStatement>,
        mode: PluginBatchMode,
    ) -> Result<PluginBatchResult, PluginDbError> {
        let policy = self.authenticate(token)?;
        if statements.is_empty() {
            return Err(PluginDbError::Invalid("write batch cannot be empty".into()));
        }
        let budget = policy.effective_write_budget(mode)?;
        if statements.len() > budget.max_statements {
            log_budget_hit(&policy.plugin_id, "max_statements");
            return Err(PluginDbError::ResourceExhausted(format!(
                "batch has {} statements, exceeding limit {}",
                statements.len(),
                budget.max_statements
            )));
        }
        let payload_bytes: usize = statements.iter().map(SqlStatement::approx_bytes).sum();
        if payload_bytes > budget.max_payload_bytes {
            log_budget_hit(&policy.plugin_id, "max_payload_bytes");
            return Err(PluginDbError::ResourceExhausted(format!(
                "batch payload {} bytes exceeds limit {} bytes",
                payload_bytes, budget.max_payload_bytes
            )));
        }

        let is_migration = mode == PluginBatchMode::Migration;
        // Enforce per-plugin rate and byte budgets + global combined write-lock cap for normal
        // runtime traffic. Active lifecycle migration hooks (`in_migration_hook == true`, already
        // verified above) are exempt from rate/byte/write-lock throttling so high-volume `.70 -> .71`
        // imports complete reliably while still yielding to core writes via the core-first queue.
        if !is_migration {
            let now = Instant::now();
            if let Err(cap) = self
                .global_write_budget
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .check_available(now)
            {
                log_budget_hit(&policy.plugin_id, "global_write_lock_ms_per_sec");
                return Err(PluginDbError::RateLimited(format!(
                    "global plugin write-lock budget exceeded ({cap} ms/sec across all plugins)"
                )));
            }
            let mut budgets = self.budgets.lock().unwrap_or_else(|p| p.into_inner());
            let win = budgets
                .entry(policy.plugin_id.clone())
                .or_insert_with(|| PluginRateWindow::new(&budget, now));
            if let Err(err) = win.admit(&budget, payload_bytes, now) {
                log_budget_hit(&policy.plugin_id, "per_plugin_write_rate_or_bytes");
                return Err(err);
            }
        }

        let (tx, rx) = oneshot::channel();
        {
            let (lock, cv) = &*self.queue;
            let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
            if guard.shutdown {
                return Err(PluginDbError::Store("writer queue is shut down".into()));
            }
            let pid = policy.plugin_id.clone();
            let q = guard.plugin_queues.entry(pid.clone()).or_default();
            if q.len() >= budget.max_queue_depth {
                log_budget_hit(&pid, "max_queue_depth");
                return Err(PluginDbError::ResourceExhausted(format!(
                    "plugin '{}' writer queue full (max {})",
                    pid, budget.max_queue_depth
                )));
            }
            let was_empty = q.is_empty();
            q.push_back(PluginWriteOp {
                policy,
                statements,
                max_txn_ms: budget.max_txn_ms,
                is_migration,
                enqueued_at: Instant::now(),
                reply: tx,
            });
            if was_empty {
                guard.plugin_order.push_back(pid);
            }
            cv.notify_one();
        }

        rx.await
            .map_err(|_| PluginDbError::Store("writer queue dropped response".into()))?
    }

    /// Read-only deterministic count + additive SHA-256 multiset digest for one table owned by the
    /// authenticated plugin (`table.starts_with(&policy.prefix)`). Used to verify migration parity
    /// without serializing hundreds of megabytes of JSON rows over IPC.
    pub async fn plugin_table_digest(
        self: &Arc<Self>,
        token: &str,
        table: &str,
        columns: Vec<String>,
    ) -> Result<TableDigestSummary, PluginDbError> {
        let policy = self.authenticate(token)?;
        if !table.starts_with(&policy.prefix) || !is_safe_sql_ident(table) {
            return Err(PluginDbError::AuthorizerDenied {
                message: format!(
                    "plugin '{}' may only digest tables with prefix '{}'",
                    policy.plugin_id, policy.prefix
                ),
                denials: vec![],
            });
        }
        let db_path = self.db_path.clone();
        let table = table.to_string();
        tokio::task::spawn_blocking(move || {
            compute_sqlite_table_digest_sync(&db_path, &table, &columns)?.ok_or_else(|| {
                PluginDbError::Invalid(format!("plugin table '{table}' does not exist"))
            })
        })
        .await
        .map_err(|e| PluginDbError::Store(format!("table digest worker panicked: {e}")))?
    }

    /// Scoped schema introspection for the plugin authenticated by `token`: returns only tables and
    /// views matching its own prefix or its derived read-only grants.
    pub async fn plugin_list_tables(
        self: &Arc<Self>,
        token: &str,
    ) -> Result<Vec<PluginTableInfo>, PluginDbError> {
        let policy = self.authenticate(token)?;
        let db_path = self.db_path.clone();
        tokio::task::spawn_blocking(move || {
            let raw = open_raw_sqlite(&db_path, true)?;
            let res = list_scoped_tables(raw, &policy);
            unsafe {
                ffi::sqlite3_close_v2(raw);
            }
            res
        })
        .await
        .map_err(|e| PluginDbError::Store(format!("introspect worker panicked: {e}")))?
    }

    /// High-priority core write batch routed ahead of plugin writes on `nexus.db`.
    pub async fn core_write_batch(
        &self,
        statements: Vec<SqlStatement>,
    ) -> Result<PluginBatchResult, PluginDbError> {
        if statements.is_empty() {
            return Err(PluginDbError::Invalid(
                "core write batch cannot be empty".into(),
            ));
        }
        let (tx, rx) = oneshot::channel();
        {
            let (lock, cv) = &*self.queue;
            let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
            if guard.shutdown {
                return Err(PluginDbError::Store("writer queue is shut down".into()));
            }
            guard.core_queue.push_back(CoreWriteOp::ExecuteBatch {
                statements,
                enqueued_at: Instant::now(),
                reply: tx,
            });
            cv.notify_one();
        }
        rx.await
            .map_err(|_| PluginDbError::Store("writer queue dropped core response".into()))?
    }

    /// Daemon-only purge: drop all tables, views, triggers, and indexes matching `prefix` inside
    /// one core-priority transaction (called only on `nexus plugins remove --purge`).
    pub async fn drop_plugin_prefix(&self, prefix: &str) -> Result<Vec<String>, PluginDbError> {
        validate_table_prefix_for_tier(prefix, PluginStorageTier::Privileged)?;
        let (tx, rx) = oneshot::channel();
        {
            let (lock, cv) = &*self.queue;
            let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
            if guard.shutdown {
                return Err(PluginDbError::Store("writer queue is shut down".into()));
            }
            guard.core_queue.push_back(CoreWriteOp::DropPluginPrefix {
                prefix: prefix.to_string(),
                enqueued_at: Instant::now(),
                reply: tx,
            });
            cv.notify_one();
        }
        rx.await
            .map_err(|_| PluginDbError::Store("writer queue dropped purge response".into()))?
    }

    /// Read the durable core-owned migration completion marker for `plugin_id` from `daemon_state`
    /// in `nexus.db`. Written ONLY after a plugin's `onEnable` / `onUpgrade` hook returns `Ok(())`
    /// so a crash mid-migration (e.g. after DDL batch 1) never skips re-running migration on retry,
    /// and rolls back automatically with `nexus.db`.
    pub async fn plugin_migration_completed(
        &self,
        plugin_id: &str,
    ) -> Result<Option<String>, PluginDbError> {
        let plugin_id = plugin_id.to_string();
        let db_path = self.db_path.clone();
        tokio::task::spawn_blocking(move || {
            read_plugin_migration_completed_sync(&db_path, &plugin_id)
        })
        .await
        .map_err(|e| PluginDbError::Store(format!("migration marker query join error: {e}")))?
    }

    /// Persist the durable core-owned migration completion marker for `plugin_id` in `nexus.db`
    /// through the high-priority core writer queue. Must only be called AFTER `onEnable`/`onUpgrade`
    /// returns `Ok(())`.
    pub async fn mark_plugin_migration_completed(
        &self,
        plugin_id: &str,
        version: &str,
    ) -> Result<(), PluginDbError> {
        let key = format!("plugin.migration.completed.{plugin_id}");
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        self.core_write_batch(vec![
            SqlStatement::new(
                "CREATE TABLE IF NOT EXISTS daemon_state (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at INTEGER NOT NULL)",
                vec![],
            ),
            SqlStatement::new(
                "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                vec![
                    SqlParam::Text(key),
                    SqlParam::Text(version.to_string()),
                    SqlParam::Integer(now_ms),
                ],
            ),
        ])
        .await?;
        Ok(())
    }

    /// Remove the durable migration completion marker for `plugin_id` on `remove --purge`.
    pub async fn clear_plugin_migration_completed(
        &self,
        plugin_id: &str,
    ) -> Result<(), PluginDbError> {
        let key = format!("plugin.migration.completed.{plugin_id}");
        let res = self
            .core_write_batch(vec![SqlStatement::new(
                "DELETE FROM daemon_state WHERE key = ?1",
                vec![SqlParam::Text(key)],
            )])
            .await;
        match res {
            Ok(_) => Ok(()),
            Err(PluginDbError::Store(msg)) if msg.contains("no such table: daemon_state") => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Daemon-only boot cleanup for plugins declaring `storage.volatile = true`: deletes all rows
    /// from tables starting with `prefix` while preserving schema, running every DELETE under a
    /// strict prefix-scoped SQLite authorizer so no plugin trigger can ever escalate privileges.
    pub async fn clear_volatile_prefix(&self, prefix: &str) -> Result<u64, PluginDbError> {
        validate_table_prefix_for_tier(prefix, PluginStorageTier::Privileged)?;
        let (tx, rx) = oneshot::channel();
        {
            let (lock, cv) = &*self.queue;
            let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
            if guard.shutdown {
                return Err(PluginDbError::Store("writer queue is shut down".into()));
            }
            guard
                .core_queue
                .push_back(CoreWriteOp::ClearVolatilePrefix {
                    prefix: prefix.to_string(),
                    enqueued_at: Instant::now(),
                    reply: tx,
                });
            cv.notify_one();
        }
        rx.await
            .map_err(|_| PluginDbError::Store("writer queue dropped volatile response".into()))?
    }
}

impl Drop for PluginDbEngine {
    fn drop(&mut self) {
        self.shutdown_read_pool();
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DbFileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(windows)]
    creation_time: u64,
}

fn db_file_identity(path: &Path) -> Option<DbFileIdentity> {
    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(DbFileIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        Some(DbFileIdentity {
            creation_time: meta.creation_time(),
        })
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

struct PooledReadConn {
    raw: *mut ffi::sqlite3,
    file_id: Option<DbFileIdentity>,
}

// SAFETY: Every pooled handle is opened with `SQLITE_OPEN_FULLMUTEX` and exclusively owned by at
// most one blocking worker thread at a time.
unsafe impl Send for PooledReadConn {}

impl Drop for PooledReadConn {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_close_v2(self.raw);
        }
    }
}

#[derive(Default)]
struct ReadPoolState {
    shutdown: bool,
    idle: Vec<PooledReadConn>,
}

fn is_readiness_probe(stmt: &SqlStatement) -> bool {
    stmt.params.is_empty()
        && stmt
            .sql
            .trim()
            .trim_end_matches(';')
            .trim()
            .eq_ignore_ascii_case("SELECT 1")
}

enum TakeIdleOutcome {
    Hit(PooledReadConn),
    Miss,
    Shutdown,
}

fn is_read_pool_shutdown(pool: &Arc<Mutex<ReadPoolState>>) -> bool {
    pool.lock().unwrap_or_else(|p| p.into_inner()).shutdown
}

fn take_idle_read_conn(
    pool: &Arc<Mutex<ReadPoolState>>,
    current_file_id: Option<DbFileIdentity>,
) -> TakeIdleOutcome {
    let mut stale = Vec::new();
    let outcome = {
        let mut guard = pool.lock().unwrap_or_else(|p| p.into_inner());
        if guard.shutdown {
            TakeIdleOutcome::Shutdown
        } else if let Some(expected_id) = current_file_id {
            let mut found = None;
            while let Some(conn) = guard.idle.pop() {
                if conn.file_id == Some(expected_id) {
                    found = Some(conn);
                    break;
                }
                stale.push(conn);
            }
            if !stale.is_empty() {
                // Also evict any remaining entries from an older replaced file.
                let mut keep = Vec::with_capacity(guard.idle.len());
                for conn in guard.idle.drain(..) {
                    if conn.file_id == Some(expected_id) {
                        keep.push(conn);
                    } else {
                        stale.push(conn);
                    }
                }
                guard.idle = keep;
            }
            match found {
                Some(conn) => TakeIdleOutcome::Hit(conn),
                None => TakeIdleOutcome::Miss,
            }
        } else {
            stale = std::mem::take(&mut guard.idle);
            TakeIdleOutcome::Miss
        }
    };
    drop(stale);
    outcome
}

fn return_idle_read_conn(pool: &Arc<Mutex<ReadPoolState>>, conn: PooledReadConn, db_path: &Path) {
    let Some(conn_id) = conn.file_id else {
        drop(conn);
        return;
    };
    // Never retain a connection with an open transaction or unfinalized statement (which would
    // pin WAL frames and block checkpointing), or whose backing file has been replaced.
    let autocommit_on = unsafe { ffi::sqlite3_get_autocommit(conn.raw) } != 0;
    let no_open_stmts = unsafe { ffi::sqlite3_next_stmt(conn.raw, ptr::null_mut()) }.is_null();
    if !autocommit_on || !no_open_stmts || db_file_identity(db_path) != Some(conn_id) {
        drop(conn);
        return;
    }
    let discarded = {
        let mut guard = pool.lock().unwrap_or_else(|p| p.into_inner());
        if guard.shutdown || guard.idle.len() >= MAX_IDLE_READ_CONNS {
            Some(conn)
        } else {
            guard.idle.push(conn);
            None
        }
    };
    drop(discarded);
}

// ================================================================================================
// Writer thread & SQLite FFI implementation
// ================================================================================================

/// Synchronous read-only lookup of a plugin's durable migration completion marker in `nexus.db`
/// (`daemon_state` key `"plugin.migration.completed.<plugin_id>"`).
///
/// Returns `Ok(None)` when `db_path` or `daemon_state` does not exist yet so callers (such as
/// service install/upgrade checks) can safely probe migration readiness without creating or
/// mutating `nexus.db`.
pub fn read_plugin_migration_completed_sync(
    db_path: &Path,
    plugin_id: &str,
) -> Result<Option<String>, PluginDbError> {
    if !db_path.is_file() {
        return Ok(None);
    }
    let key = format!("plugin.migration.completed.{plugin_id}");
    let raw = open_raw_sqlite(db_path, true)?;
    let res = (|| {
        let chk = prepare_single_statement(
            raw,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'daemon_state'",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        let has_table = unsafe { ffi::sqlite3_step(chk.0) } == ffi::SQLITE_ROW
            && unsafe { ffi::sqlite3_column_int64(chk.0, 0) } > 0;
        drop(chk);
        if !has_table {
            return Ok(None);
        }
        let stmt = prepare_single_statement(raw, "SELECT value FROM daemon_state WHERE key = ?1")
            .map_err(|(_, m)| PluginDbError::Store(m))?;
        bind_params(raw, stmt.0, &[SqlParam::Text(key)])?;
        match unsafe { ffi::sqlite3_step(stmt.0) } {
            ffi::SQLITE_ROW => Ok(Some(col_text(stmt.0, 0))),
            ffi::SQLITE_DONE => Ok(None),
            _ => Err(PluginDbError::Store(last_sqlite_error(raw))),
        }
    })();
    unsafe {
        ffi::sqlite3_close_v2(raw);
    }
    res
}

/// Read distinct non-empty `agent_id` values from an exported SQL view in `nexus.db` (strictly
/// read-only, with `is_safe_sql_ident` validation). Used by T-1923 Slice 3 grant migration to
/// collect plugin-owned directory identities without hardcoding any plugin table/view name in core.
pub fn read_distinct_agent_ids_from_view(
    db_path: &Path,
    view_name: &str,
) -> Result<Vec<String>, PluginDbError> {
    if !crate::retention::is_safe_sql_ident(view_name) {
        return Err(PluginDbError::Invalid(format!(
            "unsafe SQL view identifier '{view_name}'"
        )));
    }
    if !db_path.is_file() {
        return Ok(Vec::new());
    }
    let raw = open_raw_sqlite(db_path, true)?;
    let res = (|| {
        let chk = prepare_single_statement(
            raw,
            "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('view', 'table') AND name = ?1",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        bind_params(raw, chk.0, &[SqlParam::Text(view_name.to_string())])?;
        let exists = unsafe { ffi::sqlite3_step(chk.0) } == ffi::SQLITE_ROW
            && unsafe { ffi::sqlite3_column_int64(chk.0, 0) } > 0;
        drop(chk);
        if !exists {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT DISTINCT agent_id FROM \"{view_name}\" WHERE agent_id IS NOT NULL AND agent_id != ''"
        );
        let stmt = prepare_single_statement(raw, &sql).map_err(|(_, m)| PluginDbError::Store(m))?;
        let mut out = Vec::new();
        loop {
            match unsafe { ffi::sqlite3_step(stmt.0) } {
                ffi::SQLITE_ROW => {
                    let id = col_text(stmt.0, 0);
                    if !id.trim().is_empty() {
                        out.push(id);
                    }
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
            }
        }
        Ok(out)
    })();
    unsafe {
        ffi::sqlite3_close_v2(raw);
    }
    res
}

/// One deterministic read-only page exported from a legacy pre-cutover SQLite file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableDigestSummary {
    pub row_count: u64,
    pub digest: String,
}

/// Compute a deterministic, order-independent, duplicate-sensitive `(row_count, digest)` summary
/// over the requested `columns` of `table` in a read-only SQLite file (`SQLITE_OPEN_READONLY`).
///
/// Each row is hashed with SHA-256 over canonical typed column values `(type_tag, len, bytes)` and
/// folded into a 256-bit additive multiset accumulator (4x wrapping `u64` lanes) so row order does
/// not affect the digest and duplicate rows never cancel.
pub fn compute_sqlite_table_digest_sync(
    db_path: &Path,
    table: &str,
    columns: &[String],
) -> Result<Option<TableDigestSummary>, PluginDbError> {
    if !is_safe_sql_ident(table) {
        return Err(PluginDbError::Invalid(format!(
            "invalid SQL table identifier '{table}'"
        )));
    }
    if columns.is_empty() || columns.iter().any(|c| !is_safe_sql_ident(c)) {
        return Err(PluginDbError::Invalid(
            "table digest requires a non-empty list of valid SQL column identifiers".into(),
        ));
    }
    let meta = match std::fs::symlink_metadata(db_path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(PluginDbError::Store(format!(
                "inspect sqlite file {}: {err}",
                db_path.display()
            )));
        }
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(PluginDbError::Invalid(format!(
            "sqlite file {} must be a regular non-symlink file",
            db_path.display()
        )));
    }
    let raw = open_raw_sqlite(db_path, true)?;
    let res = (|| {
        let chk = prepare_single_statement(
            raw,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        bind_params(raw, chk.0, &[SqlParam::Text(table.to_string())])?;
        let exists = unsafe { ffi::sqlite3_step(chk.0) } == ffi::SQLITE_ROW
            && unsafe { ffi::sqlite3_column_int64(chk.0, 0) } > 0;
        drop(chk);
        if !exists {
            return Ok(None);
        }
        let col_list = columns
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {col_list} FROM \"{table}\"");
        let stmt = prepare_single_statement(raw, &sql).map_err(|(_, m)| PluginDbError::Store(m))?;
        let col_count = columns.len() as i32;
        let mut row_count: u64 = 0;
        let mut acc = [0u64; 4];
        loop {
            match unsafe { ffi::sqlite3_step(stmt.0) } {
                ffi::SQLITE_ROW => {
                    row_count += 1;
                    let mut hasher = Sha256::new();
                    for i in 0..col_count {
                        let col_type = unsafe { ffi::sqlite3_column_type(stmt.0, i) };
                        match col_type {
                            ffi::SQLITE_NULL => {
                                hasher.update([0u8]);
                            }
                            ffi::SQLITE_INTEGER => {
                                let v = unsafe { ffi::sqlite3_column_int64(stmt.0, i) };
                                hasher.update([1u8]);
                                hasher.update(v.to_le_bytes());
                            }
                            ffi::SQLITE_FLOAT => {
                                let v = unsafe { ffi::sqlite3_column_double(stmt.0, i) };
                                let canonical = if v == 0.0 { 0.0f64 } else { v };
                                hasher.update([2u8]);
                                hasher.update(canonical.to_bits().to_le_bytes());
                            }
                            ffi::SQLITE_TEXT => {
                                let ptr = unsafe { ffi::sqlite3_column_text(stmt.0, i) };
                                let len =
                                    unsafe { ffi::sqlite3_column_bytes(stmt.0, i) }.max(0) as usize;
                                let bytes = if ptr.is_null() || len == 0 {
                                    &[][..]
                                } else {
                                    unsafe { std::slice::from_raw_parts(ptr, len) }
                                };
                                hasher.update([3u8]);
                                hasher.update((bytes.len() as u64).to_le_bytes());
                                hasher.update(bytes);
                            }
                            ffi::SQLITE_BLOB => {
                                let ptr = unsafe { ffi::sqlite3_column_blob(stmt.0, i) };
                                let len =
                                    unsafe { ffi::sqlite3_column_bytes(stmt.0, i) }.max(0) as usize;
                                let bytes = if ptr.is_null() || len == 0 {
                                    &[][..]
                                } else {
                                    unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }
                                };
                                hasher.update([4u8]);
                                hasher.update((bytes.len() as u64).to_le_bytes());
                                hasher.update(bytes);
                            }
                            _ => {
                                hasher.update([0u8]);
                            }
                        }
                    }
                    let h = hasher.finalize();
                    for lane in 0..4 {
                        let chunk: [u8; 8] =
                            h[lane * 8..(lane + 1) * 8].try_into().unwrap_or([0u8; 8]);
                        acc[lane] = acc[lane].wrapping_add(u64::from_le_bytes(chunk));
                    }
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
            }
        }
        let mut digest_bytes = [0u8; 32];
        for lane in 0..4 {
            digest_bytes[lane * 8..(lane + 1) * 8].copy_from_slice(&acc[lane].to_le_bytes());
        }
        Ok(Some(TableDigestSummary {
            row_count,
            digest: hex::encode(digest_bytes),
        }))
    })();
    unsafe {
        ffi::sqlite3_close_v2(raw);
    }
    res
}

/// Read-only `(row_count, digest)` stats for an allowlisted table inside a legacy SQLite file.
pub fn read_legacy_sqlite_table_digest_sync(
    db_path: &Path,
    table: &str,
    allowlist: &[&str],
    columns: &[String],
) -> Result<Option<TableDigestSummary>, PluginDbError> {
    if !allowlist.contains(&table) || !is_safe_sql_ident(table) {
        return Err(PluginDbError::Invalid(format!(
            "legacy export table '{table}' is not in the migration allowlist"
        )));
    }
    compute_sqlite_table_digest_sync(db_path, table, columns)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyTablePage {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub next_after_rowid: Option<i64>,
    pub has_more: bool,
}

/// Inspect a legacy SQLite file strictly read-only and return the allowlisted table names that
/// exist inside it (`Ok(None)` when the file is absent; fails closed on symlinks).
pub fn list_legacy_sqlite_tables_sync(
    db_path: &Path,
    allowlist: &[&str],
) -> Result<Option<Vec<String>>, PluginDbError> {
    let meta = match std::fs::symlink_metadata(db_path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(PluginDbError::Store(format!(
                "inspect legacy sqlite file {}: {err}",
                db_path.display()
            )));
        }
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(PluginDbError::Invalid(format!(
            "legacy sqlite file {} must be a regular non-symlink file",
            db_path.display()
        )));
    }
    let allowed: HashSet<&str> = allowlist.iter().copied().collect();
    let raw = open_raw_sqlite(db_path, true)?;
    let res = (|| {
        let stmt = prepare_single_statement(
            raw,
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name ASC",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        let mut found = Vec::new();
        loop {
            match unsafe { ffi::sqlite3_step(stmt.0) } {
                ffi::SQLITE_ROW => {
                    let name = col_text(stmt.0, 0);
                    if allowed.contains(name.as_str()) {
                        found.push(name);
                    }
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
            }
        }
        Ok(Some(found))
    })();
    unsafe {
        ffi::sqlite3_close_v2(raw);
    }
    res
}

/// Read one bounded, `rowid`-ordered page from an allowlisted table inside a legacy SQLite file
/// opened strictly read-only (`SQLITE_OPEN_READONLY`). Never creates, mutates, or deletes the file.
pub fn read_legacy_sqlite_table_page_sync(
    db_path: &Path,
    table: &str,
    allowlist: &[&str],
    after_rowid: i64,
    limit: usize,
) -> Result<Option<LegacyTablePage>, PluginDbError> {
    if !allowlist.contains(&table) || !is_safe_sql_ident(table) {
        return Err(PluginDbError::Invalid(format!(
            "legacy export table '{table}' is not in the migration allowlist"
        )));
    }
    let meta = match std::fs::symlink_metadata(db_path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(PluginDbError::Store(format!(
                "inspect legacy sqlite file {}: {err}",
                db_path.display()
            )));
        }
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(PluginDbError::Invalid(format!(
            "legacy sqlite file {} must be a regular non-symlink file",
            db_path.display()
        )));
    }
    let bounded_limit = limit.clamp(1, 2000);
    let raw = open_raw_sqlite(db_path, true)?;
    let res = (|| {
        let chk = prepare_single_statement(
            raw,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        bind_params(raw, chk.0, &[SqlParam::Text(table.to_string())])?;
        let exists = unsafe { ffi::sqlite3_step(chk.0) } == ffi::SQLITE_ROW
            && unsafe { ffi::sqlite3_column_int64(chk.0, 0) } > 0;
        drop(chk);
        if !exists {
            return Ok(Some(LegacyTablePage {
                columns: Vec::new(),
                rows: Vec::new(),
                next_after_rowid: None,
                has_more: false,
            }));
        }
        let sql = format!(
            "SELECT rowid AS _legacy_rowid, * FROM \"{table}\" WHERE rowid > ?1 ORDER BY rowid ASC LIMIT ?2"
        );
        let stmt = prepare_single_statement(raw, &sql).map_err(|(_, m)| PluginDbError::Store(m))?;
        bind_params(
            raw,
            stmt.0,
            &[
                SqlParam::Integer(after_rowid),
                SqlParam::Integer((bounded_limit + 1) as i64),
            ],
        )?;
        let col_count = unsafe { ffi::sqlite3_column_count(stmt.0) };
        let mut columns = Vec::with_capacity(col_count.saturating_sub(1).max(0) as usize);
        for i in 1..col_count {
            let name_ptr = unsafe { ffi::sqlite3_column_name(stmt.0, i) };
            let name = if name_ptr.is_null() {
                format!("col_{i}")
            } else {
                unsafe { CStr::from_ptr(name_ptr) }
                    .to_string_lossy()
                    .into_owned()
            };
            columns.push(name);
        }
        let mut rows = Vec::new();
        let mut last_rowid: Option<i64> = None;
        let mut has_more = false;
        loop {
            match unsafe { ffi::sqlite3_step(stmt.0) } {
                ffi::SQLITE_ROW => {
                    if rows.len() >= bounded_limit {
                        has_more = true;
                        break;
                    }
                    let rowid = unsafe { ffi::sqlite3_column_int64(stmt.0, 0) };
                    last_rowid = Some(rowid);
                    let mut row = Vec::with_capacity(columns.len());
                    for i in 1..col_count {
                        let col_type = unsafe { ffi::sqlite3_column_type(stmt.0, i) };
                        let val = match col_type {
                            ffi::SQLITE_NULL => Value::Null,
                            ffi::SQLITE_INTEGER => {
                                json!(unsafe { ffi::sqlite3_column_int64(stmt.0, i) })
                            }
                            ffi::SQLITE_FLOAT => {
                                json!(unsafe { ffi::sqlite3_column_double(stmt.0, i) })
                            }
                            ffi::SQLITE_TEXT => Value::String(col_text(stmt.0, i)),
                            ffi::SQLITE_BLOB => {
                                let ptr = unsafe { ffi::sqlite3_column_blob(stmt.0, i) };
                                let len =
                                    unsafe { ffi::sqlite3_column_bytes(stmt.0, i) }.max(0) as usize;
                                let bytes = if ptr.is_null() || len == 0 {
                                    &[][..]
                                } else {
                                    unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }
                                };
                                json!({ "$blobBase64": URL_SAFE_NO_PAD.encode(bytes) })
                            }
                            _ => Value::Null,
                        };
                        row.push(val);
                    }
                    rows.push(row);
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
            }
        }
        Ok(Some(LegacyTablePage {
            columns,
            rows,
            next_after_rowid: if has_more { last_rowid } else { None },
            has_more,
        }))
    })();
    unsafe {
        ffi::sqlite3_close_v2(raw);
    }
    res
}

fn log_budget_hit(plugin_id: &str, reason: &str) {
    tracing::warn!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "plugin.db.budget_exceeded",
        plugin_id = %plugin_id,
        reason = %reason,
        "plugin database budget exceeded"
    );
}

fn log_deadline_hit(plugin_id: &str, op: &str, deadline_ms: u64) {
    tracing::warn!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "plugin.db.deadline_exceeded",
        plugin_id = %plugin_id,
        op = %op,
        deadline_ms = deadline_ms,
        "plugin database operation exceeded wall-clock deadline"
    );
}

fn log_write_wait(owner: &str, wait_ms: u64, exec_ms: u64) {
    if wait_ms >= 5 {
        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "store.write_wait",
            owner = %owner,
            wait_ms = wait_ms,
            exec_ms = exec_ms,
            "nexus.db writer queue wait"
        );
    } else {
        tracing::debug!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "store.write_wait",
            owner = %owner,
            wait_ms = wait_ms,
            exec_ms = exec_ms,
            "nexus.db writer queue wait"
        );
    }
}

fn writer_loop(
    raw: *mut ffi::sqlite3,
    queue: Arc<(Mutex<WriterQueueState>, Condvar)>,
    denial_log: Arc<Mutex<VecDeque<AuthorizerDenial>>>,
    global_write_budget: Arc<Mutex<GlobalWriteWindow>>,
    core_writers_active: Option<Arc<std::sync::atomic::AtomicUsize>>,
    mut published: PublishedData,
) {
    let (lock, cv) = &*queue;
    loop {
        let op = {
            let mut guard = lock.lock().unwrap_or_else(|p| p.into_inner());
            while !guard.has_work() && !guard.shutdown {
                guard = cv.wait(guard).unwrap_or_else(|p| p.into_inner());
            }
            if guard.shutdown && !guard.has_work() {
                return;
            }
            guard.pop_next()
        };

        let Some(op) = op else { continue };
        match op {
            QueuedOp::Core(CoreWriteOp::ExecuteBatch {
                statements,
                enqueued_at,
                reply,
            }) => {
                let wait_ms = enqueued_at.elapsed().as_millis() as u64;
                let exec_start = Instant::now();
                let res = execute_core_write_batch(raw, &statements);
                log_write_wait("core", wait_ms, exec_start.elapsed().as_millis() as u64);
                let _ = reply.send(res);
            }
            QueuedOp::Core(CoreWriteOp::DropPluginPrefix {
                prefix,
                enqueued_at,
                reply,
            }) => {
                let wait_ms = enqueued_at.elapsed().as_millis() as u64;
                let exec_start = Instant::now();
                let res = execute_drop_plugin_prefix(raw, &prefix);
                log_write_wait(
                    "core.purge",
                    wait_ms,
                    exec_start.elapsed().as_millis() as u64,
                );
                let _ = reply.send(res);
            }
            QueuedOp::Core(CoreWriteOp::ClearVolatilePrefix {
                prefix,
                enqueued_at,
                reply,
            }) => {
                let wait_ms = enqueued_at.elapsed().as_millis() as u64;
                let exec_start = Instant::now();
                let res = execute_clear_volatile_prefix(raw, &prefix, &denial_log);
                log_write_wait(
                    "core.volatile",
                    wait_ms,
                    exec_start.elapsed().as_millis() as u64,
                );
                let _ = reply.send(res);
            }
            QueuedOp::Plugin(PluginWriteOp {
                policy,
                statements,
                max_txn_ms,
                is_migration,
                enqueued_at,
                reply,
            }) => {
                let wait_ms = enqueued_at.elapsed().as_millis() as u64;
                if !is_migration {
                    let now = Instant::now();
                    let global_cap_err = global_write_budget
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .check_available(now)
                        .err();
                    if let Some(cap) = global_cap_err {
                        log_budget_hit(&policy.plugin_id, "global_write_lock_ms_per_sec");
                        let _ = reply.send(Err(PluginDbError::RateLimited(format!(
                            "global plugin write-lock budget exceeded ({cap} ms/sec across all plugins)"
                        ))));
                        continue;
                    }
                }
                if let Some(ref counter) = core_writers_active {
                    // Yield briefly so concurrent `DaemonStore` core writers acquire the WAL
                    // write lock first (bounded to 50ms so plugin writes never starve).
                    let yield_start = Instant::now();
                    while counter.load(std::sync::atomic::Ordering::Acquire) > 0
                        && yield_start.elapsed() < Duration::from_millis(50)
                    {
                        thread::sleep(Duration::from_millis(2));
                    }
                }
                let (res, hold_ms) = execute_plugin_write_batch(
                    raw,
                    &policy,
                    &statements,
                    max_txn_ms,
                    &denial_log,
                    &mut published,
                );
                if !is_migration {
                    global_write_budget
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .record_ms(hold_ms, Instant::now());
                }
                log_write_wait(&policy.plugin_id, wait_ms, hold_ms);
                let _ = reply.send(res);
            }
        }
    }
}

fn ensure_libsql_sqlite_initialized() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        // Trigger libsql's one-time `sqlite3_config(SQLITE_CONFIG_SERIALIZED)` +
        // `sqlite3_initialize()` BEFORE any raw `sqlite3_open_v2` call so later `libsql`
        // opens in the same process (daemon, CLI, or parallel tests) never panic with
        // SQLITE_MISUSE (21).
        #[allow(deprecated)]
        let _ = libsql::Database::open_in_memory();
    });
}

fn open_raw_sqlite(path: &Path, read_only: bool) -> Result<*mut ffi::sqlite3, PluginDbError> {
    open_raw_sqlite_with_busy_timeout(path, read_only, if read_only { 250 } else { 10_000 })
}

fn open_raw_sqlite_with_busy_timeout(
    path: &Path,
    read_only: bool,
    busy_timeout_ms: u64,
) -> Result<*mut ffi::sqlite3, PluginDbError> {
    ensure_libsql_sqlite_initialized();
    let path_str = path
        .to_str()
        .ok_or_else(|| PluginDbError::Invalid("non-UTF8 database path".into()))?;
    let c_path = CString::new(path_str)
        .map_err(|_| PluginDbError::Invalid("database path contains NUL byte".into()))?;
    let flags = if read_only {
        ffi::SQLITE_OPEN_READONLY | ffi::SQLITE_OPEN_FULLMUTEX
    } else {
        ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_FULLMUTEX
    };
    let mut raw: *mut ffi::sqlite3 = ptr::null_mut();
    let rc = unsafe { ffi::sqlite3_open_v2(c_path.as_ptr(), &mut raw, flags, ptr::null()) };
    if rc != ffi::SQLITE_OK || raw.is_null() {
        let msg = if raw.is_null() {
            format!("sqlite3_open_v2 failed with code {rc}")
        } else {
            let m = last_sqlite_error(raw);
            unsafe { ffi::sqlite3_close_v2(raw) };
            m
        };
        return Err(PluginDbError::Store(format!(
            "open {} failed: {msg}",
            path.display()
        )));
    }

    let clamped_busy = busy_timeout_ms.clamp(1, i32::MAX as u64) as c_int;
    unsafe {
        ffi::sqlite3_busy_timeout(raw, clamped_busy);
    }

    let init_pragmas: &[&str] = if read_only {
        &[
            "PRAGMA query_only = ON;",
            "PRAGMA temp_store = MEMORY;",
            "PRAGMA trusted_schema = OFF;",
        ]
    } else {
        // busy_timeout is already set above so journal_mode = WAL waits cleanly under boot contention.
        &[
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "PRAGMA temp_store = MEMORY;",
            "PRAGMA trusted_schema = OFF;",
            "PRAGMA wal_autocheckpoint = 1000;",
            "PRAGMA cache_size = -65536;",
        ]
    };
    for p in init_pragmas {
        if let Err(err) = exec_raw_sql(raw, p) {
            unsafe { ffi::sqlite3_close_v2(raw) };
            return Err(err);
        }
    }
    Ok(raw)
}

const PLUGIN_TXN_BUSY_MAX_ATTEMPTS: usize = 20;

fn exec_raw_sql_with_busy_retry(
    raw: *mut ffi::sqlite3,
    sql: &str,
    max_attempts: usize,
) -> Result<(), PluginDbError> {
    let c_sql =
        CString::new(sql).map_err(|_| PluginDbError::Invalid("SQL contains NUL byte".into()))?;
    for attempt in 0..=max_attempts {
        let mut errmsg: *mut c_char = ptr::null_mut();
        let rc =
            unsafe { ffi::sqlite3_exec(raw, c_sql.as_ptr(), None, ptr::null_mut(), &mut errmsg) };
        if rc == ffi::SQLITE_OK {
            return Ok(());
        }
        let msg = if !errmsg.is_null() {
            let s = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
            unsafe { ffi::sqlite3_free(errmsg as *mut c_void) };
            s
        } else {
            last_sqlite_error(raw)
        };
        let base_rc = rc & 0xff;
        let retryable = base_rc == ffi::SQLITE_BUSY || base_rc == ffi::SQLITE_LOCKED;
        if retryable && attempt < max_attempts {
            let backoff_ms = (5u64 << attempt.min(3)).min(50);
            thread::sleep(Duration::from_millis(backoff_ms));
            continue;
        }
        return Err(PluginDbError::Store(msg));
    }
    unreachable!()
}

fn exec_raw_sql(raw: *mut ffi::sqlite3, sql: &str) -> Result<(), PluginDbError> {
    let c_sql =
        CString::new(sql).map_err(|_| PluginDbError::Invalid("SQL contains NUL byte".into()))?;
    let mut errmsg: *mut c_char = ptr::null_mut();
    let rc = unsafe { ffi::sqlite3_exec(raw, c_sql.as_ptr(), None, ptr::null_mut(), &mut errmsg) };
    if rc != ffi::SQLITE_OK {
        let msg = if !errmsg.is_null() {
            let s = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
            unsafe { ffi::sqlite3_free(errmsg as *mut c_void) };
            s
        } else {
            last_sqlite_error(raw)
        };
        return Err(PluginDbError::Store(msg));
    }
    Ok(())
}

fn last_sqlite_error(raw: *mut ffi::sqlite3) -> String {
    unsafe {
        let ptr = ffi::sqlite3_errmsg(raw);
        if ptr.is_null() {
            "unknown sqlite error".to_string()
        } else {
            CStr::from_ptr(ptr).to_string_lossy().into_owned()
        }
    }
}

#[derive(Default)]
struct AuthorizerContext {
    plugin_id: String,
    own_prefix: String,
    derived_read_tables: HashSet<String>,
    derived_read_view_prefixes: HashMap<String, String>,
    allow_write: bool,
    saw_alter_table: bool,
    saw_own_ddl: bool,
    created_view_name: Option<String>,
    reindex_targets: Vec<String>,
    denials: Vec<AuthorizerDenial>,
    /// Tables the current statement writes to.
    statement_tables: HashSet<String>,
    /// Tables and views the whole batch has changed.
    changed_objects: HashSet<String>,
    changed_schema: bool,
}

struct AuthorizerGuard {
    raw: *mut ffi::sqlite3,
}

impl AuthorizerGuard {
    fn install(raw: *mut ffi::sqlite3, ctx: &mut AuthorizerContext) -> Self {
        unsafe {
            ffi::sqlite3_set_authorizer(
                raw,
                Some(plugin_authorizer_cb),
                (ctx as *mut AuthorizerContext) as *mut c_void,
            );
        }
        Self { raw }
    }
}

impl Drop for AuthorizerGuard {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_set_authorizer(self.raw, None, ptr::null_mut());
        }
    }
}

struct DeadlineContext {
    deadline: Instant,
    triggered: bool,
}

struct ProgressDeadlineGuard {
    raw: *mut ffi::sqlite3,
}

impl ProgressDeadlineGuard {
    fn install(raw: *mut ffi::sqlite3, ctx: &mut DeadlineContext) -> Self {
        unsafe {
            ffi::sqlite3_progress_handler(
                raw,
                1000,
                Some(deadline_progress_cb),
                (ctx as *mut DeadlineContext) as *mut c_void,
            );
        }
        Self { raw }
    }
}

impl Drop for ProgressDeadlineGuard {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_progress_handler(self.raw, 0, None, ptr::null_mut());
        }
    }
}

unsafe extern "C" fn deadline_progress_cb(user_data: *mut c_void) -> c_int {
    if user_data.is_null() {
        return 0;
    }
    let ctx = &mut *(user_data as *mut DeadlineContext);
    if Instant::now() >= ctx.deadline {
        ctx.triggered = true;
        1
    } else {
        0
    }
}

fn cstr_opt(p: *const c_char) -> Option<String> {
    if p.is_null() {
        None
    } else {
        Some(unsafe { CStr::from_ptr(p).to_string_lossy().into_owned() })
    }
}

fn is_main_db(db_name: Option<&str>) -> bool {
    matches!(db_name, None | Some("") | Some("main"))
}

fn is_sqlite_catalog(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with("sqlite_")
}

fn action_name(code: c_int) -> &'static str {
    match code {
        ffi::SQLITE_CREATE_INDEX => "CREATE_INDEX",
        ffi::SQLITE_CREATE_TABLE => "CREATE_TABLE",
        ffi::SQLITE_CREATE_TEMP_INDEX => "CREATE_TEMP_INDEX",
        ffi::SQLITE_CREATE_TEMP_TABLE => "CREATE_TEMP_TABLE",
        ffi::SQLITE_CREATE_TEMP_TRIGGER => "CREATE_TEMP_TRIGGER",
        ffi::SQLITE_CREATE_TEMP_VIEW => "CREATE_TEMP_VIEW",
        ffi::SQLITE_CREATE_TRIGGER => "CREATE_TRIGGER",
        ffi::SQLITE_CREATE_VIEW => "CREATE_VIEW",
        ffi::SQLITE_DELETE => "DELETE",
        ffi::SQLITE_DROP_INDEX => "DROP_INDEX",
        ffi::SQLITE_DROP_TABLE => "DROP_TABLE",
        ffi::SQLITE_DROP_TEMP_INDEX => "DROP_TEMP_INDEX",
        ffi::SQLITE_DROP_TEMP_TABLE => "DROP_TEMP_TABLE",
        ffi::SQLITE_DROP_TEMP_TRIGGER => "DROP_TEMP_TRIGGER",
        ffi::SQLITE_DROP_TEMP_VIEW => "DROP_TEMP_VIEW",
        ffi::SQLITE_DROP_TRIGGER => "DROP_TRIGGER",
        ffi::SQLITE_DROP_VIEW => "DROP_VIEW",
        ffi::SQLITE_INSERT => "INSERT",
        ffi::SQLITE_PRAGMA => "PRAGMA",
        ffi::SQLITE_READ => "READ",
        ffi::SQLITE_SELECT => "SELECT",
        ffi::SQLITE_TRANSACTION => "TRANSACTION",
        ffi::SQLITE_UPDATE => "UPDATE",
        ffi::SQLITE_ATTACH => "ATTACH",
        ffi::SQLITE_DETACH => "DETACH",
        ffi::SQLITE_ALTER_TABLE => "ALTER_TABLE",
        ffi::SQLITE_REINDEX => "REINDEX",
        ffi::SQLITE_ANALYZE => "ANALYZE",
        ffi::SQLITE_CREATE_VTABLE => "CREATE_VTABLE",
        ffi::SQLITE_DROP_VTABLE => "DROP_VTABLE",
        ffi::SQLITE_FUNCTION => "FUNCTION",
        ffi::SQLITE_SAVEPOINT => "SAVEPOINT",
        ffi::SQLITE_RECURSIVE => "RECURSIVE",
        _ => "OTHER",
    }
}

unsafe extern "C" fn plugin_authorizer_cb(
    user_data: *mut c_void,
    action_code: c_int,
    arg1: *const c_char,
    arg2: *const c_char,
    db_name: *const c_char,
    trigger_or_view: *const c_char,
) -> c_int {
    if user_data.is_null() {
        return ffi::SQLITE_DENY;
    }
    let ctx = &mut *(user_data as *mut AuthorizerContext);
    let a1 = cstr_opt(arg1);
    let a2 = cstr_opt(arg2);
    let db = cstr_opt(db_name);
    let tr = cstr_opt(trigger_or_view);

    let allowed = evaluate_authorizer_rule(
        ctx,
        action_code,
        a1.as_deref(),
        a2.as_deref(),
        db.as_deref(),
        tr.as_deref(),
    );
    if allowed {
        if action_code == ffi::SQLITE_ALTER_TABLE {
            ctx.saw_alter_table = true;
        }
        match (action_code, a1.as_deref(), a2.as_deref()) {
            (ffi::SQLITE_INSERT | ffi::SQLITE_UPDATE | ffi::SQLITE_DELETE, Some(table), _)
                if table.starts_with(&ctx.own_prefix) =>
            {
                ctx.statement_tables.insert(table.to_string());
            }
            (
                ffi::SQLITE_CREATE_TABLE
                | ffi::SQLITE_DROP_TABLE
                | ffi::SQLITE_CREATE_VIEW
                | ffi::SQLITE_DROP_VIEW,
                Some(object),
                _,
            )
            | (ffi::SQLITE_ALTER_TABLE, _, Some(object)) => {
                ctx.changed_schema = true;
                ctx.changed_objects.insert(object.to_string());
            }
            _ => {}
        }
        if action_code == ffi::SQLITE_CREATE_VIEW {
            ctx.created_view_name = a1;
        } else if action_code == ffi::SQLITE_REINDEX && !ctx.saw_own_ddl {
            if let Some(target) = a1 {
                ctx.reindex_targets.push(target);
            }
        }
        if matches!(
            action_code,
            ffi::SQLITE_CREATE_TABLE
                | ffi::SQLITE_DROP_TABLE
                | ffi::SQLITE_ALTER_TABLE
                | ffi::SQLITE_CREATE_INDEX
                | ffi::SQLITE_DROP_INDEX
                | ffi::SQLITE_CREATE_VIEW
                | ffi::SQLITE_DROP_VIEW
        ) {
            ctx.saw_own_ddl = true;
        }
        ffi::SQLITE_OK
    } else {
        if ctx.denials.len() < MAX_DENIALS_PER_CALL {
            ctx.denials.push(AuthorizerDenial {
                plugin_id: ctx.plugin_id.clone(),
                action_code,
                action_name: action_name(action_code).to_string(),
                arg1: a1,
                arg2: a2,
                db_name: db,
                context: tr,
            });
        }
        ffi::SQLITE_DENY
    }
}

fn evaluate_authorizer_rule(
    ctx: &AuthorizerContext,
    action_code: c_int,
    arg1: Option<&str>,
    arg2: Option<&str>,
    db_name: Option<&str>,
    trigger_or_view: Option<&str>,
) -> bool {
    let own = |name: &str| {
        !is_sqlite_catalog(name)
            && !is_core_protected_table(name)
            && name.starts_with(&ctx.own_prefix)
    };
    let own_index = |name: &str| {
        if let Some(rest) = name.strip_prefix("sqlite_autoindex_") {
            return !is_core_protected_table(rest) && rest.starts_with(&ctx.own_prefix);
        }
        !is_sqlite_catalog(name)
            && !is_core_protected_table(name)
            && (name.starts_with(&ctx.own_prefix)
                || name
                    .strip_prefix("idx_")
                    .is_some_and(|rest| rest.starts_with(&ctx.own_prefix)))
    };

    match action_code {
        ffi::SQLITE_SELECT | ffi::SQLITE_RECURSIVE => true,
        ffi::SQLITE_FUNCTION => match arg2.map(str::to_ascii_lowercase).as_deref() {
            Some("load_extension") | Some("fts3_tokenizer") => false,
            _ => true,
        },
        ffi::SQLITE_READ => {
            let Some(table) = arg1 else { return false };
            if !is_main_db(db_name) {
                // During approved own-prefix ALTER TABLE, SQLite checks temp.sqlite_temp_master
                // for temp views/triggers referencing the altered table.
                return ctx.allow_write
                    && ctx.saw_alter_table
                    && db_name == Some("temp")
                    && (table.eq_ignore_ascii_case("sqlite_temp_master")
                        || table.eq_ignore_ascii_case("sqlite_temp_schema"));
            }
            if is_sqlite_catalog(table) {
                // During approved own-prefix DDL (CREATE/DROP/ALTER), SQLite internally reads
                // sqlite_master/sqlite_schema (e.g., ROWID) to finish updating its schema row.
                // Direct `SELECT ... FROM sqlite_master` never sets `saw_own_ddl` and stays denied.
                return ctx.allow_write
                    && ctx.saw_own_ddl
                    && (table.eq_ignore_ascii_case("sqlite_master")
                        || table.eq_ignore_ascii_case("sqlite_schema")
                        || table.eq_ignore_ascii_case("sqlite_sequence"));
            }
            if own(table) || ctx.derived_read_tables.contains(table) {
                return true;
            }
            // Allow SQLite's internal expansion of an authorized shared view when the view itself
            // is in `derived_read_tables`. Core shared views may expand their underlying core
            // tables; plugin-exported views may ONLY expand tables owned by that producer's prefix.
            // Direct table reads (`trigger_or_view == None`) and views owned by this plugin are
            // never covered here, preventing view-smuggling attacks.
            if let Some(view) = trigger_or_view {
                if ctx.derived_read_tables.contains(view) && !own(view) {
                    if CORE_SHARED_READ_VIEWS.contains(&view) {
                        return !is_sqlite_catalog(table);
                    }
                    if let Some(producer_prefix) = ctx.derived_read_view_prefixes.get(view) {
                        return !is_sqlite_catalog(table) && table.starts_with(producer_prefix);
                    }
                }
            }
            false
        }
        ffi::SQLITE_INSERT | ffi::SQLITE_UPDATE | ffi::SQLITE_DELETE => {
            if !ctx.allow_write {
                return false;
            }
            if !is_main_db(db_name) {
                return ctx.saw_alter_table
                    && db_name == Some("temp")
                    && arg1.is_some_and(|t| {
                        t.eq_ignore_ascii_case("sqlite_temp_master")
                            || t.eq_ignore_ascii_case("sqlite_temp_schema")
                    });
            }
            match arg1 {
                Some(t) if own(t) => true,
                // SQLite invokes INSERT/UPDATE/DELETE on sqlite_master/sqlite_schema internally
                // during CREATE/DROP/ALTER DDL before checking SQLITE_CREATE_*/SQLITE_DROP_*/
                // SQLITE_ALTER_TABLE on the actual target object name. Direct DML against
                // sqlite_master is always rejected by SQLite because PRAGMA writable_schema is
                // unconditionally denied by this authorizer.
                Some(t)
                    if t.eq_ignore_ascii_case("sqlite_master")
                        || t.eq_ignore_ascii_case("sqlite_schema") =>
                {
                    true
                }
                // During approved own-prefix ALTER TABLE RENAME / DROP TABLE, SQLite updates or
                // deletes the table's row in sqlite_sequence. Direct DML on sqlite_sequence never
                // sets `saw_own_ddl` and remains denied.
                Some(t) if ctx.saw_own_ddl && t.eq_ignore_ascii_case("sqlite_sequence") => true,
                _ => false,
            }
        }
        ffi::SQLITE_CREATE_TABLE | ffi::SQLITE_DROP_TABLE | ffi::SQLITE_ANALYZE => {
            ctx.allow_write && is_main_db(db_name) && arg1.is_some_and(own)
        }
        ffi::SQLITE_REINDEX => {
            ctx.allow_write && is_main_db(db_name) && arg1.is_some_and(own_index)
        }
        ffi::SQLITE_ALTER_TABLE => {
            // SQLite passes arg1 = database name ("main"), arg2 = table name for ALTER_TABLE.
            ctx.allow_write && is_main_db(arg1) && arg2.is_some_and(own)
        }
        ffi::SQLITE_CREATE_INDEX | ffi::SQLITE_DROP_INDEX => {
            ctx.allow_write
                && is_main_db(db_name)
                && arg1.is_some_and(own_index)
                && arg2.is_some_and(own)
        }
        ffi::SQLITE_CREATE_VIEW | ffi::SQLITE_DROP_VIEW => {
            ctx.allow_write && is_main_db(db_name) && arg1.is_some_and(own)
        }
        // Unconditionally denied actions (including CREATE/DROP TRIGGER: SQLite does not authorize
        // trigger bodies at creation time, and triggers would otherwise fire under core privileges
        // during volatile cleanup or 14d retention pruning):
        ffi::SQLITE_CREATE_TRIGGER
        | ffi::SQLITE_DROP_TRIGGER
        | ffi::SQLITE_ATTACH
        | ffi::SQLITE_DETACH
        | ffi::SQLITE_PRAGMA
        | ffi::SQLITE_CREATE_VTABLE
        | ffi::SQLITE_DROP_VTABLE
        | ffi::SQLITE_SAVEPOINT
        | ffi::SQLITE_TRANSACTION
        | ffi::SQLITE_CREATE_TEMP_TABLE
        | ffi::SQLITE_CREATE_TEMP_INDEX
        | ffi::SQLITE_CREATE_TEMP_VIEW
        | ffi::SQLITE_CREATE_TEMP_TRIGGER => false,
        _ => false,
    }
}

fn record_and_log_denials(
    denials: &[AuthorizerDenial],
    denial_log: &Arc<Mutex<VecDeque<AuthorizerDenial>>>,
) {
    if denials.is_empty() {
        return;
    }
    let mut ring = denial_log.lock().unwrap_or_else(|p| p.into_inner());
    for d in denials {
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.db.authorizer_denied",
            plugin_id = %d.plugin_id,
            action_code = d.action_code,
            action = %d.action_name,
            arg1 = ?d.arg1,
            arg2 = ?d.arg2,
            db_name = ?d.db_name,
            context = ?d.context,
            "SQLite authorizer refused plugin database operation"
        );
        if ring.len() >= 256 {
            ring.pop_front();
        }
        ring.push_back(d.clone());
    }
}

unsafe extern "C" fn collect_read_tables(
    tables: *mut c_void,
    action_code: c_int,
    table: *const c_char,
    _column: *const c_char,
    _db_name: *const c_char,
    _trigger_or_view: *const c_char,
) -> c_int {
    if action_code == ffi::SQLITE_READ {
        if let Some(table) = cstr_opt(table) {
            (*(tables as *mut HashSet<String>)).insert(table);
        }
    }
    ffi::SQLITE_OK
}

/// The tables SQLite reads for a table or view. Nothing if it does not exist.
fn tables_behind(raw: *mut ffi::sqlite3, name: &str) -> HashSet<String> {
    let mut tables: HashSet<String> = HashSet::new();
    if !is_safe_sql_ident(name) {
        return tables;
    }
    unsafe {
        ffi::sqlite3_set_authorizer(
            raw,
            Some(collect_read_tables),
            (&mut tables as *mut HashSet<String>) as *mut c_void,
        );
    }
    let _ = prepare_single_statement(raw, &format!("SELECT * FROM \"{name}\" LIMIT 0"));
    unsafe {
        ffi::sqlite3_set_authorizer(raw, None, ptr::null_mut());
    }
    tables
}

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

fn prepare_single_statement(
    raw: *mut ffi::sqlite3,
    sql: &str,
) -> Result<StmtGuard, (c_int, String)> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err((ffi::SQLITE_MISUSE, "empty SQL statement".into()));
    }
    let c_sql = CString::new(trimmed)
        .map_err(|_| (ffi::SQLITE_MISUSE, "SQL statement contains NUL byte".into()))?;
    let mut stmt: *mut ffi::sqlite3_stmt = ptr::null_mut();
    let mut tail: *const c_char = ptr::null();
    let rc = unsafe { ffi::sqlite3_prepare_v2(raw, c_sql.as_ptr(), -1, &mut stmt, &mut tail) };
    if rc != ffi::SQLITE_OK {
        if !stmt.is_null() {
            unsafe { ffi::sqlite3_finalize(stmt) };
        }
        return Err((rc, last_sqlite_error(raw)));
    }
    if stmt.is_null() {
        return Err((
            ffi::SQLITE_MISUSE,
            "SQL contained no executable statement".into(),
        ));
    }
    let guard = StmtGuard(stmt);
    // Reject multi-statement smuggling in a single entry (trailing non-whitespace/semicolon SQL).
    if !tail.is_null() {
        let remainder = unsafe { CStr::from_ptr(tail).to_string_lossy() };
        let leftover = remainder.trim().trim_start_matches(';').trim();
        if !leftover.is_empty() {
            return Err((
                ffi::SQLITE_MISUSE,
                "multiple SQL statements in one entry are not permitted; pass separate statements in batch".into(),
            ));
        }
    }
    Ok(guard)
}

fn bind_params(
    raw: *mut ffi::sqlite3,
    stmt: *mut ffi::sqlite3_stmt,
    params: &[SqlParam],
) -> Result<(), PluginDbError> {
    for (idx, param) in params.iter().enumerate() {
        let pos = (idx + 1) as c_int;
        let rc = match param {
            SqlParam::Null => unsafe { ffi::sqlite3_bind_null(stmt, pos) },
            SqlParam::Bool(b) => unsafe { ffi::sqlite3_bind_int64(stmt, pos, i64::from(*b)) },
            SqlParam::Integer(i) => unsafe { ffi::sqlite3_bind_int64(stmt, pos, *i) },
            SqlParam::Real(f) => unsafe { ffi::sqlite3_bind_double(stmt, pos, *f) },
            SqlParam::Text(s) => unsafe {
                ffi::sqlite3_bind_text(
                    stmt,
                    pos,
                    s.as_ptr() as *const c_char,
                    s.len() as c_int,
                    ffi::SQLITE_TRANSIENT(),
                )
            },
            SqlParam::Blob { base64 } => {
                let bytes = URL_SAFE_NO_PAD
                    .decode(base64)
                    .or_else(|_| base64::engine::general_purpose::STANDARD.decode(base64))
                    .map_err(|e| {
                        PluginDbError::Invalid(format!("invalid base64 blob param: {e}"))
                    })?;
                unsafe {
                    ffi::sqlite3_bind_blob(
                        stmt,
                        pos,
                        bytes.as_ptr() as *const c_void,
                        bytes.len() as c_int,
                        ffi::SQLITE_TRANSIENT(),
                    )
                }
            }
        };
        if rc != ffi::SQLITE_OK {
            return Err(PluginDbError::Store(format!(
                "bind param {pos} failed: {}",
                last_sqlite_error(raw)
            )));
        }
    }
    Ok(())
}

fn execute_readonly_query(
    raw: *mut ffi::sqlite3,
    policy: &PluginDbPolicy,
    stmt_spec: &SqlStatement,
    max_rows: usize,
    deadline: Instant,
    deadline_ms: u64,
    denial_log: &Arc<Mutex<VecDeque<AuthorizerDenial>>>,
) -> Result<PluginQueryResult, PluginDbError> {
    let mut auth_ctx = AuthorizerContext {
        plugin_id: policy.plugin_id.clone(),
        own_prefix: policy.prefix.clone(),
        derived_read_tables: policy.derived_read_tables.clone(),
        derived_read_view_prefixes: policy.derived_read_view_prefixes.clone(),
        allow_write: false,
        saw_alter_table: false,
        saw_own_ddl: false,
        created_view_name: None,
        reindex_targets: Vec::new(),
        denials: Vec::new(),
        ..Default::default()
    };
    let mut deadline_ctx = DeadlineContext {
        deadline,
        triggered: false,
    };

    let result = (|| -> Result<PluginQueryResult, PluginDbError> {
        let _auth_guard = AuthorizerGuard::install(raw, &mut auth_ctx);
        let _prog_guard = ProgressDeadlineGuard::install(raw, &mut deadline_ctx);

        let stmt = match prepare_single_statement(raw, &stmt_spec.sql) {
            Ok(s) => s,
            Err((rc, msg)) => {
                if rc == ffi::SQLITE_AUTH || !auth_ctx.denials.is_empty() {
                    return Err(PluginDbError::AuthorizerDenied {
                        message: msg,
                        denials: std::mem::take(&mut auth_ctx.denials),
                    });
                }
                if rc == ffi::SQLITE_INTERRUPT
                    || (rc == ffi::SQLITE_BUSY && Instant::now() >= deadline)
                {
                    return Err(PluginDbError::Timeout(format!(
                        "plugin '{}' read query exceeded {} ms deadline",
                        policy.plugin_id, deadline_ms
                    )));
                }
                return Err(PluginDbError::Invalid(msg));
            }
        };
        if unsafe { ffi::sqlite3_stmt_readonly(stmt.0) } == 0 {
            return Err(PluginDbError::AuthorizerDenied {
                message: "write statements are not permitted in plugin.db.query".into(),
                denials: std::mem::take(&mut auth_ctx.denials),
            });
        }
        bind_params(raw, stmt.0, &stmt_spec.params)?;

        let col_count = unsafe { ffi::sqlite3_column_count(stmt.0) };
        let mut columns = Vec::with_capacity(col_count.max(0) as usize);
        for i in 0..col_count {
            let name = unsafe {
                let p = ffi::sqlite3_column_name(stmt.0, i);
                if p.is_null() {
                    format!("col_{i}")
                } else {
                    CStr::from_ptr(p).to_string_lossy().into_owned()
                }
            };
            columns.push(name);
        }

        let mut rows = Vec::new();
        let mut approx_bytes = 0usize;
        let mut truncated = false;

        loop {
            let rc = unsafe { ffi::sqlite3_step(stmt.0) };
            match rc {
                ffi::SQLITE_ROW => {
                    if rows.len() >= max_rows || approx_bytes >= MAX_QUERY_RESULT_BYTES {
                        truncated = true;
                        break;
                    }
                    let mut row = Vec::with_capacity(col_count.max(0) as usize);
                    for i in 0..col_count {
                        let col_type = unsafe { ffi::sqlite3_column_type(stmt.0, i) };
                        let val = match col_type {
                            ffi::SQLITE_NULL => Value::Null,
                            ffi::SQLITE_INTEGER => {
                                approx_bytes += 8;
                                json!(unsafe { ffi::sqlite3_column_int64(stmt.0, i) })
                            }
                            ffi::SQLITE_FLOAT => {
                                approx_bytes += 8;
                                json!(unsafe { ffi::sqlite3_column_double(stmt.0, i) })
                            }
                            ffi::SQLITE_TEXT => {
                                let ptr = unsafe { ffi::sqlite3_column_text(stmt.0, i) };
                                let len =
                                    unsafe { ffi::sqlite3_column_bytes(stmt.0, i) }.max(0) as usize;
                                let bytes = if ptr.is_null() || len == 0 {
                                    &[][..]
                                } else {
                                    unsafe { std::slice::from_raw_parts(ptr, len) }
                                };
                                approx_bytes += len;
                                Value::String(String::from_utf8_lossy(bytes).into_owned())
                            }
                            ffi::SQLITE_BLOB => {
                                let ptr = unsafe { ffi::sqlite3_column_blob(stmt.0, i) };
                                let len =
                                    unsafe { ffi::sqlite3_column_bytes(stmt.0, i) }.max(0) as usize;
                                let bytes = if ptr.is_null() || len == 0 {
                                    &[][..]
                                } else {
                                    unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }
                                };
                                approx_bytes += len;
                                json!({ "$blobBase64": URL_SAFE_NO_PAD.encode(bytes) })
                            }
                            _ => Value::Null,
                        };
                        row.push(val);
                    }
                    rows.push(row);
                }
                ffi::SQLITE_DONE => break,
                ffi::SQLITE_INTERRUPT => {
                    return Err(PluginDbError::Timeout(format!(
                        "plugin '{}' read query interrupted after {} ms deadline",
                        policy.plugin_id, deadline_ms
                    )));
                }
                ffi::SQLITE_BUSY if Instant::now() >= deadline => {
                    return Err(PluginDbError::Timeout(format!(
                        "plugin '{}' read query timed out waiting for database lock after {} ms deadline",
                        policy.plugin_id, deadline_ms
                    )));
                }
                ffi::SQLITE_AUTH => {
                    return Err(PluginDbError::AuthorizerDenied {
                        message: last_sqlite_error(raw),
                        denials: std::mem::take(&mut auth_ctx.denials),
                    });
                }
                _ => {
                    return Err(PluginDbError::Store(last_sqlite_error(raw)));
                }
            }
        }

        Ok(PluginQueryResult {
            columns,
            rows,
            truncated,
        })
    })();

    if let Err(PluginDbError::AuthorizerDenied { ref denials, .. }) = result {
        record_and_log_denials(denials, denial_log);
    } else if !auth_ctx.denials.is_empty() {
        record_and_log_denials(&auth_ctx.denials, denial_log);
    }
    if deadline_ctx.triggered {
        log_deadline_hit(&policy.plugin_id, "query", deadline_ms);
        return Err(PluginDbError::Timeout(format!(
            "plugin '{}' read query exceeded {} ms deadline",
            policy.plugin_id, deadline_ms
        )));
    }
    if matches!(result, Err(PluginDbError::Timeout(_))) {
        log_deadline_hit(&policy.plugin_id, "query", deadline_ms);
    }
    result
}

fn execute_plugin_write_batch(
    raw: *mut ffi::sqlite3,
    policy: &PluginDbPolicy,
    statements: &[SqlStatement],
    max_txn_ms: u64,
    denial_log: &Arc<Mutex<VecDeque<AuthorizerDenial>>>,
    published: &mut PublishedData,
) -> (Result<PluginBatchResult, PluginDbError>, u64) {
    let lock_wait_start = Instant::now();
    if let Err(err) =
        exec_raw_sql_with_busy_retry(raw, "BEGIN IMMEDIATE;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)
    {
        return (Err(err), 0);
    }
    // Start the per-transaction execution budget strictly AFTER `BEGIN IMMEDIATE` acquires the
    // WAL write lock so waiting behind Core writes never steals from the plugin's execution cap.
    let txn_started = Instant::now();

    let mut auth_ctx = AuthorizerContext {
        plugin_id: policy.plugin_id.clone(),
        own_prefix: policy.prefix.clone(),
        derived_read_tables: policy.derived_read_tables.clone(),
        derived_read_view_prefixes: policy.derived_read_view_prefixes.clone(),
        allow_write: true,
        saw_alter_table: false,
        saw_own_ddl: false,
        created_view_name: None,
        reindex_targets: Vec::new(),
        denials: Vec::new(),
        ..Default::default()
    };
    let mut deadline_ctx = DeadlineContext {
        deadline: txn_started + Duration::from_millis(max_txn_ms),
        triggered: false,
    };

    let outcome: Result<Vec<u64>, PluginDbError> = {
        let _auth_guard = AuthorizerGuard::install(raw, &mut auth_ctx);
        let _prog_guard = ProgressDeadlineGuard::install(raw, &mut deadline_ctx);
        step_statements(
            raw,
            statements,
            &mut auth_ctx,
            &policy.plugin_id,
            max_txn_ms,
        )
    };

    if !auth_ctx.denials.is_empty() {
        record_and_log_denials(&auth_ctx.denials, denial_log);
    }

    match outcome {
        Ok(statement_changes) if !deadline_ctx.triggered => {
            if let Err(err) =
                exec_raw_sql_with_busy_retry(raw, "COMMIT;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)
            {
                let _ = exec_raw_sql(raw, "ROLLBACK;");
                return (Err(err), txn_started.elapsed().as_millis() as u64);
            }
            let hold_ms = txn_started.elapsed().as_millis() as u64;
            published.report(raw, policy, &auth_ctx);
            let total_changes = statement_changes.iter().sum();
            (
                Ok(PluginBatchResult {
                    total_changes,
                    statement_changes,
                    elapsed_ms: lock_wait_start.elapsed().as_millis() as u64,
                }),
                hold_ms,
            )
        }
        Ok(_) => {
            let _ = exec_raw_sql(raw, "ROLLBACK;");
            let hold_ms = txn_started.elapsed().as_millis() as u64;
            log_deadline_hit(&policy.plugin_id, "write", max_txn_ms);
            (
                Err(PluginDbError::Timeout(format!(
                    "plugin '{}' write batch exceeded {} ms transaction budget",
                    policy.plugin_id, max_txn_ms
                ))),
                hold_ms,
            )
        }
        Err(err) => {
            let _ = exec_raw_sql(raw, "ROLLBACK;");
            let hold_ms = txn_started.elapsed().as_millis() as u64;
            if let PluginDbError::AuthorizerDenied { ref denials, .. } = err {
                record_and_log_denials(denials, denial_log);
            } else if matches!(err, PluginDbError::Timeout(_)) {
                log_deadline_hit(&policy.plugin_id, "write", max_txn_ms);
            }
            (Err(err), hold_ms)
        }
    }
}

fn step_statements(
    raw: *mut ffi::sqlite3,
    statements: &[SqlStatement],
    auth_ctx: &mut AuthorizerContext,
    plugin_id: &str,
    max_txn_ms: u64,
) -> Result<Vec<u64>, PluginDbError> {
    let mut per_stmt = Vec::with_capacity(statements.len());
    for spec in statements {
        auth_ctx.saw_alter_table = false;
        auth_ctx.saw_own_ddl = false;
        auth_ctx.created_view_name = None;
        auth_ctx.reindex_targets.clear();
        auth_ctx.statement_tables.clear();
        let stmt = match prepare_single_statement(raw, &spec.sql) {
            Ok(s) => s,
            Err((rc, msg)) => {
                if rc == ffi::SQLITE_AUTH || !auth_ctx.denials.is_empty() {
                    return Err(PluginDbError::AuthorizerDenied {
                        message: msg,
                        denials: std::mem::take(&mut auth_ctx.denials),
                    });
                }
                return Err(PluginDbError::Invalid(msg));
            }
        };
        if auth_ctx.saw_alter_table && !auth_ctx.own_prefix.is_empty() {
            if let Some(target_name) = extract_alter_rename_to_target(&spec.sql) {
                if !target_name.starts_with(&auth_ctx.own_prefix)
                    || is_sqlite_catalog(&target_name)
                    || is_core_protected_table(&target_name)
                {
                    let denial = AuthorizerDenial {
                        plugin_id: auth_ctx.plugin_id.clone(),
                        action_code: ffi::SQLITE_ALTER_TABLE,
                        action_name: "ALTER_TABLE_RENAME".to_string(),
                        arg1: Some("main".to_string()),
                        arg2: Some(target_name.clone()),
                        db_name: Some("main".to_string()),
                        context: None,
                    };
                    auth_ctx.denials.push(denial);
                    return Err(PluginDbError::AuthorizerDenied {
                        message: format!(
                            "ALTER TABLE RENAME TO '{target_name}' outside own prefix '{}'",
                            auth_ctx.own_prefix
                        ),
                        denials: std::mem::take(&mut auth_ctx.denials),
                    });
                }
            }
        }
        if !auth_ctx.reindex_targets.is_empty() && !auth_ctx.own_prefix.is_empty() {
            let targets = std::mem::take(&mut auth_ctx.reindex_targets);
            for target in targets {
                let owner_table = lookup_object_owner_table(raw, auth_ctx, &target)?;
                let owns_target = owner_table.as_deref().is_some_and(|t| {
                    t.starts_with(&auth_ctx.own_prefix) && !is_core_protected_table(t)
                });
                if !owns_target {
                    let denial = AuthorizerDenial {
                        plugin_id: auth_ctx.plugin_id.clone(),
                        action_code: ffi::SQLITE_REINDEX,
                        action_name: "REINDEX".to_string(),
                        arg1: Some(target.clone()),
                        arg2: owner_table.clone(),
                        db_name: Some("main".to_string()),
                        context: None,
                    };
                    auth_ctx.denials.push(denial);
                    return Err(PluginDbError::AuthorizerDenied {
                        message: format!(
                            "REINDEX '{target}' targets table {:?} outside own prefix '{}'",
                            owner_table, auth_ctx.own_prefix
                        ),
                        denials: std::mem::take(&mut auth_ctx.denials),
                    });
                }
            }
        }
        bind_params(raw, stmt.0, &spec.params)?;
        loop {
            let rc = unsafe { ffi::sqlite3_step(stmt.0) };
            match rc {
                ffi::SQLITE_ROW => continue,
                ffi::SQLITE_DONE => break,
                ffi::SQLITE_INTERRUPT => {
                    return Err(PluginDbError::Timeout(format!(
                        "plugin '{plugin_id}' write interrupted after {max_txn_ms} ms budget"
                    )));
                }
                ffi::SQLITE_AUTH => {
                    return Err(PluginDbError::AuthorizerDenied {
                        message: last_sqlite_error(raw),
                        denials: std::mem::take(&mut auth_ctx.denials),
                    });
                }
                _ => {
                    return Err(PluginDbError::Store(last_sqlite_error(raw)));
                }
            }
        }
        let changes = unsafe { ffi::sqlite3_changes(raw) }.max(0) as u64;
        if changes > 0 {
            let written = std::mem::take(&mut auth_ctx.statement_tables);
            auth_ctx.changed_objects.extend(written);
        }
        // Validate any newly created view immediately under the active authorizer so a plugin
        // cannot even create a view whose body references core or unauthorized tables!
        if let Some(view_name) = auth_ctx.created_view_name.take() {
            if !auth_ctx.own_prefix.is_empty() && is_safe_sql_ident(&view_name) {
                let probe_sql = format!("SELECT 1 FROM \"{view_name}\" LIMIT 0");
                if let Err((rc, msg)) = prepare_single_statement(raw, &probe_sql) {
                    if rc == ffi::SQLITE_AUTH || !auth_ctx.denials.is_empty() {
                        return Err(PluginDbError::AuthorizerDenied {
                            message: format!(
                                "CREATE VIEW '{view_name}' references unauthorized table/object: {msg}"
                            ),
                            denials: std::mem::take(&mut auth_ctx.denials),
                        });
                    }
                    return Err(PluginDbError::Invalid(format!(
                        "CREATE VIEW '{view_name}' validation failed: {msg}"
                    )));
                }
            }
        }
        per_stmt.push(changes);
    }
    Ok(per_stmt)
}

fn lookup_object_owner_table(
    raw: *mut ffi::sqlite3,
    auth_ctx: &mut AuthorizerContext,
    object_name: &str,
) -> Result<Option<String>, PluginDbError> {
    // Temporarily suspend the plugin authorizer to read sqlite_master.tbl_name, restoring it
    // unconditionally before returning.
    unsafe {
        ffi::sqlite3_set_authorizer(raw, None, ptr::null_mut());
    }
    let res = (|| -> Result<Option<String>, PluginDbError> {
        let stmt = prepare_single_statement(
            raw,
            "SELECT tbl_name FROM sqlite_master WHERE type IN ('index', 'table') AND name = ?1 LIMIT 1",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        bind_params(raw, stmt.0, &[SqlParam::Text(object_name.to_string())])?;
        let rc = unsafe { ffi::sqlite3_step(stmt.0) };
        match rc {
            ffi::SQLITE_ROW => Ok(Some(col_text(stmt.0, 0))),
            ffi::SQLITE_DONE => Ok(None),
            _ => Err(PluginDbError::Store(last_sqlite_error(raw))),
        }
    })();
    unsafe {
        ffi::sqlite3_set_authorizer(
            raw,
            Some(plugin_authorizer_cb),
            (auth_ctx as *mut AuthorizerContext) as *mut c_void,
        );
    }
    res
}

fn execute_core_write_batch(
    raw: *mut ffi::sqlite3,
    statements: &[SqlStatement],
) -> Result<PluginBatchResult, PluginDbError> {
    let started = Instant::now();
    exec_raw_sql_with_busy_retry(raw, "BEGIN IMMEDIATE;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)?;
    let mut dummy_ctx = AuthorizerContext {
        plugin_id: "core".into(),
        own_prefix: String::new(),
        derived_read_tables: HashSet::new(),
        derived_read_view_prefixes: HashMap::new(),
        allow_write: true,
        saw_alter_table: false,
        saw_own_ddl: false,
        created_view_name: None,
        reindex_targets: Vec::new(),
        denials: Vec::new(),
        ..Default::default()
    };
    match step_statements(raw, statements, &mut dummy_ctx, "core", 5000) {
        Ok(statement_changes) => {
            if let Err(err) =
                exec_raw_sql_with_busy_retry(raw, "COMMIT;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)
            {
                let _ = exec_raw_sql(raw, "ROLLBACK;");
                return Err(err);
            }
            Ok(PluginBatchResult {
                total_changes: statement_changes.iter().sum(),
                statement_changes,
                elapsed_ms: started.elapsed().as_millis() as u64,
            })
        }
        Err(err) => {
            let _ = exec_raw_sql(raw, "ROLLBACK;");
            Err(err)
        }
    }
}

fn execute_drop_plugin_prefix(
    raw: *mut ffi::sqlite3,
    prefix: &str,
) -> Result<Vec<String>, PluginDbError> {
    exec_raw_sql_with_busy_retry(raw, "BEGIN IMMEDIATE;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)?;
    let res = (|| -> Result<Vec<String>, PluginDbError> {
        let mut objects: Vec<(String, String)> = Vec::new();
        let stmt = prepare_single_statement(
            raw,
            "SELECT type, name, tbl_name FROM sqlite_master WHERE type IN ('trigger', 'view', 'index', 'table') AND name NOT LIKE 'sqlite_%'",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        loop {
            let rc = unsafe { ffi::sqlite3_step(stmt.0) };
            match rc {
                ffi::SQLITE_ROW => {
                    let kind = col_text(stmt.0, 0);
                    let name = col_text(stmt.0, 1);
                    let tbl_name = col_text(stmt.0, 2);
                    // For indexes and triggers, verify BOTH the owning `tbl_name` starts with
                    // `prefix` AND `tbl_name` is NOT a core protected table — so purge can NEVER
                    // drop a core index (e.g., `idx_agents_*`, `idx_sessions_*`) regardless of
                    // naming! For tables and views, verify `name` itself starts with `prefix` and
                    // is neither a core table nor a core shared read view.
                    let owns_object = match kind.as_str() {
                        "index" | "trigger" => {
                            !tbl_name.is_empty()
                                && tbl_name.starts_with(prefix)
                                && !is_core_protected_table(&tbl_name)
                        }
                        "table" | "view" => {
                            name.starts_with(prefix)
                                && !is_core_protected_table(&name)
                                && !CORE_SHARED_READ_VIEWS.contains(&name.as_str())
                        }
                        _ => false,
                    };
                    if owns_object && is_safe_sql_ident(&name) {
                        objects.push((kind, name));
                    }
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
            }
        }
        drop(stmt);

        // Drop triggers -> views -> indexes -> tables cleanly.
        let order = |k: &str| match k {
            "trigger" => 0,
            "view" => 1,
            "index" => 2,
            "table" => 3,
            _ => 4,
        };
        objects.sort_by_key(|(k, n)| (order(k), n.clone()));

        let mut dropped = Vec::new();
        for (kind, name) in objects {
            let kw = match kind.as_str() {
                "trigger" => "TRIGGER",
                "view" => "VIEW",
                "index" => "INDEX",
                "table" => "TABLE",
                _ => continue,
            };
            exec_raw_sql(raw, &format!("DROP {kw} IF EXISTS \"{name}\";"))?;
            dropped.push(name);
        }
        Ok(dropped)
    })();

    match res {
        Ok(dropped) => {
            exec_raw_sql_with_busy_retry(raw, "COMMIT;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)?;
            Ok(dropped)
        }
        Err(err) => {
            let _ = exec_raw_sql(raw, "ROLLBACK;");
            Err(err)
        }
    }
}

fn execute_clear_volatile_prefix(
    raw: *mut ffi::sqlite3,
    prefix: &str,
    denial_log: &Arc<Mutex<VecDeque<AuthorizerDenial>>>,
) -> Result<u64, PluginDbError> {
    exec_raw_sql_with_busy_retry(raw, "BEGIN IMMEDIATE;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)?;
    let mut auth_ctx = AuthorizerContext {
        plugin_id: format!("volatile_clear:{prefix}"),
        own_prefix: prefix.to_string(),
        derived_read_tables: HashSet::new(),
        derived_read_view_prefixes: HashMap::new(),
        allow_write: true,
        saw_alter_table: false,
        saw_own_ddl: false,
        created_view_name: None,
        reindex_targets: Vec::new(),
        denials: Vec::new(),
        ..Default::default()
    };
    let res = (|| -> Result<u64, PluginDbError> {
        let mut tables = Vec::new();
        let stmt = prepare_single_statement(
            raw,
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )
        .map_err(|(_, m)| PluginDbError::Store(m))?;
        loop {
            let rc = unsafe { ffi::sqlite3_step(stmt.0) };
            match rc {
                ffi::SQLITE_ROW => {
                    let name = col_text(stmt.0, 0);
                    if name.starts_with(prefix)
                        && !is_core_protected_table(&name)
                        && is_safe_sql_ident(&name)
                    {
                        tables.push(name);
                    }
                }
                ffi::SQLITE_DONE => break,
                _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
            }
        }
        drop(stmt);

        // Execute every volatile DELETE under a strict prefix-scoped AuthorizerGuard so even a
        // pre-existing trigger on a volatile table can NEVER touch core or other-plugin tables.
        let _auth_guard = AuthorizerGuard::install(raw, &mut auth_ctx);
        let mut deleted = 0u64;
        for table in tables {
            let del = match prepare_single_statement(raw, &format!("DELETE FROM \"{table}\"")) {
                Ok(s) => s,
                Err((rc, m)) => {
                    if rc == ffi::SQLITE_AUTH || !auth_ctx.denials.is_empty() {
                        return Err(PluginDbError::AuthorizerDenied {
                            message: m,
                            denials: std::mem::take(&mut auth_ctx.denials),
                        });
                    }
                    return Err(PluginDbError::Store(m));
                }
            };
            let rc = unsafe { ffi::sqlite3_step(del.0) };
            match rc {
                ffi::SQLITE_DONE => {}
                ffi::SQLITE_AUTH => {
                    return Err(PluginDbError::AuthorizerDenied {
                        message: last_sqlite_error(raw),
                        denials: std::mem::take(&mut auth_ctx.denials),
                    });
                }
                _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
            }
            deleted += unsafe { ffi::sqlite3_changes(raw) }.max(0) as u64;
        }
        Ok(deleted)
    })();

    if !auth_ctx.denials.is_empty() {
        record_and_log_denials(&auth_ctx.denials, denial_log);
    }

    match res {
        Ok(deleted) => {
            exec_raw_sql_with_busy_retry(raw, "COMMIT;", PLUGIN_TXN_BUSY_MAX_ATTEMPTS)?;
            Ok(deleted)
        }
        Err(err) => {
            let _ = exec_raw_sql(raw, "ROLLBACK;");
            if let PluginDbError::AuthorizerDenied { ref denials, .. } = err {
                record_and_log_denials(denials, denial_log);
            }
            Err(err)
        }
    }
}

fn list_scoped_tables(
    raw: *mut ffi::sqlite3,
    policy: &PluginDbPolicy,
) -> Result<Vec<PluginTableInfo>, PluginDbError> {
    let stmt = prepare_single_statement(
        raw,
        "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' ORDER BY name ASC",
    )
    .map_err(|(_, m)| PluginDbError::Store(m))?;
    let mut out = Vec::new();
    loop {
        let rc = unsafe { ffi::sqlite3_step(stmt.0) };
        match rc {
            ffi::SQLITE_ROW => {
                let kind = col_text(stmt.0, 0);
                let name = col_text(stmt.0, 1);
                if name.starts_with(&policy.prefix) {
                    out.push(PluginTableInfo {
                        name,
                        kind,
                        access: "read_write".into(),
                    });
                } else if policy.derived_read_tables.contains(&name) {
                    out.push(PluginTableInfo {
                        name,
                        kind,
                        access: "read".into(),
                    });
                }
            }
            ffi::SQLITE_DONE => break,
            _ => return Err(PluginDbError::Store(last_sqlite_error(raw))),
        }
    }
    Ok(out)
}

fn col_text(stmt: *mut ffi::sqlite3_stmt, col: c_int) -> String {
    let ptr = unsafe { ffi::sqlite3_column_text(stmt, col) };
    let len = unsafe { ffi::sqlite3_column_bytes(stmt, col) }.max(0) as usize;
    if ptr.is_null() || len == 0 {
        String::new()
    } else {
        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
        String::from_utf8_lossy(bytes).into_owned()
    }
}

fn sha256_bytes(input: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(input);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Parse an `ALTER TABLE <src> RENAME TO <dst>` statement (ignoring SQL comments and string
/// literals) and return the unquoted `<dst>` table name, or `None` for non-table-rename alters
/// (such as `ADD COLUMN` or `RENAME [COLUMN] <old> TO <new>`).
fn extract_alter_rename_to_target(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut tokens: Vec<String> = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment: -- ... \n
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment: /* ... */
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        // Quoted identifier or string literal
        if matches!(b, b'"' | b'`' | b'\'') {
            let quote = b;
            i += 1;
            let mut val = String::new();
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        val.push(quote as char);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                val.push(bytes[i] as char);
                i += 1;
            }
            tokens.push(val);
            continue;
        }
        // Bracketed identifier [name]
        if b == b'[' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != b']' {
                i += 1;
            }
            tokens.push(sql[start..i].to_string());
            if i < bytes.len() {
                i += 1;
            }
            continue;
        }
        if b.is_ascii_alphanumeric() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(sql[start..i].to_string());
            continue;
        }
        tokens.push((b as char).to_string());
        i += 1;
    }

    // Look for `RENAME` immediately followed by `TO` and then `<target_name>`.
    for idx in 0..tokens.len() {
        if tokens[idx].eq_ignore_ascii_case("RENAME")
            && tokens
                .get(idx + 1)
                .is_some_and(|t| t.eq_ignore_ascii_case("TO"))
        {
            return tokens.get(idx + 2).cloned();
        }
    }
    None
}

fn generate_plugin_token(plugin_id: &str) -> String {
    // Two v4 UUIDs provide 244+ bits of OS CSPRNG entropy without adding a new crate dependency.
    let u1 = uuid::Uuid::new_v4();
    let u2 = uuid::Uuid::new_v4();
    let mut raw = [0u8; 32];
    raw[..16].copy_from_slice(u1.as_bytes());
    raw[16..].copy_from_slice(u2.as_bytes());
    format!(
        "{PLUGIN_CREDENTIAL_PREFIX}{plugin_id}_{}",
        URL_SAFE_NO_PAD.encode(raw)
    )
}
