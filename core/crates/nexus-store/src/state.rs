//! The [`Store`] handle — the embedded libSQL connection the daemon owns as the sole durable
//! writer. Durable repositories borrow `store.conn`; the volatile stream schemas are attached to
//! that same daemon-owned connection.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use libsql::{params::IntoParams, Builder, Connection, Rows};
use tokio::sync::{Mutex, OwnedMutexGuard};

use nexus_common::NexusError;

use crate::error::store_err;
use crate::events::StoreEventBus;

/// A cloneable handle for the daemon's embedded durable libSQL connection.
#[derive(Clone)]
pub struct StoreConnection {
    current: Connection,
}

impl StoreConnection {
    fn new(conn: Connection) -> Self {
        Self { current: conn }
    }

    /// Execute a statement on the current durable connection.
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> libsql::Result<u64> {
        const MAX_BUSY_ATTEMPTS: usize = 40;
        const BUSY_RETRY_DELAY: Duration = Duration::from_millis(25);

        let params = params.into_params()?;
        let mut busy_attempt = 0;
        loop {
            let conn = self.raw();
            let result = conn.execute(sql, params.clone()).await;
            match result {
                Ok(changed) => return Ok(changed),
                Err(err) if is_retryable_busy_error(&err) && busy_attempt < MAX_BUSY_ATTEMPTS => {
                    busy_attempt += 1;
                    tokio::time::sleep(BUSY_RETRY_DELAY).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Execute a batch on the current durable connection.
    pub async fn execute_batch(&self, sql: &str) -> libsql::Result<()> {
        self.raw().execute_batch(sql).await.map(|_| ())
    }

    /// Execute a transactional batch on the current durable connection.
    ///
    /// This is intentionally never retried after an error; callers receive the exact embedded
    /// transaction result and decide how to settle their durable intent.
    pub async fn execute_transactional_batch(&self, sql: &str) -> libsql::Result<()> {
        self.raw()
            .execute_transactional_batch(sql)
            .await
            .map(|_| ())
    }

    /// Query rows from the current durable connection.
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> libsql::Result<Rows> {
        self.raw().query(sql, params).await
    }

    /// Snapshot the current raw libSQL connection for code that must hold one connection across a
    /// multi-step transaction.
    pub fn raw(&self) -> Connection {
        self.current.clone()
    }
}

/// Bounded retry parameters for `COMMIT` / `ROLLBACK` when a concurrent task on the same
/// shared `:memory:` connection holds an active `libsql::Rows` (`sqlite3_stmt`) and SQLite
/// returns `SQLITE_BUSY: cannot commit/rollback transaction - SQL statements in progress`.
const TXN_END_MAX_BUSY_ATTEMPTS: usize = 80;
const TXN_END_BUSY_RETRY_BASE_MS: u64 = 5;
const TXN_END_BUSY_RETRY_MAX_MS: u64 = 25;

fn txn_end_retry_delay(attempt: usize) -> Duration {
    let shift = attempt.saturating_sub(1).min(3) as u32;
    let ms = TXN_END_BUSY_RETRY_BASE_MS
        .saturating_mul(1u64 << shift)
        .min(TXN_END_BUSY_RETRY_MAX_MS);
    Duration::from_millis(ms)
}

async fn rollback_conn_with_retry(conn: &Connection, label: &str) -> Result<bool, libsql::Error> {
    let mut attempt = 0;
    loop {
        if conn.is_autocommit() {
            return Ok(false);
        }
        match conn.execute("ROLLBACK", ()).await {
            Ok(_) => return Ok(true),
            Err(err) if is_retryable_busy_error(&err) && attempt < TXN_END_MAX_BUSY_ATTEMPTS => {
                attempt += 1;
                tracing::debug!(
                    target: "nexus_store::write_txn",
                    txn = %label,
                    attempt,
                    error = %err,
                    "ROLLBACK busy; retrying"
                );
                tokio::time::sleep(txn_end_retry_delay(attempt)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

struct CoreWriteActiveGuard(Arc<std::sync::atomic::AtomicUsize>);

impl CoreWriteActiveGuard {
    fn acquire(counter: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for CoreWriteActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// An explicit `BEGIN IMMEDIATE` write transaction over the store connection.
///
/// A `WriteTxn` holds the store's write lock, opens one real embedded transaction, and rolls back
/// from `Drop` if the owning future is cancelled, so an aborted task cannot leave the connection
/// holding the WAL write lock.
pub struct WriteTxn {
    conn: Connection,
    label: String,
    guard: Option<OwnedMutexGuard<()>>,
    core_write_guard: Option<CoreWriteActiveGuard>,
    active: bool,
}

impl WriteTxn {
    /// Fail loudly if the pinned embedded connection unexpectedly returns to autocommit.
    fn guard_in_txn(&self, when: &str) -> Result<(), NexusError> {
        if self.conn.is_autocommit() {
            return Err(NexusError::Store(format!(
                "write transaction '{}' lost transaction state {when}; the embedded connection is \
                 back in autocommit, so no further statements will be executed",
                self.label
            )));
        }
        Ok(())
    }

    /// Execute a statement inside this transaction.
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<u64, NexusError> {
        self.guard_in_txn("before a statement")?;
        let changed = self.conn.execute(sql, params).await.map_err(store_err)?;
        self.guard_in_txn("during a statement")?;
        Ok(changed)
    }

    /// Execute a batch inside this transaction.
    pub async fn execute_batch(&self, sql: &str) -> Result<(), NexusError> {
        self.guard_in_txn("before a statement batch")?;
        self.conn.execute_batch(sql).await.map_err(store_err)?;
        self.guard_in_txn("during a statement batch")?;
        Ok(())
    }

    /// Query rows inside this transaction.
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<Rows, NexusError> {
        self.guard_in_txn("before a query")?;
        self.conn.query(sql, params).await.map_err(store_err)
    }

    /// Read the ID from this insert, never from connection-wide state shared across awaits.
    pub(crate) async fn insert_id(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> Result<i64, NexusError> {
        let mut rows = self.query(sql, params).await?;
        let row = rows
            .next()
            .await
            .map_err(store_err)?
            .ok_or_else(|| NexusError::Store("insert returned no ID".into()))?;
        row.get(0).map_err(store_err)
    }

    /// Last insert rowid from this transaction's pinned connection.
    pub fn last_insert_rowid(&self) -> i64 {
        self.conn.last_insert_rowid()
    }

    /// Commit the transaction and release the write lock.
    pub async fn commit(mut self) -> Result<(), NexusError> {
        let mut attempt = 0;
        loop {
            self.guard_in_txn("at commit")?;
            match self.conn.execute("COMMIT", ()).await {
                Ok(_) => {
                    self.active = false;
                    self.guard.take();
                    self.core_write_guard.take();
                    return Ok(());
                }
                Err(err)
                    if is_retryable_busy_error(&err) && attempt < TXN_END_MAX_BUSY_ATTEMPTS =>
                {
                    attempt += 1;
                    tracing::debug!(
                        target: "nexus_store::write_txn",
                        txn = %self.label,
                        attempt,
                        error = %err,
                        "COMMIT busy; retrying"
                    );
                    tokio::time::sleep(txn_end_retry_delay(attempt)).await;
                }
                Err(err) => return Err(store_err(err)),
            }
        }
    }

    /// Roll back after `original` failed. The original error stays primary; a rollback failure is
    /// appended so neither is swallowed. A connection already back in autocommit has no active
    /// transaction left to roll back — that counts as rolled back, not as a second failure.
    pub async fn rollback(mut self, original: &NexusError) -> Result<(), NexusError> {
        if let Err(err) = rollback_conn_with_retry(&self.conn, &self.label).await {
            return Err(NexusError::Store(format!(
                "{original}; rollback failed: {err}"
            )));
        }
        self.active = false;
        self.guard.take();
        self.core_write_guard.take();
        Ok(())
    }

    /// Confirm only a successful explicit rollback while still owning the writer guard.
    /// Already-autocommit state cannot prove how the transaction ended. On rollback failure,
    /// leave ownership with `Drop`, exactly as the legacy rollback API does.
    pub(crate) async fn rollback_confirmed(
        mut self,
        original: &NexusError,
    ) -> Result<bool, NexusError> {
        let confirmed = match rollback_conn_with_retry(&self.conn, &self.label).await {
            Ok(confirmed) => confirmed,
            Err(err) => {
                return Err(NexusError::Store(format!(
                    "{original}; rollback failed: {err}"
                )));
            }
        };
        self.active = false;
        self.guard.take();
        self.core_write_guard.take();
        Ok(confirmed)
    }
}

impl Drop for WriteTxn {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        // The owning future can be aborted mid-transaction (session teardown, daemon shutdown). A
        // dropped transaction must still release SQLite's write lock or the daemon wedges every
        // writer — the exact class this type exists to kill.
        let conn = self.conn.clone();
        let label = self.label.clone();
        let guard = self.guard.take();
        let core_write_guard = self.core_write_guard.take();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _write_guard = guard;
                let _core_guard = core_write_guard;
                if let Err(err) = rollback_conn_with_retry(&conn, &label).await {
                    tracing::error!(
                        target: "nexus_store::write_txn",
                        txn = %label,
                        error = %err,
                        "failed to roll back dropped write transaction"
                    );
                }
            });
        } else {
            tracing::error!(
                target: "nexus_store::write_txn",
                txn = %label,
                "dropped active write transaction outside a tokio runtime; cannot roll back"
            );
        }
    }
}

/// SQLite open profile controlling memory residency and journaling pragmas per WAL authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOpenProfile {
    /// Compatibility default for unit/legacy callers.
    Default,
    /// Persistent `nexus.db`: held hot in memory (`cache_size`, `mmap_size`) + WAL + hardened schema.
    Persistent,
    /// Core `transport.db`: WAL on its own writer lock with dedicated cache and mmap sizing.
    Transport,
}

/// A handle to the recorded libSQL store. Wraps one durable [`libsql::Connection`]; the daemon is
/// the sole durable writer (the gateway's Drizzle view is read-only). Repos query durable state
/// through [`Store::conn`]. `migrate()` also prepares the volatile `mem` stream database in
/// anonymous memory. An explicit `NEXUS_STREAM_DB_PATH` opts nonstandard deployments into a named
/// cross-process stream file.
pub struct Store {
    pub(crate) delivery_policy:
        Arc<std::sync::RwLock<crate::delivery_retention::DeliveryRetention>>,
    /// The live libSQL connection. Public so repos (and the migration test) can issue queries.
    pub conn: StoreConnection,
    /// Canonical path to the file-backed SQLite database when opened on disk (`None` for `:memory:`).
    db_path: Option<PathBuf>,
    /// Optional file-backed identity/continuity authority. When absent (legacy/unit stores),
    /// identity and transport intentionally share `conn` for compatibility.
    identity_authority: Option<Arc<Store>>,
    /// Explicitly configured SQLite file used for cross-process live stream lanes. `None` uses an
    /// anonymous in-memory stream database, which is the production daemon default.
    stream_db_path: Option<String>,
    /// In-process store write topics for daemon-local wakeups.
    events: StoreEventBus,
    /// Serializes explicit write transactions on this handle's shared connection — two tasks
    /// issuing raw `BEGIN IMMEDIATE` on one connection would nest and error. Per-Store (not
    /// global): the hazard is per-connection, and the daemon is the only durable store owner.
    write_lock: Arc<Mutex<()>>,
    /// Count of active/waiting Core writers on this authority so `PluginDbEngine` can yield
    /// briefly before starting a plugin write transaction (cross-connection core-first priority).
    core_writers_active: Arc<std::sync::atomic::AtomicUsize>,
    /// Serializes split-authority `history_outbox` drains against `hook.metadata.merge` so a
    /// concurrent drain can never insert stale metadata after a merge updates `history_outbox`
    /// and then retire the updated outbox row. Always acquired BEFORE `write_lock` / identity
    /// `write_lock`.
    history_drain_lock: Arc<Mutex<()>>,
    /// Serializes presence mutation plus its post-commit realtime projection across services that
    /// share this store handle. This is separate from `write_lock`: presence paths use repository
    /// autocommit writes and may emit asynchronously before releasing this guard.
    presence_transition_lock: Arc<Mutex<()>>,
    /// Serializes every mutation of the volatile child stream lane (`mem.child_stream_*`) so
    /// admission counts, bound enforcement and loss accounting never interleave across tasks.
    /// It is not a SQL transaction: unrelated writers on the shared connection are untouched.
    child_lane_gate: Arc<Mutex<()>>,
    /// The daemon's configured child lane bounds, set once at wiring so every writer of the lane
    /// (the sink and the harness passes) admits through the same bounds.
    child_stream_bounds: Arc<std::sync::OnceLock<crate::repos::ChildStreamBounds>>,
    /// Serializes volatile `mem.stream_events` mutations and tracks row/byte retention bounds
    /// plus per-session eviction watermarks.
    stream_events_tracker: Arc<Mutex<crate::repos::stream_events::StreamEventsTracker>>,
    /// One-shot schema initialization guards for lazy extension tables (avoids repeating
    /// `CREATE TABLE IF NOT EXISTS` DDL on every hot-path query).
    schema_guards: Arc<std::sync::Mutex<std::collections::HashSet<&'static str>>>,
    /// Per-store counter of durable conversation-step allocation writes.
    step_store_writes: Arc<std::sync::atomic::AtomicU64>,
    // Keep the database handle alive for the lifetime of the connection (in-memory dbs are
    // dropped with their `Database`).
    _db: Arc<libsql::Database>,
}

/// Parsed store location. Remote URLs remain classified only so legacy configurations fail with a
/// precise migration error instead of becoming accidental filenames.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreLocation {
    Memory,
    LocalPath(String),
    RemoteUrl(String),
}

impl StoreLocation {
    /// Parse a user/config supplied store location.
    pub fn parse(raw: &str) -> StoreLocation {
        let location = raw.trim();
        if location == ":memory:" {
            return StoreLocation::Memory;
        }
        if let Some(rest) = location.strip_prefix("file:") {
            return StoreLocation::LocalPath(file_url_path(rest));
        }
        if is_remote_url(location) {
            return StoreLocation::RemoteUrl(location.to_string());
        }
        StoreLocation::LocalPath(location.to_string())
    }
}

impl Store {
    /// Open (or create) the store at `location`. Pass `":memory:"` for an ephemeral in-memory DB
    /// (used by tests). Bare paths and `file:` URLs open a local file. Remote URLs are rejected:
    /// only the daemon may own the embedded durable store.
    pub async fn open(location: &str) -> Result<Store, NexusError> {
        Self::open_with_auth(location, None).await
    }

    /// Compatibility entry point retained for callers compiled against the old remote-store API.
    /// `auth_token` is intentionally unused because remote stores are no longer supported.
    pub async fn open_with_auth(
        location: &str,
        _auth_token: Option<&str>,
    ) -> Result<Store, NexusError> {
        Self::open_with_stream_path(location, crate::migrate::resolve_stream_db_path()).await
    }

    /// Select the attached stream authority explicitly without changing process configuration.
    /// Split identity uses anonymous memory: BEGIN IMMEDIATE also locks attached databases, so
    /// sharing transport's named stream file would couple otherwise independent write gates.
    pub(crate) async fn open_with_stream_path(
        location: &str,
        stream_db_path: Option<String>,
    ) -> Result<Store, NexusError> {
        Self::open_with_profile(location, stream_db_path, StoreOpenProfile::Default).await
    }

    /// Open a store strictly read-only (`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only=ON`).
    /// Never creates files, runs migrations, sets `journal_mode=WAL`, or modifies either authority.
    pub async fn open_read_only(location: &str) -> Result<Store, NexusError> {
        let parsed = StoreLocation::parse(location);
        if let StoreLocation::RemoteUrl(url) = &parsed {
            return Err(NexusError::Invalid(format!(
                "remote store URL '{url}' is no longer supported; Nexus uses a daemon-owned embedded store"
            )));
        }
        let db_path = match &parsed {
            StoreLocation::LocalPath(path) => Some(PathBuf::from(path)),
            StoreLocation::Memory => None,
            StoreLocation::RemoteUrl(_) => unreachable!("remote URLs rejected above"),
        };
        let db = match &parsed {
            StoreLocation::Memory => Builder::new_local(":memory:")
                .build()
                .await
                .map_err(store_err)?,
            StoreLocation::LocalPath(path) => Builder::new_local(path)
                .flags(libsql::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .build()
                .await
                .map_err(store_err)?,
            StoreLocation::RemoteUrl(_) => unreachable!("remote URLs rejected above"),
        };
        let db = Arc::new(db);
        let conn = db.connect().map_err(store_err)?;

        let mut pragmas = vec![
            "PRAGMA query_only=ON",
            "PRAGMA temp_store=MEMORY",
            "PRAGMA trusted_schema=OFF",
        ];
        if let StoreLocation::LocalPath(_) = parsed {
            pragmas.push("PRAGMA busy_timeout=1000");
        }
        for pragma in pragmas {
            let mut rows = conn.query(pragma, ()).await.map_err(store_err)?;
            while rows.next().await.map_err(store_err)?.is_some() {}
        }

        Ok(Store {
            conn: StoreConnection::new(conn),
            delivery_policy: Default::default(),
            db_path,
            identity_authority: None,
            stream_db_path: None,
            events: StoreEventBus::new(),
            write_lock: Arc::new(Mutex::new(())),
            core_writers_active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            history_drain_lock: Arc::new(Mutex::new(())),
            presence_transition_lock: Arc::new(Mutex::new(())),
            child_lane_gate: Arc::new(Mutex::new(())),
            child_stream_bounds: Arc::new(std::sync::OnceLock::new()),
            stream_events_tracker: Arc::new(Mutex::new(
                crate::repos::stream_events::StreamEventsTracker::default(),
            )),
            schema_guards: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            step_store_writes: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            _db: db,
        })
    }

    /// Open a store with an explicit WAL/memory profile (`Persistent` for `nexus.db`,
    /// `Transport` for `transport.db`).
    pub(crate) async fn open_with_profile(
        location: &str,
        stream_db_path: Option<String>,
        profile: StoreOpenProfile,
    ) -> Result<Store, NexusError> {
        let parsed = StoreLocation::parse(location);
        if let StoreLocation::RemoteUrl(url) = &parsed {
            return Err(NexusError::Invalid(format!(
                "remote store URL '{url}' is no longer supported; Nexus uses a daemon-owned embedded store"
            )));
        }
        let db_path = match &parsed {
            StoreLocation::LocalPath(path) => Some(PathBuf::from(path)),
            StoreLocation::Memory => None,
            StoreLocation::RemoteUrl(_) => unreachable!("remote URLs rejected above"),
        };
        let db = match &parsed {
            StoreLocation::Memory => Builder::new_local(":memory:")
                .build()
                .await
                .map_err(store_err)?,
            StoreLocation::LocalPath(path) => {
                Builder::new_local(path).build().await.map_err(store_err)?
            }
            StoreLocation::RemoteUrl(_) => unreachable!("remote URLs rejected above"),
        };
        let db = Arc::new(db);
        let conn = db.connect().map_err(store_err)?;

        // Always harden schema execution and keep temp tables in memory.
        for pragma in ["PRAGMA temp_store=MEMORY", "PRAGMA trusted_schema=OFF"] {
            let mut rows = conn.query(pragma, ()).await.map_err(store_err)?;
            while rows.next().await.map_err(store_err)?.is_some() {}
        }

        // WAL is REQUIRED for file-backed authorities (`nexus.db` and `transport.db`) so readers
        // never block writers and each file maintains its own independent write lock.
        if let StoreLocation::LocalPath(_) = parsed {
            let mut pragmas: Vec<String> = vec![
                "PRAGMA busy_timeout=10000".to_string(),
                "PRAGMA journal_mode=WAL".to_string(),
                "PRAGMA synchronous=NORMAL".to_string(),
                "PRAGMA wal_autocheckpoint=1000".to_string(),
            ];
            match profile {
                StoreOpenProfile::Persistent => {
                    let cache_kib = env_positive_i64("NEXUS_DB_CACHE_KIB", 65_536);
                    let mmap_bytes = env_positive_i64("NEXUS_DB_MMAP_BYTES", 268_435_456);
                    pragmas.push(format!("PRAGMA cache_size=-{cache_kib}"));
                    #[cfg(target_pointer_width = "64")]
                    pragmas.push(format!("PRAGMA mmap_size={mmap_bytes}"));
                    #[cfg(not(target_pointer_width = "64"))]
                    let _ = mmap_bytes;
                }
                StoreOpenProfile::Transport => {
                    let cache_kib = env_positive_i64("NEXUS_TRANSPORT_DB_CACHE_KIB", 32_768);
                    let mmap_bytes = env_positive_i64("NEXUS_TRANSPORT_DB_MMAP_BYTES", 134_217_728);
                    pragmas.push(format!("PRAGMA cache_size=-{cache_kib}"));
                    #[cfg(target_pointer_width = "64")]
                    pragmas.push(format!("PRAGMA mmap_size={mmap_bytes}"));
                    #[cfg(not(target_pointer_width = "64"))]
                    let _ = mmap_bytes;
                }
                StoreOpenProfile::Default => {}
            }
            // Use `query` (not `execute`) — PRAGMAs like `journal_mode=WAL` return a row, and
            // libsql's `execute` errors on statements that yield rows. Drain each result.
            for pragma in &pragmas {
                let mut rows = conn.query(pragma, ()).await.map_err(store_err)?;
                while rows.next().await.map_err(store_err)?.is_some() {}
            }
        }

        Ok(Store {
            conn: StoreConnection::new(conn),
            delivery_policy: Default::default(),
            db_path,
            identity_authority: None,
            stream_db_path,
            events: StoreEventBus::new(),
            write_lock: Arc::new(Mutex::new(())),
            core_writers_active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            history_drain_lock: Arc::new(Mutex::new(())),
            presence_transition_lock: Arc::new(Mutex::new(())),
            child_lane_gate: Arc::new(Mutex::new(())),
            child_stream_bounds: Arc::new(std::sync::OnceLock::new()),
            stream_events_tracker: Arc::new(Mutex::new(
                crate::repos::stream_events::StreamEventsTracker::default(),
            )),
            schema_guards: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            step_store_writes: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            _db: db,
        })
    }

    /// Record one durable conversation-step allocation transaction against this store.
    pub fn record_step_store_write(&self) {
        self.step_store_writes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Number of durable conversation-step allocation transactions executed on this store.
    pub fn step_store_write_count(&self) -> u64 {
        self.step_store_writes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// File path of this SQLite authority when file-backed (`None` for `:memory:`).
    pub fn db_path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }

    /// File path of the persistent `nexus.db` backing this store (follows `identity_authority`
    /// when invoked on a `DaemonStore::compatibility_store()` handle so callers never accidentally
    /// target `transport.db`).
    pub fn persistent_db_path(&self) -> Option<&Path> {
        self.identity_authority
            .as_deref()
            .and_then(Store::db_path)
            .or_else(|| self.db_path.as_deref())
    }

    /// Compatibility probe retained for callers compiled against the old remote-store API.
    /// Production stores are always embedded, so this always returns false.
    pub fn is_server_mode(&self) -> bool {
        false
    }

    pub fn stream_db_path(&self) -> Option<&str> {
        self.stream_db_path.as_deref()
    }

    /// Build the compatibility handle used while repositories migrate from one mixed store to
    /// explicit identity and transport authorities.
    pub(crate) fn with_identity_authority(transport: &Store, identity: Arc<Store>) -> Store {
        let step_store_writes = identity.step_store_writes.clone();
        Store {
            conn: transport.conn.clone(),
            delivery_policy: transport.delivery_policy.clone(),
            db_path: transport.db_path.clone(),
            identity_authority: Some(identity),
            stream_db_path: transport.stream_db_path.clone(),
            events: StoreEventBus::new(),
            write_lock: transport.write_lock.clone(),
            core_writers_active: transport.core_writers_active.clone(),
            history_drain_lock: transport.history_drain_lock.clone(),
            presence_transition_lock: transport.presence_transition_lock.clone(),
            child_lane_gate: transport.child_lane_gate.clone(),
            child_stream_bounds: transport.child_stream_bounds.clone(),
            stream_events_tracker: transport.stream_events_tracker.clone(),
            schema_guards: transport.schema_guards.clone(),
            step_store_writes,
            _db: transport._db.clone(),
        }
    }

    /// Return whether lazy schema key `key` has already been initialized on this store.
    pub fn is_schema_initialized(&self, key: &'static str) -> bool {
        self.schema_guards
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(key)
    }

    /// Record lazy schema key `key` as initialized on this store.
    pub fn mark_schema_initialized(&self, key: &'static str) {
        self.schema_guards
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key);
    }

    /// Parent of the durable database, including split-authority compatibility handles.
    pub fn identity_home(&self) -> Option<&Path> {
        self.identity_authority
            .as_deref()
            .unwrap_or(self)
            .db_path()?
            .parent()
    }

    /// Connection for stable identity, resurrection and unsettled-delivery continuity.
    pub fn identity_conn(&self) -> StoreConnection {
        self.identity_authority
            .as_ref()
            .map(|store| store.conn.clone())
            .unwrap_or_else(|| self.conn.clone())
    }

    /// Whether this handle separates persistent identity from boot-scoped transport.
    pub fn has_split_authority(&self) -> bool {
        self.identity_authority.is_some()
    }

    /// Open an explicit write transaction on the identity/continuity authority.
    pub async fn begin_identity_write_txn(&self, label: &str) -> Result<WriteTxn, NexusError> {
        match self.identity_authority.as_ref() {
            Some(identity) => identity.begin_write_txn(label).await,
            None => self.begin_write_txn(label).await,
        }
    }

    /// Guard a split authority's implicit write through its RETURNING cursor's
    /// lifetime. Unified command workers already own this store's write gate;
    /// reacquiring that same mutex here would deadlock them.
    pub async fn lock_split_identity_write(&self) -> Option<OwnedMutexGuard<()>> {
        match self.identity_authority.as_ref() {
            Some(identity) => Some(identity.write_lock.clone().lock_owned().await),
            None => None,
        }
    }

    /// Acquire the write fence for the identity/continuity authority.
    ///
    /// On a split store, this locks the separate identity authority's `write_lock` (the same mutex
    /// held by [`Self::begin_identity_write_txn`] and [`Self::lock_split_identity_write`]) rather
    /// than the boot-scoped transport store's write lock. On a unified store, this locks
    /// `self.write_lock`.
    pub async fn lock_identity_write(&self) -> OwnedMutexGuard<()> {
        match self.identity_authority.as_ref() {
            Some(identity) => identity.write_lock.clone().lock_owned().await,
            None => self.write_lock.clone().lock_owned().await,
        }
    }

    /// Execute one synchronous, clone-isolated native batch on the identity
    /// authority. The async gate also excludes existing multi-step owners.
    pub(crate) async fn execute_identity_write_batch(
        &self,
        label: &str,
        sql: &str,
    ) -> Result<(), NexusError> {
        let identity = self.identity_authority.as_deref().unwrap_or(self);
        identity.execute_write_batch(label, sql).await
    }

    pub(crate) async fn execute_identity_parameterized_write(
        &self,
        label: &str,
        sql: &str,
        params: impl IntoParams,
    ) -> Result<u64, NexusError> {
        let identity = self.identity_authority.as_deref().unwrap_or(self);
        identity
            .execute_parameterized_write(label, sql, params)
            .await
    }

    /// Connection that owns the volatile `mem.stream_events` / `mem.stream_raw` lane.
    pub fn stream_conn(&self) -> Connection {
        self.conn.raw()
    }

    /// Open an explicit write transaction on the durable connection (see [`WriteTxn`]).
    ///
    /// Serializes on this store's write lock first, so concurrent daemon tasks queue instead
    /// of nesting `BEGIN`. `label` names the transaction in wedge/rollback logs.
    pub async fn begin_write_txn(&self, label: &str) -> Result<WriteTxn, NexusError> {
        let core_write_guard = CoreWriteActiveGuard::acquire(self.core_writers_active.clone());
        let guard = self.write_lock.clone().lock_owned().await;
        let conn = self.conn.raw();
        if !conn.is_autocommit() {
            return Err(NexusError::Store(format!(
                "{label}: refusing to join a foreign open transaction"
            )));
        }
        let conn = self.begin_immediate_with_retry(label).await?;
        Ok(WriteTxn {
            conn,
            label: label.to_string(),
            guard: Some(guard),
            core_write_guard: Some(core_write_guard),
            active: true,
        })
    }

    /// Counter incremented while Core writers are waiting on or holding this authority's write
    /// lock (for split stores, tracks the persistent `nexus.db` identity authority).
    pub fn core_writers_active_counter(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        self.identity_authority
            .as_deref()
            .unwrap_or(self)
            .core_writers_active
            .clone()
    }

    /// Serialize an authoritative presence mutation through its realtime fact emission.
    pub async fn lock_presence_transition(&self) -> OwnedMutexGuard<()> {
        self.presence_transition_lock.clone().lock_owned().await
    }

    /// Execute a multi-statement write inside an explicit `BEGIN IMMEDIATE` transaction with
    /// busy retry (avoiding SQLite WAL `DEFERRED` snapshot-upgrade `SQLITE_BUSY` deadlocks
    /// against concurrent `PluginDbEngine` writes on `nexus.db`).
    ///
    /// The in-process write lock serializes this with [`WriteTxn`] users on the same store handle.
    pub async fn execute_write_batch(&self, label: &str, sql: &str) -> Result<(), NexusError> {
        let txn = self.begin_write_txn(label).await?;
        if let Err(err) = txn.execute_batch(sql).await {
            tracing::error!(
                target: "nexus_store::write_txn",
                txn = %label,
                error = %err,
                "transactional write batch failed"
            );
            return Err(match txn.rollback(&err).await {
                Ok(()) => err,
                Err(rollback_err) => rollback_err,
            });
        }
        txn.commit().await
    }

    /// Execute one parameterized authoritative write inside an explicit `BEGIN IMMEDIATE`
    /// transaction with busy retry under the store's write lock.
    pub async fn execute_parameterized_write(
        &self,
        label: &str,
        sql: &str,
        params: impl IntoParams,
    ) -> Result<u64, NexusError> {
        let params = params.into_params().map_err(store_err)?;
        let txn = self.begin_write_txn(label).await?;
        match txn.execute(sql, params).await {
            Ok(changed) => {
                txn.commit().await?;
                Ok(changed)
            }
            Err(error) => {
                tracing::error!(
                    target: "nexus_store::write_txn",
                    txn = %label,
                    error = %error,
                    "parameterized atomic write failed"
                );
                Err(match txn.rollback(&error).await {
                    Ok(()) => error,
                    Err(rollback_err) => rollback_err,
                })
            }
        }
    }

    /// Pin the embedded connection and retry only SQLite busy/locked failures before the
    /// transaction starts. Once `BEGIN IMMEDIATE` succeeds, nothing is replayed.
    async fn begin_immediate_with_retry(&self, label: &str) -> Result<Connection, NexusError> {
        const MAX_ATTEMPTS: usize = 40;
        const RETRY_DELAY: Duration = Duration::from_millis(50);

        let mut attempt = 0;
        let conn = self.conn.raw();
        loop {
            match conn.execute("BEGIN IMMEDIATE", ()).await {
                Ok(_) => return Ok(conn),
                Err(err) if is_retryable_busy_error(&err) && attempt < MAX_ATTEMPTS => {
                    attempt += 1;
                    tracing::warn!(
                        target: "nexus_store::write_txn",
                        txn = %label,
                        attempt,
                        error = %err,
                        "BEGIN IMMEDIATE busy; retrying"
                    );
                    tokio::time::sleep(RETRY_DELAY).await;
                }
                Err(err) => {
                    return Err(NexusError::Store(format!(
                        "write transaction '{label}' could not begin: {err}"
                    )))
                }
            }
        }
    }

    /// This store's write-transaction gate. For callers that manage their own transaction guard
    /// (the materializer): acquire this BEFORE issuing a raw `BEGIN` on [`Store::conn`].
    pub fn write_lock(&self) -> Arc<Mutex<()>> {
        self.write_lock.clone()
    }

    pub(crate) fn history_drain_lock(&self) -> Arc<Mutex<()>> {
        self.history_drain_lock.clone()
    }

    /// The child stream lane's mutation gate (see the field). Held by every lane mutation for
    /// its whole admission-insert-account sequence.
    pub(crate) fn child_lane_gate(&self) -> Arc<Mutex<()>> {
        self.child_lane_gate.clone()
    }

    /// The volatile `mem.stream_events` retention tracker and mutation lock.
    pub(crate) fn stream_events_tracker(
        &self,
    ) -> Arc<Mutex<crate::repos::stream_events::StreamEventsTracker>> {
        self.stream_events_tracker.clone()
    }

    /// Record the daemon's configured child lane bounds once; later calls keep the first value.
    /// Returns the effective bounds.
    pub fn configure_child_stream_bounds(
        &self,
        bounds: crate::repos::ChildStreamBounds,
    ) -> crate::repos::ChildStreamBounds {
        let _ = self.child_stream_bounds.set(bounds);
        self.child_stream_bounds()
    }

    /// The configured child lane bounds, or the defaults before the daemon configured them.
    pub fn child_stream_bounds(&self) -> crate::repos::ChildStreamBounds {
        self.child_stream_bounds.get().copied().unwrap_or_default()
    }

    /// In-process write topics for daemon-local wakeups.
    pub fn events(&self) -> &StoreEventBus {
        &self.events
    }

    /// Compatibility diagnostic retained after remote reconnection was removed.
    pub fn connection_generation(&self) -> u64 {
        0
    }

    /// Current generation for in-process command-intent inserts.
    ///
    /// A caller snapshots this before checking the queue; if an insert lands after the check but
    /// before it awaits, [`Self::wait_for_command_intent_after`] returns immediately instead of
    /// losing the wake.
    pub fn command_intents_epoch(&self) -> u64 {
        self.events.command_intent_inserted().epoch()
    }

    /// Signal that a command intent was inserted through this store handle.
    pub fn notify_command_intent_inserted(&self) {
        self.events.command_intent_inserted().signal();
    }

    /// Signal that any command-queue transition committed through this store handle.
    pub fn notify_command_queue_changed(&self) {
        self.events.command_queue_changed().signal();
    }

    /// Wait until this store handle observes a command-intent insert after `epoch`.
    pub async fn wait_for_command_intent_after(&self, epoch: u64) {
        self.events
            .command_intent_inserted()
            .wait_after(epoch)
            .await;
    }

    /// Current generation for terminal command-intent transitions.
    pub fn command_completions_epoch(&self) -> u64 {
        self.events.command_intent_completed().epoch()
    }

    /// Wait until any command intent reaches a terminal state after `epoch`.
    ///
    /// Held daemon IPC responders re-read their one command row after this wake. The durable row
    /// remains authoritative; this in-process topic only removes result polling.
    pub async fn wait_for_command_completion_after(&self, epoch: u64) {
        self.events
            .command_intent_completed()
            .wait_after(epoch)
            .await;
    }
    /// Current allocated size (in bytes) of this handle's primary transport database (`PRAGMA
    /// page_count * page_size`).
    pub async fn transport_db_size_bytes(&self) -> Result<Option<u64>, NexusError> {
        pragma_db_size_bytes(&self.conn).await
    }

    /// Current allocated size (in bytes) of the split file-backed identity database, when split
    /// authority is active (`None` on single-store test handles to avoid double-counting).
    pub async fn identity_db_size_bytes(&self) -> Result<Option<u64>, NexusError> {
        match self.identity_authority.as_ref() {
            Some(identity) => pragma_db_size_bytes(&identity.conn).await,
            None => Ok(None),
        }
    }

    /// Ask SQLite to release as much non-essential page-cache memory as possible on the transport
    /// connection and (when split) the identity connection.
    pub async fn shrink_memory(&self) -> Result<(), NexusError> {
        pragma_shrink_memory(&self.conn).await?;
        if let Some(identity) = self.identity_authority.as_ref() {
            pragma_shrink_memory(&identity.conn).await?;
        }
        Ok(())
    }
}

async fn pragma_db_size_bytes(conn: &StoreConnection) -> Result<Option<u64>, NexusError> {
    let Some(page_count) = pragma_single_i64(conn, "PRAGMA page_count").await? else {
        return Ok(None);
    };
    let Some(page_size) = pragma_single_i64(conn, "PRAGMA page_size").await? else {
        return Ok(None);
    };
    let pages = u64::try_from(page_count.max(0)).unwrap_or(0);
    let size = u64::try_from(page_size.max(0)).unwrap_or(0);
    Ok(Some(pages.saturating_mul(size)))
}

async fn pragma_single_i64(conn: &StoreConnection, sql: &str) -> Result<Option<i64>, NexusError> {
    let mut rows = conn.query(sql, ()).await.map_err(store_err)?;
    match rows.next().await.map_err(store_err)? {
        Some(row) => row.get::<i64>(0).map(Some).map_err(store_err),
        None => Ok(None),
    }
}

async fn pragma_shrink_memory(conn: &StoreConnection) -> Result<(), NexusError> {
    let mut rows = conn
        .query("PRAGMA shrink_memory", ())
        .await
        .map_err(store_err)?;
    while rows.next().await.map_err(store_err)?.is_some() {}
    Ok(())
}

fn is_remote_url(location: &str) -> bool {
    location.starts_with("libsql://")
        || location.starts_with("http://")
        || location.starts_with("https://")
}

fn is_retryable_busy_error(err: &libsql::Error) -> bool {
    let message = err.to_string().to_ascii_lowercase();
    message.contains("database is locked")
        || message.contains("database is busy")
        || message.contains("sqlite_busy")
        || message.contains("sql statements in progress")
        || message.contains("busy")
        || message.contains("locked")
}

fn file_url_path(rest: &str) -> String {
    if let Some(path) = rest.strip_prefix("///") {
        format!("/{path}")
    } else {
        rest.to_string()
    }
}

fn env_positive_i64(var: &str, default: i64) -> i64 {
    std::env::var(var)
        .ok()
        .and_then(|raw| raw.trim().parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_busy_errors_as_retryable() {
        assert!(is_retryable_busy_error(&libsql::Error::SqliteFailure(
            5,
            "database is locked".into()
        )));
        assert!(is_retryable_busy_error(&libsql::Error::SqliteFailure(
            5,
            "SQLITE_BUSY: database is busy".into()
        )));
        assert!(is_retryable_busy_error(&libsql::Error::SqliteFailure(
            5,
            "cannot commit transaction - SQL statements in progress".into()
        )));
        assert!(is_retryable_busy_error(&libsql::Error::SqliteFailure(
            5,
            "cannot rollback transaction - SQL statements in progress".into()
        )));
        assert!(!is_retryable_busy_error(&libsql::Error::SqliteFailure(
            19,
            "UNIQUE constraint failed".into()
        )));
    }

    #[tokio::test]
    async fn execute_write_batch_rolls_back_all_steps_on_error() {
        let store = Store::open(":memory:").await.expect("store");
        store
            .conn
            .execute(
                "CREATE TABLE batch_probe (id INTEGER PRIMARY KEY, body TEXT)",
                (),
            )
            .await
            .expect("schema");

        let error = store
            .execute_write_batch(
                "batch_probe",
                "INSERT INTO batch_probe (body) VALUES ('first');
                 INSERT INTO definitely_missing_table (body) VALUES ('boom');",
            )
            .await
            .expect_err("bad statement should fail the batch");
        assert!(error.to_string().contains("definitely_missing_table"));

        let mut rows = store
            .conn
            .query("SELECT COUNT(*) FROM batch_probe", ())
            .await
            .expect("count query");
        let row = rows.next().await.expect("row").expect("count row");
        let count = row.get::<i64>(0).expect("count");
        assert_eq!(count, 0, "transactional batch must not partially commit");
    }
}
