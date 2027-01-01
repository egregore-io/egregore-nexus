//! Daemon storage ownership split (`T-1866` Slice 1, per `docs/nexus-storage-layout`).
//!
//! The daemon opens two WAL SQLite files with independent writer locks:
//! - `nexus.db`: persistent core continuity state, declared read-only core shared views, and all
//!   plugin-prefixed tables (held hot in memory via `cache_size` and `mmap_size`). Core never
//!   drops, migrates, reads, or interprets plugin-prefixed tables.
//! - `transport.db`: file-backed core message transport (`messages`, `in_flight`, `reply_contexts`,
//!   `settled_message_hook_metadata`) so in-flight messages survive daemon restarts while remaining
//!   lock-isolated from persistent and plugin writes. Boot reconciliation runs in separate
//!   per-file transactions: pre-restart `injecting` rows are marked terminal
//!   `error`/`delivery_outcome_unknown` (never reset to `pending`, preventing double delivery),
//!   and `pending` transport rows without a matching `pending` durable obligation are dropped so
//!   boot recovery never double-restores or resurrects dead-lettered rows.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use libsql::params;
use nexus_common::{now, NexusError};

use crate::migrate::{
    resolve_stream_db_path, IDENTITY_MODEL_REPORT_SCHEMA_NAME, TRANSPORT_SCHEMA_NAME,
};
use crate::repos::inbox::DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE;
use crate::state::StoreOpenProfile;
use crate::Store;

pub const PERSISTENT_CONTINUITY_TABLES: &[&str] = &[
    "account_attachment_versions",
    "account_bindings",
    "agent_acl_grants",
    "agent_credentials",
    "agent_proxy_overrides",
    "agent_runtimes",
    "agents",
    "bus_consumers",
    "bus_channels",
    "bus_subscribers",
    "bus_positions",
    "bus_latest",
    "bus_receipts",
    "bus_audit",
    "bus_dead",
    "chat_turn_owners",
    "chat_plain_pieces",
    "command_intent_events",
    "command_intents",
    "command_queue_mutations",
    "conversation_step_counters",
    "conversation_steps",
    "core_thread_messages",
    "core_non_thread_messages",
    "core_delivery_receipts",
    "core_delivery_receipt_resolutions",
    "core_history_imports",
    "daemon_state",
    "delivery_obligations",
    "identity_sessions",
    "initial_prompt_deliveries",
    "native_thread_bindings",
    "producer_identities",
    "remote_device_policy",
    "remote_devices",
    "retired_model_runtime_ids",
    "routing_thread_members",
    "routing_threads",
    "session_bindings",
    "sources",
];

pub const VOLATILE_TRANSPORT_TABLES: &[&str] = &[
    "agent_group_members",
    "agent_groups",
    "agent_session_messages",
    "agent_session_stream_cursors",
    "agent_session_turns",
    "developer_event_topics",
    "developer_events",
    "history_outbox",
    "history_outbox_quarantine",
    "hook_notices",
    "hook_notices_due",
    "in_flight",
    "inbox_subscription_batches",
    "inbox_subscriptions",
    "live_sessions",
    "message_answers",
    "messages",
    "reply_contexts",
    "sessions",
    "settled_message_hook_metadata",
    "stream_events",
    "stream_raw",
    "subscriptions",
    "thread_members",
    "threads",
    "topics",
];

pub const GATEWAY_ONLY_PRODUCT_TABLES: &[&str] = &[
    "message_vectors",
    "messages_fts",
    "notifications",
    "projects",
    "transcript_archive",
];

/// Core-declared read-only shared views in `nexus.db` that plugins and the Gateway may consume via
/// manifest `storage.consumes` (`plugin: "core"`) without accessing raw core tables.
pub const CORE_SHARED_READ_VIEWS: &[&str] = &[
    "core_shared_thread_messages_v1",
    "core_shared_delivery_receipts_v1",
    "core_shared_threads_v1",
    "core_shared_thread_members_v1",
    "core_shared_topics_v1",
    "core_shared_topic_subscriptions_v1",
    "core_shared_runtime_status_v1",
    "core_shared_sessions_v1",
    "core_shared_delivery_v1",
];

const IDENTITY_SCHEMA: &str = include_str!("../../../migrations/identity/0001_identity.sql");
const TRANSPORT_SCHEMA: &str = include_str!("../../../migrations/transport/0001_transport.sql");

const CORE_SHARED_READ_VIEWS_SQL: &str = "
CREATE VIEW IF NOT EXISTS core_shared_sessions_v1 AS
SELECT
  r.runtime_id AS session_id,
  r.agent_id AS agent_id,
  a.project AS project,
  a.name AS name,
  r.harness AS harness,
  r.cwd AS cwd,
  r.presence AS presence,
  r.active AS active,
  r.started_at AS started_at,
  r.stopped_at AS stopped_at
FROM agent_runtimes r
LEFT JOIN agents a ON a.agent_id = r.agent_id;

DROP VIEW IF EXISTS core_shared_delivery_v1;
CREATE VIEW IF NOT EXISTS core_shared_delivery_v1 AS
SELECT
  message_id,
  recipient_agent_id,
  recipient_runtime_id,
  state,
  error_json,
  attempt,
  created_at,
  updated_at
FROM delivery_obligations;

CREATE VIEW IF NOT EXISTS core_shared_threads_v1 AS
SELECT
  thread_id,
  name,
  project,
  archived_at,
  created_at,
  COALESCE(updated_at, archived_at, created_at) AS updated_at
FROM routing_threads;

CREATE VIEW IF NOT EXISTS core_shared_thread_members_v1 AS
SELECT
  thread_id,
  agent_id,
  session_name,
  joined_at,
  left_at
FROM routing_thread_members;

CREATE VIEW IF NOT EXISTS core_shared_topics_v1 AS
SELECT
  channel AS topic,
  project,
  owner,
  COALESCE(created_at, 0) AS created_at,
  COALESCE(updated_at, created_at, 0) AS updated_at
FROM bus_channels
WHERE kind = 'normal';

CREATE VIEW IF NOT EXISTS core_shared_topic_subscriptions_v1 AS
SELECT
  s.channel AS topic,
  s.consumer AS agent_id,
  s.team AS group_name,
  CAST(COALESCE(c.cursor, 0) AS TEXT) AS cursor,
  COALESCE(s.subscribed_at, 0) AS created_at,
  COALESCE(s.updated_at, s.subscribed_at, 0) AS updated_at
FROM bus_subscribers s
LEFT JOIN bus_consumers c ON c.consumer = s.consumer;

DROP VIEW IF EXISTS core_shared_runtime_status_v1;
CREATE VIEW core_shared_runtime_status_v1 AS
SELECT
  r.runtime_id AS runtime_id,
  NULL AS session_id,
  r.agent_id AS agent_id,
  r.harness AS harness,
  COALESCE(r.transport, 'pty') AS mode,
  r.transport AS backend,
  CASE
    WHEN r.active = 1 AND r.stopped_at IS NULL THEN COALESCE(r.presence, 'online')
    ELSE 'stopped'
  END AS status,
  r.started_at AS started_at,
  COALESCE(r.stopped_at, r.last_heartbeat, r.started_at) AS updated_at,
  r.launch_account_ref AS account_ref,
  CASE
    WHEN r.active = 1 AND r.stopped_at IS NULL AND lower(COALESCE(r.presence, 'online')) NOT IN ('stopped', 'offline', 'stale')
      THEN r.account_login_handle
    ELSE NULL
  END AS account_login_handle,
  CASE
    WHEN r.active = 1 AND r.stopped_at IS NULL AND lower(COALESCE(r.presence, 'online')) NOT IN ('stopped', 'offline', 'stale')
      THEN r.account_login_name
    ELSE NULL
  END AS account_login_name,
  COALESCE(r.model_report_revision, 0) AS model_report_revision,
  COALESCE(r.supervision_revision, 0) AS supervision_revision,
  r.model_report_json AS model_report_json,
  r.supervision_report_json AS supervision_report_json
FROM agent_runtimes r;
";

/// Summary of idempotent boot-time reconciliation performed on `transport.db` against `nexus.db`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportReconcileReport {
    /// Stale boot-ephemeral rows cleared from `live_sessions` and `sessions`.
    pub cleared_live_sessions: u64,
    /// Pre-restart `in_flight` rows in `injecting` whose durable obligation in `nexus.db` was
    /// already fenced as `injecting` (or missing/settled) — marked terminal
    /// `error`/`delivery_outcome_unknown` (never reset to `pending`, preventing double delivery).
    pub marked_injecting_unknown: u64,
    /// Pre-restart `in_flight` rows in `injecting` whose durable obligation in `nexus.db` is still
    /// `pending` or `notified` (crashed after transport claim, BEFORE the identity fence was
    /// written — never admitted to a harness) — safely requeued to `pending`.
    pub requeued_pre_fence_injecting: u64,
    /// Pending `in_flight` rows in `transport.db` with no matching `pending` or `notified` durable
    /// obligation in `nexus.db` (settled, dead-lettered, injecting, or orphaned) dropped on boot.
    pub dropped_orphan_in_flight: u64,
    /// Orphan `messages` rows with zero remaining `in_flight` rows cleaned up (`on delivery`).
    pub cleaned_delivered_messages: u64,
}

/// Derive the sibling `transport.db` location for a given `identity_path`.
///
/// - `":memory:"` keeps `":memory:"` for ephemeral unit tests.
/// - `<dir>/nexus.db` maps to `<dir>/transport.db` (per `docs/nexus-storage-layout`).
/// - Any other file name `<dir>/<stem>.db` maps to `<dir>/<stem>.transport.db` so parallel tests
///   sharing `/tmp` never collide on one filename.
pub fn derive_transport_path(identity_path: &str) -> String {
    let trimmed = identity_path.trim();
    if trimmed == ":memory:" {
        return ":memory:".to_string();
    }
    let bare = trimmed.strip_prefix("file:").unwrap_or(trimmed);
    let path = Path::new(bare);
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let derived = if file_name == "nexus.db" {
        parent.join("transport.db")
    } else if let Some(stem) = file_name.strip_suffix(".db") {
        parent.join(format!("{stem}.transport.db"))
    } else {
        parent.join(format!("{file_name}.transport.db"))
    };
    derived.to_string_lossy().into_owned()
}

/// The daemon's two explicit WAL storage authorities (`nexus.db` and `transport.db`).
pub struct DaemonStore {
    identity: Arc<Store>,
    transport: Arc<Store>,
    identity_path: Option<PathBuf>,
    transport_path: Option<PathBuf>,
    reconcile_report: TransportReconcileReport,
}

/// Returns `true` when a live daemon holds `daemon.lock` for the `NEXUS_HOME` owning `db_path`.
/// Checks both `db_path.parent()` and `db_path.parent().parent()` without creating or modifying
/// the lock file.
fn daemon_lock_held_for_db(db_path: &Path) -> bool {
    let Some(parent) = db_path.parent() else {
        return false;
    };
    let mut candidates = vec![parent.join("daemon.lock")];
    if let Some(grandparent) = parent.parent() {
        candidates.push(grandparent.join("daemon.lock"));
    }
    candidates
        .into_iter()
        .any(|lock_path| is_lock_file_held(&lock_path))
}

#[cfg(unix)]
fn is_lock_file_held(lock_path: &Path) -> bool {
    use std::os::fd::AsRawFd;
    let file = match std::fs::OpenOptions::new().read(true).open(lock_path) {
        Ok(f) => f,
        Err(_) => return false,
    };
    // SAFETY: non-blocking advisory flock probe on a valid read-only FD we own.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        let _ = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
        false
    } else {
        let err = std::io::Error::last_os_error();
        err.kind() == std::io::ErrorKind::WouldBlock || matches!(err.raw_os_error(), Some(11 | 35))
    }
}

#[cfg(not(unix))]
fn is_lock_file_held(lock_path: &Path) -> bool {
    let Ok(body) = std::fs::read_to_string(lock_path) else {
        return false;
    };
    let Some(pid) = body
        .split_whitespace()
        .next()
        .and_then(|s| s.parse::<u32>().ok())
    else {
        return false;
    };
    nexus_common::process_ids::runtime_process_ids_for_pid(pid).is_some()
}

impl DaemonStore {
    /// Open only the persistent `nexus.db` authority strictly read-only (`SQLITE_OPEN_READ_ONLY`
    /// + `PRAGMA query_only=ON`). Never opens `transport.db`, migrates, prunes, drains the outbox,
    /// or runs `reconcile_transport_on_boot`.
    pub async fn open_identity_read_only(identity_path: &str) -> Result<Store, NexusError> {
        Store::open_read_only(identity_path).await
    }

    /// Open the persistent `nexus.db` and sibling `transport.db` authorities for the daemon
    /// process that already holds the exclusive `daemon.lock` for this `NEXUS_HOME`.
    pub async fn open_for_daemon_boot(identity_path: &str) -> Result<Self, NexusError> {
        let transport_path = derive_transport_path(identity_path);
        Self::open_with_transport_inner(identity_path, &transport_path, true).await
    }

    /// Open the persistent `nexus.db` authority and its sibling file-backed `transport.db`
    /// authority, each in WAL mode with its own independent write lock.
    ///
    /// Refuses to open a file-backed store (and therefore refuses to run boot reconciliation)
    /// when a live daemon holds `daemon.lock` for that directory.
    pub async fn open(identity_path: &str) -> Result<Self, NexusError> {
        let transport_path = derive_transport_path(identity_path);
        Self::open_with_transport_inner(identity_path, &transport_path, false).await
    }

    /// Open `nexus.db` and `transport.db` at explicit paths (each with its own WAL lock).
    ///
    /// Refuses to run boot reconciliation when a live daemon holds `daemon.lock` for either path.
    pub async fn open_with_transport(
        identity_path: &str,
        transport_path: &str,
    ) -> Result<Self, NexusError> {
        Self::open_with_transport_inner(identity_path, transport_path, false).await
    }

    async fn open_with_transport_inner(
        identity_path: &str,
        transport_path: &str,
        caller_holds_daemon_lock: bool,
    ) -> Result<Self, NexusError> {
        if !caller_holds_daemon_lock {
            for candidate in [identity_path, transport_path] {
                if let crate::StoreLocation::LocalPath(ref file_path) =
                    crate::StoreLocation::parse(candidate)
                {
                    if daemon_lock_held_for_db(Path::new(file_path)) {
                        return Err(NexusError::Store(format!(
                            "refusing to open daemon store '{file_path}' with boot reconciliation while a live daemon holds daemon.lock"
                        )));
                    }
                }
            }
        }
        // Keep the compatibility stream schema anonymous on identity. Only transport attaches
        // `NEXUS_STREAM_DB_PATH` (read by Gateway's `streamStoreRelay.ts`), preserving the exact
        // pre-0.3.0 stream relay behavior without coupling identity and transport write locks.
        let identity = Arc::new(
            Store::open_with_profile(identity_path, None, StoreOpenProfile::Persistent).await?,
        );
        if let crate::StoreLocation::LocalPath(ref file_path) =
            crate::StoreLocation::parse(identity_path)
        {
            if let Ok(Some(old_marker)) = identity.schema_upgrade_needed().await {
                if let Err(err) = crate::backup::backup_database_before_migration(
                    Path::new(file_path),
                    &old_marker,
                ) {
                    tracing::warn!(
                        target: "nexus_store::backup",
                        path = %file_path,
                        from_schema = %old_marker,
                        error = %err,
                        "pre-migration database backup failed; proceeding with migration"
                    );
                }
            }
        }
        identity.migrate().await?;
        identity
            .conn
            .execute_batch(include_str!(
                "../../../migrations/identity/chat_history.sql"
            ))
            .await
            .map_err(store_error)?;
        // Replace destructive unknown-table pruning with explicit core-authority cleanup:
        // drop only known misplaced transport/gateway tables, NEVER plugin-prefixed tables!
        prune_known_non_authoritative(
            &identity,
            &[VOLATILE_TRANSPORT_TABLES, GATEWAY_ONLY_PRODUCT_TABLES],
        )
        .await?;
        identity
            .conn
            .execute_batch(IDENTITY_SCHEMA)
            .await
            .map_err(store_error)?;
        identity
            .conn
            .execute_batch(include_str!(
                "../../../migrations/identity/consumer_bus.sql"
            ))
            .await
            .map_err(store_error)?;
        identity
            .conn
            .execute_batch(include_str!(
                "../../../migrations/0005_core_thread_messages.sql"
            ))
            .await
            .map_err(store_error)?;
        // T-1868 Slice 1b: idempotent column upgrades for existing nexus.db stores before
        // publishing core_shared_*_v1 views.
        ensure_column_if_missing(&identity, "routing_threads", "updated_at", "INTEGER").await?;
        ensure_column_if_missing(&identity, "routing_thread_members", "left_at", "INTEGER").await?;
        ensure_column_if_missing(&identity, "bus_channels", "updated_at", "INTEGER").await?;
        ensure_column_if_missing(&identity, "bus_subscribers", "updated_at", "INTEGER").await?;
        ensure_column_if_missing(
            &identity,
            "agent_runtimes",
            "supervision_revision",
            "INTEGER NOT NULL DEFAULT 0",
        )
        .await?;
        ensure_column_if_missing(&identity, "agent_runtimes", "model_report_json", "TEXT").await?;
        ensure_column_if_missing(
            &identity,
            "agent_runtimes",
            "supervision_report_json",
            "TEXT",
        )
        .await?;
        ensure_column_if_missing(&identity, "agent_runtimes", "launch_account_ref", "TEXT").await?;
        ensure_column_if_missing(&identity, "agent_runtimes", "account_login_handle", "TEXT")
            .await?;
        ensure_column_if_missing(&identity, "agent_runtimes", "account_login_name", "TEXT").await?;
        ensure_column_if_missing(&identity, "delivery_obligations", "error_json", "TEXT").await?;
        identity
            .conn
            .execute_batch(
                "UPDATE routing_threads SET updated_at = COALESCE(archived_at, created_at) WHERE updated_at IS NULL;
                 UPDATE bus_channels SET updated_at = COALESCE(created_at, 0) WHERE updated_at IS NULL;
                 UPDATE bus_subscribers SET updated_at = COALESCE(subscribed_at, 0) WHERE updated_at IS NULL;",
            )
            .await
            .map_err(store_error)?;
        identity
            .conn
            .execute_batch(CORE_SHARED_READ_VIEWS_SQL)
            .await
            .map_err(store_error)?;
        identity
            .conn
            .execute_batch(crate::repos::SESSION_MINT_SCHEMA_SQL)
            .await
            .map_err(store_error)?;
        identity
            .conn
            .execute_batch(crate::repos::SESSION_MINT_CHECKPOINT_SCHEMA_SQL)
            .await
            .map_err(store_error)?;
        identity
            .conn
            .execute_batch(crate::repos::CONVERSATION_STEPS_SCHEMA_SQL)
            .await
            .map_err(store_error)?;
        for col in [
            "operator_override_pubkey",
            "operator_override_sig",
            "operator_override_reason",
        ] {
            if !identity.column_exists("session_mints", col).await? {
                identity
                    .conn
                    .execute(
                        &format!("ALTER TABLE session_mints ADD COLUMN {col} TEXT"),
                        (),
                    )
                    .await
                    .map_err(store_error)?;
            }
        }
        identity
            .mark_schema_variant(IDENTITY_MODEL_REPORT_SCHEMA_NAME)
            .await?;

        let transport = Arc::new(
            Store::open_with_profile(
                transport_path,
                resolve_stream_db_path(),
                StoreOpenProfile::Transport,
            )
            .await?,
        );
        transport.migrate().await?;
        prune_known_non_authoritative(
            &transport,
            &[PERSISTENT_CONTINUITY_TABLES, GATEWAY_ONLY_PRODUCT_TABLES],
        )
        .await?;
        transport
            .conn
            .execute_batch(TRANSPORT_SCHEMA)
            .await
            .map_err(store_error)?;
        // Idempotent column ensure so file-backed `transport.db` reopens cleanly after restart.
        ensure_column_if_missing(&transport, "in_flight", "bus_requeued_at", "INTEGER").await?;
        transport.mark_schema_variant(TRANSPORT_SCHEMA_NAME).await?;

        transport
            .conn
            .execute_batch(include_str!(
                "../../../migrations/transport/0002_history_outbox.sql"
            ))
            .await
            .map_err(store_error)?;
        transport
            .conn
            .execute_batch(include_str!(
                "../../../migrations/transport/0003_hook_notices.sql"
            ))
            .await
            .map_err(store_error)?;
        // Older writers could link listeners to another table's row ID. Remove both
        // kinds of orphan before a future notice can reuse a dangling sequence.
        transport
            .conn
            .execute_batch(
                "DELETE FROM hook_notices_due WHERE NOT EXISTS
                (SELECT 1 FROM hook_notices WHERE seq = hook_notices_due.seq);
             DELETE FROM hook_notices WHERE NOT EXISTS
                (SELECT 1 FROM hook_notices_due WHERE seq = hook_notices.seq);",
            )
            .await
            .map_err(store_error)?;
        ensure_column_if_missing(
            &transport,
            "history_outbox_quarantine",
            "settled_at",
            "BIGINT",
        )
        .await?;
        let split = Store::with_identity_authority(&transport, identity.clone());
        let mut recovered = 0;
        loop {
            let batch = crate::repos::thread_history::drain_batch(&split).await?;
            if batch == 0 {
                break;
            }
            recovered += batch;
        }
        tracing::info!(target: "nexus::boot", recovered, "history.outbox.recovered");
        let reconcile_report = reconcile_transport_on_boot(&identity, &transport).await?;
        if reconcile_report.cleared_live_sessions > 0
            || reconcile_report.marked_injecting_unknown > 0
            || reconcile_report.requeued_pre_fence_injecting > 0
            || reconcile_report.dropped_orphan_in_flight > 0
            || reconcile_report.cleaned_delivered_messages > 0
        {
            tracing::info!(
                target: "nexus::boot",
                cleared_live_sessions = reconcile_report.cleared_live_sessions,
                marked_injecting_unknown = reconcile_report.marked_injecting_unknown,
                requeued_pre_fence_injecting = reconcile_report.requeued_pre_fence_injecting,
                dropped_orphan_in_flight = reconcile_report.dropped_orphan_in_flight,
                cleaned_delivered_messages = reconcile_report.cleaned_delivered_messages,
                "reconciled transport.db against nexus.db on daemon boot"
            );
        } else {
            tracing::debug!(
                target: "nexus::boot",
                "reconciled transport.db against nexus.db on daemon boot (clean)"
            );
        }

        let identity_pb = identity.db_path().map(Path::to_path_buf);
        let transport_pb = transport.db_path().map(Path::to_path_buf);

        Ok(Self {
            identity,
            transport,
            identity_path: identity_pb,
            transport_path: transport_pb,
            reconcile_report,
        })
    }

    /// Persistent `nexus.db` authority: core continuity, shared views, and all plugin tables.
    pub fn identity(&self) -> &Store {
        &self.identity
    }

    /// File-backed `transport.db` authority: in-flight messages, delivery queues, reply contexts.
    pub fn transport(&self) -> &Store {
        &self.transport
    }

    pub fn identity_arc(&self) -> Arc<Store> {
        self.identity.clone()
    }

    pub fn transport_arc(&self) -> Arc<Store> {
        self.transport.clone()
    }

    pub fn identity_path(&self) -> Option<&Path> {
        self.identity_path.as_deref()
    }

    pub fn transport_path(&self) -> Option<&Path> {
        self.transport_path.as_deref()
    }

    pub fn reconcile_report(&self) -> TransportReconcileReport {
        self.reconcile_report
    }

    /// Transitional application handle: existing service constructors keep one `Store`, while
    /// migrated repositories select `identity_conn()` and transport repositories keep `conn`.
    pub fn compatibility_store(&self) -> Store {
        Store::with_identity_authority(&self.transport, self.identity.clone())
    }
}

/// Drop only explicitly known non-authoritative core/gateway tables, preserving all plugin-owned
/// and unrecognized tables in `nexus.db`.
async fn prune_known_non_authoritative(
    store: &Store,
    foreign_sets: &[&[&str]],
) -> Result<(), NexusError> {
    // Drop cross-table legacy core triggers before pruning known foreign core/gateway tables.
    // Plugin triggers and views are never touched.
    store
        .conn
        .execute_batch(
            "DROP TRIGGER IF EXISTS trg_command_intent_queue_insert;
             DROP TRIGGER IF EXISTS trg_command_intent_queue_update;
             DROP TRIGGER IF EXISTS nexus_broadcast_ingress_insert;
             DROP TRIGGER IF EXISTS in_flight_reply_context_on_injecting;
             DROP VIEW IF EXISTS nexus_broadcast_ingress;
             DROP TABLE IF EXISTS messages_fts;",
        )
        .await
        .map_err(store_error)?;

    let foreign: HashSet<&str> = foreign_sets
        .iter()
        .flat_map(|slice| slice.iter().copied())
        .collect();

    let mut rows = store
        .conn
        .query(
            "SELECT name FROM sqlite_master
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
            (),
        )
        .await
        .map_err(store_error)?;
    let mut drop_tables = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_error)? {
        let table: String = row.get(0).map_err(store_error)?;
        if table != "schema_migrations" && foreign.contains(table.as_str()) {
            drop_tables.push(table);
        }
    }
    drop(rows);

    for table in drop_tables {
        let escaped = table.replace('"', "\"\"");
        store
            .conn
            .execute_batch(&format!("DROP TABLE IF EXISTS \"{escaped}\""))
            .await
            .map_err(store_error)?;
    }
    Ok(())
}

async fn ensure_column_if_missing(
    store: &Store,
    table: &str,
    column: &str,
    definition: &str,
) -> Result<(), NexusError> {
    let mut rows = store
        .conn
        .query(&format!("PRAGMA table_info(\"{table}\")"), ())
        .await
        .map_err(store_error)?;
    let mut exists = false;
    while let Some(row) = rows.next().await.map_err(store_error)? {
        let name: String = row.get(1).map_err(store_error)?;
        if name == column {
            exists = true;
            break;
        }
    }
    drop(rows);
    if !exists {
        store
            .conn
            .execute(
                &format!("ALTER TABLE \"{table}\" ADD COLUMN \"{column}\" {definition}"),
                (),
            )
            .await
            .map_err(store_error)?;
    }
    Ok(())
}

/// Idempotent boot reconciliation across `nexus.db` and `transport.db` (strictly separate per-file
/// transactions — never a cross-file transaction):
/// 1. Read unsettled requeueable (`state IN ('pending', 'notified')`) `delivery_obligations` keys
///    from `nexus.db` (both `(message_id, recipient_agent_id)` and `(message_id, recipient_runtime_id)`).
/// 2. In `transport.db`'s own write transaction:
///    - Clear strictly boot-ephemeral live process presence (`live_sessions`, `sessions`).
///    - For each pre-restart `in_flight` row in `state = 'injecting'`:
///      - If a matching durable obligation in `nexus.db` is still `pending` or `notified`, the
///        daemon crashed after the transport claim and BEFORE writing the durable identity fence
///        (`delivery_obligations.state = 'injecting'`), so the message was never admitted to a
///        harness → reset safely to `pending` so it is delivered.
///      - Otherwise (obligation is `injecting`, or already settled/absent), the outcome is unknown
///        → mark terminal `state = 'error'` with `error_code = 'delivery_outcome_unknown'` (NEVER
///        `'pending'`), matching `delivery_recovery.rs` so a mid-injection crash never
///        double-delivers.
///    - Drop any `state = 'pending'` `in_flight` row that has no matching `pending` or `notified`
///      obligation in `nexus.db` (already delivered, dead-lettered, injecting, or orphaned), and
///      deduplicate duplicate pending rows for the same `(message_id, recipient)`.
///    - Remove any `messages` row with zero remaining `in_flight` rows (`on delivery` cleanup).
async fn reconcile_transport_on_boot(
    identity: &Store,
    transport: &Store,
) -> Result<TransportReconcileReport, NexusError> {
    // Separate read-only snapshot from nexus.db (no cross-file transaction).
    // Include BOTH `pending` and `notified` obligations as requeueable, excluding archived agents
    // whose obligations boot recovery dead-letters immediately.
    let mut requeueable_by_agent: HashSet<(String, String)> = HashSet::new();
    let mut requeueable_by_runtime: HashSet<(String, String)> = HashSet::new();
    {
        let mut rows = identity
            .conn
            .query(
                "SELECT d.message_id, d.recipient_agent_id, d.recipient_runtime_id
                 FROM delivery_obligations d
                 WHERE d.state IN ('pending', 'notified')
                   AND NOT EXISTS (SELECT 1 FROM session_bindings b WHERE b.status = 'archived'
                       AND (b.agent_id = d.recipient_agent_id OR b.core_agent_id = d.recipient_agent_id))",
                (),
            )
            .await
            .map_err(store_error)?;
        while let Some(row) = rows.next().await.map_err(store_error)? {
            let message_id: String = row.get(0).map_err(store_error)?;
            let agent_id: String = row.get(1).map_err(store_error)?;
            let runtime_id: Option<String> = row.get(2).map_err(store_error)?;
            requeueable_by_agent.insert((message_id.clone(), agent_id));
            if let Some(rt) = runtime_id {
                requeueable_by_runtime.insert((message_id, rt));
            }
        }
    }

    let match_requeueable = |message_id: &Option<String>,
                             recipient_agent_id: &Option<String>,
                             recipient_session: &Option<String>|
     -> Option<(String, String)> {
        let mid = message_id.as_deref()?;
        if let Some(aid) = recipient_agent_id.as_deref() {
            let key = (mid.to_string(), aid.to_string());
            if requeueable_by_agent.contains(&key) {
                return Some(key);
            }
        }
        if let Some(sid) = recipient_session.as_deref() {
            let key = (mid.to_string(), sid.to_string());
            if requeueable_by_agent.contains(&key) || requeueable_by_runtime.contains(&key) {
                return Some(key);
            }
        }
        None
    };

    let ts = now();
    let tx = transport
        .begin_write_txn("transport_boot_reconcile")
        .await?;
    let res = async {
        let cleared_live = tx.execute("DELETE FROM live_sessions", ()).await?
            + tx.execute("DELETE FROM sessions", ()).await?;

        // 1. Inspect pre-restart `injecting` rows against nexus.db durable obligations.
        let mut pre_fence_ids: Vec<String> = Vec::new();
        let mut unknown_ids: Vec<String> = Vec::new();
        {
            let mut rows = tx
                .query(
                    "SELECT in_flight_id, message_id, recipient_session, recipient_agent_id
                     FROM in_flight
                     WHERE state = 'injecting'
                     ORDER BY rowid ASC",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await.map_err(store_error)? {
                let in_flight_id: String = row.get(0).map_err(store_error)?;
                let message_id: Option<String> = row.get(1).map_err(store_error)?;
                let recipient_session: Option<String> = row.get(2).map_err(store_error)?;
                let recipient_agent_id: Option<String> = row.get(3).map_err(store_error)?;
                if match_requeueable(&message_id, &recipient_agent_id, &recipient_session).is_some()
                {
                    pre_fence_ids.push(in_flight_id);
                } else {
                    unknown_ids.push(in_flight_id);
                }
            }
        }

        let mut requeued_pre_fence_injecting = 0u64;
        for id in pre_fence_ids {
            requeued_pre_fence_injecting += tx
                .execute(
                    "UPDATE in_flight
                     SET state = 'pending',
                         attempt_started_at = NULL,
                         failed_at = NULL,
                         error_code = NULL,
                         error_reason = NULL,
                         error_details_json = NULL
                     WHERE in_flight_id = ?1",
                    params![id],
                )
                .await?;
        }

        let mut marked_injecting_unknown = 0u64;
        for id in unknown_ids {
            marked_injecting_unknown += tx
                .execute(
                    "UPDATE in_flight
                     SET state = 'error',
                         failed_at = COALESCE(failed_at, ?1),
                         error_code = ?2,
                         error_reason = COALESCE(
                           error_reason,
                           'daemon restarted before the native input receipt settled'
                         )
                     WHERE in_flight_id = ?3",
                    params![ts, DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE, id],
                )
                .await?;
        }

        // 2. Drop any `pending` or `notified` transport row that has no matching active `pending`
        //    or `notified` durable obligation in nexus.db (e.g., settled, dead-lettered, archived,
        //    injecting, or orphaned), and deduplicate if multiple rows reference the same
        //    `(message_id, recipient)`.
        let mut orphan_ids: Vec<String> = Vec::new();
        let mut kept_keys: HashSet<(String, String)> = HashSet::new();
        {
            let mut rows = tx
                .query(
                    "SELECT in_flight_id, message_id, recipient_session, recipient_agent_id
                     FROM in_flight
                     WHERE state IN ('pending', 'notified')
                     ORDER BY rowid ASC",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await.map_err(store_error)? {
                let in_flight_id: String = row.get(0).map_err(store_error)?;
                let message_id: Option<String> = row.get(1).map_err(store_error)?;
                let recipient_session: Option<String> = row.get(2).map_err(store_error)?;
                let recipient_agent_id: Option<String> = row.get(3).map_err(store_error)?;

                if let Some(key) =
                    match_requeueable(&message_id, &recipient_agent_id, &recipient_session)
                {
                    if !kept_keys.insert(key) {
                        orphan_ids.push(in_flight_id);
                    }
                } else {
                    orphan_ids.push(in_flight_id);
                }
            }
        }
        let mut dropped_orphan_in_flight = 0u64;
        for id in orphan_ids {
            dropped_orphan_in_flight += tx
                .execute("DELETE FROM in_flight WHERE in_flight_id = ?1", params![id])
                .await?;
        }

        // 3. Clean up messages that have zero remaining in_flight rows (`on delivery` cleanup).
        let cleaned_delivered = tx
            .execute(
                "DELETE FROM messages
                 WHERE NOT EXISTS (
                   SELECT 1 FROM in_flight f WHERE f.message_id = messages.message_id
                 )",
                (),
            )
            .await?;

        Ok::<TransportReconcileReport, NexusError>(TransportReconcileReport {
            cleared_live_sessions: cleared_live,
            marked_injecting_unknown,
            requeued_pre_fence_injecting,
            dropped_orphan_in_flight,
            cleaned_delivered_messages: cleaned_delivered,
        })
    }
    .await;

    match res {
        Ok(report) => {
            tx.commit().await?;
            Ok(report)
        }
        Err(err) => {
            let _ = tx.rollback(&err).await;
            Err(err)
        }
    }
}

/// One-time `.72` upgrade binding parity (T-1926):
///
/// Pre-`.72` launches stripped `HOME` for isolated Antigravity bindings, so agents bound to an
/// isolated Antigravity account actually ran on the host-default (`personal`) login. Before any
/// `.72` launch enforces isolated `HOME`, rebind those mismatched `account_bindings` rows once
/// to the `host_default` Antigravity account so no agent silently switches accounts on upgrade,
/// and persist an audit record stamped `"system: T-1926 upgrade parity"` in `daemon_state`.
/// One-time T-1926 upgrade binding-parity migration.
///
/// Pre-`.72` launches stripped `HOME` for isolated Antigravity bindings, so agents bound to an
/// isolated Antigravity account actually ran on the host-default (`personal`) login. Before any
/// `.72` launch enforces isolated `HOME`, rebind those mismatched `account_bindings` rows once
/// to the `host_default` Antigravity account resolved via the `accounts.provider` plugin API so
/// no agent silently switches accounts on upgrade, and persist an audit record stamped
/// `"system: T-1926 upgrade parity"` in `daemon_state`.
pub async fn reconcile_upgrade_binding_parity(
    store: &Store,
    target_antigravity_default_account_id: Option<&str>,
) -> Result<(), NexusError> {
    const MARKER_KEY: &str = "t1926.upgrade_binding_parity.v1";
    const AUDIT_ACTOR: &str = "system: upgrade binding parity";

    let conn = store.identity_conn();
    let mut done_rows = conn
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1",
            [MARKER_KEY],
        )
        .await
        .map_err(store_error)?;
    if done_rows.next().await.map_err(store_error)?.is_some() {
        return Ok(());
    }
    drop(done_rows);

    let Some(target_acc) = target_antigravity_default_account_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
    else {
        return Ok(());
    };

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let now_iso = format!("{now_ms}ms");

    let tx = store
        .begin_identity_write_txn("t1926_upgrade_binding_parity")
        .await?;
    let outcome: Result<(), NexusError> = async {
        let mut recheck = tx
            .query(
                "SELECT value FROM daemon_state WHERE key = ?1",
                [MARKER_KEY],
            )
            .await?;
        if recheck.next().await.map_err(store_error)?.is_some() {
            return Ok(());
        }
        drop(recheck);

        let mut bad_rows = tx
            .query(
                "SELECT agent_id, account_id FROM account_bindings \
                 WHERE harness = 'antigravity' AND profile_mode = 'isolated' \
                   AND status = 'active' AND account_id != ?1",
                [target_acc.as_str()],
            )
            .await?;
        let mut to_rebind: Vec<(String, String)> = Vec::new();
        while let Some(row) = bad_rows.next().await.map_err(store_error)? {
            if let (Ok(agent_id), Ok(old_acc)) = (row.get::<String>(0), row.get::<String>(1)) {
                to_rebind.push((agent_id, old_acc));
            }
        }
        drop(bad_rows);

        let mut changes: Vec<serde_json::Value> = Vec::new();
        for (agent_id, old_acc) in to_rebind {
            tx.execute(
                "UPDATE account_bindings \
                 SET account_id = ?1, profile_mode = 'host_default', \
                     env_overrides_json = '{}', expected_handle = NULL, \
                     signed_by = ?2, updated_at_iso = ?3, updated_at = ?4 \
                 WHERE agent_id = ?5 AND harness = 'antigravity'",
                (
                    target_acc.as_str(),
                    AUDIT_ACTOR,
                    now_iso.as_str(),
                    now_ms,
                    agent_id.as_str(),
                ),
            )
            .await?;
            changes.push(serde_json::json!({
                "agentId": agent_id,
                "harness": "antigravity",
                "oldAccountId": old_acc,
                "newAccountId": target_acc,
            }));
        }

        let audit_value = serde_json::json!({
            "actor": AUDIT_ACTOR,
            "appliedAt": now_iso,
            "changes": changes,
        })
        .to_string();
        tx.execute(
            "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
            (MARKER_KEY, audit_value.as_str(), now_ms),
        )
        .await?;
        Ok(())
    }
    .await;
    match outcome {
        Ok(()) => {
            tx.commit().await?;
            Ok(())
        }
        Err(err) => {
            let _ = tx.rollback(&err).await;
            Err(err)
        }
    }
}

fn store_error(error: libsql::Error) -> NexusError {
    NexusError::Store(error.to_string())
}
