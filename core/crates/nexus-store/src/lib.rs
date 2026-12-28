//! # nexus-store
//!
//! The durable libSQL store for Nexus (foundation layer, backend spec §4). The daemon is the
//! **sole writer**; the gateway holds a read-only Drizzle view. This crate owns the schema +
//! migrations and exposes the per-table repositories every higher crate consumes through them.
//!
//! - [`Store`] — the libSQL connection handle ([`Store::open`] + idempotent [`Store::migrate`]).
//! - [`repos`] — the project-scoped repositories: sessions, messages, the `in_flight` delivery
//!   state machine, threads, topics, notifications, and materialized agent-session history.
//! - [`search_index`] — FTS5 helpers with a caller-supplied `scope_sql` `WHERE` fragment so
//!   `nexus-search` can inject the per-agent scope. Semantic vectors are plugin-owned.

pub mod backup;
pub mod client_key;
pub mod command_kinds;
pub mod daemon_store;
pub mod delivery_retention;
mod error;
pub mod events;
pub mod lens_store;
pub mod logs_db;
pub mod migrate;
pub mod peer_caller;
pub mod plugin_db;
pub mod repos;
pub mod retention;
pub mod search_index;
pub mod state;
pub mod types;

pub use daemon_store::{
    derive_transport_path, DaemonStore, TransportReconcileReport, CORE_SHARED_READ_VIEWS,
};
pub use lens_store::{
    validate_lens_ident, LensBatchRequest, LensBatchResult, LensChangeEvent, LensChangeSignal,
    LensChangeVisibility, LensChangesPage, LensExpectChanges, LensFilter, LensFilterOp,
    LensMutationReceipt, LensOrderBy, LensOrderDir, LensReadRequest, LensReadResult,
    LensStoreBackend, LensStoreError, LensWriteOp, LensWriteOpKind, SqliteLensStore,
    DEFAULT_LENS_CHANGE_LOG_RETENTION, DEFAULT_LENS_READ_ROWS, DEFAULT_LENS_RECEIPT_RETENTION,
    MAX_LENS_BATCH_OPS, MAX_LENS_CHANGES_LIMIT, MAX_LENS_MUTATION_ID_BYTES, MAX_LENS_READ_ROWS,
    MAX_LENS_SUBJECT_BYTES,
};
pub use logs_db::{
    append_emergency_spool, nexus_logs_db_path, nexus_logs_dir, retention_failure_log_record,
    retention_log_record, spawn_logs_db_writer, spawn_logs_db_writer_with_config, ArchiveStats,
    LogQuery, LogRetentionConfig, LogsDb, LogsDbWriterHandle, RetentionStats,
};
#[doc(hidden)]
pub use migrate::{migrate_identity_with_fault, MigrationFault};
pub use plugin_db::{
    compute_sqlite_table_digest_sync, is_core_protected_table, list_legacy_sqlite_tables_sync,
    read_legacy_sqlite_table_digest_sync, read_legacy_sqlite_table_page_sync,
    validate_table_prefix, validate_table_prefix_for_tier, AuthorizerDenial, LegacyTablePage,
    PluginBatchMode, PluginBatchResult, PluginDbEngine, PluginDbError, PluginDbPolicy,
    PluginQueryResult, PluginStorageTier, PluginTableInfo, PluginWriteBudget,
    PublishedDataWatch, SqlParam,
    SqlStatement, TableDigestSummary, PLUGIN_CREDENTIAL_PREFIX, PRIVILEGED_ONLY_PREFIXES,
    RESERVED_PLUGIN_PREFIXES,
};
pub use repos::{RemoteDevicePolicyRow, RemoteDeviceResources, RemoteDeviceRow};
pub use retention::{
    RetentionClass, RetentionRegistry, DEFAULT_PRUNE_BATCH_LIMIT, RETENTION_14D_MS,
    RETENTION_24H_MS,
};
pub use search_index::SearchHit;
pub use state::{Store, StoreLocation, StoreOpenProfile, WriteTxn};
