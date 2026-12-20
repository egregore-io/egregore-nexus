//! Allowlist-enforced continuous bounded retention pruning for `nexus.db` history tables
//! (`T-1866` Slice 1, per `docs/nexus-storage-layout`).
//!
//! Retention rules:
//! - `keep`: definitional tables — and the safe default for ANY undeclared table — are NEVER
//!   pruned by the retention pruner.
//! - `14d`: history-type tables explicitly registered as `RetentionClass::Days14` are pruned
//!   continuously in small bounded batches (`<= 500` rows per short transaction).
//! - `transport.db` keeps existing delivery semantics (delete on delivery, handoff/hold
//!   undelivered, 24h user-deletable dead letters via `consumer_bus`).

use std::collections::BTreeMap;

use libsql::params;
use nexus_common::NexusError;

use crate::Store;

/// 14-day retention window in milliseconds for history-type records in `nexus.db`.
pub const RETENTION_14D_MS: i64 = 14 * 86_400_000;

/// 24-hour retention window in milliseconds (dead letters and live-view snapshots).
pub const RETENTION_24H_MS: i64 = 86_400_000;

/// Maximum rows deleted per single bounded prune transaction.
pub const DEFAULT_PRUNE_BATCH_LIMIT: usize = 500;

/// Hard upper bound per batch so no retention pass can monopolize the writer lock.
pub const MAX_PRUNE_BATCH_LIMIT: usize = 500;

/// Declarative per-table retention class in `nexus.db`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionClass {
    /// Definitional records (and default for any undeclared table): never auto-pruned.
    Keep,
    /// History-type records pruned continuously past 14 days using `timestamp_column`.
    Days14 { timestamp_column: String },
}

/// Strict SQL identifier validation (`^[A-Za-z_][A-Za-z0-9_]{0,63}$`).
pub fn is_safe_sql_ident(ident: &str) -> bool {
    let bytes = ident.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// Explicit allowlist of per-table retention classes for `nexus.db`.
///
/// Any table not explicitly registered as [`RetentionClass::Days14`] defaults to
/// [`RetentionClass::Keep`] and is refused by [`RetentionRegistry::prune_table_batch`].
#[derive(Debug, Clone, Default)]
pub struct RetentionRegistry {
    tables: BTreeMap<String, RetentionClass>,
}

impl RetentionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a table's declared retention class after validating its SQL identifier(s).
    pub fn register(
        &mut self,
        table: impl Into<String>,
        class: RetentionClass,
    ) -> Result<(), NexusError> {
        let table = table.into();
        if !is_safe_sql_ident(&table) {
            return Err(NexusError::Invalid(format!(
                "invalid retention table identifier '{table}'"
            )));
        }
        if let RetentionClass::Days14 {
            ref timestamp_column,
        } = class
        {
            if !is_safe_sql_ident(timestamp_column) {
                return Err(NexusError::Invalid(format!(
                    "invalid retention timestamp column identifier '{timestamp_column}'"
                )));
            }
        }
        self.tables.insert(table, class);
        Ok(())
    }

    /// Remove a table entry (for example when a plugin is purged).
    pub fn unregister(&mut self, table: &str) {
        self.tables.remove(table);
    }

    /// Effective retention class for `table`. Undeclared tables ALWAYS default to `Keep`.
    pub fn class_for(&self, table: &str) -> RetentionClass {
        self.tables
            .get(table)
            .cloned()
            .unwrap_or(RetentionClass::Keep)
    }

    /// List all tables explicitly declared as `Days14` eligible for bounded pruning.
    pub fn days14_tables(&self) -> Vec<(&str, &str)> {
        self.tables
            .iter()
            .filter_map(|(table, class)| match class {
                RetentionClass::Days14 { timestamp_column } => {
                    Some((table.as_str(), timestamp_column.as_str()))
                }
                RetentionClass::Keep => None,
            })
            .collect()
    }

    /// Delete at most `batch_limit` (clamped to `1..=MAX_PRUNE_BATCH_LIMIT`) expired rows
    /// (`timestamp_column < now_ms - RETENTION_14D_MS`) from `table` ONLY IF `table` is explicitly
    /// registered in this allowlist as [`RetentionClass::Days14`].
    ///
    /// Refuses `Keep` and undeclared tables so no definitional table can ever be pruned.
    pub async fn prune_table_batch(
        &self,
        store: &Store,
        table: &str,
        now_ms: i64,
        batch_limit: usize,
    ) -> Result<u64, NexusError> {
        let timestamp_column = match self.tables.get(table) {
            Some(RetentionClass::Days14 { timestamp_column }) => timestamp_column.as_str(),
            Some(RetentionClass::Keep) => {
                return Err(NexusError::Invalid(format!(
                    "refusing to prune table '{table}': declared retention class is keep"
                )));
            }
            None => {
                return Err(NexusError::Invalid(format!(
                    "refusing to prune undeclared table '{table}': undeclared tables default to keep"
                )));
            }
        };
        let cutoff_ms = now_ms.saturating_sub(RETENTION_14D_MS);
        prune_allowlisted_batch(store, table, timestamp_column, cutoff_ms, batch_limit).await
    }
}

async fn prune_allowlisted_batch(
    store: &Store,
    table: &str,
    timestamp_column: &str,
    cutoff_ms: i64,
    batch_limit: usize,
) -> Result<u64, NexusError> {
    let limit = batch_limit.clamp(1, MAX_PRUNE_BATCH_LIMIT) as i64;
    let sql = format!(
        "DELETE FROM \"{table}\" WHERE rowid IN (\
         SELECT rowid FROM \"{table}\" WHERE \"{timestamp_column}\" < ?1 LIMIT ?2\
         )"
    );

    let tx = if store.has_split_authority() {
        store.begin_identity_write_txn("retention_prune").await?
    } else {
        store.begin_write_txn("retention_prune").await?
    };

    match tx.execute(&sql, params![cutoff_ms, limit]).await {
        Ok(deleted) => {
            tx.commit().await?;
            Ok(deleted)
        }
        Err(err) => {
            let _ = tx.rollback(&err).await;
            Err(err)
        }
    }
}
