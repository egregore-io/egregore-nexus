//! T-1868. Offline & boot-time read-only history transfer. Use only a frozen legacy snapshot
//! and a core database. The caller owns cutover and must leave the legacy store untouched
//! until all datasets validate. No dispatch, tombstones or cleanup during import.
use crate::{
    error::{store_err, store_msg},
    plugin_db::{list_legacy_sqlite_tables_sync, read_legacy_sqlite_table_page_sync},
    state::Store,
};
use libsql::{params, params_from_iter, Connection, Value};
use nexus_common::NexusError;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
type Result<T> = std::result::Result<T, NexusError>;

/// Durable `daemon_state` key recording verified one-time legacy history import completion so
/// restarts never resurrect rows deleted after cutover.
pub const LEGACY_HISTORY_IMPORT_MARKER_KEY: &str = "core.history.legacy_import.v1";
/// Durable `daemon_state` key recording non-fatal legacy history import warnings (skipped conflict
/// counts, kinds, and IDs, or an unreadable legacy store) so Lens can surface them without
/// blocking daemon startup.
pub const LEGACY_HISTORY_IMPORT_WARNING_KEY: &str = "core.history.legacy_import.warning";
const LEGACY_HISTORY_SKIP_DECISION_PREFIX: &str = "core.history.legacy_import.skip.";
const LEGACY_HISTORY_MIGRATION_ID: &str = "legacy_history_v1";
const LEGACY_HISTORY_ALLOWLIST: &[&str] = &["bus_messages", "delivery_outcomes"];
const IMPORT_BATCH_SIZE: usize = 500;
const MAX_WARNING_SKIPPED_IDS: usize = 50;
const MAX_WARNING_ID_BYTES: usize = 128;
const MAX_WARNING_ERROR_BYTES: usize = 512;
const MAX_WARNING_JSON_BYTES: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Dataset {
    Threads,
    NonThreads,
    Receipts,
}

impl Dataset {
    fn name(self) -> &'static str {
        match self {
            Self::Threads => "core_thread_messages",
            Self::NonThreads => "core_non_thread_messages",
            Self::Receipts => "core_delivery_receipts",
        }
    }
    fn columns(self) -> &'static str {
        match self {
            Self::Threads | Self::NonThreads => {
                "message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,project,sender_session_id,idempotency_key"
            }
            Self::Receipts => "message_id,recipient_agent_id,delivered_at,stage,settled_at",
        }
    }
    fn keys(self) -> usize {
        if matches!(self, Self::Threads | Self::NonThreads) {
            1
        } else {
            2
        }
    }
    fn header(self) -> Vec<u8> {
        format!("nexus-history-v1/{}/{}\n", self.name(), self.columns()).into_bytes()
    }
    fn source(self) -> &'static str {
        match self {
            Self::Threads => {
                "SELECT message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,NULL,NULL,NULL FROM bus_messages WHERE kind='thread' OR thread_id IS NOT NULL"
            }
            Self::NonThreads => {
                "SELECT message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,NULL,NULL,NULL FROM bus_messages WHERE kind!='thread' AND thread_id IS NULL"
            }
            Self::Receipts => {
                "SELECT message_id,recipient_agent_id,CASE WHEN state IN ('delivered','acked') THEN settled_at ELSE NULL END,state,settled_at FROM delivery_outcomes WHERE settled_at IS NOT NULL"
            }
        }
    }
}

/// One skipped or conflicting legacy history row recorded without overwriting `nexus.db`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyHistoryConflict {
    pub kind: String,
    pub dataset: String,
    pub id: String,
}

/// Summary returned by [`import_legacy_gateway_history_if_present`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LegacyHistoryImportReport {
    pub legacy_present: bool,
    pub already_imported: bool,
    pub threads_inserted: usize,
    pub threads_verified: usize,
    pub non_threads_inserted: usize,
    pub non_threads_verified: usize,
    pub receipts_inserted: usize,
    pub receipts_verified: usize,
    pub by_kind: BTreeMap<String, usize>,
    pub skipped_conflicts: Vec<LegacyHistoryConflict>,
    pub conflicts_by_kind: BTreeMap<String, usize>,
    pub unreadable_error: Option<String>,
}

impl LegacyHistoryImportReport {
    pub fn has_warnings(&self) -> bool {
        !self.skipped_conflicts.is_empty() || self.unreadable_error.is_some()
    }

    pub fn skipped_ids(&self) -> Vec<String> {
        self.skipped_conflicts
            .iter()
            .map(|c| c.id.clone())
            .collect()
    }
}

struct DatasetImportOutcome {
    inserted: usize,
    verified: usize,
    conflicts: Vec<LegacyHistoryConflict>,
    skipped_by_kind: BTreeMap<String, usize>,
}

// Keep the exchange independent of SQL syntax and driver-specific type codes.
// Neither durable dataset permits REALs or blobs.
fn encode(row: &[Value]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for field in row {
        let number;
        let (tag, bytes): (u8, &[u8]) = match field {
            Value::Null => (0, &[]),
            Value::Integer(i) => {
                number = i.to_be_bytes();
                (1, &number)
            }
            Value::Text(s) => (3, s.as_bytes()),
            _ => return Err(store_msg("invalid durable history type")),
        };
        out.push(tag);
        out.extend((bytes.len() as u64).to_be_bytes());
        out.extend(bytes);
    }
    Ok(out)
}
fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if n > buf.len() {
        return Err(store_msg("truncated history frame"));
    }
    let (part, rest) = buf.split_at(n);
    *buf = rest;
    Ok(part)
}
fn size(buf: &mut &[u8]) -> Result<usize> {
    let bytes = take(buf, 8)?.try_into().map_err(store_msg)?;
    usize::try_from(u64::from_be_bytes(bytes)).map_err(store_msg)
}
fn decode(set: Dataset, mut buf: &[u8]) -> Result<Vec<Value>> {
    let mut row = Vec::new();
    for column in set.columns().split(',') {
        let tag = take(&mut buf, 1)?[0];
        let n = size(&mut buf)?;
        let field = take(&mut buf, n)?;
        let time = matches!(column, "created_at" | "delivered_at" | "settled_at");
        let v = match tag {
            0 if n == 0 => Value::Null,
            1 if time && n == 8 => {
                Value::Integer(i64::from_be_bytes(field.try_into().map_err(store_msg)?))
            }
            3 if !time => Value::Text(std::str::from_utf8(field).map_err(store_msg)?.to_owned()),
            _ => return Err(store_msg("invalid history field")),
        };
        row.push(v)
    }
    let text = |i: usize| matches!(&row[i], Value::Text(s) if !s.trim().is_empty());
    if !buf.is_empty() || !text(0) || !text(1) {
        return Err(store_msg("invalid history key or frame"));
    }
    match set {
        Dataset::Threads if row[1] != Value::Text("thread".into()) || !text(6) => {
            return Err(store_msg("unresolved thread"))
        }
        Dataset::NonThreads if row[1] == Value::Text("thread".into()) => {
            return Err(store_msg("thread row in non-thread history"))
        }
        Dataset::Receipts
            if !text(3)
                || (!matches!(&row[3], Value::Text(s) if s == "delivered" || s == "acked")
                    && row[2] != Value::Null) =>
        {
            return Err(store_msg("invalid receipt"))
        }
        _ => {}
    }
    Ok(row)
}

/// A sorted, content-addressed exchange for a frozen migration snapshot.
/// Call once per dataset. Never log the bytes, keys or message content.
pub struct Archive {
    set: Dataset,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}
impl Archive {
    fn empty(set: Dataset) -> Self {
        Self {
            set,
            rows: BTreeMap::new(),
        }
    }
    pub fn len(&self) -> usize {
        self.rows.len()
    }
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
    fn add(&mut self, bytes: Vec<u8>) -> Result<()> {
        let row = decode(self.set, &bytes)?;
        let key = encode(&row[..self.set.keys()])?;
        if self.rows.contains_key(&key) {
            return Err(store_msg("duplicate history key"));
        }
        self.rows.insert(key, bytes);
        Ok(())
    }
    pub fn write_to(&self, mut out: impl std::io::Write) -> Result<()> {
        out.write_all(&self.set.header()).map_err(store_msg)?;
        for bytes in self.rows.values() {
            out.write_all(&(bytes.len() as u64).to_be_bytes())
                .map_err(store_msg)?;
            out.write_all(bytes).map_err(store_msg)?;
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<[u8; 32]> {
        let mut h = Sha256::new();
        self.write_to(&mut h)?;
        Ok(h.finalize().into())
    }
    pub fn read(set: Dataset, bytes: &[u8], expected: [u8; 32]) -> Result<Self> {
        let mut buf = bytes
            .strip_prefix(set.header().as_slice())
            .ok_or_else(|| store_msg("history version mismatch"))?;
        let mut data = Self::empty(set);
        while !buf.is_empty() {
            let len = size(&mut buf)?;
            data.add(take(&mut buf, len)?.to_vec())?
        }
        if data.digest()? != expected {
            return Err(store_msg("history digest mismatch"));
        }
        Ok(data)
    }
    async fn collect(set: Dataset, mut rows: libsql::Rows) -> Result<Self> {
        let mut data = Self::empty(set);
        while let Some(row) = rows.next().await.map_err(store_err)? {
            data.add(encode(&fields(&row, set)?)?)?;
        }
        Ok(data)
    }
    pub async fn gateway(snapshot: &Connection, set: Dataset) -> Result<Self> {
        Self::collect(
            set,
            snapshot.query(set.source(), ()).await.map_err(store_err)?,
        )
        .await
    }
    pub async fn export(store: &Store, set: Dataset) -> Result<Self> {
        let sql = format!("SELECT {} FROM {}", set.columns(), set.name());
        Self::collect(
            set,
            store
                .identity_conn()
                .query(&sql, ())
                .await
                .map_err(store_err)?,
        )
        .await
    }
}
fn fields(row: &libsql::Row, set: Dataset) -> Result<Vec<Value>> {
    set.columns()
        .split(',')
        .enumerate()
        .map(|(i, _)| row.get_value(i as i32).map_err(store_err))
        .collect()
}

impl Archive {
    /// Run exclusively on a staged or booting core database. Retry the same frozen generation
    /// after interruption. Already committed ranges are compared again, never overwritten.
    pub async fn import(&self, store: &Store, generation: &str) -> Result<usize> {
        if generation.trim().is_empty() {
            return Err(store_msg("missing migration generation"));
        }
        let set = self.set;
        let is_message = matches!(set, Dataset::Threads | Dataset::NonThreads);
        let columns = set.columns();
        let table = set.name();
        let binds = (1..=columns.split(',').count())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let insert = format!("INSERT INTO {table} ({columns}) VALUES ({binds})");
        let predicate = if is_message {
            "message_id=?1"
        } else {
            "message_id=?1 AND recipient_agent_id=?2"
        };
        let select = format!("SELECT {columns} FROM {table} WHERE {predicate}");
        let mut inserted = 0;
        let mut pending = self.rows.values().peekable();
        while pending.peek().is_some() {
            let tx = store.begin_identity_write_txn("history_import").await?;
            let result = async {
                for bytes in pending.by_ref().take(IMPORT_BATCH_SIZE) {
                    let row = decode(set, bytes)?;
                    let key = || params_from_iter(row[..set.keys()].iter().cloned());
                    let existing = tx
                        .query(&select, key())
                        .await?
                        .next()
                        .await
                        .map_err(store_err)?;
                    let added = existing.is_none();
                    if added {
                        tx.execute(&insert, params_from_iter(row.iter().cloned()))
                            .await?;
                        inserted += 1;
                    }
                    let actual = tx
                        .query(&select, key())
                        .await?
                        .next()
                        .await
                        .map_err(store_err)?
                        .ok_or_else(|| store_msg("missing imported row"))?;
                    if encode(&fields(&actual, set)?)? != *bytes {
                        return Err(store_msg("history content conflict"));
                    }
                    let recipient = if is_message {
                        Value::Text(String::new())
                    } else {
                        row[1].clone()
                    };
                    let digest = hex::encode(Sha256::digest(bytes));
                    let changed = tx
                        .execute(
                            "INSERT INTO core_history_imports
 (migration_id,dataset,message_id,recipient_key,row_digest,inserted)
 VALUES (?1,?2,?3,?4,?5,?6)
 ON CONFLICT(migration_id,dataset,message_id,recipient_key) DO UPDATE SET row_digest=excluded.row_digest
 WHERE core_history_imports.row_digest=excluded.row_digest",
                            params![
                                generation,
                                table,
                                row[0].clone(),
                                recipient,
                                digest,
                                i64::from(added)
                            ],
                        )
                        .await?;
                    if changed != 1 {
                        return Err(store_msg("history generation conflict"));
                    }
                }
                Ok::<(), NexusError>(())
            }
            .await;
            if let Err(err) = result {
                tx.rollback(&err).await?;
                return Err(err);
            }
            tx.commit().await?;
        }
        let key = if is_message {
            "l.recipient_key=''"
        } else {
            "l.recipient_key=t.recipient_agent_id"
        };
        let qualified = columns
            .split(',')
            .map(|c| format!("t.{c}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT {qualified} FROM {table} t JOIN core_history_imports l ON l.message_id=t.message_id AND {key} WHERE l.migration_id=?1 AND l.dataset=?2"
        );
        let rows = store
            .identity_conn()
            .query(&sql, params![generation, table])
            .await
            .map_err(store_err)?;
        let actual = Self::collect(set, rows).await?;
        if actual.len() != self.len() || actual.digest()? != self.digest()? {
            return Err(store_msg("history cohort parity failed"));
        }
        tracing::info!(
            target: "nexus_store::history",
            dataset = table,
            inserted,
            verified = self.len(),
            "history.import.verified"
        );
        Ok(inserted)
    }

    /// Resilient boot-time import that never overwrites existing rows in `nexus.db` and never
    /// aborts the rest of the dataset on per-row conflicts. Skip decisions are durably persisted
    /// in `daemon_state` inside each batch transaction until atomic finalization so an
    /// interruption at any point between the first write and the completion mark never resurrects
    /// skipped rows or loses conflict warnings.
    async fn import_resilient_with_batch_size(
        &self,
        store: &Store,
        generation: &str,
        batch_size: usize,
    ) -> Result<DatasetImportOutcome> {
        if generation.trim().is_empty() {
            return Err(store_msg("missing migration generation"));
        }
        let batch_size = batch_size.max(1);
        let set = self.set;
        let is_message = matches!(set, Dataset::Threads | Dataset::NonThreads);
        let columns = set.columns();
        let table = set.name();
        let binds = (1..=columns.split(',').count())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let insert = format!("INSERT INTO {table} ({columns}) VALUES ({binds})");
        let predicate = if is_message {
            "message_id=?1"
        } else {
            "message_id=?1 AND recipient_agent_id=?2"
        };
        let select = format!("SELECT {columns} FROM {table} WHERE {predicate}");
        let mut inserted = 0usize;
        let mut conflicts: Vec<LegacyHistoryConflict> = Vec::new();
        let mut skipped_by_kind: BTreeMap<String, usize> = BTreeMap::new();
        let mut skipped_keys: BTreeSet<Vec<u8>> = BTreeSet::new();

        let (skip_prefix_lo, skip_prefix_hi) = skip_decision_dataset_bounds(generation, table);
        let mut persisted_skips =
            load_persisted_skip_decisions(store, &skip_prefix_lo, &skip_prefix_hi).await?;

        let entries: Vec<(&Vec<u8>, &Vec<u8>)> = self.rows.iter().collect();
        for batch in entries.chunks(batch_size) {
            let tx = store.begin_identity_write_txn("history_import").await?;
            let result = async {
                let mut batch_inserted = 0usize;
                let mut batch_conflicts: Vec<LegacyHistoryConflict> = Vec::new();
                let mut batch_skipped_by_kind: BTreeMap<String, usize> = BTreeMap::new();
                let mut batch_skipped_keys: Vec<Vec<u8>> = Vec::new();
                let mut batch_new_persisted_skips: Vec<(String, LegacyHistoryConflict)> = Vec::new();
                let now_ts = nexus_common::now();
                for (row_key, bytes) in batch {
                    let row = decode(set, bytes)?;
                    let row_id = row_conflict_id(set, &row);
                    let row_kind = if is_message {
                        match &row[1] {
                            Value::Text(s) => Some(s.clone()),
                            _ => None,
                        }
                    } else {
                        None
                    };
                    let recipient = if is_message {
                        Value::Text(String::new())
                    } else {
                        row[1].clone()
                    };
                    let skip_key = skip_decision_key(generation, table, row_key);

                    // Honor any skip decision durably persisted during a prior interrupted attempt
                    // before touching Core or ledger tables so skipped rows are never resurrected.
                    if let Some(prior_skip) = persisted_skips.get(&skip_key) {
                        tx.execute(
                            "DELETE FROM core_history_imports \
                             WHERE migration_id=?1 AND dataset=?2 AND message_id=?3 AND recipient_key=?4",
                            params![generation, table, row[0].clone(), recipient.clone()],
                        )
                        .await?;
                        batch_conflicts.push(prior_skip.clone());
                        if let Some(k) = row_kind {
                            *batch_skipped_by_kind.entry(k).or_insert(0) += 1;
                        }
                        batch_skipped_keys.push((*row_key).clone());
                        continue;
                    }

                    let digest = hex::encode(Sha256::digest(bytes));
                    // Check any surviving ledger entry BEFORE inserting a missing Core row so a
                    // generation conflict never commits a skipped row into Core, and persist the
                    // skip decision atomically with removing the stale ledger entry.
                    let prior_ledger = tx
                        .query(
                            "SELECT row_digest FROM core_history_imports \
                             WHERE migration_id=?1 AND dataset=?2 AND message_id=?3 AND recipient_key=?4 LIMIT 1",
                            params![generation, table, row[0].clone(), recipient.clone()],
                        )
                        .await?
                        .next()
                        .await
                        .map_err(store_err)?;
                    if let Some(ledger_row) = prior_ledger {
                        let prior_digest: String = ledger_row.get(0).map_err(store_err)?;
                        if prior_digest != digest {
                            let conflict = LegacyHistoryConflict {
                                kind: "generation_conflict".to_string(),
                                dataset: table.to_string(),
                                id: row_id,
                            };
                            let skip_val = serialize_skip_decision(&conflict);
                            tx.execute(
                                "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                                params![skip_key.as_str(), skip_val.as_str(), now_ts],
                            )
                            .await?;
                            tx.execute(
                                "DELETE FROM core_history_imports \
                                 WHERE migration_id=?1 AND dataset=?2 AND message_id=?3 AND recipient_key=?4",
                                params![generation, table, row[0].clone(), recipient.clone()],
                            )
                            .await?;
                            batch_new_persisted_skips.push((skip_key, conflict.clone()));
                            batch_conflicts.push(conflict);
                            if let Some(k) = row_kind {
                                *batch_skipped_by_kind.entry(k).or_insert(0) += 1;
                            }
                            batch_skipped_keys.push((*row_key).clone());
                            continue;
                        }
                    }
                    let key = || params_from_iter(row[..set.keys()].iter().cloned());
                    let existing = tx
                        .query(&select, key())
                        .await?
                        .next()
                        .await
                        .map_err(store_err)?;
                    let added = existing.is_none();
                    if added {
                        tx.execute(&insert, params_from_iter(row.iter().cloned()))
                            .await?;
                        batch_inserted += 1;
                    }
                    let actual = tx
                        .query(&select, key())
                        .await?
                        .next()
                        .await
                        .map_err(store_err)?
                        .ok_or_else(|| store_msg("missing imported row"))?;
                    if encode(&fields(&actual, set)?)? != **bytes {
                        // Existing row in nexus.db differs from legacy snapshot: keep nexus.db
                        // untouched, persist the skip decision atomically, clear any stale ledger
                        // row from a prior broken-off import, and record the skipped conflict.
                        let conflict = LegacyHistoryConflict {
                            kind: "content_conflict".to_string(),
                            dataset: table.to_string(),
                            id: row_id,
                        };
                        let skip_val = serialize_skip_decision(&conflict);
                        tx.execute(
                            "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                            params![skip_key.as_str(), skip_val.as_str(), now_ts],
                        )
                        .await?;
                        tx.execute(
                            "DELETE FROM core_history_imports \
                             WHERE migration_id=?1 AND dataset=?2 AND message_id=?3 AND recipient_key=?4",
                            params![generation, table, row[0].clone(), recipient],
                        )
                        .await?;
                        batch_new_persisted_skips.push((skip_key, conflict.clone()));
                        batch_conflicts.push(conflict);
                        if let Some(k) = row_kind {
                            *batch_skipped_by_kind.entry(k).or_insert(0) += 1;
                        }
                        batch_skipped_keys.push((*row_key).clone());
                        continue;
                    }
                    let changed = tx
                        .execute(
                            "INSERT INTO core_history_imports
 (migration_id,dataset,message_id,recipient_key,row_digest,inserted)
 VALUES (?1,?2,?3,?4,?5,?6)
 ON CONFLICT(migration_id,dataset,message_id,recipient_key) DO UPDATE SET row_digest=excluded.row_digest
 WHERE core_history_imports.row_digest=excluded.row_digest",
                            params![
                                generation,
                                table,
                                row[0].clone(),
                                recipient.clone(),
                                digest,
                                i64::from(added)
                            ],
                        )
                        .await?;
                    if changed != 1 {
                        if added {
                            tx.execute(&format!("DELETE FROM {table} WHERE {predicate}"), key())
                                .await?;
                            batch_inserted = batch_inserted.saturating_sub(1);
                        }
                        let conflict = LegacyHistoryConflict {
                            kind: "generation_conflict".to_string(),
                            dataset: table.to_string(),
                            id: row_id,
                        };
                        let skip_val = serialize_skip_decision(&conflict);
                        tx.execute(
                            "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                            params![skip_key.as_str(), skip_val.as_str(), now_ts],
                        )
                        .await?;
                        tx.execute(
                            "DELETE FROM core_history_imports \
                             WHERE migration_id=?1 AND dataset=?2 AND message_id=?3 AND recipient_key=?4",
                            params![generation, table, row[0].clone(), recipient],
                        )
                        .await?;
                        batch_new_persisted_skips.push((skip_key, conflict.clone()));
                        batch_conflicts.push(conflict);
                        if let Some(k) = row_kind {
                            *batch_skipped_by_kind.entry(k).or_insert(0) += 1;
                        }
                        batch_skipped_keys.push((*row_key).clone());
                    }
                }
                Ok::<_, NexusError>((
                    batch_inserted,
                    batch_conflicts,
                    batch_skipped_by_kind,
                    batch_skipped_keys,
                    batch_new_persisted_skips,
                ))
            }
            .await;
            match result {
                Ok((b_ins, b_conf, b_kind, b_keys, b_skips)) => {
                    tx.commit().await?;
                    inserted += b_ins;
                    conflicts.extend(b_conf);
                    for (k, count) in b_kind {
                        *skipped_by_kind.entry(k).or_insert(0) += count;
                    }
                    for k in b_keys {
                        skipped_keys.insert(k);
                    }
                    for (skip_k, conflict) in b_skips {
                        persisted_skips.insert(skip_k, conflict);
                    }
                }
                Err(err) => {
                    tx.rollback(&err).await?;
                    return Err(err);
                }
            }
        }

        // Prune any orphan ledger entries left behind under this generation by a prior broken-off
        // import for rows that are no longer part of the non-skipped cohort (never deleting from
        // the history tables themselves).
        let mut expected = Archive::empty(set);
        for (k, v) in &self.rows {
            if !skipped_keys.contains(k) {
                expected.rows.insert(k.clone(), v.clone());
            }
        }
        let mut ledger_rows = store
            .identity_conn()
            .query(
                "SELECT message_id, recipient_key FROM core_history_imports \
                 WHERE migration_id=?1 AND dataset=?2",
                params![generation, table],
            )
            .await
            .map_err(store_err)?;
        let mut stale_ledger_keys: Vec<(String, String)> = Vec::new();
        while let Some(ledger_row) = ledger_rows.next().await.map_err(store_err)? {
            let msg_id = ledger_row.get::<String>(0).map_err(store_err)?;
            let recipient_key = ledger_row.get::<String>(1).map_err(store_err)?;
            let encoded_key = if is_message {
                encode(&[Value::Text(msg_id.clone())])?
            } else {
                encode(&[
                    Value::Text(msg_id.clone()),
                    Value::Text(recipient_key.clone()),
                ])?
            };
            if !expected.rows.contains_key(&encoded_key) {
                stale_ledger_keys.push((msg_id, recipient_key));
            }
        }
        if !stale_ledger_keys.is_empty() {
            let tx = store
                .begin_identity_write_txn("history_import_prune_stale_ledger")
                .await?;
            let res = async {
                for (msg_id, recipient_key) in &stale_ledger_keys {
                    tx.execute(
                        "DELETE FROM core_history_imports \
                         WHERE migration_id=?1 AND dataset=?2 AND message_id=?3 AND recipient_key=?4",
                        params![generation, table, msg_id.as_str(), recipient_key.as_str()],
                    )
                    .await?;
                }
                Ok::<_, NexusError>(())
            }
            .await;
            match res {
                Ok(()) => tx.commit().await?,
                Err(err) => {
                    tx.rollback(&err).await?;
                    return Err(err);
                }
            }
        }

        let key = if is_message {
            "l.recipient_key=''"
        } else {
            "l.recipient_key=t.recipient_agent_id"
        };
        let qualified = columns
            .split(',')
            .map(|c| format!("t.{c}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT {qualified} FROM {table} t JOIN core_history_imports l ON l.message_id=t.message_id AND {key} WHERE l.migration_id=?1 AND l.dataset=?2"
        );
        let rows = store
            .identity_conn()
            .query(&sql, params![generation, table])
            .await
            .map_err(store_err)?;
        let actual = Self::collect(set, rows).await?;
        if actual.len() != expected.len() || actual.digest()? != expected.digest()? {
            return Err(store_msg("history cohort parity failed"));
        }
        tracing::info!(
            target: "nexus_store::history",
            dataset = table,
            inserted,
            verified = expected.len(),
            skipped = conflicts.len(),
            "history.import.verified"
        );
        Ok(DatasetImportOutcome {
            inserted,
            verified: expected.len(),
            conflicts,
            skipped_by_kind,
        })
    }
}

fn skip_decision_generation_bounds(generation: &str) -> (String, String) {
    (
        format!("{LEGACY_HISTORY_SKIP_DECISION_PREFIX}{generation}:"),
        format!("{LEGACY_HISTORY_SKIP_DECISION_PREFIX}{generation};"),
    )
}

fn skip_decision_dataset_bounds(generation: &str, dataset: &str) -> (String, String) {
    (
        format!("{LEGACY_HISTORY_SKIP_DECISION_PREFIX}{generation}:{dataset}:"),
        format!("{LEGACY_HISTORY_SKIP_DECISION_PREFIX}{generation}:{dataset};"),
    )
}

fn skip_decision_key(generation: &str, dataset: &str, row_key: &[u8]) -> String {
    format!(
        "{LEGACY_HISTORY_SKIP_DECISION_PREFIX}{generation}:{dataset}:{}",
        hex::encode(Sha256::digest(row_key))
    )
}

fn serialize_skip_decision(conflict: &LegacyHistoryConflict) -> String {
    serde_json::json!({
        "kind": conflict.kind,
        "dataset": conflict.dataset,
        "id": truncate_utf8_bytes(&conflict.id, MAX_WARNING_ID_BYTES),
    })
    .to_string()
}

async fn load_persisted_skip_decisions(
    store: &Store,
    prefix_lo: &str,
    prefix_hi: &str,
) -> Result<HashMap<String, LegacyHistoryConflict>> {
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT key, value FROM daemon_state WHERE key >= ?1 AND key < ?2",
            params![prefix_lo, prefix_hi],
        )
        .await
        .map_err(store_err)?;
    let mut out = HashMap::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        let key = row.get::<String>(0).map_err(store_err)?;
        let raw = row.get::<String>(1).map_err(store_err)?;
        let parsed: serde_json::Value = serde_json::from_str(&raw)
            .map_err(|e| store_msg(format!("invalid persisted legacy skip decision: {e}")))?;
        let kind = parsed
            .get("kind")
            .and_then(|v| v.as_str())
            .ok_or_else(|| store_msg("persisted legacy skip decision missing kind"))?
            .to_string();
        let dataset = parsed
            .get("dataset")
            .and_then(|v| v.as_str())
            .ok_or_else(|| store_msg("persisted legacy skip decision missing dataset"))?
            .to_string();
        let id = parsed
            .get("id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| store_msg("persisted legacy skip decision missing id"))?
            .to_string();
        out.insert(key, LegacyHistoryConflict { kind, dataset, id });
    }
    Ok(out)
}

fn row_conflict_id(set: Dataset, row: &[Value]) -> String {
    let msg_id = match row.first() {
        Some(Value::Text(s)) => s.as_str(),
        _ => "<unknown>",
    };
    if matches!(set, Dataset::Receipts) {
        let recipient = match row.get(1) {
            Some(Value::Text(s)) => s.as_str(),
            _ => "<unknown>",
        };
        format!("{msg_id}:{recipient}")
    } else {
        msg_id.to_string()
    }
}

fn json_to_text_value(v: Option<&serde_json::Value>, default: Option<&str>) -> Result<Value> {
    match v {
        None | Some(serde_json::Value::Null) => match default {
            Some(d) => Ok(Value::Text(d.to_string())),
            None => Ok(Value::Null),
        },
        Some(serde_json::Value::String(s)) => Ok(Value::Text(s.clone())),
        Some(serde_json::Value::Number(n)) => Ok(Value::Text(n.to_string())),
        Some(serde_json::Value::Bool(b)) => Ok(Value::Text(if *b { "1" } else { "0" }.to_string())),
        Some(_) => Err(store_msg("invalid legacy text field type")),
    }
}

fn json_to_int_value(v: Option<&serde_json::Value>, default: Option<i64>) -> Result<Value> {
    match v {
        None | Some(serde_json::Value::Null) => match default {
            Some(d) => Ok(Value::Integer(d)),
            None => Ok(Value::Null),
        },
        Some(serde_json::Value::Number(n)) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Integer(i))
            } else if let Some(f) = n.as_f64().filter(|f| f.is_finite() && f.fract() == 0.0) {
                Ok(Value::Integer(f as i64))
            } else {
                Err(store_msg("invalid legacy integer field"))
            }
        }
        Some(serde_json::Value::String(s)) => {
            let parsed = s
                .trim()
                .parse::<i64>()
                .map_err(|_| store_msg("invalid legacy integer string"))?;
            Ok(Value::Integer(parsed))
        }
        Some(_) => Err(store_msg("invalid legacy integer field type")),
    }
}

fn legacy_col<'a>(
    idx: &HashMap<&str, usize>,
    row: &'a [serde_json::Value],
    name: &str,
) -> Option<&'a serde_json::Value> {
    idx.get(name).copied().and_then(|i| row.get(i))
}

struct LegacySnapshotArchives {
    threads: Archive,
    non_threads: Archive,
    receipts: Archive,
    by_kind: BTreeMap<String, usize>,
    conflicts: Vec<LegacyHistoryConflict>,
}

fn raw_id_hint(
    idx: &HashMap<&str, usize>,
    raw: &[serde_json::Value],
    fallback_index: usize,
) -> String {
    match legacy_col(idx, raw, "message_id") {
        Some(serde_json::Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        _ => format!("row:{fallback_index}"),
    }
}

fn collect_legacy_archives_readonly(
    legacy_db_path: &Path,
) -> Result<Option<LegacySnapshotArchives>> {
    let Some(tables) = list_legacy_sqlite_tables_sync(legacy_db_path, LEGACY_HISTORY_ALLOWLIST)
        .map_err(|e| store_msg(e.to_string()))?
    else {
        return Ok(None);
    };

    let mut threads = Archive::empty(Dataset::Threads);
    let mut non_threads = Archive::empty(Dataset::NonThreads);
    let mut receipts = Archive::empty(Dataset::Receipts);
    let mut by_kind: BTreeMap<String, usize> = BTreeMap::new();
    let mut conflicts: Vec<LegacyHistoryConflict> = Vec::new();

    if tables.iter().any(|t| t == "bus_messages") {
        let mut after_rowid = 0i64;
        let mut seen_rows = 0usize;
        loop {
            let Some(page) = read_legacy_sqlite_table_page_sync(
                legacy_db_path,
                "bus_messages",
                LEGACY_HISTORY_ALLOWLIST,
                after_rowid,
                IMPORT_BATCH_SIZE,
            )
            .map_err(|e| store_msg(e.to_string()))?
            else {
                break;
            };
            let idx: HashMap<&str, usize> = page
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| (c.as_str(), i))
                .collect();
            for raw in &page.rows {
                seen_rows += 1;
                let hint_id = raw_id_hint(&idx, raw, seen_rows);
                let parsed_row = (|| -> Result<(String, Vec<u8>)> {
                    let kind_val = json_to_text_value(legacy_col(&idx, raw, "kind"), None)?;
                    let kind_str = match &kind_val {
                        Value::Text(s) if !s.trim().is_empty() => s.clone(),
                        _ => return Err(store_msg("legacy bus_messages row missing kind")),
                    };
                    let row_values = vec![
                        json_to_text_value(legacy_col(&idx, raw, "message_id"), None)?,
                        kind_val,
                        json_to_text_value(legacy_col(&idx, raw, "from_name"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "from_agent_id"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "to_name"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "to_agent_id"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "thread_id"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "topic"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "summary"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "body"), Some(""))?,
                        json_to_text_value(legacy_col(&idx, raw, "provenance_json"), Some("{}"))?,
                        json_to_int_value(legacy_col(&idx, raw, "created_at"), Some(0))?,
                        json_to_text_value(legacy_col(&idx, raw, "metadata_json"), Some("{}"))?,
                        json_to_text_value(legacy_col(&idx, raw, "mention_json"), Some("[]"))?,
                        json_to_text_value(legacy_col(&idx, raw, "project"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "sender_session_id"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "idempotency_key"), None)?,
                    ];
                    let encoded = encode(&row_values)?;
                    Ok((kind_str, encoded))
                })();
                match parsed_row {
                    Ok((kind_str, encoded)) => {
                        let dataset_name = if kind_str == "thread" {
                            Dataset::Threads.name()
                        } else {
                            Dataset::NonThreads.name()
                        };
                        let add_res = if kind_str == "thread" {
                            threads.add(encoded)
                        } else {
                            non_threads.add(encoded)
                        };
                        match add_res {
                            Ok(()) => {
                                *by_kind.entry(kind_str).or_insert(0) += 1;
                            }
                            Err(_) => {
                                conflicts.push(LegacyHistoryConflict {
                                    kind: "invalid_legacy_row".to_string(),
                                    dataset: dataset_name.to_string(),
                                    id: hint_id,
                                });
                            }
                        }
                    }
                    Err(_) => {
                        conflicts.push(LegacyHistoryConflict {
                            kind: "invalid_legacy_row".to_string(),
                            dataset: "bus_messages".to_string(),
                            id: hint_id,
                        });
                    }
                }
            }
            if !page.has_more {
                break;
            }
            after_rowid = match page.next_after_rowid {
                Some(next) if next > after_rowid => next,
                _ => break,
            };
        }
    }

    if tables.iter().any(|t| t == "delivery_outcomes") {
        let mut after_rowid = 0i64;
        let mut seen_rows = 0usize;
        loop {
            let Some(page) = read_legacy_sqlite_table_page_sync(
                legacy_db_path,
                "delivery_outcomes",
                LEGACY_HISTORY_ALLOWLIST,
                after_rowid,
                IMPORT_BATCH_SIZE,
            )
            .map_err(|e| store_msg(e.to_string()))?
            else {
                break;
            };
            let idx: HashMap<&str, usize> = page
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| (c.as_str(), i))
                .collect();
            for raw in &page.rows {
                seen_rows += 1;
                let hint_id = match (
                    legacy_col(&idx, raw, "message_id"),
                    legacy_col(&idx, raw, "recipient_agent_id"),
                ) {
                    (Some(serde_json::Value::String(m)), Some(serde_json::Value::String(r)))
                        if !m.trim().is_empty() && !r.trim().is_empty() =>
                    {
                        format!("{}:{}", m.trim(), r.trim())
                    }
                    _ => raw_id_hint(&idx, raw, seen_rows),
                };
                let parsed_receipt = (|| -> Result<Option<Vec<u8>>> {
                    let settled_at = json_to_int_value(legacy_col(&idx, raw, "settled_at"), None)?;
                    if settled_at == Value::Null {
                        return Ok(None);
                    }
                    let state = json_to_text_value(legacy_col(&idx, raw, "state"), None)?;
                    let delivered_at = match &state {
                        Value::Text(s) if s == "delivered" || s == "acked" => settled_at.clone(),
                        _ => Value::Null,
                    };
                    let row_values = vec![
                        json_to_text_value(legacy_col(&idx, raw, "message_id"), None)?,
                        json_to_text_value(legacy_col(&idx, raw, "recipient_agent_id"), None)?,
                        delivered_at,
                        state,
                        settled_at,
                    ];
                    Ok(Some(encode(&row_values)?))
                })();
                match parsed_receipt {
                    Ok(Some(encoded)) => {
                        if receipts.add(encoded).is_err() {
                            conflicts.push(LegacyHistoryConflict {
                                kind: "invalid_legacy_row".to_string(),
                                dataset: Dataset::Receipts.name().to_string(),
                                id: hint_id,
                            });
                        }
                    }
                    Ok(None) => {}
                    Err(_) => {
                        conflicts.push(LegacyHistoryConflict {
                            kind: "invalid_legacy_row".to_string(),
                            dataset: Dataset::Receipts.name().to_string(),
                            id: hint_id,
                        });
                    }
                }
            }
            if !page.has_more {
                break;
            }
            after_rowid = match page.next_after_rowid {
                Some(next) if next > after_rowid => next,
                _ => break,
            };
        }
    }

    Ok(Some(LegacySnapshotArchives {
        threads,
        non_threads,
        receipts,
        by_kind,
        conflicts,
    }))
}

fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let suffix = "...";
    let keep = max_bytes.saturating_sub(suffix.len());
    let mut end = 0usize;
    for (idx, ch) in input.char_indices() {
        let next = idx + ch.len_utf8();
        if next > keep {
            break;
        }
        end = next;
    }
    let mut out = String::with_capacity(end + suffix.len());
    out.push_str(&input[..end]);
    if max_bytes >= suffix.len() {
        out.push_str(suffix);
    }
    out
}

fn build_bounded_warning_payload(
    report: &LegacyHistoryImportReport,
    recorded_at: i64,
) -> (String, Vec<String>, usize) {
    let all_ids = report.skipped_ids();
    let bounded_error = report
        .unreadable_error
        .as_deref()
        .map(|err| truncate_utf8_bytes(err, MAX_WARNING_ERROR_BYTES));
    let mut listed_ids: Vec<String> = Vec::new();
    let render = |ids: &[String], omitted: usize| {
        serde_json::json!({
            "conflictsByKind": report.conflicts_by_kind,
            "skippedCount": report.skipped_conflicts.len(),
            "skippedIds": ids,
            "omittedIds": omitted,
            "unreadableError": bounded_error,
            "recordedAt": recorded_at,
        })
        .to_string()
    };

    for raw_id in all_ids.iter().take(MAX_WARNING_SKIPPED_IDS) {
        let bounded_id = truncate_utf8_bytes(raw_id, MAX_WARNING_ID_BYTES);
        let mut candidate = listed_ids.clone();
        candidate.push(bounded_id.clone());
        let omitted = all_ids.len().saturating_sub(candidate.len());
        if render(&candidate, omitted).len() > MAX_WARNING_JSON_BYTES {
            break;
        }
        listed_ids.push(bounded_id);
    }

    let omitted = all_ids.len().saturating_sub(listed_ids.len());
    let mut payload = render(&listed_ids, omitted);
    if payload.len() > MAX_WARNING_JSON_BYTES {
        listed_ids.clear();
        payload = serde_json::json!({
            "conflictsByKind": report.conflicts_by_kind,
            "skippedCount": report.skipped_conflicts.len(),
            "skippedIds": [],
            "omittedIds": all_ids.len(),
            "unreadableError": bounded_error.as_deref().map(|e| truncate_utf8_bytes(e, 128)),
            "recordedAt": recorded_at,
        })
        .to_string();
    }
    let final_omitted = all_ids.len().saturating_sub(listed_ids.len());
    (payload, listed_ids, final_omitted)
}

async fn persist_legacy_import_warning(store: &Store, report: &LegacyHistoryImportReport) {
    if !report.has_warnings() {
        let _ = store
            .execute_identity_parameterized_write(
                "history_legacy_import_warning_clear",
                "DELETE FROM daemon_state WHERE key = ?1",
                params![LEGACY_HISTORY_IMPORT_WARNING_KEY],
            )
            .await;
        return;
    }
    let now = nexus_common::now();
    let (payload, _, _) = build_bounded_warning_payload(report, now);
    let _ = store
        .execute_identity_parameterized_write(
            "history_legacy_import_warning",
            "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
            params![LEGACY_HISTORY_IMPORT_WARNING_KEY, payload, now],
        )
        .await;
}

/// Idempotent, resumable, read-only Core history backfill executed during daemon boot before
/// plugins start. Imports every non-conflicting legacy message kind (`thread`, `dm`, `topic`,
/// `notification`) and settled delivery receipt into `core_thread_messages`,
/// `core_non_thread_messages`, and `core_delivery_receipts`, skips conflicting rows while keeping
/// `nexus.db` intact, stamps `daemon_state` (`LEGACY_HISTORY_IMPORT_MARKER_KEY`), records any
/// non-fatal conflict or unreadable-store warning in `daemon_state`
/// (`core.history.legacy_import.warning`), and leaves the legacy SQLite file untouched.
pub async fn import_legacy_gateway_history_if_present(
    store: &Store,
    legacy_db_path: &Path,
) -> Result<LegacyHistoryImportReport> {
    import_legacy_gateway_history_with_batch_size(store, legacy_db_path, IMPORT_BATCH_SIZE).await
}

async fn import_legacy_gateway_history_with_batch_size(
    store: &Store,
    legacy_db_path: &Path,
    batch_size: usize,
) -> Result<LegacyHistoryImportReport> {
    let existing_marker = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1 LIMIT 1",
            params![LEGACY_HISTORY_IMPORT_MARKER_KEY],
        )
        .await
        .map_err(store_err)?
        .next()
        .await
        .map_err(store_err)?;
    if existing_marker.is_some() {
        return Ok(LegacyHistoryImportReport {
            legacy_present: legacy_db_path.exists(),
            already_imported: true,
            ..Default::default()
        });
    }

    let path_owned = legacy_db_path.to_path_buf();
    let snapshot_res =
        tokio::task::spawn_blocking(move || collect_legacy_archives_readonly(&path_owned))
            .await
            .map_err(|e| store_msg(format!("legacy history reader task failed: {e}")))?;
    let snapshot = match snapshot_res {
        Ok(Some(snapshot)) => snapshot,
        Ok(None) => {
            return Ok(LegacyHistoryImportReport {
                legacy_present: false,
                already_imported: false,
                ..Default::default()
            });
        }
        Err(err) => {
            let mut conflicts_by_kind = BTreeMap::new();
            conflicts_by_kind.insert("unreadable_legacy_store".to_string(), 1);
            let report = LegacyHistoryImportReport {
                legacy_present: legacy_db_path.exists(),
                already_imported: false,
                conflicts_by_kind,
                unreadable_error: Some(err.to_string()),
                ..Default::default()
            };
            persist_legacy_import_warning(store, &report).await;
            tracing::warn!(
                target: "nexus_store::history",
                conflicts_by_kind = ?report.conflicts_by_kind,
                error = %err,
                "legacy message history store could not be read; continuing startup with legacy file untouched"
            );
            return Ok(report);
        }
    };

    let threads_outcome = snapshot
        .threads
        .import_resilient_with_batch_size(store, LEGACY_HISTORY_MIGRATION_ID, batch_size)
        .await?;
    let non_threads_outcome = snapshot
        .non_threads
        .import_resilient_with_batch_size(store, LEGACY_HISTORY_MIGRATION_ID, batch_size)
        .await?;
    let receipts_outcome = snapshot
        .receipts
        .import_resilient_with_batch_size(store, LEGACY_HISTORY_MIGRATION_ID, batch_size)
        .await?;

    let mut skipped_by_kind: BTreeMap<String, usize> = BTreeMap::new();
    for (k, count) in &threads_outcome.skipped_by_kind {
        *skipped_by_kind.entry(k.clone()).or_insert(0) += *count;
    }
    for (k, count) in &non_threads_outcome.skipped_by_kind {
        *skipped_by_kind.entry(k.clone()).or_insert(0) += *count;
    }

    // Verify exact per-kind imported counts over the non-skipped cohort before stamping the
    // non-resurrection marker.
    for (kind, total_expected) in &snapshot.by_kind {
        let skipped_for_kind = skipped_by_kind.get(kind).copied().unwrap_or(0);
        let expected = total_expected.saturating_sub(skipped_for_kind);
        let count_row = if kind == "thread" {
            store
                .identity_conn()
                .query(
                    "SELECT COUNT(*) FROM core_thread_messages t
                     JOIN core_history_imports l
                       ON l.message_id = t.message_id AND l.recipient_key = ''
                     WHERE l.migration_id = ?1 AND l.dataset = 'core_thread_messages'",
                    params![LEGACY_HISTORY_MIGRATION_ID],
                )
                .await
                .map_err(store_err)?
                .next()
                .await
                .map_err(store_err)?
        } else {
            store
                .identity_conn()
                .query(
                    "SELECT COUNT(*) FROM core_non_thread_messages t
                     JOIN core_history_imports l
                       ON l.message_id = t.message_id AND l.recipient_key = ''
                     WHERE l.migration_id = ?1 AND l.dataset = 'core_non_thread_messages' AND t.kind = ?2",
                    params![LEGACY_HISTORY_MIGRATION_ID, kind.as_str()],
                )
                .await
                .map_err(store_err)?
                .next()
                .await
                .map_err(store_err)?
        };
        let actual = count_row
            .ok_or_else(|| store_msg("missing count row during history verification"))?
            .get::<i64>(0)
            .map_err(store_err)? as usize;
        if actual != expected {
            return Err(store_msg(format!(
                "legacy history per-kind parity failed for kind '{kind}': expected {expected}, got {actual}"
            )));
        }
    }

    let mut skipped_conflicts = snapshot.conflicts;
    skipped_conflicts.extend(threads_outcome.conflicts);
    skipped_conflicts.extend(non_threads_outcome.conflicts);
    skipped_conflicts.extend(receipts_outcome.conflicts);

    let mut conflicts_by_kind: BTreeMap<String, usize> = BTreeMap::new();
    for conflict in &skipped_conflicts {
        *conflicts_by_kind.entry(conflict.kind.clone()).or_insert(0) += 1;
    }

    let completed_at = nexus_common::now();
    let marker_payload = serde_json::json!({
        "migrationId": LEGACY_HISTORY_MIGRATION_ID,
        "threadsVerified": threads_outcome.verified,
        "nonThreadsVerified": non_threads_outcome.verified,
        "receiptsVerified": receipts_outcome.verified,
        "byKind": snapshot.by_kind,
        "skippedCount": skipped_conflicts.len(),
        "conflictsByKind": conflicts_by_kind,
        "completedAt": completed_at,
    })
    .to_string();

    let report = LegacyHistoryImportReport {
        legacy_present: true,
        already_imported: false,
        threads_inserted: threads_outcome.inserted,
        threads_verified: threads_outcome.verified,
        non_threads_inserted: non_threads_outcome.inserted,
        non_threads_verified: non_threads_outcome.verified,
        receipts_inserted: receipts_outcome.inserted,
        receipts_verified: receipts_outcome.verified,
        by_kind: snapshot.by_kind,
        skipped_conflicts,
        conflicts_by_kind,
        unreadable_error: None,
    };

    let warning_snapshot = if report.has_warnings() {
        Some(build_bounded_warning_payload(&report, completed_at))
    } else {
        None
    };

    // Commit the completion marker and warning summary atomically and retire temporary per-row
    // skip decisions in the same transaction so any earlier interruption preserves every skip
    // decision until completion, and a completed import leaves zero scratch keys behind.
    let (skip_gen_lo, skip_gen_hi) = skip_decision_generation_bounds(LEGACY_HISTORY_MIGRATION_ID);
    let tx = store
        .begin_identity_write_txn("history_legacy_import_finalize")
        .await?;
    let finalize_res =
        async {
            tx.execute(
                "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                params![
                    LEGACY_HISTORY_IMPORT_MARKER_KEY,
                    marker_payload,
                    completed_at
                ],
            )
            .await?;
            if let Some((ref warning_payload, _, _)) = warning_snapshot {
                tx.execute(
                "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
                params![LEGACY_HISTORY_IMPORT_WARNING_KEY, warning_payload.as_str(), completed_at],
            )
            .await?;
            } else {
                tx.execute(
                    "DELETE FROM daemon_state WHERE key = ?1",
                    params![LEGACY_HISTORY_IMPORT_WARNING_KEY],
                )
                .await?;
            }
            tx.execute(
                "DELETE FROM daemon_state WHERE key >= ?1 AND key < ?2",
                params![skip_gen_lo.as_str(), skip_gen_hi.as_str()],
            )
            .await?;
            Ok::<_, NexusError>(())
        }
        .await;
    match finalize_res {
        Ok(()) => tx.commit().await?,
        Err(err) => {
            tx.rollback(&err).await?;
            return Err(err);
        }
    }

    if let Some((_, listed_ids, omitted_ids)) = warning_snapshot {
        tracing::warn!(
            target: "nexus_store::history",
            conflicts_by_kind = ?report.conflicts_by_kind,
            skipped_count = report.skipped_conflicts.len(),
            skipped_ids = ?listed_ids,
            omitted_ids,
            threads_verified = report.threads_verified,
            non_threads_verified = report.non_threads_verified,
            receipts_verified = report.receipts_verified,
            "legacy message history imported with skipped conflicts; existing nexus.db rows kept and legacy file left untouched"
        );
    } else {
        tracing::info!(
            target: "nexus_store::history",
            threads = report.threads_verified,
            non_threads = report.non_threads_verified,
            receipts = report.receipts_verified,
            by_kind = ?report.by_kind,
            "history.legacy_import.completed"
        );
    }
    Ok(report)
}

/// Read any persisted legacy history import warning summary from `daemon_state` so daemon
/// diagnostics and Lens can surface conflict counts without touching the legacy store.
pub async fn read_legacy_history_import_warning(store: &Store) -> Option<serde_json::Value> {
    let row = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1 LIMIT 1",
            params![LEGACY_HISTORY_IMPORT_WARNING_KEY],
        )
        .await
        .ok()?
        .next()
        .await
        .ok()??;
    let raw = row.get::<String>(0).ok()?;
    serde_json::from_str(&raw).ok()
}

/// Non-fatal boot wrapper around [`import_legacy_gateway_history_if_present`] so a failed or
/// partially conflicting legacy history import never prevents daemon startup.
pub async fn run_boot_legacy_history_import(
    store: &Store,
    legacy_db_path: &Path,
) -> Option<LegacyHistoryImportReport> {
    match import_legacy_gateway_history_if_present(store, legacy_db_path).await {
        Ok(report) => Some(report),
        Err(error) => {
            let mut conflicts_by_kind = BTreeMap::new();
            conflicts_by_kind.insert("import_error".to_string(), 1);
            let fallback = LegacyHistoryImportReport {
                legacy_present: legacy_db_path.exists(),
                already_imported: false,
                conflicts_by_kind,
                unreadable_error: Some(error.to_string()),
                ..Default::default()
            };
            persist_legacy_import_warning(store, &fallback).await;
            tracing::warn!(
                target: "nexus_store::history",
                conflicts_by_kind = ?fallback.conflicts_by_kind,
                error = %error,
                "legacy message history import failed; continuing daemon startup with legacy file untouched"
            );
            Some(fallback)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_store::DaemonStore;

    #[tokio::test]
    async fn gateway_history_portable_replay() {
        let db = libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let old = db.connect().unwrap();
        old.execute_batch("CREATE TABLE bus_messages(message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json);
 INSERT INTO bus_messages VALUES('t','thread','n',NULL,NULL,NULL,'th',NULL,'','café','{}',1780000000001,'{}','[]'),
 ('d','dm','n',NULL,'a',NULL,NULL,NULL,NULL,'private','{}',2,'{}','[]');
 CREATE TABLE delivery_outcomes(message_id,recipient_agent_id,state,settled_at);
 INSERT INTO delivery_outcomes VALUES('t','a','delivered',12),('t','b','error',15),('d','c','unknown',16),('d','d','pending',NULL);").await.unwrap();
        let scratch = std::env::temp_dir().join(format!("t1868-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        {
            let db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = db.identity();
            for (set, count) in [
                (Dataset::Threads, 1),
                (Dataset::NonThreads, 1),
                (Dataset::Receipts, 3),
            ] {
                let src = Archive::gateway(&old, set).await.unwrap();
                assert_eq!(src.len(), count);
                let mut bytes = vec![];
                src.write_to(&mut bytes).unwrap();
                let hash = src.digest().unwrap();
                let archive = Archive::read(set, &bytes, hash).unwrap();
                assert_eq!(archive.import(store, "trial").await.unwrap(), count);
                assert_eq!(archive.import(store, "trial").await.unwrap(), 0);
                assert_eq!(
                    Archive::export(store, set).await.unwrap().digest().unwrap(),
                    hash
                );
                bytes.pop();
                assert!(Archive::read(set, &bytes, hash).is_err());
            }
            let n = store
                .conn
                .query(
                    "SELECT COUNT(*) FROM core_delivery_receipts WHERE delivered_at IS NOT NULL",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>(0)
                .unwrap();
            assert_eq!(n, 1);
            old.execute(
                "UPDATE bus_messages SET body='conflict' WHERE message_id='t'",
                (),
            )
            .await
            .unwrap();
            assert!(Archive::gateway(&old, Dataset::Threads)
                .await
                .unwrap()
                .import(store, "trial")
                .await
                .is_err());
        }
        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[tokio::test]
    async fn boot_legacy_history_import_preserves_all_kinds_is_readonly_and_does_not_resurrect() {
        let scratch = std::env::temp_dir().join(format!(
            "t1868-legacy-boot-import-{}-{}",
            std::process::id(),
            nexus_common::now()
        ));
        std::fs::create_dir_all(&scratch).unwrap();
        let legacy_path = scratch.join("legacy-history.sqlite");
        {
            let old_db = libsql::Builder::new_local(legacy_path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = old_db.connect().unwrap();
            conn.execute_batch(
                "CREATE TABLE bus_messages(message_id TEXT PRIMARY KEY,kind TEXT,from_name TEXT,from_agent_id TEXT,to_name TEXT,to_agent_id TEXT,thread_id TEXT,topic TEXT,summary TEXT,body TEXT,provenance_json TEXT,created_at INTEGER,metadata_json TEXT,mention_json TEXT);
                 INSERT INTO bus_messages VALUES
                   ('m_th_1','thread','kernel','a_kernel','Nexus',NULL,'t_nexus',NULL,'sum','hello thread','{}',1001,'{}','[]'),
                   ('m_dm_1','dm','kernel','a_kernel','triage','a_triage',NULL,NULL,NULL,'hello dm','{}',1002,'{\"tag\":\"x\"}','[]'),
                   ('m_top_1','topic','kernel','a_kernel',NULL,NULL,NULL,'ops.alerts','alert','disk full','{}',1003,'{}','[]'),
                   ('m_not_1','notification','github',NULL,'kernel','a_kernel',NULL,NULL,'pr','ci green','{}',1004,'{}','[]');
                 CREATE TABLE delivery_outcomes(message_id TEXT,recipient_agent_id TEXT,state TEXT,settled_at INTEGER);
                 INSERT INTO delivery_outcomes VALUES
                   ('m_dm_1','a_triage','delivered',1010),
                   ('m_th_1','a_triage','acked',1011),
                   ('m_top_1','a_triage','pending',NULL);",
            )
            .await
            .unwrap();
        }
        let legacy_hash_before = Sha256::digest(std::fs::read(&legacy_path).unwrap());

        {
            let daemon_db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = daemon_db.identity();

            // First boot imports every kind and verifies counts.
            let report = import_legacy_gateway_history_if_present(store, &legacy_path)
                .await
                .unwrap();
            assert!(report.legacy_present);
            assert!(!report.already_imported);
            assert_eq!(report.threads_inserted, 1);
            assert_eq!(report.threads_verified, 1);
            assert_eq!(report.non_threads_inserted, 3);
            assert_eq!(report.non_threads_verified, 3);
            assert_eq!(report.receipts_inserted, 2);
            assert_eq!(report.receipts_verified, 2);
            assert_eq!(report.by_kind.get("thread"), Some(&1));
            assert_eq!(report.by_kind.get("dm"), Some(&1));
            assert_eq!(report.by_kind.get("topic"), Some(&1));
            assert_eq!(report.by_kind.get("notification"), Some(&1));

            // Legacy file must be byte-for-byte untouched for rollback.
            let legacy_hash_after = Sha256::digest(std::fs::read(&legacy_path).unwrap());
            assert_eq!(legacy_hash_before, legacy_hash_after);

            // Delete a row in core_non_thread_messages and re-run boot import:
            // marker prevents resurrection.
            store
                .execute_identity_parameterized_write(
                    "test_delete_dm",
                    "DELETE FROM core_non_thread_messages WHERE message_id = 'm_dm_1'",
                    (),
                )
                .await
                .unwrap();
            let second = import_legacy_gateway_history_if_present(store, &legacy_path)
                .await
                .unwrap();
            assert!(second.already_imported);
            let remaining = store
                .identity_conn()
                .query(
                    "SELECT COUNT(*) FROM core_non_thread_messages WHERE message_id = 'm_dm_1'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>(0)
                .unwrap();
            assert_eq!(remaining, 0);
        }

        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[tokio::test]
    async fn boot_legacy_history_import_skips_conflicting_rows_keeps_nexus_db_and_imports_rest() {
        let scratch = std::env::temp_dir().join(format!(
            "legacy-boot-conflict-{}-{}",
            std::process::id(),
            nexus_common::now()
        ));
        std::fs::create_dir_all(&scratch).unwrap();
        let legacy_path = scratch.join("gateway.db");
        {
            let old_db = libsql::Builder::new_local(legacy_path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = old_db.connect().unwrap();
            conn.execute_batch(
                "CREATE TABLE bus_messages(message_id TEXT PRIMARY KEY,kind TEXT,from_name TEXT,from_agent_id TEXT,to_name TEXT,to_agent_id TEXT,thread_id TEXT,topic TEXT,summary TEXT,body TEXT,provenance_json TEXT,created_at INTEGER,metadata_json TEXT,mention_json TEXT);
                 INSERT INTO bus_messages VALUES
                   ('m_th_conflict','thread','sender',NULL,'peer',NULL,'th_1',NULL,'sum','legacy thread body','{}',1001,'{}','[]'),
                   ('m_th_clean','thread','sender',NULL,'peer',NULL,'th_1',NULL,'sum','clean thread body','{}',1002,'{}','[]'),
                   ('m_dm_conflict','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'legacy dm body','{}',1003,'{}','[]'),
                   ('m_dm_clean','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'clean dm body','{}',1004,'{}','[]');
                 CREATE TABLE delivery_outcomes(message_id TEXT,recipient_agent_id TEXT,state TEXT,settled_at INTEGER);
                 INSERT INTO delivery_outcomes VALUES
                   ('m_dm_conflict','a_peer','acked',1020),
                   ('m_dm_clean','a_peer','delivered',1025);",
            )
            .await
            .unwrap();
        }
        let legacy_hash_before = Sha256::digest(std::fs::read(&legacy_path).unwrap());

        {
            let daemon_db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = daemon_db.identity();

            // Pre-populate conflicting rows in nexus.db (simulating dual-written message with
            // populated project/newer body and a Core receipt whose delivered_at != settled_at).
            store
                .execute_identity_parameterized_write(
                    "seed_conflict_thread",
                    "INSERT INTO core_thread_messages \
                     (message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,project,sender_session_id,idempotency_key) \
                     VALUES ('m_th_conflict','thread','sender',NULL,'peer',NULL,'th_1',NULL,'sum','newer nexus thread body','{}',1001,'{}','[]','proj_a',NULL,NULL)",
                    (),
                )
                .await
                .unwrap();
            store
                .execute_identity_parameterized_write(
                    "seed_conflict_dm",
                    "INSERT INTO core_non_thread_messages \
                     (message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,project,sender_session_id,idempotency_key) \
                     VALUES ('m_dm_conflict','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'newer nexus dm body','{}',1003,'{}','[]','proj_a',NULL,NULL)",
                    (),
                )
                .await
                .unwrap();
            store
                .execute_identity_parameterized_write(
                    "seed_conflict_receipt",
                    "INSERT INTO core_delivery_receipts \
                     (message_id,recipient_agent_id,delivered_at,stage,settled_at) \
                     VALUES ('m_dm_conflict','a_peer',1010,'acked',1020)",
                    (),
                )
                .await
                .unwrap();

            let report = run_boot_legacy_history_import(store, &legacy_path)
                .await
                .expect("boot import must succeed non-fatally");
            assert!(report.legacy_present);
            assert!(!report.already_imported);
            assert!(report.has_warnings());
            assert_eq!(report.threads_inserted, 1);
            assert_eq!(report.threads_verified, 1);
            assert_eq!(report.non_threads_inserted, 1);
            assert_eq!(report.non_threads_verified, 1);
            assert_eq!(report.receipts_inserted, 1);
            assert_eq!(report.receipts_verified, 1);
            assert_eq!(report.conflicts_by_kind.get("content_conflict"), Some(&3));
            let skipped_ids = report.skipped_ids();
            assert!(skipped_ids.contains(&"m_th_conflict".to_string()));
            assert!(skipped_ids.contains(&"m_dm_conflict".to_string()));
            assert!(skipped_ids.contains(&"m_dm_conflict:a_peer".to_string()));

            // Existing nexus.db rows must never be overwritten.
            let kept_body: String = store
                .identity_conn()
                .query(
                    "SELECT body FROM core_thread_messages WHERE message_id = 'm_th_conflict'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(kept_body, "newer nexus thread body");

            let kept_delivered_at: i64 = store
                .identity_conn()
                .query(
                    "SELECT delivered_at FROM core_delivery_receipts WHERE message_id = 'm_dm_conflict' AND recipient_agent_id = 'a_peer'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(kept_delivered_at, 1010);

            // Clean rows were still imported.
            let clean_body: String = store
                .identity_conn()
                .query(
                    "SELECT body FROM core_non_thread_messages WHERE message_id = 'm_dm_clean'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(clean_body, "clean dm body");

            // Warning persisted in daemon_state for Lens visibility.
            let warning_json: String = store
                .identity_conn()
                .query(
                    "SELECT value FROM daemon_state WHERE key = ?1",
                    params![LEGACY_HISTORY_IMPORT_WARNING_KEY],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            let parsed_warn: serde_json::Value = serde_json::from_str(&warning_json).unwrap();
            assert_eq!(parsed_warn["skippedCount"], 3);
            assert_eq!(parsed_warn["conflictsByKind"]["content_conflict"], 3);

            // Legacy file untouched.
            assert_eq!(
                legacy_hash_before,
                Sha256::digest(std::fs::read(&legacy_path).unwrap())
            );
        }

        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[tokio::test]
    async fn boot_legacy_history_import_resumes_after_broken_off_import_and_row_mutation() {
        let scratch = std::env::temp_dir().join(format!(
            "legacy-boot-resume-{}-{}",
            std::process::id(),
            nexus_common::now()
        ));
        std::fs::create_dir_all(&scratch).unwrap();
        let legacy_path = scratch.join("gateway.db");
        {
            let old_db = libsql::Builder::new_local(legacy_path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = old_db.connect().unwrap();
            conn.execute_batch(
                "CREATE TABLE bus_messages(message_id TEXT PRIMARY KEY,kind TEXT,from_name TEXT,from_agent_id TEXT,to_name TEXT,to_agent_id TEXT,thread_id TEXT,topic TEXT,summary TEXT,body TEXT,provenance_json TEXT,created_at INTEGER,metadata_json TEXT,mention_json TEXT);
                 INSERT INTO bus_messages VALUES
                   ('m_first','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'first body','{}',2001,'{}','[]'),
                   ('m_mutated','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'original body','{}',2002,'{}','[]'),
                   ('m_remaining','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'remaining body','{}',2003,'{}','[]');",
            )
            .await
            .unwrap();
        }

        {
            let daemon_db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = daemon_db.identity();

            // Simulate a broken-off prior import: first two rows were imported and recorded in
            // core_history_imports, marker was NOT written yet, and one imported row was then
            // updated in nexus.db before restart.
            let partial = collect_legacy_archives_readonly(&legacy_path)
                .unwrap()
                .unwrap();
            let mut first_two = Archive::empty(Dataset::NonThreads);
            for (k, v) in partial.non_threads.rows.iter().take(2) {
                first_two.rows.insert(k.clone(), v.clone());
            }
            assert_eq!(
                first_two
                    .import(store, LEGACY_HISTORY_MIGRATION_ID)
                    .await
                    .unwrap(),
                2
            );
            store
                .execute_identity_parameterized_write(
                    "mutate_after_partial_import",
                    "UPDATE core_non_thread_messages SET body = 'updated after partial import' WHERE message_id = 'm_mutated'",
                    (),
                )
                .await
                .unwrap();
            // Also seed a stale ledger row for a message no longer present in the legacy file.
            store
                .execute_identity_parameterized_write(
                    "seed_stale_ledger_entry",
                    "INSERT INTO core_history_imports (migration_id, dataset, message_id, recipient_key, row_digest, inserted) VALUES (?1, 'core_non_thread_messages', 'm_stale_orphan', '', 'deadbeef', 1)",
                    params![LEGACY_HISTORY_MIGRATION_ID],
                )
                .await
                .unwrap();

            // Restart boot import: resumes cleanly, skips only the mutated row (keeping nexus.db),
            // inserts the remaining row, and stamps the completion marker.
            let report = run_boot_legacy_history_import(store, &legacy_path)
                .await
                .expect("resumed boot import must not fail");
            assert!(report.legacy_present);
            assert!(!report.already_imported);
            assert_eq!(report.non_threads_inserted, 1);
            assert_eq!(report.non_threads_verified, 2);
            assert_eq!(report.skipped_ids(), vec!["m_mutated".to_string()]);
            assert_eq!(report.conflicts_by_kind.get("content_conflict"), Some(&1));

            let mutated_body: String = store
                .identity_conn()
                .query(
                    "SELECT body FROM core_non_thread_messages WHERE message_id = 'm_mutated'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(mutated_body, "updated after partial import");

            let remaining_body: String = store
                .identity_conn()
                .query(
                    "SELECT body FROM core_non_thread_messages WHERE message_id = 'm_remaining'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(remaining_body, "remaining body");

            // Subsequent restart sees completion marker and does not re-import.
            let next = run_boot_legacy_history_import(store, &legacy_path)
                .await
                .unwrap();
            assert!(next.already_imported);
        }

        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[tokio::test]
    async fn boot_legacy_history_import_handles_unreadable_gateway_db_non_fatally() {
        let scratch = std::env::temp_dir().join(format!(
            "legacy-boot-unreadable-{}-{}",
            std::process::id(),
            nexus_common::now()
        ));
        std::fs::create_dir_all(&scratch).unwrap();
        let legacy_path = scratch.join("gateway.db");
        let corrupt_bytes = b"not a valid sqlite database file at all";
        std::fs::write(&legacy_path, corrupt_bytes).unwrap();

        {
            let daemon_db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = daemon_db.identity();

            let report = run_boot_legacy_history_import(store, &legacy_path)
                .await
                .expect("unreadable legacy store must never fail startup");
            assert!(report.legacy_present);
            assert!(!report.already_imported);
            assert!(report.has_warnings());
            assert!(report.unreadable_error.is_some());
            assert_eq!(
                report.conflicts_by_kind.get("unreadable_legacy_store"),
                Some(&1)
            );

            // Corrupt file is preserved untouched.
            assert_eq!(std::fs::read(&legacy_path).unwrap(), corrupt_bytes);

            // Warning recorded in daemon_state so Lens can display it.
            let parsed_warn = read_legacy_history_import_warning(store)
                .await
                .expect("warning summary must be readable for daemon status and Lens");
            assert_eq!(parsed_warn["conflictsByKind"]["unreadable_legacy_store"], 1);
            assert!(parsed_warn["unreadableError"].is_string());

            // Marker is NOT stamped so a repaired legacy file can still be imported later.
            let marker = store
                .identity_conn()
                .query(
                    "SELECT value FROM daemon_state WHERE key = ?1",
                    params![LEGACY_HISTORY_IMPORT_MARKER_KEY],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap();
            assert!(marker.is_none());
        }

        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[test]
    fn archive_add_preserves_first_valid_row_on_duplicate_key() {
        let mut archive = Archive::empty(Dataset::NonThreads);
        let first = encode(&[
            Value::Text("m_dup".into()),
            Value::Text("dm".into()),
            Value::Text("sender".into()),
            Value::Null,
            Value::Text("peer".into()),
            Value::Text("a_peer".into()),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Text("first valid body".into()),
            Value::Text("{}".into()),
            Value::Integer(1001),
            Value::Text("{}".into()),
            Value::Text("[]".into()),
            Value::Null,
            Value::Null,
            Value::Null,
        ])
        .unwrap();
        let duplicate = encode(&[
            Value::Text("m_dup".into()),
            Value::Text("dm".into()),
            Value::Text("sender".into()),
            Value::Null,
            Value::Text("peer".into()),
            Value::Text("a_peer".into()),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Text("rejected duplicate body".into()),
            Value::Text("{}".into()),
            Value::Integer(1002),
            Value::Text("{}".into()),
            Value::Text("[]".into()),
            Value::Null,
            Value::Null,
            Value::Null,
        ])
        .unwrap();

        archive.add(first.clone()).unwrap();
        assert!(archive.add(duplicate).is_err());
        assert_eq!(archive.len(), 1);
        let stored = archive.rows.values().next().unwrap();
        assert_eq!(stored, &first, "first valid row must remain untouched");
    }

    #[tokio::test]
    async fn boot_legacy_history_import_skips_generation_conflict_without_inserting_missing_core_row(
    ) {
        let scratch = std::env::temp_dir().join(format!(
            "legacy-boot-gen-conflict-{}-{}",
            std::process::id(),
            nexus_common::now()
        ));
        std::fs::create_dir_all(&scratch).unwrap();
        let legacy_path = scratch.join("gateway.db");
        {
            let old_db = libsql::Builder::new_local(legacy_path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = old_db.connect().unwrap();
            conn.execute_batch(
                "CREATE TABLE bus_messages(message_id TEXT PRIMARY KEY,kind TEXT,from_name TEXT,from_agent_id TEXT,to_name TEXT,to_agent_id TEXT,thread_id TEXT,topic TEXT,summary TEXT,body TEXT,provenance_json TEXT,created_at INTEGER,metadata_json TEXT,mention_json TEXT);
                 INSERT INTO bus_messages VALUES
                   ('m_gen_conflict','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'changed legacy body','{}',3001,'{}','[]'),
                   ('m_clean','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'clean body','{}',3002,'{}','[]');",
            )
            .await
            .unwrap();
        }

        {
            let daemon_db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = daemon_db.identity();

            // Seed a surviving prior ledger row with a different digest while the Core row itself
            // is absent (e.g. deleted after a broken-off prior import).
            store
                .execute_identity_parameterized_write(
                    "seed_prior_ledger_mismatch",
                    "INSERT INTO core_history_imports (migration_id, dataset, message_id, recipient_key, row_digest, inserted) VALUES (?1, 'core_non_thread_messages', 'm_gen_conflict', '', 'prior_different_digest', 1)",
                    params![LEGACY_HISTORY_MIGRATION_ID],
                )
                .await
                .unwrap();

            let report = run_boot_legacy_history_import(store, &legacy_path)
                .await
                .expect("boot import must succeed non-fatally");
            assert_eq!(report.non_threads_inserted, 1);
            assert_eq!(report.non_threads_verified, 1);
            assert_eq!(report.skipped_ids(), vec!["m_gen_conflict".to_string()]);
            assert_eq!(
                report.conflicts_by_kind.get("generation_conflict"),
                Some(&1)
            );

            // The skipped row must NOT have been inserted into Core.
            let skipped_in_core = store
                .identity_conn()
                .query(
                    "SELECT 1 FROM core_non_thread_messages WHERE message_id = 'm_gen_conflict'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap();
            assert!(
                skipped_in_core.is_none(),
                "generation_conflict row must not be committed into Core"
            );

            // Stale ledger entry must be cleared, and clean row must be present.
            let stale_ledger = store
                .identity_conn()
                .query(
                    "SELECT 1 FROM core_history_imports WHERE migration_id = ?1 AND message_id = 'm_gen_conflict'",
                    params![LEGACY_HISTORY_MIGRATION_ID],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap();
            assert!(stale_ledger.is_none());

            let clean_body: String = store
                .identity_conn()
                .query(
                    "SELECT body FROM core_non_thread_messages WHERE message_id = 'm_clean'",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(clean_body, "clean body");

            // Marker and warning must both be persisted together.
            let warn = read_legacy_history_import_warning(store)
                .await
                .expect("warning must be persisted alongside marker");
            assert_eq!(warn["conflictsByKind"]["generation_conflict"], 1);
            assert_eq!(warn["skippedIds"], serde_json::json!(["m_gen_conflict"]));
        }

        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[tokio::test]
    async fn boot_legacy_history_import_bounds_warning_payload_bytes_for_oversized_malformed_ids() {
        let scratch = std::env::temp_dir().join(format!(
            "legacy-boot-bounded-warn-{}-{}",
            std::process::id(),
            nexus_common::now()
        ));
        std::fs::create_dir_all(&scratch).unwrap();
        let legacy_path = scratch.join("gateway.db");
        {
            let old_db = libsql::Builder::new_local(legacy_path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = old_db.connect().unwrap();
            conn.execute_batch(
                "CREATE TABLE bus_messages(message_id TEXT,kind TEXT,from_name TEXT,from_agent_id TEXT,to_name TEXT,to_agent_id TEXT,thread_id TEXT,topic TEXT,summary TEXT,body TEXT,provenance_json TEXT,created_at TEXT,metadata_json TEXT,mention_json TEXT);",
            )
            .await
            .unwrap();
            // Insert 60 malformed rows (non-integer created_at) with oversized 512-byte IDs.
            for idx in 0..60 {
                let big_id = format!("oversized-{idx:03}-{}", "x".repeat(500));
                conn.execute(
                    "INSERT INTO bus_messages VALUES (?1,'dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'body','{}','not-a-timestamp','{}','[]')",
                    params![big_id],
                )
                .await
                .unwrap();
            }
        }

        {
            let daemon_db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = daemon_db.identity();

            let report = run_boot_legacy_history_import(store, &legacy_path)
                .await
                .expect("malformed rows must not fail startup");
            assert_eq!(
                report.conflicts_by_kind.get("invalid_legacy_row"),
                Some(&60)
            );

            let raw_warning: String = store
                .identity_conn()
                .query(
                    "SELECT value FROM daemon_state WHERE key = ?1",
                    params![LEGACY_HISTORY_IMPORT_WARNING_KEY],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert!(
                raw_warning.len() <= MAX_WARNING_JSON_BYTES,
                "warning JSON must stay within {} bytes (got {})",
                MAX_WARNING_JSON_BYTES,
                raw_warning.len()
            );
            let parsed: serde_json::Value = serde_json::from_str(&raw_warning).unwrap();
            assert_eq!(parsed["skippedCount"], 60);
            let listed = parsed["skippedIds"].as_array().unwrap();
            assert!(listed.len() < 60);
            assert!(parsed["omittedIds"].as_u64().unwrap() > 0);
            assert!(listed
                .iter()
                .all(|v| v.as_str().unwrap().len() <= MAX_WARNING_ID_BYTES));
        }

        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[tokio::test]
    async fn boot_legacy_history_import_preserves_skip_decisions_across_interruptions_at_every_stage(
    ) {
        // Exercise an abort at every write boundary between the first write and completion:
        // 1. Mid-dataset between batch 1 (containing skipped rows) and batch 2 of non_threads.
        // 2. During orphan ledger pruning on core_history_imports.
        // 3. Between datasets (after threads & non_threads commit, before receipts commit).
        // 4. During finalization on completion marker INSERT.
        // 5. During finalization on warning summary INSERT (after marker INSERT inside same txn).
        // 6. During finalization on completion marker INSERT, plus content_conflict row deleted
        //    from Core before retry (must still remain skipped, never resurrected).
        let cases: &[(&str, &str, bool)] = &[
            (
                "mid_batch_non_threads",
                "CREATE TRIGGER abort_once BEFORE INSERT ON core_non_thread_messages \
                 WHEN NEW.message_id = 'm_z_batch_two' \
                 BEGIN SELECT RAISE(ABORT, 'simulated_mid_batch_abort'); END;",
                false,
            ),
            (
                "during_orphan_pruning",
                "CREATE TRIGGER abort_once BEFORE DELETE ON core_history_imports \
                 WHEN OLD.message_id = 'm_stale_orphan' \
                 BEGIN SELECT RAISE(ABORT, 'simulated_orphan_prune_abort'); END;",
                false,
            ),
            (
                "between_datasets_receipts",
                "CREATE TRIGGER abort_once BEFORE INSERT ON core_delivery_receipts \
                 BEGIN SELECT RAISE(ABORT, 'simulated_receipts_abort'); END;",
                false,
            ),
            (
                "finalization_marker_insert",
                "CREATE TRIGGER abort_once BEFORE INSERT ON daemon_state \
                 WHEN NEW.key = 'core.history.legacy_import.v1' \
                 BEGIN SELECT RAISE(ABORT, 'simulated_marker_abort'); END;",
                false,
            ),
            (
                "finalization_warning_insert",
                "CREATE TRIGGER abort_once BEFORE INSERT ON daemon_state \
                 WHEN NEW.key = 'core.history.legacy_import.warning' \
                 BEGIN SELECT RAISE(ABORT, 'simulated_warning_abort'); END;",
                false,
            ),
            (
                "finalization_marker_abort_with_content_row_removed_before_retry",
                "CREATE TRIGGER abort_once BEFORE INSERT ON daemon_state \
                 WHEN NEW.key = 'core.history.legacy_import.v1' \
                 BEGIN SELECT RAISE(ABORT, 'simulated_marker_abort_content_deleted'); END;",
                true,
            ),
        ];

        for &(label, trigger_sql, delete_content_row_before_retry) in cases {
            let scratch = std::env::temp_dir().join(format!(
                "legacy-boot-interrupt-{label}-{}-{}",
                std::process::id(),
                nexus_common::now()
            ));
            std::fs::create_dir_all(&scratch).unwrap();
            let legacy_path = scratch.join("gateway.db");
            {
                let old_db = libsql::Builder::new_local(legacy_path.to_str().unwrap())
                    .build()
                    .await
                    .unwrap();
                let conn = old_db.connect().unwrap();
                conn.execute_batch(
                    "CREATE TABLE bus_messages(message_id TEXT PRIMARY KEY,kind TEXT,from_name TEXT,from_agent_id TEXT,to_name TEXT,to_agent_id TEXT,thread_id TEXT,topic TEXT,summary TEXT,body TEXT,provenance_json TEXT,created_at INTEGER,metadata_json TEXT,mention_json TEXT);
                     CREATE TABLE delivery_outcomes(message_id TEXT,recipient_agent_id TEXT,state TEXT,settled_at INTEGER);
                     INSERT INTO bus_messages VALUES
                       ('m_a_thread','thread','sender',NULL,NULL,NULL,'th_1',NULL,NULL,'thread body','{}',4001,'{}','[]'),
                       ('m_b_content_conflict','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'legacy content body','{}',4002,'{}','[]'),
                       ('m_c_gen_conflict','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'changed legacy gen body','{}',4003,'{}','[]'),
                       ('m_d_batch_one','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'batch one clean','{}',4004,'{}','[]'),
                       ('m_z_batch_two','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'batch two clean','{}',4005,'{}','[]');
                     INSERT INTO delivery_outcomes VALUES
                       ('m_d_batch_one','a_peer','delivered',4010);",
                )
                .await
                .unwrap();
            }

            {
                let daemon_db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                    .await
                    .unwrap();
                let store = daemon_db.identity();

                // Seed pre-existing divergent Core row for content_conflict.
                store
                    .execute_identity_parameterized_write(
                        "seed_content_conflict",
                        "INSERT INTO core_non_thread_messages \
                         (message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,project,sender_session_id,idempotency_key) \
                         VALUES ('m_b_content_conflict','dm','sender',NULL,'peer','a_peer',NULL,NULL,NULL,'existing core body','{}',4002,'{}','[]',NULL,NULL,NULL)",
                        (),
                    )
                    .await
                    .unwrap();
                // Seed surviving prior ledger mismatch while Core row is absent (generation_conflict).
                store
                    .execute_identity_parameterized_write(
                        "seed_gen_conflict_ledger",
                        "INSERT INTO core_history_imports (migration_id, dataset, message_id, recipient_key, row_digest, inserted) \
                         VALUES (?1, 'core_non_thread_messages', 'm_c_gen_conflict', '', 'prior_different_digest', 1)",
                        params![LEGACY_HISTORY_MIGRATION_ID],
                    )
                    .await
                    .unwrap();
                // Seed a stale orphan ledger row to exercise orphan pruning.
                store
                    .execute_identity_parameterized_write(
                        "seed_orphan_ledger",
                        "INSERT INTO core_history_imports (migration_id, dataset, message_id, recipient_key, row_digest, inserted) \
                         VALUES (?1, 'core_non_thread_messages', 'm_stale_orphan', '', 'orphan_digest', 1)",
                        params![LEGACY_HISTORY_MIGRATION_ID],
                    )
                    .await
                    .unwrap();

                // Install the one-shot abort trigger for this stage.
                store
                    .identity_conn()
                    .execute(trigger_sql, ())
                    .await
                    .unwrap();

                // First run aborts at the injected stage with batch_size = 3 (puts both conflicts
                // + m_d_batch_one in batch 1 and m_z_batch_two in batch 2).
                let first_err =
                    import_legacy_gateway_history_with_batch_size(store, &legacy_path, 3)
                        .await
                        .expect_err(&format!(
                            "case {label}: injected abort must fail first attempt"
                        ));
                assert!(
                    first_err.to_string().contains("simulated_"),
                    "case {label}: unexpected error: {first_err}"
                );

                // Completion marker must NOT be committed after any aborted stage.
                let marker_after_abort = store
                    .identity_conn()
                    .query(
                        "SELECT value FROM daemon_state WHERE key = ?1",
                        params![LEGACY_HISTORY_IMPORT_MARKER_KEY],
                    )
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap();
                assert!(
                    marker_after_abort.is_none(),
                    "case {label}: completion marker must not be written when aborted"
                );

                // Remove trigger and optionally delete the content_conflict row from Core.
                store
                    .identity_conn()
                    .execute("DROP TRIGGER abort_once", ())
                    .await
                    .unwrap();
                if delete_content_row_before_retry {
                    store
                        .execute_identity_parameterized_write(
                            "delete_content_conflict_before_retry",
                            "DELETE FROM core_non_thread_messages WHERE message_id = 'm_b_content_conflict'",
                            (),
                        )
                        .await
                        .unwrap();
                }

                // Second run resumes and completes cleanly.
                let report = import_legacy_gateway_history_with_batch_size(store, &legacy_path, 3)
                    .await
                    .expect(&format!("case {label}: retry after abort must succeed"));
                assert!(report.legacy_present, "case {label}");
                assert!(!report.already_imported, "case {label}");
                assert_eq!(report.threads_verified, 1, "case {label}");
                assert_eq!(report.non_threads_verified, 2, "case {label}");
                assert_eq!(report.receipts_verified, 1, "case {label}");

                let mut skipped = report.skipped_ids();
                skipped.sort();
                assert_eq!(
                    skipped,
                    vec![
                        "m_b_content_conflict".to_string(),
                        "m_c_gen_conflict".to_string(),
                    ],
                    "case {label}: both skipped conflicts must survive interruption and be reported"
                );
                assert_eq!(
                    report.conflicts_by_kind.get("content_conflict"),
                    Some(&1),
                    "case {label}"
                );
                assert_eq!(
                    report.conflicts_by_kind.get("generation_conflict"),
                    Some(&1),
                    "case {label}"
                );

                // Skipped generation_conflict row must NEVER be inserted into Core.
                let gen_in_core = store
                    .identity_conn()
                    .query(
                        "SELECT 1 FROM core_non_thread_messages WHERE message_id = 'm_c_gen_conflict'",
                        (),
                    )
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap();
                assert!(
                    gen_in_core.is_none(),
                    "case {label}: m_c_gen_conflict must never be resurrected on retry"
                );

                // Content conflict row stays untouched (or stays absent if deleted before retry).
                let content_in_core = store
                    .identity_conn()
                    .query(
                        "SELECT body FROM core_non_thread_messages WHERE message_id = 'm_b_content_conflict'",
                        (),
                    )
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap();
                if delete_content_row_before_retry {
                    assert!(
                        content_in_core.is_none(),
                        "case {label}: skipped content_conflict row must not be resurrected after deletion"
                    );
                } else {
                    let body: String = content_in_core.unwrap().get(0).unwrap();
                    assert_eq!(body, "existing core body", "case {label}");
                }

                // Clean rows across all datasets and batches are present.
                for clean_id in ["m_d_batch_one", "m_z_batch_two"] {
                    let present = store
                        .identity_conn()
                        .query(
                            "SELECT 1 FROM core_non_thread_messages WHERE message_id = ?1",
                            params![clean_id],
                        )
                        .await
                        .unwrap()
                        .next()
                        .await
                        .unwrap();
                    assert!(
                        present.is_some(),
                        "case {label}: missing clean row {clean_id}"
                    );
                }

                // Completion marker and bounded warning are both committed, and temporary per-row
                // skip scratch keys are cleaned up atomically.
                let warn = read_legacy_history_import_warning(store)
                    .await
                    .expect(&format!(
                        "case {label}: warning must be persisted with marker"
                    ));
                assert_eq!(warn["skippedCount"], 2, "case {label}");
                assert_eq!(
                    warn["conflictsByKind"]["content_conflict"], 1,
                    "case {label}"
                );
                assert_eq!(
                    warn["conflictsByKind"]["generation_conflict"], 1,
                    "case {label}"
                );

                let (skip_lo, skip_hi) =
                    skip_decision_generation_bounds(LEGACY_HISTORY_MIGRATION_ID);
                let leftover_skips = store
                    .identity_conn()
                    .query(
                        "SELECT COUNT(*) FROM daemon_state WHERE key >= ?1 AND key < ?2",
                        params![skip_lo.as_str(), skip_hi.as_str()],
                    )
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<i64>(0)
                    .unwrap();
                assert_eq!(
                    leftover_skips, 0,
                    "case {label}: temporary skip decisions must be cleaned up upon completion"
                );
            }

            std::fs::remove_dir_all(scratch).unwrap();
        }
    }
}
