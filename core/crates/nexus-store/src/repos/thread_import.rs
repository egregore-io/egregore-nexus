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
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
type Result<T> = std::result::Result<T, NexusError>;

/// Durable `daemon_state` key recording verified one-time legacy history import completion so
/// restarts never resurrect rows deleted after cutover.
pub const LEGACY_HISTORY_IMPORT_MARKER_KEY: &str = "core.history.legacy_import.v1";
const LEGACY_HISTORY_MIGRATION_ID: &str = "legacy_history_v1";
const LEGACY_HISTORY_ALLOWLIST: &[&str] = &["bus_messages", "delivery_outcomes"];
const IMPORT_BATCH_SIZE: usize = 500;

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
        if self.rows.insert(key, bytes).is_some() {
            return Err(store_msg("duplicate history key"));
        }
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
}

fn json_to_text_value(v: Option<&serde_json::Value>, default: Option<&str>) -> Result<Value> {
    match v {
        None | Some(serde_json::Value::Null) => match default {
            Some(d) => Ok(Value::Text(d.to_string())),
            None => Ok(Value::Null),
        },
        Some(serde_json::Value::String(s)) => Ok(Value::Text(s.clone())),
        Some(serde_json::Value::Number(n)) => Ok(Value::Text(n.to_string())),
        Some(serde_json::Value::Bool(b)) => {
            Ok(Value::Text(if *b { "1" } else { "0" }.to_string()))
        }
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

    if tables.iter().any(|t| t == "bus_messages") {
        let mut after_rowid = 0i64;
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
                if kind_str == "thread" {
                    threads.add(encoded)?;
                } else {
                    non_threads.add(encoded)?;
                }
                *by_kind.entry(kind_str).or_insert(0) += 1;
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
                let settled_at = json_to_int_value(legacy_col(&idx, raw, "settled_at"), None)?;
                if settled_at == Value::Null {
                    continue;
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
                receipts.add(encode(&row_values)?)?;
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
    }))
}

/// Idempotent, resumable, read-only `.70 -> .71` Core history backfill executed during daemon boot
/// before plugins start. Imports every legacy message kind (`thread`, `dm`, `topic`, `notification`)
/// and settled delivery receipts into `core_thread_messages`, `core_non_thread_messages`, and
/// `core_delivery_receipts`, verifies per-kind counts + SHA-256 cohorts, stamps `daemon_state`
/// (`core.history.legacy_import.v1`) so deleted rows are never resurrected on restart, and leaves
/// the legacy SQLite file completely untouched for rollback.
pub async fn import_legacy_gateway_history_if_present(
    store: &Store,
    legacy_db_path: &Path,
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
    let snapshot = tokio::task::spawn_blocking(move || collect_legacy_archives_readonly(&path_owned))
        .await
        .map_err(|e| store_msg(format!("legacy history reader task failed: {e}")))??;
    let Some(snapshot) = snapshot else {
        return Ok(LegacyHistoryImportReport {
            legacy_present: false,
            already_imported: false,
            ..Default::default()
        });
    };

    let threads_inserted = snapshot
        .threads
        .import(store, LEGACY_HISTORY_MIGRATION_ID)
        .await?;
    let non_threads_inserted = snapshot
        .non_threads
        .import(store, LEGACY_HISTORY_MIGRATION_ID)
        .await?;
    let receipts_inserted = snapshot
        .receipts
        .import(store, LEGACY_HISTORY_MIGRATION_ID)
        .await?;

    // Verify exact per-kind imported counts before stamping the non-resurrection marker.
    for (kind, expected) in &snapshot.by_kind {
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
        if actual != *expected {
            return Err(store_msg(format!(
                "legacy history per-kind parity failed for kind '{kind}': expected {expected}, got {actual}"
            )));
        }
    }

    let marker_payload = serde_json::json!({
        "migrationId": LEGACY_HISTORY_MIGRATION_ID,
        "threadsVerified": snapshot.threads.len(),
        "nonThreadsVerified": snapshot.non_threads.len(),
        "receiptsVerified": snapshot.receipts.len(),
        "byKind": snapshot.by_kind,
        "threadsDigest": hex::encode(snapshot.threads.digest()?),
        "nonThreadsDigest": hex::encode(snapshot.non_threads.digest()?),
        "receiptsDigest": hex::encode(snapshot.receipts.digest()?),
        "completedAt": nexus_common::now(),
    })
    .to_string();
    store
        .execute_identity_parameterized_write(
            "history_legacy_import_marker",
            "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
            params![
                LEGACY_HISTORY_IMPORT_MARKER_KEY,
                marker_payload,
                nexus_common::now()
            ],
        )
        .await?;

    let report = LegacyHistoryImportReport {
        legacy_present: true,
        already_imported: false,
        threads_inserted,
        threads_verified: snapshot.threads.len(),
        non_threads_inserted,
        non_threads_verified: snapshot.non_threads.len(),
        receipts_inserted,
        receipts_verified: snapshot.receipts.len(),
        by_kind: snapshot.by_kind,
    };
    tracing::info!(
        target: "nexus_store::history",
        threads = report.threads_verified,
        non_threads = report.non_threads_verified,
        receipts = report.receipts_verified,
        by_kind = ?report.by_kind,
        "history.legacy_import.completed"
    );
    Ok(report)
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
}
