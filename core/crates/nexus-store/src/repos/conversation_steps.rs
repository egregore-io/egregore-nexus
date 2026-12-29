//! Durable per-conversation and per-helper monotonic step numbering.
//!
//! Guarantees:
//! - Every step receives one strictly monotonic `step_number` per `(session_id, helper_id)` stream.
//! - Main conversation steps use `helper_id = ""`. Helper/subagent steps use their own `helper_id`
//!   and record `parent_turn_id`, keeping helper numbering completely isolated from the main row.
//! - Once assigned, a `step_number` never changes and is never reused, including across concurrent
//!   writers and daemon restarts.
//! - Late-arriving steps receive the next `step_number` and preserve their original `occurred_at_ms`
//!   timestamp; they are never inserted between earlier numbers.
//! - Duplicate observations of the same step (for example proxy + harness reporting the same
//!   provider tool-call ID) resolve to the first assigned `step_number` via `dedup_key`.
//! - Legacy unnumbered recordings are numbered deterministically on read in their existing order
//!   without rewriting the source file.

use std::sync::atomic::{AtomicU64, Ordering};

use libsql::params;
use nexus_common::NexusError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::store_err;
use crate::state::{Store, WriteTxn};

/// Schema DDL for conversation step counters and step ledger (stored in persistent `nexus.db`).
pub const CONVERSATION_STEPS_SCHEMA_SQL: &str =
    include_str!("../../../../migrations/0006_conversation_steps.sql");

/// Starting step number for every live conversation/helper counter in `nexus.db`.
/// Legacy unnumbered recordings count from 1, so starting live steps at 1,000,000,000
/// guarantees every legacy step sorts strictly before every live step with zero collisions,
/// zero file reads, and zero seeding, while staying well within JS `Number.MAX_SAFE_INTEGER`.
pub const LIVE_STEP_NUMBER_BASE: u64 = 1_000_000_000;

/// Maximum persisted step ledger rows retained per `(session_id, helper_id)` stream.
/// Monotonic counters in `conversation_step_counters` are never decremented; older rows in
/// `conversation_steps` are pruned periodically inside the existing write transaction.
const MAX_RETAINED_STEPS_PER_STREAM: u64 = 5_000;

static STEP_STORE_WRITE_COUNT: AtomicU64 = AtomicU64::new(0);

/// Total number of durable step allocation transactions executed against `nexus.db`.
/// Used by tests to verify streamed chunks do not issue per-chunk store writes.
pub fn step_store_write_count() -> u64 {
    STEP_STORE_WRITE_COUNT.load(Ordering::Relaxed)
}

/// Build one canonical deduplication key shared by both the raw proxy stream and the harness/bus.
///
/// - When a provider-assigned ID is known (for example `toolu_...`, `call_...`, `msg_...`,
///   `resp_...`, or a bus/client message ID), both proxy and harness derive the exact same key:
///   `provider:<kind>:<id>`.
/// - When no provider ID is present (for example an exchange-level event before the provider
///   returns an ID), fall back to its place in the exchange: `exchange:<exchange_id>:<kind>:<ord>`.
pub fn canonical_step_dedup_key(
    kind: &str,
    provider_id: Option<&str>,
    exchange_id: Option<&str>,
    exchange_ordinal: Option<u32>,
) -> Option<String> {
    let norm_kind = kind.trim();
    if norm_kind.is_empty() {
        return None;
    }
    if let Some(pid) = clean_opt(provider_id) {
        return Some(format!("provider:{norm_kind}:{pid}"));
    }
    if let Some(ex) = clean_opt(exchange_id) {
        let ord = exchange_ordinal.unwrap_or(0);
        return Some(format!("exchange:{ex}:{norm_kind}:{ord}"));
    }
    None
}

/// Stamp attached to every conversation step before hooks, recorders, or listeners observe it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StepStamp {
    pub step_number: u64,
    pub step_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub helper_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
}

/// Persisted conversation step record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ConversationStepRow {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub helper_id: Option<String>,
    pub step_number: u64,
    pub step_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_key: Option<String>,
    pub kind: String,
    pub source: String,
    pub occurred_at_ms: i64,
    pub assigned_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
}

impl ConversationStepRow {
    pub fn stamp(&self) -> StepStamp {
        StepStamp {
            step_number: self.step_number,
            step_id: self.step_id.clone(),
            turn_id: self.turn_id.clone(),
            helper_id: self.helper_id.clone(),
            parent_turn_id: self.parent_turn_id.clone(),
        }
    }
}

/// Input for allocating or deduplicating a durable step number.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewConversationStep {
    pub session_id: String,
    #[serde(default)]
    pub helper_id: Option<String>,
    #[serde(default)]
    pub turn_id: Option<String>,
    #[serde(default)]
    pub parent_turn_id: Option<String>,
    #[serde(default)]
    pub step_id: Option<String>,
    #[serde(default)]
    pub dedup_key: Option<String>,
    pub kind: String,
    pub source: String,
    #[serde(default)]
    pub occurred_at_ms: Option<i64>,
    #[serde(default)]
    pub payload: Option<Value>,
}

/// Result of allocating a step number (`created = false` when deduplicated by `dedup_key`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AllocatedStep {
    pub step: ConversationStepRow,
    pub created: bool,
}

/// Summary of one helper stream started under a conversation session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HelperStreamSummary {
    pub session_id: String,
    pub helper_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    pub last_step_number: u64,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn clean_opt(val: Option<&str>) -> Option<String> {
    val.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn normalize_helper_key(helper_id: Option<&str>) -> String {
    clean_opt(helper_id).unwrap_or_default()
}

fn helper_opt_from_key(key: String) -> Option<String> {
    if key.is_empty() {
        None
    } else {
        Some(key)
    }
}

fn row_to_step(row: &libsql::Row) -> Result<ConversationStepRow, NexusError> {
    let session_id: String = row.get(0).map_err(store_err)?;
    let helper_key: String = row.get(1).map_err(store_err)?;
    let step_number: i64 = row.get(2).map_err(store_err)?;
    let step_id: String = row.get(3).map_err(store_err)?;
    let turn_id: Option<String> = row.get(4).map_err(store_err)?;
    let parent_turn_id: Option<String> = row.get(5).map_err(store_err)?;
    let dedup_key: Option<String> = row.get(6).map_err(store_err)?;
    let kind: String = row.get(7).map_err(store_err)?;
    let source: String = row.get(8).map_err(store_err)?;
    let occurred_at_ms: i64 = row.get(9).map_err(store_err)?;
    let assigned_at_ms: i64 = row.get(10).map_err(store_err)?;
    let payload_raw: Option<String> = row.get(11).map_err(store_err)?;
    let payload = payload_raw
        .as_deref()
        .and_then(|s| serde_json::from_str::<Value>(s).ok());
    Ok(ConversationStepRow {
        session_id,
        helper_id: helper_opt_from_key(helper_key),
        step_number: step_number.max(0) as u64,
        step_id,
        turn_id,
        parent_turn_id,
        dedup_key,
        kind,
        source,
        occurred_at_ms,
        assigned_at_ms,
        payload,
    })
}

/// Stamp `(stepNumber, stepId, turnId, helperId, parentTurnId)` onto a JSON hook/event payload
/// before any hook listener, recorder, or reader observes it.
pub fn stamp_payload_with_step(payload: &mut Value, stamp: &StepStamp) {
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("stepNumber".to_string(), Value::from(stamp.step_number));
        obj.insert("stepId".to_string(), Value::from(stamp.step_id.clone()));
        // Never overwrite Core's authoritative `turnId` with a cached step stamp from an earlier turn.
        let has_turn_id = obj
            .get("turnId")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        if !has_turn_id {
            if let Some(turn_id) = &stamp.turn_id {
                obj.insert("turnId".to_string(), Value::from(turn_id.clone()));
            }
        }
        if let Some(helper_id) = &stamp.helper_id {
            obj.insert("helperId".to_string(), Value::from(helper_id.clone()));
        }
        if let Some(parent_turn_id) = &stamp.parent_turn_id {
            obj.insert(
                "parentTurnId".to_string(),
                Value::from(parent_turn_id.clone()),
            );
        }
    }
}

/// Deterministic read-only numbering for legacy recordings that were written without step numbers.
/// Preserves existing `stepNumber` when already present; otherwise assigns 1-based monotonic numbers
/// in the recording's existing order. Never mutates or rewrites source files.
pub fn number_legacy_records(records: &[Value]) -> Vec<Value> {
    let mut next_num: u64 = 1;
    let mut out = Vec::with_capacity(records.len());
    for (idx, rec) in records.iter().enumerate() {
        let mut cloned = rec.clone();
        if let Some(obj) = cloned.as_object_mut() {
            let existing = obj
                .get("stepNumber")
                .or_else(|| obj.get("step_number"))
                .and_then(|v| v.as_u64())
                .filter(|n| *n > 0);
            let num = match existing {
                Some(n) => {
                    if n >= next_num {
                        next_num = n + 1;
                    }
                    n
                }
                None => {
                    let assigned = next_num;
                    next_num += 1;
                    assigned
                }
            };
            obj.insert("stepNumber".to_string(), Value::from(num));
            if !obj.contains_key("stepId") && !obj.contains_key("step_id") {
                obj.insert(
                    "stepId".to_string(),
                    Value::from(format!("legacy_step_{}", idx + 1)),
                );
            }
        }
        out.push(cloned);
    }
    out
}

pub struct ConversationSteps<'a> {
    store: &'a Store,
}

impl<'a> ConversationSteps<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    /// Ensure the conversation step tables exist on persistent `nexus.db`.
    pub async fn ensure_schema(&self) -> Result<(), NexusError> {
        let _guard = self.store.lock_identity_write().await;
        self.store
            .identity_conn()
            .execute_batch(CONVERSATION_STEPS_SCHEMA_SQL)
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// Allocate or deduplicate a step number inside an existing write transaction.
    pub async fn allocate_in_txn(
        txn: &WriteTxn,
        req: NewConversationStep,
    ) -> Result<AllocatedStep, NexusError> {
        let session_id = req.session_id.trim().to_string();
        if session_id.is_empty() {
            return Err(NexusError::Store("session_id is required".to_string()));
        }
        let helper_key = normalize_helper_key(req.helper_id.as_deref());
        let turn_id = clean_opt(req.turn_id.as_deref());
        let parent_turn_id = clean_opt(req.parent_turn_id.as_deref());
        let dedup_key = clean_opt(req.dedup_key.as_deref());

        // 1. Idempotency / proxy+harness deduplication check.
        if let Some(ref key) = dedup_key {
            let mut rows = txn
                .query(
                    "SELECT session_id, helper_id, step_number, step_id, turn_id, parent_turn_id,
                            dedup_key, kind, source, occurred_at_ms, assigned_at_ms, payload_json
                     FROM conversation_steps
                     WHERE session_id = ?1 AND helper_id = ?2 AND dedup_key = ?3
                     LIMIT 1",
                    params![session_id.as_str(), helper_key.as_str(), key.as_str()],
                )
                .await?;
            if let Some(row) = rows.next().await.map_err(store_err)? {
                return Ok(AllocatedStep {
                    step: row_to_step(&row)?,
                    created: false,
                });
            }
        }

        // 2. Atomically claim the next monotonic number starting at LIVE_STEP_NUMBER_BASE.
        let base_num = LIVE_STEP_NUMBER_BASE as i64;
        txn.execute(
            "INSERT INTO conversation_step_counters (session_id, helper_id, next_number)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(session_id, helper_id) DO NOTHING",
            params![session_id.as_str(), helper_key.as_str(), base_num],
        )
        .await?;

        let mut counter_rows = txn
            .query(
                "SELECT next_number FROM conversation_step_counters
                 WHERE session_id = ?1 AND helper_id = ?2",
                params![session_id.as_str(), helper_key.as_str()],
            )
            .await?;
        let next_num: i64 = match counter_rows.next().await.map_err(store_err)? {
            Some(row) => row.get(0).map_err(store_err)?,
            None => base_num,
        };
        drop(counter_rows);

        txn.execute(
            "UPDATE conversation_step_counters
             SET next_number = ?1
             WHERE session_id = ?2 AND helper_id = ?3",
            params![next_num + 1, session_id.as_str(), helper_key.as_str()],
        )
        .await?;

        let assigned_at_ms = now_ms();
        let occurred_at_ms = req.occurred_at_ms.unwrap_or(assigned_at_ms);
        let step_id = clean_opt(req.step_id.as_deref())
            .unwrap_or_else(|| format!("step_{}", Uuid::new_v4().simple()));
        let payload_json = req.payload.as_ref().map(Value::to_string);

        txn.execute(
            "INSERT INTO conversation_steps (
                session_id, helper_id, step_number, step_id, turn_id, parent_turn_id,
                dedup_key, kind, source, occurred_at_ms, assigned_at_ms, payload_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                session_id.as_str(),
                helper_key.as_str(),
                next_num,
                step_id.as_str(),
                turn_id.as_deref(),
                parent_turn_id.as_deref(),
                dedup_key.as_deref(),
                req.kind.as_str(),
                req.source.as_str(),
                occurred_at_ms,
                assigned_at_ms,
                payload_json.as_deref(),
            ],
        )
        .await?;

        let allocated_offset = (next_num.max(0) as u64).saturating_sub(LIVE_STEP_NUMBER_BASE);
        if allocated_offset >= MAX_RETAINED_STEPS_PER_STREAM && (allocated_offset & 0xff) == 0 {
            let cutoff = next_num - MAX_RETAINED_STEPS_PER_STREAM as i64;
            txn.execute(
                "DELETE FROM conversation_steps
                 WHERE session_id = ?1 AND helper_id = ?2 AND step_number <= ?3",
                params![session_id.as_str(), helper_key.as_str(), cutoff],
            )
            .await?;
        }

        Ok(AllocatedStep {
            step: ConversationStepRow {
                session_id,
                helper_id: helper_opt_from_key(helper_key),
                step_number: next_num as u64,
                step_id,
                turn_id,
                parent_turn_id,
                dedup_key,
                kind: req.kind,
                source: req.source,
                occurred_at_ms,
                assigned_at_ms,
                payload: req.payload,
            },
            created: true,
        })
    }

    /// Allocate or deduplicate a step number in its own durable transaction on `nexus.db`.
    pub async fn allocate_step(
        &self,
        req: NewConversationStep,
    ) -> Result<AllocatedStep, NexusError> {
        STEP_STORE_WRITE_COUNT.fetch_add(1, Ordering::Relaxed);
        self.store.record_step_store_write();
        let txn = self
            .store
            .begin_identity_write_txn("conversation_steps_allocate")
            .await?;
        let allocated = Self::allocate_in_txn(&txn, req).await?;
        txn.commit().await?;
        Ok(allocated)
    }

    /// Allocate or deduplicate multiple step numbers (for example all recipient chats of one bus
    /// message) inside ONE single durable transaction on `nexus.db`.
    pub async fn allocate_steps_batch(
        &self,
        reqs: Vec<NewConversationStep>,
    ) -> Result<Vec<AllocatedStep>, NexusError> {
        if reqs.is_empty() {
            return Ok(Vec::new());
        }
        STEP_STORE_WRITE_COUNT.fetch_add(1, Ordering::Relaxed);
        self.store.record_step_store_write();
        let txn = self
            .store
            .begin_identity_write_txn("conversation_steps_allocate_batch")
            .await?;
        let mut out = Vec::with_capacity(reqs.len());
        for req in reqs {
            out.push(Self::allocate_in_txn(&txn, req).await?);
        }
        txn.commit().await?;
        Ok(out)
    }

    /// Merge additional metadata (such as harness tool completion or approval outcome)
    /// into an existing step without ever altering its `step_number`.
    pub async fn attach_metadata(
        &self,
        step_id: &str,
        patch: Value,
    ) -> Result<Option<ConversationStepRow>, NexusError> {
        let txn = self
            .store
            .begin_identity_write_txn("conversation_steps_attach_metadata")
            .await?;
        let mut rows = txn
            .query(
                "SELECT session_id, helper_id, step_number, step_id, turn_id, parent_turn_id,
                        dedup_key, kind, source, occurred_at_ms, assigned_at_ms, payload_json
                 FROM conversation_steps
                 WHERE step_id = ?1
                 LIMIT 1",
                params![step_id],
            )
            .await?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            drop(rows);
            txn.commit().await?;
            return Ok(None);
        };
        let mut step = row_to_step(&row)?;
        drop(rows);

        let merged = match (step.payload.take(), patch) {
            (Some(Value::Object(mut base)), Value::Object(extra)) => {
                for (k, v) in extra {
                    base.insert(k, v);
                }
                Value::Object(base)
            }
            (_, next) => next,
        };
        let merged_str = merged.to_string();
        txn.execute(
            "UPDATE conversation_steps SET payload_json = ?1 WHERE step_id = ?2",
            params![merged_str.as_str(), step_id],
        )
        .await?;
        txn.commit().await?;
        step.payload = Some(merged);
        Ok(Some(step))
    }

    /// Read steps strictly ordered by `step_number ASC` for a conversation or helper stream.
    pub async fn list_steps(
        &self,
        session_id: &str,
        helper_id: Option<&str>,
        after_number: u64,
        limit: usize,
    ) -> Result<Vec<ConversationStepRow>, NexusError> {
        let _guard = self.store.lock_identity_write().await;
        let helper_key = normalize_helper_key(helper_id);
        let lim = limit.clamp(1, 2000) as i64;
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT session_id, helper_id, step_number, step_id, turn_id, parent_turn_id,
                        dedup_key, kind, source, occurred_at_ms, assigned_at_ms, payload_json
                 FROM conversation_steps
                 WHERE session_id = ?1 AND helper_id = ?2 AND step_number > ?3
                 ORDER BY step_number ASC
                 LIMIT ?4",
                params![session_id, helper_key.as_str(), after_number as i64, lim],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_step(&row)?);
        }
        Ok(out)
    }

    /// List all helper streams started under a session along with their `parent_turn_id` and latest step number.
    pub async fn list_helper_streams(
        &self,
        session_id: &str,
    ) -> Result<Vec<HelperStreamSummary>, NexusError> {
        let _guard = self.store.lock_identity_write().await;
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT session_id, helper_id, MIN(parent_turn_id), MAX(step_number)
                 FROM conversation_steps
                 WHERE session_id = ?1 AND helper_id != ''
                 GROUP BY session_id, helper_id
                 ORDER BY helper_id ASC",
                params![session_id],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let sid: String = row.get(0).map_err(store_err)?;
            let hid: String = row.get(1).map_err(store_err)?;
            let parent: Option<String> = row.get(2).map_err(store_err)?;
            let max_num: i64 = row.get(3).map_err(store_err)?;
            out.push(HelperStreamSummary {
                session_id: sid,
                helper_id: hid,
                parent_turn_id: parent,
                last_step_number: max_num.max(0) as u64,
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::Arc;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!("nexus-steps-test-{}", Uuid::new_v4()));
            std::fs::create_dir_all(&p).expect("create test temp dir");
            Self(p)
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn tempdir() -> std::io::Result<TestDir> {
        Ok(TestDir::new())
    }

    async fn open_test_store(path: &std::path::Path) -> Store {
        let store = Store::open(path.to_str().unwrap())
            .await
            .expect("open store");
        ConversationSteps::new(&store)
            .ensure_schema()
            .await
            .expect("ensure step schema");
        store
    }

    #[tokio::test]
    async fn concurrent_writers_and_crash_reopen_never_duplicate_or_renumber() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("steps.db");
        let store = Arc::new(open_test_store(&db_path).await);

        let s1 = Arc::clone(&store);
        let s2 = Arc::clone(&store);
        let w1 = tokio::spawn(async move {
            let mut nums = Vec::new();
            for i in 0..40 {
                let res = ConversationSteps::new(&s1)
                    .allocate_step(NewConversationStep {
                        session_id: "sess_concurrent".into(),
                        helper_id: None,
                        turn_id: Some("turn_1".into()),
                        parent_turn_id: None,
                        step_id: None,
                        dedup_key: None,
                        kind: "text".into(),
                        source: "proxy".into(),
                        occurred_at_ms: Some(1000 + i),
                        payload: None,
                    })
                    .await
                    .unwrap();
                assert!(res.created);
                nums.push(res.step.step_number);
            }
            nums
        });
        let w2 = tokio::spawn(async move {
            let mut nums = Vec::new();
            for i in 0..40 {
                let res = ConversationSteps::new(&s2)
                    .allocate_step(NewConversationStep {
                        session_id: "sess_concurrent".into(),
                        helper_id: None,
                        turn_id: Some("turn_1".into()),
                        parent_turn_id: None,
                        step_id: None,
                        dedup_key: None,
                        kind: "tool_call".into(),
                        source: "harness".into(),
                        occurred_at_ms: Some(2000 + i),
                        payload: None,
                    })
                    .await
                    .unwrap();
                assert!(res.created);
                nums.push(res.step.step_number);
            }
            nums
        });

        let mut all = w1.await.unwrap();
        all.extend(w2.await.unwrap());
        all.sort_unstable();
        let expected: Vec<u64> = (LIVE_STEP_NUMBER_BASE..LIVE_STEP_NUMBER_BASE + 80).collect();
        assert_eq!(
            all, expected,
            "80 concurrent writes produce exact LIVE_STEP_NUMBER_BASE..+80 with zero duplicates"
        );

        // Simulate crash/restart by dropping and reopening the SQLite file.
        drop(store);
        let reopened = open_test_store(&db_path).await;
        let next = ConversationSteps::new(&reopened)
            .allocate_step(NewConversationStep {
                session_id: "sess_concurrent".into(),
                helper_id: None,
                turn_id: Some("turn_2".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: None,
                kind: "message".into(),
                source: "human".into(),
                occurred_at_ms: Some(5000),
                payload: None,
            })
            .await
            .unwrap();
        assert_eq!(next.step.step_number, LIVE_STEP_NUMBER_BASE + 80);
    }

    #[tokio::test]
    async fn late_step_gets_next_number_and_keeps_original_timestamp() {
        let dir = tempdir().unwrap();
        let store = open_test_store(&dir.path().join("late.db")).await;
        let repo = ConversationSteps::new(&store);

        let a = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_late".into(),
                helper_id: None,
                turn_id: Some("turn_1".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: None,
                kind: "message".into(),
                source: "human".into(),
                occurred_at_ms: Some(2000),
                payload: None,
            })
            .await
            .unwrap();
        let b = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_late".into(),
                helper_id: None,
                turn_id: Some("turn_1".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: None,
                kind: "text".into(),
                source: "proxy".into(),
                occurred_at_ms: Some(3000),
                payload: None,
            })
            .await
            .unwrap();
        // Late step with older occurred_at_ms (1500) must get step 3 and keep occurred_at_ms = 1500.
        let late = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_late".into(),
                helper_id: None,
                turn_id: Some("turn_1".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: None,
                kind: "tool_result".into(),
                source: "harness".into(),
                occurred_at_ms: Some(1500),
                payload: None,
            })
            .await
            .unwrap();

        assert_eq!(a.step.step_number, LIVE_STEP_NUMBER_BASE);
        assert_eq!(b.step.step_number, LIVE_STEP_NUMBER_BASE + 1);
        assert_eq!(late.step.step_number, LIVE_STEP_NUMBER_BASE + 2);
        assert_eq!(late.step.occurred_at_ms, 1500);

        let listed = repo.list_steps("sess_late", None, 0, 50).await.unwrap();
        assert_eq!(
            listed
                .iter()
                .map(|s| (s.step_number, s.occurred_at_ms))
                .collect::<Vec<_>>(),
            vec![
                (LIVE_STEP_NUMBER_BASE, 2000),
                (LIVE_STEP_NUMBER_BASE + 1, 3000),
                (LIVE_STEP_NUMBER_BASE + 2, 1500),
            ]
        );
    }

    #[tokio::test]
    async fn helper_steps_have_own_sequence_and_parent_turn_id_without_polluting_main() {
        let dir = tempdir().unwrap();
        let store = open_test_store(&dir.path().join("helpers.db")).await;
        let repo = ConversationSteps::new(&store);

        let m1 = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_main".into(),
                helper_id: None,
                turn_id: Some("turn_alpha".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: None,
                kind: "message".into(),
                source: "human".into(),
                occurred_at_ms: Some(100),
                payload: None,
            })
            .await
            .unwrap();
        let h1 = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_main".into(),
                helper_id: Some("helper_sub_1".into()),
                turn_id: Some("helper_turn_1".into()),
                parent_turn_id: Some("turn_alpha".into()),
                step_id: None,
                dedup_key: None,
                kind: "text".into(),
                source: "proxy".into(),
                occurred_at_ms: Some(110),
                payload: None,
            })
            .await
            .unwrap();
        let h2 = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_main".into(),
                helper_id: Some("helper_sub_1".into()),
                turn_id: Some("helper_turn_1".into()),
                parent_turn_id: Some("turn_alpha".into()),
                step_id: None,
                dedup_key: None,
                kind: "tool_call".into(),
                source: "proxy".into(),
                occurred_at_ms: Some(120),
                payload: None,
            })
            .await
            .unwrap();
        let m2 = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_main".into(),
                helper_id: None,
                turn_id: Some("turn_alpha".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: None,
                kind: "text".into(),
                source: "proxy".into(),
                occurred_at_ms: Some(130),
                payload: None,
            })
            .await
            .unwrap();

        assert_eq!(m1.step.step_number, LIVE_STEP_NUMBER_BASE);
        assert_eq!(m2.step.step_number, LIVE_STEP_NUMBER_BASE + 1);
        assert_eq!(h1.step.step_number, LIVE_STEP_NUMBER_BASE);
        assert_eq!(h2.step.step_number, LIVE_STEP_NUMBER_BASE + 1);
        assert_eq!(h1.step.parent_turn_id.as_deref(), Some("turn_alpha"));

        let main_rows = repo.list_steps("sess_main", None, 0, 50).await.unwrap();
        assert_eq!(main_rows.len(), 2);
        let helper_rows = repo
            .list_steps("sess_main", Some("helper_sub_1"), 0, 50)
            .await
            .unwrap();
        assert_eq!(helper_rows.len(), 2);

        let helpers = repo.list_helper_streams("sess_main").await.unwrap();
        assert_eq!(
            helpers,
            vec![HelperStreamSummary {
                session_id: "sess_main".into(),
                helper_id: "helper_sub_1".into(),
                parent_turn_id: Some("turn_alpha".into()),
                last_step_number: LIVE_STEP_NUMBER_BASE + 1,
            }]
        );
    }

    #[tokio::test]
    async fn proxy_and_harness_duplicate_tool_call_keeps_first_number_and_merges_completion() {
        let dir = tempdir().unwrap();
        let store = open_test_store(&dir.path().join("dedup.db")).await;
        let repo = ConversationSteps::new(&store);

        let from_proxy = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_dup".into(),
                helper_id: None,
                turn_id: Some("turn_1".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: Some("tool:call_xyz".into()),
                kind: "tool_call".into(),
                source: "proxy".into(),
                occurred_at_ms: Some(1000),
                payload: Some(serde_json::json!({ "tool": "Read", "input": { "path": "a.rs" } })),
            })
            .await
            .unwrap();
        assert!(from_proxy.created);
        assert_eq!(from_proxy.step.step_number, LIVE_STEP_NUMBER_BASE);

        let from_harness = repo
            .allocate_step(NewConversationStep {
                session_id: "sess_dup".into(),
                helper_id: None,
                turn_id: Some("turn_1".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: Some("tool:call_xyz".into()),
                kind: "tool_call".into(),
                source: "harness".into(),
                occurred_at_ms: Some(1050),
                payload: None,
            })
            .await
            .unwrap();
        assert!(!from_harness.created);
        assert_eq!(from_harness.step.step_number, from_proxy.step.step_number);
        assert_eq!(from_harness.step.step_id, from_proxy.step.step_id);

        let merged = repo
            .attach_metadata(
                &from_harness.step.step_id,
                serde_json::json!({ "exitCode": 0, "approved": true }),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(merged.step_number, LIVE_STEP_NUMBER_BASE);
        assert_eq!(merged.payload.as_ref().unwrap()["tool"], "Read");
        assert_eq!(merged.payload.as_ref().unwrap()["exitCode"], 0);
    }

    #[test]
    fn legacy_unnumbered_recording_gets_deterministic_read_only_numbers_without_rewriting_file() {
        let dir = tempdir().unwrap();
        let rec_path = dir.path().join("legacy.jsonl");
        let raw = "{\"kind\":\"message\",\"text\":\"hi\"}\n{\"kind\":\"text\",\"text\":\"hello\"}\n{\"kind\":\"tool_call\",\"tool\":\"Read\"}\n";
        std::fs::write(&rec_path, raw).unwrap();
        let mtime_before = std::fs::metadata(&rec_path).unwrap().modified().unwrap();

        let parse = |p: &std::path::Path| -> Vec<Value> {
            std::fs::read_to_string(p)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect()
        };

        let first = number_legacy_records(&parse(&rec_path));
        let second = number_legacy_records(&parse(&rec_path));
        assert_eq!(
            first, second,
            "deterministic numbering across repeated reads"
        );
        assert_eq!(
            first
                .iter()
                .map(|v| v["stepNumber"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(std::fs::read_to_string(&rec_path).unwrap(), raw);
        assert_eq!(
            std::fs::metadata(&rec_path).unwrap().modified().unwrap(),
            mtime_before
        );
    }

    #[tokio::test]
    async fn survives_transport_db_deletion_and_rebuild() {
        let dir = tempdir().unwrap();
        let nexus_db_path = dir.path().join("nexus.db");
        let nexus_db = nexus_db_path.to_str().unwrap();
        let transport_db = crate::daemon_store::derive_transport_path(nexus_db);

        {
            let daemon_store = crate::DaemonStore::open(nexus_db).await.unwrap();
            let compat = daemon_store.compatibility_store();
            let repo = ConversationSteps::new(&compat);
            for i in 1..=3 {
                let alloc = repo
                    .allocate_step(NewConversationStep {
                        session_id: "s_durable".into(),
                        helper_id: None,
                        turn_id: Some(format!("turn_{i}")),
                        parent_turn_id: None,
                        step_id: None,
                        dedup_key: Some(format!("provider:message:m_{i}")),
                        kind: "message".into(),
                        source: "bus".into(),
                        occurred_at_ms: Some(1000 + i),
                        payload: None,
                    })
                    .await
                    .unwrap();
                assert_eq!(
                    alloc.step.step_number,
                    LIVE_STEP_NUMBER_BASE + (i - 1) as u64
                );
            }
        }

        // Delete volatile transport.db completely to prove counters/steps live in nexus.db.
        for suffix in ["", "-wal", "-shm"] {
            let p = PathBuf::from(format!("{transport_db}{suffix}"));
            let _ = std::fs::remove_file(p);
        }

        let reopened = crate::DaemonStore::open(nexus_db).await.unwrap();
        let compat = reopened.compatibility_store();
        let repo = ConversationSteps::new(&compat);
        let fourth = repo
            .allocate_step(NewConversationStep {
                session_id: "s_durable".into(),
                helper_id: None,
                turn_id: Some("turn_4".into()),
                parent_turn_id: None,
                step_id: None,
                dedup_key: Some("provider:message:m_4".into()),
                kind: "message".into(),
                source: "bus".into(),
                occurred_at_ms: Some(1004),
                payload: None,
            })
            .await
            .unwrap();
        assert_eq!(
            fourth.step.step_number,
            LIVE_STEP_NUMBER_BASE + 3,
            "rebuilding transport.db must never reset step numbers in nexus.db"
        );
        let all = repo.list_steps("s_durable", None, 0, 10).await.unwrap();
        assert_eq!(
            all.iter().map(|s| s.step_number).collect::<Vec<_>>(),
            vec![
                LIVE_STEP_NUMBER_BASE,
                LIVE_STEP_NUMBER_BASE + 1,
                LIVE_STEP_NUMBER_BASE + 2,
                LIVE_STEP_NUMBER_BASE + 3,
            ]
        );
    }
}
