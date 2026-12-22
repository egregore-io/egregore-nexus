//! T-1917 Slice 4: append-only signed session mint checkpoints (`session_mint_checkpoints`)
//! and cold mint archive (`session_mints_archive`).
//!
//! Security invariants:
//! - Checkpoints form a strictly append-only hash chain per `agent_id` (`UNIQUE(agent_id, seq_no)`).
//! - Archival moves strictly retired, non-head prefix mints from `session_mints` into
//!   `session_mints_archive` inside one atomic `begin_identity_write_txn` alongside the signed
//!   checkpoint row.
//! - Offline ancestry verification NEVER requires `session_mints_archive`: once an inclusion proof
//!   is generated, `session_mints_archive` can be moved cold or dropped entirely without breaking
//!   verification.
//! - `session_mints_archive.session_id` is `UNIQUE`, preserving the "one ID, one session" invariant
//!   even after a mint leaves the hot `session_mints` table.

use libsql::params;
use serde::{Deserialize, Serialize};

use nexus_common::NexusError;

use crate::error::store_err;
use crate::repos::session_mints::{MintContinuityKind, MintReason, SessionMintRow};
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::state::Store;

fn get_i64(row: &libsql::Row, idx: i32) -> Result<i64, NexusError> {
    row.get::<i64>(idx).map_err(store_err)
}

/// SQL DDL shared by `Store::migrate()` and `DaemonStore::open()`.
pub const SESSION_MINT_CHECKPOINT_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS session_mint_checkpoints (
  checkpoint_id           TEXT PRIMARY KEY,
  agent_id                TEXT NOT NULL,
  seq_no                  INTEGER NOT NULL,
  from_mint_id            TEXT NOT NULL,
  from_mint_hash          TEXT NOT NULL,
  to_mint_id              TEXT NOT NULL,
  to_mint_hash            TEXT NOT NULL,
  prev_range_to_mint_hash TEXT,
  mint_count              INTEGER NOT NULL,
  merkle_root             TEXT NOT NULL,
  prev_checkpoint_hash    TEXT,
  created_at_ms           INTEGER NOT NULL,
  checkpoint_hash         TEXT NOT NULL UNIQUE,
  identity_pubkey         TEXT NOT NULL,
  identity_sig            TEXT NOT NULL,
  UNIQUE(agent_id, seq_no)
);
CREATE INDEX IF NOT EXISTS idx_session_mint_checkpoints_agent_seq
  ON session_mint_checkpoints(agent_id, seq_no ASC);

CREATE TABLE IF NOT EXISTS session_mints_archive (
  mint_id                TEXT PRIMARY KEY,
  session_id             TEXT NOT NULL UNIQUE,
  agent_id               TEXT NOT NULL,
  harness                TEXT NOT NULL,
  reason                 TEXT NOT NULL,
  continuity_kind        TEXT NOT NULL DEFAULT 'none',
  continuity_point       TEXT,
  prev_mint_hash         TEXT,
  forked_from_agent_id   TEXT,
  forked_from_session_id TEXT,
  forked_at_point        TEXT,
  ticket_sha256          TEXT,
  minted_at_ms           INTEGER NOT NULL,
  mint_hash              TEXT NOT NULL UNIQUE,
  identity_pubkey        TEXT NOT NULL,
  identity_sig           TEXT NOT NULL,
  retired_at_ms          INTEGER,
  retired_reason         TEXT,
  operator_override_pubkey TEXT,
  operator_override_sig    TEXT,
  operator_override_reason TEXT,
  checkpoint_id          TEXT NOT NULL,
  leaf_index             INTEGER NOT NULL,
  archived_at_ms         INTEGER NOT NULL,
  UNIQUE(checkpoint_id, leaf_index)
);
CREATE INDEX IF NOT EXISTS idx_session_mints_archive_agent_time
  ON session_mints_archive(agent_id, minted_at_ms ASC, mint_id ASC);
CREATE INDEX IF NOT EXISTS idx_session_mints_archive_checkpoint
  ON session_mints_archive(checkpoint_id, leaf_index ASC);
";

/// Append-only signed checkpoint summarizing a contiguous archived prefix of one identity's
/// session mint chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMintCheckpointRow {
    pub checkpoint_id: String,
    pub agent_id: String,
    pub seq_no: u64,
    pub from_mint_id: String,
    pub from_mint_hash: String,
    pub to_mint_id: String,
    pub to_mint_hash: String,
    /// `prev_mint_hash` of `from_mint` (`None` for `seq_no == 0`; previous checkpoint's
    /// `to_mint_hash` for `seq_no > 0`), cryptographically binding chain continuity across
    /// checkpoints even when `session_mints_archive` is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_range_to_mint_hash: Option<String>,
    pub mint_count: u64,
    pub merkle_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_checkpoint_hash: Option<String>,
    pub created_at_ms: i64,
    pub checkpoint_hash: String,
    pub identity_pubkey: String,
    pub identity_sig: String,
}

/// One archived mint row stored in `session_mints_archive` alongside its checkpoint placement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchivedSessionMintRow {
    pub mint: SessionMintRow,
    pub checkpoint_id: String,
    pub leaf_index: usize,
    pub archived_at_ms: i64,
}

const SELECT_CHECKPOINT_COLS: &str = "SELECT checkpoint_id, agent_id, seq_no, from_mint_id, \
    from_mint_hash, to_mint_id, to_mint_hash, prev_range_to_mint_hash, mint_count, merkle_root, \
    prev_checkpoint_hash, created_at_ms, checkpoint_hash, identity_pubkey, identity_sig \
    FROM session_mint_checkpoints";

const SELECT_ARCHIVED_MINT_COLS: &str = "SELECT mint_id, session_id, agent_id, harness, reason, \
    continuity_kind, continuity_point, prev_mint_hash, forked_from_agent_id, \
    forked_from_session_id, forked_at_point, ticket_sha256, minted_at_ms, mint_hash, \
    identity_pubkey, identity_sig, retired_at_ms, retired_reason, \
    operator_override_pubkey, operator_override_sig, operator_override_reason, \
    checkpoint_id, leaf_index, archived_at_ms FROM session_mints_archive";

const SELECT_HOT_MINT_COLS: &str = "SELECT mint_id, session_id, agent_id, harness, reason, \
    continuity_kind, continuity_point, prev_mint_hash, forked_from_agent_id, \
    forked_from_session_id, forked_at_point, ticket_sha256, minted_at_ms, mint_hash, \
    identity_pubkey, identity_sig, retired_at_ms, retired_reason, \
    operator_override_pubkey, operator_override_sig, operator_override_reason FROM session_mints";

fn row_to_checkpoint(row: &libsql::Row) -> Result<SessionMintCheckpointRow, NexusError> {
    let seq_raw = get_i64(row, 2)?;
    let count_raw = get_i64(row, 8)?;
    let seq_no = u64::try_from(seq_raw)
        .map_err(|_| NexusError::Store(format!("negative checkpoint seq_no {seq_raw}")))?;
    let mint_count = u64::try_from(count_raw)
        .map_err(|_| NexusError::Store(format!("negative checkpoint mint_count {count_raw}")))?;
    Ok(SessionMintCheckpointRow {
        checkpoint_id: get_text(row, 0)?,
        agent_id: get_text(row, 1)?,
        seq_no,
        from_mint_id: get_text(row, 3)?,
        from_mint_hash: get_text(row, 4)?,
        to_mint_id: get_text(row, 5)?,
        to_mint_hash: get_text(row, 6)?,
        prev_range_to_mint_hash: get_opt_text(row, 7)?,
        mint_count,
        merkle_root: get_text(row, 9)?,
        prev_checkpoint_hash: get_opt_text(row, 10)?,
        created_at_ms: get_i64(row, 11)?,
        checkpoint_hash: get_text(row, 12)?,
        identity_pubkey: get_text(row, 13)?,
        identity_sig: get_text(row, 14)?,
    })
}

fn row_to_hot_mint(row: &libsql::Row) -> Result<SessionMintRow, NexusError> {
    Ok(SessionMintRow {
        mint_id: get_text(row, 0)?,
        session_id: get_text(row, 1)?,
        agent_id: get_text(row, 2)?,
        harness: get_text(row, 3)?,
        reason: MintReason::parse(&get_text(row, 4)?)?,
        continuity_kind: MintContinuityKind::parse(&get_text(row, 5)?)?,
        continuity_point: get_opt_text(row, 6)?,
        prev_mint_hash: get_opt_text(row, 7)?,
        forked_from_agent_id: get_opt_text(row, 8)?,
        forked_from_session_id: get_opt_text(row, 9)?,
        forked_at_point: get_opt_text(row, 10)?,
        ticket_sha256: get_opt_text(row, 11)?,
        minted_at_ms: get_i64(row, 12)?,
        mint_hash: get_text(row, 13)?,
        identity_pubkey: get_text(row, 14)?,
        identity_sig: get_text(row, 15)?,
        retired_at_ms: get_opt_int(row, 16)?,
        retired_reason: get_opt_text(row, 17)?,
        operator_override_pubkey: get_opt_text(row, 18)?,
        operator_override_sig: get_opt_text(row, 19)?,
        operator_override_reason: get_opt_text(row, 20)?,
    })
}

fn row_to_archived_mint(row: &libsql::Row) -> Result<ArchivedSessionMintRow, NexusError> {
    let mint = row_to_hot_mint(row)?;
    let checkpoint_id = get_text(row, 21)?;
    let leaf_raw = get_i64(row, 22)?;
    let leaf_index = usize::try_from(leaf_raw)
        .map_err(|_| NexusError::Store(format!("negative archive leaf_index {leaf_raw}")))?;
    let archived_at_ms = get_i64(row, 23)?;
    Ok(ArchivedSessionMintRow {
        mint,
        checkpoint_id,
        leaf_index,
        archived_at_ms,
    })
}

/// Repository over `session_mint_checkpoints` and `session_mints_archive`.
pub struct SessionMintCheckpoints<'a> {
    store: &'a Store,
}

impl<'a> SessionMintCheckpoints<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn list_checkpoints(
        &self,
        agent_id: &str,
    ) -> Result<Vec<SessionMintCheckpointRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT_CHECKPOINT_COLS} WHERE agent_id = ?1 ORDER BY seq_no ASC"
                ),
                params![agent_id],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_checkpoint(&row)?);
        }
        Ok(out)
    }

    pub async fn latest_checkpoint(
        &self,
        agent_id: &str,
    ) -> Result<Option<SessionMintCheckpointRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT_CHECKPOINT_COLS} WHERE agent_id = ?1 ORDER BY seq_no DESC LIMIT 1"
                ),
                params![agent_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_checkpoint(&row)?)),
            None => Ok(None),
        }
    }

    pub async fn find_checkpoint(
        &self,
        checkpoint_id: &str,
    ) -> Result<Option<SessionMintCheckpointRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT_CHECKPOINT_COLS} WHERE checkpoint_id = ?1 LIMIT 1"),
                params![checkpoint_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_checkpoint(&row)?)),
            None => Ok(None),
        }
    }

    /// List hot mints in `session_mints` ordered oldest-first, supporting up to 10,000 rows for
    /// compaction and ancestry proof construction.
    pub async fn list_hot_mints_for_agent(
        &self,
        agent_id: &str,
        limit: usize,
    ) -> Result<Vec<SessionMintRow>, NexusError> {
        let cap = limit.clamp(1, 10_000) as i64;
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT_HOT_MINT_COLS} WHERE agent_id = ?1 \
                     ORDER BY minted_at_ms ASC, rowid ASC LIMIT ?2"
                ),
                params![agent_id, cap],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_hot_mint(&row)?);
        }
        Ok(out)
    }

    pub async fn find_archived_by_session_id(
        &self,
        session_id: &str,
    ) -> Result<Option<ArchivedSessionMintRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT_ARCHIVED_MINT_COLS} WHERE session_id = ?1 LIMIT 1"),
                params![session_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_archived_mint(&row)?)),
            None => Ok(None),
        }
    }

    pub async fn find_archived_by_mint_id(
        &self,
        mint_id: &str,
    ) -> Result<Option<ArchivedSessionMintRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT_ARCHIVED_MINT_COLS} WHERE mint_id = ?1 LIMIT 1"),
                params![mint_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_archived_mint(&row)?)),
            None => Ok(None),
        }
    }

    pub async fn find_archived_by_mint_hash(
        &self,
        mint_hash: &str,
    ) -> Result<Option<ArchivedSessionMintRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT_ARCHIVED_MINT_COLS} WHERE mint_hash = ?1 LIMIT 1"),
                params![mint_hash],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_archived_mint(&row)?)),
            None => Ok(None),
        }
    }

    /// Fetch ordered `(leaf_index, mint_hash)` entries for one checkpoint to build an O(log N)
    /// Merkle inclusion proof.
    pub async fn list_archived_leaf_hashes_for_checkpoint(
        &self,
        checkpoint_id: &str,
    ) -> Result<Vec<(usize, String)>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT leaf_index, mint_hash FROM session_mints_archive \
                 WHERE checkpoint_id = ?1 ORDER BY leaf_index ASC",
                params![checkpoint_id],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let idx_raw = get_i64(&row, 0)?;
            let idx = usize::try_from(idx_raw)
                .map_err(|_| NexusError::Store(format!("negative archive leaf_index {idx_raw}")))?;
            let hash = get_text(&row, 1)?;
            out.push((idx, hash));
        }
        Ok(out)
    }

    /// Atomically append one signed checkpoint, move `mints` into `session_mints_archive`, and
    /// delete those exact rows from `session_mints`.
    ///
    /// Re-verifies inside the write transaction that:
    /// - None of `mints` is the current `identity_heads.head_mint_id`.
    /// - `checkpoint.seq_no` is the exact next sequence number for `agent_id`.
    /// - Every candidate mint still exists in `session_mints` (concurrent compaction fails closed
    ///   with `Conflict`).
    pub async fn commit_checkpoint_and_archive(
        &self,
        checkpoint: &SessionMintCheckpointRow,
        mints: &[SessionMintRow],
        archived_at_ms: i64,
    ) -> Result<(), NexusError> {
        if mints.is_empty() {
            return Err(NexusError::Invalid(
                "cannot commit an empty session mint checkpoint".into(),
            ));
        }
        if mints.len() as u64 != checkpoint.mint_count {
            return Err(NexusError::Invalid(
                "checkpoint mint_count does not match archived slice length".into(),
            ));
        }

        let tx = self
            .store
            .begin_identity_write_txn("session_mint_checkpoints.commit")
            .await?;
        let res = async {
            // Re-check current head inside txn so active head is NEVER archived.
            let mut head_rows = tx
                .query(
                    "SELECT head_mint_id FROM identity_heads WHERE agent_id = ?1 LIMIT 1",
                    params![checkpoint.agent_id.clone()],
                )
                .await?;
            let head_mint_id = if let Some(row) = head_rows.next().await.map_err(store_err)? {
                Some(get_text(&row, 0)?)
            } else {
                None
            };
            drop(head_rows);

            if let Some(ref hid) = head_mint_id {
                if mints.iter().any(|m| &m.mint_id == hid) {
                    return Err(NexusError::Conflict(format!(
                        "refusing to archive current head mint '{hid}' for agent '{}'",
                        checkpoint.agent_id
                    )));
                }
            }

            // Verify append-only seq_no continuity inside txn.
            let mut latest_rows = tx
                .query(
                    "SELECT seq_no, checkpoint_hash FROM session_mint_checkpoints \
                     WHERE agent_id = ?1 ORDER BY seq_no DESC LIMIT 1",
                    params![checkpoint.agent_id.clone()],
                )
                .await?;
            let latest = if let Some(row) = latest_rows.next().await.map_err(store_err)? {
                let s = get_i64(&row, 0)?;
                let h = get_text(&row, 1)?;
                Some((
                    u64::try_from(s).map_err(|_| {
                        NexusError::Store(format!("negative checkpoint seq_no {s}"))
                    })?,
                    h,
                ))
            } else {
                None
            };
            drop(latest_rows);

            match latest {
                None => {
                    if checkpoint.seq_no != 0 || checkpoint.prev_checkpoint_hash.is_some() {
                        return Err(NexusError::Conflict(
                            "checkpoint seq_no/prev_checkpoint_hash mismatch against empty chain"
                                .into(),
                        ));
                    }
                }
                Some((prev_seq, prev_hash)) => {
                    if checkpoint.seq_no != prev_seq.saturating_add(1)
                        || checkpoint.prev_checkpoint_hash.as_deref() != Some(prev_hash.as_str())
                    {
                        return Err(NexusError::Conflict(format!(
                            "concurrent checkpoint detected for agent '{}' (expected seq_no {})",
                            checkpoint.agent_id,
                            prev_seq.saturating_add(1)
                        )));
                    }
                }
            }

            let seq_i64 = i64::try_from(checkpoint.seq_no)
                .map_err(|_| NexusError::Invalid("checkpoint seq_no overflow".into()))?;
            let count_i64 = i64::try_from(checkpoint.mint_count)
                .map_err(|_| NexusError::Invalid("checkpoint mint_count overflow".into()))?;

            tx.execute(
                "INSERT INTO session_mint_checkpoints ( \
                   checkpoint_id, agent_id, seq_no, from_mint_id, from_mint_hash, \
                   to_mint_id, to_mint_hash, prev_range_to_mint_hash, mint_count, \
                   merkle_root, prev_checkpoint_hash, created_at_ms, checkpoint_hash, \
                   identity_pubkey, identity_sig \
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                params![
                    checkpoint.checkpoint_id.clone(),
                    checkpoint.agent_id.clone(),
                    seq_i64,
                    checkpoint.from_mint_id.clone(),
                    checkpoint.from_mint_hash.clone(),
                    checkpoint.to_mint_id.clone(),
                    checkpoint.to_mint_hash.clone(),
                    checkpoint.prev_range_to_mint_hash.clone(),
                    count_i64,
                    checkpoint.merkle_root.clone(),
                    checkpoint.prev_checkpoint_hash.clone(),
                    checkpoint.created_at_ms,
                    checkpoint.checkpoint_hash.clone(),
                    checkpoint.identity_pubkey.clone(),
                    checkpoint.identity_sig.clone(),
                ],
            )
            .await?;

            for (leaf_idx, mint) in mints.iter().enumerate() {
                let leaf_i64 = i64::try_from(leaf_idx)
                    .map_err(|_| NexusError::Invalid("leaf_index overflow".into()))?;
                tx.execute(
                    "INSERT INTO session_mints_archive ( \
                       mint_id, session_id, agent_id, harness, reason, continuity_kind, \
                       continuity_point, prev_mint_hash, forked_from_agent_id, \
                       forked_from_session_id, forked_at_point, ticket_sha256, minted_at_ms, \
                       mint_hash, identity_pubkey, identity_sig, retired_at_ms, retired_reason, \
                       operator_override_pubkey, operator_override_sig, operator_override_reason, \
                       checkpoint_id, leaf_index, archived_at_ms \
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24)",
                    params![
                        mint.mint_id.clone(),
                        mint.session_id.clone(),
                        mint.agent_id.clone(),
                        mint.harness.clone(),
                        mint.reason.as_str().to_string(),
                        mint.continuity_kind.as_str().to_string(),
                        mint.continuity_point.clone(),
                        mint.prev_mint_hash.clone(),
                        mint.forked_from_agent_id.clone(),
                        mint.forked_from_session_id.clone(),
                        mint.forked_at_point.clone(),
                        mint.ticket_sha256.clone(),
                        mint.minted_at_ms,
                        mint.mint_hash.clone(),
                        mint.identity_pubkey.clone(),
                        mint.identity_sig.clone(),
                        mint.retired_at_ms,
                        mint.retired_reason.clone(),
                        mint.operator_override_pubkey.clone(),
                        mint.operator_override_sig.clone(),
                        mint.operator_override_reason.clone(),
                        checkpoint.checkpoint_id.clone(),
                        leaf_i64,
                        archived_at_ms,
                    ],
                )
                .await?;

                let deleted = tx
                    .execute(
                        "DELETE FROM session_mints WHERE mint_id = ?1 AND agent_id = ?2",
                        params![mint.mint_id.clone(), checkpoint.agent_id.clone()],
                    )
                    .await?;
                if deleted != 1 {
                    return Err(NexusError::Conflict(format!(
                        "concurrent modification while archiving mint '{}' (deleted={deleted})",
                        mint.mint_id
                    )));
                }
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                tx.rollback(&err).await?;
                Err(err)
            }
        }
    }
}
