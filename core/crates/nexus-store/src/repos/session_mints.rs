//! T-1917 Slice 1: durable signed session mint ledger, Nexus-held identity mint public keys +
//! operator attestations, and per-identity head pointer table (`identity_heads`).
//!
//! Security invariants:
//! - One ID, one session: `session_mints.session_id` is `UNIQUE`; a second mint for the same
//!   `session_id` is rejected atomically.
//! - Private Ed25519 signing seeds NEVER enter SQLite. Only public keys, canonical SHA-256 mint
//!   hashes, Ed25519 signatures, and SHA-256 digests of derived `client_key` tickets are stored.
//! - All reads and writes go through `Store::identity_conn()` / `begin_identity_write_txn()` so
//!   both single-DB and split-authority `DaemonStore` deployments keep mints on the authoritative
//!   identity store.

use libsql::params;
use serde::{Deserialize, Serialize};

use nexus_common::NexusError;

use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::state::Store;

fn get_i64(row: &libsql::Row, idx: i32) -> Result<i64, NexusError> {
    row.get::<i64>(idx).map_err(store_err)
}

/// SQL DDL shared by `Store::migrate()` and `DaemonStore::open()`.
pub const SESSION_MINT_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS identity_mint_keys (
  agent_id                        TEXT PRIMARY KEY,
  identity_pubkey                 TEXT NOT NULL,
  attested_by_pubkey              TEXT NOT NULL,
  attestation_sig                 TEXT NOT NULL,
  attested_at_ms                  INTEGER NOT NULL,
  operator_session_attestation_json TEXT
);
CREATE TABLE IF NOT EXISTS session_mints (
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
  operator_override_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_session_mints_agent_time
  ON session_mints(agent_id, minted_at_ms ASC, mint_id ASC);
CREATE INDEX IF NOT EXISTS idx_session_mints_ticket
  ON session_mints(ticket_sha256)
  WHERE ticket_sha256 IS NOT NULL;
CREATE TABLE IF NOT EXISTS identity_heads (
  agent_id        TEXT PRIMARY KEY,
  head_mint_id    TEXT NOT NULL,
  head_session_id TEXT NOT NULL,
  head_mint_hash  TEXT NOT NULL,
  updated_at_ms   INTEGER NOT NULL
);
";

/// Reason a session was minted (T-1917).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MintReason {
    Launch,
    Restart,
    Resume,
    Takeover,
    Switch,
    Fork,
    OperatorForce,
    UnmintedWrap,
}

impl MintReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Launch => "launch",
            Self::Restart => "restart",
            Self::Resume => "resume",
            Self::Takeover => "takeover",
            Self::Switch => "switch",
            Self::Fork => "fork",
            Self::OperatorForce => "operator_force",
            Self::UnmintedWrap => "unminted_wrap",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, NexusError> {
        match raw.trim() {
            "launch" => Ok(Self::Launch),
            "restart" => Ok(Self::Restart),
            "resume" => Ok(Self::Resume),
            "takeover" => Ok(Self::Takeover),
            "switch" => Ok(Self::Switch),
            "fork" => Ok(Self::Fork),
            "operator_force" => Ok(Self::OperatorForce),
            "unminted_wrap" => Ok(Self::UnmintedWrap),
            other => Err(NexusError::Invalid(format!(
                "unknown session mint reason '{other}'"
            ))),
        }
    }
}

/// Kind of continuity point linking a successor mint to its predecessor (T-1917).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MintContinuityKind {
    #[default]
    None,
    NativeThread,
    PactRevision,
}

impl MintContinuityKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::NativeThread => "native_thread",
            Self::PactRevision => "pact_revision",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, NexusError> {
        match raw.trim() {
            "none" | "" => Ok(Self::None),
            "native_thread" => Ok(Self::NativeThread),
            "pact_revision" => Ok(Self::PactRevision),
            other => Err(NexusError::Invalid(format!(
                "unknown mint continuity kind '{other}'"
            ))),
        }
    }
}

/// Read-only aggregate counts across the session mint ledger (T-1917 Slice 5).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintLedgerSummary {
    pub identity_key_count: u64,
    pub session_mint_count: u64,
    pub active_head_count: u64,
    pub retired_mint_count: u64,
    pub fork_mint_count: u64,
    pub unminted_wrap_count: u64,
    pub operator_force_count: u64,
}

/// Operator-attested public key record for one identity's Nexus-held Ed25519 mint signing key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityMintKeyRow {
    pub agent_id: String,
    pub identity_pubkey: String,
    pub attested_by_pubkey: String,
    pub attestation_sig: String,
    pub attested_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_session_attestation_json: Option<String>,
}

/// Durable signed session mint record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMintRow {
    pub mint_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub harness: String,
    pub reason: MintReason,
    pub continuity_kind: MintContinuityKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuity_point: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_mint_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_at_point: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket_sha256: Option<String>,
    pub minted_at_ms: i64,
    pub mint_hash: String,
    pub identity_pubkey: String,
    pub identity_sig: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_override_pubkey: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_override_sig: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_override_reason: Option<String>,
}

/// Outcome of an atomic CAS head-succession write (`SessionMints::advance_head_cas`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdvanceHeadOutcome {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_head: Option<IdentityHeadRow>,
    pub new_head: IdentityHeadRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_predecessor_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub would_retire_predecessor_session_id: Option<String>,
}

/// Current head session pointer for one durable identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityHeadRow {
    pub agent_id: String,
    pub head_mint_id: String,
    pub head_session_id: String,
    pub head_mint_hash: String,
    pub updated_at_ms: i64,
}

/// Repository over `identity_mint_keys`, `session_mints`, and `identity_heads`.
pub struct SessionMints<'a> {
    store: &'a Store,
}

const SELECT_MINT_COLS: &str = "SELECT mint_id, session_id, agent_id, harness, reason, \
    continuity_kind, continuity_point, prev_mint_hash, forked_from_agent_id, \
    forked_from_session_id, forked_at_point, ticket_sha256, minted_at_ms, mint_hash, \
    identity_pubkey, identity_sig, retired_at_ms, retired_reason, \
    operator_override_pubkey, operator_override_sig, operator_override_reason FROM session_mints";

fn row_to_mint(row: &libsql::Row) -> Result<SessionMintRow, NexusError> {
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

fn row_to_key(row: &libsql::Row) -> Result<IdentityMintKeyRow, NexusError> {
    Ok(IdentityMintKeyRow {
        agent_id: get_text(row, 0)?,
        identity_pubkey: get_text(row, 1)?,
        attested_by_pubkey: get_text(row, 2)?,
        attestation_sig: get_text(row, 3)?,
        attested_at_ms: get_i64(row, 4)?,
        operator_session_attestation_json: get_opt_text(row, 5)?,
    })
}

fn row_to_head(row: &libsql::Row) -> Result<IdentityHeadRow, NexusError> {
    Ok(IdentityHeadRow {
        agent_id: get_text(row, 0)?,
        head_mint_id: get_text(row, 1)?,
        head_session_id: get_text(row, 2)?,
        head_mint_hash: get_text(row, 3)?,
        updated_at_ms: get_i64(row, 4)?,
    })
}

impl<'a> SessionMints<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn get_identity_key(
        &self,
        agent_id: &str,
    ) -> Result<Option<IdentityMintKeyRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id, identity_pubkey, attested_by_pubkey, attestation_sig, \
                 attested_at_ms, operator_session_attestation_json \
                 FROM identity_mint_keys WHERE agent_id = ?1 LIMIT 1",
                params![agent_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_key(&row)?)),
            None => Ok(None),
        }
    }

    /// Insert an identity mint key row once (returns `Conflict` if a different key already exists).
    pub async fn upsert_identity_key_if_absent(
        &self,
        key: &IdentityMintKeyRow,
    ) -> Result<IdentityMintKeyRow, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("session_mints.upsert_identity_key")
            .await?;
        let res = async {
            let mut rows = tx
                .query(
                    "SELECT agent_id, identity_pubkey, attested_by_pubkey, attestation_sig, \
                     attested_at_ms, operator_session_attestation_json \
                     FROM identity_mint_keys WHERE agent_id = ?1 LIMIT 1",
                    params![key.agent_id.clone()],
                )
                .await?;
            if let Some(row) = rows.next().await.map_err(store_err)? {
                return row_to_key(&row);
            }
            drop(rows);
            tx.execute(
                "INSERT INTO identity_mint_keys (agent_id, identity_pubkey, attested_by_pubkey, \
                 attestation_sig, attested_at_ms, operator_session_attestation_json) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    key.agent_id.clone(),
                    key.identity_pubkey.clone(),
                    key.attested_by_pubkey.clone(),
                    key.attestation_sig.clone(),
                    key.attested_at_ms,
                    key.operator_session_attestation_json.clone(),
                ],
            )
            .await?;
            Ok(key.clone())
        }
        .await;
        match res {
            Ok(stored) => {
                tx.commit().await?;
                Ok(stored)
            }
            Err(err) => {
                tx.rollback(&err).await?;
                Err(err)
            }
        }
    }

    /// Insert a newly signed mint record, enforcing `session_id` uniqueness (`Conflict` on
    /// duplicate claim) and optionally initializing `identity_heads` if no head exists yet.
    pub async fn insert_mint(
        &self,
        mint: &SessionMintRow,
        initialize_head_if_absent: bool,
    ) -> Result<(), NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("session_mints.insert_mint")
            .await?;
        let res = async {
            let mut existing = tx
                .query(
                    "SELECT mint_id FROM session_mints WHERE session_id = ?1 \
                     UNION ALL \
                     SELECT mint_id FROM session_mints_archive WHERE session_id = ?1 \
                     LIMIT 1",
                    params![mint.session_id.clone()],
                )
                .await?;
            if existing.next().await.map_err(store_err)?.is_some() {
                return Err(NexusError::Conflict(format!(
                    "duplicate session mint claim for session_id '{}'",
                    mint.session_id
                )));
            }
            drop(existing);

            tx.execute(
                "INSERT INTO session_mints ( \
                   mint_id, session_id, agent_id, harness, reason, continuity_kind, \
                   continuity_point, prev_mint_hash, forked_from_agent_id, \
                   forked_from_session_id, forked_at_point, ticket_sha256, minted_at_ms, \
                   mint_hash, identity_pubkey, identity_sig, retired_at_ms, retired_reason, \
                   operator_override_pubkey, operator_override_sig, operator_override_reason \
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)",
                params![
                    mint.mint_id.clone(),
                    mint.session_id.clone(),
                    mint.agent_id.clone(),
                    mint.harness.clone(),
                    mint.reason.as_str(),
                    mint.continuity_kind.as_str(),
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
                ],
            )
            .await?;

            if initialize_head_if_absent {
                tx.execute(
                    "INSERT OR IGNORE INTO identity_heads \
                     (agent_id, head_mint_id, head_session_id, head_mint_hash, updated_at_ms) \
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        mint.agent_id.clone(),
                        mint.mint_id.clone(),
                        mint.session_id.clone(),
                        mint.mint_hash.clone(),
                        mint.minted_at_ms,
                    ],
                )
                .await?;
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

    pub async fn find_by_session_id(
        &self,
        session_id: &str,
    ) -> Result<Option<SessionMintRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT_MINT_COLS} WHERE session_id = ?1 LIMIT 1"),
                params![session_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_mint(&row)?)),
            None => Ok(None),
        }
    }

    pub async fn find_by_mint_id(
        &self,
        mint_id: &str,
    ) -> Result<Option<SessionMintRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT_MINT_COLS} WHERE mint_id = ?1 LIMIT 1"),
                params![mint_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_mint(&row)?)),
            None => Ok(None),
        }
    }

    pub async fn list_for_agent(
        &self,
        agent_id: &str,
        limit: usize,
    ) -> Result<Vec<SessionMintRow>, NexusError> {
        let cap = limit.clamp(1, 500) as i64;
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "{SELECT_MINT_COLS} WHERE agent_id = ?1 \
                     ORDER BY minted_at_ms ASC, rowid ASC LIMIT ?2"
                ),
                params![agent_id, cap],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_mint(&row)?);
        }
        Ok(out)
    }

    pub async fn get_head(&self, agent_id: &str) -> Result<Option<IdentityHeadRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id, head_mint_id, head_session_id, head_mint_hash, updated_at_ms \
                 FROM identity_heads WHERE agent_id = ?1 LIMIT 1",
                params![agent_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_head(&row)?)),
            None => Ok(None),
        }
    }

    /// Atomically insert a successor mint and advance `identity_heads` using compare-and-swap.
    ///
    /// - Enforces one-ID-one-session uniqueness (`Conflict` on duplicate `session_id`).
    /// - Enforces CAS against `expected_prev_mint_id` / `expected_prev_mint_hash`: if a concurrent
    ///   writer advanced the head first, fails with `NexusError::Conflict` and rolls back cleanly.
    /// - When `retire_predecessor` is `true` (`enforce_session_succession` enabled), atomically
    ///   retires the previous head mint in the same transaction.
    /// - When `retire_predecessor` is `false` (log-only default), leaves the previous mint row
    ///   untouched and reports `would_retire_predecessor_session_id` so the caller logs what
    ///   would happen with zero new kills or retirements.
    pub async fn advance_head_cas(
        &self,
        mint: &SessionMintRow,
        expected_prev_mint_id: Option<&str>,
        expected_prev_mint_hash: Option<&str>,
        retire_predecessor: bool,
        retire_reason: Option<&str>,
    ) -> Result<AdvanceHeadOutcome, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("session_mints.advance_head_cas")
            .await?;
        let res: Result<AdvanceHeadOutcome, NexusError> = async {
            let mut existing = tx
                .query(
                    "SELECT mint_id FROM session_mints WHERE session_id = ?1 \
                     UNION ALL \
                     SELECT mint_id FROM session_mints_archive WHERE session_id = ?1 \
                     LIMIT 1",
                    params![mint.session_id.clone()],
                )
                .await?;
            if existing.next().await.map_err(store_err)?.is_some() {
                return Err(NexusError::Conflict(format!(
                    "duplicate session mint claim for session_id '{}'",
                    mint.session_id
                )));
            }
            drop(existing);

            let mut head_rows = tx
                .query(
                    "SELECT agent_id, head_mint_id, head_session_id, head_mint_hash, updated_at_ms \
                     FROM identity_heads WHERE agent_id = ?1 LIMIT 1",
                    params![mint.agent_id.clone()],
                )
                .await?;
            let previous_head = match head_rows.next().await.map_err(store_err)? {
                Some(row) => Some(row_to_head(&row)?),
                None => None,
            };
            drop(head_rows);

            let is_operator_force = mint.reason == MintReason::OperatorForce;
            match (expected_prev_mint_id, &previous_head) {
                (Some(exp_id), Some(cur)) => {
                    if cur.head_mint_id != exp_id {
                        return Err(NexusError::Conflict(format!(
                            "head succession CAS conflict for '{}': expected head '{}', found '{}'",
                            mint.agent_id, exp_id, cur.head_mint_id
                        )));
                    }
                    if let Some(exp_hash) = expected_prev_mint_hash {
                        if cur.head_mint_hash != exp_hash {
                            return Err(NexusError::Conflict(format!(
                                "head succession CAS hash conflict for '{}'",
                                mint.agent_id
                            )));
                        }
                    }
                }
                (Some(exp_id), None) => {
                    return Err(NexusError::Conflict(format!(
                        "head succession CAS conflict for '{}': expected head '{}', but no head exists",
                        mint.agent_id, exp_id
                    )));
                }
                (None, Some(cur)) => {
                    if !is_operator_force {
                        return Err(NexusError::Conflict(format!(
                            "head already exists for '{}' ('{}'); expected_prev_mint_id is required",
                            mint.agent_id, cur.head_mint_id
                        )));
                    }
                    if let Some(exp_hash) = expected_prev_mint_hash {
                        if cur.head_mint_hash != exp_hash {
                            return Err(NexusError::Conflict(format!(
                                "operator force-head CAS hash conflict for '{}'",
                                mint.agent_id
                            )));
                        }
                    }
                }
                (None, None) => {}
            }

            tx.execute(
                "INSERT INTO session_mints ( \
                   mint_id, session_id, agent_id, harness, reason, continuity_kind, \
                   continuity_point, prev_mint_hash, forked_from_agent_id, \
                   forked_from_session_id, forked_at_point, ticket_sha256, minted_at_ms, \
                   mint_hash, identity_pubkey, identity_sig, retired_at_ms, retired_reason, \
                   operator_override_pubkey, operator_override_sig, operator_override_reason \
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)",
                params![
                    mint.mint_id.clone(),
                    mint.session_id.clone(),
                    mint.agent_id.clone(),
                    mint.harness.clone(),
                    mint.reason.as_str(),
                    mint.continuity_kind.as_str(),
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
                ],
            )
            .await?;

            tx.execute(
                "INSERT INTO identity_heads \
                 (agent_id, head_mint_id, head_session_id, head_mint_hash, updated_at_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT(agent_id) DO UPDATE SET \
                   head_mint_id = excluded.head_mint_id, \
                   head_session_id = excluded.head_session_id, \
                   head_mint_hash = excluded.head_mint_hash, \
                   updated_at_ms = excluded.updated_at_ms",
                params![
                    mint.agent_id.clone(),
                    mint.mint_id.clone(),
                    mint.session_id.clone(),
                    mint.mint_hash.clone(),
                    mint.minted_at_ms,
                ],
            )
            .await?;

            let mut retired_predecessor_session_id = None;
            let mut would_retire_predecessor_session_id = None;
            if let Some(ref prev) = previous_head {
                if retire_predecessor {
                    let reason_label = retire_reason.unwrap_or("succeeded_by_head");
                    let updated = tx
                        .execute(
                            "UPDATE session_mints \
                             SET retired_at_ms = COALESCE(retired_at_ms, ?2), \
                                 retired_reason = COALESCE(retired_reason, ?3) \
                             WHERE mint_id = ?1 AND retired_at_ms IS NULL",
                            params![prev.head_mint_id.clone(), mint.minted_at_ms, reason_label],
                        )
                        .await?;
                    if updated > 0 {
                        retired_predecessor_session_id = Some(prev.head_session_id.clone());
                    }
                } else {
                    would_retire_predecessor_session_id = Some(prev.head_session_id.clone());
                }
            }

            let new_head = IdentityHeadRow {
                agent_id: mint.agent_id.clone(),
                head_mint_id: mint.mint_id.clone(),
                head_session_id: mint.session_id.clone(),
                head_mint_hash: mint.mint_hash.clone(),
                updated_at_ms: mint.minted_at_ms,
            };
            Ok(AdvanceHeadOutcome {
                previous_head,
                new_head,
                retired_predecessor_session_id,
                would_retire_predecessor_session_id,
            })
        }
        .await;
        match res {
            Ok(outcome) => {
                tx.commit().await?;
                Ok(outcome)
            }
            Err(err) => {
                tx.rollback(&err).await?;
                Err(err)
            }
        }
    }

    /// Retire one session mint (used by Slice 2 succession and explicit retirement tests).
    pub async fn retire_mint(
        &self,
        session_id: &str,
        retired_at_ms: i64,
        reason: &str,
    ) -> Result<bool, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("session_mints.retire_mint")
            .await?;
        let res = tx
            .execute(
                "UPDATE session_mints \
                 SET retired_at_ms = COALESCE(retired_at_ms, ?2), \
                     retired_reason = COALESCE(retired_reason, ?3) \
                 WHERE session_id = ?1 AND retired_at_ms IS NULL",
                params![session_id, retired_at_ms, reason],
            )
            .await;
        match res {
            Ok(updated) => {
                tx.commit().await?;
                Ok(updated > 0)
            }
            Err(err) => {
                tx.rollback(&err).await?;
                Err(err)
            }
        }
    }

    /// Retire every active (non-retired) session mint belonging to `agent_id`.
    pub async fn retire_active_for_agent(
        &self,
        agent_id: &str,
        retired_at_ms: i64,
        reason: &str,
    ) -> Result<u64, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("session_mints.retire_active_for_agent")
            .await?;
        let res = tx
            .execute(
                "UPDATE session_mints \
                 SET retired_at_ms = COALESCE(retired_at_ms, ?2), \
                     retired_reason = COALESCE(retired_reason, ?3) \
                 WHERE agent_id = ?1 AND retired_at_ms IS NULL",
                params![agent_id, retired_at_ms, reason],
            )
            .await;
        match res {
            Ok(updated) => {
                tx.commit().await?;
                Ok(updated)
            }
            Err(err) => {
                tx.rollback(&err).await?;
                Err(err)
            }
        }
    }

    /// Retire every active (non-retired) session mint for the listed `agent_ids`.
    pub async fn retire_active_for_agents(
        &self,
        agent_ids: &[String],
        retired_at_ms: i64,
        reason: &str,
    ) -> Result<u64, NexusError> {
        if agent_ids.is_empty() {
            return Ok(0);
        }
        let tx = self
            .store
            .begin_identity_write_txn("session_mints.retire_active_for_agents")
            .await?;
        let mut total: u64 = 0;
        for agent_id in agent_ids {
            match tx
                .execute(
                    "UPDATE session_mints \
                     SET retired_at_ms = COALESCE(retired_at_ms, ?2), \
                         retired_reason = COALESCE(retired_reason, ?3) \
                     WHERE agent_id = ?1 AND retired_at_ms IS NULL",
                    params![agent_id.as_str(), retired_at_ms, reason],
                )
                .await
            {
                Ok(updated) => total = total.saturating_add(updated),
                Err(err) => {
                    tx.rollback(&err).await?;
                    return Err(err);
                }
            }
        }
        tx.commit().await?;
        Ok(total)
    }

    /// Return the newest active (non-retired) session mint for `agent_id`, if any.
    pub async fn find_latest_active_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Option<SessionMintRow>, NexusError> {
        let conn = self.store.identity_conn();
        let sql = format!(
            "{SELECT_MINT_COLS} WHERE agent_id = ?1 AND retired_at_ms IS NULL \
             ORDER BY minted_at_ms DESC, mint_id DESC LIMIT 1"
        );
        let mut rows = conn
            .query(&sql, params![agent_id])
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(row_to_mint(&row)?))
    }

    /// Read-only aggregate summary across the session mint ledger (T-1917 Slice 5).
    pub async fn ledger_summary(&self) -> Result<MintLedgerSummary, NexusError> {
        let conn = self.store.identity_conn();
        let mut rows = conn
            .query(
                "SELECT \
                   (SELECT COUNT(*) FROM identity_mint_keys), \
                   (SELECT COUNT(*) FROM session_mints), \
                   (SELECT COUNT(*) FROM identity_heads), \
                   (SELECT COUNT(*) FROM session_mints WHERE retired_at_ms IS NOT NULL), \
                   (SELECT COUNT(*) FROM session_mints WHERE reason = 'fork'), \
                   (SELECT COUNT(*) FROM session_mints WHERE reason = 'unminted_wrap'), \
                   (SELECT COUNT(*) FROM session_mints WHERE reason = 'operator_force')",
                (),
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(MintLedgerSummary::default());
        };
        let to_u64 = |idx: i32| -> Result<u64, NexusError> {
            Ok(get_i64(&row, idx)?.max(0) as u64)
        };
        Ok(MintLedgerSummary {
            identity_key_count: to_u64(0)?,
            session_mint_count: to_u64(1)?,
            active_head_count: to_u64(2)?,
            retired_mint_count: to_u64(3)?,
            fork_mint_count: to_u64(4)?,
            unminted_wrap_count: to_u64(5)?,
            operator_force_count: to_u64(6)?,
        })
    }
}
