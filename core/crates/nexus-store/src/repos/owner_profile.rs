//! Operator-private owner profile storage keyed to the durable human owner identity (`h_*`).
//!
//! Email and peer-visibility settings live here rather than in `agents.metadata_json` so local
//! agents cannot read the operator's email through `/api/v1/agents/{id}/metadata`.

use nexus_common::NexusError;

use crate::error::store_err;
use crate::state::Store;

pub const OWNER_PROFILE_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS owner_profile (
  owner_id               TEXT PRIMARY KEY,
  email                  TEXT,
  share_email_with_peers INTEGER NOT NULL DEFAULT 0,
  updated_at_ms          INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS owner_agent_id_backfill_state (
  singleton        INTEGER PRIMARY KEY CHECK (singleton = 1),
  backfilled_at_ms INTEGER NOT NULL
);
"#;

pub const MAX_OWNER_EMAIL_LEN: usize = 254;
pub const MAX_OWNER_DISPLAY_NAME_LEN: usize = 80;

/// Normalize and validate the human owner's display label.
pub fn normalize_owner_display_name(raw: &str) -> Result<String, NexusError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(NexusError::Invalid("owner name must not be empty".into()));
    }
    if trimmed.len() > MAX_OWNER_DISPLAY_NAME_LEN {
        return Err(NexusError::Invalid(format!(
            "owner name must be at most {MAX_OWNER_DISPLAY_NAME_LEN} bytes"
        )));
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err(NexusError::Invalid(
            "owner name must not contain control characters".into(),
        ));
    }
    Ok(trimmed.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerProfileRow {
    pub owner_id: String,
    pub email: Option<String>,
    pub share_email_with_peers: bool,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnerBackfillReport {
    pub backfilled: u64,
    pub cleared: u64,
}

/// Normalize and validate an optional operator email address.
pub fn normalize_owner_email(raw: Option<&str>) -> Result<Option<String>, NexusError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > MAX_OWNER_EMAIL_LEN {
        return Err(NexusError::Invalid(format!(
            "owner email must be at most {MAX_OWNER_EMAIL_LEN} bytes"
        )));
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(NexusError::Invalid(
            "owner email must not contain whitespace or control characters".into(),
        ));
    }
    let Some((local, domain)) = trimmed.split_once('@') else {
        return Err(NexusError::Invalid("owner email must contain '@'".into()));
    };
    if local.is_empty() || domain.is_empty() || domain.contains('@') || !domain.contains('.') {
        return Err(NexusError::Invalid("owner email is not valid".into()));
    }
    Ok(Some(trimmed.to_string()))
}

pub struct OwnerProfile<'a> {
    store: &'a Store,
}

impl<'a> OwnerProfile<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    pub async fn get(&self, owner_id: &str) -> Result<Option<OwnerProfileRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT owner_id, email, share_email_with_peers, updated_at_ms \
                 FROM owner_profile WHERE owner_id = ?1 LIMIT 1",
                libsql::params![owner_id],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(OwnerProfileRow {
            owner_id: row.get(0).map_err(store_err)?,
            email: row.get(1).map_err(store_err)?,
            share_email_with_peers: row.get::<i64>(2).map_err(store_err)? != 0,
            updated_at_ms: row.get(3).map_err(store_err)?,
        }))
    }

    pub async fn upsert(
        &self,
        owner_id: &str,
        email: Option<&str>,
        share_email_with_peers: bool,
        updated_at_ms: i64,
    ) -> Result<OwnerProfileRow, NexusError> {
        let owner_id = owner_id.trim();
        if owner_id.is_empty() {
            return Err(NexusError::Invalid("owner_id must not be empty".into()));
        }
        let normalized_email = normalize_owner_email(email)?;
        let share_flag = if share_email_with_peers { 1i64 } else { 0i64 };
        self.store
            .identity_conn()
            .execute(
                "INSERT INTO owner_profile (owner_id, email, share_email_with_peers, updated_at_ms) \
                 VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(owner_id) DO UPDATE SET \
                   email = excluded.email, \
                   share_email_with_peers = excluded.share_email_with_peers, \
                   updated_at_ms = excluded.updated_at_ms",
                libsql::params![
                    owner_id,
                    normalized_email.as_deref(),
                    share_flag,
                    updated_at_ms
                ],
            )
            .await
            .map_err(store_err)?;
        Ok(OwnerProfileRow {
            owner_id: owner_id.to_string(),
            email: normalized_email,
            share_email_with_peers,
            updated_at_ms,
        })
    }

    /// One-shot legacy cleanup for rows holding only `owner_name` with no `owner_agent_id`:
    /// - if `owner_name` matches this computer's durable human owner (`role = 'owner'`), assign
    ///   `owner_agent_id` to that owner's stable `h_*` id;
    /// - otherwise clear `owner_name` and `owner_project` (never fall back to matching by name).
    ///
    /// Runs at most once after a durable human owner exists (guarded by
    /// `owner_agent_id_backfill_state`).
    pub async fn backfill_legacy_agent_owner_ids(&self) -> Result<OwnerBackfillReport, NexusError> {
        let mut done_rows = self
            .store
            .identity_conn()
            .query(
                "SELECT 1 FROM owner_agent_id_backfill_state WHERE singleton = 1 LIMIT 1",
                (),
            )
            .await
            .map_err(store_err)?;
        let already_done = done_rows.next().await.map_err(store_err)?.is_some();
        drop(done_rows);
        if already_done {
            return Ok(OwnerBackfillReport {
                backfilled: 0,
                cleared: 0,
            });
        }

        let mut owner_rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id, name FROM agents \
                 WHERE agent_id LIKE 'h_%' AND role = 'owner' AND disabled_at IS NULL \
                 ORDER BY created_at ASC, agent_id ASC LIMIT 1",
                (),
            )
            .await
            .map_err(store_err)?;
        let Some(owner_row) = owner_rows.next().await.map_err(store_err)? else {
            return Ok(OwnerBackfillReport {
                backfilled: 0,
                cleared: 0,
            });
        };
        let owner_id: String = owner_row.get(0).map_err(store_err)?;
        let owner_name: Option<String> = owner_row.get(1).map_err(store_err)?;
        drop(owner_rows);

        let trimmed_owner_name = owner_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let backfilled = if let Some(name) = trimmed_owner_name {
            self.store
                .identity_conn()
                .execute(
                    "UPDATE agents \
                     SET owner_agent_id = ?1 \
                     WHERE owner_agent_id IS NULL \
                       AND owner_name IS NOT NULL \
                       AND owner_name = ?2",
                    libsql::params![owner_id.as_str(), name],
                )
                .await
                .map_err(store_err)?
        } else {
            0
        };

        let cleared = self
            .store
            .identity_conn()
            .execute(
                "UPDATE agents \
                 SET owner_name = NULL, owner_project = NULL \
                 WHERE owner_agent_id IS NULL \
                   AND owner_name IS NOT NULL",
                (),
            )
            .await
            .map_err(store_err)?;

        let stamped_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        self.store
            .identity_conn()
            .execute(
                "INSERT OR IGNORE INTO owner_agent_id_backfill_state (singleton, backfilled_at_ms) \
                 VALUES (1, ?1)",
                libsql::params![stamped_at_ms],
            )
            .await
            .map_err(store_err)?;

        Ok(OwnerBackfillReport {
            backfilled,
            cleared,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_owner_display_name_trims_and_rejects_blank_control_or_oversized() {
        assert_eq!(
            normalize_owner_display_name("  Alex Rivera  ").unwrap(),
            "Alex Rivera"
        );
        assert!(normalize_owner_display_name("   ").is_err());
        assert!(normalize_owner_display_name("bad\nname").is_err());
        assert!(normalize_owner_display_name(&"a".repeat(MAX_OWNER_DISPLAY_NAME_LEN + 1)).is_err());
    }

    #[test]
    fn normalize_owner_email_accepts_optional_valid_and_rejects_invalid() {
        assert_eq!(normalize_owner_email(None).unwrap(), None);
        assert_eq!(normalize_owner_email(Some("   ")).unwrap(), None);
        assert_eq!(
            normalize_owner_email(Some("  op@example.com  ")).unwrap(),
            Some("op@example.com".into())
        );
        assert!(normalize_owner_email(Some("not-an-email")).is_err());
        assert!(normalize_owner_email(Some("a b@example.com")).is_err());
        assert!(normalize_owner_email(Some("a@b@example.com")).is_err());
    }

    #[tokio::test]
    async fn owner_profile_round_trips_and_backfills_only_matching_owner_name() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();

        let repo = OwnerProfile::new(&store);
        let saved = repo
            .upsert("h_owner1", Some("owner@example.com"), false, 1000)
            .await
            .unwrap();
        assert_eq!(saved.owner_id, "h_owner1");
        assert_eq!(saved.email.as_deref(), Some("owner@example.com"));
        assert!(!saved.share_email_with_peers);

        let loaded = repo.get("h_owner1").await.unwrap().unwrap();
        assert_eq!(loaded, saved);

        // Seed durable human owner plus two legacy name-only rows.
        store
            .conn
            .execute(
                "INSERT INTO agents(agent_id, project, name, created_at, role, metadata_json) \
                 VALUES ('h_owner1', 'default', 'operator', 100, 'owner', '{}')",
                (),
            )
            .await
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO agents(agent_id, project, name, created_at, metadata_json, owner_name, owner_project) \
                 VALUES ('a_match', 'default', 'alpha', 101, '{}', 'operator', 'default')",
                (),
            )
            .await
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO agents(agent_id, project, name, created_at, metadata_json, owner_name, owner_project) \
                 VALUES ('a_other', 'default', 'beta', 102, '{}', 'stale-label', 'default')",
                (),
            )
            .await
            .unwrap();

        let report = repo.backfill_legacy_agent_owner_ids().await.unwrap();
        assert_eq!(report.backfilled, 1);
        assert_eq!(report.cleared, 1);

        let mut match_rows = store
            .conn
            .query(
                "SELECT owner_agent_id, owner_name FROM agents WHERE agent_id = 'a_match'",
                (),
            )
            .await
            .unwrap();
        let m = match_rows.next().await.unwrap().unwrap();
        assert_eq!(
            m.get::<Option<String>>(0).unwrap().as_deref(),
            Some("h_owner1")
        );
        assert_eq!(
            m.get::<Option<String>>(1).unwrap().as_deref(),
            Some("operator")
        );

        let mut other_rows = store
            .conn
            .query(
                "SELECT owner_agent_id, owner_name, owner_project FROM agents WHERE agent_id = 'a_other'",
                (),
            )
            .await
            .unwrap();
        let o = other_rows.next().await.unwrap().unwrap();
        assert_eq!(o.get::<Option<String>>(0).unwrap(), None);
        assert_eq!(o.get::<Option<String>>(1).unwrap(), None);
        assert_eq!(o.get::<Option<String>>(2).unwrap(), None);

        // One-shot guard: a subsequent run must NOT mutate newly inserted rows.
        store
            .conn
            .execute(
                "INSERT INTO agents(agent_id, project, name, created_at, metadata_json, owner_name, owner_project) \
                 VALUES ('a_later', 'default', 'gamma', 103, '{}', 'operator', 'default')",
                (),
            )
            .await
            .unwrap();
        let second = repo.backfill_legacy_agent_owner_ids().await.unwrap();
        assert_eq!(
            second,
            OwnerBackfillReport {
                backfilled: 0,
                cleared: 0
            }
        );
        let mut later_rows = store
            .conn
            .query(
                "SELECT owner_agent_id, owner_name FROM agents WHERE agent_id = 'a_later'",
                (),
            )
            .await
            .unwrap();
        let later = later_rows.next().await.unwrap().unwrap();
        assert_eq!(later.get::<Option<String>>(0).unwrap(), None);
        assert_eq!(
            later.get::<Option<String>>(1).unwrap().as_deref(),
            Some("operator")
        );
    }

    #[tokio::test]
    async fn owner_profile_persists_across_split_daemon_store_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "nexus-owner-profile-split-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("nexus.db");
        let db_str = db_path.to_str().unwrap();

        {
            let daemon = crate::DaemonStore::open(db_str).await.unwrap();
            let compat = daemon.compatibility_store();
            let repo = OwnerProfile::new(&compat);
            repo.upsert("h_split_owner", Some("split@example.com"), true, 1000)
                .await
                .unwrap();
        }
        {
            let reopened = crate::DaemonStore::open(db_str).await.unwrap();
            let compat = reopened.compatibility_store();
            let repo = OwnerProfile::new(&compat);
            let loaded = repo.get("h_split_owner").await.unwrap().unwrap();
            assert_eq!(loaded.email.as_deref(), Some("split@example.com"));
            assert!(loaded.share_email_with_peers);
            repo.upsert("h_split_owner", None, false, 2000)
                .await
                .unwrap();
        }
        {
            let reopened_again = crate::DaemonStore::open(db_str).await.unwrap();
            let compat = reopened_again.compatibility_store();
            let loaded = OwnerProfile::new(&compat)
                .get("h_split_owner")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(loaded.email, None);
            assert!(!loaded.share_email_with_peers);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
