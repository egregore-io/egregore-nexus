//! What plugins are still to be told, kept until each of them has it.

use libsql::params;
use nexus_common::NexusError;
use serde_json::Value;

use crate::error::store_err;
use crate::state::{Store, WriteTxn};

pub struct HookNotice {
    pub seq: i64,
    pub payload: Value,
}

pub struct HookNotices<'a> {
    store: &'a Store,
    hook: &'static str,
}

impl<'a> HookNotices<'a> {
    pub fn new(store: &'a Store, hook: &'static str) -> Self {
        Self { store, hook }
    }

    /// Note something for these listeners, together with whatever else the transaction accepts.
    pub async fn add(
        txn: &WriteTxn,
        hook: &'static str,
        payload: &Value,
        listeners: &[String],
    ) -> Result<(), NexusError> {
        if listeners.is_empty() {
            return Ok(());
        }
        let seq = txn
            .insert_id(
                "INSERT INTO hook_notices (hook, payload) VALUES (?1, ?2) RETURNING seq",
                params![hook, payload.to_string()],
            )
            .await?;
        // One statement keeps the audience atomic on ABORT. A savepoint rollback
        // could also undo unrelated stream writes on this shared connection.
        if let Err(error) = txn
            .execute(
                "INSERT INTO hook_notices_due (listener, seq)
                 SELECT value, ?1 FROM json_each(?2) WHERE true
                 ON CONFLICT(listener, seq) DO NOTHING",
                params![seq, serde_json::json!(listeners).to_string()],
            )
            .await
        {
            if let Err(cleanup) = txn
                .execute(
                    "DELETE FROM hook_notices WHERE seq = ?1
                     AND NOT EXISTS (SELECT 1 FROM hook_notices_due WHERE seq = ?1)",
                    params![seq],
                )
                .await
            {
                tracing::error!(%cleanup, seq, "could not clean up failed notice");
            }
            return Err(error);
        }
        Ok(())
    }

    /// The oldest notices the listener does not have yet, up to a number and a size, but at
    /// least one.
    pub async fn due(
        &self,
        listener: &str,
        max_notices: u32,
        max_bytes: usize,
    ) -> Result<Vec<HookNotice>, NexusError> {
        // One connection serves everyone, so a read has to wait for an open transaction.
        let _guard = self.store.write_lock().lock_owned().await;
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT n.seq, n.payload FROM hook_notices_due d
                 JOIN hook_notices n ON n.seq = d.seq
                 WHERE d.listener = ?1 AND n.hook = ?2 ORDER BY d.seq LIMIT ?3",
                params![listener, self.hook, max_notices],
            )
            .await
            .map_err(store_err)?;
        let mut notices = Vec::new();
        let mut bytes = 0;
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let raw: String = row.get(1).map_err(store_err)?;
            bytes += raw.len();
            if bytes > max_bytes && !notices.is_empty() {
                break;
            }
            notices.push(HookNotice {
                seq: row.get(0).map_err(store_err)?,
                payload: serde_json::from_str(&raw)
                    .map_err(|error| NexusError::Store(error.to_string()))?,
            });
        }
        Ok(notices)
    }

    /// The listener has everything it was due up to and including `seq`.
    pub async fn has_until(&self, listener: &str, seq: i64) -> Result<(), NexusError> {
        self.store
            .execute_parameterized_write(
                "hook_notice_taken",
                "DELETE FROM hook_notices_due WHERE listener = ?1 AND seq <= ?2
                 AND seq IN (SELECT seq FROM hook_notices WHERE hook = ?3)",
                params![listener, seq, self.hook],
            )
            .await
            .map(drop)
    }

    /// Forget what was kept for plugins that no longer listen.
    pub async fn keep_only(&self, listeners: &[String]) -> Result<(), NexusError> {
        self.store
            .execute_parameterized_write(
                "hook_notice_listeners",
                "DELETE FROM hook_notices_due WHERE listener NOT IN (SELECT value FROM json_each(?1))
                 AND seq IN (SELECT seq FROM hook_notices WHERE hook = ?2)",
                params![serde_json::json!(listeners).to_string(), self.hook],
            )
            .await
            .map(drop)
    }
}
