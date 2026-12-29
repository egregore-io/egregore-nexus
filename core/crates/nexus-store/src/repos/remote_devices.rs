//! Durable remote owner-device policy and per-device capability/resource grants.
//!
//! Authority lives in `nexus.db` (persistent identity store in split mode, shared store in
//! single-store mode) and is written exclusively by the daemon via local-operator IPC.

use libsql::params;
use serde::{Deserialize, Serialize};

use nexus_common::NexusError;

use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_text};
use crate::state::Store;

/// Typed resource and action grants stored in `remote_devices.resources_json`.
///
/// Strict deny-by-default rules: empty `agent_ids` / `thread_ids` NEVER mean "all";
/// explicit `deny_agent_ids` / `deny_thread_ids` ALWAYS win over allows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteDeviceResources {
    #[serde(default)]
    pub agent_ids: Vec<String>,
    #[serde(default)]
    pub thread_ids: Vec<String>,
    #[serde(default)]
    pub project_ids: Vec<String>,
    #[serde(default)]
    pub operate_actions: Vec<String>, // "stop", "resume", "launch"
    #[serde(default)]
    pub deny_agent_ids: Vec<String>,
    #[serde(default)]
    pub deny_thread_ids: Vec<String>,
}

/// Singleton global remote-access policy row (`remote_device_policy`, `id = 1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteDevicePolicyRow {
    pub enabled: bool,
    pub policy_revision: i64,
    pub updated_at: i64,
}

/// Durable paired remote-device state (`remote_devices`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteDeviceRow {
    pub device_id: String,
    pub label: String,
    pub status: String,
    pub key_epoch: i64,
    pub grant_revision: i64,
    pub scopes: Vec<String>,
    pub resources: RemoteDeviceResources,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operate_expires_at: Option<i64>,
    pub updated_at: i64,
}

impl Store {
    /// Upsert the singleton `remote_device_policy` row in a write transaction, rejecting stale
    /// (`policy_revision < current` or `< 1`) revisions.
    pub async fn sync_remote_device_policy(
        &self,
        enabled: bool,
        policy_revision: i64,
        updated_at: i64,
    ) -> Result<RemoteDevicePolicyRow, NexusError> {
        if policy_revision < 1 {
            return Err(NexusError::Invalid(
                "remote_device_policy.policy_revision must be >= 1".into(),
            ));
        }
        let tx = self
            .begin_identity_write_txn("sync_remote_device_policy")
            .await?;
        let result: Result<RemoteDevicePolicyRow, NexusError> = async {
            let mut rows = tx
                .query(
                    "SELECT policy_revision FROM remote_device_policy WHERE id = 1",
                    (),
                )
                .await?;
            if let Some(existing) = rows.next().await.map_err(store_err)? {
                let current_rev = existing.get::<i64>(0).map_err(store_err)?;
                if policy_revision < current_rev {
                    return Err(NexusError::Invalid(format!(
                        "stale remote device policy_revision {policy_revision} < current {current_rev}"
                    )));
                }
            }
            drop(rows);
            tx.execute(
                "INSERT INTO remote_device_policy (id, enabled, policy_revision, updated_at) \
                 VALUES (1, ?1, ?2, ?3) \
                 ON CONFLICT(id) DO UPDATE SET \
                   enabled = excluded.enabled, \
                   policy_revision = excluded.policy_revision, \
                   updated_at = excluded.updated_at",
                params![i64::from(enabled), policy_revision, updated_at],
            )
            .await?;
            Ok(RemoteDevicePolicyRow {
                enabled,
                policy_revision,
                updated_at,
            })
        }
        .await;
        match result {
            Ok(row) => {
                tx.commit().await?;
                Ok(row)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Read the singleton `remote_device_policy` row (defaults to disabled/rev 1 if absent).
    pub async fn get_remote_device_policy(&self) -> Result<RemoteDevicePolicyRow, NexusError> {
        let mut rows = self
            .identity_conn()
            .query(
                "SELECT enabled, policy_revision, updated_at FROM remote_device_policy WHERE id = 1",
                (),
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(RemoteDevicePolicyRow {
                enabled: false,
                policy_revision: 1,
                updated_at: 0,
            });
        };
        Ok(RemoteDevicePolicyRow {
            enabled: row.get::<i64>(0).map_err(store_err)? != 0,
            policy_revision: row.get::<i64>(1).map_err(store_err)?,
            updated_at: row.get::<i64>(2).map_err(store_err)?,
        })
    }

    /// Upsert one `remote_devices` row in a write transaction, rejecting stale `key_epoch` or
    /// `grant_revision` rollbacks.
    pub async fn sync_remote_device(&self, row: &RemoteDeviceRow) -> Result<(), NexusError> {
        let device_id = row.device_id.trim();
        if device_id.is_empty() {
            return Err(NexusError::Invalid("device_id must not be empty".into()));
        }
        if row.key_epoch < 1 || row.grant_revision < 1 {
            return Err(NexusError::Invalid(
                "remote device key_epoch and grant_revision must be >= 1".into(),
            ));
        }
        let scopes_json = serde_json::to_string(&row.scopes)
            .map_err(|e| NexusError::Invalid(format!("serialize device scopes: {e}")))?;
        let resources_json = serde_json::to_string(&row.resources)
            .map_err(|e| NexusError::Invalid(format!("serialize device resources: {e}")))?;

        let tx = self.begin_identity_write_txn("sync_remote_device").await?;
        let result: Result<(), NexusError> = async {
            let mut existing = tx
                .query(
                    "SELECT key_epoch, grant_revision FROM remote_devices WHERE device_id = ?1",
                    params![device_id],
                )
                .await?;
            if let Some(prev) = existing.next().await.map_err(store_err)? {
                let prev_epoch = prev.get::<i64>(0).map_err(store_err)?;
                let prev_grant_rev = prev.get::<i64>(1).map_err(store_err)?;
                if row.key_epoch < prev_epoch {
                    return Err(NexusError::Invalid(format!(
                        "stale device key_epoch {} < current {prev_epoch}",
                        row.key_epoch
                    )));
                }
                if row.key_epoch == prev_epoch && row.grant_revision < prev_grant_rev {
                    return Err(NexusError::Invalid(format!(
                        "stale device grant_revision {} < current {prev_grant_rev}",
                        row.grant_revision
                    )));
                }
            }
            drop(existing);
            tx.execute(
                "INSERT INTO remote_devices \
                 (device_id, label, status, key_epoch, grant_revision, scopes_json, resources_json, \
                  operate_expires_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) \
                 ON CONFLICT(device_id) DO UPDATE SET \
                   label = excluded.label, \
                   status = excluded.status, \
                   key_epoch = excluded.key_epoch, \
                   grant_revision = excluded.grant_revision, \
                   scopes_json = excluded.scopes_json, \
                   resources_json = excluded.resources_json, \
                   operate_expires_at = excluded.operate_expires_at, \
                   updated_at = excluded.updated_at",
                params![
                    device_id,
                    row.label.as_str(),
                    row.status.as_str(),
                    row.key_epoch,
                    row.grant_revision,
                    scopes_json,
                    resources_json,
                    row.operate_expires_at,
                    row.updated_at,
                ],
            )
            .await?;
            Ok(())
        }
        .await;
        match result {
            Ok(()) => tx.commit().await,
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Look up one `remote_devices` row by `device_id`.
    pub async fn get_remote_device(
        &self,
        device_id: &str,
    ) -> Result<Option<RemoteDeviceRow>, NexusError> {
        let mut rows = self
            .identity_conn()
            .query(
                "SELECT device_id, label, status, key_epoch, grant_revision, scopes_json, \
                 resources_json, operate_expires_at, updated_at \
                 FROM remote_devices WHERE device_id = ?1",
                params![device_id],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        let scopes_json = get_text(&row, 5)?;
        let resources_json = get_text(&row, 6)?;
        let scopes: Vec<String> = serde_json::from_str(&scopes_json)
            .map_err(|e| NexusError::Store(format!("corrupt remote_devices.scopes_json: {e}")))?;
        let resources: RemoteDeviceResources =
            serde_json::from_str(&resources_json).map_err(|e| {
                NexusError::Store(format!("corrupt remote_devices.resources_json: {e}"))
            })?;
        Ok(Some(RemoteDeviceRow {
            device_id: get_text(&row, 0)?,
            label: get_text(&row, 1)?,
            status: get_text(&row, 2)?,
            key_epoch: row.get::<i64>(3).map_err(store_err)?,
            grant_revision: row.get::<i64>(4).map_err(store_err)?,
            scopes,
            resources,
            operate_expires_at: get_opt_int(&row, 7)?,
            updated_at: row.get::<i64>(8).map_err(store_err)?,
        }))
    }
}
