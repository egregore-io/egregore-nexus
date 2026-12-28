//! Separate proxy registration in the existing daemon_state key; no table or migration.
//! Operator authorization and durable effect-claim ownership are enforced by the daemon caller.
use crate::repos::sessions::get_text;
use crate::repos::DaemonState;
use crate::state::{Store, WriteTxn};
use libsql::params;
use nexus_common::{validate_proxy_id_segment, NexusError, ProxyCapability};
use nexus_contracts::{PluginInterfaceVersion, ProxyProtocol};
use serde::{Deserialize, Serialize};
pub const PROXY_GRANTS_STATE_KEY: &str = "proxy_grants_state";
pub const MAX_PROXY_INSTALLATION_FILES: usize = 512;
const MAX_PROXY_GRANTS: usize = 64;
const MAX_REGISTRY_BYTES: usize = 4 * 1024 * 1024;

fn is_supported_proxy_plugin_id(plugin_id: &str) -> bool {
    matches!(plugin_id, "egregore.proxy" | "egregore.proxy.generic")
}
/// Lifecycle status of an operator-granted proxy manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProxyGrantStatus {
    Active {},
    Revoked { reason: String, revoked_at_ms: i64 },
}

/// Complete bounded installed package inventory pinned by the historical immutable operator grant shape.
/// Paths are canonicalized and verified at discovery/use; this is not a second plugin registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyInstallation {
    pub package_root: String,
    pub manifest_path: String,
    pub package_version: String,
    pub files: Vec<ProxyArtifactFile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyArtifactFile {
    pub path: String,
    pub sha256: String,
}

impl ProxyInstallation {
    fn validate(&self) -> Result<(), NexusError> {
        let invalid = || {
            NexusError::Invalid(
                "proxy installation metadata is invalid or exceeds its bound".into(),
            )
        };
        if self.package_root.len() > 4096
            || self.manifest_path.len() > 4096
            || !std::path::Path::new(&self.package_root).is_absolute()
            || !std::path::Path::new(&self.manifest_path).is_absolute()
            || self.package_version.is_empty()
            || self.package_version.len() > 128
            || self
                .package_version
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
            || self.files.is_empty()
            || self.files.len() > MAX_PROXY_INSTALLATION_FILES
        {
            return Err(invalid());
        }
        let mut names = std::collections::BTreeSet::new();
        for file in &self.files {
            if file.path.is_empty()
                || file.path.len() > 4096
                || !std::path::Path::new(&file.path)
                    .components()
                    .all(|part| matches!(part, std::path::Component::Normal(_)))
                || !names.insert(&file.path)
                || file.sha256.len() != 64
                || !file
                    .sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

/// Durable immutable grant record keyed by `(grant_id, manifest_digest)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyGrantRecord {
    pub grant_id: String,
    pub plugin_id: String,
    pub manifest_digest: String,
    pub interface_version: PluginInterfaceVersion,
    pub control_endpoint: String,
    pub model_listener: String,
    pub capabilities: Vec<ProxyCapability>,
    pub protocols: Vec<ProxyProtocol>,
    pub control_secret_path: String,
    /// Older grants have no verified installation identity and cannot become discovery-ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installation: Option<ProxyInstallation>,
    pub status: ProxyGrantStatus,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProxyGrantRegistry {
    #[serde(default)]
    revision: u64,
    grants: Vec<ProxyGrantRecord>,
}
/// Reads and transaction-bound registration for the existing operator-authorized command caller.
pub struct ProxyState<'a> {
    store: &'a Store,
}
impl<'a> ProxyState<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }
    pub async fn list_grants(&self) -> Result<Vec<ProxyGrantRecord>, NexusError> {
        let Some(raw) = DaemonState::new(self.store)
            .get_raw(PROXY_GRANTS_STATE_KEY)
            .await?
        else {
            return Ok(Vec::new());
        };
        Ok(decode_registry(&raw)?.grants)
    }

    /// Existing registry only; absent and historical closed {grants} records start at revision 0.
    pub async fn check_registration_in_txn(
        &self,
        tx: &WriteTxn,
        expected: u64,
    ) -> Result<(), NexusError> {
        let registry = self.registry_in_txn(tx).await?;
        if registry.revision != expected {
            return Err(NexusError::PreconditionFailed {
                message: "proxy registry revision changed".into(),
                current_revision: i64::try_from(registry.revision).ok(),
            });
        }
        if registry.revision >= 9_007_199_254_740_990 || registry.grants.len() >= MAX_PROXY_GRANTS {
            return Err(NexusError::Invalid("proxy registry exhausted".into()));
        }
        if registry.grants.iter().any(|grant| {
            grant.plugin_id == "egregore.proxy"
                && matches!(grant.status, ProxyGrantStatus::Active {})
        }) {
            return Err(NexusError::Conflict(
                "an active proxy registration already exists".into(),
            ));
        }
        Ok(())
    }

    async fn registry_in_txn(&self, tx: &WriteTxn) -> Result<ProxyGrantRegistry, NexusError> {
        let mut rows = tx
            .query(
                "SELECT value FROM daemon_state WHERE key=?1",
                params![PROXY_GRANTS_STATE_KEY],
            )
            .await?;
        match rows.next().await.map_err(crate::error::store_err)? {
            Some(row) => decode_registry(&get_text(&row, 0)?),
            None => Ok(ProxyGrantRegistry {
                revision: 0,
                grants: Vec::new(),
            }),
        }
    }

    /// Caller holds the identity transaction, verifies bytes and settles its exact command there.
    pub async fn register_in_txn(
        &self,
        tx: &WriteTxn,
        expected: u64,
        grant: ProxyGrantRecord,
    ) -> Result<u64, NexusError> {
        self.check_registration_in_txn(tx, expected).await?;
        let mut registry = self.registry_in_txn(tx).await?;
        if !is_supported_proxy_plugin_id(&grant.plugin_id)
            || grant.installation.is_none()
            || !matches!(grant.status, ProxyGrantStatus::Active {})
            || registry
                .grants
                .iter()
                .any(|old| old.grant_id == grant.grant_id)
        {
            return Err(NexusError::Conflict(
                "proxy grant identity cannot be replaced".into(),
            ));
        }
        registry.revision += 1;
        registry.grants.push(grant);
        let encoded = serde_json::to_string(&registry)
            .map_err(|_| NexusError::Invalid("invalid proxy registration".into()))?;
        decode_registry(&encoded)?;
        tx.execute("INSERT INTO daemon_state(key,value,updated_at) VALUES(?1,?2,?3) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at", params![PROXY_GRANTS_STATE_KEY, encoded, nexus_common::now()]).await?;
        Ok(registry.revision)
    }

    /// Daemon-managed auto-provisioning helper: register a fresh active grant when no active
    /// `egregore.proxy` grant exists, or replace a previously daemon-managed active grant (matching
    /// `replace_grant_id`) while retaining the revoked audit entry.
    pub async fn upsert_managed_grant_in_txn(
        &self,
        tx: &WriteTxn,
        replace_grant_id: Option<&str>,
        grant: ProxyGrantRecord,
    ) -> Result<u64, NexusError> {
        let mut registry = self.registry_in_txn(tx).await?;
        if registry.revision >= 9_007_199_254_740_990 {
            return Err(NexusError::Invalid("proxy registry exhausted".into()));
        }
        if !is_supported_proxy_plugin_id(&grant.plugin_id)
            || grant.installation.is_none()
            || !matches!(grant.status, ProxyGrantStatus::Active {})
            || registry
                .grants
                .iter()
                .any(|old| old.grant_id == grant.grant_id)
        {
            return Err(NexusError::Conflict(
                "proxy grant identity cannot be replaced".into(),
            ));
        }
        let now_ms = nexus_common::now();
        for existing in &mut registry.grants {
            if existing.plugin_id == grant.plugin_id
                && matches!(existing.status, ProxyGrantStatus::Active {})
            {
                if replace_grant_id == Some(existing.grant_id.as_str()) {
                    existing.status = ProxyGrantStatus::Revoked {
                        reason: "managed_proxy_refresh".into(),
                        revoked_at_ms: now_ms,
                    };
                    existing.updated_at_ms = now_ms;
                } else {
                    return Err(NexusError::Conflict(
                        "an active proxy registration already exists".into(),
                    ));
                }
            }
        }
        // Keep bounded registry size by pruning oldest revoked managed grants if near capacity.
        while registry.grants.len() >= MAX_PROXY_GRANTS {
            if let Some(pos) = registry.grants.iter().position(|g| {
                matches!(
                    &g.status,
                    ProxyGrantStatus::Revoked { reason, .. } if reason == "managed_proxy_refresh"
                )
            }) {
                registry.grants.remove(pos);
            } else {
                return Err(NexusError::Invalid("proxy registry exhausted".into()));
            }
        }
        registry.revision += 1;
        registry.grants.push(grant);
        let encoded = serde_json::to_string(&registry)
            .map_err(|_| NexusError::Invalid("invalid proxy registration".into()))?;
        decode_registry(&encoded)?;
        tx.execute("INSERT INTO daemon_state(key,value,updated_at) VALUES(?1,?2,?3) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at", params![PROXY_GRANTS_STATE_KEY, encoded, now_ms]).await?;
        Ok(registry.revision)
    }

    /// Daemon-managed in-place upgrade helper (T-1751): refresh the staged file inventory on an
    /// active managed `egregore.proxy` grant while preserving `grant_id`, `manifest_digest`,
    /// `control_secret_path`, listener ports, and `control.sqlite3` route state.
    pub async fn refresh_managed_grant_installation_in_txn(
        &self,
        tx: &WriteTxn,
        grant_id: &str,
        installation: ProxyInstallation,
    ) -> Result<u64, NexusError> {
        let mut registry = self.registry_in_txn(tx).await?;
        if registry.revision >= 9_007_199_254_740_990 {
            return Err(NexusError::Invalid("proxy registry exhausted".into()));
        }
        let now_ms = nexus_common::now();
        let target = registry
            .grants
            .iter_mut()
            .find(|g| {
                is_supported_proxy_plugin_id(&g.plugin_id)
                    && g.grant_id == grant_id
                    && matches!(g.status, ProxyGrantStatus::Active {})
            })
            .ok_or_else(|| NexusError::Conflict("active managed proxy grant not found".into()))?;
        target.installation = Some(installation);
        target.updated_at_ms = now_ms;
        registry.revision += 1;
        let encoded = serde_json::to_string(&registry)
            .map_err(|_| NexusError::Invalid("invalid proxy registration".into()))?;
        decode_registry(&encoded)?;
        tx.execute("INSERT INTO daemon_state(key,value,updated_at) VALUES(?1,?2,?3) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at", params![PROXY_GRANTS_STATE_KEY, encoded, now_ms]).await?;
        Ok(registry.revision)
    }
}

fn decode_registry(raw: &str) -> Result<ProxyGrantRegistry, NexusError> {
    let invalid =
        || NexusError::Invalid("proxy registration is not a closed bounded record".into());
    if raw.len() > MAX_REGISTRY_BYTES {
        return Err(invalid());
    }
    let registry: ProxyGrantRegistry = serde_json::from_str(&raw).map_err(|_| invalid())?;
    if registry.revision >= 9_007_199_254_740_991 || registry.grants.len() > MAX_PROXY_GRANTS {
        return Err(invalid());
    }
    let mut ids = std::collections::BTreeSet::new();
    for grant in &registry.grants {
        validate_proxy_id_segment(&grant.grant_id, "grant id")?;
        if !ids.insert(&grant.grant_id)
            || grant.plugin_id.is_empty()
            || grant.plugin_id.len() > 256
            || grant.manifest_digest.len() != 64
            || !grant
                .manifest_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || grant.control_endpoint.len() > 4096
            || grant.model_listener.len() > 4096
            || grant.control_secret_path.len() > 4096
            || grant.capabilities.is_empty()
            || grant.capabilities.len() > 2
            || grant.protocols.is_empty()
            || grant.protocols.len() > 8
            || grant
                .capabilities
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != grant.capabilities.len()
            || grant
                .protocols
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != grant.protocols.len()
        {
            return Err(invalid());
        }
        if let Some(installation) = &grant.installation {
            installation.validate()?;
        }
        if let ProxyGrantStatus::Revoked { reason, .. } = &grant.status {
            if reason.len() > 4096 {
                return Err(invalid());
            }
        }
    }
    Ok(registry)
}
