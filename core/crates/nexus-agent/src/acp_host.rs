//! Trusted composition for daemon-owned ACP lifecycle hook recording (`T-341` / `T-65` seam)
//! and neutral launch-time account projection (`T-1310` Seam 2).
//! Native metadata and launch environment never enrol an adapter in daemon hook ports.

use async_trait::async_trait;
use nexus_contracts::{ContractError, SessionId};

use crate::adapter::engine::AcpHookContext;

/// Neutral per-agent launch account projection captured once before constructing an adapter.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CapturedAcpAccount {
    pub account_ref: Option<String>,
    pub expected_account: Option<String>,
    pub env_overrides: Vec<(String, String)>,
    pub env_unset: Vec<String>,
}

/// Captured once before constructing a native adapter, for the exact registered runtime.
#[derive(Debug, Clone)]
pub struct CapturedAcpHost {
    pub hooks: AcpHookContext,
    pub account: CapturedAcpAccount,
}

/// Installed only by the composition root. Implementations must resolve the immutable runtime
/// association and refuse absent/ambiguous identities before returning any host ports.
#[async_trait]
pub trait AcpHostFactory: Send + Sync {
    async fn capture(&self, runtime: &SessionId) -> Result<CapturedAcpHost, ContractError>;
}
