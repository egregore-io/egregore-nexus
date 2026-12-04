//! Trusted composition for daemon-owned ACP lifecycle hook recording (`T-341` / `T-65` seam).
//! Native metadata and launch environment never enrol an adapter in daemon hook ports.

use async_trait::async_trait;
use nexus_contracts::{ContractError, SessionId};

use crate::adapter::engine::AcpHookContext;

/// Captured once before constructing a native adapter, for the exact registered runtime.
#[derive(Debug, Clone)]
pub struct CapturedAcpHost {
    pub hooks: AcpHookContext,
}

/// Installed only by the composition root. Implementations must resolve the immutable runtime
/// association and refuse absent/ambiguous identities before returning any host ports.
#[async_trait]
pub trait AcpHostFactory: Send + Sync {
    async fn capture(&self, runtime: &SessionId) -> Result<CapturedAcpHost, ContractError>;
}
