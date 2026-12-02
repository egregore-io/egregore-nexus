//! Trusted composition for daemon-owned ACP client requests. Native metadata and launch
//! environment never enrol an adapter in the operator's permission authority.

use std::path::PathBuf;

use async_trait::async_trait;
use nexus_contracts::{ContractError, SessionId};

use crate::adapter::engine::AcpHookContext;

/// Captured once before constructing a native adapter, for the exact registered runtime.
#[derive(Debug, Clone)]
pub struct CapturedAcpHost {
    pub hooks: AcpHookContext,
    /// Private daemon-owned bootstrap root, separate from the user's requested workspace.
    pub workspace_bootstrap: PathBuf,
}

/// Installed only by the composition root. Implementations must resolve the immutable runtime
/// association and refuse absent/ambiguous identities before returning any operator ports.
#[async_trait]
pub trait AcpHostFactory: Send + Sync {
    async fn capture(&self, runtime: &SessionId) -> Result<CapturedAcpHost, ContractError>;
}
