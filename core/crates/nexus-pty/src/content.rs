//! Opt-in structured input. Terminal echo and a successful control write are not native results.
use std::collections::BTreeSet;
use std::sync::Arc;

use nexus_contracts::acp::{AcpContentKind, AcpPromptContent};
use nexus_contracts::{AcpPortError, AcpPortResult};

use crate::TurnAcceptanceObserver;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptCompletionEvidence {
    /// Submission/acceptance only; no exact prompt result can be promised.
    AdmissionOnly,
    /// A backend can separately correlate the native result to the submitted prompt.
    ExactNativeResult,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptInterruptionCapability {
    Unsupported,
    /// Native control input exists, but its write does not prove turn cancellation.
    ControlWriteOnly,
    /// A captured exact native turn can be targeted; completion still needs native evidence.
    ExactTurn,
}

/// Explicit support of one captured backend, never inferred from schema or terminal liveness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessContentCapabilities {
    pub kinds: BTreeSet<AcpContentKind>,
    pub completion: PromptCompletionEvidence,
    pub interruption: PromptInterruptionCapability,
}

impl Default for HarnessContentCapabilities {
    fn default() -> Self {
        Self {
            kinds: BTreeSet::new(),
            completion: PromptCompletionEvidence::AdmissionOnly,
            interruption: PromptInterruptionCapability::Unsupported,
        }
    }
}

/// Implement only with an existing bound native backend. `submit` admits the complete ordered
/// prompt once, without converting unsupported blocks to text, fetching links, or spawning a
/// replacement. Implementations fence their captured owner at each native effect and serialize
/// input mutation only, not whole-turn completion. The observer is a native acceptance fact,
/// never a terminal echo. A successful return contains no fabricated ACP result or stop reason.
#[async_trait::async_trait]
pub trait HarnessContentBackend: Send + Sync {
    fn capabilities(&self) -> HarnessContentCapabilities;
    async fn submit(
        &self,
        content: &AcpPromptContent,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> AcpPortResult<()>;
}

/// Captures a backend and its profile together, enforcing whole-prompt preflight before effects.
/// No queue, task, resource resolver, or retry is owned here. This is not an ACP attachment and
/// does not advertise a backend's protocol methods or grant permission to interrupt another turn.
#[derive(Clone)]
pub struct HarnessContentInput {
    backend: Arc<dyn HarnessContentBackend>,
    capabilities: HarnessContentCapabilities,
}

impl HarnessContentInput {
    pub fn new(backend: Arc<dyn HarnessContentBackend>) -> Self {
        Self {
            capabilities: backend.capabilities(),
            backend,
        }
    }

    pub fn capabilities(&self) -> &HarnessContentCapabilities {
        &self.capabilities
    }

    pub async fn submit(
        &self,
        content: &AcpPromptContent,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> AcpPortResult<()> {
        if self.capabilities.kinds.is_empty()
            || !content
                .blocks()
                .all(|block| self.capabilities.kinds.contains(&block.kind()))
        {
            return Err(AcpPortError::Unsupported);
        }
        self.backend.submit(content, observer).await
    }
}
