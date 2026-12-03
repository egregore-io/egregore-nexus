//! Nexus-owned local processing ports. No SDK subscriptions or PACT dependency.

use async_trait::async_trait;

use crate::processing::{
    PreparedProcessing, ProcessingFailure, ProcessingFinishRequest, ProcessingFinishResponse,
    ProcessingRequest,
};

#[async_trait]
pub trait AgentProcessingPort: Send + Sync {
    /// Prepare content only. Never wait for the subsequent Core/destination write here.
    async fn prepare(
        &self,
        request: ProcessingRequest,
    ) -> Result<PreparedProcessing, ProcessingFailure>;
    /// Called by Core after its actual disposition. Required destination receipts are separate.
    async fn finish(
        &self,
        request: ProcessingFinishRequest,
    ) -> Result<ProcessingFinishResponse, ProcessingFailure>;
}
