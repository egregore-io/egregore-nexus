//! Completed local evidence, never reconstructed from rows left by a failed write.
use nexus_contracts::ContractError;

#[derive(Default)]
pub(super) struct PendingCertification(std::sync::atomic::AtomicBool);
impl PendingCertification {
    /// Dropping the evidence future does not publish. No task or cleanup is spawned.
    pub(super) async fn complete(
        &self,
        evidence: impl std::future::Future<Output = Result<(), ContractError>>,
        publish: impl FnOnce(&std::sync::atomic::AtomicBool) -> Result<(), ContractError>,
    ) -> Result<(), ContractError> {
        evidence.await?;
        publish(&self.0)
    }
    pub(super) fn available(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(super) fn revoke(&self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}
