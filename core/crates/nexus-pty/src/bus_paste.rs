//! Internal authority for recovery of one exact bus-owned native paste. Never inferred from text.

use nexus_contracts::{MessageId, SessionId};
use std::sync::Arc;

/// Ephemeral terminal evidence, never persisted in the recovery journal or used as a native
/// acceptance receipt. The daemon captures these fields from one locked screen model read.
pub struct PasteView {
    pub output_coherent: bool,
    pub full: String,
    pub non_dim: String,
    pub cols: u16,
    pub rows: u16,
    pub cursor_row: u16,
    pub cursor_col: u16,
}

/// One sample of the fully owned composer, with the first-Enter advisory veto.
pub struct OwnedBusPaste {
    pub fingerprint: String,
    pub initial_enter_ready: bool,
}

/// Metadata-only, record-before-key claim. No prompt or credential contents belong here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BusPasteAttempt {
    pub recipient: SessionId,
    pub message_ids: Vec<MessageId>,
    pub owner: String,
    pub human_sequence: u64,
    pub cols: u16,
    pub rows: u16,
    pub at_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BusPasteOutcome {
    NotNeeded,
    EnterSent,
    Accepted,
    Aborted,
    Uncertain,
}

/// The daemon supplies bounded durable claims and canonical failure notification. A failed or
/// duplicate claim refuses all recovery keys; it never certifies that an earlier key was absent.
#[async_trait::async_trait]
pub trait BusPasteRecovery: Send + Sync {
    async fn claim(&self, attempt: &BusPasteAttempt) -> Result<(), String>;
    async fn outcome(
        &self,
        attempt: &BusPasteAttempt,
        outcome: BusPasteOutcome,
    ) -> Result<(), String>;
    async fn flush_notices(&self) {}
}

/// Constructed from a drained typed NexusBatch, exclusively on the internal bus injection path.
/// The native wrapper binds the exact input registration receipt before delegating to its writer.
#[derive(Clone)]
pub struct BusTurnContext {
    pub recipient: SessionId,
    pub message_ids: Vec<MessageId>,
    pub recovery: Option<Arc<dyn BusPasteRecovery>>,
    receipt: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    native_owner: Option<String>,
}

impl BusTurnContext {
    pub fn new(
        recipient: SessionId,
        message_ids: Vec<MessageId>,
        recovery: Option<Arc<dyn BusPasteRecovery>>,
    ) -> Self {
        Self {
            recipient,
            message_ids,
            recovery,
            receipt: None,
            native_owner: None,
        }
    }

    pub fn with_receipt(
        &self,
        owner: String,
        receipt: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        Self {
            receipt: Some(receipt),
            native_owner: Some(owner),
            ..self.clone()
        }
    }

    pub fn owner_matches(&self, owner: &str) -> bool {
        self.native_owner.as_deref() == Some(owner)
    }

    pub fn was_accepted(&self) -> bool {
        self.receipt.as_ref().is_some_and(|receipt| receipt())
    }

    pub fn has_receipt_probe(&self) -> bool {
        self.receipt.is_some()
    }
}
