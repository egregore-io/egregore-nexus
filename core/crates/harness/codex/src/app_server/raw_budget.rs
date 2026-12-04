//! Retention, not an async queue. Every payload copy carries its own charge;
//! operation clones share one slot until the last pending/waiter/outcome retires.
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub(super) struct OperationLease {
    _permit: Arc<OwnedSemaphorePermit>,
    budget: Arc<Pool>,
}
#[derive(Clone)]
pub(super) struct RawBudget(Arc<Pool>);
struct Pool {
    operations: Arc<Semaphore>,
    frames: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    max_frame: usize,
}
pub(super) struct FrameCharge {
    _bytes: OwnedSemaphorePermit,
    _frame: OwnedSemaphorePermit,
}
pub(super) struct ChargedString {
    pub value: String,
    _bytes: OwnedSemaphorePermit,
}

/// Raw payloads deliberately do not implement Debug or Clone.
pub struct RawEvidence {
    pub(super) raw: String,
    _charge: FrameCharge,
    _operation: Option<OperationLease>,
}
impl RawEvidence {
    pub fn raw(&self) -> &str {
        &self.raw
    }
}
impl RawBudget {
    pub fn new(
        operations: usize,
        frames: usize,
        bytes: usize,
        max_frame: usize,
    ) -> Result<Self, ()> {
        if [operations, frames, bytes, max_frame]
            .iter()
            .any(|n| *n == 0 || *n > u32::MAX as usize || *n > Semaphore::MAX_PERMITS)
            || max_frame > bytes
        {
            return Err(());
        }
        Ok(Self(Arc::new(Pool {
            operations: Arc::new(Semaphore::new(operations)),
            frames: Arc::new(Semaphore::new(frames)),
            bytes: Arc::new(Semaphore::new(bytes)),
            max_frame,
        })))
    }
    pub fn max_frame(&self) -> usize {
        self.0.max_frame
    }
    pub fn operation(&self) -> Result<OperationLease, ()> {
        Ok(OperationLease {
            _permit: Arc::new(
                self.0
                    .operations
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| ())?,
            ),
            budget: self.0.clone(),
        })
    }
    pub fn owns(&self, operation: &OperationLease) -> bool {
        Arc::ptr_eq(&self.0, &operation.budget)
    }
    pub fn text(&self, text: &str) -> Result<ChargedString, ()> {
        let bytes = self
            .0
            .bytes
            .clone()
            .try_acquire_many_owned(text.len().try_into().map_err(|_| ())?)
            .map_err(|_| ())?;
        Ok(ChargedString {
            value: text.to_owned(),
            _bytes: bytes,
        })
    }
    pub fn charge(&self, len: usize) -> Result<FrameCharge, ()> {
        if len > self.0.max_frame {
            return Err(());
        }
        let frame = self.0.frames.clone().try_acquire_owned().map_err(|_| ())?;
        let bytes = self
            .0
            .bytes
            .clone()
            .try_acquire_many_owned(len.try_into().map_err(|_| ())?)
            .map_err(|_| ())?;
        Ok(FrameCharge {
            _bytes: bytes,
            _frame: frame,
        })
    }
    pub fn frame(&self, raw: &str, operation: Option<&OperationLease>) -> Result<RawEvidence, ()> {
        if operation.is_some_and(|op| !self.owns(op)) {
            return Err(());
        }
        let charge = self.charge(raw.len())?;
        Ok(RawEvidence {
            raw: raw.to_owned(),
            _charge: charge,
            _operation: operation.cloned(),
        })
    }
}
