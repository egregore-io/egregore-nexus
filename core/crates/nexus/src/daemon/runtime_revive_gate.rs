//! Canonical per-agent / per-session lifecycle gate for resurrection and teardown.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use nexus_contracts::{AgentId, SessionId};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

/// Canonical lifecycle serialization key (`Agent(AgentId)` for durable agents, `Session` fallback).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum LifecycleKey {
    Agent(AgentId),
    Session(SessionId),
}

impl LifecycleKey {
    pub(crate) fn for_runtime(agent_id: Option<&str>, session_id: &SessionId) -> Self {
        match agent_id.map(str::trim).filter(|id| !id.is_empty()) {
            Some(agent_id) => Self::Agent(AgentId(agent_id.to_string())),
            None => Self::Session(session_id.clone()),
        }
    }
}

/// Acquire-once proof that the caller holds the canonical [`LifecycleKey`] gate.
pub(crate) struct LifecycleLease {
    key: LifecycleKey,
    cancels: Arc<Mutex<HashMap<LifecycleKey, Arc<CancellationToken>>>>,
    revocations: Arc<Mutex<HashMap<LifecycleKey, u64>>>,
    _guard: OwnedMutexGuard<()>,
}

impl LifecycleLease {
    #[allow(dead_code)]
    pub(crate) fn key(&self) -> &LifecycleKey {
        &self.key
    }

    pub(crate) fn revocation_epoch(&self) -> u64 {
        self.revocations
            .lock()
            .unwrap()
            .get(&self.key)
            .copied()
            .unwrap_or(0)
    }

    #[allow(dead_code)]
    pub(crate) fn arm_attempt_cancel(&self) -> CancellationToken {
        let token = Arc::new(CancellationToken::new());
        if let Some(prev) = self
            .cancels
            .lock()
            .unwrap()
            .insert(self.key.clone(), token.clone())
        {
            prev.cancel();
        }
        (*token).clone()
    }

    pub(crate) fn cancel_active(&self) -> bool {
        {
            let mut revocations = self.revocations.lock().unwrap();
            let entry = revocations.entry(self.key.clone()).or_insert(0);
            *entry = entry.wrapping_add(1);
        }
        self.cancels
            .lock()
            .unwrap()
            .remove(&self.key)
            .is_some_and(|token| {
                token.cancel();
                true
            })
    }
}

#[derive(Clone, Default)]
pub(crate) struct RuntimeReviveGate {
    slots: Arc<Mutex<HashMap<LifecycleKey, Weak<AsyncMutex<()>>>>>,
    cancels: Arc<Mutex<HashMap<LifecycleKey, Arc<CancellationToken>>>>,
    revocations: Arc<Mutex<HashMap<LifecycleKey, u64>>>,
    spawn_slots: Arc<Mutex<HashMap<LifecycleKey, Weak<AsyncMutex<()>>>>>,
    recovery_slots: Arc<Mutex<HashMap<LifecycleKey, Weak<AsyncMutex<()>>>>>,
}

impl RuntimeReviveGate {
    fn slot_for(&self, key: &LifecycleKey) -> Arc<AsyncMutex<()>> {
        Self::slot_in(&self.slots, key)
    }

    fn slot_in(
        map: &Mutex<HashMap<LifecycleKey, Weak<AsyncMutex<()>>>>,
        key: &LifecycleKey,
    ) -> Arc<AsyncMutex<()>> {
        let mut slots = map.lock().unwrap();
        slots.retain(|_, slot| slot.strong_count() > 0);
        if let Some(slot) = slots.get(key).and_then(Weak::upgrade) {
            return slot;
        }
        let slot = Arc::new(AsyncMutex::new(()));
        slots.insert(key.clone(), Arc::downgrade(&slot));
        slot
    }

    /// Serialize resurrection from admission through unpublished open and fenced publication.
    /// This is separate from the lifecycle lease: operator stop/removal can still revoke an
    /// in-flight open. Waiters consume no global launch permit and create no observer claims.
    pub(crate) async fn acquire_spawn(
        &self,
        key: &LifecycleKey,
        cancel: &CancellationToken,
    ) -> Option<OwnedMutexGuard<()>> {
        let slot = Self::slot_in(&self.spawn_slots, key);
        tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            guard = slot.lock_owned() => Some(guard),
        }
    }

    /// Background sweeps/requeues coalesce while one recipient already owns recovery.
    /// Do not enqueue another waiter for every timer tick of a locked desktop.
    pub(crate) fn try_background_recovery(
        &self,
        agent_id: Option<&str>,
        session: &SessionId,
    ) -> Option<OwnedMutexGuard<()>> {
        Self::slot_in(
            &self.recovery_slots,
            &LifecycleKey::for_runtime(agent_id, session),
        )
        .try_lock_owned()
        .ok()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn background_recovery_count(&self) -> usize {
        self.recovery_slots
            .lock()
            .unwrap()
            .values()
            .filter(|slot| slot.strong_count() > 0)
            .count()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn spawn_slot_holders(&self, agent_id: Option<&str>, session: &SessionId) -> usize {
        let key = LifecycleKey::for_runtime(agent_id, session);
        self.spawn_slots
            .lock()
            .unwrap()
            .get(&key)
            .map_or(0, Weak::strong_count)
    }

    pub(crate) async fn acquire_key(&self, key: &LifecycleKey) -> LifecycleLease {
        LifecycleLease {
            key: key.clone(),
            cancels: self.cancels.clone(),
            revocations: self.revocations.clone(),
            _guard: self.slot_for(key).lock_owned().await,
        }
    }

    pub(crate) async fn acquire_for_runtime(
        &self,
        agent_id: Option<&str>,
        session_id: &SessionId,
    ) -> LifecycleLease {
        self.acquire_key(&LifecycleKey::for_runtime(agent_id, session_id))
            .await
    }

    /// Maintenance must not queue behind a provider launch or an operator lifecycle action.
    /// A successful try returns the same canonical lease as an ordinary lifecycle acquisition.
    pub(crate) fn try_acquire_for_runtime(
        &self,
        agent_id: Option<&str>,
        session_id: &SessionId,
    ) -> Option<LifecycleLease> {
        let key = LifecycleKey::for_runtime(agent_id, session_id);
        let guard = self.slot_for(&key).try_lock_owned().ok()?;
        Some(LifecycleLease {
            key,
            cancels: self.cancels.clone(),
            revocations: self.revocations.clone(),
            _guard: guard,
        })
    }

    pub(crate) async fn acquire_cancellable(
        &self,
        key: &LifecycleKey,
        cancel: &CancellationToken,
    ) -> Option<LifecycleLease> {
        let slot = self.slot_for(key);
        tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            guard = slot.lock_owned() => Some(LifecycleLease {
                key: key.clone(),
                cancels: self.cancels.clone(),
                revocations: self.revocations.clone(),
                _guard: guard,
            }),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/runtime_revive_gate.rs"]
mod tests;
