//! Optional live parent-agent observations, separate from replay and message-hook evaluation.
//!
//! One authenticated socket owns the live observer. A shared budget bounds preparing, queued,
//! and actively written observations across owner generations. Admission precedes volatile
//! append, but delivery is lossy on overload/disconnect. No ACK, replay, or retry exists.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_store::{
    repos::{AgentRuntimes, Sessions},
    Store,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

pub(crate) const PROTOCOL: &str = "nexus.agent-hook/v1";
const MAX_WIRE_BYTES: usize = 8 * 1024 * 1024;
const MAX_OBSERVATIONS: usize = 16;
const MAX_BUFFER_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentHookBinding {
    pub agent_id: String,
    pub runtime_id: String,
    pub session_id: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentHookDocument<T = Value> {
    pub kind: AgentUpdateKind,
    pub data: T,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentHookEvent<T = Value> {
    pub protocol: String,
    pub invocation_id: String,
    pub binding: AgentHookBinding,
    pub document: AgentHookDocument<T>,
}

#[derive(Clone)]
pub(crate) struct GatewayAgentHook {
    owner: Arc<Mutex<Option<Owner>>>,
    budget: Arc<Budget>,
}

impl Default for GatewayAgentHook {
    fn default() -> Self {
        Self {
            owner: Arc::new(Mutex::new(None)),
            budget: Arc::new(Budget {
                observations: Arc::new(Semaphore::new(MAX_OBSERVATIONS)),
                bytes: Arc::new(Semaphore::new(MAX_BUFFER_BYTES)),
            }),
        }
    }
}

struct Budget {
    observations: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

/// Leases survive dequeue, partial writes, and flush. Dropping the frame releases them once.
/// The byte bound covers requested encoded body buffers plus four-byte prefixes, not RSS.
pub(crate) struct AgentHookFrame {
    bytes: Vec<u8>,
    _observation: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

impl AgentHookFrame {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

struct Owner {
    id: Uuid,
    sender: mpsc::Sender<AgentHookFrame>,
}

pub(crate) struct AgentHookOwner {
    hook: GatewayAgentHook,
    id: Uuid,
}

impl Drop for AgentHookOwner {
    fn drop(&mut self) {
        let mut owner = self.hook.owner.lock().expect("agent hook owner poisoned");
        if owner.as_ref().is_some_and(|owner| owner.id == self.id) {
            *owner = None;
        }
    }
}

impl GatewayAgentHook {
    /// Refuse a second observer; never displace the existing authenticated socket.
    pub(crate) fn connect(&self) -> Option<(AgentHookOwner, mpsc::Receiver<AgentHookFrame>)> {
        let mut owner = self.owner.lock().expect("agent hook owner poisoned");
        if owner.is_some() {
            return None;
        }
        let (sender, receiver) = mpsc::channel(MAX_OBSERVATIONS);
        let id = Uuid::new_v4();
        *owner = Some(Owner { id, sender });
        Some((
            AgentHookOwner {
                hook: self.clone(),
                id,
            },
            receiver,
        ))
    }

    pub(crate) async fn observe(
        &self,
        store: &Store,
        session_id: &SessionId,
        kind: AgentUpdateKind,
        data: &Value,
    ) {
        // Capture this owner before any await. A disconnected/replaced owner cannot hand an
        // in-flight observation to its successor. No owner means no additional identity reads.
        let sender = self
            .owner
            .lock()
            .expect("agent hook owner poisoned")
            .as_ref()
            .map(|owner| owner.sender.clone());
        let Some(sender) = sender else { return };
        if let Err(reason) = observe(&sender, &self.budget, store, session_id, kind, data).await {
            tracing::warn!(target: "nexus::agent_hook", session = %session_id, reason,
                           "optional agent hook observation dropped; ordinary emission continues");
        }
    }
}

async fn observe(
    sender: &mpsc::Sender<AgentHookFrame>,
    budget: &Budget,
    store: &Store,
    session_id: &SessionId,
    kind: AgentUpdateKind,
    data: &Value,
) -> Result<(), &'static str> {
    // Never wait for transport capacity. This global lease also covers Store validation and
    // old-owner work still in progress after a successor connects.
    let observation = budget
        .observations
        .clone()
        .try_acquire_owned()
        .map_err(|_| "observation_budget_exhausted")?;
    let session = Sessions::new(store)
        .find_by_session_id(session_id)
        .await
        .map_err(|_| "session_lookup_failed")?
        .ok_or("session_missing")?;
    if !session.is_agent() {
        return Err("session_not_agent");
    }
    let agent_id = session.agent_id.ok_or("agent_binding_missing")?;
    // The store's compatibility session id is the runtime id. Verify the row, not a name,
    // cached selection, or a guessed active sibling runtime.
    let runtime = AgentRuntimes::new(store)
        .find_by_runtime_id(&session_id.0)
        .await
        .map_err(|_| "runtime_lookup_failed")?
        .ok_or("runtime_missing")?;
    if runtime.agent_id != agent_id || runtime.runtime_id != session_id.0 {
        return Err("runtime_binding_mismatch");
    }
    if [&agent_id, &runtime.runtime_id, &session_id.0]
        .iter()
        .any(|id| id.trim().is_empty() || id.len() > 4096 || id.chars().any(char::is_control))
    {
        return Err("invalid_binding");
    }
    let event = AgentHookEvent {
        protocol: PROTOCOL.into(),
        invocation_id: Uuid::new_v4().to_string(),
        binding: AgentHookBinding {
            agent_id,
            runtime_id: runtime.runtime_id,
            session_id: session_id.0.clone(),
        },
        document: AgentHookDocument { kind, data },
    };
    #[derive(Serialize)]
    struct Frame<T> {
        t: &'static str,
        event: AgentHookEvent<T>,
    }
    let frame = Frame {
        t: "agent.hook",
        event,
    };
    // Count the same borrowed, deterministic frame without allocating an encoded body.
    // The per-frame and aggregate byte limits both include the socket's four-byte prefix.
    let mut count = BoundedFrameCount(0);
    serde_json::to_writer(&mut count, &frame).map_err(|_| "frame_too_large_or_invalid")?;
    let bytes_lease = budget
        .bytes
        .clone()
        .try_acquire_many_owned((count.0 + 4) as u32)
        .map_err(|_| "byte_budget_exhausted")?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(count.0)
        .map_err(|_| "frame_allocation_failed")?;
    bytes.resize(count.0, 0);
    let mut output = bytes.as_mut_slice();
    serde_json::to_writer(&mut output, &frame).map_err(|_| "frame_encoding_failed")?;
    if !output.is_empty() {
        return Err("frame_size_changed");
    }
    // FIFO is successful enqueue order, not the order concurrent Store validations began.
    sender
        .try_send(AgentHookFrame {
            bytes,
            _observation: observation,
            _bytes: bytes_lease,
        })
        .map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => "queue_full",
            mpsc::error::TrySendError::Closed(_) => "disconnected",
        })
}

struct BoundedFrameCount(usize);

impl Write for BoundedFrameCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > (MAX_WIRE_BYTES - 4).saturating_sub(self.0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "agent hook frame too large",
            ));
        }
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
