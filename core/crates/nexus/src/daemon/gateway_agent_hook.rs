//! Optional live parent-agent observations, separate from replay and message-hook evaluation.
//!
//! One authenticated socket owns the live observer. A shared budget bounds preparing, queued,
//! and actively written observations across owner generations. Admission precedes volatile
//! append, but delivery is lossy on overload/disconnect. No ACK or retry exists.
//!
//! After a daemon start, harness history is read before the Gateway has reconnected. What is
//! observed while no owner is attached therefore waits, bounded in number, bytes and time, and is
//! handed to the next owner once, in order, before anything newer.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
const MAX_WAITING_OBSERVATIONS: usize = 4096;
/// How long observations are kept for an owner that is away. Without a Gateway nothing is kept.
const OWNER_ABSENCE: Duration = Duration::from_secs(120);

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
pub struct GatewayAgentHook {
    lane: Arc<Mutex<Lane>>,
    budget: Arc<Budget>,
    waiting_budget: Arc<Budget>,
    core_events: Arc<Mutex<Option<Arc<crate::daemon::core_events::CoreEventHub>>>>,
    superseded_by_daemon: Arc<AtomicBool>,
}

struct Lane {
    owner: Option<Owner>,
    absent_since: Instant,
    waiting: VecDeque<AgentHookFrame>,
}

impl Default for GatewayAgentHook {
    fn default() -> Self {
        Self {
            lane: Arc::new(Mutex::new(Lane {
                owner: None,
                absent_since: Instant::now(),
                waiting: VecDeque::new(),
            })),
            budget: Arc::new(Budget::new(MAX_OBSERVATIONS)),
            waiting_budget: Arc::new(Budget::new(MAX_WAITING_OBSERVATIONS)),
            core_events: Arc::new(Mutex::new(None)),
            superseded_by_daemon: Arc::new(AtomicBool::new(false)),
        }
    }
}

fn extract_str(data: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        data.get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    })
}

struct Budget {
    observations: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

impl Budget {
    fn new(observations: usize) -> Self {
        Self {
            observations: Arc::new(Semaphore::new(observations)),
            bytes: Arc::new(Semaphore::new(MAX_BUFFER_BYTES)),
        }
    }
}

/// Leases survive dequeue, partial writes, and flush. Dropping the frame releases them once.
/// The byte bound covers requested encoded body buffers plus four-byte prefixes, not RSS.
pub(crate) struct AgentHookFrame {
    bytes: Vec<u8>,
    session_id: String,
    agent_id: Option<String>,
    helper_id: Option<String>,
    turn_id: Option<String>,
    _observation: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

impl AgentHookFrame {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentHookAttachError {
    OwnedByDaemon,
    AlreadyOwned,
}

struct Owner {
    observer_only: bool,
    is_probe: bool,
    id: Uuid,
    sender: mpsc::Sender<AgentHookFrame>,
}

pub(crate) struct AgentHookOwner {
    hook: GatewayAgentHook,
    id: Uuid,
}

impl Drop for AgentHookOwner {
    fn drop(&mut self) {
        let mut lane = self.hook.lane.lock().expect("agent hook owner poisoned");
        if lane.owner.as_ref().is_some_and(|owner| owner.id == self.id) {
            if !lane.owner.take().unwrap().observer_only {
                lane.absent_since = Instant::now();
            }
        }
    }
}

impl GatewayAgentHook {
    pub(crate) fn attach_core_events(
        &self,
        hub: Arc<crate::daemon::core_events::CoreEventHub>,
    ) {
        if let Ok(mut slot) = self.core_events.lock() {
            *slot = Some(hub);
        }
    }

    fn notify_turn_dropped(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        helper_id: Option<String>,
        turn_id: Option<String>,
        reason: &'static str,
    ) {
        let Some(turn_id) = turn_id else {
            return;
        };
        let hub = self
            .core_events
            .lock()
            .ok()
            .and_then(|slot| slot.clone());
        if let Some(hub) = hub {
            hub.mark_turn_dropped(
                agent_id,
                session_id,
                helper_id,
                turn_id,
                reason,
                nexus_common::now(),
            );
        }
    }

    /// Mark legacy Gateway agent-hook recording intake as superseded by the daemon-owned PACT
    /// recorder. While active, legacy Gateway recorder attachments (`observer_only == false`) and
    /// ownership probes (`is_probe == true`) are refused with `OwnedByDaemon`, and any existing
    /// legacy recorder or ownership probe is disconnected under the lane lock so two writers never
    /// overlap, while genuine read-only tool observers (`observer_only && !is_probe`) stay open.
    pub fn set_superseded_by_daemon(&self, active: bool) {
        if let Ok(mut lane) = self.lane.lock() {
            self.superseded_by_daemon.store(active, Ordering::Release);
            if active {
                if lane
                    .owner
                    .as_ref()
                    .is_some_and(|o| !o.observer_only || o.is_probe)
                {
                    lane.owner = None;
                }
                lane.waiting.clear();
            }
        } else {
            self.superseded_by_daemon.store(active, Ordering::Release);
        }
    }

    pub fn is_superseded_by_daemon(&self) -> bool {
        self.superseded_by_daemon.load(Ordering::Acquire)
    }

    /// A tool observer alone cannot acknowledge recording.
    pub(crate) fn has_recorder(&self) -> bool {
        self.lane
            .lock()
            .map(|lane| {
                lane.owner
                    .as_ref()
                    .is_some_and(|o| !o.observer_only && !o.sender.is_closed())
            })
            .unwrap_or(false)
    }

    /// Return true while an authenticated Gateway agent-hook observer socket is actively attached.
    pub fn has_owner(&self) -> bool {
        self.lane
            .lock()
            .map(|lane| lane.owner.as_ref().is_some_and(|o| !o.sender.is_closed()))
            .unwrap_or(false)
    }

    /// Attach a socket to `agent.output`, checking daemon supersession and lane occupancy
    /// atomically under the lane lock:
    /// - When daemon owns recording (`superseded_by_daemon == true`), both legacy recorders
    ///   (`!observer_only`) and ownership probes (`is_probe`) receive `OwnedByDaemon` before
    ///   `ready`, even if a genuine tool observer currently holds the lane.
    /// - Genuine read-only tool observers (`observer_only && !is_probe`) remain allowed.
    /// - When daemon does not own recording, probes attach as non-recording (`observer_only`).
    pub(crate) fn connect(
        &self,
        observer_only: bool,
        is_probe: bool,
    ) -> Result<(AgentHookOwner, mpsc::Receiver<AgentHookFrame>), AgentHookAttachError> {
        let effective_observer_only = observer_only || is_probe;
        let mut lane = self.lane.lock().expect("agent hook owner poisoned");
        if (!effective_observer_only || is_probe)
            && self.superseded_by_daemon.load(Ordering::Acquire)
        {
            return Err(AgentHookAttachError::OwnedByDaemon);
        }
        if lane.owner.is_some() {
            return Err(AgentHookAttachError::AlreadyOwned);
        }
        let (sender, receiver) = mpsc::channel(MAX_OBSERVATIONS + MAX_WAITING_OBSERVATIONS);
        if !effective_observer_only {
            for frame in lane.waiting.drain(..) {
                // The budgets keep the number of frames within the channel's capacity.
                let _ = sender.try_send(frame);
            }
        }
        let id = Uuid::new_v4();
        lane.owner = Some(Owner {
            id,
            sender,
            observer_only: effective_observer_only,
            is_probe,
        });
        Ok((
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
        plain: bool,
    ) {
        let incoming_turn_id = extract_str(data, &["turnId", "turn_id"]);
        let incoming_helper_id = extract_str(data, &["helperId", "helper_id"]);
        let incoming_agent_id = extract_str(data, &["agentId", "agent_id"]);

        // Capture supersession state and owner atomically before any await.
        let (superseded, sender, timed_out_drops) = {
            let mut lane = self.lane.lock().expect("agent hook owner poisoned");
            let superseded = self.superseded_by_daemon.load(Ordering::Acquire);
            // When daemon recording supersedes legacy Gateway recording, never buffer for a
            // legacy recorder; only forward live frames to an attached genuine `observer_only` tool.
            if superseded
                && !lane
                    .owner
                    .as_ref()
                    .is_some_and(|o| o.observer_only && !o.is_probe)
            {
                return;
            }
            // Never buffer plain-owned input for a later recorder. A tool observer
            // may still consume it on this exact connection.
            if plain && !lane.owner.as_ref().is_some_and(|o| o.observer_only) {
                return;
            }
            let target = lane
                .owner
                .as_ref()
                .filter(|o| {
                    if superseded {
                        o.observer_only && !o.is_probe
                    } else {
                        o.observer_only == plain
                    }
                })
                .map(|o| o.sender.clone());
            if target.is_none() && lane.absent_since.elapsed() >= OWNER_ABSENCE {
                let drained = std::mem::take(&mut lane.waiting);
                let mut dropped: Vec<(Option<String>, String, Option<String>, String)> = Vec::new();
                for frame in drained {
                    if let Some(tid) = frame.turn_id {
                        if !dropped.iter().any(|(_, _, _, existing)| existing == &tid) {
                            dropped.push((frame.agent_id, frame.session_id, frame.helper_id, tid));
                        }
                    }
                }
                if let Some(tid) = incoming_turn_id.clone() {
                    if !dropped.iter().any(|(_, _, _, existing)| existing == &tid) {
                        dropped.push((
                            incoming_agent_id.clone(),
                            session_id.0.clone(),
                            incoming_helper_id.clone(),
                            tid,
                        ));
                    }
                }
                (superseded, None, Some(dropped))
            } else {
                (superseded, target, None)
            }
        };
        if let Some(dropped_turns) = timed_out_drops {
            for (agent_id, sid, helper_id, tid) in dropped_turns {
                self.notify_turn_dropped(
                    agent_id,
                    &sid,
                    helper_id,
                    Some(tid),
                    "dropped_after_timeout",
                );
            }
            return;
        }
        let budget = if sender.is_some() {
            &self.budget
        } else {
            &self.waiting_budget
        };
        let sent = match encode(budget, store, session_id, kind, data).await {
            Ok(frame) => match sender {
                Some(sender) => send(&sender, frame),
                None => {
                    let mut lane = self.lane.lock().expect("agent hook owner poisoned");
                    if self.superseded_by_daemon.load(Ordering::Acquire) {
                        Ok(())
                    } else {
                        match lane.owner.as_ref().filter(|o| !o.observer_only) {
                            Some(owner) => send(&owner.sender, frame),
                            None => {
                                lane.waiting.push_back(frame);
                                Ok(())
                            }
                        }
                    }
                }
            },
            Err(reason) => Err(reason),
        };
        if let Err(reason) = sent {
            if !plain && !superseded {
                self.notify_turn_dropped(
                    incoming_agent_id,
                    &session_id.0,
                    incoming_helper_id,
                    incoming_turn_id,
                    reason,
                );
            }
            tracing::warn!(target: "nexus::agent_hook", session = %session_id, reason,
                           "optional agent hook observation dropped; ordinary emission continues");
        }
    }
}

fn send(sender: &mpsc::Sender<AgentHookFrame>, frame: AgentHookFrame) -> Result<(), &'static str> {
    sender.try_send(frame).map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => "queue_full",
        mpsc::error::TrySendError::Closed(_) => "disconnected",
    })
}

pub(crate) async fn resolve_verified_agent_binding(
    store: &Store,
    session_id: &SessionId,
) -> Result<AgentHookBinding, &'static str> {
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
    Ok(AgentHookBinding {
        agent_id,
        runtime_id: runtime.runtime_id,
        session_id: session_id.0.clone(),
    })
}

async fn encode(
    budget: &Budget,
    store: &Store,
    session_id: &SessionId,
    kind: AgentUpdateKind,
    data: &Value,
) -> Result<AgentHookFrame, &'static str> {
    // Never wait for transport capacity. This global lease also covers Store validation and
    // old-owner work still in progress after a successor connects.
    let observation = budget
        .observations
        .clone()
        .try_acquire_owned()
        .map_err(|_| "observation_budget_exhausted")?;
    let binding = resolve_verified_agent_binding(store, session_id).await?;
    let frame_agent_id = Some(binding.agent_id.clone());
    let frame_helper_id = extract_str(data, &["helperId", "helper_id"]);
    let frame_turn_id = extract_str(data, &["turnId", "turn_id"]);
    let event = AgentHookEvent {
        protocol: PROTOCOL.into(),
        invocation_id: Uuid::new_v4().to_string(),
        binding,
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
    Ok(AgentHookFrame {
        bytes,
        session_id: session_id.0.clone(),
        agent_id: frame_agent_id,
        helper_id: frame_helper_id,
        turn_id: frame_turn_id,
        _observation: observation,
        _bytes: bytes_lease,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn superseded_by_daemon_disconnects_legacy_owner_and_refuses_new_attach() {
        let hook = GatewayAgentHook::default();
        let (_owner, mut rx) = hook
            .connect(false, false)
            .expect("initial legacy attach succeeds");
        assert!(hook.has_owner());

        hook.set_superseded_by_daemon(true);
        assert!(hook.is_superseded_by_daemon());
        assert!(!hook.has_owner());
        assert!(
            matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Disconnected)),
            "existing legacy receiver must disconnect when daemon takes ownership"
        );
        assert_eq!(
            hook.connect(false, false).err(),
            Some(AgentHookAttachError::OwnedByDaemon),
            "subsequent legacy Gateway recorder attach must be refused while superseded"
        );
        assert_eq!(
            hook.connect(true, true).err(),
            Some(AgentHookAttachError::OwnedByDaemon),
            "ownership probe must be refused with OwnedByDaemon while superseded"
        );
        // Genuine read-only tool observers (`observer_only && !is_probe`) remain allowed and do
        // not count as a recorder while daemon owns PACT recording.
        let (_obs_owner, mut obs_rx) = hook
            .connect(true, false)
            .expect("genuine observer_only attach must remain allowed while superseded");
        assert!(hook.has_owner());
        assert!(!hook.has_recorder());
        // Even while a genuine tool observer holds the lane, probes and recorders MUST receive
        // `OwnedByDaemon` rather than `AlreadyOwned`.
        assert_eq!(
            hook.connect(true, true).err(),
            Some(AgentHookAttachError::OwnedByDaemon),
            "probe must receive OwnedByDaemon even while genuine tool observer holds the lane"
        );
        assert_eq!(
            hook.connect(false, false).err(),
            Some(AgentHookAttachError::OwnedByDaemon),
            "recorder must receive OwnedByDaemon even while genuine tool observer holds the lane"
        );
        assert_eq!(
            hook.connect(true, false).err(),
            Some(AgentHookAttachError::AlreadyOwned),
            "second genuine tool observer receives AlreadyOwned"
        );
        hook.set_superseded_by_daemon(true);
        assert!(
            matches!(obs_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "re-asserting daemon supersession must not disconnect a genuine observer_only socket"
        );
    }
}
