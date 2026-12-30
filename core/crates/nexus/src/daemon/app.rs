//! [`AppState`] — the single wiring point for the whole workspace.
//!
//! `AppState` holds an `Arc` to every service behind its `*Port` trait, one shared
//! [`nexus_store::Store`], and the event-log [`WsSink`] (the crate's [`EventSink`] impl; name kept
//! for wire compatibility with `WsEvent`). The
//! wiring order is fixed by the dependency graph:
//!
//! `store → event-sink → identity → agent → realtime → bus → search → notify → admin`
//!
//! Per-agent [`nexus_dispatch::EventLoop`]s are spawned with [`nexus_dispatch::LoopDeps`] carrying
//! the agent service as the `turn_exec`. The same `AppState` backs the gateway/session edge and the
//! store-backed command worker, both of which execute through
//! [`crate::daemon::routing::route_request`] where appropriate.
//!
//! ## Launch / register wiring (the addressable + wakeable contract)
//!
//! A launched or registered `kind=agent` session is only useful if it is **addressable** (appears in
//! `members`, resolvable by name) **and wakeable** (a `dm` rings its bell → its [`EventLoop`] drains
//! → `inject_turn`). [`AppState::launch_agent`] orchestrates exactly that: it opens+binds the adapter
//! (`agent.launch`), writes the identity/member row under the **same** session id, then spawns the
//! per-agent [`EventLoop`]. Plain `register` of a `kind=agent` session also gets a loop via
//! [`AppState::ensure_agent_loop`]. The concrete handles needed to spawn a loop (the [`Bell`], the
//! [`AgentRegistry`], the event sink, the drain caps) live in an optional [`LoopWiring`] built only
//! by [`AppState::wire`]; the low-level [`AppState::new`] mock-port seam has none, so loop-spawning
//! is a no-op there (the dispatch unit tests use mock ports and assert the registry, not the loop).
//!
//! [`EventLoop`]: nexus_dispatch::EventLoop
//! [`Bell`]: nexus_dispatch::Bell
//! [`AgentRegistry`]: nexus_dispatch::AgentRegistry

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

mod acp_host;
pub mod agents_doctor;
pub mod harness_availability;
pub mod harness_models;
mod adoption;
mod auto_reply;
mod delivery_recovery;
mod initial_launch;
mod launch_lifecycle;
pub use launch_lifecycle::is_presence_durably_offline;
mod launch_orchestration;
pub(crate) mod mcp_grants;
mod native_resume;
mod observed_adapter;
mod observed_native;
mod port_launch;
mod presence_lifecycle;
pub use presence_lifecycle::inspect_headed_setup_screen_text;
mod revive;
mod revive_headed;
mod routing_recovery;
mod runtime_recovery;
mod runtime_registration;
mod runtime_supervision;
mod startup_revive;
mod startup_revive_notices;
pub(crate) mod stop_observation;
mod teardown;

pub use startup_revive::STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED;

use tokio::sync::broadcast;

use nexus_common::{now, Config, NexusError, RuntimeProcessIds};
use nexus_contracts::ids::{AgentId, SessionId};
use nexus_contracts::{
    codes, AdminGroupAssignRequest, AdminGroupAssignResponse, AdminPort, AgentAccessGrantRequest,
    AgentAccessGrantResponse, AgentAccessRevokeRequest, AgentAccessRevokeResponse,
    AgentCreateRequest, AgentCreateResponse, AgentCredentialCreateRequest,
    AgentCredentialCreateResponse, AgentCredentialRevokeRequest, AgentCredentialRevokeResponse,
    AgentListRequest, AgentListResponse, AgentOwnerTransferRequest, AgentOwnerTransferResponse,
    AgentRuntimeListRequest, AgentRuntimeListResponse, AgentShowRequest, AgentShowResponse,
    AgentTurnExecutionPort, AssignProjectRequest, AssignProjectResponse, AssignRoleRequest,
    AssignRoleResponse, BusPort, Caller, ContractError, DispatchPort, EventSink, GrantTierRequest,
    GrantTierResponse, HarnessId, IdentityPort, Kind, Message, MetadataGetRequest,
    MetadataResponse, MetadataSetRequest, NotifyPort, PushRequest, PushResponse, ReadRequest,
    RpcError, SearchPort, SpawnRequest, SpawnResponse, Tier, WsEvent,
};
use nexus_dispatch::{AgentRegistry, Bell};
use nexus_harness_core::HeadedRuntimeKind;
use nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE;
use nexus_store::repos::{
    AgentAccessGrants, AgentOwner, AgentRef, AgentRuntimes, Agents, DeliveryObligations,
    DeveloperEvents, IdentitySessions, Inbox, InitialPromptDeliveries, InitialPromptInsert,
    InitialPromptInsertOutcome, NativeThreadBindings, NewAgent, NewAgentRuntime,
    NewIdentitySession, NewSession, RoutingThreads, Sessions, Threads,
};
use nexus_store::types::{AgentRuntimeRow, SessionRow};
use nexus_store::Store;

use crate::daemon::antigravity_native_forwarder::{
    antigravity_native_paths_for_runtime,
    drain_native_after_teardown as drain_headed_native_a,
    spawn_native_forwarder_with_shutdown as spawn_headed_native_a_with_shutdown,
    GatewayAntigravityToolObservationSink, DEFAULT_ANTIGRAVITY_NATIVE_FORWARDER_POLL_MS,
};
use crate::daemon::boot_readiness::{run_boot, BootReadiness, InitialPresenceOutcome};
use crate::daemon::claude_native_forwarder::{
    claude_native_paths_for_runtime,
    drain_native_after_teardown as drain_headed_native_b,
    spawn_native_forwarder_with_shutdown as spawn_headed_native_b_with_shutdown,
    GatewayClaudeToolObservationSink, DEFAULT_CLAUDE_NATIVE_FORWARDER_POLL_MS,
};
use crate::daemon::claude_resume_harvest::{
    default_home, harvest_missing_claude_resume_ids, ClaudeResumeHarvestReport,
    ClaudeResumeHarvestStatus,
};
use crate::daemon::hermes_native_forwarder::{
    spawn_native_forwarder_with_shutdown as spawn_headed_native_d_with_shutdown,
    GatewayHermesToolObservationSink, HermesRuntimeStateRepo, HermesToolObservationSink,
    DEFAULT_HERMES_NATIVE_FORWARDER_POLL_MS,
};
use crate::daemon::model_reporting::ModelReporting;
use crate::daemon::opencode_native_forwarder::{
    spawn_native_forwarder_with_shutdown as spawn_headed_native_c_with_shutdown,
    GatewayOpenCodeToolObservationSink, OpenCodeRuntimeStateRepo, OpenCodeToolObservationSink,
    DEFAULT_OPENCODE_NATIVE_FORWARDER_POLL_MS,
};
use crate::daemon::pty_reply_reader::spawn_pty_reply_reader;
use crate::daemon::pty_supervisor::{headed_runtime_kind, PtySupervisor};

use crate::daemon::runtime_revive_gate::RuntimeReviveGate;
use crate::daemon::services::identity_admin::IdentityAdminService;
pub(crate) use crate::daemon::services::loop_wiring::CodexResumeIdentity;
pub use crate::daemon::services::loop_wiring::{LaunchIdentity, LoopWiring};
use crate::daemon::services::presence::{PresenceWriter, TransportHandle, TransportRegistry};
pub(crate) use crate::daemon::services::runtime_helpers::{
    claude_resume_session_id, codex_resume_agent_owner_matches, codex_resume_session_owner_matches,
    codex_thread_taken_error, default_agent_cwd_for, ensure_agent_launch_cwd, harness_token,
    kind_token, native_session_taken_error, persist_codex_thread_binding_once,
    persist_codex_thread_binding_with_retry, protected_remove_target, resolve_agent_launch_cwd,
    spawn_identity_policy, tier_token,
};
pub use crate::daemon::services::runtime_helpers::{
    harness_from_token, headed_runtime_from_agent_token, launch_route, revive_route,
    teardown_route, LaunchRoute, ReviveRoute, TeardownRoute,
};
use crate::daemon::services::source::SourceService;
pub use crate::daemon::services::ws_sink::WsSink;
use crate::daemon::subagents::RuntimeSubagentRegistry;
use crate::daemon::transcript_archive::{
    archive_antigravity_once, archive_claude_once, archive_codex_once,
};
use crate::harness_registry::harness_registry_by_id;

const PENDING_RESPAWN_BASE_BACKOFF_MS: i64 = 30_000;
const PENDING_RESPAWN_MAX_BACKOFF_MS: i64 = 5 * 60_000;
const PENDING_RESPAWN_TOMBSTONE_FAILURES: u32 = 3;
pub(crate) const PROMPT_DEFERRED_FOR_SHUTDOWN: &str =
    "daemon shutdown won before harness prompt acceptance; retry on next boot";

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingRespawnBackoff {
    pub failures: u32,
    pub next_retry_at: i64,
}

/// Compute the bounded retry delay for a pending-recipient respawn failure.
#[doc(hidden)]
pub fn pending_respawn_delay_ms(failures: u32) -> i64 {
    let exponent = failures.saturating_sub(1).min(4);
    let factor = 1_i64 << exponent;
    (PENDING_RESPAWN_BASE_BACKOFF_MS * factor).min(PENDING_RESPAWN_MAX_BACKOFF_MS)
}

fn log_claude_resume_harvest_report(report: &ClaudeResumeHarvestReport) {
    for item in &report.items {
        match item.status {
            ClaudeResumeHarvestStatus::Updated => {
                tracing::warn!(
                    target: "nexus::revive",
                    session = %item.runtime_id,
                    native_session_id = item.native_session_id.as_deref().unwrap_or(""),
                    hook_log = %item.hook_log.display(),
                    "backfilled missing Claude resume id from bridge hook"
                );
            }
            ClaudeResumeHarvestStatus::MissingHookLog
            | ClaudeResumeHarvestStatus::NoNativeSessionId
            | ClaudeResumeHarvestStatus::AmbiguousNativeSessionId
            | ClaudeResumeHarvestStatus::UpdateFailed
            | ClaudeResumeHarvestStatus::MissingRuntimeState => {
                tracing::warn!(
                    target: "nexus::revive",
                    session = %item.runtime_id,
                    status = ?item.status,
                    reason = item.reason.as_deref().unwrap_or("unknown"),
                    hook_log = %item.hook_log.display(),
                    "skipped Claude resume-id backfill"
                );
            }
            ClaudeResumeHarvestStatus::AlreadyPresent => {}
        }
    }
}

fn session_wake_state(paused: bool) -> nexus_dispatch::AgentState {
    if paused {
        nexus_dispatch::AgentState::Paused
    } else {
        nexus_dispatch::AgentState::Idle
    }
}

/// Operator-owned daemon environment only, not project configuration or channel input. Bad
/// values are startup errors, never silently interpreted as permission to execute bootstrap.
fn acp_creation_policy() -> nexus_agent::adapter::engine::AcpSessionCreation {
    let setting = match std::env::var("NEXUS_ACP_SESSION_CREATION") {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => panic!("NEXUS_ACP_SESSION_CREATION must be valid UTF-8"),
    };
    nexus_agent::adapter::engine::AcpSessionCreation::parse_setting(setting.as_deref())
        .expect("invalid trusted ACP session creation setting")
}

fn acp_authentication_policy() -> nexus_agent::adapter::engine::AcpNativeAuthPolicy {
    use nexus_agent::adapter::engine::AcpNativeAuthPolicy;
    match std::env::var("NEXUS_ACP_AUTHENTICATION") {
        Err(std::env::VarError::NotPresent) => AcpNativeAuthPolicy::Deny,
        Ok(value) if value == "deny" => AcpNativeAuthPolicy::Deny,
        Ok(value) if value == "agent-methods" => AcpNativeAuthPolicy::AgentMethods,
        _ => panic!("NEXUS_ACP_AUTHENTICATION must be deny or agent-methods"),
    }
}

pub(crate) struct RegisterRuntimeRequest<'a> {
    session: &'a SessionId,
    agent_id: &'a str,
    name: Option<&'a str>,
    project: &'a str,
    kind: HarnessId,
    role: Option<String>,
    client_key: &'a str,
    cwd: Option<String>,
    transport: &'a str,
    owner: Option<&'a Caller>,
}

#[derive(Clone)]
pub(crate) struct RegisteredRuntime {
    session: SessionId,
    agent_id: String,
    name: Option<String>,
    project: String,
    kind: HarnessId,
    role: Option<String>,
    cwd: Option<String>,
}

pub(crate) struct PreparedInitialPrompt {
    rendered_prompt: String,
    client_message_id: String,
}

/// The wired application state — `Arc` handles to every port + the shared store + the event sink.
#[derive(Default)]
pub(crate) struct SessionStopFence {
    pub(crate) sessions: Mutex<HashMap<String, SessionStopState>>,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct SessionStopState {
    epoch: u64,
    in_flight: usize,
    restart_in_flight: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopFenceTrip {
    Stopped,
    Restarting,
}

impl SessionStopFence {
    pub(crate) fn epoch(&self, session_id: &str) -> u64 {
        self.sessions
            .lock()
            .unwrap()
            .get(session_id)
            .map_or(0, |state| state.epoch)
    }

    pub(crate) fn epoch_if_idle(&self, session_id: &str) -> Option<u64> {
        let sessions = self.sessions.lock().unwrap();
        match sessions.get(session_id) {
            Some(state) if state.in_flight > 0 || state.restart_in_flight > 0 => None,
            Some(state) => Some(state.epoch),
            None => Some(0),
        }
    }

    pub(crate) fn in_flight_sessions(&self) -> Vec<String> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(session_id, state)| {
                (state.in_flight > 0 || state.restart_in_flight > 0).then(|| session_id.clone())
            })
            .collect()
    }

    /// Sessions currently undergoing a restart/mode-switch teardown and respawn. Exempt from the
    /// transient `agent_runtimes.active == 0` DLQ sweep so queued mail survives restarts.
    pub(crate) fn restarting_sessions(&self) -> Vec<String> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(session_id, state)| {
                (state.restart_in_flight > 0).then(|| session_id.clone())
            })
            .collect()
    }

    pub(crate) fn is_restarting(&self, session_id: &str) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(session_id)
            .is_some_and(|state| state.restart_in_flight > 0)
    }

    pub(crate) fn was_interrupted_since(&self, session_id: &str, claimed_epoch: u64) -> bool {
        self.sessions.lock().unwrap().get(session_id).is_some_and(
            |state| state.in_flight > 0 || state.restart_in_flight > 0 || state.epoch != claimed_epoch,
        )
    }

    /// True only when a non-destructive restart fence (and NOT an operator Stop) currently blocks
    /// delivery for this claimed epoch. An operator Stop always wins over a restart defer.
    pub(crate) fn should_defer_for_restart(&self, session_id: &str, claimed_epoch: u64) -> bool {
        self.sessions.lock().unwrap().get(session_id).is_some_and(
            |state| state.in_flight == 0 && state.epoch == claimed_epoch && state.restart_in_flight > 0,
        )
    }

    pub(crate) fn with_idle_since_outcome<T>(
        &self,
        session_id: &str,
        claimed_epoch: u64,
        f: impl FnOnce() -> T,
    ) -> Result<T, StopFenceTrip> {
        let sessions = self.sessions.lock().unwrap();
        if let Some(state) = sessions.get(session_id) {
            if state.in_flight > 0 || state.epoch != claimed_epoch {
                return Err(StopFenceTrip::Stopped);
            }
            if state.restart_in_flight > 0 {
                return Err(StopFenceTrip::Restarting);
            }
        }
        Ok(f())
    }

    #[allow(dead_code)]
    pub(crate) fn with_idle_since<T>(
        &self,
        session_id: &str,
        claimed_epoch: u64,
        f: impl FnOnce() -> T,
    ) -> Option<T> {
        self.with_idle_since_outcome(session_id, claimed_epoch, f).ok()
    }

    fn begin(&self, session_id: &str) {
        let mut sessions = self.sessions.lock().unwrap();
        let entry = sessions.entry(session_id.to_string()).or_default();
        entry.epoch = entry.epoch.saturating_add(1);
        entry.in_flight += 1;
    }

    fn finish(&self, session_id: &str) {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(entry) = sessions.get_mut(session_id) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
        }
    }

    fn begin_restart(&self, session_id: &str) {
        let mut sessions = self.sessions.lock().unwrap();
        let entry = sessions.entry(session_id.to_string()).or_default();
        entry.restart_in_flight += 1;
    }

    fn finish_restart(&self, session_id: &str) {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(entry) = sessions.get_mut(session_id) {
            entry.restart_in_flight = entry.restart_in_flight.saturating_sub(1);
        }
    }
}

pub(crate) struct StopFenceGuard {
    fence: Arc<SessionStopFence>,
    session_id: String,
    store: Arc<Store>,
    is_restart: bool,
}

impl Drop for StopFenceGuard {
    fn drop(&mut self) {
        if self.is_restart {
            self.fence.finish_restart(&self.session_id);
        } else {
            self.fence.finish(&self.session_id);
        }
        self.store.notify_command_intent_inserted();
    }
}

/// Two-phase boot readiness state for the supervised `@egregore/nexus-proxy` child.
/// Gives pre-spawn startup a bounded grace window so slow pre-proxy setup does not trigger a
/// premature timeout before the proxy has spawned, while still preventing an indefinite hang if
/// proxy startup stalls before spawn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyBootPhase {
    /// Proxy supervisor has not been spawned yet; waits event-driven up to a bounded grace window.
    Pending,
    /// Proxy supervisor has been spawned; post-spawn readiness budget now ticks.
    Spawned,
    /// Proxy supervisor has settled (ready, unavailable, or disabled).
    Settled,
}

/// Event-driven hold for a session whose prompt was returned to `pending` after an exhausted
/// transient provider error (T-1939). Released ONLY by a successful provider call
/// (`usage_observed` 2xx), an explicit `provider_healthy` signal, or an operator manual retry
/// (never by a polling timer).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRecoveryHold {
    pub provider: Option<String>,
    pub account_ref: Option<String>,
    pub scope_account_only: bool,
    pub command_id: Option<String>,
    pub client_message_id: Option<String>,
    pub held_at_ms: i64,
    pub reason: String,
}

const STARTING_LAUNCH_FAILED_TTL: std::time::Duration = std::time::Duration::from_secs(300);
const STARTING_LAUNCH_MAX_FAILED: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StartingLaunchState {
    Starting,
    Failed(String),
}

#[derive(Debug, Clone)]
struct StartingLaunchEntry {
    state: StartingLaunchState,
    generation: u64,
    agent_id: Option<String>,
    name: Option<String>,
    updated_at: std::time::Instant,
}

#[derive(Default)]
pub(crate) struct StartingLaunchRegistry {
    next_generation: u64,
    by_session: HashMap<SessionId, StartingLaunchEntry>,
    by_agent_id: HashMap<String, SessionId>,
    by_name: HashMap<String, SessionId>,
}

impl StartingLaunchRegistry {
    fn prune_expired(&mut self) {
        let now = std::time::Instant::now();
        self.by_session.retain(|_, entry| match entry.state {
            StartingLaunchState::Starting => true,
            StartingLaunchState::Failed(_) => {
                now.saturating_duration_since(entry.updated_at) < STARTING_LAUNCH_FAILED_TTL
            }
        });
        let failed_count = self
            .by_session
            .values()
            .filter(|e| matches!(e.state, StartingLaunchState::Failed(_)))
            .count();
        if failed_count > STARTING_LAUNCH_MAX_FAILED {
            let mut failed: Vec<(SessionId, std::time::Instant)> = self
                .by_session
                .iter()
                .filter_map(|(sid, e)| {
                    matches!(e.state, StartingLaunchState::Failed(_))
                        .then(|| (sid.clone(), e.updated_at))
                })
                .collect();
            failed.sort_by_key(|(_, ts)| *ts);
            let to_remove = failed_count - STARTING_LAUNCH_MAX_FAILED;
            for (sid, _) in failed.into_iter().take(to_remove) {
                self.by_session.remove(&sid);
            }
        }
        self.by_agent_id
            .retain(|_, sid| self.by_session.contains_key(sid));
        self.by_name
            .retain(|_, sid| self.by_session.contains_key(sid));
    }

    fn mark_starting(
        &mut self,
        session: SessionId,
        agent_id: Option<String>,
        name: Option<String>,
    ) -> u64 {
        self.prune_expired();
        self.next_generation = self.next_generation.wrapping_add(1);
        let generation = self.next_generation.max(1);
        if self.next_generation == 0 {
            self.next_generation = 1;
        }
        if let Some(aid) = agent_id.as_deref() {
            if let Some(prev) = self.by_agent_id.get(aid).cloned() {
                if self
                    .by_session
                    .get(&prev)
                    .is_some_and(|e| matches!(e.state, StartingLaunchState::Failed(_)))
                {
                    self.by_session.remove(&prev);
                }
            }
            self.by_agent_id.insert(aid.to_string(), session.clone());
        }
        if let Some(n) = name.as_deref() {
            if let Some(prev) = self.by_name.get(n).cloned() {
                if self
                    .by_session
                    .get(&prev)
                    .is_some_and(|e| matches!(e.state, StartingLaunchState::Failed(_)))
                {
                    self.by_session.remove(&prev);
                }
            }
            self.by_name.insert(n.to_string(), session.clone());
        }
        self.by_session.insert(
            session,
            StartingLaunchEntry {
                state: StartingLaunchState::Starting,
                generation,
                agent_id,
                name,
                updated_at: std::time::Instant::now(),
            },
        );
        generation
    }

    fn mark_failed(&mut self, session: &SessionId, error: String) {
        self.prune_expired();
        if let Some(entry) = self.by_session.get_mut(session) {
            entry.state = StartingLaunchState::Failed(error);
            entry.updated_at = std::time::Instant::now();
        } else {
            self.next_generation = self.next_generation.wrapping_add(1);
            if self.next_generation == 0 {
                self.next_generation = 1;
            }
            self.by_session.insert(
                session.clone(),
                StartingLaunchEntry {
                    state: StartingLaunchState::Failed(error),
                    generation: self.next_generation,
                    agent_id: None,
                    name: None,
                    updated_at: std::time::Instant::now(),
                },
            );
        }
        self.prune_expired();
    }

    fn mark_failed_if_generation(
        &mut self,
        session: &SessionId,
        expected_generation: u64,
        error: String,
    ) -> bool {
        self.prune_expired();
        let Some(entry) = self.by_session.get_mut(session) else {
            return false;
        };
        if entry.generation != expected_generation {
            return false;
        }
        entry.state = StartingLaunchState::Failed(error);
        entry.updated_at = std::time::Instant::now();
        self.prune_expired();
        true
    }

    fn clear_if_generation(&mut self, session: &SessionId, expected_generation: u64) -> bool {
        if self
            .by_session
            .get(session)
            .is_none_or(|e| e.generation != expected_generation)
        {
            return false;
        }
        self.by_session.remove(session);
        self.by_agent_id
            .retain(|_, sid| self.by_session.contains_key(sid));
        self.by_name
            .retain(|_, sid| self.by_session.contains_key(sid));
        true
    }

    /// Clears only `Failed(_)` launch entries (never an active `Starting` launch).
    /// Returns true if an active `Starting` entry remains for `session`.
    fn clear_failed_only(
        &mut self,
        session: &SessionId,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) -> bool {
        let still_starting = self
            .by_session
            .get(session)
            .is_some_and(|e| matches!(e.state, StartingLaunchState::Starting));
        if !still_starting {
            self.by_session.remove(session);
        }
        if let Some(aid) = agent_id {
            if let Some(prev) = self.by_agent_id.get(aid).cloned() {
                if self
                    .by_session
                    .get(&prev)
                    .is_some_and(|e| matches!(e.state, StartingLaunchState::Failed(_)))
                {
                    self.by_session.remove(&prev);
                }
            }
        }
        if let Some(n) = name {
            if let Some(prev) = self.by_name.get(n).cloned() {
                if self
                    .by_session
                    .get(&prev)
                    .is_some_and(|e| matches!(e.state, StartingLaunchState::Failed(_)))
                {
                    self.by_session.remove(&prev);
                }
            }
        }
        self.by_agent_id
            .retain(|_, sid| self.by_session.contains_key(sid));
        self.by_name
            .retain(|_, sid| self.by_session.contains_key(sid));
        still_starting
    }

    fn clear(&mut self, session: &SessionId, agent_id: Option<&str>, name: Option<&str>) {
        self.by_session.remove(session);
        if let Some(aid) = agent_id {
            if let Some(prev) = self.by_agent_id.get(aid).cloned() {
                if self
                    .by_session
                    .get(&prev)
                    .is_some_and(|e| matches!(e.state, StartingLaunchState::Failed(_)))
                {
                    self.by_session.remove(&prev);
                }
            }
        }
        if let Some(n) = name {
            if let Some(prev) = self.by_name.get(n).cloned() {
                if self
                    .by_session
                    .get(&prev)
                    .is_some_and(|e| matches!(e.state, StartingLaunchState::Failed(_)))
                {
                    self.by_session.remove(&prev);
                }
            }
        }
        self.by_agent_id
            .retain(|_, sid| self.by_session.contains_key(sid));
        self.by_name
            .retain(|_, sid| self.by_session.contains_key(sid));
    }

    fn get_by_session(&mut self, session: &SessionId) -> Option<StartingLaunchState> {
        self.prune_expired();
        self.by_session.get(session).map(|e| e.state.clone())
    }

    fn get_by_target(
        &mut self,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) -> Option<(SessionId, StartingLaunchState)> {
        self.prune_expired();
        if let Some(aid) = agent_id {
            if let Some(sid) = self.by_agent_id.get(aid).cloned() {
                if let Some(entry) = self.by_session.get(&sid) {
                    return Some((sid, entry.state.clone()));
                }
            }
        }
        if let Some(n) = name {
            let as_sid = SessionId(n.to_string());
            if let Some(entry) = self.by_session.get(&as_sid) {
                return Some((as_sid, entry.state.clone()));
            }
            if let Some(sid) = self.by_agent_id.get(n).cloned() {
                if let Some(entry) = self.by_session.get(&sid) {
                    return Some((sid, entry.state.clone()));
                }
            }
            if let Some(sid) = self.by_name.get(n).cloned() {
                if let Some(entry) = self.by_session.get(&sid) {
                    return Some((sid, entry.state.clone()));
                }
            }
        }
        None
    }
}

#[derive(Clone)]
pub struct AppState {
    /// The durable store (sole writer); also used directly for the `read` registry method.
    pub store: Arc<Store>,
    /// The daemon event sink (legacy type name, [`EventSink`] impl).
    pub ws: WsSink,
    pub identity: Arc<dyn IdentityPort>,
    pub agent: Arc<dyn AgentTurnExecutionPort>,
    /// Independent live protocol seam; text-turn test doubles never gain ACP implicitly.
    pub acp_sessions: Arc<dyn nexus_contracts::AcpSessionPort>,
    pub(crate) acp_channel_shutdown: tokio_util::sync::CancellationToken,
    pub(crate) acp_channel_registry: Arc<super::services::acp_channel::ChannelRegistry>,
    pub realtime: Arc<dyn DispatchPort>,
    pub bus: Arc<dyn BusPort>,
    pub search: Arc<dyn SearchPort>,
    pub notify: Arc<dyn NotifyPort>,
    pub admin: Arc<dyn AdminPort>,
    pub(crate) sources: SourceService,
    pub(crate) identity_admin: IdentityAdminService,
    pub(crate) presence: PresenceWriter,
    /// The caller's project scope is per-request; `project` is the daemon default for `read`.
    pub project: String,
    /// Daemon state root containing the boot-scoped IPC manifest. Daemon-launched harnesses inherit
    /// this value so their CLI/MCP children discover the owner without receiving store credentials.
    nexus_home: String,
    /// Heartbeat freshness window used by daemon presence reconciliation.
    heartbeat_ttl_ms: i64,
    /// Retention window for terminal command-intent queue rows.
    command_intent_retention_ms: i64,
    /// Store size threshold that can trigger operational retention ahead of the normal interval.
    reap_size_threshold_mb: i64,
    /// Minimum interval between scheduled operational retention passes.
    reap_interval_ms: i64,
    /// Whether previously active daemon-owned sessions should revive automatically on daemon boot.
    revive_on_startup: bool,
    /// Built-in startup-revive coordinator (shared concurrency cap, active attempts, owed notices).
    pub(crate) startup_revive: Arc<startup_revive::StartupReviveCoordinator>,
    /// Shared version- and account-keyed Claude model catalog cache (`<NEXUS_HOME>/runtime/claude-model-catalog-cache.json`).
    pub(crate) claude_catalog_cache:
        Arc<nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache>,
    /// HMAC secret the gateway-forwarded `notify` signature is verified against (edge-only).
    pub hmac_secret: String,
    /// Loop-spawn wiring (present only on the [`AppState::wire`] production path). When `None`
    /// (mock-port tests), launch/register still register identity but spawn no loop.
    pub(crate) loop_wiring: Option<LoopWiring>,
    /// Boot/wake pending-inbox revive failures by recipient session.
    ///
    /// Pending delivery rows deliberately stay durable, but repeated revive attempts against the
    /// same dead fossil must not hammer harness launch paths on every boot or bell. This map is
    /// process-local so an operator restart can retry after fixing the underlying row.
    pending_respawn_backoff: Arc<Mutex<HashMap<SessionId, PendingRespawnBackoff>>>,
    /// Lens prompts put back to pending after "nothing was submitted" wait out their retry
    /// backoff here, by target session: the prompt worker claims no prompt for the session
    /// before the instant (so the retried one still goes first). The row itself is pending at
    /// once, so a daemon restart (which forgets this map) retries it at once, never strands it.
    pub(crate) prompt_retry_not_before: Arc<Mutex<HashMap<String, std::time::Instant>>>,
    /// Exact-session prompts waiting for a booting agent runtime to register/activate.
    /// Stores `(deadline, runtime_activated_epoch_at_check)` per target session; any hold whose
    /// recorded epoch differs from `store.events().runtime_activated().epoch()` is immediately
    /// evicted on the ready event (zero polling for readiness).
    pub(crate) boot_wait_prompt_holds: Arc<Mutex<HashMap<String, (std::time::Instant, u64)>>>,
    /// Session prompts returned to `pending` after an exhausted transient provider error (T-1939).
    /// Held strictly until an event-driven provider recovery signal (`usage_observed` 2xx or
    /// `provider_healthy`) or explicit operator retry — zero timer polling.
    pub(crate) provider_recovery_holds: Arc<Mutex<HashMap<String, ProviderRecoveryHold>>>,
    /// Optional test override for the boot-time prompt wait window (defaults to 30 seconds).
    pub(crate) boot_prompt_wait_window: Option<std::time::Duration>,
    /// Optional test override for the pre-handover initial-prompt bus-delivery hold upper limit.
    pub(crate) initial_prompt_bus_hold_timeout: Option<std::time::Duration>,
    /// Sessions whose `returnWhenStarting` fresh launch is still opening in the background
    /// (`Starting`) or failed before becoming ready (`Failed(reason)`), indexed by session,
    /// agent id, and name so rolled-back fresh launches preserve their boot error.
    pub(crate) starting_launches: Arc<Mutex<StartingLaunchRegistry>>,
    /// Deferred `harness.compact` commands waiting out bounded per-session retry backoff after
    /// pre-entry deferral (e.g. human draft or transient dialog). Pending durably in SQLite so a
    /// restart retries cleanly without stranding.
    pub(crate) compact_retry_not_before: Arc<Mutex<HashMap<String, std::time::Instant>>>,
    /// One structured harness replacement per durable runtime. Boot adoption and the first queued
    /// delivery can request the same revive concurrently; overlapping relaunches would replace
    /// each other's bridge/terminal pair.
    pub(crate) runtime_revive_gate: RuntimeReviveGate,
    /// Closes the boot race between command ingress and reconstruction of the volatile runtime
    /// directory. Command workers must not reject a valid surviving bridge credential while its
    /// persistent identity capsule is still being materialized.
    boot_readiness: BootReadiness,
    /// Boot barrier coordinating proxy supervisor readiness before boot adoption and startup
    /// revive (`T-1683` / `8.3.71.1`). Defaults to [`ProxyBootPhase::Settled`] for tests and when
    /// proxy routing is disabled; armed to [`ProxyBootPhase::Pending`] on daemon boot until
    /// `spawn_proxy_supervisor` spawns (`Spawned`) and settles (`Settled`).
    proxy_boot_ready: Arc<tokio::sync::watch::Sender<ProxyBootPhase>>,
    /// One coordinator per wiring. Construction is synchronous and does not enable observers.
    pub(crate) model_reporting: Arc<ModelReporting>,
    /// Live tracked subagents and `/proc` worker scanner registry.
    pub subagents: Arc<RuntimeSubagentRegistry>,
    /// Debounced authoritative `truly_idle` transition tracker (`session.idle.changed`).
    pub idle_tracker: Arc<crate::daemon::authoritative_idle::SessionIdleTracker>,
    /// One-way fence for graceful daemon shutdown. Once raised, command lanes finish only the
    /// dispatch boundary they already own and refuse every later claim; newly accepted rows remain
    /// pending for the next daemon instead of becoming ambiguous during transport teardown.
    command_worker_shutting_down: Arc<AtomicBool>,
    /// Boot-local operator shutdown wake; handled by the same drain as OS signals.
    pub(crate) shutdown_requested: Arc<tokio::sync::Notify>,
    pub(crate) jobs_wake: Arc<tokio::sync::Notify>,
    pub job_exec: Arc<crate::daemon::jobs_exec::JobExecutionRuntime>,
    /// Shutdown signal and join handle for the periodic presence-reconciler task so daemon
    /// shutdown can freeze and join stale-presence sweeps before capturing revive state.
    presence_reconciler_shutdown: tokio_util::sync::CancellationToken,
    presence_reconciler: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    /// Shutdown signal, join handle, immediate kick notify, and hysteresis tracking set for the
    /// proactive setup/sign-in screen monitor.
    pub(crate) setup_monitor_shutdown: tokio_util::sync::CancellationToken,
    setup_monitor: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    setup_monitor_kick: Arc<tokio::sync::Notify>,
    pub(crate) setup_screen_active: Arc<Mutex<HashSet<SessionId>>>,
    /// Sessions currently surfaced as `not_responding` due to `'delivery stuck'`.
    pub(crate) delivery_stuck_active: Arc<Mutex<HashSet<SessionId>>>,
    /// Deduplication set for active bounded crash auto-resume tasks (T-1864).
    crash_auto_resume_active: Arc<Mutex<HashSet<SessionId>>>,
    /// Per-session Stop epoch and in-flight Stop count fencing `command_worker` claims against Stop.
    stop_fence: Arc<SessionStopFence>,
    /// Unified delivery-confirmation tracker (proxy first, else harness transcript JSON, T-1786).
    pub delivery_confirmation: Arc<crate::daemon::delivery_confirmation::DeliveryConfirmationTracker>,
    /// Numbered raw proxy stream hub: caller enrichment, text-in-request matching, reader fan-out.
    pub proxy_raw_stream: Arc<crate::daemon::proxy_control::raw_stream::RawStreamHub>,
    /// Global legacy proxy on/off mode and bounded recovery backoff (`0, 0.5, 1, 2, 4, 8s`).
    pub proxy_lifecycle: Arc<crate::daemon::proxy_control::lifecycle::ProxyLifecycle>,
    /// Side-by-side generic proxy on/off mode and bounded recovery backoff.
    pub generic_proxy_lifecycle: Arc<crate::daemon::proxy_control::lifecycle::ProxyLifecycle>,
    /// Tracks which side-by-side proxy slot currently owns each proxy-routed session so a crash
    /// of one proxy stops every active turn routed through it without touching the other proxy.
    session_proxy_slots:
        Arc<Mutex<HashMap<SessionId, crate::daemon::proxy_control::lifecycle::ProxySlot>>>,
    /// Shared activity-based liveness tracker across all harnesses (T-1147).
    pub activity_liveness: Arc<crate::daemon::activity_liveness::ActivityLivenessTracker>,
    /// Per-session active fast stop observation generation (T-1789): makes Repeat/Retry Stop
    /// idempotent while a cancel is actively pending settlement.
    pub(crate) pending_stop_observations: Arc<Mutex<HashMap<String, u64>>>,
    /// Monotonic token generator for `pending_stop_observations`.
    pub(crate) pending_stop_observation_seq: Arc<std::sync::atomic::AtomicU64>,
    /// Optional per-state override for how long `route_interrupt` waits for a turn to reach
    /// `VerifiedIdle` after an adapter cancel error (used by tests; defaults to 2s).
    pub(crate) stop_error_settle_window: Option<std::time::Duration>,
    /// Optional per-state override for prompt execution budget (used by integration tests).
    pub(crate) prompt_execution_timeout: Option<std::time::Duration>,
    /// The concrete agent service (present only on the [`AppState::wire`] path). The daemon's launch
    /// orchestration calls [`nexus_agent::Agent::open_session_for`] on it to bind the adapter under a
    /// daemon-chosen session id. `None` on the mock-port [`AppState::new`] seam → launch falls back
    /// to the bare `AgentTurnExecutionPort::launch`.
    agent_concrete: Option<Arc<nexus_agent::Agent>>,
    /// The daemon-owned [`PtySupervisor`] (present only on the [`AppState::wire_pty`] PTY-native
    /// path). When `Some` and the launch kind has a [`harness_program`], `launch_agent` spawns the
    /// native harness in a PTY and tails its transcript instead of opening an ACP adapter.
    /// `None` on every other wiring (`wire`/`wire_with_registry`/`wire_with_turn_exec` for tests) →
    /// the ACP launch path is taken unchanged.
    pub(crate) pty: Option<Arc<PtySupervisor>>,
    /// Optional daemon-owned durable hook decision broker (`T-118` / `T-341`).
    pub hook_decisions: Option<Arc<crate::daemon::hook_decisions::HookDecisionBroker>>,
    /// Late-bound shared mirror of [`hook_decisions`](Self::hook_decisions) so clones captured
    /// before [`with_hook_decisions`](Self::with_hook_decisions) (such as the periodic health
    /// recovery callback) observe the attached broker.
    pub(crate) shared_hook_decisions:
        Arc<std::sync::OnceLock<Arc<crate::daemon::hook_decisions::HookDecisionBroker>>>,
    /// Late-bound slot forwarding the attached hook decision broker into the headed ACP bridge.
    headed_acp_requests:
        Option<Arc<std::sync::OnceLock<Arc<dyn super::headed_acp::HeadedRequestPort>>>>,
    /// Daemon auto-reply engine triggered on bus-turn completion (`T-954`).
    auto_reply: Option<Arc<crate::daemon::auto_reply::AutoReplyEngine>>,
    /// Live operator-configurable per-agent / per-harness memory limits and launch env (`T-661`).
    pub(crate) agent_memory: Arc<std::sync::RwLock<nexus_common::AgentMemorySettings>>,
    /// Allowlist of `nexus.db` tables explicitly registered for bounded 14-day retention pruning
    /// (`T-1866`). Undeclared tables default to `Keep` and are never auto-pruned.
    pub retention_registry: Arc<std::sync::RwLock<nexus_store::RetentionRegistry>>,
    /// Dedicated `nexus.db` plugin storage engine (writer queue + SQLite authorizer, `T-1866`).
    pub plugin_db: Option<Arc<nexus_store::PluginDbEngine>>,
    /// First-class embedded Lens store (`$NEXUS_HOME/lens/lens.db`) behind the DB-agnostic
    /// `LensStoreBackend` trait. Out of use: Nexus does not open it, so `lens.store.*` answers
    /// "not available".
    pub lens_store: Option<Arc<dyn nexus_store::LensStoreBackend>>,
    /// Daemon-resident hot plugin lifecycle manager (`T-1866` Slice 3).
    pub plugin_manager: Arc<crate::daemon::plugin_manager::PluginManager>,
    /// Extension point runtime dispatcher + core `mcp.tools` grant engine (`T-1866` Slice 4).
    pub plugin_runtime: Arc<crate::daemon::plugin_runtime::PluginRuntime>,
    /// Tells plugins what has happened, for as long as this state lives.
    plugin_hooks: Option<Arc<crate::daemon::plugin_hooks::PluginHooks>>,
    /// Core-owned pre-send hook coordinator (per-conversation serialization, chain budget, Stop cancel).
    pre_send_hooks: Option<Arc<crate::daemon::pre_send_hooks::CoreMessageHookPort>>,
    /// The plugins the bus notes accepted messages for.
    message_listeners: Arc<crate::daemon::plugin_hooks::MessageListeners>,
    /// Single core event hub feeding unified `live.subscribe` streams beside the Gateway.
    pub core_events: Arc<crate::daemon::core_events::CoreEventHub>,
    /// Live status snapshot of the daemon-supervised Gateway child (when enabled).
    pub gateway_supervisor_status:
        Arc<std::sync::RwLock<crate::daemon::gateway_supervisor::GatewaySupervisorSnapshot>>,
    /// Live status snapshot of the daemon-owned PACT recorder supervisor.
    pact_recorder_status:
        Arc<std::sync::RwLock<crate::daemon::pact_recorder::DaemonPactRecorderStatus>>,
    /// Serializes boot and hot plugin lifecycle reconciliation of the daemon PACT recorder.
    pact_recorder_reconcile_lock: Arc<tokio::sync::Mutex<()>>,
    /// Active `(config, binary_sha256)` fingerprint for the currently attached daemon PACT feeder.
    pact_recorder_active_fingerprint:
        Arc<Mutex<Option<(crate::daemon::pact_recorder::PactWriterConfig, Option<String>)>>>,
    /// Prevents hot plugin reconciliation from spawning a new PACT recorder during daemon shutdown.
    pact_recorder_shutting_down: Arc<AtomicBool>,
    /// The plugins notified when a message delivery settles.
    settled_listeners: Arc<crate::daemon::plugin_hooks::MessageListeners>,
    /// Per-boot local-operator Ed25519 proof service for `bridge.connect` and `live.command`.
    pub operator_proofs: Arc<crate::daemon::operator_proof::OperatorProofService>,
    /// In-daemon operator vendor CLI account sign-in supervisor.
    pub account_logins: Arc<crate::daemon::account_login::AccountLoginManager>,
    /// Shared live slot mirroring `plugin_runtime` into `DaemonAcpHost` and `PtySupervisor`.
    shared_plugin_runtime:
        Arc<std::sync::RwLock<Option<Arc<crate::daemon::plugin_runtime::PluginRuntime>>>>,
    /// Per-session ephemeral Ed25519 verifying key registry & root start-ticks cache (`T-1241`).
    pub session_key_proofs: Arc<crate::daemon::session_key_proof::SessionKeyProofRegistry>,
    /// Cryptographic session mint service: per-boot operator session key + Nexus-held identity
    /// mint keys + signed session mint issuance/verification (`T-1917` Slice 1).
    pub session_mints: Arc<crate::daemon::session_mint::SessionMintService>,
    /// Per-gap enforcement switches for T-1241 process identity & provenance (all OFF by default).
    pub process_identity_policy: Arc<std::sync::RwLock<crate::daemon::process_identity::ProcessIdentityPolicy>>,
    /// Thread-safe structured logger & ring buffer for `auth.identity.would_deny` and
    /// `auth.provenance.would_change` audit telemetry (`T-1241` Slice 1).
    pub process_identity_auditor: Arc<crate::daemon::process_identity::ProcessIdentityAuditor>,
}

impl AppState {
    pub(crate) fn nexus_home(&self) -> &str {
        &self.nexus_home
    }

    /// True when the daemon's supervisor currently holds an attached `nexus-proxy` route for
    /// `session` across any harness (`claude`, `codex`, `agy`, `opencode`, `hermes`, `pi`).
    pub fn has_attached_proxy_route(&self, session: &SessionId) -> bool {
        self.session_proxy_slot(session).is_some()
            || self
                .pty
                .as_ref()
                .is_some_and(|pty| pty.has_proxy_route(session))
    }

    /// Lifecycle state machine for one managed proxy slot (`Legacy` or `Generic`).
    pub fn proxy_lifecycle_for(
        &self,
        slot: crate::daemon::proxy_control::lifecycle::ProxySlot,
    ) -> &Arc<crate::daemon::proxy_control::lifecycle::ProxyLifecycle> {
        match slot {
            crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy => &self.proxy_lifecycle,
            crate::daemon::proxy_control::lifecycle::ProxySlot::Generic => {
                &self.generic_proxy_lifecycle
            }
        }
    }

    /// Record which managed proxy slot owns an attached route for `session`.
    pub fn record_session_proxy_slot(
        &self,
        session: &SessionId,
        slot: crate::daemon::proxy_control::lifecycle::ProxySlot,
    ) {
        self.session_proxy_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(session.clone(), slot);
    }

    /// Clear any recorded managed proxy slot for `session`.
    pub fn clear_session_proxy_slot(&self, session: &SessionId) {
        self.session_proxy_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(session);
    }

    /// Look up which managed proxy slot currently owns an attached route for `session`.
    pub fn session_proxy_slot(
        &self,
        session: &SessionId,
    ) -> Option<crate::daemon::proxy_control::lifecycle::ProxySlot> {
        self.session_proxy_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(session)
            .copied()
    }

    /// Assemble `AppState` from pre-built port `Arc`s and the shared store + sink. The
    /// [`AppState::wire`] helper builds the concrete services in dependency order; this constructor
    /// is the low-level seam tests use to inject mock ports.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: Arc<Store>,
        ws: WsSink,
        identity: Arc<dyn IdentityPort>,
        agent: Arc<dyn AgentTurnExecutionPort>,
        realtime: Arc<dyn DispatchPort>,
        bus: Arc<dyn BusPort>,
        search: Arc<dyn SearchPort>,
        notify: Arc<dyn NotifyPort>,
        admin: Arc<dyn AdminPort>,
        project: String,
    ) -> Self {
        let model_reporting = Arc::new(ModelReporting::new(store.clone(), Arc::new(ws.clone())));
        Self::new_with_model_reporting(
            store,
            ws,
            identity,
            agent,
            realtime,
            bus,
            search,
            notify,
            admin,
            project,
            model_reporting,
            None,
        )
    }

    /// Assemble around one captured coordinator; callers retain the same ownership authority.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new_with_model_reporting(
        store: Arc<Store>,
        ws: WsSink,
        identity: Arc<dyn IdentityPort>,
        agent: Arc<dyn AgentTurnExecutionPort>,
        realtime: Arc<dyn DispatchPort>,
        bus: Arc<dyn BusPort>,
        search: Arc<dyn SearchPort>,
        notify: Arc<dyn NotifyPort>,
        admin: Arc<dyn AdminPort>,
        project: String,
        model_reporting: Arc<ModelReporting>,
        subagents: Option<Arc<RuntimeSubagentRegistry>>,
    ) -> Self {
        let sources = SourceService::new(store.clone(), bus.clone());
        let subagents = subagents.unwrap_or_else(|| {
            Arc::new(RuntimeSubagentRegistry::with_gateway_stream(
                ws.gateway_stream_publisher(),
            ))
        });
        ws.attach_subagents(subagents.clone());
        let activity_liveness = Arc::new(
            crate::daemon::activity_liveness::ActivityLivenessTracker::new(),
        );
        let core_events = Arc::new(crate::daemon::core_events::CoreEventHub::new());
        let operator_proofs = Arc::new(
            crate::daemon::operator_proof::OperatorProofService::new(
                core_events.boot_id().to_string(),
            ),
        );
        let account_logins = Arc::new(crate::daemon::account_login::AccountLoginManager::new(
            core_events.clone(),
        ));
        ws.attach_core_events(core_events.clone());
        ws.attach_activity_liveness(activity_liveness.clone());
        subagents.attach_activity_liveness(activity_liveness.clone());
        let ws_bg_presence = ws.clone();
        subagents.set_live_change_hook(move |runtime_id, has_live| {
            ws_bg_presence.spawn_sync_background_work_presence(runtime_id, has_live);
        });
        let identity_admin =
            IdentityAdminService::new(store.clone(), Arc::new(ws.clone()), admin.clone())
                .with_subagents(subagents.clone())
                .with_turn_active_probe(ws.turn_active_probe());
        let transport_registry = TransportRegistry::new();
        let presence = PresenceWriter::new(
            store.clone(),
            Arc::new(ws.clone()),
            transport_registry.clone(),
        );
        let retention_registry = Arc::new(std::sync::RwLock::new(
            nexus_store::RetentionRegistry::new(),
        ));
        let default_nexus_home = crate::daemon::lifecycle::nexus_home();
        let plugin_manager = crate::daemon::plugin_manager::PluginManager::new(
            default_nexus_home.clone(),
            None,
            retention_registry.clone(),
        );
        plugin_manager.set_gateway_stream(ws.gateway_stream_publisher());
        let plugin_runtime = crate::daemon::plugin_runtime::PluginRuntime::new(
            plugin_manager.clone(),
            plugin_manager.worker_pool().clone(),
        );
        AppState {
            acp_channel_registry: Arc::new(super::services::acp_channel::ChannelRegistry::default()),
            acp_channel_shutdown: tokio_util::sync::CancellationToken::new(),
            acp_sessions: Arc::new(super::services::acp_session::UnsupportedAcpSessions),
            model_reporting,
            subagents,
            idle_tracker: Arc::new(crate::daemon::authoritative_idle::SessionIdleTracker::default()),
            store,
            ws,
            identity,
            agent,
            realtime,
            bus,
            search,
            notify,
            admin,
            sources,
            identity_admin,
            presence,
            project,
            nexus_home: default_nexus_home.to_string_lossy().into_owned(),
            heartbeat_ttl_ms: Config::default().heartbeat_ttl_ms,
            command_intent_retention_ms: Config::default().command_intent_retention_ms,
            reap_size_threshold_mb: Config::default().reap_size_threshold_mb,
            reap_interval_ms: crate::daemon::retention_policy::parse_reap_interval_ms(
                &Config::default().reap_interval,
            ),
            revive_on_startup: Config::default().revive_on_startup,
            startup_revive: Arc::new(startup_revive::StartupReviveCoordinator::from_config(
                &Config::default(),
            )),
            claude_catalog_cache: Arc::new(
                nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::load_or_new(
                    nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::default_path(
                        &default_nexus_home,
                    ),
                ),
            ),
            hmac_secret: String::new(),
            loop_wiring: None,
            pending_respawn_backoff: Arc::new(Mutex::new(HashMap::new())),
            prompt_retry_not_before: Arc::new(Mutex::new(HashMap::new())),
            boot_wait_prompt_holds: Arc::new(Mutex::new(HashMap::new())),
            provider_recovery_holds: Arc::new(Mutex::new(HashMap::new())),
            boot_prompt_wait_window: None,
            initial_prompt_bus_hold_timeout: None,
            compact_retry_not_before: Arc::new(Mutex::new(HashMap::new())),
            runtime_revive_gate: RuntimeReviveGate::default(),
            boot_readiness: BootReadiness::unmanaged(),
            proxy_boot_ready: Arc::new(tokio::sync::watch::channel(ProxyBootPhase::Settled).0),
            command_worker_shutting_down: Arc::new(AtomicBool::new(false)),
            shutdown_requested: Arc::new(tokio::sync::Notify::new()),
            jobs_wake: Arc::new(tokio::sync::Notify::new()),
            job_exec: Arc::new(crate::daemon::jobs_exec::JobExecutionRuntime::new()),
            presence_reconciler_shutdown: tokio_util::sync::CancellationToken::new(),
            presence_reconciler: Arc::new(Mutex::new(None)),
            setup_monitor_shutdown: tokio_util::sync::CancellationToken::new(),
            setup_monitor: Arc::new(Mutex::new(None)),
            setup_monitor_kick: Arc::new(tokio::sync::Notify::new()),
            setup_screen_active: Arc::new(Mutex::new(HashSet::new())),
            delivery_stuck_active: Arc::new(Mutex::new(HashSet::new())),
            crash_auto_resume_active: Arc::new(Mutex::new(HashSet::new())),
            stop_fence: Arc::default(),
            delivery_confirmation: Arc::new(
                crate::daemon::delivery_confirmation::DeliveryConfirmationTracker::new(),
            ),
            proxy_raw_stream: Arc::new(
                crate::daemon::proxy_control::raw_stream::RawStreamHub::new(),
            ),
            proxy_lifecycle: Arc::new(
                crate::daemon::proxy_control::lifecycle::ProxyLifecycle::new_unsupervised(
                    crate::daemon::proxy_control::policy::proxy_enabled_env(),
                ),
            ),
            generic_proxy_lifecycle: Arc::new(
                crate::daemon::proxy_control::lifecycle::ProxyLifecycle::new_unsupervised(
                    crate::daemon::proxy_control::policy::proxy_enabled_env(),
                ),
            ),
            session_proxy_slots: Arc::new(Mutex::new(HashMap::new())),
            activity_liveness,
            pending_stop_observations: Arc::new(Mutex::new(HashMap::new())),
            pending_stop_observation_seq: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            stop_error_settle_window: None,
            prompt_execution_timeout: None,
            starting_launches: Arc::new(Mutex::new(StartingLaunchRegistry::default())),
            agent_concrete: None,
            pty: None,
            hook_decisions: None,
            shared_hook_decisions: Arc::new(std::sync::OnceLock::new()),
            headed_acp_requests: None,
            auto_reply: None,
            agent_memory: Arc::new(std::sync::RwLock::new(Config::default().agent_memory)),
            retention_registry,
            plugin_db: None,
            lens_store: None,
            plugin_manager,
            shared_plugin_runtime: Arc::new(std::sync::RwLock::new(Some(plugin_runtime.clone()))),
            plugin_runtime,
            plugin_hooks: None,
            pre_send_hooks: None,
            message_listeners: Arc::default(),
            core_events,
            gateway_supervisor_status: Arc::new(std::sync::RwLock::new(
                crate::daemon::gateway_supervisor::GatewaySupervisorSnapshot::default(),
            )),
            pact_recorder_status: Arc::new(std::sync::RwLock::new(
                crate::daemon::pact_recorder::DaemonPactRecorderStatus::default(),
            )),
            pact_recorder_reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
            pact_recorder_active_fingerprint: Arc::new(Mutex::new(None)),
            pact_recorder_shutting_down: Arc::new(AtomicBool::new(false)),
            settled_listeners: Arc::default(),
            operator_proofs,
            account_logins,
            session_key_proofs: Arc::new(
                crate::daemon::session_key_proof::SessionKeyProofRegistry::new(),
            ),
            session_mints: Arc::new(
                crate::daemon::session_mint::SessionMintService::in_memory(),
            ),
            process_identity_policy: Arc::new(std::sync::RwLock::new(
                crate::daemon::process_identity::ProcessIdentityPolicy::load(
                    &crate::daemon::lifecycle::nexus_home(),
                ),
            )),
            process_identity_auditor: Arc::new(
                crate::daemon::process_identity::ProcessIdentityAuditor::new(),
            ),
        }
    }

    /// Current live health/status snapshot of the daemon-owned PACT recorder.
    pub fn daemon_pact_recorder_status(
        &self,
    ) -> crate::daemon::pact_recorder::DaemonPactRecorderStatus {
        let mut status = self
            .pact_recorder_status
            .read()
            .map(|g| g.clone())
            .unwrap_or_default();
        if let Some(feeder) = self
            .ws
            .gateway_stream_publisher()
            .and_then(|gw| gw.daemon_pact_feeder())
        {
            let acquired = feeder.is_healthy();
            status.acquired = acquired;
            status.state = if acquired {
                "running".to_string()
            } else {
                "acquiring".to_string()
            };
            status.root = Some(feeder.config().root.display().to_string());
        }
        status
    }

    fn update_pact_recorder_status(
        &self,
        next: crate::daemon::pact_recorder::DaemonPactRecorderStatus,
    ) -> bool {
        let mut guard = self
            .pact_recorder_status
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let changed = *guard != next;
        *guard = next;
        changed
    }

    /// Start, restart, or stop the daemon-owned PACT recorder to match the current
    /// `recording.pact` plugin state, `nexus.toml`, and environment without restarting the daemon.
    pub async fn reconcile_daemon_pact_recorder(
        &self,
    ) -> crate::daemon::pact_recorder::DaemonPactRecorderStatus {
        use crate::daemon::pact_recorder::{
            daemon_recorder_cutover_enabled, pact_writer_fingerprint,
            resolve_pact_writer_config_detailed, DaemonPactRecorderStatus, PactRecorderFeeder,
            PactRecorderNotConfiguredReason, PactWriterResolution,
        };

        let _guard = self.pact_recorder_reconcile_lock.lock().await;
        if self.pact_recorder_shutting_down.load(Ordering::SeqCst) {
            return self.daemon_pact_recorder_status();
        }
        let Some(gateway_stream) = self.ws.gateway_stream_publisher() else {
            let status = DaemonPactRecorderStatus {
                state: "not_configured".to_string(),
                reason: Some("gateway_stream_absent".to_string()),
                message: Some(
                    "daemon PACT recorder unavailable: gateway stream publisher is not wired"
                        .to_string(),
                ),
                root: None,
                acquired: false,
            };
            let _ = self.update_pact_recorder_status(status.clone());
            return status;
        };

        if !daemon_recorder_cutover_enabled() {
            if let Some(old) = gateway_stream.detach_daemon_pact_recorder() {
                *self
                    .pact_recorder_active_fingerprint
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()) = None;
                old.shutdown().await;
            }
            gateway_stream.set_agent_hook_superseded_by_daemon(false);
            let reason = PactRecorderNotConfiguredReason::CutoverDisabled;
            let status = DaemonPactRecorderStatus {
                state: "not_configured".to_string(),
                reason: Some(reason.as_str().to_string()),
                message: Some(reason.message().to_string()),
                root: None,
                acquired: false,
            };
            if self.update_pact_recorder_status(status.clone()) {
                tracing::info!(
                    target: "nexus::pact_recorder",
                    reason = reason.as_str(),
                    message = reason.message(),
                    "daemon-owned PACT recorder not started"
                );
            }
            return status;
        }

        match resolve_pact_writer_config_detailed(self.nexus_home_path()) {
            Ok(PactWriterResolution::Ready(writer_cfg)) => {
                let desired_fp = pact_writer_fingerprint(&writer_cfg);
                let already_matching = {
                    let current_fp = self
                        .pact_recorder_active_fingerprint
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    current_fp.as_ref() == Some(&desired_fp)
                        && gateway_stream.has_daemon_pact_recorder()
                };
                if already_matching {
                    let acquired = gateway_stream
                        .daemon_pact_feeder()
                        .is_some_and(|f| f.is_healthy());
                    let status = DaemonPactRecorderStatus {
                        state: if acquired { "running" } else { "acquiring" }.to_string(),
                        reason: None,
                        message: None,
                        root: Some(writer_cfg.root.display().to_string()),
                        acquired,
                    };
                    let _ = self.update_pact_recorder_status(status.clone());
                    return status;
                }

                // Check any currently attached feeder before replacing it.
                let previous_feeder = gateway_stream.daemon_pact_feeder();
                if let Some(ref old) = previous_feeder {
                    if old.config().root != writer_cfg.root {
                        let has_backlog = match old.spool().stats().await {
                            Ok(stats) => {
                                stats.pending_pieces > 0
                                    || stats.pending_batches > 0
                                    || old.tracked_open_turn_count() > 0
                            }
                            Err(_) => true,
                        };
                        if has_backlog {
                            let acquired = old.is_healthy();
                            let prev_root = old.config().root.display().to_string();
                            let next_root = writer_cfg.root.display().to_string();
                            let status = DaemonPactRecorderStatus {
                                state: if acquired { "running" } else { "acquiring" }.to_string(),
                                reason: Some("root_switch_deferred_pending_backlog".to_string()),
                                message: Some(format!(
                                    "deferring PACT root switch from {prev_root} to {next_root} while previous root still has pending spool backlog"
                                )),
                                root: Some(prev_root.clone()),
                                acquired,
                            };
                            if self.update_pact_recorder_status(status.clone()) {
                                tracing::warn!(
                                    target: "nexus::pact_recorder",
                                    previous_root = %prev_root,
                                    requested_root = %next_root,
                                    "deferring daemon-owned PACT recorder root switch while previous root has pending spool backlog"
                                );
                            }
                            return status;
                        }
                    }

                    // Keep `old` attached on `gateway_stream` in handoff mode so in-flight PACT
                    // turns keep writing durably into `pact-spool.db` while `old` releases
                    // `.gateway-owner.fence` and the replacement feeder starts on the same spool.
                    tracing::info!(
                        target: "nexus::pact_recorder",
                        previous_root = %old.config().root.display(),
                        "restarting daemon-owned PACT recorder after plugin or configuration change"
                    );
                    old.shutdown_for_handoff().await;
                }

                match PactRecorderFeeder::start_or_reacquire(writer_cfg.clone()).await {
                    Ok(feeder) => {
                        feeder.attach_store(self.store.clone());
                        let acquired = feeder.is_healthy();
                        let root_str = feeder.config().root.display().to_string();
                        // Atomically swap `Some(old)` -> `Some(feeder)` with zero unattached gap,
                        // then wake the new feeder's drain loop to pick up any pieces spooled
                        // during handoff.
                        gateway_stream.attach_daemon_pact_recorder(feeder.clone());
                        feeder.wake_drain();
                        if let Some(old) = previous_feeder {
                            old.cancel_handoff();
                        }
                        *self
                            .pact_recorder_active_fingerprint
                            .lock()
                            .unwrap_or_else(|p| p.into_inner()) = Some(desired_fp);
                        let status = DaemonPactRecorderStatus {
                            state: if acquired { "running" } else { "acquiring" }.to_string(),
                            reason: None,
                            message: None,
                            root: Some(root_str.clone()),
                            acquired,
                        };
                        let _ = self.update_pact_recorder_status(status.clone());
                        tracing::info!(
                            target: "nexus::pact_recorder",
                            root = %root_str,
                            acquired,
                            "daemon-owned PACT recorder feeder attached"
                        );
                        status
                    }
                    Err(error) => {
                        if let Some(old) = previous_feeder {
                            old.cancel_handoff();
                            let _ = gateway_stream.detach_daemon_pact_recorder();
                        }
                        *self
                            .pact_recorder_active_fingerprint
                            .lock()
                            .unwrap_or_else(|p| p.into_inner()) = None;
                        gateway_stream.set_agent_hook_superseded_by_daemon(false);
                        let err_msg = error.to_string();
                        let status = DaemonPactRecorderStatus {
                            state: "error".to_string(),
                            reason: Some("startup_failed".to_string()),
                            message: Some(err_msg.clone()),
                            root: Some(writer_cfg.root.display().to_string()),
                            acquired: false,
                        };
                        let _ = self.update_pact_recorder_status(status.clone());
                        tracing::error!(
                            target: "nexus::pact_recorder",
                            error = %err_msg,
                            "daemon-owned PACT recorder startup failed; leaving legacy agent_hook unsuperseded"
                        );
                        status
                    }
                }
            }
            Ok(PactWriterResolution::NotConfigured(reason)) => {
                if let Some(old) = gateway_stream.daemon_pact_feeder() {
                    old.shutdown().await;
                    let _ = gateway_stream.detach_daemon_pact_recorder();
                    *self
                        .pact_recorder_active_fingerprint
                        .lock()
                        .unwrap_or_else(|p| p.into_inner()) = None;
                    tracing::info!(
                        target: "nexus::pact_recorder",
                        reason = reason.as_str(),
                        "stopped daemon-owned PACT recorder after plugin or configuration change"
                    );
                }
                // Recording disabled or plugin not enabled/registered; block legacy Gateway writer attach.
                gateway_stream.set_agent_hook_superseded_by_daemon(true);
                let status = DaemonPactRecorderStatus {
                    state: "not_configured".to_string(),
                    reason: Some(reason.as_str().to_string()),
                    message: Some(reason.message().to_string()),
                    root: None,
                    acquired: false,
                };
                if self.update_pact_recorder_status(status.clone()) {
                    match reason {
                        PactRecorderNotConfiguredReason::PluginNotRegistered
                        | PactRecorderNotConfiguredReason::PluginDisabled => {
                            tracing::warn!(
                                target: "nexus::pact_recorder",
                                reason = reason.as_str(),
                                message = reason.message(),
                                "daemon-owned PACT recorder not started"
                            );
                        }
                        _ => {
                            tracing::info!(
                                target: "nexus::pact_recorder",
                                reason = reason.as_str(),
                                message = reason.message(),
                                "daemon-owned PACT recorder not started"
                            );
                        }
                    }
                }
                status
            }
            Err(error) => {
                if let Some(old) = gateway_stream.daemon_pact_feeder() {
                    old.shutdown().await;
                    let _ = gateway_stream.detach_daemon_pact_recorder();
                    *self
                        .pact_recorder_active_fingerprint
                        .lock()
                        .unwrap_or_else(|p| p.into_inner()) = None;
                }
                gateway_stream.set_agent_hook_superseded_by_daemon(false);
                let err_msg = error.to_string();
                let status = DaemonPactRecorderStatus {
                    state: "error".to_string(),
                    reason: Some("config_invalid".to_string()),
                    message: Some(err_msg.clone()),
                    root: None,
                    acquired: false,
                };
                if self.update_pact_recorder_status(status.clone()) {
                    tracing::error!(
                        target: "nexus::pact_recorder",
                        error = %err_msg,
                        "daemon-owned PACT recorder configuration invalid; leaving legacy agent_hook unsuperseded"
                    );
                }
                status
            }
        }
    }

    /// Gracefully detach and shut down any running daemon-owned PACT recorder on daemon exit.
    pub async fn shutdown_daemon_pact_recorder(&self) {
        self.pact_recorder_shutting_down
            .store(true, Ordering::SeqCst);
        let _guard = self.pact_recorder_reconcile_lock.lock().await;
        *self
            .pact_recorder_active_fingerprint
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = None;
        if let Some(feeder) = self
            .ws
            .gateway_stream_publisher()
            .and_then(|gw| gw.detach_daemon_pact_recorder())
        {
            feeder.shutdown().await;
        }
    }

    /// Override the upper bound on the pre-handover initial-prompt bus-delivery hold (tests).
    #[doc(hidden)]
    pub fn with_initial_prompt_bus_hold_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.initial_prompt_bus_hold_timeout = Some(timeout);
        self
    }

    pub(crate) fn initial_prompt_bus_hold_timeout(&self) -> std::time::Duration {
        self.initial_prompt_bus_hold_timeout
            .unwrap_or(nexus_agent::service::DEFAULT_INITIAL_PROMPT_BUS_HOLD_TIMEOUT)
    }

    /// Attach a [`nexus_store::LensStoreBackend`] explicitly (mainly for tests or custom backends).
    pub fn with_lens_store(mut self, store: Arc<dyn nexus_store::LensStoreBackend>) -> Self {
        self.lens_store = Some(store);
        self
    }
    /// Attach a [`nexus_store::PluginDbEngine`] explicitly (mainly for tests).
    pub fn with_plugin_db(mut self, engine: Arc<nexus_store::PluginDbEngine>) -> Self {
        self.plugin_db = Some(engine.clone());
        self.plugin_manager = crate::daemon::plugin_manager::PluginManager::new(
            std::path::PathBuf::from(&self.nexus_home),
            Some(engine),
            self.retention_registry.clone(),
        );
        self.plugin_manager
            .set_gateway_stream(self.ws.gateway_stream_publisher());
        self.plugin_runtime = crate::daemon::plugin_runtime::PluginRuntime::new(
            self.plugin_manager.clone(),
            self.plugin_manager.worker_pool().clone(),
        );
        if let Ok(mut guard) = self.shared_plugin_runtime.write() {
            *guard = Some(self.plugin_runtime.clone());
        }
        if let Some(pty) = &self.pty {
            pty.attach_plugin_runtime(self.plugin_runtime.clone());
            pty.attach_proxy_lifecycles(
                self.proxy_lifecycle.clone(),
                self.generic_proxy_lifecycle.clone(),
                self.session_proxy_slots.clone(),
            );
            pty.attach_ws_sink(self.ws.clone());
        }
        self.start_plugin_hooks();
        self
    }

    fn start_plugin_hooks(&mut self) {
        self.ws
            .attach_settled_listeners(self.settled_listeners.clone());
        self.plugin_hooks = Some(crate::daemon::plugin_hooks::PluginHooks::start(
            self.plugin_runtime.clone(),
            self.store.clone(),
            self.message_listeners.clone(),
            self.settled_listeners.clone(),
        ));
    }

    /// Attach the daemon-owned durable hook decision broker (`T-118` / `T-341`).
    pub fn with_hook_decisions(
        mut self,
        broker: Arc<crate::daemon::hook_decisions::HookDecisionBroker>,
    ) -> Self {
        broker.attach_core_events(self.core_events.clone());
        if let Some(agent) = &self.agent_concrete {
            agent.attach_acp_host(Arc::new(acp_host::DaemonAcpHost {
                store: self.store.clone(),
                broker: broker.clone(),
                nexus_home: std::path::PathBuf::from(self.nexus_home()),
                plugin_runtime: self.shared_plugin_runtime.clone(),
                pty: self.pty.clone(),
                ws: self.ws.clone(),
            }));
        }
        if let Some(pty) = &self.pty {
            pty.attach_plugin_runtime(self.plugin_runtime.clone());
            pty.attach_proxy_lifecycles(
                self.proxy_lifecycle.clone(),
                self.generic_proxy_lifecycle.clone(),
                self.session_proxy_slots.clone(),
            );
            pty.attach_ws_sink(self.ws.clone());
            if let Some(wiring) = &self.loop_wiring {
                broker.attach_delivery_bell(wiring.bell.clone());
            }
            pty.attach_hook_decisions(broker.clone());
        }
        if let Some(slot) = &self.headed_acp_requests {
            let _ = slot.set(broker.clone() as Arc<dyn super::headed_acp::HeadedRequestPort>);
        }
        broker.attach_consumer_bus_store(self.store.clone());
        broker.set_auto_approve_default_on(true);
        let _ = self.shared_hook_decisions.set(broker.clone());
        self.hook_decisions = Some(broker);
        self
    }

    pub(crate) fn request_shutdown(&self) {
        self.shutdown_requested.notify_one();
    }

    /// Wait for a validated local lifecycle request, including one received before this wait.
    pub async fn wait_for_shutdown_request(&self) {
        self.shutdown_requested.notified().await;
    }

    /// Synchronously arm the command-worker shutdown flag and background-presence fence so a
    /// `begin_shutdown` timeout awaiting `store.write_lock()` can never skip setting
    /// `command_worker_shutting_down`.
    pub fn arm_command_worker_shutdown(&self) {
        self.fence_shutdown_presence();
        self.command_worker_shutting_down
            .store(true, Ordering::Release);
        self.store.notify_command_intent_inserted();
    }

    pub(crate) async fn begin_command_worker_shutdown(&self) {
        // Publish the shutdown flag, background-writer fence, and task cancellations synchronously
        // on shutdown entry — BEFORE waiting on `store.write_lock()` — so a dead-harness probe,
        // stale tick, or `begin_shutdown` timeout cannot skip shutdown fencing.
        self.arm_command_worker_shutdown();
        {
            let _ingress_and_claim_fence = self.store.write_lock().lock_owned().await;
            self.store.notify_command_intent_inserted();
        }
        // Wait for any already-admitted presence transition (after releasing store.write_lock so
        // lock order stays presence -> write_lock) and join the cancelled background tasks.
        self.freeze_background_presence_writers_for_shutdown().await;
    }

    fn fence_shutdown_presence(&self) {
        self.presence.fence_background_offline_writers_now();
        self.presence_reconciler_shutdown.cancel();
        self.setup_monitor_shutdown.cancel();
        if let Some(wiring) = &self.loop_wiring {
            wiring.cancel_heartbeat_keeper();
        }
        self.freeze_runtimes_at_shutdown();
    }

    #[doc(hidden)]
    pub async fn freeze_background_presence_writers_for_shutdown(&self) {
        self.fence_shutdown_presence();
        let freeze_deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(750);
        let remaining = || freeze_deadline.saturating_duration_since(tokio::time::Instant::now());
        let _ = tokio::time::timeout(
            remaining(),
            self.presence.freeze_background_offline_writers(),
        )
        .await;
        if let Some(wiring) = &self.loop_wiring {
            wiring.join_heartbeat_keeper_bounded(remaining()).await;
        }
        let reconciler = self
            .presence_reconciler
            .lock()
            .expect("presence reconciler handle poisoned")
            .take();
        if let Some(mut handle) = reconciler {
            if tokio::time::timeout(remaining(), &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
        }
        let setup_monitor = self
            .setup_monitor
            .lock()
            .expect("setup monitor handle poisoned")
            .take();
        if let Some(mut handle) = setup_monitor {
            if tokio::time::timeout(remaining(), &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
        }
    }

    pub(crate) fn command_worker_is_shutting_down(&self) -> bool {
        self.command_worker_shutting_down.load(Ordering::Acquire)
    }

    /// True only when captured native input hooks are enabled (disabled on this baseline).
    pub(crate) fn captured_native_input_enabled(&self) -> bool {
        false
    }

    /// Submit one direct headless ACP prompt through the transport-written acceptance seam.
    /// The transport acquires `turn_lock` first, then calls back into this fence to acquire
    /// `store.write_lock`, check shutdown, and invoke `attempt.try_enter()` as the last leaf check.
    pub(crate) async fn submit_prompt_for_acceptance(
        &self,
        attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
        session: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> Result<(), ContractError> {
        use nexus_contracts::ports::{
            PromptAcceptanceFence, PromptAcceptanceOutcome, PromptEntryFenceGuard,
            PromptFenceDecision, PromptTransportReceipt,
        };

        struct AppPromptEntryGuard {
            _write_guard: tokio::sync::OwnedMutexGuard<()>,
            attempt: Option<crate::daemon::command_worker::PromptAttempt>,
        }

        impl PromptEntryFenceGuard for AppPromptEntryGuard {
            fn try_enter(&self) -> bool {
                self.attempt
                    .as_ref()
                    .is_none_or(|attempt| attempt.try_enter())
            }
        }

        struct AppPromptAcceptanceFence {
            store: Arc<Store>,
            session: SessionId,
            prompt_retry_not_before: Arc<Mutex<HashMap<String, std::time::Instant>>>,
            compact_retry_not_before: Arc<Mutex<HashMap<String, std::time::Instant>>>,
            command_worker_shutting_down: Arc<AtomicBool>,
            attempt: Option<crate::daemon::command_worker::PromptAttempt>,
        }

        #[async_trait::async_trait]
        impl PromptAcceptanceFence for AppPromptAcceptanceFence {
            async fn acquire_before_shutdown(&self) -> PromptFenceDecision {
                let guard = self.store.write_lock().lock_owned().await;
                if self.command_worker_shutting_down.load(Ordering::Acquire) {
                    if let Some(attempt) = &self.attempt {
                        attempt.reject_for_shutdown();
                    }
                    return PromptFenceDecision::DeferredForShutdown;
                }
                PromptFenceDecision::Armed(Box::new(AppPromptEntryGuard {
                    _write_guard: guard,
                    attempt: self.attempt.clone(),
                }))
            }

            fn notify_turn_released(&self) {
                clear_prompt_retry_hold_in(&self.prompt_retry_not_before, &self.session);
                clear_prompt_retry_hold_in(&self.compact_retry_not_before, &self.session);
                self.store.notify_command_intent_inserted();
            }
        }

        let fence: Arc<dyn PromptAcceptanceFence> = Arc::new(AppPromptAcceptanceFence {
            store: self.store.clone(),
            session: session.clone(),
            prompt_retry_not_before: self.prompt_retry_not_before.clone(),
            compact_retry_not_before: self.compact_retry_not_before.clone(),
            command_worker_shutting_down: self.command_worker_shutting_down.clone(),
            attempt: attempt.cloned(),
        });
        match self
            .agent
            .submit_prompt_for_acceptance(session, text, events, accepted_event, fence)
            .await
        {
            PromptAcceptanceOutcome::BusyDeferred => {
                if let Some(attempt) = attempt {
                    attempt.mark_busy_deferred();
                }
                Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "target ACP session turn is busy; prompt deferred".into(),
                })
            }
            PromptAcceptanceOutcome::DeferredForShutdown => Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: PROMPT_DEFERRED_FOR_SHUTDOWN.into(),
            }),
            PromptAcceptanceOutcome::RejectedBeforeWrite(error) => Err(error),
            PromptAcceptanceOutcome::Submitted(receipt) => match receipt.wait().await {
                PromptTransportReceipt::AcceptedWritten => {
                    if let Some(attempt) = attempt {
                        attempt.mark_accepted_by_transport();
                    }
                    Ok(())
                }
                PromptTransportReceipt::WriteUncertain { code, message } => {
                    Err(ContractError { code, message })
                }
            },
        }
    }

    /// First-poll entry is atomic with shutdown and the attempt deadline. No fence is retained
    /// across a Pending adapter poll; unrelated ingress and provider I/O remain independent.
    pub(crate) async fn prompt_entry_before_shutdown<F, T>(
        &self,
        attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
        future: F,
    ) -> Result<T, ContractError>
    where
        F: std::future::Future<Output = Result<T, ContractError>>,
    {
        let guard = self.store.write_lock().lock_owned().await;
        if self.command_worker_is_shutting_down() {
            if let Some(attempt) = attempt {
                attempt.reject_for_shutdown();
            }
            return Err(ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: PROMPT_DEFERRED_FOR_SHUTDOWN.into(),
            });
        }
        let mut first_poll_guard = Some(guard);
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|cx| {
            if let Some(guard) = first_poll_guard.take() {
                if attempt.is_some_and(|attempt| !attempt.try_enter()) {
                    return std::task::Poll::Ready(Err(ContractError {
                        code: nexus_contracts::codes::DELIVERY_UNCERTAIN,
                        message: "prompt attempt closed before adapter entry".into(),
                    }));
                }
                let result = future.as_mut().poll(cx);
                drop(guard);
                result
            } else {
                future.as_mut().poll(cx)
            }
        })
        .await
    }

    /// Heartbeat freshness window used by daemon-side stale-session reapers.
    pub(crate) fn heartbeat_ttl_ms(&self) -> i64 {
        self.heartbeat_ttl_ms
    }

    /// Retention window for terminal command-intent queue rows.
    pub(crate) fn command_intent_retention_ms(&self) -> i64 {
        self.command_intent_retention_ms
    }

    /// Store size threshold that can trigger operational retention ahead of the normal interval.
    pub(crate) fn reap_size_threshold_mb(&self) -> i64 {
        self.reap_size_threshold_mb
    }

    /// Minimum interval between scheduled operational retention passes.
    pub(crate) fn reap_interval_ms(&self) -> i64 {
        self.reap_interval_ms
    }

    /// Build the full production wiring from a migrated [`Store`] + [`Config`]: every concrete
    /// service in dependency order, each behind its port `Arc`, sharing one store and one
    /// shared [`EventSink`]. Uses the built-in adapter registry plus Claude/Codex (wired at
    /// the composition root). Returns the assembled `AppState`. Tests that need the hermetic
    /// `MockAdapter` use [`AppState::wire_with_registry`].
    pub fn wire(store: Arc<Store>, config: &Config) -> Self {
        let mut registry = nexus_agent::AdapterRegistry::with_builtins();
        nexus_harness_antigravity::register(&mut registry);
        nexus_harness_claude::register(&mut registry);
        nexus_harness_codex::register(&mut registry);
        crate::spawn_spec::install_spawn_specs(&mut registry);
        Self::wire_with_registry(store, config, registry)
    }

    /// Like [`AppState::wire`] but with a caller-supplied [`nexus_agent::AdapterRegistry`] — used by
    /// the acceptance suite to register a hermetic `MockAdapter` for the harness it drives, while
    /// reusing the **identical** production wiring (including the launch/register loop wiring). This
    /// is the seam that lets `core/tests/` boot a real in-test daemon with the mock adapter.
    pub fn wire_with_registry(
        store: Arc<Store>,
        config: &Config,
        registry: nexus_agent::AdapterRegistry,
    ) -> Self {
        Self::wire_with_registry_and_gateway_stream(store, config, registry, None)
    }

    /// The registry wiring with an optional canonical Gateway publisher. All services share the
    /// same WsSink and model coordinator; no second projection or observer pipeline is created.
    pub fn wire_with_registry_and_gateway_stream(
        store: Arc<Store>,
        config: &Config,
        registry: nexus_agent::AdapterRegistry,
        gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    ) -> Self {
        use nexus_agent::Agent;
        use nexus_identity::Identity;

        // Broadcast buffer per local observer. Sized to absorb bursty turns (a fast harness can emit
        // dozens of `session/update` chunks in a few ms — observed codex bursts of 30+ in 3ms) plus
        // many agents streaming at once, so a momentarily-behind observer doesn't trip
        // `RecvError::Lagged` (which silently SKIPS missed events → "dropped" stream).
        let mut ws = WsSink::new(16_384, Some(store.clone()))
            .with_child_stream_bounds(store.configure_child_stream_bounds(
                nexus_store::repos::ChildStreamBounds::from(config),
            ));
        if let Some(gateway_stream) = gateway_stream {
            ws = ws.with_gateway_stream(gateway_stream);
        }
        let events: Arc<dyn EventSink> = Arc::new(ws.clone());

        // identity (built here so it can be shared with the concrete `Agent` service)
        let model_reporting = Arc::new(ModelReporting::new(store.clone(), events.clone()));
        let identity_svc = Arc::new(Identity::new_with_runtime_activation(
            store.clone(),
            events.clone(),
            config,
            model_reporting.clone(),
        ));
        let identity: Arc<dyn IdentityPort> = identity_svc.clone();

        // agent (ACP) — the concrete service IS the turn executor on this path.
        let agent_memory = Arc::new(std::sync::RwLock::new(config.agent_memory.clone()));
        let agent_svc = Arc::new(
            Agent::new(registry, identity.clone(), events.clone())
                .with_acp_session_creation(acp_creation_policy())
                .with_native_authentication_policy(acp_authentication_policy())
                .with_agent_memory(agent_memory),
        );
        let agent: Arc<dyn AgentTurnExecutionPort> = agent_svc.clone();

        // Assemble the shared body around the ACP agent as the turn-exec, keeping `agent_concrete`
        // so the launch orchestration can open/bind ACP sessions.
        let state = Self::wire_shared(
            store,
            config,
            ws,
            events,
            identity,
            agent,
            Some(agent_svc),
            None,
            None,
            model_reporting,
            None,
        );
        state.spawn_boot_respawn();
        state
    }

    /// Like [`AppState::wire_with_registry`] but substitutes a caller-supplied
    /// [`AgentTurnExecutionPort`] (e.g. the PTY-native [`crate::daemon::PtyTransport`]) for the ACP
    /// `Agent` service — the ONE swap of the PTY-native harness path. The SAME `LoopWiring` (shared
    /// `bell`/`registry`, the drain loop), bus, realtime, identity, and store are built exactly as in
    /// `wire_with_registry`; `turn_exec` is used everywhere the ACP `agent` port was: `self.agent`,
    /// `admin`'s agent arg, and `loop_wiring.turn_exec`. The `nexus_agent::Agent` ACP service is NOT
    /// built (the transport replaces it), so `agent_concrete` is `None` — launch falls back to the
    /// bare `AgentTurnExecutionPort::launch` (PTY launch is `PtySupervisor`'s job), but the
    /// register/wake → bus → drain → `inject_turn` delivery path is fully wired.
    pub fn wire_with_turn_exec(
        store: Arc<Store>,
        config: &Config,
        turn_exec: Arc<dyn AgentTurnExecutionPort>,
    ) -> Self {
        use nexus_identity::Identity;

        let ws = WsSink::new(16_384, Some(store.clone()))
            .with_child_stream_bounds(store.configure_child_stream_bounds(
                nexus_store::repos::ChildStreamBounds::from(config),
            ));
        let events: Arc<dyn EventSink> = Arc::new(ws.clone());

        let model_reporting = Arc::new(ModelReporting::new(store.clone(), events.clone()));
        let identity_svc = Arc::new(Identity::new_with_runtime_activation(
            store.clone(),
            events.clone(),
            config,
            model_reporting.clone(),
        ));
        let identity: Arc<dyn IdentityPort> = identity_svc.clone();

        // No ACP `Agent` service — the supplied `turn_exec` IS the executor and `agent_concrete` is
        // None (launch falls back to the bare port; PTY launch lives in PtySupervisor).
        let state = Self::wire_shared(
            store,
            config,
            ws,
            events,
            identity,
            turn_exec,
            None,
            None,
            None,
            model_reporting,
            None,
        );
        state.spawn_boot_respawn();
        state
    }

    /// The PTY-native daemon wiring: own a [`PtySupervisor`] (headed path) AND the ACP [`Agent`]
    /// service (headless path), both mounted behind a [`RoutingTurnExec`] so a single daemon serves
    /// both launch modes. The `RoutingTurnExec` dispatches each turn by `PtyTransport::is_bound`:
    /// PTY-bound sessions go to the supervisor's transport; unbound sessions go to the ACP agent.
    ///
    /// CRITICAL: the ACP `Agent` is built with the SAME `events` (`WsSink`) as the rest of the
    /// assembly — so a headless agent's `relay_turn` streams to the same sink the tailer/web read.
    /// A second `WsSink` would orphan headless agent replies; they'd never reach the web console.
    ///
    /// Used by the daemon binary and integration coverage. `wire_with_turn_exec` is preserved for
    /// callers that supply a custom turn executor
    /// with no ACP agent (e.g. the hermetic `FakeTransport` acceptance-test path).
    pub fn wire_pty(store: Arc<Store>, config: &Config) -> Self {
        Self::wire_pty_with_gateway_stream(store, config, None)
    }

    pub(crate) fn allow_interrupt_now(&self, session: &SessionId) -> bool {
        self.pty
            .as_ref()
            .is_none_or(|pty| pty.allow_interrupt_now(session))
    }

    pub(crate) fn stop_fence(&self) -> &Arc<SessionStopFence> {
        &self.stop_fence
    }

    pub(crate) fn cancel_pre_send_hooks_for_session(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) {
        if let Some(hooks) = &self.pre_send_hooks {
            hooks.cancel_for_agent(Some(session_id), agent_id, name);
        }
    }

    pub(crate) fn begin_session_stop_with_identity(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) -> StopFenceGuard {
        self.cancel_pre_send_hooks_for_session(session_id, agent_id, name);
        self.stop_fence.begin(session_id);
        StopFenceGuard {
            fence: self.stop_fence.clone(),
            session_id: session_id.to_string(),
            store: self.store.clone(),
            is_restart: false,
        }
    }

    pub(crate) fn begin_session_stop(&self, session_id: &str) -> StopFenceGuard {
        if let Some(hooks) = &self.pre_send_hooks {
            hooks.cancel_for_agent(Some(session_id), None, None);
            let hooks = hooks.clone();
            let store = self.store.clone();
            let sid = SessionId(session_id.to_string());
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if let Ok(Some(row)) = Sessions::new(&store).find_by_session_id(&sid).await {
                        hooks.cancel_for_agent(
                            Some(&sid.0),
                            row.agent_id.as_deref(),
                            row.name.as_deref(),
                        );
                    }
                });
            }
        }
        self.stop_fence.begin(session_id);
        StopFenceGuard {
            fence: self.stop_fence.clone(),
            session_id: session_id.to_string(),
            store: self.store.clone(),
            is_restart: false,
        }
    }

    /// Hold a non-destructive restart fence across teardown and respawn: blocks new prompt claims
    /// and defers in-flight deliveries before native writes without bumping the Stop epoch or
    /// dropping queued mail. An operator Stop always takes precedence if both overlap.
    pub(crate) fn begin_session_restart_fence(&self, session_id: &str) -> StopFenceGuard {
        self.stop_fence.begin_restart(session_id);
        StopFenceGuard {
            fence: self.stop_fence.clone(),
            session_id: session_id.to_string(),
            store: self.store.clone(),
            is_restart: true,
        }
    }

    #[doc(hidden)]
    pub fn begin_session_restart_fence_for_test(&self, session_id: &str) -> impl Drop + Send + Sync + 'static {
        self.begin_session_restart_fence(session_id)
    }

    #[doc(hidden)]
    pub fn begin_session_stop_for_test(&self, session_id: &str) -> impl Drop + Send + Sync + 'static {
        self.begin_session_stop(session_id)
    }

    #[doc(hidden)]
    pub fn stop_fence_snapshot_for_test(
        &self,
        session_id: &str,
        claimed_epoch: u64,
    ) -> (Option<u64>, bool, bool, bool) {
        (
            self.stop_fence.epoch_if_idle(session_id),
            self.stop_fence.in_flight_sessions().iter().any(|s| s == session_id),
            self.stop_fence.was_interrupted_since(session_id, claimed_epoch),
            self.stop_fence.should_defer_for_restart(session_id, claimed_epoch),
        )
    }

    #[doc(hidden)]
    pub fn stop_fence_epoch_for_test(&self, session_id: &str) -> u64 {
        self.stop_fence.epoch(session_id)
    }

    #[doc(hidden)]
    pub fn stop_fence_in_flight_sessions_for_test(&self) -> Vec<String> {
        self.stop_fence.in_flight_sessions()
    }

    #[doc(hidden)]
    pub fn stop_fence_restarting_sessions_for_test(&self) -> Vec<String> {
        self.stop_fence.restarting_sessions()
    }

    #[doc(hidden)]
    pub fn stop_fence_is_restarting_for_test(&self, session_id: &str) -> bool {
        self.stop_fence.is_restarting(session_id)
    }

    /// A retried Lens prompt for `session` is claimed no sooner than `until` (never shortened).
    pub(crate) fn hold_prompt_retry(&self, session: String, until: std::time::Instant) {
        let mut held = self.prompt_retry_not_before.lock().unwrap();
        let at = held.entry(session).or_insert(until);
        if *at < until {
            *at = until;
        }
    }

    /// Clear any pending Lens prompt or compact retry backoff hold for `session` so a held
    /// command can be claimed immediately (for example as soon as a setup screen clears or an
    /// operator clicks Retry).
    pub fn clear_prompt_retry_hold(&self, session: &SessionId) {
        clear_prompt_retry_hold_in(&self.prompt_retry_not_before, session);
        clear_prompt_retry_hold_in(&self.compact_retry_not_before, session);
        self.boot_wait_prompt_holds.lock().unwrap().remove(&session.0);
        let removed_provider_hold = self
            .provider_recovery_holds
            .lock()
            .unwrap()
            .remove(&session.0)
            .is_some();
        if removed_provider_hold {
            self.store.notify_command_intent_inserted();
        }
    }

    /// Hold a session's requeued `pending` prompt until an event-driven provider recovery signal
    /// arrives (zero timer). Must be called BEFORE updating `command_intents` to `pending` so the
    /// prompt worker cannot race to claim it before the hold is installed.
    pub fn hold_prompt_for_provider_recovery(
        &self,
        session_id: String,
        hold: ProviderRecoveryHold,
    ) {
        self.provider_recovery_holds
            .lock()
            .unwrap()
            .insert(session_id, hold);
    }

    /// Remove a provisional provider recovery hold without waking ingress (e.g. when no eligible
    /// prompt row existed to requeue).
    pub fn cancel_provider_recovery_hold(&self, session_id: &str) {
        self.provider_recovery_holds
            .lock()
            .unwrap()
            .remove(session_id);
    }

    /// Inspect an active provider recovery hold for a session, if any.
    pub fn provider_recovery_hold_for_session(
        &self,
        session_id: &str,
    ) -> Option<ProviderRecoveryHold> {
        self.provider_recovery_holds
            .lock()
            .unwrap()
            .get(session_id)
            .cloned()
    }

    /// Event-driven release of provider recovery holds when a successful provider call
    /// (`usage_observed` 2xx) or explicit `provider_healthy` signal arrives. Wakes the prompt
    /// worker immediately whenever at least one session is released.
    pub fn release_provider_recovery_holds(
        &self,
        session_id: Option<&str>,
        provider: Option<&str>,
        account_ref: Option<&str>,
    ) -> Vec<String> {
        let norm_sid = session_id.map(str::trim).filter(|s| !s.is_empty());
        let norm_provider = provider.map(str::trim).filter(|s| !s.is_empty());
        let norm_account = account_ref.map(str::trim).filter(|s| !s.is_empty());

        let mut released = Vec::new();
        {
            let mut holds = self.provider_recovery_holds.lock().unwrap();
            holds.retain(|held_sid, hold| {
                let sid_matches = norm_sid.is_some_and(|sid| sid == held_sid);
                let provider_matches = norm_provider.is_some_and(|p| {
                    hold.provider
                        .as_deref()
                        .is_some_and(|hp| hp.eq_ignore_ascii_case(p))
                });
                let account_matches = !hold.scope_account_only
                    || match (hold.account_ref.as_deref(), norm_account) {
                        (Some(ha), Some(na)) => ha == na,
                        (None, _) => true,
                        (Some(_), None) => sid_matches,
                    };
                let should_release = sid_matches || (provider_matches && account_matches);
                if should_release {
                    released.push(held_sid.clone());
                    false
                } else {
                    true
                }
            });
        }
        if !released.is_empty() {
            self.store.notify_command_intent_inserted();
        }
        released
    }

    /// Minimum time a prompt targeting a known-but-booting agent session waits in `pending`
    /// state before failing (default 30 seconds, overridable for tests).
    pub(crate) fn boot_prompt_wait_window(&self) -> std::time::Duration {
        if let Some(window) = self.boot_prompt_wait_window {
            return window;
        }
        std::env::var("NEXUS_BOOT_PROMPT_WAIT_MS")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .map(std::time::Duration::from_millis)
            .unwrap_or_else(|| std::time::Duration::from_secs(30))
    }

    #[doc(hidden)]
    pub fn with_boot_prompt_wait_window(mut self, window: std::time::Duration) -> Self {
        self.boot_prompt_wait_window = Some(window);
        self
    }

    /// Hold a boot-waiting exact-session prompt until `until` OR until `runtime_activated`
    /// advances past `ready_epoch` (whichever happens first).
    pub(crate) fn hold_boot_wait_prompt(
        &self,
        session: String,
        until: std::time::Instant,
        ready_epoch: u64,
    ) {
        if self.store.events().runtime_activated().epoch() != ready_epoch {
            return;
        }
        let mut held = self.boot_wait_prompt_holds.lock().unwrap();
        held.insert(session, (until, ready_epoch));
    }

    /// Maximum time a prompt targeting an active `returnWhenStarting` launch waits in `pending`
    /// state before failing. Defaults to 120 seconds (aligned with the slow headless ACP boot
    /// ceiling), while still honoring explicit test overrides and `NEXUS_BOOT_PROMPT_WAIT_MS`.
    pub(crate) fn starting_launch_prompt_wait_window(&self) -> std::time::Duration {
        if let Some(window) = self.boot_prompt_wait_window {
            return window;
        }
        std::env::var("NEXUS_BOOT_PROMPT_WAIT_MS")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .map(std::time::Duration::from_millis)
            .unwrap_or_else(|| std::time::Duration::from_secs(120))
    }

    pub(crate) fn mark_launch_starting(
        &self,
        session: &SessionId,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) -> u64 {
        let mut reg = self.starting_launches.lock().unwrap();
        reg.mark_starting(
            session.clone(),
            agent_id.map(str::to_string),
            name.map(str::to_string),
        )
    }

    pub(crate) fn mark_launch_ready(&self, session: &SessionId) {
        {
            let mut reg = self.starting_launches.lock().unwrap();
            reg.clear(session, None, None);
        }
        {
            let mut held = self.boot_wait_prompt_holds.lock().unwrap();
            held.remove(&session.0);
        }
        self.store.events().runtime_activated().signal();
        self.store.notify_command_intent_inserted();
    }

    pub(crate) fn mark_launch_ready_if_gen(&self, session: &SessionId, launch_gen: u64) -> bool {
        let cleared = {
            let mut reg = self.starting_launches.lock().unwrap();
            reg.clear_if_generation(session, launch_gen)
        };
        if !cleared {
            return false;
        }
        {
            let mut held = self.boot_wait_prompt_holds.lock().unwrap();
            held.remove(&session.0);
        }
        self.store.events().runtime_activated().signal();
        self.store.notify_command_intent_inserted();
        true
    }

    pub(crate) fn mark_launch_failed(&self, session: &SessionId, error: String) {
        {
            let mut reg = self.starting_launches.lock().unwrap();
            reg.mark_failed(session, error);
        }
        {
            let mut held = self.boot_wait_prompt_holds.lock().unwrap();
            held.remove(&session.0);
        }
        self.store.events().runtime_activated().signal();
        self.store.notify_command_intent_inserted();
    }

    pub(crate) fn mark_launch_failed_if_gen(
        &self,
        session: &SessionId,
        launch_gen: u64,
        error: String,
    ) -> bool {
        let updated = {
            let mut reg = self.starting_launches.lock().unwrap();
            reg.mark_failed_if_generation(session, launch_gen, error)
        };
        if !updated {
            return false;
        }
        {
            let mut held = self.boot_wait_prompt_holds.lock().unwrap();
            held.remove(&session.0);
        }
        self.store.events().runtime_activated().signal();
        self.store.notify_command_intent_inserted();
        true
    }

    pub(crate) fn clear_launch_state_if_gen(&self, session: &SessionId, launch_gen: u64) -> bool {
        let cleared = {
            let mut reg = self.starting_launches.lock().unwrap();
            reg.clear_if_generation(session, launch_gen)
        };
        if cleared {
            let mut held = self.boot_wait_prompt_holds.lock().unwrap();
            held.remove(&session.0);
        }
        cleared
    }

    pub(crate) fn clear_failed_launch_state(
        &self,
        session: &SessionId,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) {
        let still_starting = {
            let mut reg = self.starting_launches.lock().unwrap();
            reg.clear_failed_only(session, agent_id, name)
        };
        if !still_starting {
            let mut held = self.boot_wait_prompt_holds.lock().unwrap();
            held.remove(&session.0);
        }
    }

    pub(crate) fn clear_launch_state(
        &self,
        session: &SessionId,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) {
        {
            let mut reg = self.starting_launches.lock().unwrap();
            reg.clear(session, agent_id, name);
        }
        {
            let mut held = self.boot_wait_prompt_holds.lock().unwrap();
            held.remove(&session.0);
        }
    }

    pub(crate) fn starting_launch_state(&self, session: &SessionId) -> Option<StartingLaunchState> {
        self.starting_launches
            .lock()
            .unwrap()
            .get_by_session(session)
    }

    pub(crate) fn starting_launch_state_for_target(
        &self,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) -> Option<(SessionId, StartingLaunchState)> {
        self.starting_launches
            .lock()
            .unwrap()
            .get_by_target(agent_id, name)
    }

    /// A retried `harness.compact` command for `session` is claimed no sooner than `until`.
    pub(crate) fn hold_compact_retry(&self, session: String, until: std::time::Instant) {
        let mut held = self.compact_retry_not_before.lock().unwrap();
        let at = held.entry(session).or_insert(until);
        if *at < until {
            *at = until;
        }
    }

    /// Sessions whose retried `harness.compact` command is still within its backoff window.
    pub(crate) fn compact_retry_held_sessions(&self) -> Vec<String> {
        let now = std::time::Instant::now();
        let mut held = self.compact_retry_not_before.lock().unwrap();
        held.retain(|_, until| *until > now);
        held.keys().cloned().collect()
    }

    /// Remaining duration until the earliest pending `harness.compact` retry backoff expires.
    pub(crate) fn next_compact_retry_hold_remaining(&self) -> Option<std::time::Duration> {
        let now = std::time::Instant::now();
        let mut held = self.compact_retry_not_before.lock().unwrap();
        if held.is_empty() {
            return None;
        }
        let earliest = held
            .values()
            .min()
            .map(|until| until.saturating_duration_since(now));
        held.retain(|_, until| *until > now);
        earliest
    }

    /// Wake the proactive setup-screen monitor immediately (e.g. after boot/adopt, headed launch
    /// or revive, `SessionStart`, or setup-deferred prompt).
    pub(crate) fn kick_setup_monitor(&self) {
        self.setup_monitor_kick.notify_one();
    }

    /// Sessions whose retried Lens prompt is still within its backoff (expired ones dropped).
    pub(crate) fn prompt_retry_held_sessions(&self) -> Vec<String> {
        let now = std::time::Instant::now();
        let ready_epoch = self.store.events().runtime_activated().epoch();
        let mut sessions = {
            let mut held = self.prompt_retry_not_before.lock().unwrap();
            held.retain(|_, until| *until > now);
            held.keys().cloned().collect::<Vec<_>>()
        };
        let mut boot_held = self.boot_wait_prompt_holds.lock().unwrap();
        boot_held.retain(|_, (until, epoch)| *until > now && *epoch == ready_epoch);
        for session in boot_held.keys() {
            if !sessions.contains(session) {
                sessions.push(session.clone());
            }
        }
        let provider_held = self.provider_recovery_holds.lock().unwrap();
        for session in provider_held.keys() {
            if !sessions.contains(session) {
                sessions.push(session.clone());
            }
        }
        sessions
    }

    /// Remaining duration until the earliest pending prompt retry backoff expires, if any.
    /// Returns `Some(Duration::ZERO)` if a hold was still recorded and just expired so the
    /// prompt worker retries immediately instead of falling back to an idle poll.
    pub fn next_prompt_retry_hold_remaining(&self) -> Option<std::time::Duration> {
        let now = std::time::Instant::now();
        let ready_epoch = self.store.events().runtime_activated().epoch();
        let earliest_retry = {
            let mut held = self.prompt_retry_not_before.lock().unwrap();
            if held.is_empty() {
                None
            } else {
                let earliest = held
                    .values()
                    .min()
                    .map(|until| until.saturating_duration_since(now));
                held.retain(|_, until| *until > now);
                earliest
            }
        };
        let earliest_boot = {
            let mut boot_held = self.boot_wait_prompt_holds.lock().unwrap();
            if boot_held.is_empty() {
                None
            } else {
                let earliest = boot_held
                    .values()
                    .map(|(until, epoch)| {
                        if *epoch != ready_epoch {
                            std::time::Duration::ZERO
                        } else {
                            until.saturating_duration_since(now)
                        }
                    })
                    .min();
                boot_held.retain(|_, (until, epoch)| *until > now && *epoch == ready_epoch);
                earliest
            }
        };
        match (earliest_retry, earliest_boot) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    #[doc(hidden)]
    pub fn is_prompt_retry_held(&self, session: &SessionId) -> bool {
        let now = std::time::Instant::now();
        let ready_epoch = self.store.events().runtime_activated().epoch();
        let retry_held = {
            let mut held = self.prompt_retry_not_before.lock().unwrap();
            held.retain(|_, until| *until > now);
            held.contains_key(&session.0)
        };
        if retry_held {
            return true;
        }
        let mut boot_held = self.boot_wait_prompt_holds.lock().unwrap();
        boot_held.retain(|_, (until, epoch)| *until > now && *epoch == ready_epoch);
        if boot_held.contains_key(&session.0) {
            return true;
        }
        self.provider_recovery_holds
            .lock()
            .unwrap()
            .contains_key(&session.0)
    }

    #[doc(hidden)]
    pub fn is_setup_screen_tracked(&self, session: &SessionId) -> bool {
        self.setup_screen_active.lock().unwrap().contains(session)
    }

    #[doc(hidden)]
    pub fn dispatch_agent_state(&self, session: &SessionId) -> Option<nexus_dispatch::AgentState> {
        self.loop_wiring
            .as_ref()
            .map(|wiring| wiring.registry.get(session))
    }

    /// An allowed interrupt was not sent: its repeat cooldown is given back.
    pub(crate) fn refund_interrupt(&self, session: &SessionId) {
        if let Some(pty) = self.pty.as_ref() {
            pty.refund_interrupt(session);
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn wire_pty_with_registry(
        store: Arc<Store>,
        config: &Config,
        registry: nexus_agent::AdapterRegistry,
    ) -> Self {
        Self::wire_pty_inner(store, config, None, registry, None, false, false)
    }

    /// Production PTY-native wiring with an optional daemon-to-gateway stream publisher. Tests and
    /// non-gateway seams use [`AppState::wire_pty`]; the daemon binary passes a publisher so
    /// `WsSink` can push live frames after stream-store append ids are allocated.
    pub fn wire_pty_with_gateway_stream(
        store: Arc<Store>,
        config: &Config,
        gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    ) -> Self {
        Self::wire_pty_with_gateway_stream_and_hook_decisions(store, config, gateway_stream, None)
    }

    /// Production PTY-native wiring with an optional daemon-to-gateway stream publisher AND
    /// pre-boot durable [`HookDecisionBroker`](crate::daemon::hook_decisions::HookDecisionBroker).
    ///
    /// Attaches the broker to `AppState` and `PtySupervisor` BEFORE [`Self::spawn_boot_respawn`]
    /// starts boot adoption/revive so adopted headed runtimes and revived app-server runtimes
    /// observe the live broker from the first millisecond of daemon boot.
    pub fn wire_pty_with_gateway_stream_and_hook_decisions(
        store: Arc<Store>,
        config: &Config,
        gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
        hook_decisions: Option<Arc<crate::daemon::hook_decisions::HookDecisionBroker>>,
    ) -> Self {
        Self::wire_pty_inner(
            store,
            config,
            gateway_stream,
            Self::wire_pty_default_registry(),
            hook_decisions,
            false,
            false,
        )
    }

    /// Production daemon boot wiring with an optional proxy-boot readiness gate.
    ///
    /// Always arms the boot-time plugin storage-migration barrier (even when `wait_for_proxy_boot`
    /// is `false`). When `wait_for_proxy_boot` is `true`, boot adoption and startup revive wait
    /// (bounded) until [`Self::mark_proxy_boot_settled`] is called after the proxy supervisor
    /// completes its initial readiness check, while [`Self::wait_for_runtime_identity_ready`]
    /// still unblocks immediately once directory restoration finishes.
    pub fn wire_pty_for_daemon_boot(
        store: Arc<Store>,
        config: &Config,
        gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
        hook_decisions: Option<Arc<crate::daemon::hook_decisions::HookDecisionBroker>>,
        wait_for_proxy_boot: bool,
    ) -> Self {
        Self::wire_pty_inner(
            store,
            config,
            gateway_stream,
            Self::wire_pty_default_registry(),
            hook_decisions,
            wait_for_proxy_boot,
            true,
        )
    }

    fn wire_pty_default_registry() -> nexus_agent::AdapterRegistry {
        let mut registry = nexus_agent::AdapterRegistry::with_builtins();
        nexus_harness_antigravity::register(&mut registry);
        nexus_harness_claude::register(&mut registry);
        nexus_harness_codex::register(&mut registry);
        crate::spawn_spec::install_spawn_specs(&mut registry);
        registry
    }

    fn wire_pty_inner(
        store: Arc<Store>,
        config: &Config,
        gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
        registry: nexus_agent::AdapterRegistry,
        hook_decisions: Option<Arc<crate::daemon::hook_decisions::HookDecisionBroker>>,
        wait_for_proxy_boot: bool,
        arm_boot_migrations: bool,
    ) -> Self {
        use nexus_agent::Agent;
        use nexus_identity::Identity;

        // Fixed operator-owned startup authority, never a launch or channel override.
        let headed_acp_setting = match std::env::var("NEXUS_ACP_HEADED_CODEX") {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotPresent) => None,
            Err(_) => panic!("NEXUS_ACP_HEADED_CODEX must be valid UTF-8"),
        };
        // Same fixed startup authority for the harness-neutral headed terminal bridge.
        let headed_terminal_acp = {
            let value = match std::env::var(super::headed_acp::SETTING) {
                Ok(value) => Some(value),
                Err(std::env::VarError::NotPresent) => None,
                Err(_) => panic!("NEXUS_ACP_HEADED_TERMINAL must be valid UTF-8"),
            };
            super::headed_acp::HeadedAcpPolicy::from_setting(value.as_deref())
                .unwrap_or_else(|error| panic!("{error}"))
        };

        // (1) Build the shared event sink + identity ONCE — every service in the assembly, including
        // the ACP Agent, shares these exact instances. Do NOT build a second WsSink.
        let mut ws = WsSink::new(16_384, Some(store.clone()))
            .with_child_stream_bounds(store.configure_child_stream_bounds(
                nexus_store::repos::ChildStreamBounds::from(config),
            ));
        if let Some(gateway_stream) = gateway_stream {
            ws = ws.with_gateway_stream(gateway_stream);
        }
        let gateway_stream_publisher = ws.gateway_stream_publisher();
        let events: Arc<dyn EventSink> = Arc::new(ws.clone());
        let model_reporting = Arc::new(ModelReporting::new(store.clone(), events.clone()));
        let identity_svc = Arc::new(Identity::new_with_runtime_activation(
            store.clone(),
            events.clone(),
            config,
            model_reporting.clone(),
        ));
        let identity: Arc<dyn IdentityPort> = identity_svc.clone();

        // (2) Build the ACP Agent with the SAME events sink + live agent memory RwLock so headless
        // agent replies stream to the same WsSink and share live memory settings with PtySupervisor.
        let agent_memory = Arc::new(std::sync::RwLock::new(config.agent_memory.clone()));
        let agent_svc = Arc::new(
            Agent::new(registry, identity.clone(), events.clone())
                .with_acp_session_creation(acp_creation_policy())
                .with_native_authentication_policy(acp_authentication_policy())
                .with_agent_memory(agent_memory.clone()),
        );

        // (3) Build the PTY supervisor and share its runtime-subagent registry + agent memory RwLock.
        let supervisor = Arc::new(
            PtySupervisor::with_runtime_store_and_gateway_stream(
                store.clone(),
                gateway_stream_publisher.clone(),
            )
            .with_agent_memory(agent_memory)
            .with_nexus_home(
                std::path::Path::new(&config.db_path)
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map(std::path::Path::to_path_buf)
                    .unwrap_or_else(nexus_common::resolve_nexus_home),
            ),
        );
        let subagents = supervisor.subagents();

        // (4) Wrap all three backends in a RoutingTurnExec routed through the daemon-internal
        // ACP session port (headed Claude/agy/Hermes via headed_acp, headed OpenCode via its
        // native bridge, headed Codex via CodexAcpSessionPort, headless via native ACP; owners
        // without ACP are refused with no raw PTY fallback).
        let headed_acp_requests = Arc::new(std::sync::OnceLock::new());
        let routing_turn_exec = Arc::new(
            crate::daemon::routing_turn_exec::RoutingTurnExec::new(
                supervisor.codex_transport(),
                supervisor.transport(),
                agent_svc.clone(),
            )
            .with_supervisor(supervisor.clone())
            .with_identity(identity.clone())
            .with_daemon_acp_sessions(
                agent_svc.clone(),
                gateway_stream_publisher.clone(),
                headed_acp_requests.clone(),
            ),
        );
        let codex_setup_hook_slot = routing_turn_exec.codex_setup_hook_slot();
        let sign_in_hook_slot = routing_turn_exec.sign_in_hook_slot();
        let turn_exec: Arc<dyn AgentTurnExecutionPort> = routing_turn_exec;
        // Live protocol attachment follows the same existing headed ownership, independently of
        // legacy text delivery. Bound-but-unsupported never starts a hidden headless backend.
        let priority = supervisor.codex_transport();
        // This existing native bridge is an explicit priority owner, denied by default.
        // Native legacy approval mode is NOT authority to expose ACP control.
        let codex_acp = supervisor
            .codex_transport()
            .acp_session_port_from_setting(headed_acp_setting.as_deref())
            .expect("invalid trusted headed ACP startup setting");
        let acp_sessions = Arc::new(
            super::routed_acp_sessions::RoutedAcpSessionPort::new(
                supervisor.transport(),
                agent_svc.clone(),
                move |session| priority.is_bound(session) || priority.is_app_server_live(session),
            )
            .with_priority_port(codex_acp)
            .with_headed_terminal(headed_terminal_acp, gateway_stream_publisher)
            .with_headed_requests_slot(headed_acp_requests.clone()),
        );

        // (5) Assemble the shared body with `pty` and `acp_sessions` already mounted so clones
        // captured inside `wire_shared` (including the periodic input-health recovery callback)
        // hold the live `PtySupervisor` and routed ACP port.
        let mut state = Self::wire_shared(
            store,
            config,
            ws,
            events,
            identity,
            turn_exec,
            Some(agent_svc),
            Some(supervisor.clone()),
            Some(acp_sessions),
            model_reporting,
            Some(subagents),
        );
        state.headed_acp_requests = Some(headed_acp_requests);
        supervisor.attach_session_key_proofs(state.session_key_proofs.clone());

        if let Some(broker) = hook_decisions {
            state = state.with_hook_decisions(broker);
        }

        supervisor.attach_delivery_confirmation(state.delivery_confirmation.clone());
        supervisor.transport().set_paste_recovery(Arc::new(
            crate::daemon::bus_paste_recovery::PasteRecoveryReporter::new(
                state.store.clone(),
                state.bus.clone(),
                config.paste_recovery_notice_target.clone(),
            ),
        ));
        state.install_codex_setup_hooks(&supervisor, &codex_setup_hook_slot);
        crate::daemon::auth_sign_in::install_headless_sign_in_observers(&state, &sign_in_hook_slot);
        if arm_boot_migrations {
            // Always arm the independent plugin storage-migration readiness barrier before
            // `spawn_boot_respawn()` runs (even when `NEXUS_PROXY_ENABLED=0`) so no launch,
            // restore, revive, or plugin dispatch can race ahead of post-IPC `boot_reconcile()`.
            state.plugin_manager.arm_boot_migration_barrier();
        }
        if wait_for_proxy_boot {
            state.proxy_boot_ready.send_replace(ProxyBootPhase::Pending);
        }
        // Post-commit retry lane. Do not keep a stopped daemon or disabled
        // worker alive. A lost ACK remains pending across process restarts.
        let weak_store = Arc::downgrade(&state.store);
        let weak_runtime = Arc::downgrade(&state.plugin_runtime);
        tokio::spawn(async move {
            let mut delay = 250;
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                let (Some(store), Some(runtime)) = (weak_store.upgrade(), weak_runtime.upgrade()) else { break; };
                delay = match runtime.apply_inbox_receipts(&store).await {
                    Ok(32) => 5,
                    Ok(_) => 250,
                    Err(error) => {
                        tracing::warn!(target:"nexus::delivery", event="delivery.inbox.retry", %error);
                        (delay * 2).clamp(1000, 30000)
                    }
                };
            }
        });
        state.spawn_boot_respawn();
        state
    }

    /// Arm the boot-time proxy readiness barrier to [`ProxyBootPhase::Pending`].
    pub fn arm_proxy_boot_pending(&self) {
        self.proxy_lifecycle.mark_supervised();
        self.generic_proxy_lifecycle.mark_supervised();
        self.proxy_boot_ready.send_replace(ProxyBootPhase::Pending);
    }

    /// Signal that the proxy supervisor child has actually been spawned so the post-spawn
    /// readiness budget can begin ticking (`8.3.71.1`). Never regresses [`ProxyBootPhase::Settled`].
    pub fn mark_proxy_boot_spawned(&self) {
        self.proxy_boot_ready.send_if_modified(|phase| {
            if *phase == ProxyBootPhase::Pending {
                *phase = ProxyBootPhase::Spawned;
                true
            } else {
                false
            }
        });
    }

    /// Signal that initial proxy supervisor startup has settled (ready, unavailable, or disabled)
    /// so boot adoption and startup revive can proceed (`T-1683`).
    pub fn mark_proxy_boot_settled(&self) {
        self.proxy_boot_ready.send_replace(ProxyBootPhase::Settled);
    }

    /// Whether the boot-time proxy readiness barrier has settled.
    pub fn is_proxy_boot_settled(&self) -> bool {
        *self.proxy_boot_ready.borrow() == ProxyBootPhase::Settled
    }

    /// Wait event-driven for initial proxy supervisor startup to settle before reviving or
    /// adopting agents.
    ///
    /// Two-stage event-driven barrier:
    /// 1. While [`ProxyBootPhase::Pending`] (proxy not spawned yet), waits event-driven up to a
    ///    bounded pre-spawn grace window (`5 * budget`) so slow pre-proxy startup cannot starve
    ///    proxy spawn while a stalled pre-spawn never hangs forever.
    /// 2. Once [`ProxyBootPhase::Spawned`], starts the `budget` clock and wakes immediately when
    ///    [`ProxyBootPhase::Settled`] fires (or returns `false` on timeout / shutdown).
    pub async fn wait_for_proxy_boot_ready(&self, budget: std::time::Duration) -> bool {
        let mut rx = self.proxy_boot_ready.subscribe();
        let phase = *rx.borrow_and_update();
        if phase == ProxyBootPhase::Settled {
            return true;
        }
        if phase == ProxyBootPhase::Pending {
            let pre_spawn_budget = budget.saturating_mul(5);
            let phase_after_wait = tokio::select! {
                res = rx.wait_for(|p| *p != ProxyBootPhase::Pending) => match res {
                    Ok(p) => *p,
                    Err(_) => return false,
                },
                _ = self.startup_revive.shutdown.cancelled() => return false,
                _ = tokio::time::sleep(pre_spawn_budget) => {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.boot_wait_timeout",
                        wait_stage = "pre_spawn",
                        budget_ms = pre_spawn_budget.as_millis() as u64,
                        "timed out waiting for proxy supervisor to spawn; proceeding with startup revive"
                    );
                    return false;
                }
            };
            if phase_after_wait == ProxyBootPhase::Settled {
                return true;
            }
        }
        tokio::select! {
            res = rx.wait_for(|p| *p == ProxyBootPhase::Settled) => res.is_ok(),
            _ = self.startup_revive.shutdown.cancelled() => false,
            _ = tokio::time::sleep(budget) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.boot_wait_timeout",
                    wait_stage = "post_spawn",
                    budget_ms = budget.as_millis() as u64,
                    "timed out waiting for proxy supervisor readiness after spawn; proceeding with startup revive"
                );
                false
            }
        }
    }

    /// The shared assembly of [`AppState::wire_with_registry`] and [`AppState::wire_with_turn_exec`]:
    /// build realtime (the shared `Bell`/`AgentRegistry`), bus, search, notify, admin, and the
    /// `LoopWiring`, all keyed on the supplied `turn_exec` as the turn executor. `agent_concrete` is
    /// `Some` only on the ACP path (it backs launch's `open_session_for`). This is the single seam
    /// the PTY-native path swaps `turn_exec` at — every other wire is identical.
    #[allow(clippy::too_many_arguments)]
    fn wire_shared(
        store: Arc<Store>,
        config: &Config,
        ws: WsSink,
        events: Arc<dyn EventSink>,
        identity: Arc<dyn IdentityPort>,
        agent: Arc<dyn AgentTurnExecutionPort>,
        agent_concrete: Option<Arc<nexus_agent::Agent>>,
        pty: Option<Arc<PtySupervisor>>,
        acp_sessions: Option<Arc<dyn nexus_contracts::acp_ports::AcpSessionPort>>,
        model_reporting: Arc<ModelReporting>,
        subagents: Option<Arc<RuntimeSubagentRegistry>>,
    ) -> Self {
        use nexus_bus::Bus;
        use nexus_dispatch::{DispatchService, ServiceDeps};
        use nexus_notify::{Notify, RoutingRules};
        use nexus_search::Search;

        // realtime — the Bell + AgentRegistry are created here and SHARED with the loop wiring
        // below, so a `dm`'s ring (via the bus → DispatchPort::enqueue) reaches the exact same
        // per-session bell that the spawned EventLoop parks on. Cloning a Bell/AgentRegistry shares
        // the inner Arc<Mutex<…>>, so both views see the same bells + states.
        let bell = Bell::new();
        let registry = AgentRegistry::new();
        let realtime_svc = Arc::new(DispatchService::new(ServiceDeps {
            store: store.clone(),
            bell: bell.clone(),
            registry: registry.clone(),
            project: String::new(),
            drain_limit: config.drain_limit,
            preview_chars: config.msg_preview_chars,
        }));
        let realtime: Arc<dyn DispatchPort> = realtime_svc.clone();

        // bus
        let message_hooks = Arc::new(match config.hooks_owner {
            nexus_common::HooksOwner::Core => {
                let nexus_home = store
                    .persistent_db_path()
                    .and_then(|p| p.parent().map(std::path::Path::to_path_buf))
                    .unwrap_or_else(nexus_common::resolve_nexus_home);
                let hooks_dirs =
                    crate::daemon::user_hooks::default_user_hook_dirs(&nexus_home);
                crate::daemon::pre_send_hooks::CoreMessageHookPort::with_user_hooks(
                    &hooks_dirs,
                    std::time::Duration::from_millis(config.hook_chain_timeout_ms),
                    events.clone(),
                )
            }
            nexus_common::HooksOwner::Gateway => {
                crate::daemon::pre_send_hooks::CoreMessageHookPort::with_gateway(
                    ws.gateway_stream_publisher()
                        .map(|publisher| publisher.hook_bridge()),
                    config.hook_gateway_mode,
                    crate::daemon::services::loop_wiring::GatewayMessageHookPort::default_timeout_for(
                        config.hook_gateway_mode,
                    ),
                    std::time::Duration::from_millis(config.hook_chain_timeout_ms),
                    events.clone(),
                )
            }
        }
        .with_store(store.clone()));
        let bus_svc = Arc::new(Bus::new_with_message_hooks(
            store.clone(),
            realtime.clone(),
            identity.clone(),
            events.clone(),
            message_hooks.clone(),
        ));
        let bus: Arc<dyn BusPort> = bus_svc.clone();

        // search
        let search: Arc<dyn SearchPort> = Arc::new(Search::new(store.clone(), identity.clone()));

        // notify
        let notify: Arc<dyn NotifyPort> = Arc::new(Notify::new(
            store.clone(),
            bus.clone(),
            events.clone(),
            RoutingRules::new(vec![]),
        ));

        // admin
        let admin: Arc<dyn AdminPort> = Arc::new(nexus_admin::Admin::new(
            identity.clone(),
            agent.clone(),
            notify.clone(),
            events.clone(),
        ));

        let mut state = AppState::new_with_model_reporting(
            store,
            ws,
            identity,
            agent,
            realtime,
            bus,
            search,
            notify,
            admin,
            String::new(),
            model_reporting,
            subagents,
        );
        state.boot_readiness = BootReadiness::pending();
        if let Some(persistent_path) = state.store.persistent_db_path() {
            if let Some(parent) = persistent_path.parent().filter(|p| !p.as_os_str().is_empty()) {
                state.nexus_home = parent.to_string_lossy().into_owned();
                state.session_mints = Arc::new(
                    crate::daemon::session_mint::SessionMintService::with_key_dir(
                        parent.join("identity-keys"),
                    ),
                );
                if let Ok(mut policy) = state.process_identity_policy.write() {
                    *policy = crate::daemon::process_identity::ProcessIdentityPolicy::load(parent);
                }
            }
            match nexus_store::PluginDbEngine::open_with_core_writers(
                persistent_path,
                Some(state.store.core_writers_active_counter()),
            ) {
                Ok(engine) => state.plugin_db = Some(engine),
                Err(err) => {
                    tracing::warn!(
                        path = %persistent_path.display(),
                        error = %err,
                        "failed to open nexus.db plugin storage engine"
                    );
                }
            }
            state.plugin_manager = crate::daemon::plugin_manager::PluginManager::new(
                std::path::PathBuf::from(&state.nexus_home),
                state.plugin_db.clone(),
                state.retention_registry.clone(),
            );
            state
                .plugin_manager
                .set_gateway_stream(state.ws.gateway_stream_publisher());
            state.plugin_runtime = crate::daemon::plugin_runtime::PluginRuntime::new(
                state.plugin_manager.clone(),
                state.plugin_manager.worker_pool().clone(),
            );
            if let Ok(mut guard) = state.shared_plugin_runtime.write() {
                *guard = Some(state.plugin_runtime.clone());
            }
            if let Some(pty) = &state.pty {
                pty.attach_plugin_runtime(state.plugin_runtime.clone());
                pty.attach_proxy_lifecycles(
                    state.proxy_lifecycle.clone(),
                    state.generic_proxy_lifecycle.clone(),
                    state.session_proxy_slots.clone(),
                );
                pty.attach_ws_sink(state.ws.clone());
            }
        }
        bus_svc.set_message_listeners(state.message_listeners.clone());
        bus_svc.set_committed_message_observer(Arc::new(
            crate::daemon::messaging_views::CoreCommittedMessageObserver::new(
                state.core_events.clone(),
            ),
        ));
        state.pre_send_hooks = Some(message_hooks.clone());
        state.start_plugin_hooks();
        state.wire_auto_reply(&bus_svc, agent_concrete.as_ref(), message_hooks);
        state.presence = state
            .presence
            .with_model_reporting(state.model_reporting.clone());

        // Loop wiring: the concrete handles that make a launched/registered agent wakeable. Shares
        // the same `bell`/`registry` as `realtime` above (so a ring reaches the loop's bell) and the
        // `turn_exec` as the turn executor (so a wake injects the drained batch as one turn — over
        // ACP `session/prompt` on the agent path, or written into the recipient's PTY on the
        // PtyTransport path).
        let loop_wiring = LoopWiring {
            store: state.store.clone(),
            bell,
            registry,
            events: events.clone(),
            turn_exec: state.agent.clone(),
            gateway_stream: state.ws.gateway_stream_publisher(),
            drain_limit: config.drain_limit,
            preview_chars: config.msg_preview_chars,
            spawned: Arc::new(Mutex::new(HashMap::new())),
            shutting_down: Arc::new(AtomicBool::new(false)),
            native_forwarders: Arc::new(Mutex::new(HashMap::new())),
            raw_stream_writers: Arc::new(Mutex::new(HashSet::new())),
            presence: state.presence.clone(),
            heartbeat_keeper_shutdown: tokio_util::sync::CancellationToken::new(),
            heartbeat_keeper: Arc::new(Mutex::new(None)),
        };

        state.hmac_secret = config.hmac_secret.clone();
        state.heartbeat_ttl_ms = config.heartbeat_ttl_ms;
        state.command_intent_retention_ms = config.command_intent_retention_ms;
        state.reap_size_threshold_mb = config.reap_size_threshold_mb;
        state.reap_interval_ms =
            crate::daemon::retention_policy::parse_reap_interval_ms(&config.reap_interval);
        if let Some(backend) = config
            .launch_backend
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            match backend {
                "mux" | "pty" => {}
                other => panic!(
                    "invalid launch_backend {other:?} in config: expected \"mux\" or \"pty\""
                ),
            }
        }
        state.revive_on_startup = config.revive_on_startup;
        state.startup_revive = Arc::new(startup_revive::StartupReviveCoordinator::from_config(
            config,
        ));
        let catalog_cache = Arc::new(
            nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::load_or_new(
                nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::default_path(
                    &state.nexus_home,
                ),
            ),
        );
        if let Some(supervisor) = &pty {
            supervisor.attach_claude_catalog_cache(catalog_cache.clone());
        }
        state.claude_catalog_cache = catalog_cache;
        state.loop_wiring = Some(loop_wiring);
        if let Some(routed_acp) = acp_sessions {
            state.acp_sessions = routed_acp;
        } else if let Some(agent) = &agent_concrete {
            state.acp_sessions = agent.clone();
        }
        state.agent_memory = pty
            .as_ref()
            .map(|supervisor| supervisor.agent_memory())
            .or_else(|| {
                agent_concrete
                    .as_ref()
                    .and_then(|agent| agent.agent_memory())
            })
            .unwrap_or_else(|| Arc::new(std::sync::RwLock::new(config.agent_memory.clone())));
        if let Some(parent) = std::path::Path::new(&config.db_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
        {
            state.nexus_home = parent.to_string_lossy().into_owned();
        }
        state.agent_concrete = agent_concrete;
        state.pty = pty;
        // Native health is reported with the actual transport handles mounted. The detector
        // owns no restart policy and cannot tear down a live or uncertain native owner.
        let recovery_state = state.clone();
        let recovery: crate::daemon::services::loop_wiring::UnhealthySessionRecovery =
            Arc::new(move |session| {
                let st = recovery_state.clone();
                Box::pin(async move { st.report_unhealthy_session(&session).await })
            });
        if let Some(wiring) = &state.loop_wiring {
            wiring.spawn_heartbeat_keeper(config.heartbeat_ttl_ms, Some(recovery), None);
        }
        state
    }

    pub async fn read_message(
        &self,
        caller: &Caller,
        req: &ReadRequest,
    ) -> Result<Message, ContractError> {
        self.sources.read_message(caller, req).await
    }

    pub async fn push_as_source(
        &self,
        caller: &Caller,
        req: PushRequest,
    ) -> Result<PushResponse, ContractError> {
        self.push_as_source_with_idempotency(caller, req, None)
            .await
    }

    /// Execute a source push with command-envelope idempotency propagated to its canonical bus
    /// transaction. This is an internal command-worker seam: public `PushRequest` remains the
    /// producer payload, while crash-reclaim identity stays on the durable command envelope.
    pub(crate) async fn push_as_source_with_idempotency(
        &self,
        caller: &Caller,
        req: PushRequest,
        command_idempotency_key: Option<String>,
    ) -> Result<PushResponse, ContractError> {
        let outcome = self
            .sources
            .push_as_source(caller, req, command_idempotency_key)
            .await?;
        if let Some(message_id) = outcome.message_id.as_ref() {
            self.wake_source_deliveries(message_id, outcome.deliveries)
                .await;
        }
        Ok(outcome.response)
    }

    pub async fn register_source(
        &self,
        caller: &Caller,
        req: nexus_contracts::SourceRegisterRequest,
    ) -> Result<nexus_contracts::SourceRegisterResponse, ContractError> {
        self.sources.register_source(caller, req).await
    }

    pub async fn list_sources(&self) -> Result<nexus_contracts::SourceListResponse, ContractError> {
        self.sources.list_sources().await
    }

    pub async fn show_source(&self, name: &str) -> Result<nexus_contracts::Source, ContractError> {
        self.sources.show_source(name).await
    }

    pub async fn set_source_enabled(
        &self,
        name: &str,
        enabled: bool,
    ) -> Result<nexus_contracts::Source, ContractError> {
        self.sources.set_source_enabled(name, enabled).await
    }

    pub async fn rotate_source(
        &self,
        caller: &Caller,
        name: &str,
    ) -> Result<nexus_contracts::SourceTokenResponse, ContractError> {
        self.sources.rotate_source(caller, name).await
    }

    pub async fn delete_source(
        &self,
        name: &str,
    ) -> Result<nexus_contracts::SourceRef, ContractError> {
        self.sources.delete_source(name).await
    }

    pub async fn source_token(
        &self,
        caller: &Caller,
        name: &str,
    ) -> Result<nexus_contracts::SourceTokenResponse, ContractError> {
        self.sources.source_token(caller, name).await
    }

    // ── Durable agent identity/runtime lifecycle ───────────────────────────────────────────────

    fn random_suffix() -> String {
        IdentityAdminService::random_suffix()
    }

    pub(crate) fn new_client_key() -> String {
        format!("nexus_ck_{}", Self::random_suffix())
    }

    /// The plaintext handle to put in a respawned harness's environment. The store keeps only the
    /// hash, so a key this daemon process has not seen (it restarted since the launch) cannot be
    /// reproduced: the dead process's handle is replaced by a fresh one bound to the new process.
    /// A session whose key was cleared (revoked) keeps getting its session id, which authenticates
    /// nothing, exactly as before.
    pub(crate) async fn launch_client_key(
        &self,
        session: &nexus_contracts::SessionId,
    ) -> Result<String, NexusError> {
        let sessions = Sessions::new(&self.store);
        let stored = sessions
            .find_by_session_id(session)
            .await?
            .and_then(|row| row.client_key);
        match stored {
            None => Ok(session.0.clone()),
            Some(stored) => match nexus_store::client_key::recover(&stored) {
                Some(plaintext) => Ok(plaintext),
                None => {
                    let fresh = Self::new_client_key();
                    sessions.rotate_client_key(session, &fresh).await?;
                    Ok(fresh)
                }
            },
        }
    }

    fn harness_to_store(harness: HarnessId) -> String {
        IdentityAdminService::harness_to_store(harness)
    }

    fn managed_agent_owner(caller: &Caller) -> AgentOwner {
        AgentOwner {
            name: caller.name.clone(),
            project: caller.project.clone(),
            session_id: Some(caller.session.0.clone()),
            agent_id: caller.agent_id.as_ref().map(|id| id.0.clone()),
        }
    }

    async fn caller_is_human_admin(&self, caller: &Caller) -> Result<bool, ContractError> {
        self.identity_admin.caller_is_human_admin(caller).await
    }

    /// T-1296: a local admin-tier agent with its own credential (see `IdentityAdmin`).
    pub(crate) async fn caller_is_admin_agent(
        &self,
        caller: &Caller,
    ) -> Result<bool, ContractError> {
        self.identity_admin.caller_is_admin_agent(caller).await
    }

    /// T-1296: operator authority = the verified human operator or a privileged agent.
    pub(crate) async fn caller_has_operator_authority(
        &self,
        caller: &Caller,
    ) -> Result<bool, ContractError> {
        self.identity_admin
            .caller_has_operator_authority(caller)
            .await
    }

    pub async fn assign_agent_group(
        &self,
        caller: &Caller,
        req: AdminGroupAssignRequest,
    ) -> Result<AdminGroupAssignResponse, ContractError> {
        self.identity_admin.assign_agent_group(caller, req).await
    }

    pub async fn assign_agent_role(
        &self,
        caller: &Caller,
        req: AssignRoleRequest,
    ) -> Result<AssignRoleResponse, ContractError> {
        self.identity_admin.assign_agent_role(caller, req).await
    }

    pub async fn assign_agent_project(
        &self,
        caller: &Caller,
        req: AssignProjectRequest,
    ) -> Result<AssignProjectResponse, ContractError> {
        self.identity_admin.assign_agent_project(caller, req).await
    }

    pub async fn grant_agent_tier(
        &self,
        caller: &Caller,
        req: GrantTierRequest,
    ) -> Result<GrantTierResponse, ContractError> {
        self.identity_admin.grant_agent_tier(caller, req).await
    }

    pub async fn create_agent_identity(
        &self,
        caller: &Caller,
        req: AgentCreateRequest,
    ) -> Result<AgentCreateResponse, ContractError> {
        self.identity_admin.create_agent_identity(caller, req).await
    }

    pub async fn list_agent_identities(
        &self,
        caller: &Caller,
        req: AgentListRequest,
    ) -> Result<AgentListResponse, ContractError> {
        self.identity_admin.list_agent_identities(caller, req).await
    }

    pub async fn show_agent_identity(
        &self,
        caller: &Caller,
        req: AgentShowRequest,
    ) -> Result<AgentShowResponse, ContractError> {
        self.identity_admin.show_agent_identity(caller, req).await
    }

    pub async fn grant_agent_access(
        &self,
        caller: &Caller,
        req: AgentAccessGrantRequest,
    ) -> Result<AgentAccessGrantResponse, ContractError> {
        self.identity_admin.grant_agent_access(caller, req).await
    }

    pub async fn revoke_agent_access(
        &self,
        caller: &Caller,
        req: AgentAccessRevokeRequest,
    ) -> Result<AgentAccessRevokeResponse, ContractError> {
        self.identity_admin.revoke_agent_access(caller, req).await
    }

    pub async fn transfer_agent_owner(
        &self,
        caller: &Caller,
        req: AgentOwnerTransferRequest,
    ) -> Result<AgentOwnerTransferResponse, ContractError> {
        self.identity_admin.transfer_agent_owner(caller, req).await
    }

    pub async fn create_agent_credential(
        &self,
        caller: &Caller,
        req: AgentCredentialCreateRequest,
    ) -> Result<AgentCredentialCreateResponse, ContractError> {
        self.identity_admin
            .create_agent_credential(caller, req)
            .await
    }

    pub async fn revoke_agent_credential(
        &self,
        caller: &Caller,
        req: AgentCredentialRevokeRequest,
    ) -> Result<AgentCredentialRevokeResponse, ContractError> {
        self.identity_admin
            .revoke_agent_credential(caller, req)
            .await
    }

    /// `agent.child_streams`: owner-authorized lookup of one session's child lane.
    pub async fn acp_session_state(
        &self,
        caller: &Caller,
        req: super::services::acp_session::StateRequest,
    ) -> Result<serde_json::Value, ContractError> {
        use super::services::acp_session::{authorize, binding};
        let session = SessionId(req.expected_session_id);
        authorize(&self.store, caller, &req.agent_id, &session, false).await?;
        let before = binding(&self.store, &req.agent_id, &session).await?;
        let mut state = self.agent.acp_state(&session).await?;
        let after = binding(&self.store, &req.agent_id, &session).await?;
        if before != after {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "active binding changed during native state read".into(),
            });
        }
        state["version"] = serde_json::json!(1);
        state["binding"] = before;
        super::services::session_history::enrich_acp_state(self, &req.agent_id, &session, &mut state)
            .await;
        super::services::session_background::enrich_acp_state(
            self,
            &req.agent_id,
            &session,
            &mut state,
        )
        .await;
        Ok(state)
    }

    pub async fn acp_session_call(
        &self,
        caller: &Caller,
        req: super::services::acp_session::CallRequest,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        use super::services::acp_session::{allow_method, authorized_grant_for_action, binding};
        allow_method(&req.method)?;
        let session = SessionId(req.expected_session_id);
        let _lifecycle = self
            .runtime_revive_gate
            .acquire_for_runtime(Some(&req.agent_id), &session)
            .await;
        let is_read_only =
            super::services::session_background::is_read_only_background_method(&req.method);
        let required_action = (req.method == "session/cancel"
            || req.method == nexus_contracts::background_ops::NEXUS_SESSION_BACKGROUND_TASKS_STOP)
            .then_some("stop");
        let grant = authorized_grant_for_action(
            &self.store,
            caller,
            &req.agent_id,
            &session,
            !is_read_only,
            required_action,
        )
        .await?;
        let before = binding(&self.store, &req.agent_id, &session).await?;
        if req.params["sessionId"] != session.0 {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "params.sessionId must match expectedSessionId (public Nexus session)"
                    .into(),
            }
            .into());
        }
        if req.method == nexus_contracts::headed_models::QUEUE_MODEL_SWITCH {
            serde_json::from_value::<nexus_contracts::headed_models::QueuedModelSwitchParams>(
                req.params.clone(),
            )
            .map_err(|_| ContractError {
                code: codes::INVALID_PARAMS,
                message: "expected sessionId, modelId and optional effort".into(),
            })?;
        }
        let explicit_model_pick_candidate = match req.method.as_str() {
            "session/set_model" => req
                .params
                .get("modelId")
                .and_then(|v| v.as_str())
                .map(|m| (None, m.to_owned())),
            "session/set_config_option" => {
                let config_id = req.params.get("configId").and_then(|v| v.as_str());
                let value = req.params.get("value").and_then(|v| v.as_str());
                match (config_id, value) {
                    (Some(cid), Some(val)) => Some((Some(cid.to_owned()), val.to_owned())),
                    _ => None,
                }
            }
            _ => None,
        };
        let response = if super::services::session_history::is_history_method(&req.method) {
            super::services::session_history::execute_history_call(
                self,
                caller,
                &req.agent_id,
                &session,
                &req.method,
                req.params,
            )
            .await?
        } else if super::services::session_background::is_background_method(&req.method) {
            super::services::session_background::execute_background_call(
                self,
                &req.agent_id,
                &session,
                &req.method,
                req.params,
            )
            .await?
        } else if req.method == nexus_contracts::headed_models::QUEUE_MODEL_SWITCH {
            use super::services::acp_session::{configure_check, MODEL_SWITCH_CHECK};
            let check = configure_check(
                self,
                caller.clone(),
                req.agent_id.clone(),
                session.clone(),
                grant,
            );
            let call = self.agent.acp_call(&session, &req.method, req.params);
            MODEL_SWITCH_CHECK.scope(check, call).await?
        } else {
            self.agent.acp_call(&session, &req.method, req.params).await?
        };
        let after = binding(&self.store, &req.agent_id, &session).await?;
        if before != after {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "active binding changed during native call".into(),
            }
            .into());
        }
        let acp_state = self.agent.acp_state(&session).await.ok();
        if let Some((config_id, value)) = explicit_model_pick_candidate {
            let is_model_pick = match config_id.as_deref() {
                None => true,
                Some("model") => true,
                Some(cid) => acp_state
                    .as_ref()
                    .and_then(|state| state["session"]["configOptions"].as_array())
                    .is_some_and(|opts| {
                        opts.iter().any(|opt| {
                            opt["id"].as_str() == Some(cid)
                                && opt["category"].as_str() == Some("model")
                        })
                    }),
            };
            if is_model_pick {
                if let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(&session).await
                {
                    if row.agent.as_deref() == Some("codex") {
                        if let Err(err) =
                            nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
                                .set_explicit_model(&session, Some(&value))
                                .await
                        {
                            tracing::warn!(
                                target: "nexus::acp_session",
                                session = %session,
                                error = %err,
                                "failed to persist explicit Codex model pick"
                            );
                        }
                    }
                }
            }
        }
        if let Some(publisher) = self.ws.gateway_stream_publisher() {
            if let Some(mut state) = acp_state {
                state["version"] = serde_json::json!(1);
                state["binding"] = after;
                publisher.publish_session_model_state(&session.0, Some(&req.agent_id), state);
            }
        }
        Ok(response)
    }

    /// `agent.child_streams`: owner-authorized lookup of one session's child lane.
    pub async fn child_streams(
        &self,
        caller: &Caller,
        req: nexus_contracts::ChildStreamsRequest,
    ) -> Result<nexus_contracts::ChildStreamsResponse, ContractError> {
        super::services::child_streams::lookup(&self.store, caller, req).await
    }

    pub async fn list_agent_runtimes(
        &self,
        caller: &Caller,
        req: AgentRuntimeListRequest,
    ) -> Result<AgentRuntimeListResponse, ContractError> {
        self.identity_admin.list_agent_runtimes(caller, req).await
    }

    pub async fn get_entity_metadata(
        &self,
        caller: &Caller,
        req: MetadataGetRequest,
    ) -> Result<MetadataResponse, RpcError> {
        self.identity_admin.get_entity_metadata(caller, req).await
    }

    pub async fn set_entity_metadata(
        &self,
        caller: &Caller,
        req: MetadataSetRequest,
    ) -> Result<MetadataResponse, RpcError> {
        let requested_proxy_off = req.entity == nexus_contracts::MetadataEntityKind::Agent
            && req.metadata.as_object().is_some_and(|obj| {
                obj.get(nexus_store::repos::AGENT_PROXY_ENABLED_METADATA_KEY)
                    .and_then(serde_json::Value::as_bool)
                    .or_else(|| {
                        obj.get("proxy_enabled")
                            .and_then(serde_json::Value::as_bool)
                    })
                    == Some(false)
            });
        let out = self.identity_admin.set_entity_metadata(caller, req).await?;
        if requested_proxy_off {
            let target_agent = out.agent_id.as_deref().unwrap_or(&out.id);
            crate::daemon::proxy_control::lifecycle::stop_active_proxy_routed_turns_for_agent(
                self,
                target_agent,
                crate::daemon::proxy_control::lifecycle::ProxyTurnStopReason::SwitchedOff,
            )
            .await;
        }
        Ok(out)
    }

    /// Snapshot the current agent memory settings as the normalized wire response.
    pub fn agent_memory_settings_response(&self) -> nexus_common::AgentMemorySettingsResponse {
        self.agent_memory.read().unwrap().to_response()
    }

    async fn lookup_agent_harness(&self, agent_id: &str) -> Option<String> {
        if let Ok(Some(agent)) = Agents::new(&self.store).find_by_id(agent_id).await {
            if let Some(harness) = agent
                .default_harness
                .map(|h| h.trim().to_ascii_lowercase())
                .filter(|h| !h.is_empty())
            {
                return Some(harness);
            }
        }
        if let Ok(Some(session)) = Sessions::new(&self.store).find_by_agent_id(agent_id).await {
            if let Some(harness) = session
                .agent
                .map(|h| h.trim().to_ascii_lowercase())
                .filter(|h| !h.is_empty())
            {
                return Some(harness);
            }
        }
        None
    }

    /// Snapshot the effective and override memory settings for one canonical `agent_id`.
    pub async fn agent_memory_agent_response(
        &self,
        agent_id: &str,
    ) -> Result<nexus_common::AgentMemoryAgentResponse, String> {
        nexus_common::validate_agent_id(agent_id)?;
        let harness = self.lookup_agent_harness(agent_id).await;
        Ok(self
            .agent_memory
            .read()
            .unwrap()
            .agent_response(agent_id, harness.as_deref()))
    }

    /// Validate, atomically persist to `<nexus_home>/agent-memory.json`, and swap the live
    /// in-memory agent memory settings. Never kills or touches running agents.
    pub fn update_agent_memory_settings(
        &self,
        next: nexus_common::AgentMemorySettings,
    ) -> Result<nexus_common::AgentMemorySettingsResponse, String> {
        next.validate()?;
        let mut guard = self.agent_memory.write().unwrap();
        nexus_common::persist_agent_memory_settings(std::path::Path::new(&self.nexus_home), &next)?;
        let response = next.to_response();
        *guard = next;
        Ok(response)
    }

    /// Validate, atomically persist, and apply a per-agent memory override for `agent_id`.
    /// Saving `mode: "inherit"` removes the override entry so the persisted map stays tidy.
    /// Never kills or touches running agents.
    pub async fn set_agent_memory_override(
        &self,
        agent_id: &str,
        update: nexus_common::AgentMemoryAgentUpdate,
    ) -> Result<nexus_common::AgentMemoryAgentResponse, AgentMemoryOverrideError> {
        nexus_common::validate_agent_id(agent_id).map_err(AgentMemoryOverrideError::Invalid)?;
        let ov = update.into_override();
        let harness = self.lookup_agent_harness(agent_id).await;
        let mut guard = self.agent_memory.write().unwrap();
        let mut next = guard.clone();
        if ov.mode == Some(nexus_common::AgentMemoryMode::Inherit) {
            if ov.has_custom_values() {
                return Err(AgentMemoryOverrideError::Invalid(format!(
                    "agents.{agent_id}: mode \"inherit\" cannot set memoryHigh, memoryMax, tasksMax, agyGoMemLimit, or env"
                )));
            }
            next.agents.remove(agent_id);
        } else {
            next.agents.insert(agent_id.to_string(), ov);
            next.validate().map_err(AgentMemoryOverrideError::Invalid)?;
        }
        nexus_common::persist_agent_memory_settings(std::path::Path::new(&self.nexus_home), &next)
            .map_err(AgentMemoryOverrideError::Persist)?;
        let response = next.agent_response(agent_id, harness.as_deref());
        *guard = next;
        Ok(response)
    }

    /// Remove a per-agent memory override (resetting `agent_id` back to `inherit`), atomically
    /// persisting `<nexus_home>/agent-memory.json`. Never kills or touches running agents.
    pub async fn delete_agent_memory_override(
        &self,
        agent_id: &str,
    ) -> Result<nexus_common::AgentMemoryAgentResponse, AgentMemoryOverrideError> {
        nexus_common::validate_agent_id(agent_id).map_err(AgentMemoryOverrideError::Invalid)?;
        let harness = self.lookup_agent_harness(agent_id).await;
        let mut guard = self.agent_memory.write().unwrap();
        if !guard.agents.contains_key(agent_id) {
            return Ok(guard.agent_response(agent_id, harness.as_deref()));
        }
        let mut next = guard.clone();
        next.agents.remove(agent_id);
        nexus_common::persist_agent_memory_settings(std::path::Path::new(&self.nexus_home), &next)
            .map_err(AgentMemoryOverrideError::Persist)?;
        let response = next.agent_response(agent_id, harness.as_deref());
        *guard = next;
        Ok(response)
    }

    /// Resolve effective memory limits and extra launch env for `(harness, agent_id)`.
    pub fn resolved_agent_memory(
        &self,
        harness: &str,
        agent_id: Option<&str>,
    ) -> nexus_common::ResolvedAgentMemory {
        self.agent_memory.read().unwrap().resolve(harness, agent_id)
    }

    /// Snapshot live per-subsystem runtime counts for the daemon memory self-report.
    pub(crate) fn memory_runtime_counts(&self) -> super::memory::DaemonRuntimeMemory {
        let (pty_backends, terminal_screens) = self
            .pty
            .as_ref()
            .map(|pty| pty.memory_stats())
            .unwrap_or((0, 0));
        let acp_sessions = self
            .agent_concrete
            .as_ref()
            .map(|agent| agent.active_session_count())
            .unwrap_or(0);
        let (delivery_loops, native_forwarders) = self
            .loop_wiring
            .as_ref()
            .map(|wiring| wiring.memory_stats())
            .unwrap_or((0, 0));
        super::memory::DaemonRuntimeMemory {
            pty_backends,
            terminal_screens,
            acp_sessions,
            delivery_loops,
            native_forwarders,
            subagent_buckets: self.subagents.bucket_count(),
        }
    }
}

/// Typed error distinguishing client validation failures (`-32602`) from disk persistence failures (`-32603`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentMemoryOverrideError {
    Invalid(String),
    Persist(String),
}

pub(crate) fn clear_prompt_retry_hold_in(
    prompt_retry_not_before: &Mutex<HashMap<String, std::time::Instant>>,
    session: &SessionId,
) {
    prompt_retry_not_before.lock().unwrap().remove(&session.0);
}
