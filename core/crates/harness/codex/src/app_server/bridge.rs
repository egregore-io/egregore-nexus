//! Headed Codex app-server bridge.
//!
//! [`CodexBridge`] owns the codex-specific data plane for a headed session: the app-server
//! subprocess, the JSON-RPC inject transport, rollout-based thread discovery, and the notification
//! forwarder. It deliberately does not spawn tmux or any PTY process; the daemon keeps that generic
//! launch primitive so `nexus-pty` can continue depending on this crate without a cycle.
//!
//! The fresh-headed flow is:
//! 1. Start `codex app-server --listen unix://<sock>` or adopt a live socket for the same session.
//! 2. Daemon launches may eagerly create and bind a thread so Nexus delivery works before the
//!    human types in the TUI. Lower-level callers may retain rollout discovery behavior.
//! 3. Launch the human TUI against that thread, or discover a TUI-created thread from the newest
//!    `rollout-*.jsonl` under `CODEX_HOME/sessions`.
//! 4. Bind injection and forward notifications to Nexus.
//!
//! Explicit resume first checks the machine Codex home. A rollout found only in a legacy
//! Nexus-owned session home is migrated into the machine home; an intentional external profile
//! remains authoritative. Credentials and configuration are never copied.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use nexus_common::RuntimeProcessIds;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::{ContractError, EventSink};
use nexus_harness_core::{HookDecisionPort, HookRecordPort};
use nexus_store::Store;
use serde_json::Value;
use tokio::sync::{watch, Mutex as AsyncMutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

use super::approvals::{ApprovalHandler, BrokeredApprovals};
use super::client::{CapturedProcessIncarnation, CodexAppServerClient, LoadedThreadInventory};
use super::forwarder::{
    spawn_codex_forwarder_with_hooks, CodexChildObserver, CodexThreadScope,
    CodexToolObservationSink,
};
use super::jsonrpc::CodexRpcError;
use super::policy::CodexPolicy;
use super::protocol::{thread_launch_config_digest, ThreadLaunchConfig};
use super::questions::QuestionPort;
use super::supervisor::{
    canonicalize_codex_home_path, codex_homes_match, is_shared_app_server_dir,
    resolve_machine_codex_home_from_env, thread_launch_config_from_opts_with_launch_config,
    CodexAppServer, SupervisorOpts,
};
use super::transport::{CodexAppServerTransport, ConfigReconcileGate, PreStartError};
use super::turn_completion::CodexTurnTracker;
use crate::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};

/// Base timeout floor for normal/small Codex rollouts (matches `jsonrpc::REQUEST_TIMEOUT`).
pub const ADAPTIVE_RESUME_BASE_TIMEOUT: Duration = Duration::from_secs(30);
/// Hard upper cap for the adaptive `thread/resume` RPC timeout.
pub const ADAPTIVE_RESUME_MAX_TIMEOUT: Duration = Duration::from_secs(240);
/// Startup headroom added to the outer revive attempt timeout when scaling for a large rollout,
/// covering `codex app-server` boot + `initialize` before `thread/resume` begins.
const ADAPTIVE_ATTEMPT_STARTUP_HEADROOM: Duration = Duration::from_secs(15);
/// Hard upper cap for the outer adaptive startup-revive attempt timeout.
pub const ADAPTIVE_ATTEMPT_MAX_TIMEOUT: Duration = Duration::from_secs(270);
/// Rollouts up to 64 MiB stay on the fast base timeout without extension.
const ADAPTIVE_RESUME_FREE_BYTES: u64 = 64 * 1024 * 1024;
/// Extra timeout granted per 16 MiB of rollout data above `ADAPTIVE_RESUME_FREE_BYTES`.
const ADAPTIVE_RESUME_BYTES_PER_EXTRA_SEC: u64 = 16 * 1024 * 1024;

fn adaptive_extra_for_rollout_bytes(rollout_bytes: Option<u64>) -> Duration {
    let Some(bytes) = rollout_bytes else {
        return Duration::ZERO;
    };
    let excess = bytes.saturating_sub(ADAPTIVE_RESUME_FREE_BYTES);
    if excess == 0 {
        return Duration::ZERO;
    }
    let extra_secs = excess.div_ceil(ADAPTIVE_RESUME_BYTES_PER_EXTRA_SEC);
    Duration::from_secs(extra_secs)
}

/// Compute the adaptive `thread/resume` RPC timeout for a rollout of `rollout_bytes`.
pub fn adaptive_resume_timeout_for_rollout_bytes(
    base: Duration,
    rollout_bytes: Option<u64>,
) -> Duration {
    let extra = adaptive_extra_for_rollout_bytes(rollout_bytes);
    if extra.is_zero() {
        return base;
    }
    let cap = ADAPTIVE_RESUME_MAX_TIMEOUT.max(base);
    base.saturating_add(extra).min(cap)
}

/// Compute the adaptive outer startup-revive attempt timeout for a rollout of `rollout_bytes`.
///
/// Missing or small rollouts (`<= 64 MiB`) stay at the exact `base` timeout. Larger rollouts
/// receive the same proportional extension as `thread/resume` plus bounded app-server startup
/// headroom, capped at [`ADAPTIVE_ATTEMPT_MAX_TIMEOUT`] (or `base` if higher).
pub fn adaptive_revive_attempt_timeout_for_rollout_bytes(
    base: Duration,
    rollout_bytes: Option<u64>,
) -> Duration {
    let extra = adaptive_extra_for_rollout_bytes(rollout_bytes);
    if extra.is_zero() {
        return base;
    }
    let cap = ADAPTIVE_ATTEMPT_MAX_TIMEOUT.max(base);
    base.saturating_add(extra)
        .saturating_add(ADAPTIVE_ATTEMPT_STARTUP_HEADROOM)
        .min(cap)
}

fn adaptive_resume_timeout_for_rollout(base: Duration, rollout_path: Option<&Path>) -> Duration {
    let rollout_bytes = rollout_path
        .and_then(|path| std::fs::metadata(path).ok())
        .map(|meta| meta.len());
    adaptive_resume_timeout_for_rollout_bytes(base, rollout_bytes)
}

/// Shared daemon-managed `codex app-server` instance serving all headed Codex sessions using a
/// canonical `<state_dir>/codex-app-server` directory (T-624).
struct SharedServerEntry {
    server: Mutex<Option<CodexAppServer>>,
    codex_home: PathBuf,
    socket: PathBuf,
}

impl SharedServerEntry {
    fn new(server: CodexAppServer) -> Self {
        let codex_home = canonicalize_codex_home_path(server.codex_home());
        let socket = server.socket().to_path_buf();
        Self {
            server: Mutex::new(Some(server)),
            codex_home,
            socket,
        }
    }

    fn process_ledger(&self) -> Option<RuntimeProcessIds> {
        self.server
            .lock()
            .unwrap()
            .as_ref()
            .and_then(CodexAppServer::process_ledger)
    }

    fn owned_child_alive(&self) -> Option<bool> {
        self.server
            .lock()
            .unwrap()
            .as_mut()
            .and_then(CodexAppServer::owned_child_alive)
    }

    fn try_is_alive(&self) -> bool {
        self.server
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(CodexAppServer::try_is_alive)
    }

    fn is_detached_survivable(&self) -> bool {
        self.server
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(CodexAppServer::is_detached_survivable)
    }

    fn detach(&self) -> bool {
        self.server
            .lock()
            .unwrap()
            .as_mut()
            .is_some_and(CodexAppServer::detach)
    }

    fn take_server(&self) -> Option<CodexAppServer> {
        self.server.lock().unwrap().take()
    }
}

/// Serialized gate + live slot for one canonical shared `codex app-server` directory.
#[derive(Default)]
struct SharedServerSlot {
    gate: Arc<AsyncMutex<()>>,
    entry: Mutex<Option<Arc<SharedServerEntry>>>,
}

/// Either a per-session exclusive app-server (legacy/unit fixtures) or a reference to the
/// daemon-managed shared app-server (production T-624).
enum ServerRef {
    Exclusive(CodexAppServer),
    Shared {
        entry: Arc<SharedServerEntry>,
        adopted_existing: bool,
    },
}

impl ServerRef {
    fn is_shared(&self) -> bool {
        matches!(self, Self::Shared { .. })
    }

    fn shared_entry(&self) -> Option<Arc<SharedServerEntry>> {
        match self {
            Self::Exclusive(_) => None,
            Self::Shared { entry, .. } => Some(Arc::clone(entry)),
        }
    }

    fn socket(&self) -> PathBuf {
        match self {
            Self::Exclusive(server) => server.socket().to_path_buf(),
            Self::Shared { entry, .. } => entry.socket.clone(),
        }
    }

    fn codex_home(&self) -> PathBuf {
        match self {
            Self::Exclusive(server) => server.codex_home().to_path_buf(),
            Self::Shared { entry, .. } => entry.codex_home.clone(),
        }
    }

    fn process_ledger(&self) -> Option<RuntimeProcessIds> {
        match self {
            Self::Exclusive(server) => server.process_ledger(),
            Self::Shared { entry, .. } => entry.process_ledger(),
        }
    }

    fn adopted_existing(&self) -> bool {
        match self {
            Self::Exclusive(server) => server.adopted_existing(),
            Self::Shared {
                adopted_existing, ..
            } => *adopted_existing,
        }
    }

    fn owned_child_alive(&mut self) -> Option<bool> {
        match self {
            Self::Exclusive(server) => server.owned_child_alive(),
            Self::Shared { entry, .. } => entry.owned_child_alive(),
        }
    }

    fn is_detached_survivable(&self) -> bool {
        match self {
            Self::Exclusive(server) => server.is_detached_survivable(),
            Self::Shared { entry, .. } => entry.is_detached_survivable(),
        }
    }
}

async fn wait_for_server_exit(server: &mut ServerRef) {
    let mut tick = tokio::time::interval(Duration::from_millis(200));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    loop {
        if server.owned_child_alive() == Some(false) {
            return;
        }
        tick.tick().await;
    }
}

/// Deferred persistence after successful thread discovery/binding. The bridge schedules the
/// returned future without blocking launch-time registration and orders its writes with rebind.
pub type ThreadDiscovered = Arc<
    dyn Fn(SessionId, String) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync
        + 'static,
>;

/// Owned Codex app-server + resumed client built outside `LifecycleGate` and NOT yet published in
/// `CodexBridge::handles` or `CodexAppServerTransport`.
pub struct UnpublishedCodexBridge {
    server: ServerRef,
    client: Arc<CodexAppServerClient>,
    owner: CodexTurnTracker,
    thread_id: String,
    rollout_root: PathBuf,
    rollout_path: Option<PathBuf>,
    socket: PathBuf,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    approvals: Option<Arc<dyn HookDecisionPort>>,
    questions: Option<QuestionPort>,
    hook_records: Option<Arc<dyn HookRecordPort>>,
    child_observer: Option<Arc<dyn CodexChildObserver>>,
    on_thread_discovered: Option<ThreadDiscovered>,
    runtime_store: Option<Arc<Store>>,
    launch_config_digest: Option<String>,
    pending_reconcile: Option<Arc<DeferredConfigReconcile>>,
}

impl UnpublishedCodexBridge {
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Whether this unpublished bridge adopted or reused an existing live app-server rather than
    /// spawning a new one.
    pub fn adopted_existing(&self) -> bool {
        self.server.adopted_existing()
    }

    pub async fn dispose_loser(self) {
        self.owner.revoke_owner();
        match self.server {
            ServerRef::Exclusive(server) => {
                let _ = tokio::time::timeout(Duration::from_secs(7), server.shutdown()).await;
            }
            ServerRef::Shared { .. } => {
                // Never shut down the daemon-managed shared app-server when one session's
                // unpublished attempt loses a race; sibling sessions may be running on it.
            }
        }
    }
}

/// Optional behavior for [`CodexBridge::launch_with_options`].
#[derive(Clone, Default)]
pub struct BridgeLaunchOptions {
    /// Captured native model observer supplied before this binding attempt. None is legacy.
    pub model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    /// Existing Codex thread id to resume immediately. When present, the bridge resolves the
    /// existing Codex home that already owns the matching rollout and starts the app-server with
    /// that `CODEX_HOME`, then binds that thread without waiting for a new rollout.
    pub known_thread_id: Option<String>,
    /// Additional Codex homes to search before ambient defaults when resolving
    /// [`known_thread_id`](Self::known_thread_id). Tests and future harness adapters use this as an
    /// escape hatch; production usually relies on `CODEX_HOME` or `~/.codex`.
    pub resume_codex_homes: Vec<PathBuf>,
    /// Callback used by the daemon to persist the discovered Codex thread id.
    pub on_thread_discovered: Option<ThreadDiscovered>,
    /// Shared Nexus store used to persist Codex-owned runtime sidecar state.
    pub runtime_store: Option<Arc<Store>>,
    /// Force a fresh app-server process instead of adopting an existing socket at the deterministic
    /// session path.
    ///
    /// This is a destructive recovery escape hatch for a socket known to be unhealthy. Normal
    /// daemon restart revive keeps the default `false`: it adopts a live socket, opens a fresh
    /// client connection, and installs a new completion forwarder without duplicating the agent.
    pub force_fresh_app_server: bool,
    /// Create and bind a fresh app-server thread before returning when no resume thread was given.
    /// This removes the fresh-headed bootstrap gap where Nexus could not deliver the first message
    /// until a human had already submitted a TUI turn.
    pub create_thread_if_missing: bool,
    /// Optional metadata-only tool-call observation sink for daemon-origin developer events.
    ///
    /// The bridge passes this to the app-server forwarder. It does not alter visible
    /// `agent.update` rows or turn delivery.
    pub tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    /// Operator decision port for native approval requests (T-473): command, file-change and
    /// permission approvals are put to the operator (Lens) through it. `None` declines every
    /// approval fail-closed; nothing is auto-accepted.
    pub approvals: Option<Arc<dyn HookDecisionPort>>,
    /// Operator question port for synchronous Codex questions (T-465). `None` keeps the legacy
    /// question response.
    pub questions: Option<QuestionPort>,
    /// Record-first [`HookRecordPort`] (`T-209` / `T-341`) for body-free Codex app-server
    /// lifecycle listener records and approval/elicitation audit records.
    pub hook_records: Option<Arc<dyn HookRecordPort>>,
    /// Codex-native launch arguments (T-473). Together with the `config.toml` of the Codex home
    /// this bridge actually uses for the session, they decide who owns the thread's approval and
    /// sandbox policy ([`CodexPolicy::resolve`]): without an explicit user policy the thread
    /// keeps today's never-ask overrides; a user policy is carried explicitly on start/resume and
    /// never widened.
    pub launch_args: Vec<String>,
    /// Optional systemd `MemoryHigh` / `MemoryMax` scope limits applied when spawning `codex app-server`.
    pub memory_limits: nexus_common::ScopeMemoryLimits,
    /// Optional resolved per-agent launch configuration (`T-1103`) applied as `-c` TOML overrides
    /// underneath Nexus-managed `mcp_hub` / `nexus-bus` overrides.
    pub launch_config: Option<nexus_contracts::LaunchConfig>,
}

/// Live codex app-server resources for one headed session.
struct Handle {
    identity: Arc<()>,
    lifecycle: Arc<Lifecycle>,
    server: ServerRef,
    forwarder: Option<tokio::task::JoinHandle<()>>,
    thread_id: Option<String>,
    #[allow(dead_code)]
    socket: PathBuf,
}

/// Serializes only setup, persisted binding writes, publication and physical retirement.
/// Native controls continue to use the short owner admission guard, not this async mutex.
#[derive(Default)]
struct Lifecycle {
    exclusion: Arc<AsyncMutex<()>>,
    retirement: Mutex<Option<CancellationToken>>,
}

impl Lifecycle {
    async fn enter(&self) -> OwnedMutexGuard<()> {
        let guard = self.exclusion.clone().lock_owned().await;
        let retirement = self.retirement.lock().unwrap().clone();
        if let Some(retirement) = retirement {
            retirement.cancelled().await;
        }
        guard
    }

    fn retire(self: &Arc<Self>, mut server: CodexAppServer) {
        let done = CancellationToken::new();
        *self.retirement.lock().unwrap() = Some(done.clone());
        let lifecycle = self.clone();
        tokio::spawn(async move {
            let _lifecycle = lifecycle;
            let _done = RetirementDone(done);
            server.terminate_owner().await;
        });
    }
}

struct RetirementDone(CancellationToken);
impl Drop for RetirementDone {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[derive(Clone)]
struct BindingAttempt(Arc<AttemptInner>);

struct AttemptInner {
    transport: CodexAppServerTransport,
    session: SessionId,
    owner: CodexTurnTracker,
    handle: Arc<()>,
    lifecycle: Arc<Lifecycle>,
}

impl Drop for AttemptInner {
    fn drop(&mut self) {
        self.transport.cancel_binding(&self.session, &self.owner);
    }
}

impl BindingAttempt {
    fn new(
        transport: CodexAppServerTransport,
        session: SessionId,
        handle: Arc<()>,
        thread: Option<String>,
        lifecycle: Arc<Lifecycle>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> Self {
        let owner = transport.begin_binding_with_reporting(&session, thread, model_reporting);
        Self(Arc::new(AttemptInner {
            transport,
            session,
            owner,
            handle,
            lifecycle,
        }))
    }

    fn for_published(
        transport: CodexAppServerTransport,
        session: SessionId,
        handle: Arc<()>,
        owner: CodexTurnTracker,
        lifecycle: Arc<Lifecycle>,
    ) -> Self {
        Self(Arc::new(AttemptInner {
            transport,
            session,
            owner,
            handle,
            lifecycle,
        }))
    }

    fn is_current(&self) -> bool {
        self.0
            .transport
            .binding_is_current(&self.0.session, &self.0.owner)
    }

    async fn enter(&self) -> Result<OwnedMutexGuard<()>, CodexRpcError> {
        let guard = tokio::select! {
            guard = self.0.lifecycle.enter() => guard,
            _ = self.0.owner.revoked() => return Err(stale_binding()),
        };
        if !self.is_current() {
            return Err(stale_binding());
        }
        Ok(guard)
    }

    async fn setup<T>(
        &self,
        future: impl std::future::Future<Output = Result<T, CodexRpcError>>,
    ) -> Result<T, CodexRpcError> {
        if self.0.owner.is_revoked() {
            return Err(stale_binding());
        }
        tokio::select! {
            result = future => result,
            _ = self.0.owner.revoked() => Err(stale_binding()),
        }
    }
}

fn retire_handle(mut h: Handle) {
    if let Some(f) = h.forwarder.take() {
        f.abort();
    }
    match h.server {
        ServerRef::Exclusive(server) => h.lifecycle.retire(server),
        ServerRef::Shared { .. } => {
            // Per-agent teardown must never terminate the daemon-managed shared app-server.
        }
    }
}

/// Native-control authority and the forwarder remain live until the exact captured turn settles,
/// unless the shared `codex app-server` OS process itself is kernel-proven dead (in which case no
/// live native turn can remain and supervision must be able to unbind and auto-recover).
/// Failure while the shared server is alive or uncertain retains the observable owner with inputs
/// fenced; it is not a successful detach.
async fn retire_shared_session(
    handles: Arc<Mutex<HashMap<SessionId, Handle>>>,
    transport: CodexAppServerTransport,
    session: SessionId,
    lifecycle: Arc<Lifecycle>,
    shared_server: Arc<SharedServerEntry>,
    captured: super::transport::CapturedSharedBinding,
    after_native: Option<Box<dyn FnOnce() -> bool + Send>>,
) -> bool {
    let _start_reservation = if shared_server.owned_child_alive() == Some(false) {
        tracing::info!(
            session_id = %session.0,
            "shared Codex app-server process is proven dead; retiring stale session binding"
        );
        None
    } else {
        match captured
            .interrupt_and_settle(&transport, &session, Duration::from_secs(7))
            .await
        {
            Ok(guard) => Some(guard),
            Err(reason) => {
                if shared_server.owned_child_alive() == Some(false) {
                    tracing::info!(
                        session_id = %session.0,
                        reason = %reason,
                        "shared Codex app-server process exited during retirement; retiring stale session binding"
                    );
                    None
                } else {
                    tracing::warn!(session_id=%session.0, reason=%reason,
                        "shared Codex session retirement is unconfirmed; retaining fenced observer");
                    return false;
                }
            }
        }
    };
    let removed = {
        let mut handles = handles.lock().unwrap();
        let same_lifecycle = handles
            .get(&session)
            .is_some_and(|handle| Arc::ptr_eq(&handle.lifecycle, &lifecycle));
        if !same_lifecycle || !captured.is_current(&transport, &session) {
            return false;
        }
        // The host may retire its captured viewer only after native proof and while this
        // exact lifecycle cannot be replaced. A failed host cleanup retains native observation.
        if let Some(complete) = after_native {
            if !complete() {
                return false;
            }
        }
        transport.unbind_captured(&session, &captured);
        transport.unmark_live(&session);
        handles.remove(&session)
    };
    if let Some(mut handle) = removed {
        if let Some(forwarder) = handle.forwarder.take() {
            forwarder.abort();
        }
        true
    } else {
        false
    }
}

fn stale_binding() -> CodexRpcError {
    CodexRpcError::Connect("captured Codex binding attempt was revoked or replaced".into())
}

/// Resolve policy ownership against the `config.toml` of the Codex home the app-server uses.
fn resolve_home_policy(home: &Path, launch_args: &[String]) -> CodexPolicy {
    let config = std::fs::read_to_string(home.join("config.toml")).ok();
    CodexPolicy::resolve(config.as_deref(), launch_args)
}

/// Refuse a launch whose selected policy cannot be carried faithfully, before any app-server
/// thread is created or resumed (T-473).
fn refuse_unsupported(policy: CodexPolicy) -> Result<CodexPolicy, CodexRpcError> {
    match policy {
        CodexPolicy::Unsupported { reason } => Err(CodexRpcError::Connect(format!(
            "refusing headed Codex launch: {reason}"
        ))),
        other => Ok(other),
    }
}

fn resolve_opts_codex_home(
    opts: &SupervisorOpts,
    known_thread_id: Option<&str>,
    resume_homes: &[PathBuf],
) -> Result<PathBuf, CodexRpcError> {
    let canonical = match opts.codex_home.clone() {
        Some(home) => home,
        None => resolve_machine_codex_home_from_env(&opts.session_dir)
            .map_err(CodexRpcError::Connect)?,
    };
    let Some(tid) = known_thread_id else {
        return Ok(canonical);
    };
    resolve_resume_codex_home(&opts.session_dir, &canonical, resume_homes, tid)
        .map_err(|e| {
            CodexRpcError::Connect(format!("migrate codex rollout for thread {tid}: {e}"))
        })?
        .ok_or_else(|| {
            CodexRpcError::Connect(format!(
                "cannot resume codex thread {tid}: no rollout found"
            ))
        })
}

async fn persist_codex_launch_row(
    store: &Store,
    session: &SessionId,
    thread_id: Option<&str>,
    server: &ServerRef,
    socket: &Path,
) -> Result<(), CodexRpcError> {
    CodexRuntimeStateRepo::new(store)
        .upsert_launch(CodexRuntimeLaunch {
            runtime_id: session.clone(),
            codex_thread_id: thread_id.map(str::to_string),
            codex_home: server.codex_home(),
            app_server_sock: socket.to_path_buf(),
            app_server_pid: server.process_ledger().map(|ids| ids.os_pid),
            mcp_sidecar_pids_json: None,
            app_server_adopted: server.adopted_existing(),
        })
        .await
        .map_err(|e| {
            CodexRpcError::Connect(format!(
                "persist codex runtime launch state for {session}: {e}"
            ))
        })
}

fn defer_thread_persistence(attempt: BindingAttempt, callback: ThreadDiscovered, thread: String) {
    tokio::spawn(async move {
        let _guard = attempt.0.lifecycle.enter().await;
        if attempt.0.owner.is_revoked()
            || !attempt
                .0
                .transport
                .owns_binding(&attempt.0.session, &attempt.0.owner)
        {
            return;
        }
        // This task replaces the producer's detached spawn. Registration may follow launch;
        // retain the existing bounded registration retry, and never cancel a started write.
        callback(attempt.0.session.clone(), thread).await;
    });
}

/// Outcome of adopting or starting the single daemon-managed shared `codex app-server`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedServerReady {
    pub socket: PathBuf,
    pub adopted_existing: bool,
    pub pid: Option<u32>,
}

/// Owns app-server lifecycle, rollout discovery, notification forwarding, and inject binding for
/// headed Codex sessions.
#[derive(Clone)]
pub struct CodexBridge {
    handles: Arc<Mutex<HashMap<SessionId, Handle>>>,
    /// Daemon-managed shared `codex app-server` slots keyed by canonical shared server directory
    /// (`<state_dir>/codex-app-server`). In production all Codex agents share ONE entry.
    shared_servers: Arc<Mutex<HashMap<PathBuf, Arc<SharedServerSlot>>>>,
    transport: CodexAppServerTransport,
    lifecycles: Arc<Mutex<HashMap<SessionId, Weak<Lifecycle>>>>,
    /// Policy resolved for each session's latest launch against the Codex home it uses (T-473).
    policies: Arc<Mutex<HashMap<SessionId, CodexPolicy>>>,
    /// Verified per-thread launch config digests keyed by `(app_server_pid, thread_id)` so
    /// already-loaded threads on a surviving `codex app-server` are reloaded when config is
    /// missing or changed, without unnecessary reloads when healthy (T-997).
    loaded_config_digests: Arc<Mutex<HashMap<(u32, String), String>>>,
    /// Bridge-owned restoration registry for detached `thread/archive -> thread/unarchive`
    /// transitions (T-997 R3).
    restorations: ArchiveRestorationRegistry,
    /// Optional observer notified of child-thread subagent lifecycle transitions.
    child_observer: Arc<Mutex<Option<Arc<dyn CodexChildObserver>>>>,
}

/// The transport can inspect this bridge's exact child without keeping the bridge alive.
#[derive(Clone, Default)]
pub(super) struct OwnedChildren(Weak<Mutex<HashMap<SessionId, Handle>>>);

impl OwnedChildren {
    pub(super) fn alive(&self, session: &SessionId) -> Option<bool> {
        let handles = self.0.upgrade()?;
        let mut handles = handles.lock().unwrap();
        handles.get_mut(session)?.server.owned_child_alive()
    }
}

impl Default for CodexBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl CodexBridge {
    /// Create an empty bridge with a shared [`CodexAppServerTransport`].
    pub fn new() -> CodexBridge {
        let handles = Arc::new(Mutex::new(HashMap::new()));
        let transport =
            CodexAppServerTransport::with_owned_children(OwnedChildren(Arc::downgrade(&handles)));
        CodexBridge {
            handles,
            shared_servers: Arc::new(Mutex::new(HashMap::new())),
            transport,
            lifecycles: Arc::new(Mutex::new(HashMap::new())),
            policies: Arc::new(Mutex::new(HashMap::new())),
            loaded_config_digests: Arc::new(Mutex::new(HashMap::new())),
            restorations: ArchiveRestorationRegistry::default(),
            child_observer: Arc::new(Mutex::new(None)),
        }
    }

    fn shared_slot(&self, server_dir: &Path) -> Arc<SharedServerSlot> {
        let key = canonicalize_codex_home_path(server_dir);
        let mut map = self.shared_servers.lock().unwrap();
        map.entry(key)
            .or_insert_with(|| Arc::new(SharedServerSlot::default()))
            .clone()
    }

    /// Serialize adoption or creation of the single shared `codex app-server` for `opts.session_dir`,
    /// enforcing fail-closed `CODEX_HOME` auth-boundary isolation.
    async fn ensure_shared_server(
        &self,
        opts: SupervisorOpts,
        requested_codex_home: &Path,
        memory_limits: &nexus_common::ScopeMemoryLimits,
        adopt_only: bool,
    ) -> Result<Option<ServerRef>, CodexRpcError> {
        let slot = self.shared_slot(&opts.session_dir);
        let _guard = slot.gate.clone().lock_owned().await;

        let existing = slot.entry.lock().unwrap().clone();
        if let Some(entry) = existing {
            let live = entry.try_is_alive()
                && (cfg!(not(unix)) || std::fs::symlink_metadata(&entry.socket).is_ok());
            if live {
                if !codex_homes_match(&entry.codex_home, requested_codex_home) {
                    return Err(CodexRpcError::Connect(format!(
                        "refusing to share codex app-server across distinct CODEX_HOME auth boundaries: requested {}, shared server owns {}",
                        requested_codex_home.display(),
                        entry.codex_home.display()
                    )));
                }
                return Ok(Some(ServerRef::Shared {
                    entry,
                    adopted_existing: true,
                }));
            }
            // Shared server died: clear dead slot before adopting or spawning a replacement.
            *slot.entry.lock().unwrap() = None;
        }

        if let Some(adopted) = CodexAppServer::adopt_existing_only(&opts).await? {
            if !codex_homes_match(adopted.codex_home(), requested_codex_home) {
                return Err(CodexRpcError::Connect(format!(
                    "refusing to share adopted codex app-server across distinct CODEX_HOME auth boundaries: requested {}, shared server owns {}",
                    requested_codex_home.display(),
                    adopted.codex_home().display()
                )));
            }
            let entry = Arc::new(SharedServerEntry::new(adopted));
            *slot.entry.lock().unwrap() = Some(entry.clone());
            return Ok(Some(ServerRef::Shared {
                entry,
                adopted_existing: true,
            }));
        }

        if adopt_only {
            return Ok(None);
        }

        let spawned = CodexAppServer::start_with_memory_limits(opts, memory_limits).await?;
        let adopted_existing = spawned.adopted_existing();
        let spawned_home = spawned.codex_home().to_path_buf();
        if !codex_homes_match(&spawned_home, requested_codex_home) {
            if !adopted_existing {
                spawned.shutdown().await;
            }
            return Err(CodexRpcError::Connect(format!(
                "refusing to share codex app-server across distinct CODEX_HOME auth boundaries: requested {}, shared server owns {}",
                requested_codex_home.display(),
                spawned_home.display()
            )));
        }
        let entry = Arc::new(SharedServerEntry::new(spawned));
        *slot.entry.lock().unwrap() = Some(entry.clone());
        Ok(Some(ServerRef::Shared {
            entry,
            adopted_existing,
        }))
    }

    /// Adopt an already-running shared `codex app-server` for `opts.session_dir`, or start one
    /// before individual Codex agents resume.
    ///
    /// Serializes on the exact same `slot.gate` and enforces the exact same `CODEX_HOME`
    /// auth-boundary isolation as [`spawn_unpublished_revive_with_timeout_base`].
    pub async fn ensure_shared_server_ready(
        &self,
        mut opts: SupervisorOpts,
        memory_limits: &nexus_common::ScopeMemoryLimits,
        adopt_only: bool,
    ) -> Result<Option<SharedServerReady>, CodexRpcError> {
        if !is_shared_app_server_dir(&opts.session_dir) {
            return Err(CodexRpcError::Connect(format!(
                "ensure_shared_server_ready requires shared server dir, got {}",
                opts.session_dir.display()
            )));
        }
        let home = resolve_opts_codex_home(&opts, None, &[])?;
        opts.codex_home = Some(home.clone());
        let Some(server) = self
            .ensure_shared_server(opts, &home, memory_limits, adopt_only)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(SharedServerReady {
            socket: server.socket(),
            adopted_existing: server.adopted_existing(),
            pid: server.process_ledger().map(|ids| ids.os_pid),
        }))
    }

    /// Whether `session` is backed by the daemon-managed shared `codex app-server`.
    pub fn is_shared_session(&self, session: &SessionId) -> bool {
        self.handles
            .lock()
            .unwrap()
            .get(session)
            .is_some_and(|handle| handle.server.is_shared())
    }

    /// Attach an observer for child-thread subagent lifecycle changes across every forwarder
    /// spawned by this bridge.
    pub fn set_child_observer(&self, observer: Arc<dyn CodexChildObserver>) {
        *self.child_observer.lock().unwrap() = Some(observer);
    }

    /// The approval/sandbox policy the latest launch of `session` resolved (T-473), for the
    /// headed TUI attached to the same app-server. `None` before any launch.
    pub fn launch_policy(&self, session: &SessionId) -> Option<CodexPolicy> {
        self.policies.lock().unwrap().get(session).copied()
    }

    fn record_policy(
        &self,
        session: &SessionId,
        home: &Path,
        launch_args: &[String],
    ) -> CodexPolicy {
        let policy = resolve_home_policy(home, launch_args);
        self.policies
            .lock()
            .unwrap()
            .insert(session.clone(), policy);
        policy
    }

    /// Clone the inject transport so routing code can deliver turns to discovered codex threads.
    pub fn transport(&self) -> CodexAppServerTransport {
        self.transport.clone()
    }

    fn lifecycle(&self, session: &SessionId) -> Arc<Lifecycle> {
        let mut lifecycles = self.lifecycles.lock().unwrap();
        lifecycles.retain(|_, lifecycle| lifecycle.strong_count() != 0);
        if let Some(lifecycle) = lifecycles.get(session).and_then(Weak::upgrade) {
            return lifecycle;
        }
        let lifecycle = Arc::new(Lifecycle::default());
        lifecycles.insert(session.clone(), Arc::downgrade(&lifecycle));
        lifecycle
    }

    /// Whether `session` has a live app-server handle tracked by this bridge.
    pub fn has(&self, session: &SessionId) -> bool {
        self.handles.lock().unwrap().contains_key(session)
    }

    pub fn tracked_sessions(&self) -> Vec<SessionId> {
        self.handles.lock().unwrap().keys().cloned().collect()
    }

    /// Physical cleanup of kernel-confirmed owned-child exits, without changing bindings,
    /// inspecting input health, scheduling replacements, or charging a restart budget.
    pub fn reap_exited_owned_children(&self) {
        for handle in self.handles.lock().unwrap().values_mut() {
            if let ServerRef::Exclusive(server) = &mut handle.server {
                server.reap_exited_owned_child();
            }
        }
        let slots: Vec<_> = self
            .shared_servers
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for slot in slots {
            if let Some(entry) = slot.entry.lock().unwrap().as_ref() {
                if let Some(server) = entry.server.lock().unwrap().as_mut() {
                    server.reap_exited_owned_child();
                }
            }
        }
    }

    /// Return the current app-server process ledger for a live handle this bridge spawned.
    pub fn process_ledger(&self, session: &SessionId) -> Option<RuntimeProcessIds> {
        self.handles
            .lock()
            .unwrap()
            .get(session)
            .and_then(|handle| handle.server.process_ledger())
    }

    /// Schedule shared native retirement, then synchronously retire a captured host viewer.
    /// The completion runs after native proof, before revocation, with replacement excluded.
    pub fn kill_shared_with_completion<F>(&self, session: &SessionId, complete: F) -> bool
    where
        F: FnOnce() -> bool + Send + 'static,
    {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return false;
        };
        let handles = self.handles.lock().unwrap();
        let Some(handle) = handles.get(session) else {
            return false;
        };
        let Some(shared_server) = handle.server.shared_entry() else {
            return false;
        };
        let Some(captured) = self.transport.capture_shared_binding(session) else {
            return false;
        };
        if !captured.begin_retirement() {
            return false;
        }
        let lifecycle = Arc::clone(&handle.lifecycle);
        let retained_handles = Arc::clone(&self.handles);
        let transport = self.transport.clone();
        let session = session.clone();
        drop(handles);
        runtime.spawn(async move {
            retire_shared_session(
                retained_handles,
                transport,
                session,
                lifecycle,
                shared_server,
                captured,
                Some(Box::new(complete)),
            )
            .await;
        });
        true
    }

    /// Await native proof before retiring a captured host viewer. False is never converted
    /// into success by the viewer result; a changed/missing shared owner refuses this operation.
    pub async fn kill_shared_and_wait_with_completion<F>(
        &self,
        session: &SessionId,
        complete: F,
    ) -> bool
    where
        F: FnOnce() -> bool + Send + 'static,
    {
        let captured = {
            let handles = self.handles.lock().unwrap();
            let Some(handle) = handles.get(session) else {
                return false;
            };
            let Some(shared_server) = handle.server.shared_entry() else {
                return false;
            };
            let Some(captured) = self.transport.capture_shared_binding(session) else {
                return false;
            };
            if !captured.begin_retirement() {
                return false;
            }
            (Arc::clone(&handle.lifecycle), shared_server, captured)
        };
        retire_shared_session(
            Arc::clone(&self.handles),
            self.transport.clone(),
            session.clone(),
            captured.0,
            captured.1,
            captured.2,
            Some(Box::new(complete)),
        )
        .await
    }

    /// Schedule exact session retirement. Shared sessions keep their observer/native-control
    /// authority until interrupt and settlement finish; this return is dispatch, not exit proof.
    pub fn kill(&self, session: &SessionId) -> bool {
        let mut handles = self.handles.lock().unwrap();
        if handles
            .get(session)
            .is_some_and(|handle| handle.server.is_shared())
        {
            drop(handles);
            return self.kill_shared_with_completion(session, || true);
        }
        self.transport.unbind(session);
        self.transport.unmark_live(session);
        let Some(handle) = handles.remove(session) else {
            return false;
        };
        drop(handles);
        retire_handle(handle);
        true
    }

    /// Remove one session and await bounded shutdown/reap of its app-server subprocess (for
    /// exclusive per-session handles). When backed by the daemon-managed shared `codex app-server`,
    /// per-agent teardown interrupts any active native turn on the captured `(client, thread, turn)`
    /// binding and awaits bounded terminal/idle settlement BEFORE detaching this session's
    /// forwarder and transport binding (failing closed `false` if native stop is unconfirmed),
    /// while NEVER terminating the shared app-server or disrupting sibling agents.
    pub async fn kill_and_wait(&self, session: &SessionId) -> bool {
        enum KillPlan {
            Missing,
            Exclusive(Handle),
            Shared {
                lifecycle: Arc<Lifecycle>,
                shared_server: Arc<SharedServerEntry>,
                captured: Option<super::transport::CapturedSharedBinding>,
            },
        }
        let plan = {
            let mut handles = self.handles.lock().unwrap();
            match handles.get(session) {
                None => {
                    self.transport.unbind(session);
                    self.transport.unmark_live(session);
                    KillPlan::Missing
                }
                Some(handle) if handle.server.is_shared() => KillPlan::Shared {
                    lifecycle: Arc::clone(&handle.lifecycle),
                    shared_server: handle
                        .server
                        .shared_entry()
                        .expect("shared handle checked above"),
                    captured: self.transport.capture_shared_binding(session),
                },
                Some(_) => {
                    self.transport.unbind(session);
                    self.transport.unmark_live(session);
                    KillPlan::Exclusive(handles.remove(session).expect("checked above"))
                }
            }
        };
        match plan {
            KillPlan::Missing => false,
            KillPlan::Exclusive(mut handle) => {
                if let Some(f) = handle.forwarder.take() {
                    f.abort();
                }
                if let ServerRef::Exclusive(mut server) = handle.server {
                    let done = CancellationToken::new();
                    *handle.lifecycle.retirement.lock().unwrap() = Some(done.clone());
                    let _done = RetirementDone(done);
                    let _ = tokio::time::timeout(Duration::from_secs(7), server.terminate_owner())
                        .await;
                }
                true
            }
            KillPlan::Shared {
                lifecycle,
                shared_server,
                captured,
            } => {
                let Some(captured) = captured else {
                    return false;
                };
                if !captured.begin_retirement() {
                    return false;
                }
                retire_shared_session(
                    Arc::clone(&self.handles),
                    self.transport.clone(),
                    session.clone(),
                    lifecycle,
                    shared_server,
                    captured,
                    None,
                )
                .await
            }
        }
    }

    /// Detach a survivable (transient systemd-scoped and currently live) `codex app-server`
    /// session during graceful daemon shutdown without signaling the server or removing
    /// `codex.sock` / `app-server.pid`. Returns `false` if not survivable; the caller must then
    /// complete native session retirement before removing its viewer.
    ///
    /// For shared-server sessions, this detaches ONLY the per-session forwarder/binding and
    /// reports whether the shared server is detached-survivable; the single shared server itself
    /// is handed off once by [`finalize_for_shutdown`](Self::finalize_for_shutdown).
    pub fn detach_for_shutdown(&self, session: &SessionId) -> bool {
        let mut handle = {
            let mut handles = self.handles.lock().unwrap();
            let Some(handle) = handles.get_mut(session) else {
                return false;
            };
            if !handle.server.is_detached_survivable() {
                return false;
            }
            let mut removed = handles.remove(session).expect("checked above");
            match &mut removed.server {
                ServerRef::Exclusive(server) => {
                    if !server.detach() {
                        handles.insert(session.clone(), removed);
                        return false;
                    }
                }
                ServerRef::Shared { .. } => {}
            }
            removed
        };
        self.policies.lock().unwrap().remove(session);
        self.transport.unbind(session);
        self.transport.unmark_live(session);
        if let Some(f) = handle.forwarder.take() {
            f.abort();
        }
        true
    }

    /// Finalize all remaining Codex bridge handles and daemon-managed shared `codex app-server`
    /// instances at the end of graceful daemon shutdown.
    ///
    /// Survivable scoped shared servers are detached cleanly (leaving their `nexus-codex-app-server-*`
    /// scope, socket, and PID sidecar intact for boot adoption); non-scoped shared servers and any
    /// remaining non-detached exclusive handles are terminated and awaited.
    pub async fn finalize_for_shutdown(&self) -> usize {
        let sessions = self.tracked_sessions();
        let mut terminated = 0;
        for id in sessions {
            // Preserve survivable scoped sessions non-destructively (never cancel native turns).
            if self.detach_for_shutdown(&id) {
                continue;
            }
            if self.kill_and_wait(&id).await {
                terminated += 1;
            }
        }
        let slots: Vec<Arc<SharedServerSlot>> = {
            let mut map = self.shared_servers.lock().unwrap();
            map.drain().map(|(_, slot)| slot).collect()
        };
        for slot in slots {
            let _guard = slot.gate.clone().lock_owned().await;
            let entry = slot.entry.lock().unwrap().take();
            let Some(entry) = entry else {
                continue;
            };
            if entry.is_detached_survivable() && entry.detach() {
                continue;
            }
            if let Some(mut server) = entry.take_server() {
                let _ =
                    tokio::time::timeout(Duration::from_secs(7), server.terminate_owner()).await;
                terminated += 1;
            }
        }
        terminated
    }

    /// Retire only the captured pending viewer's owner, never a replacement runtime binding.
    pub fn kill_pending_viewer(
        &self,
        session: &SessionId,
        binding: &super::transport::CodexViewerReadiness,
    ) {
        let mut handles = self.handles.lock().unwrap();
        if !binding.is_current() {
            return;
        }
        self.transport.unbind(session);
        self.transport.unmark_live(session);
        if let Some(handle) = handles.remove(session) {
            retire_handle(handle);
        }
    }

    /// Remove every tracked session, abort all forwarders, unbind injection, and shut down all
    /// owned app-server subprocesses (including any non-detached shared servers). Returns the
    /// number of session handles removed.
    pub fn kill_all(&self) -> usize {
        let count = {
            let mut handles = self.handles.lock().unwrap();
            let count = handles.len();
            self.transport.unbind_all();
            for (session, handle) in handles.drain() {
                self.transport.unmark_live(&session);
                retire_handle(handle);
            }
            count
        };
        let slots: Vec<Arc<SharedServerSlot>> = {
            let mut map = self.shared_servers.lock().unwrap();
            map.drain().map(|(_, slot)| slot).collect()
        };
        for slot in slots {
            if let Some(entry) = slot.entry.lock().unwrap().take() {
                if let Some(mut server) = entry.take_server() {
                    if let Ok(rt) = tokio::runtime::Handle::try_current() {
                        rt.spawn(async move {
                            server.terminate_owner().await;
                        });
                    } else {
                        drop(server);
                    }
                }
            }
        }
        count
    }

    /// Start the app-server data plane for `session` and spawn a background discovery task.
    ///
    /// Returns the app-server socket path immediately. The caller should launch the human TUI with
    /// `codex --remote unix://<sock>`; once that TUI writes its rollout, the discovery task resumes
    /// the thread and binds [`CodexAppServerTransport`].
    pub async fn launch(
        &self,
        session: SessionId,
        opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
    ) -> Result<PathBuf, CodexRpcError> {
        self.launch_with_options(session, opts, events, BridgeLaunchOptions::default())
            .await
    }

    /// Recommend the outer revive attempt timeout for resuming `thread_id`, scaling above `base`
    /// only when the persisted rollout exceeds the small-session threshold (64 MiB). Read-only:
    /// never migrates or modifies rollout files on disk.
    pub fn recommended_revive_timeout(
        &self,
        base: Duration,
        state_dir: &str,
        session: &SessionId,
        thread_id: &str,
        resume_codex_homes: &[PathBuf],
    ) -> Duration {
        let session_dir = PathBuf::from(state_dir)
            .join("codex-sessions")
            .join(session.0.as_str());
        let canonical_home = resolve_machine_codex_home_from_env(&session_dir).ok();
        recommended_revive_timeout_in(
            base,
            &session_dir,
            canonical_home.as_deref(),
            thread_id,
            resume_codex_homes,
        )
    }

    /// Phase 2 (outside `LifecycleGate`): start app-server, connect, and resume `known_thread_id`
    /// without inserting into `self.handles` or `self.transport`.
    pub async fn spawn_unpublished_revive(
        &self,
        opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
        options: BridgeLaunchOptions,
    ) -> Result<UnpublishedCodexBridge, CodexRpcError> {
        self.spawn_unpublished_revive_with_timeout_base(
            opts,
            events,
            options,
            ADAPTIVE_RESUME_BASE_TIMEOUT,
        )
        .await
    }

    /// Phase 2 (outside `LifecycleGate`) with an explicit base timeout floor for adaptive
    /// `thread/resume` scaling.
    pub async fn spawn_unpublished_revive_with_timeout_base(
        &self,
        opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
        options: BridgeLaunchOptions,
        base_timeout: Duration,
    ) -> Result<UnpublishedCodexBridge, CodexRpcError> {
        self.spawn_unpublished_revive_with_timeout_base_and_proxy(
            opts,
            events,
            options,
            base_timeout,
            None,
        )
        .await
    }

    /// Phase 2 (outside `LifecycleGate`) with an explicit base timeout floor and optional
    /// per-session Nexus Proxy base URL (`T-1660`).
    pub async fn spawn_unpublished_revive_with_timeout_base_and_proxy(
        &self,
        opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
        options: BridgeLaunchOptions,
        base_timeout: Duration,
        proxy_base_url: Option<String>,
    ) -> Result<UnpublishedCodexBridge, CodexRpcError> {
        self.unpublished_revive_with_timeout_base_inner(
            opts,
            events,
            options,
            base_timeout,
            false,
            proxy_base_url.as_deref(),
        )
        .await?
        .ok_or_else(|| CodexRpcError::Connect("codex app-server failed to start".into()))
    }

    /// Phase 2 (outside `LifecycleGate`) in adopt-only mode: adopts an already-running
    /// app-server at `opts.session_dir/codex.sock` and resumes `known_thread_id` without ever
    /// spawning a replacement `codex app-server` subprocess.
    ///
    /// Returns `Ok(None)` immediately when no live upstream app-server can be adopted, before any
    /// subprocess spawn or `thread/resume` RPC.
    pub async fn adopt_unpublished_revive_with_timeout_base(
        &self,
        opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
        options: BridgeLaunchOptions,
        base_timeout: Duration,
    ) -> Result<Option<UnpublishedCodexBridge>, CodexRpcError> {
        self.unpublished_revive_with_timeout_base_inner(
            opts,
            events,
            options,
            base_timeout,
            true,
            None,
        )
        .await
    }

    async fn unpublished_revive_with_timeout_base_inner(
        &self,
        mut opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
        options: BridgeLaunchOptions,
        base_timeout: Duration,
        adopt_only: bool,
        proxy_base_url: Option<&str>,
    ) -> Result<Option<UnpublishedCodexBridge>, CodexRpcError> {
        let tid = options.known_thread_id.ok_or_else(|| {
            CodexRpcError::Connect("unpublished codex revive requires known_thread_id".into())
        })?;
        let shared_mode = is_shared_app_server_dir(&opts.session_dir);
        let resume_cwd = opts
            .cwd
            .as_deref()
            .and_then(|p| p.to_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        if shared_mode && resume_cwd.is_none() {
            return Err(CodexRpcError::Connect(
                "refusing shared codex revive without explicit per-session cwd".into(),
            ));
        }
        let thread_config = thread_launch_config_from_opts_with_launch_config(
            &opts,
            options.launch_config.as_ref(),
        );
        let (home, policy, mut server) = if shared_mode {
            let home = resolve_opts_codex_home(&opts, Some(&tid), &options.resume_codex_homes)?;
            let policy = refuse_unsupported(resolve_home_policy(&home, &options.launch_args))?;
            opts.codex_home = Some(home.clone());
            let Some(server) = self
                .ensure_shared_server(opts, &home, &options.memory_limits, adopt_only)
                .await?
            else {
                return Ok(None);
            };
            (home, policy, server)
        } else if adopt_only {
            let Some(mut server) = CodexAppServer::adopt_existing_only(&opts).await? else {
                return Ok(None);
            };
            let home = resolve_opts_codex_home(&opts, Some(&tid), &options.resume_codex_homes)?;
            server.codex_home = home.clone();
            let policy = refuse_unsupported(resolve_home_policy(&home, &options.launch_args))?;
            (home, policy, ServerRef::Exclusive(server))
        } else {
            let home = resolve_opts_codex_home(&opts, Some(&tid), &options.resume_codex_homes)?;
            opts.codex_home = Some(home.clone());
            // Validate policy before spawning any app-server subprocess.
            let policy = refuse_unsupported(resolve_home_policy(&home, &options.launch_args))?;
            // Thread is stopped (exclusive cold spawn); trim oversized rollouts at the last
            // compaction point before starting the app-server so thread/resume stays fast.
            if let Some(rollout_path) = rollout_with_thread_id(&home.join("sessions"), &tid) {
                let _ = tokio::task::spawn_blocking(move || {
                    crate::rollout_trim::try_auto_trim_codex_rollout(&rollout_path)
                })
                .await;
            }
            let server = CodexAppServer::start_with_memory_limits_launch_config_and_proxy(
                opts,
                &options.memory_limits,
                options.launch_config.as_ref(),
                proxy_base_url,
            )
            .await?;
            (home, policy, ServerRef::Exclusive(server))
        };
        let rollout_root = home.join("sessions");
        let rollout_path = rollout_with_thread_id(&rollout_root, &tid);
        let resume_timeout = adaptive_resume_timeout_for_rollout(
            base_timeout.max(ADAPTIVE_RESUME_BASE_TIMEOUT),
            rollout_path.as_deref(),
        );
        let socket = server.socket();
        let server_pid = server.process_ledger().map(|ids| ids.os_pid);
        let owner = self
            .transport
            .create_unpublished_owner(Some(tid.clone()), options.model_reporting);
        let restorations = self.restorations.clone();
        let loaded_config_digests = self.loaded_config_digests.clone();
        let runtime_store_for_gate = options.runtime_store.clone();
        let transport_for_gate = self.transport.clone();
        let resume_fut = async {
            let c = Arc::new(
                CodexAppServerClient::connect_with_tracker(&socket, "nexus-bridge", owner.clone())
                    .await?,
            );
            let outcome = resume_with_config_reconciliation(
                &transport_for_gate,
                &c,
                &owner,
                &restorations,
                &loaded_config_digests,
                runtime_store_for_gate.as_deref(),
                None,
                &socket,
                Some(home.as_path()),
                &tid,
                resume_cwd.as_deref(),
                policy,
                &thread_config,
                resume_timeout,
                server_pid,
            )
            .await?;
            let (resume, before_resume, verified_digest, pending_reconcile, _thread_guard) =
                match outcome {
                    ReconcileOutcome::Ready {
                        resume,
                        before_resume,
                        verified_digest,
                        thread_guard,
                    } => (
                        resume,
                        before_resume,
                        verified_digest,
                        None,
                        Some(thread_guard),
                    ),
                    ReconcileOutcome::ArchiveRestorationPending(error) => return Err(error),
                    ReconcileOutcome::DeferredActiveTurn {
                        resume,
                        before_resume,
                    } => {
                        let gate = Arc::new(DeferredConfigReconcile::new(
                            None,
                            transport_for_gate.clone(),
                            c.clone(),
                            socket.clone(),
                            Some(home.clone()),
                            tid.clone(),
                            resume_cwd.clone(),
                            policy,
                            thread_config.clone(),
                            resume_timeout,
                            server_pid,
                            loaded_config_digests.clone(),
                            runtime_store_for_gate.clone(),
                            restorations.clone(),
                        ));
                        (resume, before_resume, None, Some(gate), None)
                    }
                };
            seed_resumed_owner(&owner, &tid, &resume, before_resume)?;
            record_in_memory_digest(
                &loaded_config_digests,
                server_pid,
                &tid,
                verified_digest.as_deref(),
            );
            Ok::<_, CodexRpcError>((c, verified_digest, pending_reconcile))
        };
        let (client, launch_config_digest, pending_reconcile) = match tokio::select! {
            biased;
            _ = wait_for_server_exit(&mut server) => {
                Err(CodexRpcError::Connect(
                    "Codex app-server exited during thread/resume".into(),
                ))
            }
            result = resume_fut => result,
        } {
            Ok(res) => res,
            Err(err) => {
                owner.revoke_owner();
                if let ServerRef::Exclusive(server) = server {
                    server.shutdown().await;
                }
                return Err(err);
            }
        };
        Ok(Some(UnpublishedCodexBridge {
            server,
            client,
            owner,
            thread_id: tid,
            rollout_root,
            rollout_path,
            socket,
            events,
            tool_observations: options.tool_observations,
            approvals: options.approvals,
            questions: options.questions.clone(),
            hook_records: options.hook_records,
            child_observer: self.child_observer.lock().unwrap().clone(),
            on_thread_discovered: options.on_thread_discovered,
            runtime_store: options.runtime_store,
            launch_config_digest,
            pending_reconcile,
        }))
    }

    /// Phase 3 (under `LifecycleGate`): atomically publish into `self.handles` and `self.transport`.
    pub async fn publish_revive(
        &self,
        session: SessionId,
        u: UnpublishedCodexBridge,
    ) -> Result<(), CodexRpcError> {
        let new_ledger = u.server.process_ledger();
        let pid = new_ledger.map(|ids| ids.os_pid);
        if let Some(gate) = &u.pending_reconcile {
            gate.set_session(session.clone());
        }
        let reconcile_gate: Option<Arc<dyn ConfigReconcileGate>> = u
            .pending_reconcile
            .map(|gate| gate as Arc<dyn ConfigReconcileGate>);
        u.owner.set_rollout_source(
            &u.thread_id,
            Some(u.rollout_root.clone()),
            u.rollout_path.clone(),
        );
        record_in_memory_digest(
            &self.loaded_config_digests,
            pid,
            &u.thread_id,
            u.launch_config_digest.as_deref(),
        );
        if let Some(store) = &u.runtime_store {
            let repo = CodexRuntimeStateRepo::new(store);
            let _ =
                persist_codex_launch_row(store, &session, Some(&u.thread_id), &u.server, &u.socket)
                    .await;
            let _ = repo
                .set_thread(&session, &u.thread_id, u.rollout_path)
                .await;
            let _ = repo
                .set_launch_config_digest(&session, u.launch_config_digest.as_deref())
                .await;
        }
        let forwarder = spawn_codex_forwarder_with_hooks(
            session.clone(),
            u.client.clone(),
            u.events,
            Arc::new(BrokeredApprovals::new(u.approvals).with_hook_records(u.hook_records.clone())),
            u.owner.clone(),
            u.tool_observations,
            CodexThreadScope::bound(u.thread_id.clone(), Some(u.rollout_root)),
            u.questions.map(|q| q.config_for(&session)),
            u.child_observer,
            u.hook_records,
        );
        let lifecycle = self.lifecycle(&session);
        let identity = Arc::new(());
        let owner = u.owner.clone();
        let old = {
            let mut handles = self.handles.lock().unwrap();
            match pid {
                Some(p) => self.transport.mark_live_with_pid(session.clone(), p),
                None => self.transport.mark_live(session.clone()),
            }
            if !self.transport.publish_unpublished_binding_with_reconcile(
                &session,
                &owner,
                u.client,
                u.thread_id.clone(),
                reconcile_gate,
            ) {
                forwarder.abort();
                drop(handles);
                owner.revoke_owner();
                if let ServerRef::Exclusive(server) = u.server {
                    server.shutdown().await;
                }
                return Err(stale_binding());
            }
            handles.insert(
                session.clone(),
                Handle {
                    identity: identity.clone(),
                    lifecycle: lifecycle.clone(),
                    server: u.server,
                    forwarder: Some(forwarder),
                    thread_id: Some(u.thread_id.clone()),
                    socket: u.socket,
                },
            )
        };
        if let Some(mut old) = old {
            match &mut old.server {
                ServerRef::Exclusive(server)
                    if new_ledger.is_some() && server.process_ledger() == new_ledger =>
                {
                    server.disarm_drop_for_handoff();
                    if let Some(f) = old.forwarder.take() {
                        f.abort();
                    }
                }
                ServerRef::Exclusive(_) => {
                    retire_handle(old);
                }
                ServerRef::Shared { .. } => {
                    if let Some(f) = old.forwarder.take() {
                        f.abort();
                    }
                }
            }
        }
        if let Some(cb) = u.on_thread_discovered {
            let attempt = BindingAttempt::for_published(
                self.transport(),
                session,
                identity,
                owner,
                lifecycle,
            );
            defer_thread_persistence(attempt, cb, u.thread_id);
        }
        Ok(())
    }

    /// Start the app-server data plane for `session` with optional revive/persistence behavior.
    ///
    /// If `known_thread_id` is present, the bridge resumes and binds that thread immediately on its
    /// own JSON-RPC connection. Otherwise it waits for the human TUI to create a rollout and binds
    /// the discovered thread, matching the fresh-headed launch flow.
    pub async fn launch_with_options(
        &self,
        session: SessionId,
        opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
        options: BridgeLaunchOptions,
    ) -> Result<PathBuf, CodexRpcError> {
        self.launch_with_options_and_proxy(session, opts, events, options, None)
            .await
    }

    pub async fn launch_with_options_and_proxy(
        &self,
        session: SessionId,
        mut opts: SupervisorOpts,
        events: Arc<dyn EventSink>,
        options: BridgeLaunchOptions,
        proxy_base_url: Option<String>,
    ) -> Result<PathBuf, CodexRpcError> {
        let BridgeLaunchOptions {
            model_reporting,
            known_thread_id,
            resume_codex_homes,
            on_thread_discovered,
            runtime_store,
            force_fresh_app_server,
            create_thread_if_missing,
            tool_observations,
            approvals: approval_port,
            questions,
            hook_records,
            launch_args,
            memory_limits,
            launch_config,
        } = options;
        let approvals: Arc<dyn ApprovalHandler> =
            Arc::new(BrokeredApprovals::new(approval_port).with_hook_records(hook_records.clone()));
        let child_observer = self.child_observer.lock().unwrap().clone();
        let await_binding = known_thread_id.is_some();
        let shared_mode = is_shared_app_server_dir(&opts.session_dir);
        if shared_mode
            && opts
                .cwd
                .as_deref()
                .and_then(|p| p.to_str())
                .filter(|s| !s.is_empty())
                .is_none()
        {
            return Err(CodexRpcError::Connect(
                "refusing shared codex launch without explicit per-session cwd".into(),
            ));
        }

        let home = resolve_opts_codex_home(&opts, known_thread_id.as_deref(), &resume_codex_homes)?;
        opts.codex_home = Some(home.clone());
        let policy = refuse_unsupported(self.record_policy(&session, &home, &launch_args))?;
        let rollout_root = home.join("sessions");
        let resume_cwd = opts.cwd.clone();
        let thread_config =
            thread_launch_config_from_opts_with_launch_config(&opts, launch_config.as_ref());

        let existing_handle = {
            let mut handles = self.handles.lock().unwrap();
            let existing_dead = handles
                .get_mut(&session)
                .is_some_and(|h| h.server.owned_child_alive() == Some(false));
            if existing_dead {
                self.transport.unbind(&session);
                self.transport.unmark_live(&session);
                if let Some(dead) = handles.remove(&session) {
                    retire_handle(dead);
                }
                None
            } else {
                handles.get(&session).map(|h| {
                    (
                        h.socket.clone(),
                        h.thread_id.clone(),
                        h.server.process_ledger().map(|ids| ids.os_pid),
                        h.identity.clone(),
                        h.server.codex_home(),
                        h.server.is_shared(),
                    )
                })
            }
        };
        if let Some((sock_path, thread_id, known_pid, identity, existing_home, existing_shared)) =
            existing_handle
        {
            if (shared_mode || existing_shared) && !codex_homes_match(&existing_home, &home) {
                return Err(CodexRpcError::Connect(format!(
                    "refusing to share codex app-server across distinct CODEX_HOME auth boundaries: requested {}, shared server owns {}",
                    home.display(),
                    existing_home.display()
                )));
            }
            {
                let handles = self.handles.lock().unwrap();
                if !handles
                    .get(&session)
                    .is_some_and(|handle| Arc::ptr_eq(&handle.identity, &identity))
                {
                    return Err(stale_binding());
                }
                match known_pid {
                    Some(pid) => self.transport.mark_live_with_pid(session.clone(), pid),
                    None => self.transport.mark_live(session.clone()),
                }
            }
            let desired_thread_id = known_thread_id.clone().or(thread_id);
            let bound_thread_id = self.transport.bound_thread_id(&session);
            let has_thread_config = thread_config.config.as_ref().is_some_and(|c| !c.is_empty());
            let config_needs_reconcile =
                match (desired_thread_id.as_deref(), bound_thread_id.as_deref()) {
                    (Some(tid), Some(bound)) if tid == bound => {
                        let stored = stored_launch_config_digest(
                            &self.loaded_config_digests,
                            runtime_store.as_deref(),
                            Some(&session),
                            known_pid,
                            tid,
                        )
                        .await;
                        if has_thread_config {
                            let expected = known_pid.map(|pid| {
                                thread_launch_config_digest(pid, tid, policy, &thread_config)
                            });
                            self.transport.config_reconcile_pending(&session)
                                || expected.is_none()
                                || stored != expected
                        } else {
                            self.transport.config_reconcile_pending(&session) || stored.is_some()
                        }
                    }
                    _ => false,
                };
            let needs_bind = config_needs_reconcile
                || match desired_thread_id.as_deref() {
                    Some(thread_id) => bound_thread_id.as_deref() != Some(thread_id),
                    None => bound_thread_id.is_none(),
                };
            if needs_bind {
                let attempt = {
                    let handles = self.handles.lock().unwrap();
                    if !handles
                        .get(&session)
                        .is_some_and(|handle| Arc::ptr_eq(&handle.identity, &identity))
                    {
                        return Err(stale_binding());
                    }
                    let attempt = BindingAttempt::new(
                        self.transport(),
                        session.clone(),
                        identity.clone(),
                        desired_thread_id.clone(),
                        self.lifecycle(&session),
                        model_reporting.clone(),
                    );
                    if config_needs_reconcile {
                        self.transport
                            .fence_binding_while_candidate(&session, &attempt.0.owner);
                    }
                    attempt
                };
                let lifecycle_guard = attempt.enter().await?;
                if create_thread_if_missing && desired_thread_id.is_none() {
                    create_and_bind_thread(
                        self.handles.clone(),
                        self.transport(),
                        self.loaded_config_digests.clone(),
                        attempt.clone(),
                        session.clone(),
                        sock_path.clone(),
                        known_pid,
                        rollout_root.clone(),
                        resume_cwd,
                        on_thread_discovered,
                        runtime_store,
                        events,
                        tool_observations,
                        approvals,
                        policy,
                        thread_config.clone(),
                        questions.clone(),
                        child_observer.clone(),
                        hook_records.clone(),
                    )
                    .await?;
                } else {
                    if await_binding || config_needs_reconcile {
                        bind_thread(
                            self.handles.clone(),
                            self.transport(),
                            self.loaded_config_digests.clone(),
                            self.restorations.clone(),
                            attempt.clone(),
                            session.clone(),
                            sock_path.clone(),
                            known_pid,
                            rollout_root,
                            desired_thread_id,
                            resume_cwd,
                            on_thread_discovered,
                            runtime_store,
                            events,
                            tool_observations,
                            approvals,
                            policy,
                            thread_config.clone(),
                            questions.clone(),
                            child_observer.clone(),
                            hook_records.clone(),
                        )
                        .await?;
                    } else {
                        spawn_binding_task(
                            lifecycle_guard,
                            self.handles.clone(),
                            self.transport(),
                            self.loaded_config_digests.clone(),
                            self.restorations.clone(),
                            attempt.clone(),
                            session.clone(),
                            sock_path.clone(),
                            known_pid,
                            rollout_root,
                            desired_thread_id,
                            resume_cwd,
                            on_thread_discovered,
                            runtime_store,
                            events,
                            tool_observations,
                            approvals,
                            policy,
                            thread_config.clone(),
                            questions.clone(),
                            child_observer.clone(),
                            hook_records.clone(),
                        );
                    }
                }
            }
            if !self
                .handles
                .lock()
                .unwrap()
                .get(&session)
                .is_some_and(|handle| Arc::ptr_eq(&handle.identity, &identity))
            {
                return Err(stale_binding());
            }
            return Ok(sock_path);
        }

        tracing::info!(
            target: "nexus::codex_bridge",
            session = %session,
            known_thread_id = known_thread_id.as_deref().unwrap_or(""),
            "codex bridge: starting app-server"
        );
        let attempt = {
            let handles = self.handles.lock().unwrap();
            if handles.contains_key(&session) {
                return Err(stale_binding());
            }
            BindingAttempt::new(
                self.transport(),
                session.clone(),
                Arc::new(()),
                known_thread_id.clone(),
                self.lifecycle(&session),
                model_reporting,
            )
        };
        let lifecycle_guard = attempt.enter().await?;
        if force_fresh_app_server && !shared_mode {
            let stale_sock = opts.session_dir.join("codex.sock");
            if let Err(error) = std::fs::remove_file(&stale_sock) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(
                        target: "nexus::codex_bridge",
                        session = %session,
                        socket = %stale_sock.display(),
                        error = %error,
                        "codex bridge: failed to remove stale app-server socket before forced revive"
                    );
                }
            }
        }
        let server: ServerRef = if shared_mode {
            tokio::select! {
                server = self.ensure_shared_server(opts, &home, &memory_limits, false) => {
                    server?.ok_or_else(|| CodexRpcError::Connect("shared codex app-server failed to start".into()))?
                }
                _ = attempt.0.owner.revoked() => return Err(stale_binding()),
            }
        } else {
            tokio::select! {
                server = CodexAppServer::start_with_memory_limits_launch_config_and_proxy(
                    opts,
                    &memory_limits,
                    launch_config.as_ref(),
                    proxy_base_url.as_deref(),
                ) => {
                    ServerRef::Exclusive(server?)
                }
                _ = attempt.0.owner.revoked() => return Err(stale_binding()),
            }
        };
        if !attempt.is_current() {
            if let ServerRef::Exclusive(server) = server {
                server.shutdown().await;
            }
            return Err(stale_binding());
        }
        let sock_path = server.socket();
        tracing::info!(
            target: "nexus::codex_bridge",
            session = %session,
            socket = %sock_path.display(),
            shared = server.is_shared(),
            "codex bridge: app-server ready"
        );
        if let Some(store) = &runtime_store {
            if let Err(e) = persist_codex_launch_row(
                store,
                &session,
                known_thread_id.as_deref(),
                &server,
                &sock_path,
            )
            .await
            {
                if let ServerRef::Exclusive(server) = server {
                    server.shutdown().await;
                }
                return Err(e);
            }
        }

        let app_server_pid = server.process_ledger().map(|ids| ids.os_pid);
        let stale_server = {
            let mut handles = self.handles.lock().unwrap();
            if !attempt.is_current() {
                Some(server)
            } else {
                handles.insert(
                    session.clone(),
                    Handle {
                        identity: attempt.0.handle.clone(),
                        lifecycle: attempt.0.lifecycle.clone(),
                        server,
                        forwarder: None,
                        thread_id: None,
                        socket: sock_path.clone(),
                    },
                );
                // Mark the session alive NOW (the app-server process is up) so the heartbeat keeper reads
                // it "online" and it shows in the roster / web console immediately — the turn binding only
                // lands after first-turn discovery, which would otherwise leave it "offline" until then.
                // Pid-backed when this daemon spawned the process, so liveness stays process-backed (
                // the keeper must not kill an idle pre-thread codex; a stale stamp must not mask a dead
                // one). Adopted sockets stay stamp-only and rely on the fast turn binding.
                match app_server_pid {
                    Some(pid) => self.transport.mark_live_with_pid(session.clone(), pid),
                    None => self.transport.mark_live(session.clone()),
                }
                None
            }
        };
        if let Some(ServerRef::Exclusive(server)) = stale_server {
            server.shutdown().await;
            return Err(stale_binding());
        } else if stale_server.is_some() {
            return Err(stale_binding());
        }

        if create_thread_if_missing && known_thread_id.is_none() {
            if let Err(error) = create_and_bind_thread(
                self.handles.clone(),
                self.transport(),
                self.loaded_config_digests.clone(),
                attempt.clone(),
                session.clone(),
                sock_path.clone(),
                app_server_pid,
                rollout_root.clone(),
                resume_cwd,
                on_thread_discovered,
                runtime_store,
                events,
                tool_observations,
                approvals,
                policy,
                thread_config.clone(),
                questions.clone(),
                child_observer.clone(),
                hook_records,
            )
            .await
            {
                self.kill_attempt(&session, &attempt);
                return Err(error);
            }
        } else if await_binding {
            if let Err(error) = bind_thread(
                self.handles.clone(),
                self.transport(),
                self.loaded_config_digests.clone(),
                self.restorations.clone(),
                attempt.clone(),
                session.clone(),
                sock_path.clone(),
                app_server_pid,
                rollout_root,
                known_thread_id,
                resume_cwd,
                on_thread_discovered,
                runtime_store,
                events,
                tool_observations,
                approvals,
                policy,
                thread_config.clone(),
                questions.clone(),
                child_observer.clone(),
                hook_records,
            )
            .await
            {
                self.kill_attempt(&session, &attempt);
                return Err(error);
            }
        } else {
            spawn_binding_task(
                lifecycle_guard,
                self.handles.clone(),
                self.transport(),
                self.loaded_config_digests.clone(),
                self.restorations.clone(),
                attempt.clone(),
                session.clone(),
                sock_path.clone(),
                app_server_pid,
                rollout_root,
                known_thread_id,
                resume_cwd,
                on_thread_discovered,
                runtime_store,
                events,
                tool_observations,
                approvals,
                policy,
                thread_config,
                questions.clone(),
                child_observer,
                hook_records,
            );
        }

        Ok(sock_path)
    }

    /// Return whether `thread_id` currently has an in-flight or unresolved archive restoration
    /// obligation on this bridge (T-997 R3).
    pub fn has_pending_archive_restoration(
        &self,
        server_pid: Option<u32>,
        socket: &Path,
        thread_id: &str,
    ) -> bool {
        self.restorations.has_pending(&RestorationKey {
            server_pid,
            socket: socket.to_path_buf(),
            thread_id: thread_id.to_string(),
        })
    }

    /// Attempt to settle an unresolved archive restoration obligation for `(server_pid, socket,
    /// thread_id)` over the verified-peer reconnect path (`SO_PEERCRED` + Linux process start-time
    /// ticks) without issuing a duplicate `thread/archive` (T-997 R3).
    #[doc(hidden)]
    pub async fn retry_pending_archive_restoration_via_reconnect(
        &self,
        server_pid: Option<u32>,
        socket: &Path,
        thread_id: &str,
    ) -> Result<(), CodexRpcError> {
        let key = RestorationKey {
            server_pid,
            socket: socket.to_path_buf(),
            thread_id: thread_id.to_string(),
        };
        match self
            .restorations
            .retry_unresolved_via_reconnect(&key)
            .await?
        {
            Some(RestorationResult::RestoredCold) | None => Ok(()),
            Some(RestorationResult::ArchiveRefused { code, message }) => Err(CodexRpcError::Rpc {
                code,
                message,
                data: None,
            }),
            Some(RestorationResult::Unresolved(err))
            | Some(RestorationResult::TerminalFailure(err)) => Err(CodexRpcError::Connect(err)),
        }
    }

    fn kill_attempt(&self, session: &SessionId, attempt: &BindingAttempt) {
        let mut handles = self.handles.lock().unwrap();
        if !handles
            .get(session)
            .is_some_and(|handle| Arc::ptr_eq(&handle.identity, &attempt.0.handle))
            || !self.transport.owns_binding(session, &attempt.0.owner)
        {
            return;
        }
        self.transport.unbind(session);
        self.transport.unmark_live(session);
        if let Some(handle) = handles.remove(session) {
            retire_handle(handle);
        }
    }
}

fn record_in_memory_digest(
    digests: &Mutex<HashMap<(u32, String), String>>,
    server_pid: Option<u32>,
    thread_id: &str,
    digest: Option<&str>,
) {
    let Some(pid) = server_pid else {
        return;
    };
    let mut map = digests.lock().unwrap();
    match digest {
        Some(digest) => {
            map.insert((pid, thread_id.to_string()), digest.to_string());
        }
        None => {
            map.remove(&(pid, thread_id.to_string()));
        }
    }
}

async fn stored_launch_config_digest(
    digests: &Mutex<HashMap<(u32, String), String>>,
    runtime_store: Option<&Store>,
    session: Option<&SessionId>,
    server_pid: Option<u32>,
    thread_id: &str,
) -> Option<String> {
    let pid = server_pid?;
    if let Some(digest) = digests
        .lock()
        .unwrap()
        .get(&(pid, thread_id.to_string()))
        .cloned()
    {
        return Some(digest);
    }
    let store = runtime_store?;
    let repo = CodexRuntimeStateRepo::new(store);
    let row = match session {
        Some(sid) => repo.find_by_runtime_id(sid).await.ok().flatten(),
        None => repo
            .find_by_thread_id(thread_id)
            .await
            .ok()
            .and_then(|rows| rows.into_iter().max_by_key(|state| state.updated_at)),
    };
    row.and_then(|state| state.launch_config_digest)
}

/// Revoke any prior published live binding for `session`/`thread_id` (other than `owner`) and
/// clear any previously verified launch-config digest from BOTH in-memory and durable state BEFORE
/// any mutating archive/reload or cold `thread/resume` (T-997 R2). If the in-flight reload or cold
/// resume is cancelled, revoked, dropped, or times out after mutating native app-server state, no
/// stale prior binding remains callable and no stale prior digest can survive to let a subsequent
/// launch warm-resume over the wrong config.
#[allow(clippy::too_many_arguments)]
async fn invalidate_launch_config_digest(
    transport: &CodexAppServerTransport,
    owner: &CodexTurnTracker,
    digests: &Mutex<HashMap<(u32, String), String>>,
    runtime_store: Option<&Store>,
    session: Option<&SessionId>,
    server_pid: Option<u32>,
    thread_id: &str,
) -> Result<(), CodexRpcError> {
    transport.revoke_bindings_for_thread_except(session, thread_id, owner);
    record_in_memory_digest(digests, server_pid, thread_id, None);
    let Some(store) = runtime_store else {
        return Ok(());
    };
    let repo = CodexRuntimeStateRepo::new(store);
    if let Some(sid) = session {
        repo.set_launch_config_digest(sid, None)
            .await
            .map_err(|e| CodexRpcError::Connect(format!("invalidate launch config digest: {e}")))?;
    }
    let rows = repo
        .find_by_thread_id(thread_id)
        .await
        .map_err(|e| CodexRpcError::Connect(format!("query launch config digest rows: {e}")))?;
    for row in rows {
        if session.is_none_or(|sid| sid != &row.runtime_id) {
            repo.set_launch_config_digest(&row.runtime_id, None)
                .await
                .map_err(|e| {
                    CodexRpcError::Connect(format!("invalidate thread launch config digest: {e}"))
                })?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RestorationKey {
    server_pid: Option<u32>,
    socket: PathBuf,
    thread_id: String,
}

const MAX_UNRESOLVED_RESTORATION_ATTEMPTS: u32 = 3;
const MAX_UNRESOLVED_RESTORATION_WINDOW: Duration = Duration::from_secs(120);

#[derive(Debug, Clone)]
enum RestorationResult {
    /// Both `thread/archive` and `thread/unarchive` completed affirmatively (or a previously
    /// archived thread was affirmatively unarchived / proven live and non-archived); thread is
    /// cold and unarchived.
    RestoredCold,
    /// `thread/archive` was definitely refused by the native server with a JSON-RPC error BEFORE
    /// mutating native state (for example active-turn exclusion at the idle-to-archive boundary).
    ArchiveRefused { code: i64, message: String },
    /// `thread/archive` succeeded or ended ambiguously (timeout/drop), and `thread/unarchive` has
    /// not yet affirmatively succeeded. The obligation stays retained in `ArchiveRestorationRegistry`.
    Unresolved(String),
    /// Bounded retries or window elapsed without settling; the stale obligation was cleared so
    /// subsequent attempts are not blocked forever (T-1285).
    TerminalFailure(String),
}

enum RestorationEntry {
    InFlight(watch::Receiver<Option<RestorationResult>>),
    Unresolved {
        _last_error: String,
        captured_process: Option<CapturedProcessIncarnation>,
        codex_home: Option<PathBuf>,
        attempts: u32,
        first_unresolved_at: Instant,
    },
}

enum RestorationAttemptError {
    /// Captured server peer verification failed (missing identity or replaced endpoint).
    /// Must ALWAYS fail closed and retain the obligation without counting against retry caps.
    PeerVerification(CodexRpcError),
    /// Peer verification passed, but `thread/unarchive` failed or timed out without proof of
    /// restoration.
    UnarchiveFailed(CodexRpcError),
}

/// Bridge-owned single-flight coordinator for `thread/archive -> thread/unarchive` and exact-thread
/// launch-config reconciliation exclusion (T-997 R2/R3).
///
/// The mutating archive/unarchive sequence runs on a detached task owned by this registry, never
/// inside a caller-cancellable `BindingAttempt::setup` or `tokio::select!` branch. Dropping or
/// revoking a caller while `thread/archive` is in flight therefore cannot strand an archived
/// thread; once the native archive response arrives, the detached task completes `thread/unarchive`
/// on the exact verified server process (`SO_PEERCRED` PID + Linux process incarnation). Any
/// unarchive error/timeout, peer verification refusal, or ambiguous archive timeout retains an
/// explicit `Unresolved` obligation that fences replacement/dispatch until `thread/unarchive`
/// affirmatively succeeds (without issuing a second `thread/archive`).
#[derive(Clone, Default)]
struct ArchiveRestorationRegistry {
    entries: Arc<Mutex<HashMap<RestorationKey, RestorationEntry>>>,
    thread_locks: Arc<Mutex<HashMap<RestorationKey, Arc<AsyncMutex<()>>>>>,
}

/// Codex app-server returns JSON-RPC `-32600` (`"thread <id> already has an active writer"`)
/// on `thread/unarchive` when the thread is already live and held by an active writer (such as
/// the running session itself). That proves the thread is not stranded in archive, so the
/// restoration obligation is settled.
fn unarchive_error_proves_thread_already_active(err: &CodexRpcError) -> bool {
    matches!(
        err,
        CodexRpcError::Rpc {
            code: -32600,
            message,
            ..
        } if message.to_ascii_lowercase().contains("already has an active writer")
    )
}

/// Codex app-server (and `codex unarchive`) returns a JSON-RPC error when there is no archived
/// rollout for `thread_id` (the rollout is already live / nothing is archived) (T-1285).
fn unarchive_error_proves_not_archived(err: &CodexRpcError) -> bool {
    let CodexRpcError::Rpc { code, message, .. } = err else {
        return false;
    };
    if !matches!(*code, -32600 | -32602 | -32000) {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("not archived")
        || lower.contains("no archived rollout")
        || lower.contains("no archived session")
        || lower.contains("no archived thread")
        || lower.contains("nothing archived")
        || lower.contains("not found in archived")
        || (lower.contains("archived_sessions")
            && (lower.contains("not found")
                || lower.contains("no such file")
                || lower.contains("missing")))
}

/// Check whether `thread_id` has an archived rollout file under `<codex_home>/archived_sessions`.
fn rollout_is_archived_on_disk(codex_home: Option<&Path>, thread_id: &str) -> bool {
    let Some(home) = codex_home else {
        return false;
    };
    find_rollout_for_thread_bounded(
        &home.join("archived_sessions"),
        thread_id,
        &RolloutScanBudget::default(),
    )
    .is_some()
}

/// Check whether `thread_id`'s rollout is already present in `<codex_home>/sessions` AND absent
/// from `<codex_home>/archived_sessions` (proving it is live and not stranded in archive) (T-1285).
fn rollout_live_and_not_archived(codex_home: Option<&Path>, thread_id: &str) -> bool {
    let Some(home) = codex_home else {
        return false;
    };
    let live = find_rollout_for_thread_bounded(
        &home.join("sessions"),
        thread_id,
        &RolloutScanBudget::default(),
    )
    .is_some();
    live && !rollout_is_archived_on_disk(Some(home), thread_id)
}

fn should_settle_unarchive_error(
    err: &CodexRpcError,
    codex_home: Option<&Path>,
    thread_id: &str,
) -> Option<&'static str> {
    if unarchive_error_proves_thread_already_active(err) {
        return Some("active_writer");
    }
    if unarchive_error_proves_not_archived(err)
        && !rollout_is_archived_on_disk(codex_home, thread_id)
    {
        return Some("not_archived_rpc");
    }
    if matches!(err, CodexRpcError::Timeout) && rollout_live_and_not_archived(codex_home, thread_id)
    {
        return Some("timeout_but_rollout_live");
    }
    None
}

async fn restore_archived_thread_via_verified_reconnect(
    key: &RestorationKey,
    captured_process: Option<&CapturedProcessIncarnation>,
    codex_home: Option<&Path>,
) -> Result<(), RestorationAttemptError> {
    let Some(expected) = captured_process else {
        return Err(RestorationAttemptError::PeerVerification(
            CodexRpcError::Connect(format!(
                "refusing restoration reconnect for thread {}: no captured server process identity",
                key.thread_id
            )),
        ));
    };
    #[cfg(unix)]
    {
        let fresh = CodexAppServerClient::connect_verified_unix_peer(
            &key.socket,
            "nexus-restore",
            expected,
        )
        .await
        .map_err(RestorationAttemptError::PeerVerification)?;
        match fresh.thread_unarchive(&key.thread_id).await {
            Ok(_) => Ok(()),
            Err(err) => {
                if let Some(reason) =
                    should_settle_unarchive_error(&err, codex_home, &key.thread_id)
                {
                    tracing::warn!(
                        target: "nexus::codex_bridge",
                        thread_id = %key.thread_id,
                        reason,
                        error = %err,
                        "codex bridge: settling archive restoration obligation on verified reconnect"
                    );
                    Ok(())
                } else {
                    Err(RestorationAttemptError::UnarchiveFailed(err))
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (expected, codex_home);
        Err(RestorationAttemptError::PeerVerification(
            CodexRpcError::Connect(format!(
                "refusing restoration reconnect for thread {}: peer process verification unsupported on this platform",
                key.thread_id
            )),
        ))
    }
}

#[cfg(unix)]
fn verify_client_peer_matches_captured(
    client: &CodexAppServerClient,
    expected: &CapturedProcessIncarnation,
    thread_id: &str,
) -> Result<(), CodexRpcError> {
    let Some(actual) = client.captured_peer_process() else {
        return Err(CodexRpcError::Connect(format!(
            "refusing direct archive restoration for thread {thread_id}: supplied client lacks captured peer process identity"
        )));
    };
    if actual != expected {
        return Err(CodexRpcError::Connect(format!(
            "refusing direct archive restoration on replaced endpoint for thread {thread_id}: expected pid {} (start={:?}), connected peer pid {} (start={:?})",
            expected.pid, expected.start_time_ticks, actual.pid, actual.start_time_ticks
        )));
    }
    #[cfg(target_os = "linux")]
    {
        let Some(expected_ticks) = expected.start_time_ticks else {
            return Err(CodexRpcError::Connect(format!(
                "refusing direct archive restoration for thread {thread_id}: missing captured Linux process start time"
            )));
        };
        match nexus_common::process_ids::probe_process_identity(expected.pid) {
            nexus_common::process_ids::ProcessIdentityProbe::Found(ident)
                if ident.is_live && ident.start_time_ticks == Some(expected_ticks) => {}
            nexus_common::process_ids::ProcessIdentityProbe::Found(ident) => {
                return Err(CodexRpcError::Connect(format!(
                    "refusing direct archive restoration for thread {thread_id}: pid {} incarnation changed (expected start={expected_ticks}, got {:?}, live={})",
                    expected.pid, ident.start_time_ticks, ident.is_live
                )));
            }
            nexus_common::process_ids::ProcessIdentityProbe::NotFound => {
                return Err(CodexRpcError::Connect(format!(
                    "refusing direct archive restoration for thread {thread_id}: captured pid {} no longer exists",
                    expected.pid
                )));
            }
            nexus_common::process_ids::ProcessIdentityProbe::Unavailable(reason) => {
                return Err(CodexRpcError::Connect(format!(
                    "refusing direct archive restoration for thread {thread_id}: cannot verify pid {} incarnation ({reason})",
                    expected.pid
                )));
            }
        }
    }
    Ok(())
}

async fn restore_archived_thread(
    client: &Arc<CodexAppServerClient>,
    key: &RestorationKey,
    captured_process: Option<&CapturedProcessIncarnation>,
    codex_home: Option<&Path>,
) -> Result<(), RestorationAttemptError> {
    let Some(expected) = captured_process else {
        return Err(RestorationAttemptError::PeerVerification(
            CodexRpcError::Connect(format!(
                "refusing direct archive restoration for thread {}: no captured server process identity",
                key.thread_id
            )),
        ));
    };
    #[cfg(unix)]
    verify_client_peer_matches_captured(client, expected, &key.thread_id)
        .map_err(RestorationAttemptError::PeerVerification)?;
    match client.thread_unarchive_restoration(&key.thread_id).await {
        Ok(_) => Ok(()),
        Err(CodexRpcError::Closed) => {
            restore_archived_thread_via_verified_reconnect(key, Some(expected), codex_home).await
        }
        Err(err) => {
            if let Some(reason) = should_settle_unarchive_error(&err, codex_home, &key.thread_id) {
                tracing::warn!(
                    target: "nexus::codex_bridge",
                    thread_id = %key.thread_id,
                    reason,
                    error = %err,
                    "codex bridge: settling archive restoration obligation"
                );
                Ok(())
            } else {
                Err(RestorationAttemptError::UnarchiveFailed(err))
            }
        }
    }
}

impl ArchiveRestorationRegistry {
    fn has_pending(&self, key: &RestorationKey) -> bool {
        self.entries.lock().unwrap().contains_key(key)
    }

    async fn lock_thread_reconcile(&self, key: &RestorationKey) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.thread_locks.lock().unwrap();
            locks
                .entry(key.clone())
                .or_insert_with(|| Arc::new(AsyncMutex::new(())))
                .clone()
        };
        lock.lock_owned().await
    }

    async fn await_watch(
        mut rx: watch::Receiver<Option<RestorationResult>>,
    ) -> Result<RestorationResult, CodexRpcError> {
        loop {
            if let Some(res) = rx.borrow().clone() {
                return Ok(res);
            }
            if rx.changed().await.is_err() {
                return Err(CodexRpcError::Connect(
                    "codex archive restoration task terminated without result".into(),
                ));
            }
        }
    }

    fn spawn_unarchive_only(
        &self,
        map: &mut HashMap<RestorationKey, RestorationEntry>,
        key: &RestorationKey,
        client: Option<Arc<CodexAppServerClient>>,
        captured_process: Option<CapturedProcessIncarnation>,
        codex_home: Option<PathBuf>,
        prior_attempts: u32,
        first_unresolved_at: Instant,
    ) -> watch::Receiver<Option<RestorationResult>> {
        let (tx, rx) = watch::channel(None);
        map.insert(key.clone(), RestorationEntry::InFlight(rx.clone()));
        let registry = self.clone();
        let task_key = key.clone();
        tokio::spawn(async move {
            let res = match &client {
                Some(client) => {
                    restore_archived_thread(
                        client,
                        &task_key,
                        captured_process.as_ref(),
                        codex_home.as_deref(),
                    )
                    .await
                }
                None => {
                    restore_archived_thread_via_verified_reconnect(
                        &task_key,
                        captured_process.as_ref(),
                        codex_home.as_deref(),
                    )
                    .await
                }
            };
            let outcome = match res {
                Ok(()) => {
                    registry.entries.lock().unwrap().remove(&task_key);
                    RestorationResult::RestoredCold
                }
                Err(RestorationAttemptError::PeerVerification(err)) => {
                    // Peer verification refusal must NEVER clear or consume attempts on the
                    // original server's restoration obligation (T-997 R3).
                    let msg = err.to_string();
                    registry.entries.lock().unwrap().insert(
                        task_key.clone(),
                        RestorationEntry::Unresolved {
                            _last_error: msg.clone(),
                            captured_process,
                            codex_home,
                            attempts: prior_attempts,
                            first_unresolved_at,
                        },
                    );
                    RestorationResult::Unresolved(msg)
                }
                Err(RestorationAttemptError::UnarchiveFailed(err)) => {
                    let msg = err.to_string();
                    let next_attempts = prior_attempts.saturating_add(1);
                    if next_attempts >= MAX_UNRESOLVED_RESTORATION_ATTEMPTS
                        || first_unresolved_at.elapsed() >= MAX_UNRESOLVED_RESTORATION_WINDOW
                    {
                        tracing::error!(
                            target: "nexus::codex_bridge",
                            thread_id = %task_key.thread_id,
                            attempts = next_attempts,
                            error = %msg,
                            "codex bridge: archive restoration failed terminally; clearing stale obligation"
                        );
                        registry.entries.lock().unwrap().remove(&task_key);
                        RestorationResult::TerminalFailure(format!(
                            "codex thread {} archive restoration failed terminally after {} attempts (stale obligation cleared): {}",
                            task_key.thread_id, next_attempts, msg
                        ))
                    } else {
                        registry.entries.lock().unwrap().insert(
                            task_key.clone(),
                            RestorationEntry::Unresolved {
                                _last_error: msg.clone(),
                                captured_process,
                                codex_home,
                                attempts: next_attempts,
                                first_unresolved_at,
                            },
                        );
                        RestorationResult::Unresolved(msg)
                    }
                }
            };
            let _ = tx.send(Some(outcome));
        });
        rx
    }

    async fn retry_unresolved_via_reconnect(
        &self,
        key: &RestorationKey,
    ) -> Result<Option<RestorationResult>, CodexRpcError> {
        let rx = {
            let mut map = self.entries.lock().unwrap();
            match map.get(key) {
                None => return Ok(None),
                Some(RestorationEntry::InFlight(rx)) => rx.clone(),
                Some(RestorationEntry::Unresolved {
                    captured_process,
                    codex_home,
                    attempts,
                    first_unresolved_at,
                    ..
                }) => {
                    let captured = captured_process.clone();
                    let home = codex_home.clone();
                    let prior_attempts = *attempts;
                    let started = *first_unresolved_at;
                    self.spawn_unarchive_only(
                        &mut map,
                        key,
                        None,
                        captured,
                        home,
                        prior_attempts,
                        started,
                    )
                }
            }
        };
        Self::await_watch(rx).await.map(Some)
    }

    /// If `key` has an in-flight or unresolved restoration obligation, complete it BEFORE any
    /// further `thread/loaded/list` or `thread/resume` runs. Returns `Ok(None)` when no prior
    /// obligation exists. Never substitutes a newly connected peer capture for missing original
    /// process authority.
    async fn finish_existing(
        &self,
        key: &RestorationKey,
        client: Arc<CodexAppServerClient>,
        codex_home: Option<PathBuf>,
    ) -> Result<Option<RestorationResult>, CodexRpcError> {
        let rx = {
            let mut map = self.entries.lock().unwrap();
            match map.get(key) {
                None => return Ok(None),
                Some(RestorationEntry::InFlight(rx)) => rx.clone(),
                Some(RestorationEntry::Unresolved {
                    captured_process: prior_captured,
                    codex_home: prior_home,
                    attempts,
                    first_unresolved_at,
                    ..
                }) => {
                    let expected = prior_captured.clone();
                    let home = prior_home.clone().or(codex_home);
                    let prior_attempts = *attempts;
                    let started = *first_unresolved_at;
                    self.spawn_unarchive_only(
                        &mut map,
                        key,
                        Some(client),
                        expected,
                        home,
                        prior_attempts,
                        started,
                    )
                }
            }
        };
        Self::await_watch(rx).await.map(Some)
    }

    /// Execute `thread/archive -> thread/unarchive` on a detached bridge-owned task (or join an
    /// already-active/unresolved restoration for `key` without issuing a second `thread/archive`).
    async fn archive_and_unarchive_detached(
        &self,
        key: RestorationKey,
        client: Arc<CodexAppServerClient>,
        captured_process: Option<CapturedProcessIncarnation>,
        codex_home: Option<PathBuf>,
    ) -> Result<RestorationResult, CodexRpcError> {
        let rx = {
            let mut map = self.entries.lock().unwrap();
            if let Some(RestorationEntry::InFlight(rx)) = map.get(&key) {
                rx.clone()
            } else if let Some(RestorationEntry::Unresolved {
                captured_process: prior_captured,
                codex_home: prior_home,
                attempts,
                first_unresolved_at,
                ..
            }) = map.get(&key)
            {
                let expected = prior_captured.clone();
                let home = prior_home.clone().or(codex_home);
                let prior_attempts = *attempts;
                let started = *first_unresolved_at;
                self.spawn_unarchive_only(
                    &mut map,
                    &key,
                    Some(client),
                    expected,
                    home,
                    prior_attempts,
                    started,
                )
            } else {
                let (tx, rx) = watch::channel(None);
                map.insert(key.clone(), RestorationEntry::InFlight(rx.clone()));
                let registry = self.clone();
                let task_key = key.clone();
                tokio::spawn(async move {
                    let outcome = match client.thread_archive(&task_key.thread_id).await {
                        Ok(_) => match restore_archived_thread(
                            &client,
                            &task_key,
                            captured_process.as_ref(),
                            codex_home.as_deref(),
                        )
                        .await
                        {
                            Ok(()) => {
                                registry.entries.lock().unwrap().remove(&task_key);
                                RestorationResult::RestoredCold
                            }
                            Err(
                                RestorationAttemptError::PeerVerification(err)
                                | RestorationAttemptError::UnarchiveFailed(err),
                            ) => {
                                let msg = err.to_string();
                                tracing::warn!(
                                    target: "nexus::codex_bridge",
                                    thread_id = %task_key.thread_id,
                                    error = %msg,
                                    "codex bridge: thread/unarchive failed after confirmed archive; retaining unresolved restoration obligation"
                                );
                                registry.entries.lock().unwrap().insert(
                                    task_key.clone(),
                                    RestorationEntry::Unresolved {
                                        _last_error: msg.clone(),
                                        captured_process,
                                        codex_home,
                                        attempts: 1,
                                        first_unresolved_at: Instant::now(),
                                    },
                                );
                                RestorationResult::Unresolved(msg)
                            }
                        },
                        Err(CodexRpcError::Rpc { code, message, .. }) => {
                            // Definite JSON-RPC refusal before archiving (e.g. active-turn
                            // exclusion at the idle-to-archive boundary).
                            registry.entries.lock().unwrap().remove(&task_key);
                            RestorationResult::ArchiveRefused { code, message }
                        }
                        Err(CodexRpcError::NotAdmitted(reason)) => {
                            // Declined locally before any JSON-RPC frame was written.
                            registry.entries.lock().unwrap().remove(&task_key);
                            RestorationResult::ArchiveRefused {
                                code: -32004,
                                message: reason.to_string(),
                            }
                        }
                        Err(err) => {
                            // Timeout or transport drop is NOT proof that archive did not mutate
                            // native state; retain an explicit unresolved restoration obligation.
                            let msg = format!("ambiguous thread/archive outcome: {err}");
                            tracing::warn!(
                                target: "nexus::codex_bridge",
                                thread_id = %task_key.thread_id,
                                error = %msg,
                                "codex bridge: thread/archive ended ambiguously; retaining unresolved restoration obligation"
                            );
                            registry.entries.lock().unwrap().insert(
                                task_key.clone(),
                                RestorationEntry::Unresolved {
                                    _last_error: msg.clone(),
                                    captured_process,
                                    codex_home,
                                    attempts: 1,
                                    first_unresolved_at: Instant::now(),
                                },
                            );
                            RestorationResult::Unresolved(msg)
                        }
                    };
                    let _ = tx.send(Some(outcome));
                });
                rx
            }
        };
        Self::await_watch(rx).await
    }
}

fn thread_status_is_non_active(status: Option<&str>) -> bool {
    matches!(status, Some("idle" | "systemError" | "notLoaded"))
}

enum ReconcileOutcome {
    Ready {
        resume: Value,
        before_resume: u64,
        verified_digest: Option<String>,
        thread_guard: OwnedMutexGuard<()>,
    },
    DeferredActiveTurn {
        resume: Value,
        before_resume: u64,
    },
    /// This exact server/thread still has a retained restoration obligation.
    /// A retry may complete it, but must not archive again or submit user input.
    ArchiveRestorationPending(CodexRpcError),
}

fn deferred_reconcile_failure(error: CodexRpcError) -> ContractError {
    ContractError {
        code: -32004,
        message: format!("codex deferred launch-config reconciliation failed: {error}"),
    }
}

/// Fenced deferred launch-config reconciliation attached to a binding whose reload was deferred
/// because a native turn was already running at bind/revive time (T-997 R2).
struct DeferredConfigReconcile {
    session: Mutex<Option<SessionId>>,
    transport: CodexAppServerTransport,
    client: Arc<CodexAppServerClient>,
    socket: PathBuf,
    codex_home: Option<PathBuf>,
    thread_id: String,
    resume_cwd: Option<String>,
    policy: CodexPolicy,
    thread_config: ThreadLaunchConfig,
    resume_timeout: Duration,
    server_pid: Option<u32>,
    loaded_config_digests: Arc<Mutex<HashMap<(u32, String), String>>>,
    runtime_store: Option<Arc<Store>>,
    restorations: ArchiveRestorationRegistry,
    ready: AtomicBool,
    reconcile_lock: AsyncMutex<()>,
}

impl DeferredConfigReconcile {
    #[allow(clippy::too_many_arguments)]
    fn new(
        session: Option<SessionId>,
        transport: CodexAppServerTransport,
        client: Arc<CodexAppServerClient>,
        socket: PathBuf,
        codex_home: Option<PathBuf>,
        thread_id: String,
        resume_cwd: Option<String>,
        policy: CodexPolicy,
        thread_config: ThreadLaunchConfig,
        resume_timeout: Duration,
        server_pid: Option<u32>,
        loaded_config_digests: Arc<Mutex<HashMap<(u32, String), String>>>,
        runtime_store: Option<Arc<Store>>,
        restorations: ArchiveRestorationRegistry,
    ) -> Self {
        Self {
            session: Mutex::new(session),
            transport,
            client,
            socket,
            codex_home,
            thread_id,
            resume_cwd,
            policy,
            thread_config,
            resume_timeout,
            server_pid,
            loaded_config_digests,
            runtime_store,
            restorations,
            ready: AtomicBool::new(false),
            reconcile_lock: AsyncMutex::new(()),
        }
    }

    fn set_session(&self, session: SessionId) {
        *self.session.lock().unwrap() = Some(session);
    }

    fn is_superseded(&self, session: Option<&SessionId>, tracker: &CodexTurnTracker) -> bool {
        tracker.is_revoked()
            || session.is_some_and(|sid| !self.transport.owns_binding(sid, tracker))
    }
}

async fn wait_until_superseded(
    transport: &CodexAppServerTransport,
    session: Option<&SessionId>,
    tracker: &CodexTurnTracker,
) {
    let Some(sid) = session else {
        std::future::pending::<()>().await;
        return;
    };
    let notify = transport.candidate_notify(sid);
    loop {
        let notified = notify.notified();
        if tracker.is_revoked() || !transport.owns_binding(sid, tracker) {
            return;
        }
        notified.await;
    }
}

#[async_trait]
impl ConfigReconcileGate for DeferredConfigReconcile {
    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    async fn ensure_ready(&self, tracker: &CodexTurnTracker) -> Result<(), PreStartError> {
        if self.is_ready() {
            return Ok(());
        }
        let _guard = self.reconcile_lock.lock().await;
        if self.is_ready() {
            return Ok(());
        }
        let session = self.session.lock().unwrap().clone();
        if self.is_superseded(session.as_ref(), tracker) {
            return Err(ContractError {
                code: -32004,
                message: "codex session binding was revoked or superseded before config reconciliation completed"
                    .into(),
            }
            .into());
        }
        if let Some(active_turn) = tracker.active_turn_id(&self.thread_id) {
            // Self-heal stale active_turn_id (e.g. missed terminal across upgrade or error turn)
            // using a lightweight metadata-only thread/read before refusing dispatch.
            let probe_before = tracker.native_revision();
            let probe_fut = tokio::time::timeout(
                Duration::from_secs(2),
                self.client.thread_read_metadata(&self.thread_id),
            );
            let probe_result = tokio::select! {
                biased;
                _ = tracker.revoked() => {
                    return Err(ContractError {
                        code: -32004,
                        message: "codex session binding was revoked during deferred config reconciliation"
                            .into(),
                    }.into());
                }
                _ = wait_until_superseded(&self.transport, session.as_ref(), tracker) => {
                    return Err(ContractError {
                        code: -32004,
                        message: "codex session binding was superseded by a replacement binding during deferred config reconciliation"
                            .into(),
                    }.into());
                }
                res = probe_fut => res,
            };
            if let Ok(Ok(read)) = probe_result {
                let matching_thread = read.pointer("/thread/id").and_then(Value::as_str)
                    == Some(self.thread_id.as_str());
                let status = read.pointer("/thread/status/type").and_then(Value::as_str);
                if matching_thread
                    && thread_status_is_non_active(status)
                    && tracker.clear_stale_active_turn_if_unchanged(
                        &self.thread_id,
                        &active_turn,
                        probe_before,
                    )
                {
                    tracing::warn!(
                        target: "nexus::codex_bridge",
                        thread_id = %self.thread_id,
                        stale_turn = %active_turn,
                        thread_status = status.unwrap_or(""),
                        "codex bridge: cleared stale active_turn_id after thread/read reported non-active status"
                    );
                }
            }
            if tracker.active_turn_id(&self.thread_id).is_some() {
                return Err(PreStartError::active_config_reconcile());
            }
        }
        let reconcile_fut = resume_with_config_reconciliation(
            &self.transport,
            &self.client,
            tracker,
            &self.restorations,
            &self.loaded_config_digests,
            self.runtime_store.as_deref(),
            session.as_ref(),
            &self.socket,
            self.codex_home.as_deref(),
            &self.thread_id,
            self.resume_cwd.as_deref(),
            self.policy,
            &self.thread_config,
            self.resume_timeout,
            self.server_pid,
        );
        let outcome = tokio::select! {
            biased;
            _ = tracker.revoked() => {
                return Err(ContractError {
                    code: -32004,
                    message: "codex session binding was revoked during deferred config reconciliation"
                        .into(),
                }.into());
            }
            _ = wait_until_superseded(&self.transport, session.as_ref(), tracker) => {
                return Err(ContractError {
                    code: -32004,
                    message: "codex session binding was superseded by a replacement binding during deferred config reconciliation"
                        .into(),
                }.into());
            }
            res = reconcile_fut => res.map_err(deferred_reconcile_failure)?,
        };
        match outcome {
            ReconcileOutcome::Ready {
                resume,
                before_resume,
                verified_digest,
                thread_guard,
            } => {
                // Record the effective digest actually loaded in the app-server while still
                // holding `thread_guard`, even if this binding was superseded right after cold
                // resume, so any competing replacement sees the exact loaded digest and never
                // mistakes a warm resume for a cold load.
                record_in_memory_digest(
                    &self.loaded_config_digests,
                    self.server_pid,
                    &self.thread_id,
                    verified_digest.as_deref(),
                );
                if self.is_superseded(session.as_ref(), tracker) {
                    drop(thread_guard);
                    return Err(ContractError {
                        code: -32004,
                        message: "codex session binding was revoked or superseded before config reconciliation settled"
                            .into(),
                    }
                    .into());
                }
                seed_resumed_owner(tracker, &self.thread_id, &resume, before_resume).map_err(|err| {
                    ContractError {
                        code: -32004,
                        message: format!(
                            "codex deferred launch-config reconciliation returned invalid resume state: {err}"
                        ),
                    }
                })?;
                if let (Some(store), Some(sid)) = (&self.runtime_store, &session) {
                    let _ = CodexRuntimeStateRepo::new(store)
                        .set_launch_config_digest(sid, verified_digest.as_deref())
                        .await;
                }
                self.ready.store(true, Ordering::Release);
                drop(thread_guard);
                Ok(())
            }
            ReconcileOutcome::DeferredActiveTurn {
                resume,
                before_resume,
            } => {
                let _ = seed_resumed_owner(tracker, &self.thread_id, &resume, before_resume);
                Err(PreStartError::active_config_reconcile())
            }
            ReconcileOutcome::ArchiveRestorationPending(error) => {
                // No turn/start or turn/steer took place. Keep the inbox row
                // eligible for the existing recheck, behind this same fence.
                Err(PreStartError::Deferred(deferred_reconcile_failure(error)))
            }
        }
    }
}

/// Resume `thread_id` while reconciling per-thread `config` overrides (`mcp_servers` +
/// `shell_environment_policy`) on a surviving `codex app-server`.
///
/// Serializes all reconciliation for the exact `(server_pid, socket, thread_id)` under
/// `restorations.lock_thread_reconcile`, returning the held `OwnedMutexGuard` in
/// [`ReconcileOutcome::Ready`] so digest recording and binding publication remain atomic with the
/// verified cold `thread/resume` (T-997 R2).
#[allow(clippy::too_many_arguments)]
async fn resume_with_config_reconciliation(
    transport: &CodexAppServerTransport,
    client: &Arc<CodexAppServerClient>,
    owner: &CodexTurnTracker,
    restorations: &ArchiveRestorationRegistry,
    loaded_config_digests: &Arc<Mutex<HashMap<(u32, String), String>>>,
    runtime_store: Option<&Store>,
    session: Option<&SessionId>,
    socket: &Path,
    codex_home: Option<&Path>,
    thread_id: &str,
    resume_cwd: Option<&str>,
    policy: CodexPolicy,
    thread_config: &ThreadLaunchConfig,
    resume_timeout: Duration,
    server_pid: Option<u32>,
) -> Result<ReconcileOutcome, CodexRpcError> {
    let has_thread_config = thread_config.config.as_ref().is_some_and(|c| !c.is_empty());
    let expected_digest = server_pid
        .filter(|_| has_thread_config)
        .map(|pid| thread_launch_config_digest(pid, thread_id, policy, thread_config));
    let restoration_key = RestorationKey {
        server_pid,
        socket: socket.to_path_buf(),
        thread_id: thread_id.to_string(),
    };
    let captured_process = client
        .captured_peer_process()
        .cloned()
        .or_else(|| server_pid.and_then(CapturedProcessIncarnation::capture));
    let thread_guard = restorations.lock_thread_reconcile(&restoration_key).await;

    if let Some(restored) = restorations
        .finish_existing(
            &restoration_key,
            client.clone(),
            codex_home.map(Path::to_path_buf),
        )
        .await?
    {
        match restored {
            RestorationResult::RestoredCold => {
                invalidate_launch_config_digest(
                    transport,
                    owner,
                    loaded_config_digests,
                    runtime_store,
                    session,
                    server_pid,
                    thread_id,
                )
                .await?;
                owner.clear_active_turn(thread_id);
                if let Some(home) = codex_home {
                    if let Some(rollout_path) =
                        rollout_with_thread_id(&home.join("sessions"), thread_id)
                    {
                        let _ = tokio::task::spawn_blocking(move || {
                            crate::rollout_trim::try_auto_trim_codex_rollout(&rollout_path)
                        })
                        .await;
                    }
                }
                let before_resume = owner.native_revision();
                let fresh_resume = client
                    .thread_resume_with_config_timeout(
                        thread_id,
                        resume_cwd,
                        policy,
                        thread_config,
                        resume_timeout,
                    )
                    .await?;
                return Ok(ReconcileOutcome::Ready {
                    resume: fresh_resume,
                    before_resume,
                    verified_digest: if has_thread_config {
                        expected_digest
                    } else {
                        None
                    },
                    thread_guard,
                });
            }
            RestorationResult::ArchiveRefused { code, message } => {
                return Err(CodexRpcError::Rpc {
                    code,
                    message,
                    data: None,
                });
            }
            RestorationResult::Unresolved(err) => {
                return Ok(ReconcileOutcome::ArchiveRestorationPending(
                    CodexRpcError::Connect(format!(
                        "codex thread {thread_id} has unresolved archive restoration obligation: {err}"
                    )),
                ));
            }
            RestorationResult::TerminalFailure(err) => {
                return Err(CodexRpcError::Connect(err));
            }
        }
    }

    if !has_thread_config {
        invalidate_launch_config_digest(
            transport,
            owner,
            loaded_config_digests,
            runtime_store,
            session,
            server_pid,
            thread_id,
        )
        .await?;
        let before_resume = owner.native_revision();
        let resume = client
            .thread_resume_with_config_timeout(
                thread_id,
                resume_cwd,
                policy,
                thread_config,
                resume_timeout,
            )
            .await?;
        return Ok(ReconcileOutcome::Ready {
            resume,
            before_resume,
            verified_digest: None,
            thread_guard,
        });
    }

    let stored_digest = stored_launch_config_digest(
        loaded_config_digests,
        runtime_store,
        session,
        server_pid,
        thread_id,
    )
    .await;
    let matches_stored = expected_digest.is_some() && stored_digest == expected_digest;
    let inventory = client.thread_loaded_list().await?;
    let (already_loaded, proven_not_loaded) = match inventory {
        LoadedThreadInventory::Complete(ids) => {
            let loaded = ids.iter().any(|id| id == thread_id);
            (loaded, !loaded)
        }
        LoadedThreadInventory::Incomplete { observed, reason } => {
            if observed.iter().any(|id| id == thread_id) {
                (true, false)
            } else if matches_stored {
                (false, false)
            } else {
                tracing::warn!(
                    target: "nexus::codex_bridge",
                    thread_id = %thread_id,
                    reason = ?reason,
                    "codex bridge: refusing unverified warm resume because thread/loaded/list was incomplete"
                );
                return Err(CodexRpcError::Decode(format!(
                    "cannot verify cold load for codex thread {thread_id}: thread/loaded/list incomplete ({reason:?})"
                )));
            }
        }
    };

    if !already_loaded || matches_stored {
        if !matches_stored {
            invalidate_launch_config_digest(
                transport,
                owner,
                loaded_config_digests,
                runtime_store,
                session,
                server_pid,
                thread_id,
            )
            .await?;
        }
        if !already_loaded {
            owner.clear_active_turn(thread_id);
            if proven_not_loaded {
                if let Some(home) = codex_home {
                    if let Some(rollout_path) =
                        rollout_with_thread_id(&home.join("sessions"), thread_id)
                    {
                        let _ = tokio::task::spawn_blocking(move || {
                            crate::rollout_trim::try_auto_trim_codex_rollout(&rollout_path)
                        })
                        .await;
                    }
                }
            }
        }
        let before_resume = owner.native_revision();
        let resume = client
            .thread_resume_with_config_timeout(
                thread_id,
                resume_cwd,
                policy,
                thread_config,
                resume_timeout,
            )
            .await?;
        return Ok(ReconcileOutcome::Ready {
            resume,
            before_resume,
            verified_digest: expected_digest,
            thread_guard,
        });
    }

    let before_resume = owner.native_revision();
    let resume = client
        .thread_resume_with_config_timeout(
            thread_id,
            resume_cwd,
            policy,
            thread_config,
            resume_timeout,
        )
        .await?;
    let active = resumed_active_turn_id(&resume, thread_id)?;
    let thread_status = resume
        .pointer("/thread/status/type")
        .and_then(Value::as_str);
    if active.is_some()
        || owner.active_turn_id(thread_id).is_some()
        || thread_status.is_some_and(|status| !thread_status_is_non_active(Some(status)))
    {
        tracing::warn!(
            target: "nexus::codex_bridge",
            thread_id = %thread_id,
            active_turn = active.as_deref().unwrap_or(""),
            thread_status = thread_status.unwrap_or(""),
            "codex bridge: deferring launch-config reload because thread is not idle"
        );
        return Ok(ReconcileOutcome::DeferredActiveTurn {
            resume,
            before_resume,
        });
    }

    tracing::info!(
        target: "nexus::codex_bridge",
        thread_id = %thread_id,
        server_pid = server_pid.unwrap_or(0),
        "codex bridge: reloading already-loaded idle thread to apply per-thread launch config"
    );
    invalidate_launch_config_digest(
        transport,
        owner,
        loaded_config_digests,
        runtime_store,
        session,
        server_pid,
        thread_id,
    )
    .await?;
    match restorations
        .archive_and_unarchive_detached(
            restoration_key,
            client.clone(),
            captured_process,
            codex_home.map(Path::to_path_buf),
        )
        .await?
    {
        RestorationResult::RestoredCold => {
            owner.clear_active_turn(thread_id);
            let before_fresh = owner.native_revision();
            let fresh_resume = client
                .thread_resume_with_config_timeout(
                    thread_id,
                    resume_cwd,
                    policy,
                    thread_config,
                    resume_timeout,
                )
                .await?;
            Ok(ReconcileOutcome::Ready {
                resume: fresh_resume,
                before_resume: before_fresh,
                verified_digest: expected_digest,
                thread_guard,
            })
        }
        RestorationResult::ArchiveRefused { code, message } => {
            // Idle-to-archive boundary race: a native turn may have started after our idle
            // snapshot and caused the server to refuse `thread/archive`. Re-check state; if
            // active, defer with a fenced gate rather than failing or persisting a false digest.
            let before_recheck = owner.native_revision();
            let recheck = client
                .thread_resume_with_config_timeout(
                    thread_id,
                    resume_cwd,
                    policy,
                    thread_config,
                    resume_timeout,
                )
                .await?;
            let recheck_active = resumed_active_turn_id(&recheck, thread_id)?;
            let recheck_status = recheck
                .pointer("/thread/status/type")
                .and_then(Value::as_str);
            if recheck_active.is_some()
                || owner.active_turn_id(thread_id).is_some()
                || recheck_status.is_some_and(|status| !thread_status_is_non_active(Some(status)))
            {
                tracing::warn!(
                    target: "nexus::codex_bridge",
                    thread_id = %thread_id,
                    code,
                    message = %message,
                    "codex bridge: thread/archive refused at idle-to-archive boundary because turn became active; deferring with fenced gate"
                );
                return Ok(ReconcileOutcome::DeferredActiveTurn {
                    resume: recheck,
                    before_resume: before_recheck,
                });
            }
            Err(CodexRpcError::Rpc {
                code,
                message,
                data: None,
            })
        }
        RestorationResult::Unresolved(err) => Ok(ReconcileOutcome::ArchiveRestorationPending(
            CodexRpcError::Connect(format!(
                "codex thread {thread_id} archive restoration unresolved: {err}"
            )),
        )),
        RestorationResult::TerminalFailure(err) => Err(CodexRpcError::Connect(err)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn create_and_bind_thread(
    handles: Arc<Mutex<HashMap<SessionId, Handle>>>,
    transport: CodexAppServerTransport,
    loaded_config_digests: Arc<Mutex<HashMap<(u32, String), String>>>,
    attempt: BindingAttempt,
    session: SessionId,
    socket: PathBuf,
    app_server_pid: Option<u32>,
    rollout_root: PathBuf,
    cwd: Option<PathBuf>,
    on_thread_discovered: Option<ThreadDiscovered>,
    runtime_store: Option<Arc<Store>>,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    approvals: Arc<dyn ApprovalHandler>,
    policy: CodexPolicy,
    thread_config: ThreadLaunchConfig,
    questions: Option<QuestionPort>,
    child_observer: Option<Arc<dyn CodexChildObserver>>,
    hook_records: Option<Arc<dyn HookRecordPort>>,
) -> Result<String, CodexRpcError> {
    if !attempt.is_current() {
        return Err(stale_binding());
    }
    let client = Arc::new(
        attempt
            .setup(CodexAppServerClient::connect_with_tracker(
                &socket,
                "nexus-bridge",
                attempt.0.owner.clone(),
            ))
            .await?,
    );
    let before_start = attempt.0.owner.native_revision();
    let thread_id = attempt
        .setup(client.thread_start_with_config(
            cwd.as_deref().and_then(Path::to_str),
            policy,
            &thread_config,
        ))
        .await?;
    let has_thread_config = thread_config.config.as_ref().is_some_and(|c| !c.is_empty());
    let verified_digest = app_server_pid
        .filter(|_| has_thread_config)
        .map(|pid| thread_launch_config_digest(pid, &thread_id, policy, &thread_config));
    attempt.0.owner.seed_idle(&thread_id, before_start);
    attempt
        .0
        .owner
        .set_rollout_source(&thread_id, Some(rollout_root.clone()), None);

    if !attempt.is_current() {
        return Err(stale_binding());
    }

    record_in_memory_digest(
        &loaded_config_digests,
        app_server_pid,
        &thread_id,
        verified_digest.as_deref(),
    );
    if let Some(store) = &runtime_store {
        let repo = CodexRuntimeStateRepo::new(store);
        repo.set_thread(&session, &thread_id, None)
            .await
            .map_err(|error| {
                CodexRpcError::Connect(format!(
                    "persist eagerly created codex thread for {session}: {error}"
                ))
            })?;
        let _ = repo
            .set_launch_config_digest(&session, verified_digest.as_deref())
            .await;
    }
    let forwarder = spawn_codex_forwarder_with_hooks(
        session.clone(),
        client.clone(),
        events,
        approvals,
        attempt.0.owner.clone(),
        tool_observations,
        CodexThreadScope::bound(thread_id.clone(), Some(rollout_root)),
        questions.map(|q| q.config_for(&session)),
        child_observer,
        hook_records,
    );
    let mut map = handles.lock().unwrap();
    let Some(handle) = map.get_mut(&session) else {
        forwarder.abort();
        return Err(CodexRpcError::Connect(format!(
            "codex bridge session {session} disappeared while creating its thread"
        )));
    };
    if !Arc::ptr_eq(&handle.identity, &attempt.0.handle)
        || !transport.publish_binding(&session, &attempt.0.owner, client, thread_id.clone())
    {
        forwarder.abort();
        return Err(stale_binding());
    }
    if let Some(previous) = handle.forwarder.replace(forwarder) {
        previous.abort();
    }
    handle.thread_id = Some(thread_id.clone());
    drop(map);
    if let Some(callback) = on_thread_discovered {
        defer_thread_persistence(attempt, callback, thread_id.clone());
    }
    Ok(thread_id)
}

#[allow(clippy::too_many_arguments)]
fn spawn_binding_task(
    lifecycle_guard: OwnedMutexGuard<()>,
    handles: Arc<Mutex<HashMap<SessionId, Handle>>>,
    transport: CodexAppServerTransport,
    loaded_config_digests: Arc<Mutex<HashMap<(u32, String), String>>>,
    restorations: ArchiveRestorationRegistry,
    attempt: BindingAttempt,
    discovery_session: SessionId,
    discovery_sock: PathBuf,
    app_server_pid: Option<u32>,
    rollout_root: PathBuf,
    known_thread_id: Option<String>,
    resume_cwd: Option<PathBuf>,
    on_thread_discovered: Option<ThreadDiscovered>,
    runtime_store: Option<Arc<Store>>,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    approvals: Arc<dyn ApprovalHandler>,
    policy: CodexPolicy,
    thread_config: ThreadLaunchConfig,
    questions: Option<QuestionPort>,
    child_observer: Option<Arc<dyn CodexChildObserver>>,
    hook_records: Option<Arc<dyn HookRecordPort>>,
) {
    tokio::spawn(async move {
        let _lifecycle_guard = lifecycle_guard;
        if let Err(error) = bind_thread(
            handles,
            transport,
            loaded_config_digests,
            restorations,
            attempt,
            discovery_session.clone(),
            discovery_sock,
            app_server_pid,
            rollout_root,
            known_thread_id,
            resume_cwd,
            on_thread_discovered,
            runtime_store,
            events,
            tool_observations,
            approvals,
            policy,
            thread_config,
            questions.clone(),
            child_observer,
            hook_records,
        )
        .await
        {
            tracing::warn!(
                session = %discovery_session,
                error = %error,
                "codex bridge: asynchronous thread binding failed"
            );
        }
    });
}

#[allow(clippy::too_many_arguments)]
async fn bind_thread(
    handles: Arc<Mutex<HashMap<SessionId, Handle>>>,
    transport: CodexAppServerTransport,
    loaded_config_digests: Arc<Mutex<HashMap<(u32, String), String>>>,
    restorations: ArchiveRestorationRegistry,
    attempt: BindingAttempt,
    discovery_session: SessionId,
    discovery_sock: PathBuf,
    app_server_pid: Option<u32>,
    rollout_root: PathBuf,
    known_thread_id: Option<String>,
    resume_cwd: Option<PathBuf>,
    on_thread_discovered: Option<ThreadDiscovered>,
    runtime_store: Option<Arc<Store>>,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    approvals: Arc<dyn ApprovalHandler>,
    policy: CodexPolicy,
    thread_config: ThreadLaunchConfig,
    questions: Option<QuestionPort>,
    child_observer: Option<Arc<dyn CodexChildObserver>>,
    hook_records: Option<Arc<dyn HookRecordPort>>,
) -> Result<String, CodexRpcError> {
    let (thread_id, rollout_path) = match known_thread_id {
        Some(id) => {
            let rollout_path = rollout_with_thread_id(&rollout_root, &id);
            (id, rollout_path)
        }
        None => {
            let Some(discovered) = (tokio::select! {
                discovered = wait_for_thread_id(&rollout_root, Duration::from_secs(900)) => discovered,
                _ = attempt.0.owner.revoked() => return Err(stale_binding()),
            }) else {
                tracing::warn!(
                    session = %discovery_session.0,
                    rollout_root = %rollout_root.display(),
                    "no thread discovered"
                );
                return Err(CodexRpcError::Connect(format!(
                    "no codex thread discovered for session {discovery_session} under {}",
                    rollout_root.display()
                )));
            };
            discovered
        }
    };

    if !attempt.is_current() || !attempt.0.owner.select_thread(&thread_id) {
        return Err(stale_binding());
    }
    let client = Arc::new(
        attempt
            .setup(CodexAppServerClient::connect_with_tracker(
                &discovery_sock,
                "nexus-bridge",
                attempt.0.owner.clone(),
            ))
            .await?,
    );

    let resume_cwd = resume_cwd
        .as_deref()
        .and_then(|path| path.to_str())
        .map(str::to_owned);
    tracing::info!(
        target: "nexus::codex_bridge",
        session = %discovery_session,
        thread_id = %thread_id,
        cwd = resume_cwd.as_deref().unwrap_or(""),
        "codex bridge: resuming thread for transport bind"
    );
    let resume_timeout =
        adaptive_resume_timeout_for_rollout(ADAPTIVE_RESUME_BASE_TIMEOUT, rollout_path.as_deref());
    let codex_home_for_reconcile = rollout_root.parent().map(Path::to_path_buf);
    let outcome = attempt
        .setup(resume_with_config_reconciliation(
            &transport,
            &client,
            &attempt.0.owner,
            &restorations,
            &loaded_config_digests,
            runtime_store.as_deref(),
            Some(&discovery_session),
            &discovery_sock,
            codex_home_for_reconcile.as_deref(),
            &thread_id,
            resume_cwd.as_deref(),
            policy,
            &thread_config,
            resume_timeout,
            app_server_pid,
        ))
        .await?;
    let (resume, before_resume, verified_digest, reconcile_gate, _thread_guard): (
        Value,
        u64,
        Option<String>,
        Option<Arc<dyn ConfigReconcileGate>>,
        Option<OwnedMutexGuard<()>>,
    ) = match outcome {
        ReconcileOutcome::Ready {
            resume,
            before_resume,
            verified_digest,
            thread_guard,
        } => (
            resume,
            before_resume,
            verified_digest,
            None,
            Some(thread_guard),
        ),
        ReconcileOutcome::ArchiveRestorationPending(error) => return Err(error),
        ReconcileOutcome::DeferredActiveTurn {
            resume,
            before_resume,
        } => {
            let gate = Arc::new(DeferredConfigReconcile::new(
                Some(discovery_session.clone()),
                transport.clone(),
                client.clone(),
                discovery_sock.clone(),
                codex_home_for_reconcile.clone(),
                thread_id.clone(),
                resume_cwd.clone(),
                policy,
                thread_config.clone(),
                resume_timeout,
                app_server_pid,
                loaded_config_digests.clone(),
                runtime_store.clone(),
                restorations.clone(),
            ));
            (resume, before_resume, None, Some(gate), None)
        }
    };
    // Record the effective digest actually loaded in the app-server while still holding
    // `_thread_guard`, even if this attempt was superseded right after cold resume.
    record_in_memory_digest(
        &loaded_config_digests,
        app_server_pid,
        &thread_id,
        verified_digest.as_deref(),
    );
    if !attempt.is_current() {
        return Err(stale_binding());
    }
    let resumed_active_turn =
        seed_resumed_owner(&attempt.0.owner, &thread_id, &resume, before_resume)?;
    let rollout_path = rollout_path.or_else(|| {
        resume
            .get("thread")
            .and_then(|t| t.get("path"))
            .and_then(Value::as_str)
            .map(PathBuf::from)
    });
    attempt.0.owner.set_rollout_source(
        &thread_id,
        Some(rollout_root.clone()),
        rollout_path.clone(),
    );
    if let Some(store) = &runtime_store {
        let repo = CodexRuntimeStateRepo::new(store);
        if let Err(e) = repo
            .set_thread(&discovery_session, &thread_id, rollout_path.clone())
            .await
        {
            tracing::warn!(
                session = %discovery_session.0,
                thread_id = %thread_id,
                error = %e,
                "codex bridge: failed to persist runtime thread state"
            );
        }
        let _ = repo
            .set_launch_config_digest(&discovery_session, verified_digest.as_deref())
            .await;
    }
    let forwarder = spawn_codex_forwarder_with_hooks(
        discovery_session.clone(),
        client.clone(),
        events,
        approvals,
        attempt.0.owner.clone(),
        tool_observations,
        CodexThreadScope::bound(thread_id.clone(), Some(rollout_root.clone())),
        questions.map(|q| q.config_for(&discovery_session)),
        child_observer,
        hook_records,
    );

    let mut map = handles.lock().unwrap();
    if let Some(handle) = map.get_mut(&discovery_session) {
        if !Arc::ptr_eq(&handle.identity, &attempt.0.handle)
            || !transport.publish_binding_with_reconcile(
                &discovery_session,
                &attempt.0.owner,
                client,
                thread_id.clone(),
                reconcile_gate,
            )
        {
            forwarder.abort();
            return Err(stale_binding());
        }
        if let Some(old_forwarder) = handle.forwarder.take() {
            old_forwarder.abort();
        }
        handle.forwarder = Some(forwarder);
        handle.thread_id = Some(thread_id.clone());
        // Binding is the final readiness publication. Once routing can observe this session,
        // the resume snapshot has seeded any in-progress turn and the sole forwarder is owned
        // by the live handle, so a recovered prompt cannot race the old native boundary.
        tracing::info!(
            target: "nexus::codex_bridge",
            session = %discovery_session,
            thread_id = %thread_id,
            resumed_active_turn = resumed_active_turn.as_deref().unwrap_or(""),
            "codex bridge: transport bound"
        );
    } else {
        forwarder.abort();
        return Err(CodexRpcError::Connect(format!(
            "codex bridge session {discovery_session} disappeared while binding thread {thread_id}"
        )));
    }
    drop(map);
    drop(_thread_guard);
    if let Some(callback) = on_thread_discovered {
        defer_thread_persistence(attempt, callback, thread_id.clone());
    }
    Ok(thread_id)
}

fn seed_resumed_owner(
    owner: &CodexTurnTracker,
    thread_id: &str,
    resume: &Value,
    before_resume: u64,
) -> Result<Option<String>, CodexRpcError> {
    let active = resumed_active_turn_id(resume, thread_id)?;
    let thread_status = resume
        .pointer("/thread/status/type")
        .and_then(Value::as_str);
    if active.is_none()
        && thread_status.is_none_or(|status| status == "idle")
        && resume
            .get("thread")
            .and_then(|t| t.get("turns"))
            .and_then(Value::as_array)
            .is_some_and(|turns| {
                turns.iter().all(|t| {
                    t.get("id")
                        .and_then(Value::as_str)
                        .is_some_and(|id| !id.is_empty())
                        && (matches!(
                            t.get("status").and_then(Value::as_str),
                            Some("completed" | "interrupted" | "failed")
                        ) || (thread_status == Some("idle")
                            && t.get("status").and_then(Value::as_str) == Some("inProgress")))
                })
            })
    {
        owner.seed_idle(thread_id, before_resume);
    }
    owner.seed_resume(thread_id, active.as_deref(), before_resume);
    Ok(active)
}

fn resumed_active_turn_id(
    resume: &Value,
    expected_thread_id: &str,
) -> Result<Option<String>, CodexRpcError> {
    let Some(thread) = resume.get("thread") else {
        // Older/fake app-servers returned an empty object. They provide no resume authority, but
        // they also cannot claim an active turn.
        return Ok(None);
    };
    let actual_thread_id = thread
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| CodexRpcError::Decode("thread/resume response missing thread.id".into()))?;
    if actual_thread_id != expected_thread_id {
        return Err(CodexRpcError::Decode(format!(
            "thread/resume returned thread {actual_thread_id}, expected {expected_thread_id}"
        )));
    }
    let turns = thread
        .get("turns")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            CodexRpcError::Decode("thread/resume response missing thread.turns".into())
        })?;
    let mut active = Vec::new();
    for turn in turns {
        if turn.get("status").and_then(Value::as_str) != Some("inProgress") {
            continue;
        }
        active.push(
            turn.get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    CodexRpcError::Decode("thread/resume in-progress turn missing id".into())
                })?,
        );
    }
    // Rollout history can retain task_started records without task_complete/turn_aborted
    // across crashes. These are not simultaneous native turns. Modern app-server snapshots
    // report current thread status and append the live turn snapshot after historical turns.
    // Use that native witness; never interrupt a turn, edit the rollout, or fabricate idle
    // merely because a historical turn lacks its terminal record.
    match thread.pointer("/status/type").and_then(Value::as_str) {
        Some("idle" | "systemError" | "notLoaded") => return Ok(None),
        Some("active") if !active.is_empty() => {
            let tail = turns.last().expect("active turn came from this array");
            if tail.get("status").and_then(Value::as_str) == Some("inProgress") {
                return Ok(Some(active.last().expect("nonempty above").to_string()));
            }
            return Err(CodexRpcError::Decode(format!(
                "thread/resume active thread {expected_thread_id} has no current tail turn"
            )));
        }
        _ => {}
    }
    match active.as_slice() {
        [] => Ok(None),
        [turn_id] => Ok(Some((*turn_id).to_string())),
        _ => Err(CodexRpcError::Decode(format!(
            "thread/resume returned {} in-progress turns for {expected_thread_id}",
            active.len()
        ))),
    }
}

fn recommended_revive_timeout_in(
    base: Duration,
    session_dir: &Path,
    canonical_home: Option<&Path>,
    thread_id: &str,
    resume_codex_homes: &[PathBuf],
) -> Duration {
    let rollout_path =
        locate_resume_rollout_readonly(session_dir, canonical_home, resume_codex_homes, thread_id);
    let rollout_bytes = rollout_path
        .as_deref()
        .and_then(|path| std::fs::metadata(path).ok())
        .map(|meta| meta.len());
    adaptive_revive_attempt_timeout_for_rollout_bytes(base, rollout_bytes)
}

fn legacy_codex_sessions_root(session_dir: &Path) -> Option<PathBuf> {
    if is_shared_app_server_dir(session_dir) {
        session_dir
            .parent()
            .map(|state_dir| state_dir.join("codex-sessions"))
    } else {
        session_dir.parent().map(Path::to_path_buf)
    }
}

fn locate_resume_rollout_readonly(
    session_dir: &Path,
    canonical_home: Option<&Path>,
    explicit_homes: &[PathBuf],
    thread_id: &str,
) -> Option<PathBuf> {
    let mut seen = HashSet::new();
    let mut matching_rollout = |home: &Path| {
        if !seen.insert(home.to_path_buf()) {
            return None;
        }
        rollout_with_thread_id(&home.join("sessions"), thread_id)
    };

    if let Some(canonical) = canonical_home {
        if let Some(path) = matching_rollout(canonical) {
            return Some(path);
        }
    }
    for home in explicit_homes {
        if let Some(path) = matching_rollout(home) {
            return Some(path);
        }
    }
    if let Some(codex_sessions_root) = legacy_codex_sessions_root(session_dir) {
        if let Ok(entries) = std::fs::read_dir(codex_sessions_root) {
            let mut homes = entries
                .flatten()
                .map(|entry| entry.path().join("codex-home"))
                .collect::<Vec<_>>();
            homes.sort();
            for home in homes {
                if let Some(path) = matching_rollout(&home) {
                    return Some(path);
                }
            }
        }
    }
    None
}

#[doc(hidden)]
pub fn resolve_resume_codex_home(
    session_dir: &Path,
    canonical_home: &Path,
    explicit_homes: &[PathBuf],
    thread_id: &str,
) -> std::io::Result<Option<PathBuf>> {
    let mut seen = HashSet::new();
    let mut matching_rollout = |home: &Path| {
        if !seen.insert(home.to_path_buf()) {
            return None;
        }
        rollout_with_thread_id(&home.join("sessions"), thread_id)
    };

    if matching_rollout(canonical_home).is_some() {
        return Ok(Some(canonical_home.to_path_buf()));
    }

    for home in explicit_homes {
        if let Some(source) = matching_rollout(home) {
            if nexus_managed_codex_home(home) {
                migrate_rollout(home, canonical_home, &source)?;
                return Ok(Some(canonical_home.to_path_buf()));
            }
            return Ok(Some(home.clone()));
        }
    }
    if let Some(codex_sessions_root) = legacy_codex_sessions_root(session_dir) {
        if let Ok(entries) = std::fs::read_dir(codex_sessions_root) {
            let mut homes = entries
                .flatten()
                .map(|entry| entry.path().join("codex-home"))
                .collect::<Vec<_>>();
            homes.sort();
            for home in homes {
                if let Some(source) = matching_rollout(&home) {
                    migrate_rollout(&home, canonical_home, &source)?;
                    return Ok(Some(canonical_home.to_path_buf()));
                }
            }
        }
    }
    Ok(None)
}

pub fn nexus_managed_codex_home(home: &Path) -> bool {
    home.file_name().is_some_and(|name| name == "codex-home")
        && home
            .parent()
            .and_then(Path::parent)
            .and_then(Path::file_name)
            .is_some_and(|name| name == "codex-sessions")
}

fn migrate_rollout(source_home: &Path, target_home: &Path, source: &Path) -> std::io::Result<()> {
    if !nexus_managed_codex_home(source_home) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "refuse rollout migration from non-Nexus home {}",
                source_home.display()
            ),
        ));
    }
    let source_root = source_home.join("sessions");
    let relative = source.strip_prefix(&source_root).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "rollout {} escapes {}",
                source.display(),
                source_root.display()
            ),
        )
    })?;
    if relative
        .components()
        .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("rollout path is not contained: {}", relative.display()),
        ));
    }

    let metadata = std::fs::symlink_metadata(source)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("rollout source is not a regular file: {}", source.display()),
        ));
    }
    let target_root = target_home.join("sessions");
    let destination = target_root.join(relative);
    let parent = destination.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "rollout destination has no parent",
        )
    })?;
    create_contained_directories(
        &target_root,
        relative.parent().unwrap_or_else(|| Path::new("")),
    )?;

    match std::fs::symlink_metadata(&destination) {
        Ok(destination_metadata) => {
            if !destination_metadata.file_type().is_file()
                || destination_metadata.file_type().is_symlink()
                || destination_metadata.len() != metadata.len()
                || !files_equal_streaming(source, &destination)?
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("conflicting rollout destination {}", destination.display()),
                ));
            }
            return Ok(());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    let nonce = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let temporary = parent.join(format!(".nexus-rollout-{}-{nonce}.tmp", std::process::id()));
    let publish = (|| -> std::io::Result<()> {
        let mut src_file = std::fs::File::open(source)?;
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        let mut buf = vec![0_u8; 64 * 1024];
        loop {
            let read = src_file.read(&mut buf)?;
            if read == 0 {
                break;
            }
            file.write_all(&buf[..read])?;
        }
        file.sync_all()?;
        std::fs::rename(&temporary, &destination)?;
        #[cfg(unix)]
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if publish.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    publish
}

fn files_equal_streaming(left: &Path, right: &Path) -> std::io::Result<bool> {
    let mut left_file = std::fs::File::open(left)?;
    let mut right_file = std::fs::File::open(right)?;
    let mut left_buf = vec![0_u8; 64 * 1024];
    let mut right_buf = vec![0_u8; 64 * 1024];
    loop {
        let left_read = read_full_or_eof(&mut left_file, &mut left_buf)?;
        let right_read = read_full_or_eof(&mut right_file, &mut right_buf)?;
        if left_read != right_read || left_buf[..left_read] != right_buf[..right_read] {
            return Ok(false);
        }
        if left_read == 0 {
            return Ok(true);
        }
    }
}

fn read_full_or_eof(file: &mut std::fs::File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0usize;
    while filled < buf.len() {
        let n = file.read(&mut buf[filled..])?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

fn create_contained_directories(root: &Path, relative: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(root)?;
    let root_metadata = std::fs::symlink_metadata(root)?;
    if !root_metadata.file_type().is_dir() || root_metadata.file_type().is_symlink() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "rollout destination root is not a real directory: {}",
                root.display()
            ),
        ));
    }

    let mut current = root.to_path_buf();
    for component in relative.components() {
        let std::path::Component::Normal(name) = component else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "rollout destination contains a non-normal component",
            ));
        };
        current.push(name);
        match std::fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() => {
            }
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "rollout destination ancestry is not a directory: {}",
                        current.display()
                    ),
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&current)?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Read the newest Codex rollout under `CODEX_HOME/sessions` and return its thread id.
///
/// This is useful during revive for rows created before the daemon persisted Codex thread ids.
pub fn latest_rollout_thread_id(rollout_root: &Path) -> Option<String> {
    newest_rollout(rollout_root).and_then(|path| read_thread_id_from_rollout(&path))
}

async fn wait_for_thread_id(
    rollout_root: &Path,
    timeout: Duration,
) -> Option<(String, Option<PathBuf>)> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(path) = newest_rollout(rollout_root) {
            if let Some(thread_id) = read_thread_id_from_rollout(&path) {
                return Some((thread_id, Some(path)));
            }
        }

        if tokio::time::Instant::now() >= deadline {
            return None;
        }

        tokio::time::sleep(Duration::from_millis(400)).await;
    }
}

fn rollout_meta(path: &Path) -> Option<serde_json::Value> {
    let file = std::fs::File::open(path).ok()?;
    let mut lines = std::io::BufReader::new(file).lines();
    let first = lines.next()?.ok()?;
    serde_json::from_str(&first).ok()
}

fn read_thread_id_from_rollout(path: &Path) -> Option<String> {
    rollout_meta(path)?
        .get("payload")?
        .get("id")?
        .as_str()
        .map(str::to_owned)
}

/// A rollout belongs to a SUB-AGENT thread when its meta line's `source` is the
/// `{"subagent": {"thread_spawn": …}}` object (codex multi-agent v2). Those threads
/// refuse direct app-server input (`-32600: direct app-server input is not allowed for
/// multi-agent v2 sub-agents`), so binding one as the session's main thread bricks every
/// bus delivery to the agent. The newest rollout need not be the main thread.
pub fn rollout_is_subagent(path: &Path) -> bool {
    rollout_meta(path)
        .and_then(|json| json.get("payload").cloned())
        .and_then(|p| p.get("source").cloned())
        .is_some_and(|s| s.get("subagent").is_some())
}

/// Newest MAIN-thread rollout under `root` — sub-agent rollouts are never candidates.
pub fn newest_rollout(root: &Path) -> Option<PathBuf> {
    newest_rollout_matching(root, |path| !rollout_is_subagent(path))
}

/// Native lineage a sub-agent rollout declares in its meta line:
/// `payload.source.subagent.thread_spawn = {parent_thread_id, depth, ...}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSpawnMeta {
    pub parent_thread_id: String,
    pub depth: u32,
}

/// The `thread_spawn` lineage of `thread_id`, read from its rollout meta under `root`, when a
/// rollout for that thread exists and declares one. No inference: a main-thread rollout or a
/// missing rollout yields `None`.
pub fn thread_spawn_meta(root: &Path, thread_id: &str) -> Option<ThreadSpawnMeta> {
    thread_spawn_meta_with_budget(root, thread_id, &RolloutScanBudget::default())
}

/// [`thread_spawn_meta`] with an explicit scan budget.
pub fn thread_spawn_meta_with_budget(
    root: &Path,
    thread_id: &str,
    budget: &RolloutScanBudget,
) -> Option<ThreadSpawnMeta> {
    let path = find_rollout_for_thread_bounded(root, thread_id, budget)?;
    let meta = rollout_meta_bounded(&path)?;
    let spawn = meta
        .get("payload")?
        .get("source")?
        .get("subagent")?
        .get("thread_spawn")?;
    let parent_thread_id = spawn
        .get("parent_thread_id")?
        .as_str()
        .filter(|id| !id.is_empty())?
        .to_string();
    let depth = u32::try_from(spawn.get("depth")?.as_u64()?).ok()?;
    Some(ThreadSpawnMeta {
        parent_thread_id,
        depth,
    })
}

/// Work a lineage lookup may spend before giving up: directory entries visited (files,
/// directories and anything else), rollout files opened, and directories queued at once. Every
/// visited entry spends budget, so a tree of many directories or non-matching files ends the
/// lookup instead of being traversed for free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RolloutScanBudget {
    pub entries: usize,
    pub files: usize,
    pub queued_dirs: usize,
}

impl Default for RolloutScanBudget {
    fn default() -> Self {
        RolloutScanBudget {
            entries: 4096,
            files: 512,
            queued_dirs: 256,
        }
    }
}

/// Bytes of a rollout's first line a lineage lookup will read.
pub const MAX_META_LINE_BYTES: u64 = 64 * 1024;

/// Bounded search for the rollout whose meta names `thread_id`. Only regular files are opened
/// (a FIFO or device named like a rollout is skipped, never waited on); symlinks are skipped;
/// every visited entry spends `budget.entries`, every opened rollout spends `budget.files`, and
/// directories beyond `budget.queued_dirs` are not queued.
fn find_rollout_for_thread_bounded(
    root: &Path,
    thread_id: &str,
    budget: &RolloutScanBudget,
) -> Option<PathBuf> {
    let mut entries_left = budget.entries;
    let mut files_left = budget.files;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if entries_left == 0 {
                return None;
            }
            entries_left -= 1;
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                if stack.len() < budget.queued_dirs {
                    stack.push(path);
                }
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let is_rollout = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| name.starts_with("rollout-") && name.ends_with(".jsonl"));
            if !is_rollout {
                continue;
            }
            if files_left == 0 {
                return None;
            }
            files_left -= 1;
            if rollout_meta_bounded(&path)
                .and_then(|meta| meta.get("payload")?.get("id")?.as_str().map(str::to_owned))
                .as_deref()
                == Some(thread_id)
            {
                return Some(path);
            }
        }
    }
    None
}

/// The first line of a rollout, capped at [`MAX_META_LINE_BYTES`]; a longer line is not meta.
fn rollout_meta_bounded(path: &Path) -> Option<serde_json::Value> {
    use std::io::Read;
    if !std::fs::symlink_metadata(path).ok()?.is_file() {
        return None;
    }
    let file = std::fs::File::open(path).ok()?;
    let mut first = String::new();
    std::io::BufReader::new(file.take(MAX_META_LINE_BYTES))
        .read_line(&mut first)
        .ok()?;
    if !first.ends_with('\n') {
        return None;
    }
    serde_json::from_str(first.trim_end()).ok()
}

pub(super) fn rollout_with_thread_id(root: &Path, thread_id: &str) -> Option<PathBuf> {
    newest_rollout_matching(root, |path| {
        read_thread_id_from_rollout(path).as_deref() == Some(thread_id)
    })
}

pub(super) fn rollout_file_identity(meta: &std::fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("unix:{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        format!("generic:{:?}", meta.created().ok())
    }
}

fn newest_rollout_matching(root: &Path, matches: impl Fn(&Path) -> bool) -> Option<PathBuf> {
    fn walk(dir: &Path, best: &mut Option<(SystemTime, PathBuf)>, matches: &dyn Fn(&Path) -> bool) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };

        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                walk(&path, best, matches);
                continue;
            }
            if !file_type.is_file() {
                continue;
            }

            let is_rollout = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| name.starts_with("rollout-") && name.ends_with(".jsonl"));
            if !is_rollout {
                continue;
            }
            if !matches(&path) {
                continue;
            }

            let Ok(modified) = entry.metadata().and_then(|m| m.modified()) else {
                continue;
            };

            match best {
                Some((current, _)) if modified <= *current => {}
                _ => *best = Some((modified, path)),
            }
        }
    }

    let mut best = None;
    walk(root, &mut best, &matches);
    best.map(|(_, path)| path)
}

#[cfg(test)]
#[path = "../../tests/unit/app_server_bridge.rs"]
mod tests;
