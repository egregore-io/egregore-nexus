//! `PtySupervisor` — launches a native harness (claude/codex/opencode) in a daemon-owned PTY, binds the
//! [`PtyTransport`] so drained `<nexus-batch>` turns reach the harness's PTY input, and tracks the
//! live [`PtySession`]s by [`SessionId`] (for attach/resize/kill).
//!
//! Supervision primitives. The application launch path supplies the store, sink and bell
//! needed to spawn the transcript tailer.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use portable_pty::PtySize;
use tokio::sync::broadcast;

#[cfg(unix)]
use nexus_common::process_ids::process_identity_for_pid;
use nexus_common::process_ids::runtime_process_ids_for_pid;
use nexus_common::{
    McpHubLaunchConfig, RuntimeProcessIds, NEXUS_MCP_SUPPRESSED_SERVERS_ENV, NEXUS_MCP_TOKEN_ENV,
    NEXUS_MCP_URL_ENV,
};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{HarnessId, RuntimeSubagentKind, RuntimeSubagentSummary};
use nexus_dispatch::Bell;
use nexus_harness_core::stop_queue::{NativeStopQueuePolicy, StopQueueView};
use nexus_harness_antigravity::headed::{
    add_dir_targets, antigravity_resume_id_from_tail, execution_mode_from_tail,
    extract_and_strip_settings_args, has_settings_arg,
};
use nexus_harness_antigravity::native::bridge::{
    default_transcript_path_for_conversation,
    AntigravityNativeBridgePaths,
};
use nexus_harness_antigravity::storage::{AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo};
use nexus_harness_antigravity::STRIPPED_AMBIENT_API_KEYS;
use nexus_harness_claude::headed::headed_pty_args_with_mcp_hub;
use nexus_harness_claude::native::input_recovery::SEND_QUEUED_NOW_KEY as CLAUDE_SEND_QUEUED_NOW;
use nexus_harness_claude::native::bridge::{
    ClaudeNativeBridgePaths,
};
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_harness_codex::{
    remote_command_with_policy, remote_resume_command_with_executable,
    resolve_codex_executable_in_context, BridgeLaunchOptions, BusMcp, CodexAppServerTransport,
    CodexBridge, CodexChildEvent, CodexChildObserver, CodexToolObservationSink, QuestionPort,
    SupervisorOpts, ThreadDiscovered,
};
use nexus_harness_core::{
    harness_bin_env_vars, is_executable_file, native_harness_program,
    resolve_executable_in_context, resolve_explicit_override_in_context,
    resolve_opencode_executable_in_context, Harness as HarnessContract,
    HarnessIdentity as ContractHarnessIdentity, HeadedRuntimeKind, NativeProcessPlatform,
};
use nexus_harness_hermes::gateway_profile::write_hermes_gateway_profile_with_launch_config;
use nexus_pty::command::{harness_command_with_identity, HarnessIdentity};
use nexus_pty::{
    bracketed_paste, HarnessInput, MuxHarness, PtyError, RepaintWitness, ScreenModelBackend,
    TerminalBackend, TuiSubmitStrategy, TurnAcceptanceObserver, TurnCompletionEvidence,
};
use nexus_store::Store;
use nexus_transcript::ToolCallObservation;

use crate::daemon::antigravity_native_forwarder::{
    AntigravityAcceptedInputRegistration, AntigravityStopQueueInput, AntigravityTurnCompletion,
};
use crate::daemon::claude_native_forwarder::{ClaudeStopQueueInput, ClaudeTurnCompletion};
use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use crate::daemon::hermes_gateway::{HermesGatewayBridge, HermesGatewayProfile};
use crate::daemon::hermes_native_forwarder::{HermesRuntimeLaunch, HermesRuntimeStateRepo};
use crate::daemon::opencode_native_forwarder::{OpenCodeRuntimeLaunch, OpenCodeRuntimeStateRepo};
use crate::daemon::opencode_plugin_bridge::{
    write_opencode_plugin_files, OpenCodeHeadedAcpPolicy, OpenCodePluginBridge,
    OpenCodePluginBridgeOptions,
};
use crate::daemon::pty_transport::{HeadedBinding, PtyTransport};
use crate::daemon::subagents::{HarnessSubagentSink, RuntimeSubagentRegistry, SubagentSourceSink};
use crate::daemon::terminal_socket::{
    CtrlCInterruptGuard, CtrlCOutcome, TerminalSocketEndpoint, TerminalSocketRegistry,
};
use crate::harness_registry::harness_registry_by_id;

#[path = "pty_supervisor/headed_delivery.rs"]
mod headed_delivery;
mod native_model_choice;

const OPENCODE_PLUGIN_READY_TIMEOUT: Duration = Duration::from_secs(75);
const OPENCODE_PLUGIN_READY_POLL: Duration = Duration::from_millis(200);

/// Opaque incarnation witness captured from a definitively dead PTY binding so conditional
/// retirement cannot disturb a freshly revived replacement binding.
#[doc(hidden)]
pub struct DeadBindingSnapshot {
    binding: Arc<HeadedBinding>,
    native_gateway: Option<Arc<HermesGatewayBridge>>,
    claude_completion: Option<Arc<ClaudeTurnCompletion>>,
    antigravity_completion: Option<Arc<AntigravityTurnCompletion>>,
    terminal_backend: Option<Arc<dyn TerminalBackend>>,
    screen: Option<Arc<ScreenModelBackend>>,
    backend: Option<Arc<dyn PtyBackend>>,
}

/// Exclusive input-lane guard proving a live headed Antigravity runtime was positively verified
/// idle with an empty main composer, no saved draft, and no recent human typing. Holding this
/// guard across teardown prevents bus/operator input from racing in after final admission.
fn verify_screen_idle_and_empty_for_strategy(
    screen: &ScreenModelBackend,
    strategy: TuiSubmitStrategy,
) -> Result<(), String> {
    if !TerminalBackend::saved_drafts(screen).is_empty() {
        return Err(
            "a saved human composer draft is present; preserve or clear it before switching mode"
                .into(),
        );
    }
    if let Some((_, Some(last_key))) = TerminalBackend::key_input_snapshot(screen) {
        if last_key.elapsed() < nexus_pty::HUMAN_TYPING_QUIET_WINDOW {
            return Err(
                "recent human keyboard input is active; wait until typing pauses before switching mode"
                    .into(),
            );
        }
    }
    let Some(full_screen) = screen.contents_for_input() else {
        return Err("terminal screen evidence is unavailable; refusing mode switch".into());
    };
    if detect_headed_setup_screen(screen, strategy).is_some() {
        return Err("headed setup or sign-in screen is open; refusing mode switch".into());
    }
    if strategy.blocking_dialog(&full_screen).is_some() {
        return Err("an interactive terminal dialog is open; refusing mode switch".into());
    }
    let Some((full, non_dim)) = screen.composer_panes_for_input(strategy) else {
        return Err("composer input ownership is unavailable; refusing mode switch".into());
    };
    if strategy.inspect_terminal_view(&full, &non_dim) != nexus_pty::TerminalViewState::MainConversation {
        return Err("terminal is showing a subagent transcript view; refusing mode switch".into());
    }
    match strategy.inspect_composer_draft(&full, &non_dim) {
        nexus_pty::ComposerDraftState::Empty => Ok(()),
        nexus_pty::ComposerDraftState::Readable(_) => Err(
            "an active human composer draft is present; clear or submit it before switching mode"
                .into(),
        ),
        nexus_pty::ComposerDraftState::Uncertain(reason) => Err(format!(
            "composer state is unreadable or uncertain ({reason}); refusing mode switch"
        )),
    }
}

pub(crate) struct HeadedAgyTeardownGuard {
    _lane_guard: tokio::sync::OwnedMutexGuard<()>,
    completion: Arc<AntigravityTurnCompletion>,
    screen: Arc<ScreenModelBackend>,
    captured_human_seq: u64,
    captured_mux_viewer_seq: u64,
}

impl HeadedAgyTeardownGuard {
    fn verify_screen_idle_and_empty(screen: &ScreenModelBackend) -> Result<(), String> {
        verify_screen_idle_and_empty_for_strategy(screen, TuiSubmitStrategy::Antigravity)
    }

    /// Re-verify immediately before destructive teardown (with zero awaits after this call) that
    /// no human keystroke, draft, dialog, or native turn arrived since the guard was captured.
    pub(crate) fn verify_unchanged_before_teardown(&self) -> Result<(), String> {
        if !self.completion.is_current() {
            return Err("native headed binding changed before teardown".into());
        }
        match self.completion.observe_turn().state {
            nexus_contracts::TurnState::VerifiedIdle => {}
            nexus_contracts::TurnState::Unknown if self.completion.bus_idle() => {}
            nexus_contracts::TurnState::NativeOpen => {
                return Err(
                    "an active native turn started before teardown; wait until the agent is idle"
                        .into(),
                );
            }
            nexus_contracts::TurnState::Unknown => {
                return Err("native turn state became unknown before teardown".into());
            }
            nexus_contracts::TurnState::Unavailable => {
                return Err("native turn state became unavailable before teardown".into());
            }
        }
        let current = self.screen.human_input_snapshot();
        if current.seq != self.captured_human_seq
            || current.mux_viewer_seq != self.captured_mux_viewer_seq
        {
            return Err(
                "human terminal input arrived before teardown; refusing mode switch".into(),
            );
        }
        Self::verify_screen_idle_and_empty(&self.screen)
    }
}

/// Exclusive mode-switch teardown guard for a live headed Claude PTY runtime.
pub(crate) struct HeadedClaudeTeardownGuard {
    _lane_guard: tokio::sync::OwnedMutexGuard<()>,
    completion: Arc<ClaudeTurnCompletion>,
    screen: Arc<ScreenModelBackend>,
    captured_human_seq: u64,
    captured_mux_viewer_seq: u64,
}

impl HeadedClaudeTeardownGuard {
    fn verify_screen_idle_and_empty(screen: &ScreenModelBackend) -> Result<(), String> {
        verify_screen_idle_and_empty_for_strategy(screen, TuiSubmitStrategy::Claude)
    }

    pub(crate) fn verify_unchanged_before_teardown(&self) -> Result<(), String> {
        if !self.completion.is_current() {
            return Err("native headed Claude binding changed before teardown".into());
        }
        match self.completion.observe_turn().state {
            nexus_contracts::TurnState::VerifiedIdle => {}
            nexus_contracts::TurnState::Unknown if self.completion.bus_idle() => {}
            nexus_contracts::TurnState::NativeOpen => {
                return Err(
                    "an active native turn started before teardown; wait until the agent is idle"
                        .into(),
                );
            }
            nexus_contracts::TurnState::Unknown => {
                return Err("native Claude turn state became unknown before teardown".into());
            }
            nexus_contracts::TurnState::Unavailable => {
                return Err("native Claude turn state became unavailable before teardown".into());
            }
        }
        let current = self.screen.human_input_snapshot();
        if current.seq != self.captured_human_seq
            || current.mux_viewer_seq != self.captured_mux_viewer_seq
        {
            return Err(
                "human terminal input arrived before teardown; refusing mode switch".into(),
            );
        }
        Self::verify_screen_idle_and_empty(&self.screen)
    }
}

/// Dropping a fresh launch before viewer attachment retires only its captured native owner.
struct PendingCodexViewer {
    bridge: CodexBridge,
    session: SessionId,
    binding: Option<nexus_harness_codex::app_server::transport::CodexViewerReadiness>,
}

impl Drop for PendingCodexViewer {
    fn drop(&mut self) {
        if let Some(binding) = &self.binding {
            self.bridge.kill_pending_viewer(&self.session, binding);
        }
    }
}

type CodexBeforeViewer<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>;

#[derive(Debug, Clone, Copy)]
enum CodexLaunchCleanup {
    Session,
    CapturedNative,
}

/// A headed launch failure retains its cleanup boundary across AppState bookkeeping awaits.
/// After native capture, the pending-viewer guard exclusively owns physical retirement;
/// session-addressed teardown could instead kill or release a replacement owner.
#[derive(Debug, thiserror::Error)]
#[error("{cause}")]
pub struct CodexLaunchFailure {
    #[source]
    cause: PtyError,
    cleanup: CodexLaunchCleanup,
}

impl CodexLaunchFailure {
    pub fn requires_session_cleanup(&self) -> bool {
        matches!(self.cleanup, CodexLaunchCleanup::Session)
    }
}

fn claude_native_resume_id_from_tail(args: &[String]) -> Option<&str> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--resume" {
            return iter.next().map(String::as_str).filter(|id| !id.is_empty());
        }
        if let Some(id) = arg.strip_prefix("--resume=") {
            if !id.is_empty() {
                return Some(id);
            }
        }
    }
    None
}

/// Which setup-screen detector applies to a bound headed screen model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupScreenKind {
    Tui(TuiSubmitStrategy),
    AppServerTerminal,
    OpenCode,
    Hermes,
    Pi,
    None,
}

/// Resolve the headed setup-screen detector for a runtime + harness token.
pub fn setup_screen_kind_for_headed(
    runtime: HeadedRuntimeKind,
    harness_kind: Option<&str>,
) -> SetupScreenKind {
    match runtime {
        HeadedRuntimeKind::ClaudeNative => SetupScreenKind::Tui(TuiSubmitStrategy::Claude),
        HeadedRuntimeKind::AntigravityNative => {
            SetupScreenKind::Tui(TuiSubmitStrategy::Antigravity)
        }
        HeadedRuntimeKind::CodexAppServer => SetupScreenKind::AppServerTerminal,
        HeadedRuntimeKind::OpenCodePlugin => SetupScreenKind::OpenCode,
        HeadedRuntimeKind::HermesGateway => SetupScreenKind::Hermes,
        HeadedRuntimeKind::Screen => match harness_kind.map(|s| s.trim().to_ascii_lowercase()) {
            Some(ref k) if k == "pi" => SetupScreenKind::Pi,
            Some(ref k) if k == "opencode" => SetupScreenKind::OpenCode,
            Some(ref k) if k == "hermes" => SetupScreenKind::Hermes,
            _ => SetupScreenKind::None,
        },
    }
}

fn detect_headed_setup_screen(
    screen: &ScreenModelBackend,
    strategy: TuiSubmitStrategy,
) -> Option<&'static str> {
    let contents = screen.contents_for_input()?;
    let action = strategy.detect_operator_action(&contents)?;
    screen.set_waiting_for_setup(true);
    Some(action)
}

/// Spawns native-harness TUIs inside per-agent `nexus mux-host` processes and binds them to
/// [`PtyTransport`] so the drain/`render_batch`/`inject_turn` machinery delivers turns cleanly
/// and every headed agent survives `nexus-daemon` restarts with the exact same PID.
pub struct PtySupervisor {
    transport: PtyTransport,
    /// Codex-specific bridge for headed app-server sessions.
    codex_bridge: CodexBridge,
    /// OpenCode native-plugin bridges keyed by Nexus session id.
    opencode_plugins: Arc<Mutex<HashMap<SessionId, Arc<OpenCodePluginBridge>>>>,
    native_gateways: Arc<Mutex<HashMap<SessionId, Arc<HermesGatewayBridge>>>>,
    runtime_store: Option<Arc<Store>>,
    nexus_home: Option<PathBuf>,
    /// Optional daemon-to-gateway publisher used for Codex app-server tool-call observations.
    gateway_stream: Option<GatewayStreamPublisher>,
    /// Shared per-runtime subagent and worker registry.
    subagents: Arc<RuntimeSubagentRegistry>,
    /// Operator decision broker for structured native approvals (T-473: headed Codex). Attached
    /// once after daemon wiring; launches before it is attached decline approvals fail-closed.
    hook_decisions:
        Arc<std::sync::OnceLock<Arc<crate::daemon::hook_decisions::HookDecisionBroker>>>,
    /// The daemon's one delivery confirmation, attached once after daemon wiring.
    delivery_confirmation: crate::daemon::delivery_confirmation::SharedTracker,
    /// Shared per-session ephemeral Ed25519 key & root process start-ticks registry (T-1241).
    session_key_proofs:
        Arc<std::sync::OnceLock<Arc<crate::daemon::session_key_proof::SessionKeyProofRegistry>>>,
    /// Shared handle to the daemon's [`PluginRuntime`] for `session.credentials` dispatch during
    /// headed launches (`T-1866` / `T-1858`).
    plugin_runtime:
        Arc<std::sync::RwLock<Option<Arc<crate::daemon::plugin_runtime::PluginRuntime>>>>,
    /// Shared per-slot proxy lifecycles attached from `AppState` so headed launches consult the
    /// exact same slot-aware proxy readiness helper as headless launches.
    proxy_lifecycles: Arc<
        std::sync::RwLock<
            Option<(
                Arc<crate::daemon::proxy_control::lifecycle::ProxyLifecycle>,
                Arc<crate::daemon::proxy_control::lifecycle::ProxyLifecycle>,
            )>,
        >,
    >,
    /// Shared session -> proxy slot table attached from `AppState` so detaching or retiring a
    /// proxy route automatically clears stale slot ownership.
    session_proxy_slots: Arc<
        std::sync::RwLock<
            Option<
                Arc<Mutex<HashMap<SessionId, crate::daemon::proxy_control::lifecycle::ProxySlot>>>,
            >,
        >,
    >,
    /// Shared handle to the daemon's [`WsSink`] for live `RuntimeUpserted` projection after
    /// launch-time observed login handle capture (`T-1927`).
    ws_sink: Arc<std::sync::RwLock<Option<crate::WsSink>>>,
    pty_backends: Arc<Mutex<HashMap<SessionId, Arc<dyn PtyBackend>>>>,
    /// Serialize only synchronous viewer map publication and exact captured-viewer cleanup.
    viewer_bindings: Arc<Mutex<()>>,
    terminal_screens: Arc<Mutex<HashMap<SessionId, Arc<ScreenModelBackend>>>>,
    setup_screen_kinds: Arc<Mutex<HashMap<SessionId, SetupScreenKind>>>,
    claude_completions: Arc<Mutex<HashMap<SessionId, Arc<ClaudeTurnCompletion>>>>,
    claude_catalog_cache: Arc<
        std::sync::RwLock<Option<Arc<nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache>>>,
    >,
    claude_proxy_routes: Arc<
        Mutex<HashMap<SessionId, crate::daemon::proxy_control::claude_route::ClaudeProxyRoute>>,
    >,
    codex_proxy_routes: Arc<
        Mutex<HashMap<SessionId, crate::daemon::proxy_control::codex_route::CodexProxyRoute>>,
    >,
    agy_proxy_routes: Arc<
        Mutex<HashMap<SessionId, crate::daemon::proxy_control::agy_route::AgyProxyRoute>>,
    >,
    opencode_proxy_routes: Arc<
        Mutex<HashMap<SessionId, crate::daemon::proxy_control::opencode_route::OpenCodeProxyRoute>>,
    >,
    hermes_proxy_routes: Arc<
        Mutex<HashMap<SessionId, crate::daemon::proxy_control::hermes_route::HermesProxyRoute>>,
    >,
    pi_proxy_routes: Arc<
        Mutex<HashMap<SessionId, crate::daemon::proxy_control::pi_route::PiProxyRoute>>,
    >,
    antigravity_completions: Arc<Mutex<HashMap<SessionId, Arc<AntigravityTurnCompletion>>>>,
    terminal: TerminalSocketRegistry,
    ctrl_c_guard: Arc<PtySupervisorCtrlCGuard>,
    agent_memory: Arc<std::sync::RwLock<nexus_common::AgentMemorySettings>>,
}

/// Minimum interval between forwarded interrupts for the same session so rapid double-Ctrl+C
/// presses cannot arm or trigger a vendor CLI's exit confirmation (T-219).
const CTRL_C_REPEAT_COOLDOWN: Duration = Duration::from_secs(2);

/// Shared Ctrl+C guard for every daemon-owned terminal socket (Lens, `nexus attach`,
/// `nexus pty-attach`) and bus interrupt cooldown.
pub struct PtySupervisorCtrlCGuard {
    transport: PtyTransport,
    codex: CodexAppServerTransport,
    last_interrupt: Mutex<HashMap<SessionId, Instant>>,
    cooldown: Duration,
}

impl PtySupervisorCtrlCGuard {
    pub fn new(
        transport: PtyTransport,
        codex: CodexAppServerTransport,
        cooldown: Duration,
    ) -> Self {
        Self {
            transport,
            codex,
            last_interrupt: Mutex::new(HashMap::new()),
            cooldown,
        }
    }

    /// Return `true` and record the interrupt timestamp if `session` is outside the repeat
    /// cooldown; return `false` if an interrupt was already sent recently.
    pub fn allow_interrupt_now(&self, session: &SessionId) -> bool {
        let now = Instant::now();
        let mut map = self.last_interrupt.lock().unwrap();
        map.retain(|_, prev| now.duration_since(*prev) < self.cooldown);
        if map.contains_key(session) {
            return false;
        }
        map.insert(session.clone(), now);
        true
    }

    /// Remove any tracked interrupt cooldown entry for a torn-down session.
    pub fn remove(&self, session: &SessionId) {
        self.last_interrupt.lock().unwrap().remove(session);
    }

    /// An interrupt allowed by [`allow_interrupt_now`](Self::allow_interrupt_now) was not sent
    /// (refused or failed before its key): it must not spend the repeat cooldown, so the
    /// operator's next Stop goes through at once.
    pub fn refund_interrupt(&self, session: &SessionId) {
        let mut map = self.last_interrupt.lock().unwrap();
        if map
            .get(session)
            .is_some_and(|prev| prev.elapsed() < self.cooldown)
        {
            map.remove(session);
        }
    }
}

fn held_terminal_interrupt(state: nexus_contracts::TurnState) -> CtrlCOutcome {
    let notice = if state == nexus_contracts::TurnState::VerifiedIdle {
        "Ctrl+C held: agent is idle (swallowed to avoid exiting agent)"
    } else {
        "Ctrl+C held: no verified active turn"
    };
    CtrlCOutcome::Held {
        notice: notice.into(),
    }
}

#[async_trait]
impl CtrlCInterruptGuard for PtySupervisorCtrlCGuard {
    async fn handle_ctrl_c(&self, session: &SessionId) -> CtrlCOutcome {
        use nexus_contracts::AgentTurnExecutionPort as _;
        // 1. Check live busy state first; idle/unknown/unavailable is always held fail-closed.
        if self.codex.claims_turn_observation(session) {
            let state = self.codex.observe_turn(session).state;
            if state != nexus_contracts::TurnState::NativeOpen {
                return held_terminal_interrupt(state);
            }
            if !self.allow_interrupt_now(session) {
                return CtrlCOutcome::Held {
                    notice: "Ctrl+C held: interrupt already sent (repeat suppressed)".into(),
                };
            }
            // Codex app-server RPC turn/interrupt — never raw 0x03, so Codex's exit modal never opens.
            if self.codex.interrupt_active_turn(session).await.is_ok() {
                return CtrlCOutcome::Interrupted;
            }
            self.refund_interrupt(session);
            return CtrlCOutcome::Held {
                notice: "Ctrl+C held: interrupt could not be dispatched".into(),
            };
        }

        let Ok(harness) = self.transport.harness_for(session) else {
            return held_terminal_interrupt(nexus_contracts::TurnState::Unavailable);
        };
        let state = harness.observe_turn().state;
        let busy = harness.has_observed_open_turn() || state == nexus_contracts::TurnState::NativeOpen;
        if !busy {
            return held_terminal_interrupt(state);
        }
        if !self.allow_interrupt_now(session) {
            return CtrlCOutcome::Held {
                notice: "Ctrl+C held: interrupt already sent (repeat suppressed)".into(),
            };
        }
        // Dispatches the harness's safe non-exiting interrupt (Escape 0x1b for Claude/agy/raw PTY,
        // HTTP bridge abort for OpenCode) — never raw 0x03.
        if harness.interrupt_active_turn().await.is_ok() {
            CtrlCOutcome::Interrupted
        } else {
            self.refund_interrupt(session);
            CtrlCOutcome::Held {
                notice: "Ctrl+C held: interrupt could not be dispatched".into(),
            }
        }
    }
}

/// Backend-neutral handle for local headed terminal runtimes.
///
/// [`MuxPtyBackend`] (backed by per-agent `nexus mux-host`) is the sole production
/// implementation.
pub trait PtyBackend: Send + Sync {
    fn kind(&self) -> &'static str;
    fn terminal_backend(&self) -> Arc<dyn TerminalBackend>;
    fn output(&self) -> broadcast::Receiver<Vec<u8>>;
    fn kill(&self) -> bool;
    /// Async teardown that keeps the backend transport open long enough to flush `Kill` and
    /// observe exit before dropping the handle.
    fn kill_and_wait<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        let ok = self.kill();
        Box::pin(async move { ok })
    }
    /// Companion viewer liveness, not the upstream native conversation. Unknown is not dead.
    fn is_alive(&self) -> Option<bool> {
        None
    }
    /// Last child process exit code reported by the backend, if an exit event was observed.
    fn last_exit_code(&self) -> Option<Option<i32>> {
        None
    }
    /// Non-destructive detach for daemon shutdown: closes only the daemon's client connection
    /// while `mux-host` and the agent child stay alive for boot adoption.
    fn detach_for_shutdown(&self) -> bool {
        self.kill()
    }
    fn runtime_process_ids(&self) -> Option<RuntimeProcessIds>;
}

/// A host-side snapshot; no process is selected again after native Stop proof.
struct CapturedCodexViewer {
    session: SessionId,
    backend: Option<Arc<dyn PtyBackend>>,
    screen: Option<Arc<ScreenModelBackend>>,
    bindings: Arc<Mutex<()>>,
    backends: Arc<Mutex<HashMap<SessionId, Arc<dyn PtyBackend>>>>,
    screens: Arc<Mutex<HashMap<SessionId, Arc<ScreenModelBackend>>>>,
    setup: Arc<Mutex<HashMap<SessionId, SetupScreenKind>>>,
    transport: PtyTransport,
    terminal: TerminalSocketRegistry,
    subagents: Arc<RuntimeSubagentRegistry>,
}

impl CapturedCodexViewer {
    /// Called with the bridge's exact lifecycle and start reservation still held, after
    /// confirmed native Stop. The viewer publication guard excludes new terminal seats.
    fn finish(self) -> bool {
        let _bindings = self.bindings.lock().unwrap();
        let mut backends = self.backends.lock().unwrap();
        let mut screens = self.screens.lock().unwrap();
        let same_backend = match (self.backend.as_ref(), backends.get(&self.session)) {
            (None, None) => true,
            (Some(expected), Some(current)) => Arc::ptr_eq(expected, current),
            _ => false,
        };
        let same_screen = match (self.screen.as_ref(), screens.get(&self.session)) {
            (None, None) => true,
            (Some(expected), Some(current)) => Arc::ptr_eq(expected, current),
            _ => false,
        };
        if !same_backend || !same_screen {
            return false;
        }
        if let Some(backend) = &self.backend {
            // A disconnected/dead companion must not trap a natively settled conversation.
            // Unknown or still-live viewers retain the normal kill result requirement.
            if backend.is_alive() != Some(false)
                && !backend.kill()
                && backend.is_alive() != Some(false)
            {
                return false;
            }
        }
        backends.remove(&self.session);
        self.transport.unbind(&self.session);
        self.terminal.unbind(&self.session);
        screens.remove(&self.session);
        self.setup.lock().unwrap().remove(&self.session);
        self.subagents.clear_runtime(&self.session.0);
        true
    }
}

/// Sole headed PTY backend backed by a per-agent `nexus mux-host` process.
///
/// On daemon shutdown (`detach_for_shutdown`), only the daemon's client connection is
/// closed; `mux-host`, the PTY master FD, authoritative VT screen, scrollback, and child
/// process stay alive with the exact same PID for instant boot adoption.
struct MuxPtyBackend {
    harness: Arc<MuxHarness>,
}

impl PtyBackend for MuxPtyBackend {
    fn kind(&self) -> &'static str {
        "mux"
    }

    fn terminal_backend(&self) -> Arc<dyn TerminalBackend> {
        self.harness.clone() as Arc<dyn TerminalBackend>
    }

    fn output(&self) -> broadcast::Receiver<Vec<u8>> {
        self.harness.output()
    }

    fn kill(&self) -> bool {
        self.harness.kill().is_ok()
    }

    fn kill_and_wait<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            self.harness
                .kill_and_wait(Duration::from_secs(4))
                .await
                .is_ok()
        })
    }

    fn is_alive(&self) -> Option<bool> {
        Some(self.harness.is_alive())
    }

    fn last_exit_code(&self) -> Option<Option<i32>> {
        self.harness.last_exit_code()
    }

    fn detach_for_shutdown(&self) -> bool {
        self.harness.detach();
        true
    }

    fn runtime_process_ids(&self) -> Option<RuntimeProcessIds> {
        self.harness
            .child_pid()
            .and_then(runtime_process_ids_for_pid)
    }
}

/// Claude native input coupled to its structured Stop/StopFailure hook boundary.
struct ClaudeNativeHarness {
    input: Arc<dyn HarnessInput>,
    completion: Arc<ClaudeTurnCompletion>,
}

struct NoopBusAcceptance;
#[async_trait]
impl TurnAcceptanceObserver for NoopBusAcceptance {
    async fn accepted(&self) {}
}

const HEADED_RAW_PROMPT_READY_TIMEOUT: Duration = Duration::from_secs(30);
const HEADED_RAW_PASTE_COMMIT_TIMEOUT: Duration = Duration::from_secs(5);
const HEADED_RAW_SUBMIT_VERIFY_TIMEOUT: Duration = Duration::from_secs(10);
const HEADED_RAW_POLL_INTERVAL: Duration = Duration::from_millis(150);
const HEADED_RAW_SUBMIT_RETRY: Duration = Duration::from_secs(1);
const CLAUDE_RAW_PROMPT_READY_TIMEOUT: Duration = HEADED_RAW_PROMPT_READY_TIMEOUT;
const CLAUDE_RAW_PASTE_SETTLE: Duration = Duration::from_millis(50);

#[derive(Clone, Copy)]
struct HeadedComposerProfile {
    strategy: TuiSubmitStrategy,
    append_trailing_newline: bool,
    paste_settle: Duration,
    label: &'static str,
}

use crate::daemon::interrupted_prompt::{
    DeliveredPromptOrigin, InterruptedMatchTarget, InterruptedPromptMatch,
};

#[derive(Clone, Default)]
struct RawRedeliveryScope {
    active_obligation_id: Option<u64>,
    receipt_probe: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    paste_written: Option<Arc<AtomicBool>>,
    enter_attempted: Option<Arc<AtomicBool>>,
}

tokio::task_local! {
    static RAW_REDELIVERY_SCOPE: RawRedeliveryScope;
}

fn raw_active_redelivery_obligation() -> Option<u64> {
    RAW_REDELIVERY_SCOPE
        .try_with(|scope| scope.active_obligation_id)
        .ok()
        .flatten()
}

fn raw_redelivery_receipt_probe() -> Option<Arc<dyn Fn() -> bool + Send + Sync>> {
    RAW_REDELIVERY_SCOPE
        .try_with(|scope| scope.receipt_probe.clone())
        .ok()
        .flatten()
}

fn mark_raw_redelivery_paste_written() {
    let _ = RAW_REDELIVERY_SCOPE.try_with(|scope| {
        if let Some(flag) = &scope.paste_written {
            flag.store(true, Ordering::SeqCst);
        }
    });
}

fn mark_raw_redelivery_enter_attempted() {
    let _ = RAW_REDELIVERY_SCOPE.try_with(|scope| {
        if let Some(flag) = &scope.enter_attempted {
            flag.store(true, Ordering::SeqCst);
        }
    });
}

pub(super) struct OperatorInterruptPlan<'a> {
    owner: &'a dyn HeadedTurnState,
    tracked_id: u64,
    reason: &'a str,
    already_settled: bool,
    pub(super) write_attempted: Arc<AtomicBool>,
    settled: bool,
}

impl<'a> OperatorInterruptPlan<'a> {
    pub(super) fn claim(
        owner: &'a dyn HeadedTurnState,
        tracked_id: u64,
        reason: &'a str,
    ) -> Option<Self> {
        owner
            .claim_operator_interrupt(tracked_id)
            .map(|already_settled| Self {
                owner,
                tracked_id,
                reason,
                already_settled,
                write_attempted: Arc::new(AtomicBool::new(false)),
                settled: false,
            })
    }

    pub(super) fn mark_write_attempted(&self) {
        self.write_attempted.store(true, Ordering::SeqCst);
    }

    pub(super) async fn finish(mut self) {
        self.settled = true;
        if let Some(handle) = self
            .owner
            .spawn_interrupted_operator_settlement(self.tracked_id, self.reason)
        {
            let _ = handle.await;
        }
    }
}

impl Drop for OperatorInterruptPlan<'_> {
    fn drop(&mut self) {
        if !self.settled {
            if !self.already_settled && self.write_attempted.load(Ordering::SeqCst) {
                let _ = self
                    .owner
                    .spawn_interrupted_operator_settlement(self.tracked_id, self.reason);
            } else {
                self.owner.release_operator_interrupt(self.tracked_id);
            }
        }
    }
}

pub(super) struct RedeliverBusPlan<'a> {
    owner: &'a dyn HeadedTurnState,
    pub(super) obligation_id: u64,
    pub(super) raw_text: String,
    pub(super) composer_cleared: bool,
    pub(super) pending_id: Option<u64>,
    pub(super) paste_written: Arc<AtomicBool>,
    pub(super) enter_attempted: Arc<AtomicBool>,
    settled: bool,
}

impl<'a> RedeliverBusPlan<'a> {
    fn new(
        owner: &'a dyn HeadedTurnState,
        obligation_id: u64,
        raw_text: String,
        composer_cleared: bool,
    ) -> Self {
        Self {
            owner,
            obligation_id,
            raw_text,
            composer_cleared,
            pending_id: None,
            paste_written: Arc::new(AtomicBool::new(false)),
            enter_attempted: Arc::new(AtomicBool::new(false)),
            settled: false,
        }
    }

    pub(super) fn mark_clear_attempted(&self) {
        self.owner.mark_redeliver_clear_attempted(self.obligation_id);
    }

    pub(super) fn mark_composer_cleared(&mut self) {
        self.composer_cleared = true;
        self.owner.mark_redeliver_composer_cleared(self.obligation_id);
    }

    pub(super) fn arm_attempt(&mut self) -> Option<Arc<dyn Fn() -> bool + Send + Sync>> {
        let (pending_id, probe) = self.owner.arm_redeliver_bus_attempt(self.obligation_id)?;
        self.pending_id = Some(pending_id);
        Some(probe)
    }

    pub(super) fn finish_accepted(mut self) {
        self.settled = true;
        self.owner
            .finish_redeliver_bus_accepted(self.obligation_id, self.pending_id);
    }

    pub(super) fn finish_queued(mut self) {
        self.settled = true;
        self.owner
            .finish_redeliver_bus_queued(self.obligation_id, self.pending_id);
    }

    pub(super) fn abort(mut self, err: &str) {
        self.settled = true;
        self.owner.abort_redeliver_bus(
            self.obligation_id,
            self.pending_id,
            self.enter_attempted.load(Ordering::SeqCst),
            self.paste_written.load(Ordering::SeqCst),
            false,
            err,
        );
    }
}

impl Drop for RedeliverBusPlan<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.owner.abort_redeliver_bus(
                self.obligation_id,
                self.pending_id,
                self.enter_attempted.load(Ordering::SeqCst),
                self.paste_written.load(Ordering::SeqCst),
                true,
                "redelivery cancelled",
            );
        }
    }
}

pub(super) trait HeadedTurnState: Send + Sync {
    fn raw_write_lane(&self) -> &Mutex<()>;
    fn is_current(&self) -> bool;
    fn has_open_turn(&self) -> bool;
    fn submission_snapshot(&self) -> u64;
    fn submission_notify(&self) -> Option<&tokio::sync::Notify> {
        None
    }
    fn recovery_owner(&self) -> Option<String> {
        None
    }
    fn recovery_idle(&self) -> bool {
        false
    }
    /// The harness UI is asking a question or permission for this session.
    fn question_open(&self) -> bool {
        false
    }
    /// An operator prompt is waiting for the input lane; bus input that has not pasted yields.
    fn operator_waiting(&self) -> bool {
        false
    }
    /// Whether this owner supports native queue evidence for re-delivered bus prompts.
    fn supports_native_queue_evidence(&self) -> bool {
        false
    }
    /// Authoritative native queue entries from Claude's transcript `queue-operation` stream when
    /// bound, or `None` before transcript bind (callers fall back to screen-reading).
    fn transcript_native_queue_entries(&self) -> Option<Vec<String>> {
        None
    }
    /// Whether exactly one unaccepted registration can account for an ID-less queue preview.
    fn has_unique_queue_prefix(&self, _written: &str, _prefix: &str) -> bool {
        false
    }
    /// Our paste of `written` is about to be written: until our own Enter submits it, no native
    /// receipt may bind to its registration (an identical submit already under way, such as a
    /// human-queued copy being dequeued, belongs to someone else).
    /// `keyed` tells whether a human key landed after the paste: then a submit may be theirs
    /// of our paste, and binds as before.
    fn paste_awaits_enter(&self, _written: &str, _keyed: Arc<dyn Fn() -> bool + Send + Sync>) {}
    /// Our first Enter for the paste of `written` is about to be written: from here on a receipt
    /// recorded after this moment may bind to its registration.
    fn enter_pressed(&self, _written: &str) {}
    /// Record an unsubmitted paste synchronously under the key fence right before writing it.
    fn record_unsubmitted_paste(&self, _written: &str, _key_seq: u64, _late_paint_possible: bool) {}
    /// Mark that the active unsubmitted paste has painted on screen.
    fn mark_unsubmitted_paste_painted(&self, _written: &str, _key_seq: u64) {}
    /// Retire the record ONLY when a pre-entry host rejection proved zero bytes reached the PTY.
    fn retire_unsubmitted_paste_pre_entry_rejected(&self, _written: &str, _key_seq: u64) {}
    /// Retire the record ONLY if it was already observed painted and matches `(written, key_seq)`.
    fn retire_unsubmitted_paste_if_painted_and_matches(&self, _written: &str, _key_seq: u64) {}
    /// Retire the record on verified `Empty` ONLY if already painted or `key_seq` advanced.
    fn retire_unsubmitted_paste_if_painted(&self, _key_seq: u64) {}
    /// Retire the record ONLY when the exact attempt was accepted or queued.
    fn retire_unsubmitted_paste_on_accepted(&self, _written: &str) {}
    /// Return `(written_text, late_paint_possible)` if an unsubmitted paste owns `key_seq`,
    /// retiring stale ownership if human keystrokes moved `key_seq`.
    fn unsubmitted_paste_at_key_seq(&self, _key_seq: u64) -> Option<(String, bool)> {
        None
    }
    /// Match readable composer text against an owned unsubmitted paste at unchanged `key_seq`.
    fn match_unsubmitted_readable(&self, _box_text: &str, _key_seq: u64) -> Option<String> {
        None
    }
    /// Match an owned collapsed paste placeholder or uncertain paste at unchanged `key_seq`.
    fn match_unsubmitted_placeholder(&self, _key_seq: u64) -> Option<String> {
        None
    }
    /// The first key that takes our own unsubmitted paste apart is about to be written.
    fn mark_unsubmitted_paste_clearing(&self, _key_seq: u64) {}
    /// Name the message whose text is about to be typed, for [`Self::typed_seen`].
    fn begin_typed(&self, _text: &str) -> Option<u64> {
        None
    }
    /// Which sign outside this terminal says that the harness already has that message.
    fn typed_seen(&self, _serial: u64) -> Option<&'static str> {
        None
    }
    fn match_interrupted_readable(
        &self,
        _box_text: &str,
        _key_seq: u64,
        _active_obligation_id: Option<u64>,
    ) -> Option<InterruptedPromptMatch> {
        None
    }
    fn match_interrupted_placeholder(
        &self,
        _key_seq: u64,
        _active_obligation_id: Option<u64>,
    ) -> Option<InterruptedPromptMatch> {
        None
    }
    fn claim_operator_interrupt(&self, _tracked_id: u64) -> Option<bool> {
        None
    }
    fn release_operator_interrupt(&self, _tracked_id: u64) {}
    fn retire_settled_operator_prompts_on_key_advance(&self, _key_seq: u64) {}
    fn is_prompt_interrupted_on_stop(&self, _written: &str) -> bool {
        false
    }
    fn spawn_interrupted_operator_settlement(
        &self,
        _tracked_id: u64,
        _reason: &str,
    ) -> Option<tokio::task::JoinHandle<()>> {
        None
    }
    fn claim_next_priority_bus_recovery(&self) -> Option<RedeliverBusPlan<'_>> {
        None
    }
    fn begin_redeliver_interrupted_bus(
        &self,
        _target: InterruptedMatchTarget,
    ) -> Option<RedeliverBusPlan<'_>> {
        None
    }
    fn mark_redeliver_clear_attempted(&self, _obligation_id: u64) {}
    fn mark_redeliver_composer_cleared(&self, _obligation_id: u64) {}
    fn arm_redeliver_bus_attempt(
        &self,
        _obligation_id: u64,
    ) -> Option<(u64, Arc<dyn Fn() -> bool + Send + Sync>)> {
        None
    }
    fn finish_redeliver_bus_accepted(&self, _obligation_id: u64, _pending_id: Option<u64>) {}
    fn finish_redeliver_bus_queued(&self, _obligation_id: u64, _pending_id: Option<u64>) {}
    fn abort_redeliver_bus(
        &self,
        _obligation_id: u64,
        _pending_id: Option<u64>,
        _enter_attempted: bool,
        _paste_written: bool,
        _cancelled: bool,
        _err: &str,
    ) {
    }
}

impl HeadedTurnState for ClaudeTurnCompletion {
    fn mark_unsubmitted_paste_clearing(&self, key_seq: u64) {
        self.unsubmitted_paste.lock().unwrap().mark_clearing(key_seq);
    }
    fn begin_typed(&self, text: &str) -> Option<u64> {
        self.typed_inputs.begin(text)
    }
    fn typed_seen(&self, serial: u64) -> Option<&'static str> {
        self.typed_inputs.seen(serial)
    }
    fn supports_native_queue_evidence(&self) -> bool {
        true
    }
    fn transcript_native_queue_entries(&self) -> Option<Vec<String>> {
        ClaudeTurnCompletion::transcript_native_queue_entries(self)
    }
    fn match_interrupted_readable(
        &self,
        box_text: &str,
        key_seq: u64,
        active_obligation_id: Option<u64>,
    ) -> Option<InterruptedPromptMatch> {
        ClaudeTurnCompletion::match_interrupted_readable(
            self,
            box_text,
            key_seq,
            active_obligation_id,
        )
    }
    fn match_interrupted_placeholder(
        &self,
        key_seq: u64,
        active_obligation_id: Option<u64>,
    ) -> Option<InterruptedPromptMatch> {
        ClaudeTurnCompletion::match_interrupted_placeholder(self, key_seq, active_obligation_id)
    }
    fn claim_operator_interrupt(&self, tracked_id: u64) -> Option<bool> {
        ClaudeTurnCompletion::claim_operator_interrupt(self, tracked_id)
    }
    fn release_operator_interrupt(&self, tracked_id: u64) {
        ClaudeTurnCompletion::release_operator_interrupt(self, tracked_id);
    }
    fn retire_settled_operator_prompts_on_key_advance(&self, key_seq: u64) {
        ClaudeTurnCompletion::retire_settled_operator_prompts_on_key_advance(self, key_seq);
    }
    fn is_prompt_interrupted_on_stop(&self, written: &str) -> bool {
        ClaudeTurnCompletion::is_prompt_interrupted_on_stop(self, written)
    }
    fn spawn_interrupted_operator_settlement(
        &self,
        tracked_id: u64,
        reason: &str,
    ) -> Option<tokio::task::JoinHandle<()>> {
        ClaudeTurnCompletion::spawn_interrupted_operator_settlement(self, tracked_id, reason)
    }
    fn claim_next_priority_bus_recovery(&self) -> Option<RedeliverBusPlan<'_>> {
        let (obligation_id, raw_text, composer_cleared) =
            ClaudeTurnCompletion::claim_next_priority_bus_recovery(self)?;
        Some(RedeliverBusPlan::new(
            self,
            obligation_id,
            raw_text,
            composer_cleared,
        ))
    }
    fn begin_redeliver_interrupted_bus(
        &self,
        target: InterruptedMatchTarget,
    ) -> Option<RedeliverBusPlan<'_>> {
        let (obligation_id, raw_text, composer_cleared) =
            ClaudeTurnCompletion::begin_redeliver_interrupted_bus(self, target)?;
        Some(RedeliverBusPlan::new(
            self,
            obligation_id,
            raw_text,
            composer_cleared,
        ))
    }
    fn mark_redeliver_clear_attempted(&self, obligation_id: u64) {
        ClaudeTurnCompletion::mark_redeliver_clear_attempted(self, obligation_id);
    }
    fn mark_redeliver_composer_cleared(&self, obligation_id: u64) {
        ClaudeTurnCompletion::mark_redeliver_composer_cleared(self, obligation_id);
    }
    fn arm_redeliver_bus_attempt(
        &self,
        obligation_id: u64,
    ) -> Option<(u64, Arc<dyn Fn() -> bool + Send + Sync>)> {
        ClaudeTurnCompletion::arm_redeliver_bus_attempt(self, obligation_id)
    }
    fn finish_redeliver_bus_accepted(&self, obligation_id: u64, pending_id: Option<u64>) {
        ClaudeTurnCompletion::finish_redeliver_bus_accepted(self, obligation_id, pending_id);
    }
    fn finish_redeliver_bus_queued(&self, obligation_id: u64, pending_id: Option<u64>) {
        ClaudeTurnCompletion::finish_redeliver_bus_queued(self, obligation_id, pending_id);
    }
    fn abort_redeliver_bus(
        &self,
        obligation_id: u64,
        pending_id: Option<u64>,
        enter_attempted: bool,
        paste_written: bool,
        cancelled: bool,
        err: &str,
    ) {
        ClaudeTurnCompletion::abort_redeliver_bus(
            self,
            obligation_id,
            pending_id,
            enter_attempted,
            paste_written,
            cancelled,
            err,
        );
    }
    fn recovery_owner(&self) -> Option<String> {
        Some(self.owner_id().to_string())
    }
    fn question_open(&self) -> bool {
        ClaudeTurnCompletion::question_open(self)
    }
    fn operator_waiting(&self) -> bool {
        ClaudeTurnCompletion::operator_waiting(self)
    }
    fn has_unique_queue_prefix(&self, written: &str, prefix: &str) -> bool {
        ClaudeTurnCompletion::has_unique_queue_prefix(self, written, prefix)
    }
    fn paste_awaits_enter(&self, written: &str, keyed: Arc<dyn Fn() -> bool + Send + Sync>) {
        self.hold_receipts_until_enter(written, keyed);
    }
    fn enter_pressed(&self, written: &str) {
        self.release_receipts_after_enter(written);
    }
    fn record_unsubmitted_paste(&self, written: &str, key_seq: u64, late_paint_possible: bool) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .record(written, key_seq, late_paint_possible);
    }
    fn mark_unsubmitted_paste_painted(&self, written: &str, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .mark_painted(written, key_seq);
    }
    fn retire_unsubmitted_paste_pre_entry_rejected(&self, written: &str, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_pre_entry_rejected(written, key_seq);
    }
    fn retire_unsubmitted_paste_if_painted_and_matches(&self, written: &str, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_if_painted_and_matches(written, key_seq);
    }
    fn retire_unsubmitted_paste_if_painted(&self, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_if_painted(key_seq);
    }
    fn retire_unsubmitted_paste_on_accepted(&self, written: &str) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_on_accepted(written);
    }
    fn unsubmitted_paste_at_key_seq(&self, key_seq: u64) -> Option<(String, bool)> {
        self.unsubmitted_paste.lock().unwrap().at_key_seq(key_seq)
    }
    fn match_unsubmitted_readable(&self, box_text: &str, key_seq: u64) -> Option<String> {
        self.unsubmitted_paste.lock().unwrap().match_readable(
            box_text,
            key_seq,
            nexus_harness_claude::native::input_recovery::matches_interrupted_composer_text,
        )
    }
    fn match_unsubmitted_placeholder(&self, key_seq: u64) -> Option<String> {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .match_placeholder(key_seq)
    }
    fn recovery_idle(&self) -> bool {
        self.bus_idle()
    }

    fn raw_write_lane(&self) -> &Mutex<()> {
        &self.raw_write_lane
    }

    fn is_current(&self) -> bool {
        ClaudeTurnCompletion::is_current(self)
    }

    fn has_open_turn(&self) -> bool {
        ClaudeTurnCompletion::has_open_turn(self)
    }

    fn submission_snapshot(&self) -> u64 {
        ClaudeTurnCompletion::submission_snapshot(self)
    }

    fn submission_notify(&self) -> Option<&tokio::sync::Notify> {
        Some(self.submission_notify_handle())
    }
}

impl HeadedTurnState for AntigravityTurnCompletion {
    fn mark_unsubmitted_paste_clearing(&self, key_seq: u64) {
        self.unsubmitted_paste.lock().unwrap().mark_clearing(key_seq);
    }
    fn begin_typed(&self, text: &str) -> Option<u64> {
        self.typed_inputs.begin(text)
    }
    fn typed_seen(&self, serial: u64) -> Option<&'static str> {
        self.typed_inputs.seen(serial)
    }
    fn recovery_owner(&self) -> Option<String> {
        Some(self.owner_id().to_string())
    }
    fn question_open(&self) -> bool {
        AntigravityTurnCompletion::question_open(self)
    }
    fn operator_waiting(&self) -> bool {
        AntigravityTurnCompletion::operator_waiting(self)
    }
    fn paste_awaits_enter(&self, written: &str, keyed: Arc<dyn Fn() -> bool + Send + Sync>) {
        self.hold_receipts_until_enter(written, keyed);
    }
    fn enter_pressed(&self, written: &str) {
        self.release_receipts_after_enter(written);
    }
    fn record_unsubmitted_paste(&self, written: &str, key_seq: u64, late_paint_possible: bool) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .record(written, key_seq, late_paint_possible);
    }
    fn mark_unsubmitted_paste_painted(&self, written: &str, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .mark_painted(written, key_seq);
    }
    fn retire_unsubmitted_paste_pre_entry_rejected(&self, written: &str, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_pre_entry_rejected(written, key_seq);
    }
    fn retire_unsubmitted_paste_if_painted_and_matches(&self, written: &str, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_if_painted_and_matches(written, key_seq);
    }
    fn retire_unsubmitted_paste_if_painted(&self, key_seq: u64) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_if_painted(key_seq);
    }
    fn retire_unsubmitted_paste_on_accepted(&self, written: &str) {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .retire_on_accepted(written);
    }
    fn unsubmitted_paste_at_key_seq(&self, key_seq: u64) -> Option<(String, bool)> {
        self.unsubmitted_paste.lock().unwrap().at_key_seq(key_seq)
    }
    fn match_unsubmitted_readable(&self, box_text: &str, key_seq: u64) -> Option<String> {
        self.unsubmitted_paste.lock().unwrap().match_readable(
            box_text,
            key_seq,
            nexus_harness_claude::native::input_recovery::matches_interrupted_composer_text,
        )
    }
    fn match_unsubmitted_placeholder(&self, key_seq: u64) -> Option<String> {
        self.unsubmitted_paste
            .lock()
            .unwrap()
            .match_placeholder(key_seq)
    }
    fn recovery_idle(&self) -> bool {
        self.bus_idle()
    }

    fn raw_write_lane(&self) -> &Mutex<()> {
        &self.raw_write_lane
    }

    fn is_current(&self) -> bool {
        AntigravityTurnCompletion::is_current(self)
    }

    fn has_open_turn(&self) -> bool {
        AntigravityTurnCompletion::has_open_turn(self)
    }

    fn submission_snapshot(&self) -> u64 {
        AntigravityTurnCompletion::submission_snapshot(self)
    }

    fn submission_notify(&self) -> Option<&tokio::sync::Notify> {
        Some(self.submission_notify_handle())
    }
}

#[derive(Clone, Copy)]
struct HeadedDeliveryConfig {
    prompt_ready_timeout: Duration,
    paste_commit_timeout: Duration,
    submit_verify_timeout: Duration,
    poll_interval: Duration,
    submit_retry: Duration,
    typing_quiet_window: Duration,
    restore_empty_timeout: Duration,
}

impl Default for HeadedDeliveryConfig {
    fn default() -> Self {
        Self {
            prompt_ready_timeout: HEADED_RAW_PROMPT_READY_TIMEOUT,
            paste_commit_timeout: HEADED_RAW_PASTE_COMMIT_TIMEOUT,
            submit_verify_timeout: HEADED_RAW_SUBMIT_VERIFY_TIMEOUT,
            poll_interval: HEADED_RAW_POLL_INTERVAL,
            submit_retry: HEADED_RAW_SUBMIT_RETRY,
            typing_quiet_window: nexus_pty::HUMAN_TYPING_QUIET_WINDOW,
            restore_empty_timeout: Duration::from_secs(3),
        }
    }
}

fn is_human_input_quiet(
    snapshot: nexus_pty::HumanInputSnapshot,
    now: Instant,
    quiet_window: Duration,
) -> bool {
    match snapshot.last_input_at {
        None => true,
        Some(last) => now.saturating_duration_since(last) >= quiet_window,
    }
}

/// Shared T-24 typing + draft-restore raw-PTY prompt submission for every headed harness:
/// 1. Human typing (`< HUMAN_TYPING_QUIET_WINDOW`): defer pre-entry without touching composer
///    and surface a live waiting notice.
/// 2. Quiet (`>= HUMAN_TYPING_QUIET_WINDOW`) with a readable draft: snapshot `human_input_seq`
///    and exact draft, enforce pre-paste race guard, clear composer, paste + verify bus turn
///    before Enter, wait strictly for composer `Empty`, then restore exact draft via bracketed
///    paste without pressing Enter. Post-clear errors recover the saved draft safely.
/// 3. Uncertain composer: defer pre-entry without clearing or submitting, and surface notice.
/// 4. Quiet with empty composer: deliver immediately with zero clear keys and verified paste.
async fn write_headed_raw_prompt(
    input: &dyn HarnessInput,
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    text: &str,
    native_queue: bool,
) -> Result<(), String> {
    // Legacy `send_turn` and `/compact`: never right after an interrupt key (the gap is also
    // checked under the raw write lane before each key, see `with_raw_composer_owner`).
    wait_daemon_keys_quiet(terminal).await;
    write_headed_raw_prompt_with_config(
        input,
        terminal,
        turn_state,
        profile,
        text,
        native_queue,
        HeadedDeliveryConfig::default(),
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn write_headed_raw_prompt_with_config(
    input: &dyn HarnessInput,
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    text: &str,
    native_queue: bool,
    config: HeadedDeliveryConfig,
    pre_clear_hook: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<(), String> {
    write_headed_raw_prompt_with_recovery(
        input,
        terminal,
        turn_state,
        profile,
        text,
        native_queue,
        config,
        pre_clear_hook,
        None,
        BusRecoveryTiming::default(),
    )
    .await
}

#[derive(Clone, Copy)]
struct BusRecoveryTiming {
    commit: Duration,
    delay: Duration,
    verify: Duration,
}
impl Default for BusRecoveryTiming {
    fn default() -> Self {
        Self {
            // Native collapsed paste can show its expansion toast for eight seconds.
            // Wait it out without relaxing the dialog or exact-composer witness.
            commit: Duration::from_secs(12),
            delay: Duration::from_secs(30),
            verify: Duration::from_secs(10),
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn write_headed_raw_prompt_with_recovery<'a>(
    input: &'a dyn HarnessInput,
    terminal: &'a ScreenModelBackend,
    turn_state: &'a dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    text: &'a str,
    native_queue: bool,
    config: HeadedDeliveryConfig,
    pre_clear_hook: Option<&'a (dyn Fn() + Send + Sync)>,
    bus: Option<&'a nexus_pty::bus_paste::BusTurnContext>,
    timing: BusRecoveryTiming,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
    Box::pin(write_headed_raw_prompt_with_recovery_inner(
        input,
        terminal,
        turn_state,
        profile,
        text,
        native_queue,
        config,
        pre_clear_hook,
        bus,
        timing,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn execute_raw_redeliver_bus_plan(
    input: &dyn HarnessInput,
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    mut plan: RedeliverBusPlan<'_>,
    native_queue: bool,
    config: HeadedDeliveryConfig,
    timing: BusRecoveryTiming,
) -> Result<(), String> {
    let Some(receipt_probe) = plan.arm_attempt() else {
        let err = nexus_pty::headed_delivery_uncertain_error(
            "interrupted bus recovery obligation unavailable for redelivery",
        );
        plan.abort(&err);
        return Err(err);
    };
    let scope = RawRedeliveryScope {
        active_obligation_id: Some(plan.obligation_id),
        receipt_probe: Some(receipt_probe),
        paste_written: Some(plan.paste_written.clone()),
        enter_attempted: Some(plan.enter_attempted.clone()),
    };
    let redeliver_result = Box::pin(RAW_REDELIVERY_SCOPE.scope(
        scope,
        write_headed_raw_prompt_with_recovery(
            input,
            terminal,
            turn_state,
            profile,
            &plan.raw_text,
            native_queue,
            config,
            None,
            None,
            timing,
        ),
    ))
    .await;
    match redeliver_result {
        Ok(()) => {
            plan.finish_accepted();
            Ok(())
        }
        Err(err) => {
            plan.abort(&err);
            Err(err)
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
async fn write_headed_raw_prompt_with_recovery_inner(
    input: &dyn HarnessInput,
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    text: &str,
    native_queue: bool,
    config: HeadedDeliveryConfig,
    pre_clear_hook: Option<&(dyn Fn() + Send + Sync)>,
    bus: Option<&nexus_pty::bus_paste::BusTurnContext>,
    timing: BusRecoveryTiming,
) -> Result<(), String> {
    if raw_active_redelivery_obligation().is_none() {
        while let Some(plan) = turn_state.claim_next_priority_bus_recovery() {
            execute_raw_redeliver_bus_plan(
                input,
                terminal,
                turn_state,
                profile,
                plan,
                native_queue,
                config,
                timing,
            )
            .await?;
        }
    }
    let bus_owner = if let Some(context) = bus {
        let owner = turn_state
            .recovery_owner()
            .filter(|owner| context.owner_matches(owner));
        Some(owner.ok_or_else(|| {
            nexus_pty::headed_pre_entry_deferred_error(
                "bus input has no matching captured native owner",
            )
        })?)
    } else {
        None
    };
    let ready_deadline = Instant::now() + config.prompt_ready_timeout;
    let mut saw_prompt = false;
    let mut saw_typing_or_draft = false;
    let mut last_uncertain_reason: Option<String> = None;
    let mut interrupted_cleanup_passes = 0usize;
    let (before_read_input, saved_draft) = loop {
        let mut logged_waiting = false;
        let (before_read_input, saved_draft, interrupted_match, unsubmitted_match) = loop {
            if !turn_state.is_current() {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    "native binding was replaced before bus paste",
                ));
            }
            if !input.is_alive() {
                if terminal.input_screen_available() {
                    let (full_screen, _) = terminal.draft_panes_for(profile.strategy);
                    if let Some(conflict) =
                        crate::harness_registry::detect_held_conversation_in_output(&full_screen)
                    {
                        return Err(format!(
                            "{} Run `{}` to stop the other copy, then retry.",
                            conflict.summary,
                            conflict.stop_command_display()
                        ));
                    }
                }
                return Err(format!(
                    "{} exited before its input prompt rendered",
                    profile.label
                ));
            }

            if bus.is_some() && !turn_state.recovery_idle() {
                if Instant::now() >= ready_deadline {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(
                        "native turn has not reached verified idle",
                    ));
                }
                tokio::time::sleep(config.poll_interval).await;
                continue;
            }

            if !terminal.input_screen_available() {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    "terminal screen evidence is unavailable",
                ));
            }
            let before_read = terminal.human_input_snapshot();
            let key_seq = terminal.key_seq();
            turn_state.retire_settled_operator_prompts_on_key_advance(key_seq);
            if !is_human_input_quiet(before_read, Instant::now(), config.typing_quiet_window) {
                saw_typing_or_draft = true;
                terminal.set_waiting_delivery_notice(Some(
                    "bus message waiting: pausing while you type".into(),
                ));
                if Instant::now() >= ready_deadline {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                        "{} held while human typing remained active for {}s",
                        profile.label,
                        config.prompt_ready_timeout.as_secs()
                    )));
                }
                tokio::time::sleep(config.poll_interval).await;
                continue;
            }

            let (full_screen, non_dim) = terminal.draft_panes_for(profile.strategy);
            if let Some(action) = profile.strategy.detect_operator_action(&full_screen) {
                let notice = format!("operator action required: {action}");
                terminal.set_waiting_delivery_notice(Some(notice));
                tracing::warn!(
                    target: "nexus::daemon::headed_delivery",
                    label = profile.label,
                    action = action,
                    "operator action required: holding bus delivery until harness setup completes"
                );
                return Err(nexus_pty::headed_operator_action_deferred_error(action));
            }
            if let Some(dialog) = profile.strategy.blocking_dialog(&full_screen) {
                terminal.set_waiting_delivery_notice(Some(format!(
                    "bus message waiting: {}",
                    nexus_pty::WAITING_ON_A_QUESTION
                )));
                return Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                    "{}: {dialog}",
                    nexus_pty::WAITING_ON_A_QUESTION
                )));
            }
            if !native_queue && turn_state.has_open_turn() {
                if !saw_typing_or_draft {
                    return Err("native turn is already open".into());
                }
                if Instant::now() >= ready_deadline {
                    return Err("native turn is already open".into());
                }
                tokio::time::sleep(config.poll_interval).await;
                continue;
            }
            let view_ctx = headed_delivery::PrePasteViewContext {
                terminal,
                owner: turn_state,
                strategy: profile.strategy,
                label: profile.label,
                input_fence: headed_delivery::PrePasteInputFence::HumanSnapshot {
                    before: before_read,
                    typing_quiet: config.typing_quiet_window,
                },
            };
            match headed_delivery::ensure_main_conversation_view(&view_ctx, &full_screen, &non_dim)
                .await?
            {
                headed_delivery::PrePasteViewOutcome::MainConversation => {}
                headed_delivery::PrePasteViewOutcome::Retry { human_input_seen } => {
                    if human_input_seen {
                        saw_typing_or_draft = true;
                    }
                    if Instant::now() >= ready_deadline {
                        return Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                            "{} held while terminal view or human input settled",
                            profile.label
                        )));
                    }
                    tokio::time::sleep(config.poll_interval).await;
                    continue;
                }
            }
            if profile.strategy.prompt_rendered(&full_screen) {
                saw_prompt = true;

                let draft_state = profile
                    .strategy
                    .inspect_composer_draft(&full_screen, &non_dim);
                if terminal.human_input_snapshot().seq != before_read.seq {
                    saw_typing_or_draft = true;
                    terminal.set_waiting_delivery_notice(Some(
                        "bus message waiting: pausing while you type".into(),
                    ));
                    tokio::time::sleep(config.poll_interval).await;
                    continue;
                }

                match draft_state {
                    nexus_pty::ComposerDraftState::Empty => {
                        if let Some((owned_written, late_paint_possible)) =
                            turn_state.unsubmitted_paste_at_key_seq(key_seq)
                        {
                            if late_paint_possible {
                                terminal.set_waiting_delivery_notice(Some(
                                    "bus message waiting: checking for late paste paint".into(),
                                ));
                                if Instant::now() >= ready_deadline {
                                    return Err(nexus_pty::headed_pre_entry_deferred_error(
                                        format!(
                                            "{} held while checking for late paste paint",
                                            profile.label
                                        ),
                                    ));
                                }
                                tokio::time::sleep(config.poll_interval).await;
                                continue;
                            }
                            turn_state.retire_unsubmitted_paste_if_painted_and_matches(
                                &owned_written,
                                key_seq,
                            );
                        }
                        if let Some(hook) = pre_clear_hook {
                            hook();
                        }
                        let current = terminal.human_input_snapshot();
                        if current.seq != before_read.seq
                            || !is_human_input_quiet(
                                current,
                                Instant::now(),
                                config.typing_quiet_window,
                            )
                        {
                            saw_typing_or_draft = true;
                            terminal.set_waiting_delivery_notice(Some(
                                "bus message waiting: pausing while you type".into(),
                            ));
                            tokio::time::sleep(config.poll_interval).await;
                            continue;
                        }
                        break (before_read, None, None, None);
                    }
                    nexus_pty::ComposerDraftState::Readable(draft) => {
                        let interrupted = if terminal.key_seq() == key_seq {
                            turn_state.match_interrupted_readable(
                                &draft,
                                key_seq,
                                raw_active_redelivery_obligation(),
                            )
                        } else {
                            None
                        };
                        let unsubmitted = if interrupted.is_none() && terminal.key_seq() == key_seq
                        {
                            turn_state.match_unsubmitted_readable(&draft, key_seq)
                        } else {
                            None
                        };
                        if interrupted.is_none() && unsubmitted.is_none() {
                            saw_typing_or_draft = true;
                        }
                        if let Some(hook) = pre_clear_hook {
                            hook();
                        }
                        // Pre-paste race guard: abort immediately if ANY human keystroke arrived
                        // between reading the draft and clearing/pasting!
                        let current = terminal.human_input_snapshot();
                        if current.seq != before_read.seq
                            || terminal.key_seq() != key_seq
                            || !is_human_input_quiet(
                                current,
                                Instant::now(),
                                config.typing_quiet_window,
                            )
                        {
                            terminal.set_waiting_delivery_notice(Some(
                                "bus message waiting: pausing while you type".into(),
                            ));
                            tokio::time::sleep(config.poll_interval).await;
                            continue;
                        }
                        if let Some(owned_written) = unsubmitted {
                            let lines = draft.lines().count().max(1);
                            break (
                                before_read,
                                None,
                                None,
                                Some((owned_written, lines, key_seq)),
                            );
                        }
                        break (before_read, Some(draft), interrupted, None);
                    }
                    nexus_pty::ComposerDraftState::Uncertain(reason) => {
                        if profile
                            .strategy
                            .is_sole_paste_placeholder(&full_screen, &non_dim)
                            && terminal.key_seq() == key_seq
                        {
                            if let Some(matched) = turn_state.match_interrupted_placeholder(
                                key_seq,
                                raw_active_redelivery_obligation(),
                            ) {
                                let current = terminal.human_input_snapshot();
                                if current.seq == before_read.seq
                                    && terminal.key_seq() == key_seq
                                    && is_human_input_quiet(
                                        current,
                                        Instant::now(),
                                        config.typing_quiet_window,
                                    )
                                {
                                    break (before_read, None, Some(matched), None);
                                }
                            }
                        }
                        if terminal.key_seq() == key_seq {
                            if let Some((owned_written, _)) =
                                turn_state.unsubmitted_paste_at_key_seq(key_seq)
                            {
                                let is_placeholder = profile
                                    .strategy
                                    .is_sole_paste_placeholder(&full_screen, &non_dim)
                                    || profile
                                        .strategy
                                        .has_collapsed_paste_marker(&full_screen, &non_dim);
                                let holds_paste = profile
                                    .strategy
                                    .composer_holds_paste(&full_screen, &owned_written);
                                if is_placeholder || holds_paste {
                                    let current = terminal.human_input_snapshot();
                                    if current.seq == before_read.seq
                                        && terminal.key_seq() == key_seq
                                        && is_human_input_quiet(
                                            current,
                                            Instant::now(),
                                            config.typing_quiet_window,
                                        )
                                    {
                                        if let Some(owned_written) =
                                            turn_state.match_unsubmitted_placeholder(key_seq)
                                        {
                                            let lines = if is_placeholder {
                                                1
                                            } else {
                                                owned_written.lines().count().max(1)
                                            };
                                            break (
                                                before_read,
                                                None,
                                                None,
                                                Some((owned_written, lines, key_seq)),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        saw_typing_or_draft = true;
                        let notice = format!("bus message waiting: {reason}");
                        terminal.set_waiting_delivery_notice(Some(notice));
                        if !logged_waiting {
                            tracing::warn!(
                                target: "nexus::daemon::headed_delivery",
                                reason = %reason,
                                "holding bus message delivery: composer draft cannot be read with certainty; bus message is waiting"
                            );
                            logged_waiting = true;
                        }
                        last_uncertain_reason = Some(reason);
                    }
                }
            }

            if Instant::now() >= ready_deadline {
                if let Some(reason) = last_uncertain_reason {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                        "{} composer draft cannot be read with certainty ({reason}); \
                         holding delivery without clearing or submitting",
                        profile.label
                    )));
                }
                if !saw_prompt {
                    if !input.is_alive() {
                        if terminal.input_screen_available() {
                            let (full_screen, _) = terminal.draft_panes_for(profile.strategy);
                            if let Some(conflict) =
                                crate::harness_registry::detect_held_conversation_in_output(
                                    &full_screen,
                                )
                            {
                                return Err(format!(
                                    "{} Run `{}` to stop the other copy, then retry.",
                                    conflict.summary,
                                    conflict.stop_command_display()
                                ));
                            }
                        }
                        return Err(format!(
                            "{} exited before its input prompt rendered",
                            profile.label
                        ));
                    }
                    terminal.set_waiting_delivery_notice(Some(
                        "bus message waiting: harness input prompt not ready yet".into(),
                    ));
                    return Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                        "{} input prompt never rendered within {}s",
                        profile.label,
                        config.prompt_ready_timeout.as_secs()
                    )));
                }
                return Err("native turn is already open".into());
            }
            tokio::time::sleep(config.poll_interval).await;
        };

        if let Some((owned_written, _lines, paste_key_seq)) = unsubmitted_match {
            if interrupted_cleanup_passes >= 8 {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    "unsubmitted paste cleanup exceeded bounded passes; holding delivery",
                ));
            }
            interrupted_cleanup_passes += 1;
            clear_headed_raw_composer_tracked(
                terminal,
                turn_state,
                profile,
                &owned_written,
                before_read_input.seq,
                before_read_input.mux_viewer_seq,
                config.poll_interval,
                None,
            )
            .await
            .map_err(nexus_pty::headed_pre_entry_deferred_error)?;
            let (full, filtered) = terminal.draft_panes_for(profile.strategy);
            if profile.strategy.inspect_composer_draft(&full, &filtered)
                != nexus_pty::ComposerDraftState::Empty
            {
                return Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                    "{} could not verify empty composer after clearing unsubmitted paste",
                    profile.label
                )));
            }
            turn_state
                .retire_unsubmitted_paste_if_painted_and_matches(&owned_written, paste_key_seq);
            continue;
        }
        let Some(matched) = interrupted_match else {
            break (before_read_input, saved_draft);
        };
        if interrupted_cleanup_passes >= 8 {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "interrupted prompt cleanup exceeded bounded passes; holding delivery",
            ));
        }
        interrupted_cleanup_passes += 1;
        let clear_hint = saved_draft.as_deref().unwrap_or("[Pasted text]");
        if let (InterruptedMatchTarget::BusRecovery(id), Some(active_id)) =
            (matched.target, raw_active_redelivery_obligation())
        {
            if id == active_id {
                let on_destructive = || turn_state.mark_redeliver_clear_attempted(id);
                clear_headed_raw_composer_tracked(
                    terminal,
                    turn_state,
                    profile,
                    clear_hint,
                    before_read_input.seq,
                    before_read_input.mux_viewer_seq,
                    config.poll_interval,
                    Some(&on_destructive),
                )
                .await
                .map_err(nexus_pty::headed_pre_entry_deferred_error)?;
                turn_state.mark_redeliver_composer_cleared(id);
                continue;
            }
        }
        match matched.origin {
            DeliveredPromptOrigin::Operator => {
                let InterruptedMatchTarget::Tracked(tracked_id) = matched.target else {
                    continue;
                };
                let Some(op_plan) = OperatorInterruptPlan::claim(
                    turn_state,
                    tracked_id,
                    "prompt interrupted before reply",
                ) else {
                    continue;
                };
                let on_destructive = || op_plan.mark_write_attempted();
                clear_headed_raw_composer_tracked(
                    terminal,
                    turn_state,
                    profile,
                    clear_hint,
                    before_read_input.seq,
                    before_read_input.mux_viewer_seq,
                    config.poll_interval,
                    Some(&on_destructive),
                )
                .await?;
                op_plan.finish().await;
            }
            DeliveredPromptOrigin::Bus => {
                let Some(mut plan) = turn_state.begin_redeliver_interrupted_bus(matched.target)
                else {
                    continue;
                };
                let on_destructive = || plan.mark_clear_attempted();
                if let Err(err) = clear_headed_raw_composer_tracked(
                    terminal,
                    turn_state,
                    profile,
                    clear_hint,
                    before_read_input.seq,
                    before_read_input.mux_viewer_seq,
                    config.poll_interval,
                    Some(&on_destructive),
                )
                .await
                {
                    let err = if nexus_pty::parse_headed_pre_entry_deferred(&err).is_some() {
                        err
                    } else {
                        nexus_pty::headed_pre_entry_deferred_error(err)
                    };
                    plan.abort(&err);
                    return Err(err);
                }
                plan.mark_composer_cleared();
                execute_raw_redeliver_bus_plan(
                    input,
                    terminal,
                    turn_state,
                    profile,
                    plan,
                    native_queue,
                    config,
                    timing,
                )
                .await?;
            }
        }
    };

    if !turn_state.is_current() {
        return Err(nexus_pty::headed_pre_entry_deferred_error(
            "native binding was replaced before bus paste",
        ));
    }
    if !native_queue && turn_state.has_open_turn() {
        return Err("native turn is already open".into());
    }

    let recovered_draft = terminal
        .recover_interrupted_draft(saved_draft.as_deref(), before_read_input.seq)
        .map_err(|reason| {
            terminal.set_waiting_delivery_notice(Some(reason.into()));
            nexus_pty::headed_operator_action_deferred_error(reason)
        })?;

    let writer = terminal.attach().writer;
    if let Some(draft) = saved_draft.as_deref() {
        if let Err(clear_err) = clear_headed_raw_composer(
            terminal,
            turn_state,
            profile,
            draft,
            before_read_input.seq,
            before_read_input.mux_viewer_seq,
            config.poll_interval,
        )
        .await
        {
            if profile.strategy == TuiSubmitStrategy::Antigravity {
                terminal.retain_interrupted_draft(draft, before_read_input.seq);
            }
            restore_saved_draft_safely(
                terminal,
                turn_state,
                profile,
                draft,
                before_read_input.seq,
                before_read_input.mux_viewer_seq,
                config,
            )
            .await;
            if profile.strategy == TuiSubmitStrategy::Antigravity {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    "composer clear was interrupted before the bus message was pasted",
                ));
            }
            return Err(clear_err);
        }
    }

    let saved_draft = saved_draft.or(recovered_draft);
    let redeliver_probe = raw_redelivery_receipt_probe();
    let observed_submission = turn_state.submission_snapshot();
    let input_received = || {
        if let Some(probe) = &redeliver_probe {
            return probe();
        }
        bus.map_or_else(
            || turn_state.submission_snapshot() > observed_submission,
            |context| context.was_accepted(),
        )
    };
    let before_paste = terminal.paste_view(profile.strategy);
    let empty_before_paste = before_paste.output_coherent
        && profile
            .strategy
            .inspect_composer_draft(&before_paste.full, &before_paste.non_dim)
            == nexus_pty::ComposerDraftState::Empty;

    let raw_payload = if profile.append_trailing_newline {
        std::borrow::Cow::Owned(format!("{text}\n"))
    } else {
        std::borrow::Cow::Borrowed(text)
    };
    let written_text = nexus_pty::bracketed_paste_text(&raw_payload);
    let paste = bracketed_paste(&raw_payload);
    let mut staged_paste_key_seq: Option<u64> = None;
    let staged_paste = with_raw_composer_owner_fenced(
        terminal,
        turn_state,
        before_read_input.seq,
        before_read_input.mux_viewer_seq,
        |paste_key_seq| {
            if bus.is_some() {
                let current = terminal.paste_view(profile.strategy);
                if !empty_before_paste
                    || !turn_state.recovery_idle()
                    || turn_state.submission_snapshot() != observed_submission
                    || !current.output_coherent
                    || (current.cols, current.rows) != (before_paste.cols, before_paste.rows)
                    || current.full != before_paste.full
                    || current.non_dim != before_paste.non_dim
                {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(
                        "empty composer or native readiness changed before bus paste",
                    ));
                }
            }
            if redeliver_probe.is_some() {
                let human_seq = terminal.human_seq_probe();
                let expected_seq = before_read_input.seq;
                turn_state.paste_awaits_enter(
                    &written_text,
                    Arc::new(move || human_seq() != expected_seq),
                );
            }
            turn_state.record_unsubmitted_paste(&written_text, paste_key_seq, true);
            staged_paste_key_seq = Some(paste_key_seq);
            Ok(terminal.begin_automated_delivery_write(&paste, before_read_input.mux_viewer_seq))
        },
    );
    let write_result = match staged_paste {
        Some(Ok(pending)) => match pending.wait().await {
            Ok(()) => {
                mark_raw_redelivery_paste_written();
                Ok(())
            }
            Err(
                err @ (PtyError::HumanInputInterrupted { .. } | PtyError::FencedWriteRejected(_)),
            ) => {
                if let Some(seq) = staged_paste_key_seq {
                    turn_state.retire_unsubmitted_paste_pre_entry_rejected(&written_text, seq);
                }
                Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                    "composer ownership changed before bus paste ({err})"
                )))
            }
            Err(err) => {
                mark_raw_redelivery_paste_written();
                Err(err.to_string())
            }
        },
        Some(Err(err)) => Err(err),
        None => {
            if let Some(draft) = &saved_draft {
                terminal.save_draft_for_operator(draft);
            }
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "composer ownership changed before bus paste",
            ));
        }
    };
    if let Err(paste_err) = write_result {
        if bus.is_some() {
            if let Some(draft) = saved_draft.as_deref() {
                terminal.save_draft_for_operator(draft);
            }
            return Err(paste_err);
        }
        if let Some(draft) = saved_draft.as_deref() {
            restore_saved_draft_safely(
                terminal,
                turn_state,
                profile,
                draft,
                before_read_input.seq,
                before_read_input.mux_viewer_seq,
                config,
            )
            .await;
        }
        return Err(paste_err);
    }

    if let (Some(context), Some(owner)) = (bus, bus_owner.as_deref()) {
        let result = submit_owned_bus_paste(
            terminal,
            turn_state,
            profile,
            context,
            owner,
            &written_text,
            before_read_input.seq,
            before_read_input.mux_viewer_seq,
            observed_submission,
            (before_paste.cols, before_paste.rows),
            config,
            timing,
        )
        .await;
        if let Err(error) = result {
            if let Some(draft) = saved_draft {
                terminal.save_draft_for_operator(&draft);
            }
            return Err(error);
        }
        let settle_deadline = Instant::now() + Duration::from_millis(100);
        loop {
            let (full, filtered) = terminal.draft_panes_for(profile.strategy);
            if profile.strategy.inspect_composer_draft(&full, &filtered)
                == nexus_pty::ComposerDraftState::Empty
            {
                turn_state.retire_unsubmitted_paste_on_accepted(&written_text);
                break;
            }
            if Instant::now() >= settle_deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if let Some(draft) = saved_draft {
            restore_saved_draft_safely(
                terminal,
                turn_state,
                profile,
                &draft,
                before_read_input.seq,
                before_read_input.mux_viewer_seq,
                config,
            )
            .await;
        } else {
            terminal.set_waiting_delivery_notice(None);
        }
        return Ok(());
    }

    // The operator/legacy submit path retains its existing prompt semantics.
    let remember_displaced_draft = || {
        if let Some(draft) = saved_draft.as_deref() {
            terminal.save_draft_for_operator(draft);
        }
    };
    let first_enter_recorded = AtomicBool::new(false);
    let send_enter = || async {
        let pending = with_raw_composer_owner_fenced(
            terminal,
            turn_state,
            before_read_input.seq,
            before_read_input.mux_viewer_seq,
            |_| {
                if redeliver_probe.is_some() && !first_enter_recorded.swap(true, Ordering::SeqCst) {
                    turn_state.enter_pressed(&written_text);
                    mark_raw_redelivery_enter_attempted();
                }
                terminal.begin_automated_delivery_write(b"\r", before_read_input.mux_viewer_seq)
            },
        )
        .ok_or_else(|| "composer ownership changed after bus paste".to_string())?;
        pending.wait().await.map_err(|e| e.to_string())
    };
    let (first_needle, last_needle) = headed_raw_submit_needles(&written_text);
    let commit_deadline = Instant::now() + config.paste_commit_timeout;
    let mut draft_seen = false;
    while Instant::now() < commit_deadline {
        if !turn_state.is_current() {
            remember_displaced_draft();
            return Err("native binding was replaced".into());
        }
        if input_received() {
            draft_seen = true;
            break;
        }
        if profile
            .strategy
            .contains_pasted_draft(&terminal.contents(), &first_needle, &last_needle)
        {
            turn_state.mark_unsubmitted_paste_painted(&written_text, terminal.key_seq());
            draft_seen = true;
            break;
        }
        tokio::time::sleep(config.poll_interval).await;
    }
    if !draft_seen {
        if let Some(draft) = saved_draft.as_deref() {
            restore_saved_draft_safely(
                terminal,
                turn_state,
                profile,
                draft,
                before_read_input.seq,
                before_read_input.mux_viewer_seq,
                config,
            )
            .await;
        }
        return Err(format!(
            "{} did not show the pasted turn in its composer within {}s; refusing to send Enter",
            profile.label,
            config.paste_commit_timeout.as_secs()
        ));
    }

    let mut accepted = input_received();
    if !accepted {
        tokio::time::sleep(profile.paste_settle).await;
        if !turn_state.is_current() {
            remember_displaced_draft();
            return Err("native binding was replaced".into());
        }
        if input_received() {
            accepted = true;
        } else {
            if let Err(enter_err) = send_enter().await {
                if let Some(draft) = saved_draft.as_deref() {
                    recover_draft_after_unaccepted_submit(
                        terminal,
                        turn_state,
                        profile,
                        draft,
                        &written_text,
                        &first_needle,
                        &last_needle,
                        before_read_input.seq,
                        before_read_input.mux_viewer_seq,
                        config,
                    )
                    .await;
                } else {
                    clear_unaccepted_raw_submit(
                        terminal,
                        turn_state,
                        profile,
                        &written_text,
                        &first_needle,
                        &last_needle,
                        before_read_input.seq,
                        before_read_input.mux_viewer_seq,
                        config.poll_interval,
                    )
                    .await;
                }
                return Err(enter_err);
            }
            let verify_deadline = Instant::now() + config.submit_verify_timeout;
            let mut last_enter = Instant::now();
            let mut entered_again = false;
            while Instant::now() < verify_deadline {
                tokio::time::sleep(config.poll_interval).await;
                if !turn_state.is_current() {
                    remember_displaced_draft();
                    return Err("native binding was replaced".into());
                }
                if input_received() {
                    accepted = true;
                    break;
                }
                let Some(screen) = terminal.contents_for_input() else {
                    remember_displaced_draft();
                    return Err(
                        "terminal screen evidence lost after submit; outcome is unknown".into(),
                    );
                };
                if !profile
                    .strategy
                    .contains_pasted_draft(&screen, &first_needle, &last_needle)
                {
                    accepted = true;
                    break;
                }
                // The text on the screen may be older than our Enter: press it again only once
                // the harness has painted since, and only once.
                if !entered_again
                    && last_enter.elapsed() >= config.submit_retry
                    && terminal.painted_since(last_enter + config.poll_interval)
                {
                    entered_again = true;
                    tracing::warn!(
                        target: "nexus::delivery",
                        event = "delivery.typed_again",
                        what = "enter",
                        label = profile.label,
                        "the harness has read our key and shows our text still unsent"
                    );
                    if let Err(error) = send_enter().await {
                        if let Some(draft) = saved_draft.as_deref() {
                            terminal.save_draft_for_operator(draft);
                        } else {
                            clear_unaccepted_raw_submit(
                                terminal,
                                turn_state,
                                profile,
                                &written_text,
                                &first_needle,
                                &last_needle,
                                before_read_input.seq,
                                before_read_input.mux_viewer_seq,
                                config.poll_interval,
                            )
                            .await;
                        }
                        return Err(error);
                    }
                    last_enter = Instant::now();
                }
            }
            if !accepted && !terminal.painted_since(last_enter + config.poll_interval) {
                remember_displaced_draft();
                return Err(nexus_pty::headed_delivery_uncertain_error(format!(
                    "{} has not answered since Enter; it is not known whether the input arrived, \
                     and it is not typed again",
                    profile.label
                )));
            }
        }
    }

    if !accepted {
        if let Some(draft) = saved_draft.as_deref() {
            recover_draft_after_unaccepted_submit(
                terminal,
                turn_state,
                profile,
                draft,
                &written_text,
                &first_needle,
                &last_needle,
                before_read_input.seq,
                before_read_input.mux_viewer_seq,
                config,
            )
            .await;
        } else {
            clear_unaccepted_raw_submit(
                terminal,
                turn_state,
                profile,
                &written_text,
                &first_needle,
                &last_needle,
                before_read_input.seq,
                before_read_input.mux_viewer_seq,
                config.poll_interval,
            )
            .await;
        }
        return Err(format!(
            "{} did not accept the submitted turn within {}s; draft remains visible",
            profile.label,
            config.submit_verify_timeout.as_secs()
        ));
    }

    // Gap 3 + Gap 4: strictly require verified `Empty` composer before restoring saved draft;
    // never overwrite newly typed human text, and surface an explicit notice if skipped.
    let settle_deadline = Instant::now() + Duration::from_millis(100);
    loop {
        let (full, filtered) = terminal.draft_panes_for(profile.strategy);
        if profile.strategy.inspect_composer_draft(&full, &filtered)
            == nexus_pty::ComposerDraftState::Empty
        {
            turn_state.retire_unsubmitted_paste_on_accepted(&written_text);
            break;
        }
        if Instant::now() >= settle_deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    if let Some(draft) = saved_draft {
        restore_saved_draft_safely(
            terminal,
            turn_state,
            profile,
            &draft,
            before_read_input.seq,
            before_read_input.mux_viewer_seq,
            config,
        )
        .await;
    } else {
        terminal.set_waiting_delivery_notice(None);
    }
    let _ = &writer;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn submit_owned_bus_paste(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    context: &nexus_pty::bus_paste::BusTurnContext,
    owner: &str,
    written: &str,
    human_sequence: u64,
    expected_mux_viewer_seq: u64,
    submission: u64,
    size: (u16, u16),
    config: HeadedDeliveryConfig,
    timing: BusRecoveryTiming,
) -> Result<(), String> {
    let pasted_at = Instant::now();
    let frame = || {
        if !turn_state.is_current()
            || !context.owner_matches(owner)
            || !turn_state.recovery_idle()
            || turn_state.submission_snapshot() != submission
        {
            return None;
        }
        let view = terminal.paste_view(profile.strategy);
        if (view.cols, view.rows) != size {
            return None;
        }
        let visible = profile.strategy.observe_owned_bus_paste(&view, written)?;
        Some((
            (visible.fingerprint, view.cursor_row, view.cursor_col),
            visible.initial_enter_ready,
        ))
    };
    let unchanged = || {
        terminal.human_input_snapshot().seq == human_sequence
            && turn_state.is_current()
            && turn_state.submission_snapshot() == submission
    };
    let mut stable = None;
    let mut observed_paste = None;
    let initial = loop {
        if context.was_accepted() {
            return Err("native receipt appeared before owned Enter".into());
        }
        if !unchanged() || !turn_state.recovery_idle() {
            return Err("bus composer ownership changed before initial submit".into());
        }
        match frame() {
            Some((current, initial_ready)) => {
                if observed_paste.is_none() {
                    turn_state.mark_unsubmitted_paste_painted(written, terminal.key_seq());
                }
                if observed_paste
                    .as_ref()
                    .is_some_and(|earlier| *earlier != current)
                {
                    return Err("owned bus composer redrew before initial submit".into());
                }
                observed_paste = Some(current);
                if initial_ready {
                    let since = stable.get_or_insert_with(Instant::now);
                    if since.elapsed() >= profile.paste_settle {
                        break true;
                    }
                } else {
                    stable = None;
                }
            }
            None if observed_paste.is_some() => {
                return Err("owned bus composer disappeared before initial submit".into());
            }
            None => {}
        }
        if pasted_at.elapsed() >= timing.commit {
            break false;
        }
        tokio::time::sleep(config.poll_interval).await;
    };
    let Some(witness) = observed_paste else {
        return Err("bus paste never produced a stable owned composer; no Enter sent".into());
    };
    let mut deadline = pasted_at + timing.delay;
    if initial {
        let first_enter_pending = with_raw_composer_owner_fenced(
            terminal,
            turn_state,
            human_sequence,
            expected_mux_viewer_seq,
            |_| -> Result<Option<nexus_pty::PendingAutomatedWrite>, String> {
                if context.was_accepted() {
                    return Err("native receipt appeared before owned Enter".into());
                }
                match frame() {
                    Some((current, true)) if current == witness => {}
                    Some((current, false)) if current == witness => return Ok(None),
                    _ => return Err("owned bus composer changed before initial Enter".into()),
                }
                Ok(Some(terminal.begin_automated_delivery_write(
                    b"\r",
                    expected_mux_viewer_seq,
                )))
            },
        )
        .ok_or_else(|| "bus composer owner retired before initial Enter".to_string())??;
        let first_enter_sent = match first_enter_pending {
            Some(pending) => {
                pending.wait().await.map_err(|e| e.to_string())?;
                true
            }
            None => false,
        };
        if first_enter_sent {
            deadline = Instant::now() + timing.delay;
        }
    }

    let mut recovery_eligible = true;
    loop {
        if context.was_accepted() {
            return Ok(());
        }
        if !turn_state.is_current() || terminal.human_input_snapshot().seq != human_sequence {
            return Err("composer owner changed without the exact bus receipt".into());
        }
        // A clear or an unrelated redraw cannot renew permission to type.
        recovery_eligible &= frame().is_some_and(|(current, _)| current == witness);
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(config.poll_interval).await;
    }
    if !recovery_eligible {
        return Err(
            "native bus receipt missing after composer changed; no recovery key sent".into(),
        );
    }
    recover_owned_bus_paste(
        terminal,
        turn_state,
        profile,
        context,
        &witness,
        written,
        submission,
        human_sequence,
        expected_mux_viewer_seq,
        size.0,
        size.1,
        timing.verify,
        config.poll_interval,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn recover_owned_bus_paste(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    context: &nexus_pty::bus_paste::BusTurnContext,
    witness: &(String, u16, u16),
    written: &str,
    submission: u64,
    human_sequence: u64,
    expected_mux_viewer_seq: u64,
    cols: u16,
    rows: u16,
    verify_timeout: Duration,
    poll: Duration,
) -> Result<(), String> {
    use nexus_pty::bus_paste::{BusPasteAttempt, BusPasteOutcome};
    if context.was_accepted() {
        return Ok(());
    }
    let Some(owner) = turn_state.recovery_owner() else {
        return Err(
            "bus paste recovery has no captured native owner; automatic input stopped".into(),
        );
    };
    let Some(reporter) = context.recovery.as_ref() else {
        return Err("bus paste recovery journal unavailable; automatic input stopped".into());
    };
    let evidence_matches = || {
        if !turn_state.is_current()
            || !context.has_receipt_probe()
            || !context.owner_matches(&owner)
            || !turn_state.recovery_idle()
            || turn_state.submission_snapshot() != submission
            || terminal.human_input_snapshot().seq != human_sequence
        {
            return false;
        }
        let view = terminal.paste_view(profile.strategy);
        view.cols == cols
            && view.rows == rows
            && (view.cursor_row, view.cursor_col) == (witness.1, witness.2)
            && profile
                .strategy
                .owned_bus_paste_for_recovery(&view, written)
                .as_deref()
                == Some(witness.0.as_str())
    };
    if !evidence_matches() {
        return Err("bus paste recovery evidence changed or native input is not verified idle; automatic input stopped".into());
    }
    let attempt = BusPasteAttempt {
        recipient: context.recipient.clone(),
        message_ids: context.message_ids.clone(),
        owner,
        human_sequence,
        cols,
        rows,
        at_ms: nexus_common::now(),
    };
    // Record-before-key. A duplicate/capacity/storage error leaves the once-only action refused.
    reporter.claim(&attempt).await?;
    enum WriteResult {
        NotNeeded,
        Aborted,
        Pending(nexus_pty::PendingAutomatedWrite),
    }
    let result = with_raw_composer_owner_fenced(
        terminal,
        turn_state,
        human_sequence,
        expected_mux_viewer_seq,
        |_| {
            if context.was_accepted() {
                return WriteResult::NotNeeded;
            }
            // Do not re-acquire the input-generation mutex held by with_raw_composer_owner_fenced.
            let view = terminal.paste_view(profile.strategy);
            if !turn_state.recovery_idle()
                || !context.owner_matches(&attempt.owner)
                || view.cols != cols
                || view.rows != rows
                || turn_state.submission_snapshot() != submission
                || (view.cursor_row, view.cursor_col) != (witness.1, witness.2)
                || profile
                    .strategy
                    .owned_bus_paste_for_recovery(&view, written)
                    .as_deref()
                    != Some(witness.0.as_str())
            {
                return WriteResult::Aborted;
            }
            WriteResult::Pending(
                terminal.begin_automated_delivery_write(b"\r", expected_mux_viewer_seq),
            )
        },
    )
    .unwrap_or(WriteResult::Aborted);
    match result {
        WriteResult::NotNeeded => {
            reporter
                .outcome(&attempt, BusPasteOutcome::NotNeeded)
                .await?;
            return Ok(());
        }
        WriteResult::Aborted => {
            reporter.outcome(&attempt, BusPasteOutcome::Aborted).await?;
            return Err(
                "owned bus paste changed while recording recovery; no recovery key sent".into(),
            );
        }
        WriteResult::Pending(pending) => match pending.wait().await {
            Ok(()) => {}
            Err(PtyError::HumanInputInterrupted { .. } | PtyError::FencedWriteRejected(_)) => {
                reporter.outcome(&attempt, BusPasteOutcome::Aborted).await?;
                return Err(
                    "owned bus paste changed at mux-host before Enter; no recovery key sent".into(),
                );
            }
            Err(_) => {
                let _ = reporter.outcome(&attempt, BusPasteOutcome::Uncertain).await;
                return Err(
                    "automatic Enter write outcome is uncertain; further input stopped".into(),
                );
            }
        },
    }
    tracing::info!(recipient=%attempt.recipient.0, message_ids=?attempt.message_ids,
        owner=%attempt.owner, at_ms=attempt.at_ms, "one automatic Enter written for owned bus paste");
    reporter
        .outcome(&attempt, BusPasteOutcome::EnterSent)
        .await?;
    let deadline = Instant::now() + verify_timeout;
    loop {
        if context.was_accepted() {
            reporter
                .outcome(&attempt, BusPasteOutcome::Accepted)
                .await?;
            return Ok(());
        }
        if !turn_state.is_current()
            || terminal.human_input_snapshot().seq != human_sequence
            || Instant::now() >= deadline
        {
            reporter
                .outcome(&attempt, BusPasteOutcome::Uncertain)
                .await?;
            return Err("one automatic Enter did not confirm this input's native acceptance; further input stopped and operator notification is owed".into());
        }
        tokio::time::sleep(poll).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn clear_unaccepted_raw_submit(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    written_bus: &str,
    first_needle: &str,
    last_needle: &str,
    expected_human_seq: u64,
    expected_mux_viewer_seq: u64,
    poll_interval: Duration,
) {
    if turn_state.is_current()
        && terminal.human_input_snapshot().seq == expected_human_seq
        && terminal.human_input_snapshot().mux_viewer_seq == expected_mux_viewer_seq
    {
        let (full, filtered) = terminal.draft_panes_for(profile.strategy);
        let visible_paste = profile
            .strategy
            .composer_ink_for_paste(&full, &filtered, written_bus)
            == nexus_pty::ComposerInk::Ink
            || profile
                .strategy
                .contains_pasted_draft(&full, first_needle, last_needle);
        if visible_paste {
            turn_state.mark_unsubmitted_paste_painted(written_bus, terminal.key_seq());
            let _ = clear_headed_raw_composer(
                terminal,
                turn_state,
                profile,
                written_bus,
                expected_human_seq,
                expected_mux_viewer_seq,
                poll_interval,
            )
            .await;
        }
        let (full, filtered) = terminal.draft_panes_for(profile.strategy);
        if profile.strategy.inspect_composer_draft(&full, &filtered)
            == nexus_pty::ComposerDraftState::Empty
        {
            turn_state
                .retire_unsubmitted_paste_if_painted_and_matches(written_bus, terminal.key_seq());
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn recover_draft_after_unaccepted_submit(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    saved_draft: &str,
    written_bus: &str,
    first_needle: &str,
    last_needle: &str,
    expected_human_seq: u64,
    expected_mux_viewer_seq: u64,
    config: HeadedDeliveryConfig,
) {
    clear_unaccepted_raw_submit(
        terminal,
        turn_state,
        profile,
        written_bus,
        first_needle,
        last_needle,
        expected_human_seq,
        expected_mux_viewer_seq,
        config.poll_interval,
    )
    .await;
    restore_saved_draft_safely(
        terminal,
        turn_state,
        profile,
        saved_draft,
        expected_human_seq,
        expected_mux_viewer_seq,
        config,
    )
    .await;
}

async fn restore_saved_draft_safely(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    draft: &str,
    expected_human_seq: u64,
    expected_mux_viewer_seq: u64,
    config: HeadedDeliveryConfig,
) {
    let deadline = Instant::now() + config.restore_empty_timeout;
    while Instant::now() < deadline {
        let snap = terminal.human_input_snapshot();
        if !turn_state.is_current()
            || snap.seq != expected_human_seq
            || snap.mux_viewer_seq != expected_mux_viewer_seq
        {
            break;
        }
        let (full, filtered) = terminal.draft_panes_for(profile.strategy);
        if profile.strategy.inspect_composer_draft(&full, &filtered)
            == nexus_pty::ComposerDraftState::Empty
        {
            let paste = bracketed_paste(draft);
            if let Some(pending) = with_raw_composer_owner_fenced(
                terminal,
                turn_state,
                expected_human_seq,
                expected_mux_viewer_seq,
                |_| terminal.begin_automated_delivery_write(&paste, expected_mux_viewer_seq),
            ) {
                if pending.wait().await.is_ok() {
                    terminal.set_waiting_delivery_notice(None);
                    return;
                }
            }
            break;
        }
        tokio::time::sleep(config.poll_interval).await;
    }

    terminal.save_draft_for_operator(draft);
}

fn acquire_raw_write_lane<'a>(
    terminal: &ScreenModelBackend,
    turn_state: &'a dyn HeadedTurnState,
) -> Option<std::sync::MutexGuard<'a, ()>> {
    // Retirement takes this lane before revoking the binding. Keep it through
    // the synchronous writer, which may itself wait for the PTY.
    let owner = loop {
        let owner = turn_state.raw_write_lane().lock().unwrap();
        // The interrupt key is written under this lane: once it is ours and the gap after the
        // last Escape is over, no Escape can land right before our key (Escape + Enter is
        // Meta+Enter). The gap is waited out with the lane released.
        match terminal.daemon_keys_quiet_remaining() {
            None => break owner,
            Some(left) => {
                drop(owner);
                std::thread::sleep(left);
            }
        }
    };
    (turn_state.is_current() && terminal.input_screen_available()).then_some(owner)
}

fn with_raw_composer_owner<T>(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    expected_seq: u64,
    action: impl FnOnce() -> T,
) -> Option<T> {
    let _owner = acquire_raw_write_lane(terminal, turn_state)?;
    terminal.with_input_generation(expected_seq, action)
}

fn with_raw_composer_owner_fenced<T>(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    expected_seq: u64,
    expected_mux_viewer_seq: u64,
    action: impl FnOnce(u64) -> T,
) -> Option<T> {
    let _owner = acquire_raw_write_lane(terminal, turn_state)?;
    terminal.with_input_generation_and_mux_seq_with_key_seq(
        expected_seq,
        expected_mux_viewer_seq,
        action,
    )
}

async fn clear_headed_raw_composer(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    draft: &str,
    expected_human_seq: u64,
    expected_mux_viewer_seq: u64,
    poll_interval: Duration,
) -> Result<(), String> {
    clear_headed_raw_composer_tracked(
        terminal,
        turn_state,
        profile,
        draft,
        expected_human_seq,
        expected_mux_viewer_seq,
        poll_interval,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn clear_headed_raw_composer_tracked(
    terminal: &ScreenModelBackend,
    turn_state: &dyn HeadedTurnState,
    profile: HeadedComposerProfile,
    draft: &str,
    expected_human_seq: u64,
    expected_mux_viewer_seq: u64,
    poll_interval: Duration,
    on_destructive_write: Option<&(dyn Fn() + Sync)>,
) -> Result<(), String> {
    let lines = draft.lines().count().max(1);
    let max_steps = (lines * 4).max(12);
    let mut stall_deadline = Instant::now() + Duration::from_secs(2);
    let hard_deadline = Instant::now()
        + Duration::from_secs(15)
            .max(Duration::from_millis((lines as u64).saturating_mul(500)))
            .min(Duration::from_secs(30));
    let raw_progress_metrics = || {
        let (full, _) = terminal.draft_panes_for(profile.strategy);
        profile.strategy.composer_content_metrics(&full)
    };
    let mut best_metrics = raw_progress_metrics();
    let lost_owner = || {
        nexus_pty::headed_pre_entry_deferred_error("composer ownership changed before bus paste")
    };
    let write_key = |key: &'static [u8]| async move {
        let pending = with_raw_composer_owner_fenced(
            terminal,
            turn_state,
            expected_human_seq,
            expected_mux_viewer_seq,
            |_| {
                if key != [0x01] {
                    if let Some(cb) = on_destructive_write {
                        cb();
                    }
                }
                terminal.begin_automated_delivery_write(key, expected_mux_viewer_seq)
            },
        )
        .ok_or_else(lost_owner)?;
        pending.wait().await.map_err(|err| match err {
            PtyError::HumanInputInterrupted { .. } | PtyError::FencedWriteRejected(_) => {
                lost_owner()
            }
            other => other.to_string(),
        })
    };
    let is_empty = || {
        let (full, filtered) = terminal.draft_panes_for(profile.strategy);
        let empty = profile.strategy.inspect_composer_draft(&full, &filtered)
            == nexus_pty::ComposerDraftState::Empty;
        with_raw_composer_owner(terminal, turn_state, expected_human_seq, || empty)
            .ok_or_else(lost_owner)
    };
    for _ in 0..max_steps {
        if is_empty()? {
            return Ok(());
        }
        write_key(&[0x01]).await?;
        tokio::time::sleep(profile.paste_settle).await;
        write_key(&[0x0b]).await?;
        tokio::time::sleep(poll_interval).await;
        if is_empty()? {
            return Ok(());
        }
        write_key(&[0x15]).await?;
        write_key(&[0x7f]).await?;
        if let Some((cur_lines, cur_chars)) = raw_progress_metrics() {
            let shrunk = best_metrics.is_none_or(|(prev_lines, prev_chars)| {
                cur_lines < prev_lines || cur_chars < prev_chars
            });
            if shrunk {
                best_metrics = Some((cur_lines, cur_chars));
                stall_deadline = Instant::now() + Duration::from_secs(2);
            }
        }
        let now = Instant::now();
        if now >= stall_deadline || now >= hard_deadline {
            break;
        }
        tokio::time::sleep(poll_interval).await;
    }
    if is_empty()? {
        Ok(())
    } else {
        Err(format!(
            "{} could not cleanly clear saved draft before bus delivery; aborting paste",
            profile.label
        ))
    }
}

fn headed_raw_submit_needles(written: &str) -> (String, String) {
    let normalized = written.replace("\r\n", "\n").replace('\r', "\n");
    let first = normalized
        .lines()
        .filter_map(|line| {
            let cut = line
                .char_indices()
                .find(|(_, ch)| ch.is_control())
                .map(|(idx, _)| idx)
                .unwrap_or(line.len());
            let trimmed = line[..cut].trim();
            (!trimmed.is_empty()).then(|| trimmed.chars().take(32).collect::<String>())
        })
        .next()
        .unwrap_or_default();
    let last = normalized
        .lines()
        .rev()
        .filter_map(|line| {
            let tail = line
                .rsplit(|ch: char| ch.is_control())
                .find(|segment| !segment.trim().is_empty())?
                .trim();
            let chars: Vec<char> = tail.chars().collect();
            Some(
                chars[chars.len().saturating_sub(32)..]
                    .iter()
                    .collect::<String>(),
            )
        })
        .next()
        .unwrap_or_default();
    (first, last)
}

/// Classify screen-model health for headed terminal inputs without false-positiving on active
/// human interaction or question/approval dialogs that temporarily hide the composer border.
pub(super) fn screen_model_input_health(terminal: &ScreenModelBackend) -> nexus_pty::InputHealth {
    if terminal.input_screen_available() {
        return nexus_pty::InputHealth::Healthy;
    }
    if terminal
        .human_input_snapshot()
        .last_input_at
        .is_some_and(|at| at.elapsed() < Duration::from_secs(60))
        || terminal.waiting_delivery_notice().is_some()
    {
        return nexus_pty::InputHealth::Healthy;
    }
    nexus_pty::InputHealth::Unresponsive("terminal screen model is unavailable for input".into())
}

/// Positive prompt/queue readiness check for headed TUI backends (T-1864).
///
/// Distinct from [`screen_model_input_health`]: requires positive evidence of an interactive
/// composer or valid busy queue tray with zero blocking dialogs. Unavailable/incoherent screens
/// return `PromptReadiness::Unknown` so callers report truth without destructively cycling a
/// healthy owner.
pub(crate) fn screen_model_prompt_readiness(
    terminal: &ScreenModelBackend,
    strategy: TuiSubmitStrategy,
) -> nexus_pty::PromptReadiness {
    let view = terminal.paste_view(strategy);
    if !view.output_coherent {
        return nexus_pty::PromptReadiness::Unknown("terminal_screen_unavailable".into());
    }
    if let Some(hit) = strategy.detect_quota_exhausted(&view.full) {
        let detail = match hit.reset_at {
            Some(reset) => format!("quota_exhausted:resets={reset}"),
            None => "quota_exhausted".to_string(),
        };
        return nexus_pty::PromptReadiness::NotReady(detail);
    }
    if let Some(dialog) = strategy.blocking_dialog(&view.full) {
        return nexus_pty::PromptReadiness::NotReady(format!("blocking_dialog:{dialog}"));
    }
    if strategy.prompt_or_busy_queue_ready(&view.full) {
        return nexus_pty::PromptReadiness::Ready;
    }
    nexus_pty::PromptReadiness::NotReady("no_prompt_anchor".into())
}

/// Raw-PTY Claude input with the same draft-preservation and verified-submit contract as the tmux
/// driver. The daemon-owned screen model is the terminal emulator, so this remains reliable
/// without a human attachment.
struct ClaudeRawPtyInput {
    input: Arc<dyn HarnessInput>,
    terminal: Arc<ScreenModelBackend>,
    completion: Arc<ClaudeTurnCompletion>,
}

#[async_trait]
impl HarnessInput for ClaudeRawPtyInput {
    async fn send_bus_turn(
        &self,
        text: &str,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        if context.has_receipt_probe()
            && !context.owner_matches(&self.completion.owner_id().to_string())
        {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "bus input owner does not match the captured terminal",
            ));
        }
        // A queued bus turn is accepted for scheduling; the caller waits for its hook.
        self.deliver(
            text,
            &|| context.was_accepted(),
            true,
            true,
            nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(text),
        )
        .await
        .map(|_| ())
    }

    fn slash_command_surface(&self) -> nexus_pty::CommandSurface {
        let Some((full, non_dim)) = self
            .terminal
            .draft_panes_for_input(TuiSubmitStrategy::Claude)
        else {
            return nexus_pty::CommandSurface::Other;
        };
        let inspected = match TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &non_dim) {
            nexus_pty::ComposerDraftState::Empty => Some(String::new()),
            nexus_pty::ComposerDraftState::Readable(text) => Some(text),
            nexus_pty::ComposerDraftState::Uncertain(_) => None,
        };
        nexus_pty::command_surface_with_draft(&full, inspected.as_deref())
    }

    fn begin_checked_slash_command_step(
        &self,
        command: &str,
        step: nexus_pty::SlashCommandStep,
        expected_human_seq: Option<u64>,
        expected_mux_viewer_seq: u64,
        admit: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<Option<nexus_pty::PendingAutomatedWrite>, String> {
        self.begin_checked_slash_command_step_with_hints(
            command,
            &[],
            step,
            expected_human_seq,
            expected_mux_viewer_seq,
            admit,
        )
    }

    fn begin_checked_slash_command_step_with_hints(
        &self,
        command: &str,
        hints: &[String],
        step: nexus_pty::SlashCommandStep,
        expected_human_seq: Option<u64>,
        expected_mux_viewer_seq: u64,
        admit: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<Option<nexus_pty::PendingAutomatedWrite>, String> {
        let _keys = self.terminal.lock_key_fence();
        let Some((full, non_dim)) = self
            .terminal
            .draft_panes_for_input(TuiSubmitStrategy::Claude)
        else {
            return Ok(None);
        };
        let inspected = match TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &non_dim) {
            nexus_pty::ComposerDraftState::Empty => Some(String::new()),
            nexus_pty::ComposerDraftState::Readable(text) => Some(text),
            nexus_pty::ComposerDraftState::Uncertain(_) => None,
        };
        let expected_seq =
            expected_human_seq.unwrap_or_else(|| self.terminal.human_input_snapshot().seq);
        self.terminal
            .with_input_generation_and_mux_seq(expected_seq, expected_mux_viewer_seq, || {
                let mut pending = None;
                let matched = step.write_if_matching_with_draft(
                    &full,
                    inspected.as_deref(),
                    command,
                    hints,
                    |bytes| {
                        admit()?;
                        pending = Some(
                            self.terminal
                                .begin_automated_fenced_write(bytes, expected_mux_viewer_seq),
                        );
                        Ok(())
                    },
                )?;
                Ok(matched.then(|| pending.expect("write_if_matching_with_draft writes on match")))
            })
            .unwrap_or(Ok(None))
    }

    async fn checked_slash_command_step_with_hints(
        &self,
        command: &str,
        hints: &[String],
        step: nexus_pty::SlashCommandStep,
        admit: &mut (dyn FnMut() -> Result<(), String> + Send),
    ) -> Result<bool, String> {
        let snapshot = self.terminal.human_input_snapshot();
        let Some(pending) = self.begin_checked_slash_command_step_with_hints(
            command,
            hints,
            step,
            Some(snapshot.seq),
            snapshot.mux_viewer_seq,
            &mut || admit(),
        )?
        else {
            return Ok(false);
        };
        pending
            .wait()
            .await
            .map(|()| true)
            .map_err(|err| err.to_string())
    }

    async fn send_turn(&self, text: &str) -> Result<(), String> {
        // Legacy idle-turn contract (`send_turn`, `/compact`): unchanged composer driver.
        write_headed_raw_prompt(
            self.input.as_ref(),
            self.terminal.as_ref(),
            self.completion.as_ref(),
            Self::COMPOSER_PROFILE,
            text,
            false,
        )
        .await
    }

    fn submitted_text<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        nexus_pty::bracketed_paste_text(text)
    }

    fn operator_prompt_screen(&self) -> Option<&ScreenModelBackend> {
        Some(&self.terminal)
    }

    async fn submit_prompt(&self, text: &str) -> Result<(), String> {
        let before = self.completion.submission_snapshot();
        let completion = self.completion.clone();
        self.deliver(
            text,
            &move || completion.submission_snapshot() > before,
            false,
            false,
            nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
        )
        .await
        .map(|_| ())
    }

    async fn submit_prompt_with_receipt(
        &self,
        text: &str,
        accepted: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        Ok(admission(
            self.deliver(
                text,
                accepted,
                true,
                false,
                nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
            )
            .await?,
        ))
    }

    async fn submit_bus_prompt_with_receipt(
        &self,
        text: &str,
        accepted: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        Ok(admission(
            self.deliver(
                text,
                accepted,
                true,
                true,
                nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(text),
            )
            .await?,
        ))
    }

    async fn send_queued_now(&self) -> Result<bool, String> {
        wait_daemon_keys_quiet(&self.terminal).await;
        claude_send_queued_now_async(&self.terminal, self.completion.as_ref()).await
    }

    fn supports_background_active_task(&self) -> bool {
        true
    }

    async fn background_active_task(&self) -> Result<bool, String> {
        wait_daemon_keys_quiet(&self.terminal).await;
        fenced_background_task_key(&self.terminal, self.completion.as_ref()).await
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        // Send Escape (0x1b) rather than raw Ctrl+C (0x03) so interrupting an active Claude turn
        // never arms or triggers Claude Code's "Press Ctrl-C again to exit" path (T-219).
        let pre_write_key_seq =
            fenced_interrupt_key_async(&self.terminal, self.completion.as_ref()).await?;
        self.completion
            .mark_interrupted_on_stop(Some(pre_write_key_seq));
        Ok(())
    }

    async fn compact(&self) -> Result<(), String> {
        self.send_turn("/compact").await
    }

    async fn compact_with_instructions(
        &self,
        instructions: Option<&str>,
    ) -> Result<nexus_pty::HeadedCompactOutcome, String> {
        let cmd = format_claude_compact_command(instructions);
        self.send_turn(&cmd).await?;
        Ok(nexus_pty::HeadedCompactOutcome::Started {
            evidence: "command-sent".into(),
        })
    }

    fn is_alive(&self) -> bool {
        self.input.is_alive()
    }

    fn check_input_health(&self) -> nexus_pty::InputHealth {
        match self.input.check_input_health() {
            nexus_pty::InputHealth::Healthy => screen_model_input_health(&self.terminal),
            other => other,
        }
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        match self.input.check_input_health() {
            nexus_pty::InputHealth::Healthy => {
                screen_model_prompt_readiness(&self.terminal, TuiSubmitStrategy::Claude)
            }
            nexus_pty::InputHealth::Dead => {
                nexus_pty::PromptReadiness::NotReady("backend_dead".into())
            }
            nexus_pty::InputHealth::Unresponsive(reason) => {
                nexus_pty::PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}

impl ClaudeRawPtyInput {
    const COMPOSER_PROFILE: HeadedComposerProfile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Claude,
        append_trailing_newline: true,
        paste_settle: CLAUDE_RAW_PASTE_SETTLE,
        label: "headed raw PTY",
    };

    async fn deliver(
        &self,
        text: &str,
        accepted: &(dyn Fn() -> bool + Sync),
        native_queue: bool,
        yields_to_operator: bool,
        receipt_kind: nexus_common::input_receipt::InputReceiptKind,
    ) -> Result<headed_delivery::Delivered, String> {
        headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: self.input.as_ref(),
                terminal: self.terminal.as_ref(),
                owner: self.completion.as_ref(),
                strategy: Self::COMPOSER_PROFILE.strategy,
                append_trailing_newline: Self::COMPOSER_PROFILE.append_trailing_newline,
                label: Self::COMPOSER_PROFILE.label,
                yields_to_operator,
            },
            text,
            &headed_delivery::DeliveryEvidence {
                accepted,
                native_queue,
                receipt_kind,
            },
            headed_delivery::DeliveryTiming {
                paste_settle: Self::COMPOSER_PROFILE.paste_settle,
                ..Default::default()
            },
        )
        .await
    }
}

/// How the composer driver confirmed a prompt, as an operator-prompt admission.
fn admission(delivered: headed_delivery::Delivered) -> nexus_contracts::OperatorPromptAdmission {
    match delivered {
        headed_delivery::Delivered::Accepted => nexus_contracts::OperatorPromptAdmission::Submitted,
        headed_delivery::Delivered::Queued => {
            nexus_contracts::OperatorPromptAdmission::NativeQueued
        }
    }
}

const STOP_QUEUE_CONTINUATION_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_QUEUE_CONTINUATION_POLL: Duration = Duration::from_millis(25);
const PRE_ASSISTANT_STOP_RECONCILE_TIMEOUT: Duration = Duration::from_secs(5);

fn claude_composer_matches_open_prompt(prompt: Option<&str>, draft: &str) -> bool {
    prompt.is_some_and(|prompt| {
        nexus_harness_claude::native::input_recovery::matches_interrupted_composer_text(
            prompt, draft,
        )
    })
}

async fn reconcile_claude_pre_assistant_stop(
    input: Arc<dyn HarnessInput>,
    completion: Arc<ClaudeTurnCompletion>,
    open: crate::daemon::claude_native_forwarder::ClaudeOpenTurnStopSnapshot,
    pre_stop_human: nexus_pty::HumanInputSnapshot,
    pre_stop_key_seq: u64,
) {
    let _ = tokio::time::timeout(PRE_ASSISTANT_STOP_RECONCILE_TIMEOUT, async {
        loop {
            let Some(terminal) = input.operator_prompt_screen() else {
                return;
            };
            let current_human = terminal.human_input_snapshot();
            if !input.is_alive()
                || !completion.has_open_turn_at(open.end_offset)
                || terminal.key_seq() != pre_stop_key_seq
                || current_human.seq != pre_stop_human.seq
                || current_human.mux_viewer_seq != pre_stop_human.mux_viewer_seq
            {
                return;
            }
            let (full_screen, non_dim) =
                terminal.draft_panes_for(ClaudeRawPtyInput::COMPOSER_PROFILE.strategy);
            if ClaudeRawPtyInput::COMPOSER_PROFILE
                .strategy
                .claude_footer_shows_interrupt_hint(&full_screen)
                == Some(false)
            {
                // Only the captured open prompt's own text returning to the composer is evidence
                // that this Stop ended it. A different tracked input (for example a natively
                // queued prompt Escape moved into the composer) or an opaque paste placeholder
                // is not proof about the foreground prompt.
                let returned = match ClaudeRawPtyInput::COMPOSER_PROFILE
                    .strategy
                    .inspect_composer_draft(&full_screen, &non_dim)
                {
                    nexus_pty::ComposerDraftState::Readable(draft) => {
                        claude_composer_matches_open_prompt(open.prompt.as_deref(), &draft)
                    }
                    _ => false,
                };
                if returned {
                    let after_human = terminal.human_input_snapshot();
                    if terminal.key_seq() == pre_stop_key_seq
                        && after_human.seq == pre_stop_human.seq
                        && after_human.mux_viewer_seq == pre_stop_human.mux_viewer_seq
                    {
                        completion.close_interrupted_open_turn_returned_to_composer(&open);
                    }
                    return;
                }
            }
            tokio::time::sleep(STOP_QUEUE_CONTINUATION_POLL).await;
        }
    })
    .await;
}

/// A Stop may act only on one literal, positively owned native queue row. The same coherent
/// view supplies the empty composer and queue snapshot; collapsed previews are insufficient.
fn capture_claude_stop_queue(
    terminal: &ScreenModelBackend,
    completion: &ClaudeTurnCompletion,
) -> Option<(ClaudeStopQueueInput, nexus_pty::HumanInputSnapshot)> {
    let _raw = completion.raw_write_lane.lock().unwrap();
    let _keys = terminal.lock_key_fence();
    let human = terminal.human_input_snapshot();
    if completion.question_open() || !completion.model_switch_quiet() {
        return None;
    }
    let screen = terminal.stop_queue_admission_screen(ClaudeRawPtyInput::COMPOSER_PROFILE.strategy)?;
    let row = nexus_harness_claude::native::input_recovery::StopQueuePolicy.capture(&screen)?;
    // The receipt's original key probe reads the tracker: evaluate it before taking that
    // tracker's generation lock, then seal the captured pre-Stop watermark below.
    let captured = completion.capture_stop_queue_input(&row)?;
    terminal
        .with_input_generation_and_mux_seq(human.seq, human.mux_viewer_seq, || (captured, human))
}

/// No generic Enter: exact returned literal input, or the unchanged captured native queue.
/// Empty/self-drained, edited, collapsed, dialog and unreadable states produce no key.

fn claude_stop_queue_view(
    terminal: &ScreenModelBackend,
    text: &str,
    queue_row: &str,
) -> StopQueueView {
    let screen = terminal
        .stop_queue_continuation_screen(ClaudeRawPtyInput::COMPOSER_PROFILE.strategy, text);
    nexus_harness_claude::native::input_recovery::StopQueuePolicy.continuation(
        &screen,
        text,
        queue_row,
    )
}

async fn continue_claude_stop_queue(
    input: Arc<dyn HarnessInput>,
    completion: Arc<ClaudeTurnCompletion>,
    captured: ClaudeStopQueueInput,
    human: nexus_pty::HumanInputSnapshot,
) {
    let result = tokio::time::timeout(STOP_QUEUE_CONTINUATION_TIMEOUT, async {
        loop {
            let Some(terminal) = input.operator_prompt_screen() else {
                return;
            };
            let current_human = terminal.human_input_snapshot();
            if !input.is_alive()
                || !completion.stop_queue_input_pending(&captured)
                || completion.question_open()
                || current_human.seq != human.seq
                || current_human.mux_viewer_seq != human.mux_viewer_seq
            {
                return;
            }
            match claude_stop_queue_view(terminal, &captured.text, &captured.queue_row) {
                StopQueueView::Refuse => return,
                StopQueueView::WaitForRedraw => {
                    tokio::time::sleep(STOP_QUEUE_CONTINUATION_POLL).await;
                    continue;
                }
                StopQueueView::Ready(_) => {}
            }
            let Some(_input_lane) = completion.try_lock_operator_input() else {
                tokio::time::sleep(STOP_QUEUE_CONTINUATION_POLL).await;
                continue;
            };
            let mut refused = false;
            let pending =
                {
                    let _raw = completion.raw_write_lane.lock().unwrap();
                    let _keys = terminal.lock_key_fence();
                    if completion.question_open() {
                        refused = true;
                        None
                    } else if terminal.daemon_keys_quiet_remaining().is_some() {
                        None
                    } else {
                        // Native fact/receipt locks precede the human-input tracker lock, matching
                        // forwarder receipt probes; the input generation lock is the leaf fence.
                        completion.with_stopped_queue_input(&captured, || {
                            terminal
                                .with_input_generation_and_mux_seq(
                                    human.seq,
                                    human.mux_viewer_seq,
                                    || {
                                        let key = match claude_stop_queue_view(
                                            terminal,
                                            &captured.text,
                                            &captured.queue_row,
                                        ) {
                                            StopQueueView::Ready(key) => key,
                                            StopQueueView::WaitForRedraw => return None,
                                            StopQueueView::Refuse => {
                                                refused = true;
                                                return None;
                                            }
                                        };
                                        Some(terminal.begin_automated_fenced_write(
                                            key,
                                            human.mux_viewer_seq,
                                        ))
                                    },
                                )
                                .flatten()
                        })
                    }
                };
            if refused {
                return;
            }
            if let Some(pending) = pending {
                // The original native registration remains authoritative; never paste, register
                // again or retry an uncertain key. Its existing observer credits acceptance.
                if let Err(error) = pending.wait().await {
                    tracing::warn!(%error, "Stop queue continuation key outcome unknown");
                }
                return;
            }
            drop(_input_lane);
            tokio::time::sleep(STOP_QUEUE_CONTINUATION_POLL).await;
        }
    })
    .await;
    if result.is_err() {
        tracing::debug!("Stop queue continuation expired; original receipt remains pending");
    }
}

/// The interrupt key (Escape) for a headed Claude or agy terminal, written under the raw write
/// lane and the key fence: never between a delivery's check and its own key, never interleaved
/// with an attached keystroke. It needs no input lane, so a delivery holding the lane (its paste
/// waiting behind a question, the operator's typing or an unreadable composer) never delays it.
///
/// The same backend writer and fences on raw PTY and tmux (where the lone Escape becomes
/// `send-keys Escape`). After it no daemon key goes to this terminal for [`INTERRUPT_KEY_GAP`], so
/// Escape is always read as its own key: a delivery's next key (Enter, a paste) never follows it
/// in the same chunk, which Claude would read as Meta+Enter or a mangled paste.
fn fenced_interrupt_key(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<(), String> {
    let writer = terminal.attach().writer;
    let _lane = owner.raw_write_lane().lock().unwrap();
    let _keys = terminal.lock_key_fence();
    if !owner.is_current() {
        return Err("native binding was replaced".into());
    }
    terminal.quiet_daemon_keys_for(INTERRUPT_KEY_GAP);
    writer.write_bytes(&[0x1b])?;
    terminal.quiet_daemon_keys_for(INTERRUPT_KEY_GAP);
    Ok(())
}

/// Async daemon-mediated Escape interrupt for headed Claude/agy sessions.
///
/// Uses `begin_automated_delivery_write` under the raw write lane, key fence, and
/// `owner.is_current()` check: `v2` mux hosts still enforce strict `ClientFrame::FencedInput`
/// with zero legacy fallback, while adopted `v1` mux hosts deliver Escape over daemon-fenced
/// `ClientFrame::Input` so Lens Stop works on retained `v1` sessions until restart upgrades to `v2`.
async fn fenced_interrupt_key_async(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<u64, String> {
    let (pending, pre_write_key_seq) = {
        let _lane = owner.raw_write_lane().lock().unwrap();
        let _keys = terminal.lock_key_fence();
        if !owner.is_current() {
            return Err("native binding was replaced".into());
        }
        let expected_mux_viewer_seq = terminal.human_input_snapshot().mux_viewer_seq;
        let pre_write_key_seq = terminal.key_seq();
        terminal.quiet_daemon_keys_for(INTERRUPT_KEY_GAP);
        let pending = terminal.begin_automated_delivery_write(&[0x1b], expected_mux_viewer_seq);
        (pending, pre_write_key_seq)
    };
    pending.wait().await.map_err(|e| e.to_string())?;
    super::app::stop_observation::record_interrupt_write();
    terminal.quiet_daemon_keys_for(INTERRUPT_KEY_GAP);
    Ok(pre_write_key_seq)
}

/// Enqueue Ctrl+B under the raw write lane and key fence while the binding is current and
/// the turn is open. The mux host rejects the write if viewer input advanced in the meantime.
async fn fenced_background_task_key(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<bool, String> {
    let pending = {
        let _lane = owner.raw_write_lane().lock().unwrap();
        let _keys = terminal.lock_key_fence();
        let expected_mux_viewer_seq = terminal.human_input_snapshot().mux_viewer_seq;
        if !owner.is_current() {
            return Err("native binding was replaced".into());
        }
        if !owner.has_open_turn() {
            return Ok(false);
        }
        terminal.begin_automated_fenced_write(&[0x02], expected_mux_viewer_seq)
    };
    pending.wait().await.map_err(|e| e.to_string())?;
    Ok(true)
}

/// No daemon key follows the interrupt key sooner than this.
pub(crate) const INTERRUPT_KEY_GAP: Duration = Duration::from_millis(120);
/// Post-Stop grace while awaiting native `.jsonl` acceptance for an in-flight operator prompt.
const STOP_INTERRUPT_ACCEPTANCE_GRACE: Duration = Duration::from_millis(450);

/// Wait out the gap after an interrupt key before a daemon key ([`INTERRUPT_KEY_GAP`]).
async fn wait_daemon_keys_quiet(terminal: &ScreenModelBackend) {
    while let Some(left) = terminal.daemon_keys_quiet_remaining() {
        tokio::time::sleep(left).await;
    }
}

/// Claude's readable composer shows `text` somewhere in it (or a paste placeholder).
fn composer_shows_queued_text(terminal: &ScreenModelBackend, text: &str) -> bool {
    let strategy = ClaudeRawPtyInput::COMPOSER_PROFILE.strategy;
    let (full, non_dim) = terminal.draft_panes_for(strategy);
    strategy.composer_ink_for_paste(&full, &non_dim, text)
        == nexus_pty::ComposerInk::Ink
        && terminal
            .contents_for_input()
            .is_some_and(|screen| strategy.composer_shows_text(&screen, text))
}

/// What a native queue probe reads: whether queue rows show above a readable composer; `None`
/// when that cannot be told (no coherent screen, a dialog or question in place of the composer,
/// a composer that cannot be read). Never "no row" from a screen without a live composer.
fn native_queue_rows(
    terminal: &ScreenModelBackend,
    strategy: TuiSubmitStrategy,
) -> Option<Vec<String>> {
    let screen = terminal.contents_for_input()?;
    let (full, non_dim) = terminal.draft_panes_for(strategy);
    if matches!(
        strategy.composer_ink(&full, &non_dim),
        nexus_pty::ComposerInk::Hidden | nexus_pty::ComposerInk::Unclear
    ) {
        return None;
    }
    Some(match strategy {
        TuiSubmitStrategy::Claude => {
            nexus_harness_claude::native::input_recovery::native_queue_entries(&screen)
        }
        TuiSubmitStrategy::Antigravity => {
            nexus_harness_antigravity::native::input_queue::native_queue_entries(&screen)
                .into_iter()
                .map(|entry| entry.preview)
                .collect()
        }
    })
}

fn queue_grew_for_input<T>(
    before: &[T],
    after: &[T],
    written: &str,
    preview: impl Fn(&T) -> &str,
    entry_shows: impl Fn(&T, &str) -> bool,
    unique_prefix: impl Fn(&str) -> bool,
) -> bool {
    use nexus_common::input_receipt::queue_preview_prefix;

    let count = |entries: &[T]| {
        entries
            .iter()
            .filter(|entry| entry_shows(entry, written))
            .count()
    };
    if count(after) > count(before) {
        return true;
    }
    let mut old_prefixes = HashMap::new();
    for prefix in before
        .iter()
        .filter_map(|entry| queue_preview_prefix(written, preview(entry)))
    {
        *old_prefixes.entry(prefix).or_insert(0usize) += 1;
    }
    after
        .iter()
        .filter_map(|entry| queue_preview_prefix(written, preview(entry)))
        .any(|prefix| {
            if let Some(old) = old_prefixes.get_mut(&prefix).filter(|old| **old > 0) {
                *old -= 1;
                return false;
            }
            unique_prefix(&prefix)
        })
}

/// Press Claude's "send now" only while a native queue entry is visible above its composer.
fn claude_send_queued_now(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<bool, String> {
    let writer = terminal.attach().writer;
    let _lane = owner.raw_write_lane().lock().unwrap();
    // No attached keystroke lands between this read and the key.
    let _keys = terminal.lock_key_fence();
    if !claude_send_queued_now_ready(terminal, owner)? {
        return Ok(false);
    }
    writer.write_bytes(CLAUDE_SEND_QUEUED_NOW)?;
    Ok(true)
}

async fn claude_send_queued_now_async(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<bool, String> {
    let pending = {
        let _lane = owner.raw_write_lane().lock().unwrap();
        let _keys = terminal.lock_key_fence();
        if !claude_send_queued_now_ready(terminal, owner)? {
            return Ok(false);
        }
        let expected_mux_viewer_seq = terminal.human_input_snapshot().mux_viewer_seq;
        terminal.begin_automated_delivery_write(CLAUDE_SEND_QUEUED_NOW, expected_mux_viewer_seq)
    };
    pending.wait().await.map_err(|e| e.to_string())?;
    Ok(true)
}

fn claude_send_queued_now_ready(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<bool, String> {
    if !owner.is_current() {
        return Err("native binding was replaced".into());
    }
    if terminal.daemon_keys_quiet_remaining().is_some() {
        return Err("an interrupt key was just sent; send now was not pressed".into());
    }
    if owner.question_open() {
        return Err(nexus_pty::WAITING_ON_A_QUESTION.into());
    }
    let Some(screen) = terminal.contents_for_input() else {
        return Err("terminal screen evidence is unavailable".into());
    };
    if TuiSubmitStrategy::Claude.blocking_dialog(&screen).is_some() {
        return Err(nexus_pty::WAITING_ON_A_QUESTION.into());
    }
    let queued_empty = owner.transcript_native_queue_entries().map_or_else(
        || nexus_harness_claude::native::input_recovery::native_queue_entries(&screen).is_empty(),
        |entries| entries.is_empty(),
    );
    if queued_empty {
        return Ok(false);
    }
    // Send-now acts on the composer too: never with the operator's draft in it.
    let (full, non_dim) = terminal.draft_panes_for(TuiSubmitStrategy::Claude);
    if TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &non_dim)
        != nexus_pty::ComposerDraftState::Empty
    {
        return Err("the composer holds a draft; send now was not pressed".into());
    }
    Ok(true)
}

#[cfg(test)]
fn claude_raw_prompt_rendered(screen: &str) -> bool {
    TuiSubmitStrategy::Claude.prompt_rendered(screen)
}

#[cfg(test)]
fn claude_raw_draft_in_input_box(screen: &str, first: &str, last: &str) -> bool {
    TuiSubmitStrategy::Claude.contains_pasted_draft(screen, first, last)
}

/// Lens prompts wait this long for an open question or Claude's `/model` confirmation to settle
/// before they give up unwritten. Bounded inside the operator prompt execution budget.
const OPERATOR_QUESTION_HOLD: Duration = Duration::from_secs(25);
const OPERATOR_QUESTION_RECHECK: Duration = Duration::from_millis(250);
/// A natively queued input that is not retained as a queue admission waits this long for its
/// hook; dispatch bounds bus turns with its own completion timeout.
const NATIVE_QUEUE_HOOK_WAIT: Duration = Duration::from_secs(3600);
/// "Send now" waits at most this long for the input lane.
const SEND_NOW_LANE_WAIT: Duration = Duration::from_secs(5);
/// A Lens prompt is reported (submitted, natively queued, held, or deferred unwritten) this
/// long before its command attempt's deadline, so the command worker never settles it uncertain
/// while it is still being delivered. Never more than a quarter of the attempt.
const OPERATOR_REPORT_MARGIN: Duration = Duration::from_secs(3);
/// Without a command attempt (a direct caller), a Lens prompt is reported this long after it
/// started.
const OPERATOR_REPORT_BUDGET: Duration = Duration::from_secs(40);
/// A Lens prompt's waits before its paste (model source, question hold, input lane, composer)
/// end this long before its report deadline (never more than a quarter of the window before
/// it), so a prompt that was never written is reported deferred and retried.
const OPERATOR_PREWRITE_MARGIN: Duration = Duration::from_secs(5);
/// `/compact` waits at most this long for the input lane, then defers (retry).
#[cfg(not(test))]
const CONTROL_LANE_WAIT: Duration = Duration::from_secs(5);
#[cfg(test)]
const CONTROL_LANE_WAIT: Duration = Duration::from_millis(300);
/// Bus input waits at most this long for the input lane (well inside dispatch's completion
/// timeout). The lane can be held by a delivery whose paste waits behind a question; the bus
/// input then defers unwritten and is retried.
#[cfg(not(test))]
const BUS_INPUT_LANE_WAIT: Duration = Duration::from_secs(20);
#[cfg(test)]
const BUS_INPUT_LANE_WAIT: Duration = Duration::from_secs(1);
const INPUT_LANE_BUSY: &str =
    "the input lane stayed busy with another delivery; nothing was written";
/// A bus input waited for the lane while an earlier bus input that held after its paste ended
/// unsubmitted (its batch put back for retry): the earlier one goes first.
const EARLIER_BUS_INPUT_FIRST: &str =
    "an earlier bus input was put back for retry and goes first; nothing was written";
/// Interrupt while a delivery holds the lane and a model switch is in progress: refused (the
/// key never lands inside the switch) without spending the repeat cooldown, so Stop can be
/// pressed again at once.
const INTERRUPT_LANE_BUSY: &str =
    "the input lane is held by a delivery while a model switch is in progress; interrupt was not sent";

/// When a Lens prompt attempt must be reported, and when its waits before the paste end.
fn operator_deadlines(started: Instant) -> (Instant, Instant) {
    let report_by = match crate::daemon::input_priority::operator_attempt() {
        Some(attempt) => {
            let window = attempt.deadline.saturating_duration_since(started);
            started + window - OPERATOR_REPORT_MARGIN.min(window / 4)
        }
        None => started + OPERATOR_REPORT_BUDGET,
    };
    let window = report_by.saturating_duration_since(started);
    (
        report_by,
        started + window - OPERATOR_PREWRITE_MARGIN.min(window / 4),
    )
}

/// After a Lens prompt ended with nothing written, bus input keeps out of the input lane this
/// long (plus the command's requeue backoff) so the retry goes first; ended early when an
/// operator takes the lane.
#[cfg(not(test))]
pub(crate) const OPERATOR_RETRY_RESERVE: Duration = Duration::from_secs(5);
#[cfg(test)]
pub(crate) const OPERATOR_RETRY_RESERVE: Duration = Duration::from_millis(500);

const BUSY_OPERATOR_DEFER_REASON: &str = "native turn is active; operator prompt deferred";

/// A Lens prompt that ended with nothing written (taken back, or never pasted): retry it.
fn operator_prompt_not_written(error: &str) -> bool {
    nexus_pty::parse_headed_pre_entry_deferred(error).is_some()
        || nexus_pty::parse_headed_operator_action_deferred(error).is_some()
}

/// Pre-paste busy deferral intentionally holds an operator prompt until the turn ends;
/// reserving the operator retry slot here would block bus mail from entering the native queue.
fn is_busy_operator_deferral(error: &str) -> bool {
    error == nexus_pty::headed_pre_entry_deferred_error(BUSY_OPERATOR_DEFER_REASON)
}

/// Atomic operator write admission fence holding Stop and Busy state locks in strict
/// lock order (`raw_write_lane -> key_fence -> SessionStopFence.sessions -> activity -> write`).
struct ObservedOperatorWriteFence {
    stop_fence: Option<crate::daemon::input_priority::OperatorStopFence>,
    completion: Arc<ClaudeTurnCompletion>,
    enforce_busy_hold: bool,
}

impl headed_delivery::OperatorWriteFence for ObservedOperatorWriteFence {
    fn check_unlocked(&self) -> Result<(), String> {
        if let Some(stop_fence) = &self.stop_fence {
            if stop_fence.is_tripped() {
                if stop_fence.should_defer_for_restart() {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(
                        "runtime restart in progress",
                    ));
                }
                return Err(crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR.into());
            }
        }
        if self.enforce_busy_hold && self.completion.has_open_turn() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                BUSY_OPERATOR_DEFER_REASON,
            ));
        }
        Ok(())
    }

    fn with_write_locked(
        &self,
        release_enter_written: Option<&str>,
        before_enqueue: &mut dyn FnMut(),
        enqueue: &mut dyn FnMut(),
    ) -> Result<(), String> {
        let completion = &self.completion;
        let enforce_busy_hold = self.enforce_busy_hold;
        let mut run_under_busy = || -> Result<(), String> {
            let mut state = completion.activity.lock().unwrap();
            if enforce_busy_hold && state.valid_owner && state.open.is_some() {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    BUSY_OPERATOR_DEFER_REASON,
                ));
            }
            if let Some(written) = release_enter_written {
                let offset = completion
                    .hook_log
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|p| std::fs::metadata(p).ok())
                    .map_or(state.offset, |m| m.len().max(state.offset));
                let now_ns = nexus_common::time::now_ns();
                let mut driven_id = None;
                completion.with_driven_input(written, |pending| {
                    driven_id = Some(pending.id);
                    if pending.awaiting_enter.take().is_some() {
                        pending.stop_queue_entered = true;
                        pending.after_offset = pending.after_offset.max(offset);
                        pending.registered_at_ns = pending.registered_at_ns.max(now_ns);
                    }
                });
                if let Some(id) = driven_id {
                    state.interrupted.mark_delivered_to_tui(id, false);
                }
                completion.receipt_poll_wake.notify_waiters();
            }
            before_enqueue();
            enqueue();
            Ok(())
        };
        if let Some(stop_fence) = &self.stop_fence {
            stop_fence.with_idle(run_under_busy)?
        } else {
            run_under_busy()
        }
    }
}

/// The input lane, parked by a held bus delivery that ended with its paste taken back and
/// nothing submitted. It is released only when the settlement that reported it is dropped:
/// dispatch keeps that settlement until it has put the batch back, so the lane stays closed
/// until then, and a bus input that was waiting for the lane meanwhile defers (see
/// [`EARLIER_BUS_INPUT_FIRST`]) so the put-back batch keeps its place.
#[derive(Clone)]
struct ParkedLane(Arc<ParkedLaneSlot>);

struct ParkedLaneSlot {
    lane: Mutex<Option<tokio::sync::OwnedMutexGuard<()>>>,
    putbacks: Arc<std::sync::atomic::AtomicU64>,
}

impl ParkedLane {
    fn new(putbacks: Arc<std::sync::atomic::AtomicU64>) -> Self {
        Self(Arc::new(ParkedLaneSlot {
            lane: Mutex::new(None),
            putbacks,
        }))
    }

    /// Keep `lane` when the delivery ended unsubmitted; otherwise release it now.
    fn park_if_unsubmitted<T>(
        &self,
        lane: tokio::sync::OwnedMutexGuard<()>,
        result: &Result<T, String>,
    ) {
        if matches!(result, Err(error) if nexus_pty::parse_headed_pre_entry_deferred(error).is_some())
        {
            *self.0.lane.lock().unwrap() = Some(lane);
        }
    }

    /// A settlement that keeps the parked lane until it is dropped.
    fn keep_until_dropped(
        self,
        settlement: nexus_contracts::NativeQueueSettlement,
    ) -> nexus_contracts::NativeQueueSettlement {
        struct KeepLane {
            settlement: nexus_contracts::NativeQueueSettlement,
            _parked: ParkedLane,
        }
        impl std::future::Future for KeepLane {
            type Output = Result<(), String>;
            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Self::Output> {
                self.settlement.as_mut().poll(cx)
            }
        }
        Box::pin(KeepLane {
            settlement,
            _parked: self,
        })
    }
}

impl Drop for ParkedLaneSlot {
    fn drop(&mut self) {
        if let Some(lane) = self.lane.get_mut().unwrap().take() {
            // Counted before the lane opens, so a bus input that acquires it sees the put-back.
            self.putbacks
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            drop(lane);
        }
    }
}

fn is_question_hold(error: &str) -> bool {
    nexus_pty::parse_headed_pre_entry_deferred(error)
        .is_some_and(|reason| reason.contains(nexus_pty::WAITING_ON_A_QUESTION))
}

/// Which caller writes an observed input, and so how it holds and what a native queue receipt
/// means for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ObservedInput {
    /// A Lens prompt: goes first, holds briefly for a question, and is retained at a native
    /// queue receipt (settled later by its hook).
    Operator,
    /// Explicit steer and direct prompts: wait for the submit hook.
    Direct,
    /// Bus input while the agent is busy: yields to operator prompts, never holds here (dispatch
    /// parks it on a question), and returns at a native queue receipt with a settlement.
    Bus,
}

enum ObservedAdmission {
    Submitted,
    Written,
    /// An operator prompt queued natively; its registration stays bound to the later hook.
    Retained,
    /// A bus input queued natively; settle it when this resolves.
    Queued(nexus_contracts::NativeQueueSettlement),
}

impl ClaudeNativeHarness {
    /// Detect an interactive setup/sign-in/onboarding screen without writing bytes or
    /// poisoning `ModelSourceState::Pending`.
    fn detect_setup_screen(&self) -> Option<&'static str> {
        let screen = self.input.operator_prompt_screen()?;
        detect_headed_setup_screen(screen, ClaudeRawPtyInput::COMPOSER_PROFILE.strategy)
    }

    async fn wait_for_model_source_unless_setup(&self, budget: Duration) -> Result<(), String> {
        self.completion
            .wait_for_model_source_with_setup_probe(budget, || self.detect_setup_screen())
            .await
    }

    async fn submit_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        interrupt: bool,
        kind: ObservedInput,
    ) -> Result<ObservedAdmission, String> {
        let bus = kind == ObservedInput::Bus;
        let operator = kind == ObservedInput::Operator;
        let started = Instant::now();
        // A Lens prompt is reported before its command attempt's deadline: submitted, queued,
        // held (still delivering in the background), or deferred unwritten and retried; never
        // left for the command worker to settle uncertain.
        let (report_by, prewrite) = operator_deadlines(started);
        #[cfg(test)]
        if operator {
            self.completion.record_test_operator_report_by(report_by);
        }
        let prewrite = operator.then_some(prewrite);
        let source_wait = prewrite.map_or(CLAUDE_RAW_PROMPT_READY_TIMEOUT, |limit| {
            CLAUDE_RAW_PROMPT_READY_TIMEOUT.min(limit.saturating_duration_since(Instant::now()))
        });
        self.wait_for_model_source_unless_setup(source_wait).await?;
        // Hold for a question without the input lane, then take the lane (operator prompts
        // ahead of bus input). Nothing is written while held.
        let hold_until = prewrite.map_or(started + OPERATOR_QUESTION_HOLD, |limit| {
            limit.min(started + OPERATOR_QUESTION_HOLD)
        });
        loop {
            if self.completion.question_open() {
                if bus || Instant::now() >= hold_until {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(
                        nexus_pty::WAITING_ON_A_QUESTION,
                    ));
                }
                tokio::time::sleep(OPERATOR_QUESTION_RECHECK).await;
                continue;
            }
            // A delivery can hold the lane while its paste waits behind a question or the
            // operator's typing: give up unwritten (and be retried) rather than outlive the
            // caller's budget. Bus input never waits past `BUS_INPUT_LANE_WAIT`.
            let lane_deadline = if bus {
                Instant::now() + BUS_INPUT_LANE_WAIT
            } else {
                hold_until
            };
            let putbacks = self.completion.bus_lane_putbacks();
            let putbacks_before = putbacks.load(std::sync::atomic::Ordering::SeqCst);
            let lane = match tokio::time::timeout_at(
                tokio::time::Instant::from_std(lane_deadline),
                async {
                    if bus {
                        self.completion.lock_bus_input().await
                    } else {
                        self.completion.lock_operator_prompt_input().await
                    }
                },
            )
            .await
            {
                Ok(lane) => lane,
                Err(_) => return Err(nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY)),
            };
            if bus && putbacks.load(std::sync::atomic::Ordering::SeqCst) != putbacks_before {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    EARLIER_BUS_INPUT_FIRST,
                ));
            }
            if !self.completion.is_current() {
                return Err(if bus {
                    nexus_pty::headed_pre_entry_deferred_error(
                        "native binding was replaced before the paste",
                    )
                } else {
                    "native binding was replaced".into()
                });
            }
            // Pre-write refusal: never evict an admitted queue receipt to make room. Bus backlog
            // has its own capacity, so it never refuses a Lens prompt.
            if bus && self.completion.bus_native_queue_is_full() {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    "Claude's native queue receipt capacity for bus input is reached; nothing was written",
                ));
            }
            if operator && self.completion.native_queue_is_full() {
                return Err(
                    crate::daemon::claude_native_forwarder::CLAUDE_NATIVE_QUEUE_FULL.into(),
                );
            }
            let stop_fence = crate::daemon::input_priority::operator_stop_fence();
            let write_fence: Option<Arc<dyn headed_delivery::OperatorWriteFence>> =
                if operator || stop_fence.is_some() {
                    Some(Arc::new(ObservedOperatorWriteFence {
                        stop_fence,
                        completion: self.completion.clone(),
                        enforce_busy_hold: operator
                            && crate::daemon::input_priority::operator_attempt().is_some()
                            && !self.admits_operator_prompt_while_busy(),
                    }))
                } else {
                    None
                };
            if let Some(fence) = &write_fence {
                fence.check_unlocked()?;
            }
            match self
                .completion
                .before_model_sensitive_input_for(
                    &*self.input,
                    if bus {
                        crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Bus
                    } else {
                        crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Operator
                    },
                )
                .await
            {
                Ok(()) => {}
                Err(error) if !bus && is_question_hold(&error) && Instant::now() < hold_until => {
                    drop(lane);
                    tokio::time::sleep(OPERATOR_QUESTION_RECHECK).await;
                    continue;
                }
                Err(error) => return Err(error),
            }
            if let Some(fence) = &write_fence {
                fence.check_unlocked()?;
            }
            let expected = self.input.submitted_text(text);
            let accepted = if bus {
                self.completion
                    .register_bus_accepted_input(expected.into_owned(), observer.clone())
            } else {
                self.completion
                    .register_accepted_input(expected.into_owned(), observer.clone())
            };
            if interrupt {
                self.input.interrupt_active_turn().await?;
                // Keep Ctrl-C a distinct native key event, not part of the following paste/edit
                // chunk. This is parser settling, not invented evidence of native turn completion.
                tokio::time::sleep(CLAUDE_RAW_PASTE_SETTLE).await;
                if !self.completion.is_current() {
                    return Err("native binding was replaced".into());
                }
            }
            let write = self.completion.mark_prompt_write();
            if bus {
                return self.submit_bus(text, accepted, write, lane).await;
            }
            let receipt = accepted.receipt_probe();
            let mut lane = Some(lane);
            let admission = if operator {
                // A Lens prompt runs like a held bus input: once its paste waits with no
                // deadline (a question or dialog covering it, the operator typing into it, a
                // composer that cannot be read), or its report deadline comes while it is still
                // being delivered, it is reported natively queued (Lens shows it Queued) and
                // finishes in the background with the lane; its own record delivers it.
                let input = self.input.clone();
                let owned_text = text.to_owned();
                let probe = receipt.clone();
                let lane = lane.take();
                let completion = self.completion.clone();
                let require_paste_before_hold = !self.admits_operator_prompt_while_busy();
                match run_held_delivery(
                    Some(report_by),
                    prewrite,
                    write_fence,
                    require_paste_before_hold,
                    async move {
                        let admission = input
                            .submit_prompt_with_receipt(&owned_text, probe.as_ref())
                            .await;
                        if matches!(
                            &admission,
                            Err(error)
                                if operator_prompt_not_written(error)
                                    && !is_busy_operator_deferral(error)
                        ) {
                            // Retried: no bus input takes the lane before the retry does.
                            completion.reserve_operator_retry(OPERATOR_RETRY_RESERVE);
                        }
                        drop(lane);
                        admission
                    },
                )
                .await
                {
                    HeldDelivery::Finished(admission) => admission,
                    HeldDelivery::Held(delivery) => {
                        // Still being delivered: the paste may not be written yet, and may end
                        // with nothing written (then the mark is undone).
                        let marked = write.written_pending();
                        let requeue = crate::daemon::input_priority::operator_attempt()
                            .map(|attempt| attempt.requeue);
                        tokio::spawn(finish_held_claude_operator_prompt(
                            delivery,
                            self.completion.clone(),
                            accepted,
                            observer.clone(),
                            requeue,
                            marked,
                        ));
                        return Ok(ObservedAdmission::Retained);
                    }
                }
            } else {
                headed_delivery::with_delivery_scope(
                    headed_delivery::DeliveryScope::default(),
                    self.input
                        .submit_prompt_with_receipt(text, receipt.as_ref()),
                )
                .await
            };
            let admission = match admission {
                Ok(admission) => admission,
                // The composer held nothing of ours (a dialog the broker does not track): wait
                // for it like a tracked question, without the lane, then write again.
                Err(error)
                    if !interrupt && is_question_hold(&error) && Instant::now() < hold_until =>
                {
                    drop((write, accepted, lane));
                    tokio::time::sleep(OPERATOR_QUESTION_RECHECK).await;
                    continue;
                }
                Err(error)
                    if operator
                        && error == crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR =>
                {
                    drop((write, lane));
                    if let Some(handle) = accepted
                        .settle_in_flight_interrupted("prompt interrupted before reply", true)
                    {
                        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                    }
                    return Err(crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR.into());
                }
                Err(error)
                    if operator
                        && crate::daemon::input_priority::parse_post_paste_interrupted_error(
                            &error,
                        )
                        .is_some() =>
                {
                    let composer_cleared =
                        crate::daemon::input_priority::parse_post_paste_interrupted_error(&error)
                            .unwrap_or(false);
                    drop((write, lane));
                    if let Some(handle) = accepted.settle_in_flight_interrupted(
                        "prompt interrupted before reply",
                        composer_cleared,
                    ) {
                        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                    }
                    return Err(if composer_cleared {
                        crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR.into()
                    } else {
                        "prompt interrupted before reply".into()
                    });
                }
                Err(error) => {
                    drop(lane);
                    if operator && self.completion.is_pending_interrupted(accepted.id) {
                        let wait = report_by
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_secs(30));
                        match accepted
                            .wait_operator_accepted(wait, STOP_INTERRUPT_ACCEPTANCE_GRACE)
                            .await
                        {
                            Ok(crate::daemon::interrupted_prompt::OperatorAcceptance::Accepted) => {
                                return Ok(ObservedAdmission::Submitted);
                            }
                            Ok(crate::daemon::interrupted_prompt::OperatorAcceptance::Queued) => {
                                match crate::daemon::interrupted_prompt::try_retain_operator_queued(
                                    accepted,
                                    observer.clone(),
                                ) {
                                    Ok(
                                        crate::daemon::interrupted_prompt::OperatorQueueRetain::Retained,
                                    ) => return Ok(ObservedAdmission::Retained),
                                    Ok(
                                        crate::daemon::interrupted_prompt::OperatorQueueRetain::Accepted,
                                    ) => return Ok(ObservedAdmission::Submitted),
                                    Ok(
                                        crate::daemon::interrupted_prompt::OperatorQueueRetain::Interrupted(
                                            accepted,
                                        ),
                                    ) => {
                                        return self
                                            .settle_interrupted_operator_submission(accepted)
                                            .await;
                                    }
                                    Err(err) => {
                                        return Err(nexus_pty::headed_delivery_uncertain_error(
                                            err,
                                        ));
                                    }
                                }
                            }
                            Ok(
                                crate::daemon::interrupted_prompt::OperatorAcceptance::Interrupted,
                            ) => {
                                return self.settle_interrupted_operator_submission(accepted).await;
                            }
                            Err(_) => {}
                        }
                    }
                    return Err(error);
                }
            };
            write.written();
            accepted.mark_delivered_to_tui(
                admission == nexus_contracts::OperatorPromptAdmission::NativeQueued
                    || accepted.is_queued_in_active_turn(),
            );
            // The lane is held through the receipt (hook, transcript or native queue row).
            drop(lane);
            use crate::daemon::interrupted_prompt::{
                try_retain_operator_queued, OperatorQueueRetain,
            };
            use nexus_contracts::OperatorPromptAdmission as Admission;
            return match kind {
                ObservedInput::Operator => {
                    let wait = report_by
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_secs(30));
                    match resolve_claude_admission(
                        admission,
                        accepted,
                        ClaudeAdmissionWait::Operator {
                            wait,
                            interrupt_grace: STOP_INTERRUPT_ACCEPTANCE_GRACE,
                            retain_on_timeout: true,
                        },
                    )
                    .await
                    {
                        Ok(ClaudeAdmissionResolution::Written) => Ok(ObservedAdmission::Written),
                        Ok(ClaudeAdmissionResolution::Accepted) => Ok(ObservedAdmission::Submitted),
                        Ok(ClaudeAdmissionResolution::NativeQueued(accepted)) => {
                            match try_retain_operator_queued(accepted, observer.clone()) {
                                Ok(OperatorQueueRetain::Retained) => {
                                    Ok(ObservedAdmission::Retained)
                                }
                                Ok(OperatorQueueRetain::Accepted) => {
                                    Ok(ObservedAdmission::Submitted)
                                }
                                Ok(OperatorQueueRetain::Interrupted(accepted)) => {
                                    self.settle_interrupted_operator_submission(accepted).await
                                }
                                Err(error) => Err(nexus_pty::headed_delivery_uncertain_error(
                                    error,
                                )),
                            }
                        }
                        Ok(ClaudeAdmissionResolution::Interrupted(accepted)) => {
                            self.settle_interrupted_operator_submission(accepted).await
                        }
                        Err(error) => Err(error),
                    }
                }
                _ => match admission {
                    Admission::NativeQueued => {
                        // Queued natively: never replayed, still pending until its hook.
                        accepted.wait_accepted(NATIVE_QUEUE_HOOK_WAIT).await?;
                        Ok(ObservedAdmission::Submitted)
                    }
                    Admission::Written => Ok(ObservedAdmission::Written),
                    Admission::Submitted => {
                        // The receipt is bound; let its acceptance callback finish. Written and
                        // receipted, so a late callback is an unknown outcome, never a failure.
                        accepted
                            .wait_accepted(Duration::from_secs(30))
                            .await
                            .map_err(nexus_pty::headed_delivery_uncertain_error)?;
                        Ok(ObservedAdmission::Submitted)
                    }
                },
            };
        }
    }

    /// Write one bus input, holding the input lane through its receipt. Returns inline when the
    /// composer driver finishes (submitted, natively queued, or an error), or, once the driver
    /// begins a wait after its paste that has no deadline (a question or dialog covering our
    /// paste, the operator typing into it, a composer that cannot be read), at once with a
    /// settlement: the driver keeps running in the background with the lane, presses Enter when
    /// the wait ends and settles on the receipt. Dispatch never bounds that wait, so a written
    /// message is never dead-lettered by its completion timeout; a settlement that ends with our
    /// paste removed (nothing submitted) reports the pre-entry deferral, and dispatch retries it
    /// (the lane stays closed until dispatch has put the batch back: [`ParkedLane`]).
    async fn submit_bus(
        &self,
        text: &str,
        accepted: crate::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration,
        write: crate::daemon::claude_native_forwarder::PromptWriteGuard<'_>,
        lane: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<ObservedAdmission, String> {
        let receipt = accepted.receipt_probe();
        let input = self.input.clone();
        let owned_text = text.to_owned();
        let parked = ParkedLane::new(self.completion.bus_lane_putbacks());
        let park = parked.clone();
        let delivery = run_held_delivery(None, None, None, false, async move {
            let admission = input
                .submit_bus_prompt_with_receipt(&owned_text, receipt.as_ref())
                .await;
            park.park_if_unsubmitted(lane, &admission);
            admission
        });
        match delivery.await {
            HeldDelivery::Finished(admission) => {
                let admission = admission?;
                write.written();
                accepted.mark_delivered_to_tui(
                    admission == nexus_contracts::OperatorPromptAdmission::NativeQueued
                        || accepted.is_queued_in_active_turn(),
                );
                settle_claude_bus_admission(admission, accepted).await.map(
                    |settled| match settled {
                        None => ObservedAdmission::Submitted,
                        Some(settlement) => ObservedAdmission::Queued(settlement),
                    },
                )
            }
            HeldDelivery::Held(delivery) => {
                write.written();
                Ok(ObservedAdmission::Queued(parked.keep_until_dropped(
                    Box::pin(async move {
                        let admission = delivery.finish().await?;
                        accepted.mark_delivered_to_tui(
                            admission == nexus_contracts::OperatorPromptAdmission::NativeQueued
                                || accepted.is_queued_in_active_turn(),
                        );
                        match settle_claude_bus_admission(admission, accepted).await? {
                            None => Ok(()),
                            Some(settlement) => settlement.await,
                        }
                    }),
                )))
            }
        }
    }

    async fn settle_interrupted_operator_submission(
        &self,
        accepted: crate::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration,
    ) -> Result<ObservedAdmission, String> {
        let composer_cleared = if let Some(terminal) = self.input.operator_prompt_screen() {
            if let Ok(_lane) = tokio::time::timeout(
                Duration::from_millis(250),
                self.completion.lock_operator_input(),
            )
            .await
            {
                headed_delivery::clear_interrupted_operator_if_visible(
                    &headed_delivery::DeliveryTarget {
                        input: self.input.as_ref(),
                        terminal,
                        owner: self.completion.as_ref(),
                        strategy: ClaudeRawPtyInput::COMPOSER_PROFILE.strategy,
                        append_trailing_newline: ClaudeRawPtyInput::COMPOSER_PROFILE
                            .append_trailing_newline,
                        label: ClaudeRawPtyInput::COMPOSER_PROFILE.label,
                        yields_to_operator: false,
                    },
                    accepted.id,
                    headed_delivery::DeliveryTiming {
                        paste_settle: ClaudeRawPtyInput::COMPOSER_PROFILE.paste_settle,
                        ..Default::default()
                    },
                )
                .await
            } else {
                false
            }
        } else {
            false
        };
        if let Some(handle) =
            accepted.settle_in_flight_interrupted("prompt interrupted before reply", composer_cleared)
        {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
        Err("prompt interrupted before reply".into())
    }

    #[inline(never)]
    async fn interrupt_active_turn_inner(&self, reconcile_pre_assistant: bool) -> Result<(), String> {
        // Lens Stop and the terminal's Ctrl+C go first and never wait out a held delivery: the
        // lane is tried without waiting; when a delivery keeps it, Escape is written without it. That is
        // safe: Escape is one key, written under the raw write lane and key fence, so it never
        // lands between a delivery's check and its own key. A held delivery is waiting (behind a
        // question, the operator's typing, an unreadable composer), not writing; it re-reads the
        // composer before every key, and the operator asked for exactly this interrupt (Escape
        // into a permission dialog cancels it, as their own Escape would). Only a model switch in
        // progress needs the lane (its /model keys and confirmation); then Stop is refused, its
        // repeat cooldown given back, so it can be pressed again at once. After Escape no daemon
        // key follows within `INTERRUPT_KEY_GAP` (see `fenced_interrupt_key`).
        let lane = self.completion.try_lock_operator_input();
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        let queued_model_first = self.completion.can_interrupt_before_queued_model();
        // Stop never starts or awaits a queued model command before its interrupt. Refuse a
        // staged/confirming switch at once, retaining the existing exact native-key fences.
        let canceled_unwritten = !queued_model_first
            && lane.is_some()
            && self.completion.retire_unwritten_model_for_stop();
        if !queued_model_first && !canceled_unwritten && !self.completion.model_switch_quiet() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                INTERRUPT_LANE_BUSY,
            ));
        }
        let pre_assistant_watch = if reconcile_pre_assistant {
            self.input
                .operator_prompt_screen()
                .zip(self.completion.open_turn_snapshot_for_stop())
                .and_then(|(terminal, open)| {
                    let pre_human = terminal.human_input_snapshot();
                    let pre_key_seq = terminal.key_seq();
                    let (full_screen, non_dim) =
                        terminal.draft_panes_for(ClaudeRawPtyInput::COMPOSER_PROFILE.strategy);
                    let already_in_composer = match ClaudeRawPtyInput::COMPOSER_PROFILE
                        .strategy
                        .inspect_composer_draft(&full_screen, &non_dim)
                    {
                        nexus_pty::ComposerDraftState::Empty => false,
                        nexus_pty::ComposerDraftState::Readable(draft) => {
                            claude_composer_matches_open_prompt(open.prompt.as_deref(), &draft)
                        }
                        nexus_pty::ComposerDraftState::Uncertain(_) => true,
                    };
                    (!already_in_composer).then_some((open, pre_human, pre_key_seq))
                })
        } else {
            None
        };
        // Stop writes its Escape and nothing else: it never presses Enter. Queued input of ours
        // that Escape may move back into the composer stays there for the operator (their Stop
        // was deliberate); the orphan sweep never settles an input whose text shows there.
        self.input.interrupt_active_turn().await?;
        self.completion.mark_interrupted_on_stop(None);
        if let Some((open, pre_human, pre_key_seq)) = pre_assistant_watch {
            tokio::spawn(reconcile_claude_pre_assistant_stop(
                self.input.clone(),
                self.completion.clone(),
                open,
                pre_human,
                pre_key_seq,
            ));
        }
        tokio::time::sleep(INTERRUPT_KEY_GAP).await;
        drop(lane);
        Ok(())
    }

    fn claude_screen_shows_idle_after_stop(
        &self,
        pre_human: &nexus_pty::HumanInputSnapshot,
        pre_key_seq: u64,
        escape_written_at: Option<std::time::Instant>,
    ) -> bool {
        let Some(written_at) = escape_written_at else {
            return false;
        };
        let Some(terminal) = self.input.operator_prompt_screen() else {
            return false;
        };
        if !self.input.is_alive()
            || !terminal.input_screen_available()
            || !terminal.painted_since(written_at)
        {
            return false;
        }
        let current_human = terminal.human_input_snapshot();
        if terminal.key_seq() != pre_key_seq
            || current_human.seq != pre_human.seq
            || current_human.mux_viewer_seq != pre_human.mux_viewer_seq
        {
            return false;
        }
        let strategy = ClaudeRawPtyInput::COMPOSER_PROFILE.strategy;
        let (full_screen, non_dim) = terminal.draft_panes_for(strategy);
        strategy.prompt_rendered(&full_screen)
            && strategy.blocking_dialog(&full_screen).is_none()
            && strategy.claude_footer_shows_interrupt_hint(&full_screen) == Some(false)
            && strategy.inspect_composer_draft(&full_screen, &non_dim)
                == nexus_pty::ComposerDraftState::Empty
    }

    async fn claude_screen_settled_idle_after_stop(
        &self,
        pre_human: &nexus_pty::HumanInputSnapshot,
        pre_key_seq: u64,
        escape_written_at: Option<std::time::Instant>,
    ) -> bool {
        if !self.claude_screen_shows_idle_after_stop(pre_human, pre_key_seq, escape_written_at) {
            return false;
        }
        tokio::time::sleep(CLAUDE_STOP_IDLE_SCREEN_SETTLE).await;
        self.claude_screen_shows_idle_after_stop(pre_human, pre_key_seq, escape_written_at)
    }

    async fn stop_active_turn_bounded(
        &self,
        deliver_queued: bool,
        proof_window: Duration,
        final_settle: Duration,
    ) -> Result<nexus_pty::HeadedStopOutcome, String> {
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        let initial_obs = self.completion.observe_turn();
        if initial_obs.state == nexus_contracts::TurnState::VerifiedIdle
            && !self.completion.has_open_turn()
        {
            return Ok(nexus_pty::HeadedStopOutcome::AlreadyIdle);
        }
        let pre_stop_open = self.completion.open_turn_snapshot_for_stop();
        let pre_stop_input = self
            .input
            .operator_prompt_screen()
            .map(|terminal| (terminal.human_input_snapshot(), terminal.key_seq()));
        let captured = if deliver_queued {
            self.input
                .operator_prompt_screen()
                .and_then(|terminal| capture_claude_stop_queue(terminal, self.completion.as_ref()))
        } else {
            None
        };
        let pre_first_write = self
            .input
            .operator_prompt_screen()
            .and_then(|terminal| terminal.last_daemon_write());
        Box::pin(self.interrupt_active_turn_inner(captured.is_none())).await?;
        let first_escape_written_at = self
            .input
            .operator_prompt_screen()
            .and_then(|terminal| terminal.last_daemon_write())
            .filter(|w| Some(*w) != pre_first_write);
        self.completion.request_fast_observation_poll();

        if self.completion.wait_for_stop_idle(proof_window).await? {
            if let Some((captured, human)) = captured {
                tokio::spawn(continue_claude_stop_queue(
                    self.input.clone(),
                    self.completion.clone(),
                    captured,
                    human,
                ));
            }
            return Ok(nexus_pty::HeadedStopOutcome::Stopped {
                evidence: "native-turn-ended".into(),
            });
        }

        let after_first = self.completion.observe_turn();
        if after_first.state != nexus_contracts::TurnState::NativeOpen {
            if let Some((captured, human)) = captured {
                tokio::spawn(continue_claude_stop_queue(
                    self.input.clone(),
                    self.completion.clone(),
                    captured,
                    human,
                ));
            }
            return Ok(nexus_pty::HeadedStopOutcome::Sent);
        }
        if let (Some(ref open), Some((ref pre_human, pre_key_seq))) =
            (&pre_stop_open, &pre_stop_input)
        {
            if self
                .claude_screen_settled_idle_after_stop(
                    pre_human,
                    *pre_key_seq,
                    first_escape_written_at,
                )
                .await
                && self
                    .completion
                    .close_interrupted_open_turn_returned_to_composer(open)
            {
                if let Some((captured, human)) = captured {
                    tokio::spawn(continue_claude_stop_queue(
                        self.input.clone(),
                        self.completion.clone(),
                        captured,
                        human,
                    ));
                }
                return Ok(nexus_pty::HeadedStopOutcome::Stopped {
                    evidence: "idle-composer-screen".into(),
                });
            }
        }

        // Last step inside the adapter when Claude gave no sign in time: press the interrupt key
        // once more through the guarded interrupt path, then fail only if Claude genuinely
        // continues running.
        let pre_second_write = self
            .input
            .operator_prompt_screen()
            .and_then(|terminal| terminal.last_daemon_write());
        Box::pin(self.interrupt_active_turn_inner(false)).await?;
        let second_escape_written_at = self
            .input
            .operator_prompt_screen()
            .and_then(|terminal| terminal.last_daemon_write())
            .filter(|w| Some(*w) != pre_second_write)
            .or(first_escape_written_at);
        self.completion.request_fast_observation_poll();
        if self.completion.wait_for_stop_idle(final_settle).await? {
            if let Some((captured, human)) = captured {
                tokio::spawn(continue_claude_stop_queue(
                    self.input.clone(),
                    self.completion.clone(),
                    captured,
                    human,
                ));
            }
            return Ok(nexus_pty::HeadedStopOutcome::Stopped {
                evidence: "fallback-interrupt-key".into(),
            });
        }
        let final_obs = self.completion.observe_turn();
        if final_obs.state == nexus_contracts::TurnState::NativeOpen {
            if let (Some(ref open), Some((ref pre_human, pre_key_seq))) =
                (&pre_stop_open, &pre_stop_input)
            {
                if self
                    .claude_screen_settled_idle_after_stop(
                        pre_human,
                        *pre_key_seq,
                        second_escape_written_at,
                    )
                    .await
                    && self
                        .completion
                        .close_interrupted_open_turn_returned_to_composer(open)
                {
                    if let Some((captured, human)) = captured {
                        tokio::spawn(continue_claude_stop_queue(
                            self.input.clone(),
                            self.completion.clone(),
                            captured,
                            human,
                        ));
                    }
                    return Ok(nexus_pty::HeadedStopOutcome::Stopped {
                        evidence: "idle-composer-screen".into(),
                    });
                }
            }
            return Err(
                "stop_failed: Claude turn is still running after interrupt and fallback key press"
                    .into(),
            );
        }
        if let Some((captured, human)) = captured {
            tokio::spawn(continue_claude_stop_queue(
                self.input.clone(),
                self.completion.clone(),
                captured,
                human,
            ));
        }
        Ok(nexus_pty::HeadedStopOutcome::Sent)
    }
}

const CLAUDE_STOP_PROOF_WINDOW: Duration = Duration::from_millis(2500);
const CLAUDE_STOP_FINAL_SETTLE: Duration = Duration::from_millis(2500);
const CLAUDE_STOP_IDLE_SCREEN_SETTLE: Duration = Duration::from_millis(150);
const CLAUDE_COMPACT_SIGN_WINDOW: Duration = Duration::from_secs(10);

fn format_claude_compact_command(instructions: Option<&str>) -> String {
    let Some(note) = instructions.map(str::trim).filter(|s| !s.is_empty()) else {
        return "/compact".into();
    };
    let single_line: String = note.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.is_empty() {
        "/compact".into()
    } else {
        format!("/compact {single_line}")
    }
}

fn retain_agy_operator(
    accepted: crate::daemon::antigravity_native_forwarder::AntigravityAcceptedInputRegistration,
    observer: Arc<dyn TurnAcceptanceObserver>,
) -> bool {
    let settlement = accepted.queued_settlement();
    let retained = accepted.retain_after_queue_admission();
    if retained {
        crate::daemon::interrupted_prompt::watch_operator_receipt(settlement, observer);
    }
    retained
}

/// A Lens prompt reported natively queued while its delivery still ran in the background: keep
/// its registration bound to its own record (hook or transcript), put its command back to
/// pending when it ended with nothing submitted, and keep it bound when the outcome is unknown.
async fn finish_held_claude_operator_prompt(
    delivery: BackgroundDelivery<nexus_contracts::OperatorPromptAdmission>,
    completion: Arc<ClaudeTurnCompletion>,
    accepted: crate::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration,
    observer: Arc<dyn TurnAcceptanceObserver>,
    requeue: Option<Arc<dyn Fn() -> Duration + Send + Sync>>,
    marked: Instant,
) {
    use crate::daemon::interrupted_prompt::{
        try_retain_operator_queued, OperatorAcceptance, OperatorQueueRetain,
    };
    use nexus_contracts::OperatorPromptAdmission as Admission;
    match delivery.finish().await {
        Ok(admission) => {
            accepted.mark_delivered_to_tui(
                admission == Admission::NativeQueued || accepted.is_queued_in_active_turn(),
            );
            match resolve_claude_admission(
                admission,
                accepted,
                ClaudeAdmissionWait::Operator {
                    wait: Duration::from_secs(30),
                    interrupt_grace: STOP_INTERRUPT_ACCEPTANCE_GRACE,
                    retain_on_timeout: false,
                },
            )
            .await
            {
                Ok(ClaudeAdmissionResolution::Written | ClaudeAdmissionResolution::Accepted) => {}
                Ok(ClaudeAdmissionResolution::NativeQueued(accepted)) => {
                    match try_retain_operator_queued(accepted, observer.clone()) {
                        Ok(OperatorQueueRetain::Retained | OperatorQueueRetain::Accepted) => {}
                        Ok(OperatorQueueRetain::Interrupted(accepted)) => {
                            if let Some(handle) = accepted.settle_in_flight_interrupted(
                                "prompt interrupted before reply",
                                false,
                            ) {
                                let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                            }
                        }
                        Err(error) => {
                            observer.delivery_unknown(&error).await;
                        }
                    }
                }
                Ok(ClaudeAdmissionResolution::Interrupted(accepted)) => {
                    if let Some(handle) = accepted
                        .settle_in_flight_interrupted("prompt interrupted before reply", false)
                    {
                        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                    }
                }
                Err(error) => {
                    observer.delivery_unknown(&error).await;
                }
            }
        }
        Err(error) if error == crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR => {
            accepted.abandon_prompt_write(marked);
            if let Some(handle) =
                accepted.settle_in_flight_interrupted("prompt interrupted before reply", true)
            {
                let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
            }
        }
        Err(error)
            if crate::daemon::input_priority::parse_post_paste_interrupted_error(&error)
                .is_some() =>
        {
            let composer_cleared =
                crate::daemon::input_priority::parse_post_paste_interrupted_error(&error)
                    .unwrap_or(false);
            accepted.abandon_prompt_write(marked);
            if let Some(handle) = accepted
                .settle_in_flight_interrupted("prompt interrupted before reply", composer_cleared)
            {
                let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
            }
        }
        Err(error) if operator_prompt_not_written(&error) => {
            // Nothing staged: its write mark must not keep `/model` waiting.
            accepted.abandon_prompt_write(marked);
            tracing::info!(%error, "held Lens prompt ended with nothing submitted; its command is retried");
            if !is_busy_operator_deferral(&error) {
                if let Some(requeue) = requeue {
                    // Its place ahead of bus input lasts until the retry takes the lane.
                    accepted.reserve_operator_retry(requeue() + OPERATOR_RETRY_RESERVE);
                }
            }
            drop(accepted);
        }
        Err(error) => {
            if completion.is_pending_interrupted(accepted.id) {
                match accepted
                    .wait_operator_accepted(
                        Duration::from_secs(30),
                        STOP_INTERRUPT_ACCEPTANCE_GRACE,
                    )
                    .await
                {
                    Ok(OperatorAcceptance::Accepted) => return,
                    Ok(OperatorAcceptance::Queued) => {
                        match try_retain_operator_queued(accepted, observer.clone()) {
                            Ok(OperatorQueueRetain::Retained | OperatorQueueRetain::Accepted) => {
                                return;
                            }
                            Ok(OperatorQueueRetain::Interrupted(accepted)) => {
                                if let Some(handle) = accepted.settle_in_flight_interrupted(
                                    "prompt interrupted before reply",
                                    false,
                                ) {
                                    let _ = tokio::time::timeout(Duration::from_secs(2), handle)
                                        .await;
                                }
                                return;
                            }
                            Err(err) => {
                                observer.delivery_unknown(&err).await;
                                return;
                            }
                        }
                    }
                    Ok(OperatorAcceptance::Interrupted) => {
                        if let Some(handle) = accepted
                            .settle_in_flight_interrupted("prompt interrupted before reply", false)
                        {
                            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                        }
                        return;
                    }
                    Err(_) => {}
                }
            }
            observer.delivery_unknown(&error).await;
        }
    }
}

/// Wait policy for the single shared Claude post-driver admission rule.
enum ClaudeAdmissionWait {
    /// Operator prompt: bounded by `report_by` / 30s with Stop-interrupt grace.
    Operator {
        wait: Duration,
        interrupt_grace: Duration,
        retain_on_timeout: bool,
    },
    /// Bus input: full 30s bounded wait for idle/foreground submits, failing closed on timeout.
    Bounded(Duration),
}

/// Unified outcome of [`resolve_claude_admission`] for both operator and bus paths.
enum ClaudeAdmissionResolution {
    Written,
    Accepted,
    NativeQueued(crate::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration),
    Interrupted(crate::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration),
}

/// Single shared Claude post-driver admission rule for both operator (inline + held) and bus
/// prompts.
///
/// Modern headed Claude fires `UserPromptSubmit` immediately on mid-turn native enqueue while
/// deferring the `.jsonl` `attachment: queued_command` row until Claude absorbs the prompt
/// between tool calls or at turn end (often >30s). When native evidence proves the prompt entered
/// Claude's queue during an active turn (`Admission::NativeQueued` or
/// `accepted.is_queued_in_active_turn()`), both operator and bus retain immediately on the
/// unbounded native-queue settlement path with no shorter timer. Idle/foreground submits keep the
/// full 30s wait for `.jsonl` confirmation (and promote immediately if a fresh
/// `queue-operation: enqueue` arrives while waiting).
async fn resolve_claude_admission(
    admission: nexus_contracts::OperatorPromptAdmission,
    accepted: crate::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration,
    wait_mode: ClaudeAdmissionWait,
) -> Result<ClaudeAdmissionResolution, String> {
    use crate::daemon::claude_native_forwarder::ClaudeReceiptWaitOutcome;
    use crate::daemon::interrupted_prompt::OperatorAcceptance;
    use nexus_contracts::OperatorPromptAdmission as Admission;
    match admission {
        Admission::Written => Ok(ClaudeAdmissionResolution::Written),
        Admission::NativeQueued => {
            if accepted.was_accepted() {
                Ok(ClaudeAdmissionResolution::Accepted)
            } else {
                Ok(ClaudeAdmissionResolution::NativeQueued(accepted))
            }
        }
        Admission::Submitted => {
            if accepted.was_accepted() {
                return Ok(ClaudeAdmissionResolution::Accepted);
            }
            if accepted.is_queued_in_active_turn() {
                return Ok(ClaudeAdmissionResolution::NativeQueued(accepted));
            }
            match wait_mode {
                ClaudeAdmissionWait::Operator {
                    wait,
                    interrupt_grace,
                    retain_on_timeout,
                } => match accepted.wait_operator_accepted(wait, interrupt_grace).await {
                    Ok(OperatorAcceptance::Accepted) => Ok(ClaudeAdmissionResolution::Accepted),
                    Ok(OperatorAcceptance::Queued) => {
                        Ok(ClaudeAdmissionResolution::NativeQueued(accepted))
                    }
                    Ok(OperatorAcceptance::Interrupted) => {
                        Ok(ClaudeAdmissionResolution::Interrupted(accepted))
                    }
                    Err(error) => {
                        if retain_on_timeout {
                            Ok(ClaudeAdmissionResolution::NativeQueued(accepted))
                        } else {
                            Err(nexus_pty::headed_delivery_uncertain_error(error))
                        }
                    }
                },
                ClaudeAdmissionWait::Bounded(timeout) => {
                    match accepted.wait_accepted_or_queued(timeout).await {
                        Ok(ClaudeReceiptWaitOutcome::Accepted) => {
                            Ok(ClaudeAdmissionResolution::Accepted)
                        }
                        Ok(ClaudeReceiptWaitOutcome::Queued) => {
                            Ok(ClaudeAdmissionResolution::NativeQueued(accepted))
                        }
                        Err(error) => Err(nexus_pty::headed_delivery_uncertain_error(error)),
                    }
                }
            }
        }
    }
}

/// After the composer driver finished a bus input: `None` when it is delivered (its receipt
/// bound and accepted), or the settlement of a native queue receipt. Uses the shared
/// [`resolve_claude_admission`] rule.
async fn settle_claude_bus_admission(
    admission: nexus_contracts::OperatorPromptAdmission,
    accepted: crate::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration,
) -> Result<Option<nexus_contracts::NativeQueueSettlement>, String> {
    use nexus_contracts::OperatorPromptAdmission as Admission;
    match resolve_claude_admission(
        admission,
        accepted,
        ClaudeAdmissionWait::Bounded(Duration::from_secs(30)),
    )
    .await?
    {
        ClaudeAdmissionResolution::Written => {
            unreachable!("bus writes carry a receipt settlement")
        }
        ClaudeAdmissionResolution::Accepted => Ok(None),
        ClaudeAdmissionResolution::NativeQueued(accepted) => {
            let settlement = accepted.queued_settlement();
            match accepted.retain_bus_after_queue_admission() {
                Ok(Admission::NativeQueued) => Ok(Some(settlement)),
                Ok(Admission::Submitted) => Ok(None),
                Ok(Admission::Written) => unreachable!("retained receipts are queued or submitted"),
                // Queued natively, so never replayed: its outcome is unknown.
                Err(error) => Err(nexus_pty::headed_delivery_uncertain_error(format!(
                    "{error} after the input was queued; delivery outcome unknown"
                ))),
            }
        }
        ClaudeAdmissionResolution::Interrupted(_) => {
            unreachable!("bounded bus admission wait does not return Interrupted")
        }
    }
}

/// How a delivery run by [`run_held_delivery`] first resolved.
enum HeldDelivery<T> {
    /// The driver finished without a wait that has no deadline.
    Finished(Result<T, String>),
    /// The driver began such a wait and keeps running in the background.
    Held(BackgroundDelivery<T>),
}

/// A composer delivery running in its own task. Dropped before it is held (the caller was
/// cancelled), it is aborted like the inline delivery it replaces.
struct BackgroundDelivery<T> {
    task: Option<tokio::task::JoinHandle<Result<T, String>>>,
}

fn joined_delivery<T>(
    joined: Result<Result<T, String>, tokio::task::JoinError>,
) -> Result<T, String> {
    joined.unwrap_or_else(|error| {
        Err(nexus_pty::headed_delivery_uncertain_error(format!(
            "the delivery task failed: {error}; delivery outcome unknown"
        )))
    })
}

impl<T> BackgroundDelivery<T> {
    async fn finish(mut self) -> Result<T, String> {
        let task = self.task.take().expect("delivery task");
        joined_delivery(task.await)
    }
}

impl<T> Drop for BackgroundDelivery<T> {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Run a composer delivery in its own task under a [`headed_delivery::DeliveryScope`] that
/// reports a held wait, and wait until it finishes or holds. With `report_by` (a Lens prompt),
/// a delivery still running at that instant is reported as held too: it keeps running in the
/// background, so the caller's own deadline never cuts a delivery off. `prewrite` bounds the
/// driver's waits before its paste.
async fn run_held_delivery<T: Send + 'static>(
    report_by: Option<Instant>,
    prewrite: Option<Instant>,
    write_fence: Option<Arc<dyn headed_delivery::OperatorWriteFence>>,
    require_paste_before_hold: bool,
    delivery: impl std::future::Future<Output = Result<T, String>> + Send + 'static,
) -> HeldDelivery<T> {
    let (held_tx, mut held_rx) = tokio::sync::watch::channel(false);
    let (paste_tx, mut paste_rx) = if require_paste_before_hold {
        let (tx, rx) = tokio::sync::watch::channel(false);
        (Some(Arc::new(tx)), Some(rx))
    } else {
        (None, None)
    };
    let mut paste_rx_for_held = paste_rx.clone();
    let timing = crate::daemon::prompt_timing::current();
    let delivery_trace = crate::daemon::delivery_timeline::current_delivery_trace();
    let delivery_fut = headed_delivery::with_delivery_scope(
        headed_delivery::DeliveryScope {
            prewrite_deadline: prewrite,
            held: Some(Arc::new(held_tx)),
            write_fence,
            paste_written: paste_tx,
            ..Default::default()
        },
        delivery,
    );
    let mut background = BackgroundDelivery {
        task: Some(tokio::spawn(async move {
            let fut = async move {
                match timing {
                    Some(timing) => {
                        crate::daemon::prompt_timing::ACTIVE_PROMPT_TIMING
                            .scope(timing, delivery_fut)
                            .await
                    }
                    None => delivery_fut.await,
                }
            };
            match delivery_trace {
                Some(trace) => {
                    crate::daemon::delivery_timeline::ACTIVE_DELIVERY_TRACE
                        .scope(trace, fut)
                        .await
                }
                None => fut.await,
            }
        })),
    };
    enum First<T> {
        Done(Result<Result<T, String>, tokio::task::JoinError>),
        Held(bool),
    }
    let report = async {
        match report_by {
            Some(at) => {
                tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await;
                match paste_rx.as_mut() {
                    Some(rx) => rx.wait_for(|written| *written).await.is_ok(),
                    None => true,
                }
            }
            None => std::future::pending().await,
        }
    };
    let held_ready = async {
        if held_rx.wait_for(|held| *held).await.is_err() {
            return false;
        }
        match paste_rx_for_held.as_mut() {
            Some(rx) => rx.wait_for(|written| *written).await.is_ok(),
            None => true,
        }
    };
    let first = {
        let task = background.task.as_mut().expect("delivery task");
        tokio::select! {
            biased;
            joined = task => First::Done(joined),
            held = held_ready => First::Held(held),
            report_held = report => First::Held(report_held),
        }
    };
    match first {
        First::Done(joined) => {
            background.task = None;
            HeldDelivery::Finished(joined_delivery(joined))
        }
        First::Held(true) => HeldDelivery::Held(background),
        // The scope closed with the task before any hold was reported.
        First::Held(false) => HeldDelivery::Finished(background.finish().await),
    }
}

#[async_trait]
impl HarnessInput for ClaudeNativeHarness {
    /// Acceptance is the harness's own submit record and its records project a native turn end.
    fn headed_acp_turns(&self) -> bool {
        true
    }
    async fn send_bus_turn(
        &self,
        text: &str,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.send_bus_turn_observed(text, Arc::new(NoopBusAcceptance), context)
            .await
    }
    async fn send_bus_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.wait_for_model_source_unless_setup(CLAUDE_RAW_PROMPT_READY_TIMEOUT)
            .await?;
        // No wait for idle: a busy Claude queues the input natively. Operator prompts go first.
        let lane = tokio::time::timeout(BUS_INPUT_LANE_WAIT, self.completion.lock_bus_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "native binding was replaced before bus paste",
            ));
        }
        if self.completion.question_open() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                nexus_pty::WAITING_ON_A_QUESTION,
            ));
        }
        self.completion
            .before_model_sensitive_input_for(
                &*self.input,
                crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Bus,
            )
            .await?;
        let expected = self.input.submitted_text(text);
        let accepted = self
            .completion
            .register_bus_accepted_input(expected, observer);
        let context = context.with_receipt(
            self.completion.owner_id().to_string(),
            accepted.receipt_probe(),
        );
        let write = self.completion.mark_prompt_write();
        self.input.send_bus_turn(text, &context).await?;
        write.written();
        accepted.mark_delivered_to_tui(false);
        drop(lane);
        // Delivered on Claude's own receipt for this input (its UserPromptSubmit hook or
        // transcript record), never on turn completion: a long turn is not a failed delivery.
        accepted
            .wait_accepted(Duration::from_secs(600))
            .await
            .map_err(nexus_pty::headed_delivery_uncertain_error)
    }

    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        [nexus_contracts::headed_models::QUEUE_MODEL_SWITCH]
            .into_iter()
            .collect()
    }

    async fn acp_state(&self) -> nexus_contracts::PortResult<serde_json::Value> {
        let (_, native_session_before, _) = self.completion.switch_state();
        let catalog = if native_session_before.is_some() {
            let cached = self.completion.cached_model_catalog();
            if cached.is_none() {
                self.completion.trigger_background_model_catalog_discovery();
            }
            cached
        } else {
            None
        };
        let (_, native_session, _, _, _) = self.completion.switch_state_with_active();
        let catalog = catalog
            .as_ref()
            .filter(|_| native_session.is_some() && native_session == native_session_before);
        Ok(self.completion.build_acp_state(catalog))
    }

    async fn acp_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        use nexus_contracts::{
            background_ops::{BackgroundTaskParams, NEXUS_SESSION_BACKGROUND_TASK},
            codes,
            headed_models::{QueuedModelSwitchParams, QUEUE_MODEL_SWITCH},
            ContractError,
        };
        if method == NEXUS_SESSION_BACKGROUND_TASK {
            if !self.supports_background_active_task() {
                return Err(ContractError {
                    code: codes::METHOD_NOT_FOUND,
                    message: "this terminal backend does not support backgrounding active tasks"
                        .into(),
                }
                .into());
            }
            let _request: BackgroundTaskParams =
                serde_json::from_value(params).map_err(|error| ContractError {
                    code: codes::INVALID_PARAMS,
                    message: error.to_string(),
                })?;
            return match self.background_active_task().await {
                Ok(true) => Ok(serde_json::json!({ "outcome": "sent" })),
                Ok(false) => Ok(serde_json::json!({
                    "outcome": "not_sent",
                    "reason": "no active turn is running",
                })),
                Err(reason) => Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: reason,
                }
                .into()),
            };
        }
        if method != QUEUE_MODEL_SWITCH {
            return Err(ContractError {
                code: codes::METHOD_NOT_FOUND,
                message: "unsupported native configuration method".into(),
            }
            .into());
        }
        let request: QueuedModelSwitchParams =
            serde_json::from_value(params).map_err(|error| ContractError {
                code: codes::INVALID_PARAMS,
                message: error.to_string(),
            })?;
        let catalog = self
            .completion
            .discover_model_catalog()
            .await
            .ok_or_else(|| ContractError {
                code: codes::INVALID_PARAMS,
                message: "native_model_catalog_unavailable".into(),
            })?;
        Ok(self
            .completion
            .queue_model(self.input.clone(), &catalog, request)
            .await?)
    }

    fn busy_input_behavior(&self) -> nexus_contracts::BusyInputBehavior {
        if self.completion.is_current() {
            nexus_contracts::BusyInputBehavior::NativeComposerQueue
        } else {
            nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
        }
    }

    fn request_fast_turn_observation(&self) {
        self.completion.request_fast_observation_poll();
    }

    fn accepts_prompt_while_busy(&self) -> bool {
        self.busy_input_behavior() == nexus_contracts::BusyInputBehavior::NativeComposerQueue
    }

    fn admits_operator_prompt_while_busy(&self) -> bool {
        self.accepts_prompt_while_busy()
    }

    async fn submit_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        interrupt: bool,
    ) -> Result<(), String> {
        self.submit_observed(text, observer, interrupt, ObservedInput::Direct)
            .await?;
        Ok(())
    }

    async fn submit_bus_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::BusPromptAdmission, String> {
        Ok(
            match self
                .submit_observed(text, observer, false, ObservedInput::Bus)
                .await?
            {
                ObservedAdmission::Queued(settlement) => {
                    nexus_contracts::BusPromptAdmission::NativeQueued(settlement)
                }
                ObservedAdmission::Submitted
                | ObservedAdmission::Retained
                | ObservedAdmission::Written => nexus_contracts::BusPromptAdmission::Submitted,
            },
        )
    }

    async fn admit_operator_prompt(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        Ok(
            match self
                .submit_observed(text, observer, false, ObservedInput::Operator)
                .await?
            {
                ObservedAdmission::Submitted => nexus_contracts::OperatorPromptAdmission::Submitted,
                ObservedAdmission::Written => nexus_contracts::OperatorPromptAdmission::Written,
                ObservedAdmission::Retained | ObservedAdmission::Queued(_) => {
                    nexus_contracts::OperatorPromptAdmission::NativeQueued
                }
            },
        )
    }

    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        self.completion.observe_turn()
    }

    fn has_observed_open_turn(&self) -> bool {
        self.completion.has_open_turn()
    }
    async fn wait_for_observed_turn_completion(&self) {
        self.completion.wait_for_idle().await;
    }
    fn invalidate_observation_owner(&self) {
        self.completion.invalidate();
    }

    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.wait_for_model_source_unless_setup(CLAUDE_RAW_PROMPT_READY_TIMEOUT)
            .await?;
        // A held delivery can keep the lane with no deadline: defer, unwritten, past the bound.
        let lane = tokio::time::timeout(BUS_INPUT_LANE_WAIT, self.completion.lock_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        if self.completion.has_open_turn() {
            return Err("native turn is already open".into());
        }
        self.completion
            .before_model_sensitive_input(&*self.input)
            .await?;
        let observed = self.completion.snapshot();
        let write = self.completion.mark_prompt_write();
        self.input.send_turn(text).await?;
        write.written();
        drop(lane);
        self.completion
            .wait_after(observed, Duration::from_secs(600))
            .await
    }

    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.wait_for_model_source_unless_setup(CLAUDE_RAW_PROMPT_READY_TIMEOUT)
            .await?;
        // A held delivery can keep the lane with no deadline: defer, unwritten, past the bound.
        let lane = tokio::time::timeout(BUS_INPUT_LANE_WAIT, self.completion.lock_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        if self.completion.has_open_turn() {
            return Err("native turn is already open".into());
        }
        self.completion
            .before_model_sensitive_input(&*self.input)
            .await?;
        let expected = self.input.submitted_text(text);
        let accepted = self.completion.register_accepted_input(expected, observer);
        let write = self.completion.mark_prompt_write();
        self.input.send_turn(text).await?;
        write.written();
        accepted.mark_delivered_to_tui(false);
        drop(lane);
        accepted.wait(Duration::from_secs(600)).await
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::Terminal
    }

    async fn send_queued_now(&self) -> Result<bool, String> {
        // A bus delivery can hold the lane through its receipt; never wait it out unbounded.
        let _lane = tokio::time::timeout(SEND_NOW_LANE_WAIT, self.completion.lock_operator_input())
            .await
            .map_err(|_| {
                "the input lane is busy with another delivery; send now was not pressed"
            })?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        self.input.send_queued_now().await
    }

    fn supports_background_active_task(&self) -> bool {
        self.input.supports_background_active_task()
    }

    async fn background_active_task(&self) -> Result<bool, String> {
        if !self.input.supports_background_active_task() {
            return Err("this terminal backend does not support backgrounding active tasks".into());
        }
        let _lane = tokio::time::timeout(SEND_NOW_LANE_WAIT, self.completion.lock_operator_input())
            .await
            .map_err(|_| {
                "the input lane is busy with another delivery; background task key was not pressed"
            })?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        if !self.completion.has_open_turn() {
            return Ok(false);
        }
        self.input.background_active_task().await
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        Box::pin(self.interrupt_active_turn_inner(true)).await
    }

    async fn stop_active_turn(&self) -> Result<(), String> {
        let captured = self
            .input
            .operator_prompt_screen()
            .and_then(|terminal| capture_claude_stop_queue(terminal, self.completion.as_ref()));
        Box::pin(self.interrupt_active_turn_inner(captured.is_none())).await?;
        if let Some((captured, human)) = captured {
            self.completion.request_fast_observation_poll();
            tokio::spawn(continue_claude_stop_queue(
                self.input.clone(),
                self.completion.clone(),
                captured,
                human,
            ));
        }
        Ok(())
    }

    async fn stop_active_turn_with_outcome(
        &self,
        deliver_queued: bool,
    ) -> Result<nexus_pty::HeadedStopOutcome, String> {
        self.stop_active_turn_bounded(
            deliver_queued,
            CLAUDE_STOP_PROOF_WINDOW,
            CLAUDE_STOP_FINAL_SETTLE,
        )
        .await
    }

    async fn compact(&self) -> Result<(), String> {
        let hold_timeout = nexus_harness_claude::native::model_switch::HOLD_TIMEOUT;
        // Never wait out a held delivery or hold the input lane past HOLD_TIMEOUT (8s).
        let _lane = tokio::time::timeout(CONTROL_LANE_WAIT, self.completion.lock_operator_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        tokio::time::timeout(hold_timeout, async {
            self.completion
                .before_model_sensitive_input(&*self.input)
                .await?;
            self.input.compact().await
        })
        .await
        .map_err(|_| {
            "compact_not_executed: timed out after 8s; input lane released".to_owned()
        })?
    }

    async fn compact_with_instructions(
        &self,
        instructions: Option<&str>,
    ) -> Result<nexus_pty::HeadedCompactOutcome, String> {
        let hold_timeout = nexus_harness_claude::native::model_switch::HOLD_TIMEOUT;
        let before_seq = {
            let _lane =
                tokio::time::timeout(CONTROL_LANE_WAIT, self.completion.lock_operator_input())
                    .await
                    .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
            if !self.completion.is_current() {
                return Err("native binding was replaced".into());
            }
            let seq = self.completion.compaction_seq();
            tokio::time::timeout(hold_timeout, async {
                self.completion
                    .before_model_sensitive_input(&*self.input)
                    .await?;
                self.input.compact_with_instructions(instructions).await
            })
            .await
            .map_err(|_| {
                "compact_not_executed: timed out after 8s; input lane released".to_owned()
            })??;
            seq
        };
        self.completion.request_fast_observation_poll();
        match self
            .completion
            .wait_for_compaction_sign(before_seq, CLAUDE_COMPACT_SIGN_WINDOW)
            .await?
        {
            Some(crate::daemon::claude_native_forwarder::ClaudeCompactionSignal::Ended) => {
                Ok(nexus_pty::HeadedCompactOutcome::Compacted {
                    evidence: "claude-compact-hook".into(),
                })
            }
            Some(crate::daemon::claude_native_forwarder::ClaudeCompactionSignal::Started) => {
                Ok(nexus_pty::HeadedCompactOutcome::Started {
                    evidence: "pre-compact-hook".into(),
                })
            }
            Some(crate::daemon::claude_native_forwarder::ClaudeCompactionSignal::Refused(
                detail,
            )) => Err(format!("compact_refused: {detail}")),
            None => Ok(nexus_pty::HeadedCompactOutcome::Unknown {
                reason: "unknown, no sign from Claude".into(),
            }),
        }
    }

    fn is_alive(&self) -> bool {
        self.input.is_alive()
    }

    fn check_input_health(&self) -> nexus_pty::InputHealth {
        self.input.check_input_health()
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        self.input.check_prompt_readiness()
    }
}

/// Antigravity native input coupled to its structured `PreInvocation` / `Stop(fullyIdle=true)`
/// hook boundary.
struct AntigravityNativeHarness {
    model_choice: Arc<native_model_choice::NativeModelChoice>,
    input: Arc<dyn HarnessInput>,
    completion: Arc<AntigravityTurnCompletion>,
    /// Daemon-owned screen of this terminal, read for agy's native queue rows.
    terminal: Option<Arc<ScreenModelBackend>>,
}

const ANTIGRAVITY_RAW_PASTE_SETTLE: Duration = Duration::from_millis(150);

/// Raw-PTY Antigravity input waiting on the `> ` + `────────` composer box, preserving active
/// human drafts, submitting via verified bracketed paste + CR, and interrupting via Escape.
struct AntigravityRawPtyInput {
    input: Arc<dyn HarnessInput>,
    terminal: Arc<ScreenModelBackend>,
    completion: Arc<AntigravityTurnCompletion>,
}

#[async_trait]
impl HarnessInput for AntigravityRawPtyInput {
    async fn send_bus_turn(
        &self,
        text: &str,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        if context.has_receipt_probe()
            && !context.owner_matches(&self.completion.owner_id().to_string())
        {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "bus input owner does not match the captured terminal",
            ));
        }
        self.deliver(
            text,
            &|| context.was_accepted(),
            true,
            nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(text),
        )
        .await
    }

    async fn send_turn(&self, text: &str) -> Result<(), String> {
        // Legacy idle-turn contract (`send_turn`, `/compact`): unchanged composer driver.
        write_headed_raw_prompt(
            self.input.as_ref(),
            self.terminal.as_ref(),
            self.completion.as_ref(),
            Self::COMPOSER_PROFILE,
            text,
            false,
        )
        .await
    }

    fn submitted_text<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        nexus_pty::bracketed_paste_text(text)
    }

    async fn submit_prompt(&self, text: &str) -> Result<(), String> {
        self.deliver(
            text,
            &|| false,
            false,
            nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
        )
        .await
    }

    async fn submit_prompt_with_receipt(
        &self,
        text: &str,
        accepted: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        // The native wrapper's probe covers agy's receipt and its native queue row; the wrapper
        // tells them apart.
        // A Lens prompt is the operator: it never yields to itself.
        self.deliver(
            text,
            accepted,
            false,
            nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
        )
        .await?;
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    }

    async fn submit_bus_prompt_with_receipt(
        &self,
        text: &str,
        accepted: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        // Bus input yields the composer to a waiting Lens prompt until it pastes.
        self.deliver(
            text,
            accepted,
            true,
            nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(text),
        )
        .await?;
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    }

    async fn send_queued_now(&self) -> Result<bool, String> {
        wait_daemon_keys_quiet(&self.terminal).await;
        antigravity_send_queued_now_async(&self.terminal, self.completion.as_ref()).await
    }

    fn supports_background_active_task(&self) -> bool {
        true
    }

    async fn background_active_task(&self) -> Result<bool, String> {
        wait_daemon_keys_quiet(&self.terminal).await;
        fenced_background_task_key(&self.terminal, self.completion.as_ref()).await
    }

    fn operator_prompt_screen(&self) -> Option<&ScreenModelBackend> {
        Some(&self.terminal)
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        fenced_interrupt_key_async(&self.terminal, self.completion.as_ref())
            .await
            .map(|_| ())
    }

    async fn compact(&self) -> Result<(), String> {
        self.send_turn("/compact").await
    }

    fn is_alive(&self) -> bool {
        self.input.is_alive()
    }

    fn check_input_health(&self) -> nexus_pty::InputHealth {
        match self.input.check_input_health() {
            nexus_pty::InputHealth::Healthy => screen_model_input_health(&self.terminal),
            other => other,
        }
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        match self.input.check_input_health() {
            nexus_pty::InputHealth::Healthy => {
                screen_model_prompt_readiness(&self.terminal, TuiSubmitStrategy::Antigravity)
            }
            nexus_pty::InputHealth::Dead => {
                nexus_pty::PromptReadiness::NotReady("backend_dead".into())
            }
            nexus_pty::InputHealth::Unresponsive(reason) => {
                nexus_pty::PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}

impl AntigravityRawPtyInput {
    const COMPOSER_PROFILE: HeadedComposerProfile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: ANTIGRAVITY_RAW_PASTE_SETTLE,
        label: "headed raw PTY",
    };

    /// The shared composer driver. Antigravity receipts stay in its native wrapper.
    async fn deliver(
        &self,
        text: &str,
        accepted: &(dyn Fn() -> bool + Sync),
        yields_to_operator: bool,
        receipt_kind: nexus_common::input_receipt::InputReceiptKind,
    ) -> Result<(), String> {
        headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: self.input.as_ref(),
                terminal: self.terminal.as_ref(),
                owner: self.completion.as_ref(),
                strategy: Self::COMPOSER_PROFILE.strategy,
                append_trailing_newline: Self::COMPOSER_PROFILE.append_trailing_newline,
                label: Self::COMPOSER_PROFILE.label,
                yields_to_operator,
            },
            text,
            &headed_delivery::DeliveryEvidence {
                accepted,
                native_queue: false,
                receipt_kind,
            },
            headed_delivery::DeliveryTiming {
                paste_settle: Self::COMPOSER_PROFILE.paste_settle,
                ..Default::default()
            },
        )
        .await
        .map(|_| ())
    }
}

/// agy's "send immediately" for its native queue: Alt+M, only while agy offers it on a queue entry
/// directly above its composer.
#[allow(dead_code)]
fn antigravity_send_queued_now(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<bool, String> {
    let writer = terminal.attach().writer;
    let _lane = owner.raw_write_lane().lock().unwrap();
    // No attached keystroke lands between this read and the key.
    let _keys = terminal.lock_key_fence();
    if !antigravity_send_queued_now_ready(terminal, owner)? {
        return Ok(false);
    }
    writer.write_bytes(nexus_harness_antigravity::native::input_queue::SEND_NOW_KEY)?;
    Ok(true)
}

async fn antigravity_send_queued_now_async(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<bool, String> {
    let pending = {
        let _lane = owner.raw_write_lane().lock().unwrap();
        let _keys = terminal.lock_key_fence();
        if !antigravity_send_queued_now_ready(terminal, owner)? {
            return Ok(false);
        }
        let expected_mux_viewer_seq = terminal.human_input_snapshot().mux_viewer_seq;
        terminal.begin_automated_delivery_write(
            nexus_harness_antigravity::native::input_queue::SEND_NOW_KEY,
            expected_mux_viewer_seq,
        )
    };
    pending.wait().await.map_err(|e| e.to_string())?;
    Ok(true)
}

fn antigravity_send_queued_now_ready(
    terminal: &ScreenModelBackend,
    owner: &dyn HeadedTurnState,
) -> Result<bool, String> {
    if !owner.is_current() {
        return Err("native binding was replaced".into());
    }
    if terminal.daemon_keys_quiet_remaining().is_some() {
        return Err("an interrupt key was just sent; send now was not pressed".into());
    }
    if owner.question_open() {
        return Err(nexus_pty::WAITING_ON_A_QUESTION.into());
    }
    let Some(screen) = terminal.contents_for_input() else {
        return Err("terminal screen evidence is unavailable".into());
    };
    if TuiSubmitStrategy::Antigravity
        .blocking_dialog(&screen)
        .is_some()
    {
        return Err(nexus_pty::WAITING_ON_A_QUESTION.into());
    }
    if !nexus_harness_antigravity::native::input_queue::send_now_available(&screen) {
        return Ok(false);
    }
    // The key acts on agy's composer too: never with the operator's draft in it.
    let (full, non_dim) = terminal.draft_panes_for(TuiSubmitStrategy::Antigravity);
    if TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim)
        != nexus_pty::ComposerDraftState::Empty
    {
        return Err("the composer holds a draft; send now was not pressed".into());
    }
    Ok(true)
}

/// Capture one offered native queue row through the binding's input policy.
fn antigravity_stop_queue_row(
    terminal: &ScreenModelBackend,
) -> Option<nexus_harness_antigravity::native::input_queue::QueueEntry> {
    let screen =
        terminal.stop_queue_admission_screen(AntigravityRawPtyInput::COMPOSER_PROFILE.strategy)?;
    nexus_harness_antigravity::native::input_queue::StopQueuePolicy.capture(&screen)
}

fn antigravity_stop_queue_view(
    terminal: &ScreenModelBackend,
    text: &str,
    queue_row: &nexus_harness_antigravity::native::input_queue::QueueEntry,
) -> StopQueueView {
    let screen = terminal
        .stop_queue_continuation_screen(AntigravityRawPtyInput::COMPOSER_PROFILE.strategy, text);
    nexus_harness_antigravity::native::input_queue::StopQueuePolicy.continuation(
        &screen,
        text,
        queue_row,
    )
}

fn capture_antigravity_stop_queue(
    terminal: &ScreenModelBackend,
    completion: &AntigravityTurnCompletion,
) -> Option<(
    AntigravityStopQueueInput,
    nexus_pty::HumanInputSnapshot,
    nexus_harness_antigravity::native::input_queue::QueueEntry,
)> {
    let _raw = completion.raw_write_lane.lock().unwrap();
    let _keys = terminal.lock_key_fence();
    let human = terminal.human_input_snapshot();
    if completion.question_open() {
        return None;
    }
    let row = antigravity_stop_queue_row(terminal)?;
    let captured = completion.capture_stop_queue_input(&row)?;
    terminal.with_input_generation_and_mux_seq(human.seq, human.mux_viewer_seq, || {
        (captured, human, row)
    })
}

async fn continue_antigravity_stop_queue(
    input: Arc<dyn HarnessInput>,
    terminal: Option<Arc<ScreenModelBackend>>,
    completion: Arc<AntigravityTurnCompletion>,
    captured: AntigravityStopQueueInput,
    human: nexus_pty::HumanInputSnapshot,
    queue_row: nexus_harness_antigravity::native::input_queue::QueueEntry,
) {
    let result = tokio::time::timeout(STOP_QUEUE_CONTINUATION_TIMEOUT, async {
        loop {
            let Some(terminal) = terminal
                .as_deref()
                .or_else(|| input.operator_prompt_screen())
            else {
                return;
            };
            let current_human = terminal.human_input_snapshot();
            if !input.is_alive()
                || !completion.stop_queue_input_pending(&captured)
                || completion.question_open()
                || current_human.seq != human.seq
                || current_human.mux_viewer_seq != human.mux_viewer_seq
            {
                return;
            }
            match antigravity_stop_queue_view(terminal, &captured.text, &queue_row) {
                StopQueueView::Refuse => return,
                StopQueueView::WaitForRedraw => {
                    tokio::time::sleep(STOP_QUEUE_CONTINUATION_POLL).await;
                    continue;
                }
                StopQueueView::Ready(_) => {}
            }
            let Some(_input_lane) = completion.try_lock_operator_input() else {
                tokio::time::sleep(STOP_QUEUE_CONTINUATION_POLL).await;
                continue;
            };
            let mut refused = false;
            let pending =
                {
                    let _raw = completion.raw_write_lane.lock().unwrap();
                    let _keys = terminal.lock_key_fence();
                    if completion.question_open() {
                        refused = true;
                        None
                    } else if terminal.daemon_keys_quiet_remaining().is_some() {
                        None
                    } else {
                        completion.with_stopped_queue_input(&captured, || {
                            terminal
                                .with_input_generation_and_mux_seq(
                                    human.seq,
                                    human.mux_viewer_seq,
                                    || {
                                        let key = match antigravity_stop_queue_view(
                                            terminal,
                                            &captured.text,
                                            &queue_row,
                                        ) {
                                            StopQueueView::Ready(key) => key,
                                            StopQueueView::WaitForRedraw => return None,
                                            StopQueueView::Refuse => {
                                                refused = true;
                                                return None;
                                            }
                                        };
                                        Some(terminal.begin_automated_fenced_write(
                                            key,
                                            human.mux_viewer_seq,
                                        ))
                                    },
                                )
                                .flatten()
                        })
                    }
                };
            if refused {
                return;
            }
            if let Some(pending) = pending {
                if let Err(error) = pending.wait().await {
                    tracing::warn!(%error, "Stop queue key outcome unknown");
                }
                return;
            }
            drop(_input_lane);
            tokio::time::sleep(STOP_QUEUE_CONTINUATION_POLL).await;
        }
    })
    .await;
    if result.is_err() {
        tracing::debug!(
            "Stop queue continuation expired; original receipt remains pending"
        );
    }
}

/// A queued agy input on the direct (explicit steer / direct prompt) and idle bus-turn paths waits
/// this long for its receipt. Bus input on dispatch's native-queue path and Lens prompts return at
/// the queue row instead and settle on the receipt later.
const ANTIGRAVITY_NATIVE_QUEUE_RECEIPT_WAIT: Duration = Duration::from_secs(3600);
/// After agy's own receipt is seen, the acceptance callback finishes within this bound.
const ANTIGRAVITY_ACCEPTANCE_CALLBACK_WAIT: Duration = Duration::from_secs(30);
/// Brief render settle before retrying automatic `Alt+M` once if agy painted the tray row one
/// frame before `(alt+m to send immediately)`.
const ANTIGRAVITY_AUTO_SEND_NOW_RETRY_DELAY: Duration = Duration::from_millis(150);

async fn try_auto_send_now_holding_lane(
    input: &Arc<dyn HarnessInput>,
    completion: &Arc<AntigravityTurnCompletion>,
    already_receipted: &(dyn Fn() -> bool + Send + Sync),
) {
    if !completion.should_auto_send_now() {
        return;
    }
    let before = completion.observe_native_queue("");
    let tray_count = before.tray_count;
    let message_count = before.tray_message_count.max(tray_count);
    let mut pressed = input.send_queued_now().await;
    if matches!(pressed, Ok(false)) && !already_receipted() && completion.is_current() {
        tokio::time::sleep(ANTIGRAVITY_AUTO_SEND_NOW_RETRY_DELAY).await;
        if !already_receipted() && completion.should_auto_send_now() {
            pressed = input.send_queued_now().await;
        }
    }
    match pressed {
        Ok(true) => {
            completion.record_send_now(
                nexus_contracts::NativeQueueSendNowTrigger::AutoThreshold,
                tray_count,
                message_count,
            );
            completion.request_fast_observation_poll();
            tracing::info!(
                target: "nexus::pty_supervisor",
                tray_count,
                message_count,
                "auto-pressed Alt+M after headed agy queue tray reached 10 waiting messages"
            );
        }
        Ok(false) => {
            tracing::debug!(
                target: "nexus::pty_supervisor",
                "agy send-now hint unavailable when tray reached threshold; keeping items in tray"
            );
        }
        Err(error) => {
            tracing::debug!(
                target: "nexus::pty_supervisor",
                %error,
                "skipped automatic Alt+M due to safety fence; keeping items in tray"
            );
        }
    }
}

impl AntigravityNativeHarness {
    /// Fast pre-lane check for an interactive setup/sign-in/trust screen.
    fn check_setup_screen(&self) -> Result<(), String> {
        let screen = self
            .terminal
            .as_deref()
            .or_else(|| self.input.operator_prompt_screen());
        if let Some(screen) = screen {
            if let Some(action) = detect_headed_setup_screen(
                screen,
                AntigravityRawPtyInput::COMPOSER_PROFILE.strategy,
            ) {
                return Err(nexus_pty::headed_operator_action_deferred_error(action));
            }
        }
        Ok(())
    }

    /// The delivery probe for one input: agy's own receipt for it (`PreInvocation` or transcript
    /// `USER_INPUT`), or a fresh agy queue row previewing it above the composer. The composer
    /// driver stops pressing Enter on either; the caller tells them apart with `receipt`.
    fn delivery_probe(
        &self,
        receipt: Arc<dyn Fn() -> bool + Send + Sync>,
        written: &str,
        receipt_kind: nexus_common::input_receipt::InputReceiptKind,
    ) -> Arc<dyn Fn() -> bool + Send + Sync> {
        let Some(terminal) = self.terminal.clone() else {
            return receipt;
        };
        let written = written.to_owned();
        use nexus_harness_antigravity::native::input_queue::{
            native_queue_entries, queue_entry_shows_with_kind,
        };

        let before = terminal
            .contents_for_input()
            .map_or_else(Vec::new, |screen| native_queue_entries(&screen));
        let completion = self.completion.clone();
        Arc::new(move || {
            receipt()
                || terminal.contents_for_input().is_some_and(|screen| {
                    queue_grew_for_input(
                        &before,
                        &native_queue_entries(&screen),
                        &written,
                        |entry| &entry.preview,
                        |entry, written| queue_entry_shows_with_kind(entry, written, &receipt_kind),
                        |prefix| completion.has_unique_queue_prefix(&written, prefix),
                    )
                })
        })
    }

    /// Settle after the write: delivered once agy's receipt arrives; queued (accepted, never
    /// replayed) when only agy's queue row showed it. Failures after the write are uncertain.
    async fn settle_written(
        accepted: &AntigravityAcceptedInputRegistration,
        queued: bool,
    ) -> Result<(), String> {
        let wait = if queued {
            ANTIGRAVITY_NATIVE_QUEUE_RECEIPT_WAIT
        } else {
            ANTIGRAVITY_ACCEPTANCE_CALLBACK_WAIT
        };
        accepted
            .wait_accepted(wait)
            .await
            .map_err(nexus_pty::headed_delivery_uncertain_error)
    }

    /// Typed input into agy, by kind (see [`ObservedInput`]). Operator input (Lens prompts):
    /// question hold without the lane, then the lane ahead of bus input; retained at agy's queue
    /// row. Direct input (explicit steer, direct prompts): same lane, waits for the receipt. Bus
    /// input on dispatch's native-queue path: never held here (dispatch parks it on a question),
    /// yields to Lens prompts until it pastes, and returns at agy's queue row with a settlement
    /// for the later receipt, so a long agy turn never runs out dispatch's completion timeout.
    async fn submit_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        interrupt: bool,
        kind: ObservedInput,
    ) -> Result<ObservedAdmission, String> {
        self.check_setup_screen()?;
        let bus = kind == ObservedInput::Bus;
        let operator = kind == ObservedInput::Operator;
        let started = Instant::now();
        let (report_by, prewrite) = operator_deadlines(started);
        let prewrite = operator.then_some(prewrite);
        let hold_until = prewrite.map_or(started + OPERATOR_QUESTION_HOLD, |limit| {
            limit.min(started + OPERATOR_QUESTION_HOLD)
        });
        let putbacks = self.completion.bus_lane_putbacks();
        let lane = loop {
            if self.completion.question_open() {
                if bus || Instant::now() >= hold_until {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(
                        nexus_pty::WAITING_ON_A_QUESTION,
                    ));
                }
                tokio::time::sleep(OPERATOR_QUESTION_RECHECK).await;
                continue;
            }
            // Never wait for the lane past the caller's budget: a delivery can hold it while
            // its paste waits behind a question or the operator's typing.
            let lane_deadline = if bus {
                Instant::now() + BUS_INPUT_LANE_WAIT
            } else {
                hold_until
            };
            let putbacks_before = putbacks.load(std::sync::atomic::Ordering::SeqCst);
            let lane = match tokio::time::timeout_at(
                tokio::time::Instant::from_std(lane_deadline),
                async {
                    if bus {
                        self.completion.lock_bus_input().await
                    } else {
                        self.completion.lock_operator_prompt_input().await
                    }
                },
            )
            .await
            {
                Ok(lane) => lane,
                Err(_) => return Err(nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY)),
            };
            if bus && putbacks.load(std::sync::atomic::Ordering::SeqCst) != putbacks_before {
                return Err(nexus_pty::headed_pre_entry_deferred_error(
                    EARLIER_BUS_INPUT_FIRST,
                ));
            }
            if !self.completion.question_open() {
                break lane;
            }
            drop(lane);
        };
        if !self.completion.is_current() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "native binding was replaced before bus paste",
            ));
        }
        // Pre-write refusal: never evict an admitted queue receipt to make room. Bus backlog has
        // its own capacity, so it never refuses a Lens prompt. If the tray is already full and
        // auto-Alt+M is eligible (e.g. a prior draft fence cleared), nudge Alt+M before deferring
        // #17+ into Nexus's FIFO overflow queue.
        if bus && self.completion.bus_native_queue_is_full() {
            try_auto_send_now_holding_lane(&self.input, &self.completion, &|| false).await;
            self.completion.notify_queue_state_changed();
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "agy's native queue receipt capacity for bus input is reached; nothing was written",
            ));
        }
        if operator && self.completion.native_queue_is_full() {
            return Err(
                crate::daemon::antigravity_native_forwarder::ANTIGRAVITY_NATIVE_QUEUE_FULL.into(),
            );
        }
        let expected = self.input.submitted_text(text).into_owned();
        let receipt_kind = if bus {
            nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(&expected)
        } else {
            nexus_common::input_receipt::InputReceiptKind::exact_prompt()
        };
        let accepted = self.completion.register_accepted_input_with_kind(
            expected.clone(),
            observer.clone(),
            receipt_kind.clone(),
        );
        if interrupt {
            self.input.interrupt_active_turn().await?;
            tokio::time::sleep(ANTIGRAVITY_RAW_PASTE_SETTLE).await;
            if !self.completion.is_current() {
                return Err("native binding was replaced".into());
            }
        }
        let receipt = accepted.receipt_probe();
        let probe = self.delivery_probe(receipt.clone(), &expected, receipt_kind);
        if bus {
            return self.submit_bus(text, accepted, receipt, probe, lane).await;
        }
        if operator {
            // As for Claude: held, or still delivering at its report deadline, a Lens prompt is
            // reported natively queued and finishes in the background with the lane.
            let input = self.input.clone();
            let owned_text = text.to_owned();
            let delivery_probe = probe.clone();
            let completion = self.completion.clone();
            match run_held_delivery(Some(report_by), prewrite, None, false, async move {
                let result = input
                    .submit_prompt_with_receipt(&owned_text, delivery_probe.as_ref())
                    .await;
                if matches!(&result, Err(error) if operator_prompt_not_written(error)) {
                    completion.reserve_operator_retry(OPERATOR_RETRY_RESERVE);
                }
                drop(lane);
                result
            })
            .await
            {
                HeldDelivery::Finished(result) => {
                    result?;
                }
                HeldDelivery::Held(delivery) => {
                    let requeue = crate::daemon::input_priority::operator_attempt()
                        .map(|attempt| attempt.requeue);
                    tokio::spawn(finish_held_agy_operator_prompt(
                        delivery,
                        accepted,
                        receipt,
                        observer.clone(),
                        requeue,
                    ));
                    return Ok(ObservedAdmission::Retained);
                }
            }
        } else {
            headed_delivery::with_delivery_scope(
                headed_delivery::DeliveryScope::default(),
                self.input.submit_prompt_with_receipt(text, probe.as_ref()),
            )
            .await?;
            // The lane is held through the receipt or agy's queue row, never a queued wait.
            drop(lane);
        }
        let queued = !receipt();
        if operator && queued {
            let retained = retain_agy_operator(accepted, observer.clone());
            if retained {
                if self.completion.should_auto_send_now() {
                    if let Ok(_send_now_lane) = tokio::time::timeout(
                        SEND_NOW_LANE_WAIT,
                        self.completion.lock_operator_input(),
                    )
                    .await
                    {
                        try_auto_send_now_holding_lane(&self.input, &self.completion, &|| false)
                            .await;
                    }
                }
                self.completion.notify_queue_state_changed();
            }
            return Ok(if retained {
                ObservedAdmission::Retained
            } else {
                ObservedAdmission::Submitted
            });
        }
        if operator {
            // Receipted: its acceptance callback is waited for only until the report deadline;
            // past it the prompt is reported natively queued and its receipt still delivers it.
            let wait = report_by
                .saturating_duration_since(Instant::now())
                .min(ANTIGRAVITY_ACCEPTANCE_CALLBACK_WAIT);
            if accepted.wait_accepted(wait).await.is_ok() {
                return Ok(ObservedAdmission::Submitted);
            }
            return Ok(if retain_agy_operator(accepted, observer.clone()) {
                ObservedAdmission::Retained
            } else {
                ObservedAdmission::Submitted
            });
        }
        Self::settle_written(&accepted, queued).await?;
        Ok(ObservedAdmission::Submitted)
    }

    /// Bus input: written holding the lane through agy's receipt or queue row.
    ///
    /// A tray row releases the input lane but remains dispatching until native acceptance.
    /// Keep the registration so:
    /// 1. the 16-item tray cap still protects agy and holds #17+ in Nexus's FIFO overflow queue;
    /// 2. reaching 10 waiting messages in the tray automatically presses `Alt+M` under full
    ///    composer/dialog safety fences;
    /// 3. `PreInvocation` / transcript acceptance still emits `user_input` once without double-echo
    ///    and clears the tray entry for Lens (`T-1120`).
    async fn submit_bus(
        &self,
        text: &str,
        accepted: crate::daemon::antigravity_native_forwarder::AntigravityAcceptedInputRegistration,
        receipt: Arc<dyn Fn() -> bool + Send + Sync>,
        probe: Arc<dyn Fn() -> bool + Send + Sync>,
        lane: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<ObservedAdmission, String> {
        let input = self.input.clone();
        let owned_text = text.to_owned();
        let completion = self.completion.clone();
        let parked = ParkedLane::new(self.completion.bus_lane_putbacks());
        let park = parked.clone();
        let delivery = run_held_delivery(None, None, None, false, async move {
            let admission = input
                .submit_bus_prompt_with_receipt(&owned_text, probe.as_ref())
                .await;
            match admission {
                Ok(_) => {
                    if !receipt() {
                        let settlement = accepted.queued_settlement();
                        accepted.retain_bus_after_queue_admission();
                        try_auto_send_now_holding_lane(&input, &completion, receipt.as_ref()).await;
                        completion.notify_queue_state_changed();
                        drop(lane);
                        Ok(Some(settlement))
                    } else {
                        drop(lane);
                        Self::settle_written(&accepted, false).await?;
                        completion.notify_queue_state_changed();
                        Ok(None)
                    }
                }
                Err(error) => {
                    let result = Err(error);
                    park.park_if_unsubmitted(lane, &result);
                    result
                }
            }
        });
        match delivery.await {
            HeldDelivery::Finished(admission) => Ok(match admission? {
                Some(settlement) => ObservedAdmission::Queued(settlement),
                None => ObservedAdmission::Submitted,
            }),
            HeldDelivery::Held(delivery) => Ok(ObservedAdmission::Queued(
                parked.keep_until_dropped(Box::pin(async move {
                    match delivery.finish().await? {
                        Some(settlement) => settlement.await,
                        None => Ok(()),
                    }
                })),
            )),
        }
    }
}

/// The agy counterpart of [`finish_held_claude_operator_prompt`].
async fn finish_held_agy_operator_prompt(
    delivery: BackgroundDelivery<nexus_contracts::OperatorPromptAdmission>,
    accepted: crate::daemon::antigravity_native_forwarder::AntigravityAcceptedInputRegistration,
    receipt: Arc<dyn Fn() -> bool + Send + Sync>,
    observer: Arc<dyn TurnAcceptanceObserver>,
    requeue: Option<Arc<dyn Fn() -> Duration + Send + Sync>>,
) {
    match delivery.finish().await {
        Ok(_) if !receipt() => {
            // Only agy's queue row showed it: bound to its later receipt.
            retain_agy_operator(accepted, observer.clone());
        }
        Ok(_) => {
            if let Err(error) = AntigravityNativeHarness::settle_written(&accepted, false).await {
                observer.delivery_unknown(&error).await;
            }
        }
        Err(error) if operator_prompt_not_written(&error) => {
            tracing::info!(%error, "held Lens prompt ended with nothing submitted; its command is retried");
            if let Some(requeue) = requeue {
                accepted.reserve_operator_retry(requeue() + OPERATOR_RETRY_RESERVE);
            }
            drop(accepted);
        }
        Err(error) => {
            observer.delivery_unknown(&error).await;
        }
    }
}

struct PtyScreenRewindDriver {
    completion: Arc<AntigravityTurnCompletion>,
    screen: Arc<ScreenModelBackend>,
    handle: tokio::runtime::Handle,
}

impl nexus_harness_antigravity::native::rewind::TerminalRewindDriver for PtyScreenRewindDriver {
    fn is_prompt_idle(&self) -> Result<bool, String> {
        if self.completion.has_open_turn() {
            return Ok(false);
        }
        let strategy = AntigravityRawPtyInput::COMPOSER_PROFILE.strategy;
        Ok(self
            .screen
            .with_input_frame(strategy, |frame| strategy.prompt_rendered(&frame.full))
            .unwrap_or(false))
    }

    fn has_human_draft(&self) -> Result<bool, String> {
        if !TerminalBackend::saved_drafts(self.screen.as_ref()).is_empty() {
            return Ok(true);
        }
        let strategy = AntigravityRawPtyInput::COMPOSER_PROFILE.strategy;
        Ok(self
            .screen
            .with_input_frame(strategy, |frame| {
                matches!(
                    strategy.inspect_composer_draft(&frame.full, &frame.non_dim),
                    nexus_pty::ComposerDraftState::Readable(_)
                )
            })
            .unwrap_or(false))
    }

    fn capture_pane(&self) -> Result<String, String> {
        self.screen
            .contents_for_input()
            .ok_or_else(|| "headed Antigravity terminal pane is unavailable".to_string())
    }

    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        let mux_viewer_seq = self.screen.human_input_snapshot().mux_viewer_seq;
        self.handle
            .block_on(self.screen.write_automated_fenced(bytes, mux_viewer_seq))
            .map_err(|err| err.to_string())
    }
}

#[async_trait]
impl HarnessInput for AntigravityNativeHarness {
    /// Acceptance is the harness's own submit record and its records project a native turn end.
    fn headed_acp_turns(&self) -> bool {
        true
    }
    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        [
            nexus_contracts::headed_models::QUEUE_MODEL_SWITCH,
            nexus_contracts::history_ops::NEXUS_SESSION_REWIND,
        ]
        .into_iter()
        .collect()
    }

    async fn acp_state(&self) -> nexus_contracts::PortResult<serde_json::Value> {
        let root = self.completion.model_binding();
        let catalog_ref = if root.is_some() && self.terminal.is_some() {
            let cached = self.model_choice.cached_catalog();
            if cached.is_none() {
                self.model_choice.trigger_background_catalog_discovery();
            }
            cached
        } else {
            None
        };
        let catalog = catalog_ref.map(|catalog| catalog.json());
        let root = self
            .completion
            .model_binding()
            .filter(|current| root.as_ref() == Some(current));
        let available = root.is_some() && catalog.is_some();
        let mut methods: std::collections::BTreeSet<&'static str> = if available {
            [nexus_contracts::headed_models::QUEUE_MODEL_SWITCH]
                .into_iter()
                .collect()
        } else {
            Default::default()
        };
        if self.terminal.is_some() {
            methods.insert(nexus_contracts::history_ops::NEXUS_SESSION_REWIND);
        }
        let (revision, switch) = self
            .model_choice
            .snapshot(&self.completion.owner_id().to_string());
        let reported_active = root
            .as_deref()
            .zip(self.terminal.as_ref())
            .and_then(|(root, terminal)| self.model_choice.configured(root, terminal, catalog_ref));
        Ok(serde_json::json!({
            "backend":"headed", "revision":revision, "initialize":null, "session":null, "methods":methods,
            "reason":(!available).then_some("native_model_catalog_unavailable"),
            "modelCatalog":catalog.filter(|_| available), "nativeSessionId":root, "modelSwitch":switch, "reportedActive":reported_active,
        }))
    }

    async fn acp_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        use nexus_contracts::{
            background_ops::{BackgroundTaskParams, NEXUS_SESSION_BACKGROUND_TASK},
            codes,
            headed_models::{QueuedModelSwitchParams, QUEUE_MODEL_SWITCH},
            history_ops::{SessionRewindParams, NEXUS_SESSION_REWIND},
            ContractError,
        };
        if method == NEXUS_SESSION_BACKGROUND_TASK {
            if !self.supports_background_active_task() {
                return Err(ContractError {
                    code: codes::METHOD_NOT_FOUND,
                    message: "this terminal backend does not support backgrounding active tasks"
                        .into(),
                }
                .into());
            }
            let _request: BackgroundTaskParams =
                serde_json::from_value(params).map_err(|error| ContractError {
                    code: codes::INVALID_PARAMS,
                    message: error.to_string(),
                })?;
            return match self.background_active_task().await {
                Ok(true) => Ok(serde_json::json!({ "outcome": "sent" })),
                Ok(false) => Ok(serde_json::json!({
                    "outcome": "not_sent",
                    "reason": "no active turn is running",
                })),
                Err(reason) => Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: reason,
                }
                .into()),
            };
        }
        if method == NEXUS_SESSION_REWIND {
            let request: SessionRewindParams =
                serde_json::from_value(params).map_err(|error| ContractError {
                    code: codes::INVALID_PARAMS,
                    message: error.to_string(),
                })?;
            let screen = self.terminal.clone().ok_or_else(|| ContractError {
                code: codes::INVALID_PARAMS,
                message: "headed Antigravity terminal is unavailable for rewind".into(),
            })?;
            let completion = self.completion.clone();
            let handle = tokio::runtime::Handle::current();
            let snippet = request
                .target_prompt_text
                .as_deref()
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .chars()
                .take(60)
                .collect::<String>();
            let steps = request.steps_from_newest.unwrap_or(0) as usize;
            let outcome = tokio::task::spawn_blocking(move || {
                let _raw = completion.raw_write_lane.lock().unwrap();
                let driver = PtyScreenRewindDriver {
                    completion: completion.clone(),
                    screen,
                    handle,
                };
                let rewind_req = nexus_harness_antigravity::native::rewind::AgyRewindRequest {
                    target_prompt_snippet: snippet,
                    steps_from_newest: steps,
                    max_polls: 30,
                    poll_interval: Duration::from_millis(100),
                };
                nexus_harness_antigravity::native::rewind::ScreenRewindDriver::execute(
                    &driver,
                    &rewind_req,
                )
            })
            .await
            .map_err(|err| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("Antigravity rewind task failed: {err}"),
            })?
            .map_err(|err| ContractError {
                code: codes::INVALID_PARAMS,
                message: err.to_string(),
            })?;
            return Ok(serde_json::json!({
                "inPlace": true,
                "stepsMoved": outcome.steps_moved,
                "conversationOnly": outcome.conversation_only,
            }));
        }
        if method != QUEUE_MODEL_SWITCH {
            return Err(ContractError {
                code: codes::METHOD_NOT_FOUND,
                message: "unsupported native configuration method".into(),
            }
            .into());
        }
        let unavailable = || ContractError {
            code: codes::INVALID_PARAMS,
            message: "native model binding or catalog is unavailable".into(),
        };
        let request: QueuedModelSwitchParams =
            serde_json::from_value(params).map_err(|error| ContractError {
                code: codes::INVALID_PARAMS,
                message: error.to_string(),
            })?;
        let root = self.completion.model_binding().ok_or_else(unavailable)?;
        let screen = self.terminal.clone().ok_or_else(unavailable)?;
        let catalog = self.model_choice.catalog().await.ok_or_else(unavailable)?;
        let authorized = super::services::acp_session::capture_configure_check()?;
        Ok(self.model_choice.queue(
            self.completion.clone(),
            screen,
            root,
            catalog,
            request,
            authorized,
        )?)
    }

    async fn send_bus_turn(
        &self,
        text: &str,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.send_bus_turn_observed(text, Arc::new(NoopBusAcceptance), context)
            .await
    }
    async fn send_bus_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.check_setup_screen()?;
        // No wait for idle and no "turn already open" refusal: a busy agy queues the input
        // natively. Operator prompts go first.
        let lane = tokio::time::timeout(BUS_INPUT_LANE_WAIT, self.completion.lock_bus_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "native binding was replaced before bus paste",
            ));
        }
        if self.completion.question_open() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                nexus_pty::WAITING_ON_A_QUESTION,
            ));
        }
        let expected = self.input.submitted_text(text).into_owned();
        let receipt_kind =
            nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(&expected);
        let accepted = self.completion.register_accepted_input_with_kind(
            expected.clone(),
            observer,
            receipt_kind.clone(),
        );
        let receipt = accepted.receipt_probe();
        let context = context.with_receipt(
            self.completion.owner_id().to_string(),
            self.delivery_probe(receipt.clone(), &expected, receipt_kind),
        );
        self.input.send_bus_turn(text, &context).await?;
        drop(lane);
        // Delivered on agy's receipt (`PreInvocation` for this input or its transcript record),
        // never on turn completion. A queued input waits for that receipt without failing.
        Self::settle_written(&accepted, !receipt()).await
    }

    fn busy_input_behavior(&self) -> nexus_contracts::BusyInputBehavior {
        if self.completion.is_current() {
            nexus_contracts::BusyInputBehavior::NativeComposerQueue
        } else {
            nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
        }
    }

    fn request_fast_turn_observation(&self) {
        self.completion.request_fast_observation_poll();
    }

    fn accepts_prompt_while_busy(&self) -> bool {
        self.busy_input_behavior() == nexus_contracts::BusyInputBehavior::NativeComposerQueue
    }

    async fn submit_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        interrupt: bool,
    ) -> Result<(), String> {
        self.submit_observed(text, observer, interrupt, ObservedInput::Direct)
            .await?;
        Ok(())
    }

    async fn submit_bus_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::BusPromptAdmission, String> {
        Ok(
            match self
                .submit_observed(text, observer, false, ObservedInput::Bus)
                .await?
            {
                ObservedAdmission::Queued(settlement) => {
                    nexus_contracts::BusPromptAdmission::NativeQueued(settlement)
                }
                ObservedAdmission::Submitted
                | ObservedAdmission::Retained
                | ObservedAdmission::Written => nexus_contracts::BusPromptAdmission::Submitted,
            },
        )
    }

    async fn admit_operator_prompt(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        Ok(
            match self
                .submit_observed(text, observer, false, ObservedInput::Operator)
                .await?
            {
                ObservedAdmission::Submitted => nexus_contracts::OperatorPromptAdmission::Submitted,
                ObservedAdmission::Written => nexus_contracts::OperatorPromptAdmission::Written,
                ObservedAdmission::Retained | ObservedAdmission::Queued(_) => {
                    nexus_contracts::OperatorPromptAdmission::NativeQueued
                }
            },
        )
    }

    async fn send_queued_now(&self) -> Result<bool, String> {
        // A bus delivery can hold the lane through its receipt; never wait it out unbounded.
        let _lane = tokio::time::timeout(SEND_NOW_LANE_WAIT, self.completion.lock_operator_input())
            .await
            .map_err(|_| {
                "the input lane is busy with another delivery; send now was not pressed"
            })?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        let before = self.completion.observe_native_queue("");
        let sent = self.input.send_queued_now().await?;
        if sent {
            self.completion.record_send_now(
                nexus_contracts::NativeQueueSendNowTrigger::Manual,
                before.tray_count,
                before.tray_message_count.max(before.tray_count),
            );
            self.completion.request_fast_observation_poll();
        }
        Ok(sent)
    }

    fn supports_background_active_task(&self) -> bool {
        self.input.supports_background_active_task()
    }

    async fn background_active_task(&self) -> Result<bool, String> {
        if !self.input.supports_background_active_task() {
            return Err("this terminal backend does not support backgrounding active tasks".into());
        }
        let _lane = tokio::time::timeout(SEND_NOW_LANE_WAIT, self.completion.lock_operator_input())
            .await
            .map_err(|_| {
                "the input lane is busy with another delivery; background task key was not pressed"
            })?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        if !self.completion.has_open_turn() {
            return Ok(false);
        }
        self.input.background_active_task().await
    }

    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        self.completion.observe_turn()
    }

    fn observe_native_queue(&self, session_id: &str) -> Option<nexus_contracts::NativeQueueState> {
        Some(self.completion.observe_native_queue(session_id))
    }

    fn has_observed_open_turn(&self) -> bool {
        self.completion.has_open_turn()
    }

    async fn wait_for_observed_turn_completion(&self) {
        self.completion.wait_for_idle().await;
    }

    fn invalidate_observation_owner(&self) {
        self.completion.invalidate();
    }

    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.check_setup_screen()?;
        // A held delivery can keep the lane with no deadline: defer, unwritten, past the bound.
        let lane = tokio::time::timeout(BUS_INPUT_LANE_WAIT, self.completion.lock_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "native binding was replaced before bus paste",
            ));
        }
        if self.completion.has_open_turn() {
            return Err("native turn is already open".into());
        }
        let observed = self.completion.snapshot();
        self.input.send_turn(text).await?;
        drop(lane);
        self.completion
            .wait_after(observed, Duration::from_secs(600))
            .await
    }

    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.check_setup_screen()?;
        // A held delivery can keep the lane with no deadline: defer, unwritten, past the bound.
        let lane = tokio::time::timeout(BUS_INPUT_LANE_WAIT, self.completion.lock_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err(nexus_pty::headed_pre_entry_deferred_error(
                "native binding was replaced before bus paste",
            ));
        }
        if self.completion.has_open_turn() {
            return Err("native turn is already open".into());
        }
        let expected = self.input.submitted_text(text);
        let accepted = self.completion.register_accepted_input(expected, observer);
        self.input.send_turn(text).await?;
        drop(lane);
        accepted.wait(Duration::from_secs(600)).await
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::Terminal
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        // As for Claude: try the lane without waiting, otherwise Escape is written without it
        // under the raw write lane and key fence (agy has no model switch that needs the lane).
        let lane = self.completion.try_lock_operator_input();
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        self.input.interrupt_active_turn().await?;
        tokio::time::sleep(INTERRUPT_KEY_GAP).await;
        drop(lane);
        Ok(())
    }

    async fn stop_active_turn(&self) -> Result<(), String> {
        let captured = self
            .terminal
            .as_deref()
            .or_else(|| self.input.operator_prompt_screen())
            .and_then(|terminal| {
                capture_antigravity_stop_queue(terminal, self.completion.as_ref())
            });
        self.interrupt_active_turn().await?;
        if let Some((captured, human, queue_row)) = captured {
            self.completion.request_fast_observation_poll();
            tokio::spawn(continue_antigravity_stop_queue(
                self.input.clone(),
                self.terminal.clone(),
                self.completion.clone(),
                captured,
                human,
                queue_row,
            ));
        }
        Ok(())
    }

    async fn compact(&self) -> Result<(), String> {
        let _lane = tokio::time::timeout(CONTROL_LANE_WAIT, self.completion.lock_operator_input())
            .await
            .map_err(|_| nexus_pty::headed_pre_entry_deferred_error(INPUT_LANE_BUSY))?;
        if !self.completion.is_current() {
            return Err("native binding was replaced".into());
        }
        self.input.compact().await
    }

    fn is_alive(&self) -> bool {
        self.input.is_alive()
    }

    fn check_input_health(&self) -> nexus_pty::InputHealth {
        match self.input.check_input_health() {
            nexus_pty::InputHealth::Healthy => match self.terminal.as_deref() {
                Some(terminal) => screen_model_input_health(terminal),
                None => nexus_pty::InputHealth::Healthy,
            },
            other => other,
        }
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        match self.input.check_input_health() {
            nexus_pty::InputHealth::Healthy => match self.terminal.as_deref() {
                Some(terminal) => {
                    screen_model_prompt_readiness(terminal, TuiSubmitStrategy::Antigravity)
                }
                None => self.input.check_prompt_readiness(),
            },
            nexus_pty::InputHealth::Dead => {
                nexus_pty::PromptReadiness::NotReady("backend_dead".into())
            }
            nexus_pty::InputHealth::Unresponsive(reason) => {
                nexus_pty::PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}

/// OpenCode's loopback bridge can outlive the foreground `opencode attach` process. Delivery uses
/// the bridge, but runtime liveness must require both halves; otherwise a dead TUI leaves a live
/// HTTP listener, receives fresh heartbeats forever, and strands the claimed turn in `injecting`.
pub struct OpenCodeHeadedHarness {
    bridge: Arc<dyn HarnessInput>,
    runtime: Arc<dyn HarnessInput>,
}

impl OpenCodeHeadedHarness {
    pub fn new(bridge: Arc<dyn HarnessInput>, runtime: Arc<dyn HarnessInput>) -> Self {
        Self { bridge, runtime }
    }
}

#[async_trait]
impl HarnessInput for OpenCodeHeadedHarness {
    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        self.bridge.acp_config_methods()
    }

    async fn acp_state(&self) -> nexus_contracts::PortResult<serde_json::Value> {
        self.bridge.acp_state().await
    }

    async fn acp_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        self.bridge.acp_call(method, params).await
    }

    async fn attach_acp(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        // Captured PTY registration owns retirement and late-acquisition fences.
        // Attachment must not add potentially blocking native health probes.
        self.bridge.attach_acp(target).await
    }

    fn uses_native_plugin_bridge(&self) -> bool {
        true
    }

    async fn send_bus_turn(
        &self,
        text: &str,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.bridge.send_bus_turn(text, context).await
    }

    async fn send_bus_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.bridge
            .send_bus_turn_observed(text, observer, context)
            .await
    }

    async fn submit_bus_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::BusPromptAdmission, String> {
        self.bridge.submit_bus_prompt_observed(text, observer).await
    }
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.bridge.send_turn(text).await
    }

    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        // Preserve native admission timing; the default waits for turn completion and
        // would publish a second user echo after the native reply.
        self.bridge.send_turn_observed(text, observer).await
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        self.bridge.turn_completion_evidence()
    }

    fn has_observed_open_turn(&self) -> bool {
        self.bridge.has_observed_open_turn()
    }

    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        self.bridge.observe_turn()
    }

    async fn wait_for_observed_turn_completion(&self) {
        self.bridge.wait_for_observed_turn_completion().await
    }

    fn invalidate_observation_owner(&self) {
        self.bridge.invalidate_observation_owner();
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        self.bridge.interrupt_active_turn().await
    }

    async fn compact(&self) -> Result<(), String> {
        self.bridge.compact().await
    }

    fn is_alive(&self) -> bool {
        self.bridge.is_alive() && self.runtime.is_alive()
    }

    fn check_input_health(&self) -> nexus_pty::InputHealth {
        if !self.bridge.is_alive() {
            nexus_pty::InputHealth::Dead
        } else {
            self.runtime.check_input_health()
        }
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        if !self.bridge.is_alive() {
            return nexus_pty::PromptReadiness::NotReady("opencode_bridge_dead".into());
        }
        match self.runtime.check_input_health() {
            nexus_pty::InputHealth::Healthy => nexus_pty::PromptReadiness::Ready,
            nexus_pty::InputHealth::Dead => {
                nexus_pty::PromptReadiness::NotReady("backend_dead".into())
            }
            nexus_pty::InputHealth::Unresponsive(reason) => {
                nexus_pty::PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}

/// Gateway-backed, observation-only sink for Codex app-server tool-call phases.
struct GatewayCodexToolObservationSink {
    publisher: GatewayStreamPublisher,
    agent_name: String,
}

impl GatewayCodexToolObservationSink {
    fn new(publisher: GatewayStreamPublisher, agent_name: String) -> Self {
        Self {
            publisher,
            agent_name,
        }
    }
}

impl CodexToolObservationSink for GatewayCodexToolObservationSink {
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation) {
        self.publisher
            .publish_tool_call_observation(session, &self.agent_name, observation);
    }
}

/// Hermes on `nexus-mux`: turn input goes through the gateway bridge while liveness comes from
/// the per-agent `mux-host` child.
struct HermesMuxHarness {
    mux: Arc<MuxHarness>,
    bridge: Arc<HermesGatewayBridge>,
}

#[async_trait]
impl HarnessInput for HermesMuxHarness {
    fn headed_acp_turns(&self) -> bool {
        true
    }

    fn headed_acp_uses_native_result(&self) -> bool {
        true
    }

    fn headed_acp_supports_prompt_controls(&self) -> bool {
        false
    }

    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        self.bridge.model_methods()
    }

    async fn acp_state(&self) -> nexus_contracts::PortResult<serde_json::Value> {
        Ok(self.bridge.model_state())
    }

    async fn acp_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        self.bridge.model_call(method, params)
    }

    async fn send_bus_turn(
        &self,
        text: &str,
        _context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.bridge.send_bus_rendered_turn(text).await
    }

    async fn send_bus_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        _context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.bridge.send_bus_rendered_turn(text).await?;
        observer.accepted().await;
        Ok(())
    }

    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.bridge.send_rendered_turn(text).await
    }

    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.bridge.send_rendered_turn_observed(text, observer).await
    }

    /// A turn Hermes admitted is still running. Hermes has no native queue, so dispatch waits
    /// for its boundary rather than interrupting it.
    fn has_observed_open_turn(&self) -> bool {
        self.bridge.turn_running()
    }

    async fn wait_for_observed_turn_completion(&self) {
        self.bridge.wait_for_turn_idle().await;
    }

    async fn compact(&self) -> Result<(), String> {
        self.bridge.send_rendered_turn("/compress").await
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        self.bridge.turn_completion_evidence()
    }

    fn is_alive(&self) -> bool {
        self.mux.is_alive()
    }

    fn check_input_health(&self) -> nexus_pty::InputHealth {
        self.mux.check_input_health()
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        match self.mux.check_input_health() {
            nexus_pty::InputHealth::Healthy => nexus_pty::PromptReadiness::Ready,
            nexus_pty::InputHealth::Dead => {
                nexus_pty::PromptReadiness::NotReady("backend_dead".into())
            }
            nexus_pty::InputHealth::Unresponsive(reason) => {
                nexus_pty::PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}

struct RegistryCodexChildObserver {
    threads: HarnessSubagentSink,
    background: HarnessSubagentSink,
}

impl RegistryCodexChildObserver {
    fn new(subagents: Arc<RuntimeSubagentRegistry>) -> Self {
        Self {
            threads: HarnessSubagentSink::codex(subagents.clone()),
            background: HarnessSubagentSink::background_process(subagents, "codex_bg"),
        }
    }
}

impl CodexChildObserver for RegistryCodexChildObserver {
    fn observe_child(&self, session: &SessionId, event: CodexChildEvent) {
        match event {
            CodexChildEvent::Started {
                thread_id,
                who,
                task,
                model,
                started_at_ms,
            } => {
                self.threads.upsert_live(
                    &session.0,
                    None,
                    RuntimeSubagentSummary {
                        id: format!("codex-thread-{thread_id}"),
                        who: who.unwrap_or_else(|| "codex thread".to_string()),
                        kind: RuntimeSubagentKind::CodexThread,
                        task,
                        started_at: started_at_ms.unwrap_or_else(nexus_common::now),
                        model,
                        live: true,
                    },
                );
            }
            CodexChildEvent::Ended { thread_id } => {
                self.threads
                    .remove_live(&session.0, &format!("codex-thread-{thread_id}"));
            }
            CodexChildEvent::BackgroundTaskStarted {
                item_id,
                title,
                started_at_ms,
            } => {
                self.background.upsert_live(
                    &session.0,
                    None,
                    RuntimeSubagentSummary {
                        id: format!("codex-bg-{item_id}"),
                        who: "codex command".to_string(),
                        kind: RuntimeSubagentKind::BackgroundProcess,
                        task: title,
                        started_at: started_at_ms.unwrap_or_else(nexus_common::now),
                        model: None,
                        live: true,
                    },
                );
            }
            CodexChildEvent::BackgroundTaskEnded { item_id } => {
                self.background
                    .remove_live(&session.0, &format!("codex-bg-{item_id}"));
            }
        }
    }

    fn clear_children(&self, session: &SessionId) {
        self.threads.clear_all(&session.0);
        self.background.clear_all(&session.0);
    }
}

impl Default for PtySupervisor {
    fn default() -> Self {
        let transport = PtyTransport::default();
        let codex_bridge = CodexBridge::new();
        let subagents = Arc::new(RuntimeSubagentRegistry::new());
        codex_bridge.set_child_observer(Arc::new(RegistryCodexChildObserver::new(
            subagents.clone(),
        )));
        let ctrl_c_guard = Arc::new(PtySupervisorCtrlCGuard::new(
            transport.clone(),
            codex_bridge.transport(),
            CTRL_C_REPEAT_COOLDOWN,
        ));
        Self {
            transport,
            codex_bridge,
            opencode_plugins: Arc::new(Mutex::new(HashMap::new())),
            native_gateways: Arc::new(Mutex::new(HashMap::new())),
            runtime_store: None,
            nexus_home: None,
            gateway_stream: None,
            subagents,
            hook_decisions: Arc::new(std::sync::OnceLock::new()),
            delivery_confirmation: Arc::default(),
            session_key_proofs: Arc::new(std::sync::OnceLock::new()),
            plugin_runtime: Arc::new(std::sync::RwLock::new(None)),
            proxy_lifecycles: Arc::new(std::sync::RwLock::new(None)),
            session_proxy_slots: Arc::new(std::sync::RwLock::new(None)),
            ws_sink: Arc::new(std::sync::RwLock::new(None)),
            pty_backends: Arc::new(Mutex::new(HashMap::new())),
            viewer_bindings: Arc::new(Mutex::new(())),
            terminal_screens: Arc::new(Mutex::new(HashMap::new())),
            setup_screen_kinds: Arc::new(Mutex::new(HashMap::new())),
            claude_completions: Arc::new(Mutex::new(HashMap::new())),
            claude_catalog_cache: Arc::new(std::sync::RwLock::new(None)),
            claude_proxy_routes: Arc::new(Mutex::new(HashMap::new())),
            codex_proxy_routes: Arc::new(Mutex::new(HashMap::new())),
            agy_proxy_routes: Arc::new(Mutex::new(HashMap::new())),
            opencode_proxy_routes: Arc::new(Mutex::new(HashMap::new())),
            hermes_proxy_routes: Arc::new(Mutex::new(HashMap::new())),
            pi_proxy_routes: Arc::new(Mutex::new(HashMap::new())),
            antigravity_completions: Arc::new(Mutex::new(HashMap::new())),
            terminal: TerminalSocketRegistry::default(),
            ctrl_c_guard,
            agent_memory: Arc::new(std::sync::RwLock::new(
                nexus_common::AgentMemorySettings::default(),
            )),
        }
    }
}

/// The interactive binary name for a harness kind. `claude`/`codex` run native TUIs in a PTY;
/// other kinds have no PTY-native binary (Pi/Other → ACP path), so this returns `None`.
pub fn harness_program(kind: &HarnessId) -> Option<&'static str> {
    let program = harness_registry_by_id(kind).program();
    (!program.is_empty()).then_some(program)
}

pub fn harness_agent_token(kind: &HarnessId) -> &'static str {
    harness_registry_by_id(kind).agent_token()
}

pub fn headed_runtime_kind(kind: &HarnessId) -> HeadedRuntimeKind {
    harness_registry_by_id(kind).headed_runtime_kind()
}

fn require_headed_harness(kind: &HarnessId) -> Result<&'static dyn HarnessContract, PtyError> {
    let harness = harness_registry_by_id(kind);
    if harness.program().is_empty() {
        return Err(PtyError::Spawn(format!(
            "harness {kind} has no headed TUI program"
        )));
    }
    Ok(harness)
}

/// Shared identity + placement parameters for unpublished two-stage spawns.
#[derive(Clone, Copy)]
pub(crate) struct SpawnTarget<'a> {
    pub(crate) session: &'a SessionId,
    pub(crate) agent_id: &'a str,
    pub(crate) name: Option<&'a str>,
    pub(crate) project: &'a str,
    pub(crate) client_key: &'a str,
    pub(crate) cwd: &'a str,
    pub(crate) size: PtySize,
}

struct PreparedHeadedLaunch {
    prog: String,
    args: Vec<String>,
    env: Vec<(String, String)>,
    memory_limits: nexus_common::ScopeMemoryLimits,
    memory_env_remove: Vec<String>,
    runtime: HeadedRuntimeKind,
    harness_kind: String,
    hermes_bridge: Option<(Arc<HermesGatewayBridge>, PathBuf)>,
    claude_completion: Option<Arc<ClaudeTurnCompletion>>,
    antigravity_completion: Option<Arc<AntigravityTurnCompletion>>,
}

/// Owned `nexus-mux` runtime spawned outside `LifecycleGate` and unpublished.
pub(crate) struct UnpublishedMux {
    session: SessionId,
    runtime: HeadedRuntimeKind,
    harness_kind: String,
    cwd: String,
    mux: Arc<MuxHarness>,
    hermes_bridge: Option<(Arc<HermesGatewayBridge>, PathBuf)>,
    claude_completion: Option<Arc<ClaudeTurnCompletion>>,
    antigravity_completion: Option<Arc<AntigravityTurnCompletion>>,
    armed: bool,
}

impl UnpublishedMux {
    pub(crate) fn root_os_pid(&self) -> Option<u32> {
        self.mux.child_pid().filter(|&pid| pid != 0)
    }

    pub(crate) fn dispose_loser(mut self) {
        self.armed = false;
        let _ = self.mux.kill();
        if let Some((b, _)) = self.hermes_bridge.take() {
            b.revoke_model();
        }
        if let Some(c) = self.claude_completion.take() {
            c.invalidate();
        }
        if let Some(c) = self.antigravity_completion.take() {
            c.invalidate();
        }
    }
}

impl Drop for UnpublishedMux {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.mux.kill();
            if let Some((b, _)) = self.hermes_bridge.take() {
                b.revoke_model();
            }
        }
    }
}

/// Owned unattached `nexus-mux` adoption descriptor; dropping or disposing never kills the live
/// `mux-host` or agent process.
pub(crate) struct UnpublishedAdoptedMux {
    session: SessionId,
    runtime: HeadedRuntimeKind,
    harness_kind: Option<String>,
    harness: Arc<MuxHarness>,
    claude_launch_cwd: Option<PathBuf>,
    claude_account_ref: Option<String>,
    claude_account_env: Vec<(String, String)>,
}
impl UnpublishedAdoptedMux {
    /// Fence an adoption-only probe to the same authenticated host incarnation that was opened.
    pub(crate) fn matches_owner(&self, expected: &nexus_mux::MuxManifest) -> bool {
        self.harness.manifest() == expected
    }

    pub(crate) fn root_os_pid(&self) -> Option<u32> {
        self.harness.child_pid().filter(|&pid| pid != 0)
    }

    pub(crate) fn dispose_loser(self) {
        self.harness.detach();
    }
}

/// Owned OpenCode plugin bridge + `nexus-mux` viewer spawned outside `LifecycleGate` and unpublished.
pub(crate) struct UnpublishedOpenCodePlugin {
    session: SessionId,
    bridge: Arc<OpenCodePluginBridge>,
    viewer: Arc<MuxHarness>,
    db_path: PathBuf,
    opencode_session_id: Option<String>,
    cwd: String,
    pid: Option<u32>,
    viewer_backend: String,
}

impl UnpublishedOpenCodePlugin {
    pub(crate) fn dispose_loser(self) {
        self.bridge.shutdown();
        let _ = self.viewer.kill();
    }
}

/// Owned Codex app-server bridge + `nexus-mux` viewer spawned outside `LifecycleGate` and unpublished.
pub(crate) struct UnpublishedCodexAppServer {
    session: SessionId,
    agent_id: String,
    bridge: nexus_harness_codex::UnpublishedCodexBridge,
    viewer: Arc<MuxHarness>,
    viewer_adopted: bool,
}
impl UnpublishedCodexAppServer {
    #[allow(dead_code)]
    pub(crate) fn adopted_existing(&self) -> bool {
        self.bridge.adopted_existing()
    }

    pub(crate) fn both_adopted(&self) -> bool {
        self.viewer_adopted && self.bridge.adopted_existing()
    }

    pub(crate) async fn dispose_loser(self) {
        if self.viewer_adopted {
            self.viewer.detach();
        } else {
            let _ = self.viewer.kill();
        }
        self.bridge.dispose_loser().await;
    }
}

/// Positive proof authorizing teardown of a stale `v2` `mux-host` viewer whose upstream Codex
/// app-server died.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StaleCodexUpstreamProof {
    /// Upstream socket was absent/refused and `app-server.pid` positively proved process death.
    DeadWitness(nexus_harness_codex::AppServerDeathWitness),
    /// Shared `codex-app-server/codex.sock` is now owned by a DIFFERENT live replacement server
    /// (`live_peer_pid != dead_recorded_pid`) while this session's recorded `app_server_pid` is
    /// positively dead (e.g., a sibling agent already respawned the shared server on boot while
    /// this session's `v2` mux viewer remained attached to the dead previous shared server).
    ReplacedSharedServer { dead_recorded_pid: u32 },
}

fn is_standalone_nexus_binary(path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    name == "nexus" || name == "nexus.exe"
}

fn resolve_mux_host_binary(nexus_exe: &str) -> Option<PathBuf> {
    if !nexus_exe.is_empty() {
        let p = PathBuf::from(nexus_exe);
        if is_standalone_nexus_binary(&p) {
            return Some(p);
        }
    }
    if let Ok(cur) = std::env::current_exe() {
        if is_standalone_nexus_binary(&cur) {
            return Some(cur);
        }
    }
    if let Ok(e2e) = std::env::var("NEXUS_E2E_BIN") {
        let p = PathBuf::from(e2e);
        if is_standalone_nexus_binary(&p) {
            return Some(p);
        }
    }
    None
}

pub(crate) fn merge_agent_memory_env(
    resolved: &nexus_common::ResolvedAgentMemory,
    nexus_env: Vec<(String, String)>,
) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = resolved
        .env
        .iter()
        .filter(|(k, v)| nexus_common::validate_launch_env_entry(k, v).is_ok())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    env.extend(nexus_env);
    env
}

#[allow(clippy::too_many_arguments)]
async fn spawn_mux_cmd(
    session: &SessionId,
    nexus_exe: &str,
    program: &str,
    args: &[String],
    cwd: &str,
    size: PtySize,
    env: &[(String, String)],
    unset_keys: &[&str],
    extra_unset_keys: &[String],
    memory_limits: &nexus_common::ScopeMemoryLimits,
) -> Result<Arc<MuxHarness>, PtyError> {
    let nexus_home = default_nexus_state_dir();
    let mut env_remove: Vec<String> = INHERITED_NEXUS_IDENTITY_ENV_KEYS
        .iter()
        .map(|k| (*k).to_string())
        .collect();
    env_remove.push("NO_COLOR".to_string());
    for &k in unset_keys {
        if !env_remove.iter().any(|existing| existing == k) {
            env_remove.push(k.to_string());
        }
    }
    for k in extra_unset_keys {
        if !env_remove.iter().any(|existing| existing == k) {
            env_remove.push(k.clone());
        }
    }
    let mut final_env = env.to_vec();
    final_env.retain(|(k, _)| k != "TERM" && k != "COLORTERM" && k != "NO_COLOR");
    final_env.push(("TERM".to_string(), "xterm-256color".to_string()));
    final_env.push(("COLORTERM".to_string(), "truecolor".to_string()));

    let cols = if size.cols >= 2 {
        size.cols
    } else {
        nexus_mux::DEFAULT_COLS
    };
    let rows = if size.rows >= 1 {
        size.rows
    } else {
        nexus_mux::DEFAULT_ROWS
    };

    if let Some(nexus_bin) = resolve_mux_host_binary(nexus_exe) {
        let mut req = nexus_mux::SpawnMuxRequest::new(nexus_bin, &session.0, nexus_home, program);
        req.cols = cols;
        req.rows = rows;
        req.cwd = Some(PathBuf::from(cwd));
        req.args = args.to_vec();
        req.env = final_env;
        req.env_remove = env_remove;
        req.memory_high = memory_limits.memory_high.clone();
        req.memory_max = memory_limits.memory_max.clone();
        req.tasks_max = memory_limits.tasks_max;
        MuxHarness::spawn(req)
            .await
            .map(Arc::new)
    } else {
        let token = uuid::Uuid::new_v4().to_string();
        let socket_path = nexus_mux::mux_socket_path(&nexus_home, &session.0);
        let mut cfg =
            nexus_mux::MuxHostConfig::new(&session.0, nexus_home, socket_path, token, program);
        cfg.cols = cols;
        cfg.rows = rows;
        cfg.cwd = Some(PathBuf::from(cwd));
        cfg.args = args.to_vec();
        cfg.env = final_env;
        cfg.env_remove = env_remove;
        cfg.ctrl_c_rule = nexus_mux::ViewerCtrlCRule::DropOrClearInput;
        cfg.clear_input_bytes = Some(vec![0x15]);
        MuxHarness::spawn_in_process_checked(cfg)
            .await
            .map(Arc::new)
    }
}

impl PtySupervisor {
    pub(crate) fn with_current_gateway_model<T>(
        &self,
        session: &SessionId,
        reporting: &nexus_agent::adapter::NativeModelReporting,
        callback: impl FnOnce(Option<&str>) -> T,
    ) -> Option<T> {
        let gateways = self.native_gateways.lock().unwrap();
        gateways
            .get(session)?
            .with_current_model_binding(reporting, callback)
    }

    pub fn attach_claude_proxy_route(
        &self,
        session: SessionId,
        route: crate::daemon::proxy_control::claude_route::ClaudeProxyRoute,
    ) {
        self.claude_proxy_routes
            .lock()
            .unwrap()
            .insert(session, route);
    }

    pub fn claude_proxy_base_url(&self, session: &SessionId) -> Option<String> {
        self.claude_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| r.base_url.clone())
    }

    fn clear_session_proxy_slot(&self, session: &SessionId) {
        if let Ok(guard) = self.session_proxy_slots.read() {
            if let Some(slots) = guard.as_ref() {
                slots.lock().unwrap_or_else(|e| e.into_inner()).remove(session);
            }
        }
    }

    pub fn detach_claude_proxy_route(
        &self,
        session: &SessionId,
    ) -> Option<crate::daemon::proxy_control::claude_route::ClaudeProxyRoute> {
        let removed = self.claude_proxy_routes.lock().unwrap().remove(session);
        if removed.is_some() && !self.has_proxy_route(session) {
            self.clear_session_proxy_slot(session);
        }
        removed
    }

    pub fn attach_codex_proxy_route(
        &self,
        session: SessionId,
        route: crate::daemon::proxy_control::codex_route::CodexProxyRoute,
    ) {
        self.codex_proxy_routes
            .lock()
            .unwrap()
            .insert(session, route);
    }

    pub fn codex_proxy_base_url(&self, session: &SessionId) -> Option<String> {
        self.codex_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| r.base_url.clone())
    }

    pub fn detach_codex_proxy_route(
        &self,
        session: &SessionId,
    ) -> Option<crate::daemon::proxy_control::codex_route::CodexProxyRoute> {
        let removed = self.codex_proxy_routes.lock().unwrap().remove(session);
        if removed.is_some() && !self.has_proxy_route(session) {
            self.clear_session_proxy_slot(session);
        }
        removed
    }

    pub fn attach_agy_proxy_route(
        &self,
        session: SessionId,
        route: crate::daemon::proxy_control::agy_route::AgyProxyRoute,
    ) {
        self.agy_proxy_routes.lock().unwrap().insert(session, route);
    }

    pub fn agy_proxy_base_url(&self, session: &SessionId) -> Option<String> {
        self.agy_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| r.base_url.clone())
    }

    pub fn detach_agy_proxy_route(
        &self,
        session: &SessionId,
    ) -> Option<crate::daemon::proxy_control::agy_route::AgyProxyRoute> {
        let removed = self.agy_proxy_routes.lock().unwrap().remove(session);
        if removed.is_some() && !self.has_proxy_route(session) {
            self.clear_session_proxy_slot(session);
        }
        removed
    }

    pub fn attach_opencode_proxy_route(
        &self,
        session: SessionId,
        route: crate::daemon::proxy_control::opencode_route::OpenCodeProxyRoute,
    ) {
        self.opencode_proxy_routes
            .lock()
            .unwrap()
            .insert(session, route);
    }

    pub fn opencode_proxy_base_url(&self, session: &SessionId) -> Option<String> {
        self.opencode_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| r.base_url.clone())
    }

    pub fn opencode_proxy_providers_env(&self, session: &SessionId) -> Option<&'static str> {
        self.opencode_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| {
                crate::daemon::proxy_control::opencode_route::providers_env_for_account(
                    r.has_attached_account,
                )
            })
    }

    pub fn detach_opencode_proxy_route(
        &self,
        session: &SessionId,
    ) -> Option<crate::daemon::proxy_control::opencode_route::OpenCodeProxyRoute> {
        let removed = self.opencode_proxy_routes.lock().unwrap().remove(session);
        if removed.is_some() && !self.has_proxy_route(session) {
            self.clear_session_proxy_slot(session);
        }
        removed
    }

    pub fn attach_hermes_proxy_route(
        &self,
        session: SessionId,
        route: crate::daemon::proxy_control::hermes_route::HermesProxyRoute,
    ) {
        self.hermes_proxy_routes
            .lock()
            .unwrap()
            .insert(session, route);
    }

    pub fn hermes_proxy_route_config(
        &self,
        session: &SessionId,
    ) -> Option<(String, Vec<(String, String)>)> {
        self.hermes_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| (r.base_url.clone(), r.env_overrides()))
    }

    pub fn detach_hermes_proxy_route(
        &self,
        session: &SessionId,
    ) -> Option<crate::daemon::proxy_control::hermes_route::HermesProxyRoute> {
        let removed = self.hermes_proxy_routes.lock().unwrap().remove(session);
        if removed.is_some() && !self.has_proxy_route(session) {
            self.clear_session_proxy_slot(session);
        }
        removed
    }

    pub fn attach_pi_proxy_route(
        &self,
        session: SessionId,
        route: crate::daemon::proxy_control::pi_route::PiProxyRoute,
    ) {
        self.pi_proxy_routes.lock().unwrap().insert(session, route);
    }

    pub fn pi_proxy_base_url(&self, session: &SessionId) -> Option<String> {
        self.pi_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| r.base_url.clone())
    }

    /// Single source of truth for a session's prepared proxy launch context across BOTH headed
    /// PTY launches (`prepare_headed_launch`) and headless ACP launches (`DaemonAcpHost::capture`).
    pub fn prepared_proxy_launch_context(
        &self,
        session: &SessionId,
        harness: &str,
    ) -> crate::daemon::account_launch::ProxyLaunchContext {
        let base_url = match harness {
            "claude" => self.claude_proxy_base_url(session),
            "codex" => self.codex_proxy_base_url(session),
            "agy" | "antigravity" => self.agy_proxy_base_url(session),
            "opencode" => self.opencode_proxy_base_url(session),
            "hermes" => self.hermes_proxy_route_config(session).map(|(url, _)| url),
            "pi" => self.pi_proxy_base_url(session),
            _ => None,
        };
        match base_url {
            Some(base_url) => crate::daemon::account_launch::ProxyLaunchContext::Active { base_url },
            None => crate::daemon::account_launch::ProxyLaunchContext::Inactive,
        }
    }

    pub fn pi_proxy_env_overrides(&self, session: &SessionId) -> Option<Vec<(String, String)>> {
        self.pi_proxy_routes
            .lock()
            .unwrap()
            .get(session)
            .map(|r| r.env_overrides())
    }

    pub fn detach_pi_proxy_route(
        &self,
        session: &SessionId,
    ) -> Option<crate::daemon::proxy_control::pi_route::PiProxyRoute> {
        let removed = self.pi_proxy_routes.lock().unwrap().remove(session);
        if removed.is_some() && !self.has_proxy_route(session) {
            self.clear_session_proxy_slot(session);
        }
        removed
    }

    /// True when any of the 6 harness proxy route maps currently holds an attached route for
    /// `session` (covers Claude, Codex, Antigravity, OpenCode, Hermes, and pi across launch,
    /// revive, adoption, and refresh; T-1786).
    pub fn has_proxy_route(&self, session: &SessionId) -> bool {
        self.claude_proxy_routes.lock().unwrap().contains_key(session)
            || self.codex_proxy_routes.lock().unwrap().contains_key(session)
            || self.agy_proxy_routes.lock().unwrap().contains_key(session)
            || self
                .opencode_proxy_routes
                .lock()
                .unwrap()
                .contains_key(session)
            || self.hermes_proxy_routes.lock().unwrap().contains_key(session)
            || self.pi_proxy_routes.lock().unwrap().contains_key(session)
    }

    pub fn active_claude_proxy_sessions(&self) -> Vec<SessionId> {
        self.claude_proxy_routes
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    pub fn active_codex_proxy_sessions(&self) -> Vec<SessionId> {
        self.codex_proxy_routes
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    pub fn active_agy_proxy_sessions(&self) -> Vec<SessionId> {
        self.agy_proxy_routes
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    pub fn active_opencode_proxy_sessions(&self) -> Vec<SessionId> {
        self.opencode_proxy_routes
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    pub fn active_hermes_proxy_sessions(&self) -> Vec<SessionId> {
        self.hermes_proxy_routes
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    pub fn active_pi_proxy_sessions(&self) -> Vec<SessionId> {
        self.pi_proxy_routes
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_runtime_store(runtime_store: Arc<Store>) -> Self {
        Self::with_runtime_store_and_gateway_stream(runtime_store, None)
    }

    /// Create a supervisor with durable runtime state and optional daemon-to-gateway publisher.
    ///
    /// The publisher is used only for metadata-only Codex app-server developer events; it does not
    /// alter PTY turn delivery, store writes, or realtime wake behavior.
    pub fn with_runtime_store_and_gateway_stream(
        runtime_store: Arc<Store>,
        gateway_stream: Option<GatewayStreamPublisher>,
    ) -> Self {
        let subagents = Arc::new(RuntimeSubagentRegistry::with_gateway_stream(
            gateway_stream.clone(),
        ));
        let supervisor = Self {
            runtime_store: Some(runtime_store),
            gateway_stream,
            ..Self::default()
        };
        supervisor.with_subagents(subagents)
    }

    /// Attach a shared [`RuntimeSubagentRegistry`] owned by [`crate::daemon::AppState`].
    pub fn with_subagents(mut self, subagents: Arc<RuntimeSubagentRegistry>) -> Self {
        self.codex_bridge
            .set_child_observer(Arc::new(RegistryCodexChildObserver::new(
                subagents.clone(),
            )));
        self.subagents = subagents;
        self
    }

    /// Return the supervisor's shared [`RuntimeSubagentRegistry`].
    pub fn subagents(&self) -> Arc<RuntimeSubagentRegistry> {
        self.subagents.clone()
    }

    /// Attach the shared live [`AgentMemorySettings`] handle owned by [`crate::daemon::AppState`].
    pub fn with_agent_memory(
        mut self,
        agent_memory: Arc<std::sync::RwLock<nexus_common::AgentMemorySettings>>,
    ) -> Self {
        self.agent_memory = agent_memory;
        self
    }

    /// Attach the shared [`crate::daemon::plugin_runtime::PluginRuntime`] slot used for
    /// `session.credentials` dispatch during headed launches (`T-1866` / `T-1858`).
    pub fn attach_plugin_runtime(
        &self,
        runtime: Arc<crate::daemon::plugin_runtime::PluginRuntime>,
    ) {
        if let Ok(mut guard) = self.plugin_runtime.write() {
            *guard = Some(runtime);
        }
    }

    pub fn attach_proxy_lifecycles(
        &self,
        legacy: Arc<crate::daemon::proxy_control::lifecycle::ProxyLifecycle>,
        generic: Arc<crate::daemon::proxy_control::lifecycle::ProxyLifecycle>,
        session_slots: Arc<
            Mutex<HashMap<SessionId, crate::daemon::proxy_control::lifecycle::ProxySlot>>,
        >,
    ) {
        if let Ok(mut guard) = self.proxy_lifecycles.write() {
            *guard = Some((legacy, generic));
        }
        if let Ok(mut guard) = self.session_proxy_slots.write() {
            *guard = Some(session_slots);
        }
    }

    /// Attach the shared [`crate::daemon::services::WsSink`] used to emit live `RuntimeUpserted`
    /// projections when launch-time observed login handles are captured (`T-1927`).
    pub fn attach_ws_sink(&self, ws: crate::WsSink) {
        if let Ok(mut guard) = self.ws_sink.write() {
            *guard = Some(ws);
        }
    }

    pub fn with_nexus_home(mut self, nexus_home: PathBuf) -> Self {
        self.nexus_home = Some(nexus_home);
        self
    }

    /// Attach the shared daemon [`SessionKeyProofRegistry`] (T-1241 Slice 2) so every headed
    /// launch/revive mints an ephemeral Ed25519 key file and records kernel root start ticks.
    pub fn attach_session_key_proofs(
        &self,
        registry: Arc<crate::daemon::session_key_proof::SessionKeyProofRegistry>,
    ) {
        let _ = self.session_key_proofs.set(registry);
    }

    pub fn attach_claude_catalog_cache(
        &self,
        cache: Arc<nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache>,
    ) {
        *self.claude_catalog_cache.write().unwrap() = Some(cache);
    }

    pub fn clear_claude_session_catalog_caches(&self) {
        let owners: Vec<Arc<ClaudeTurnCompletion>> = self
            .claude_completions
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for owner in owners {
            owner.clear_cached_model_catalog();
        }
    }

    fn attach_catalog_cache_to_completion(
        &self,
        owner: &Arc<ClaudeTurnCompletion>,
        account_ref: Option<&str>,
        env: &[(String, String)],
    ) {
        if let Some(cache) = self.claude_catalog_cache.read().unwrap().clone() {
            let account_key = account_ref
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    env.iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("NEXUS_ACCOUNT_ID"))
                        .map(|(_, v)| v.clone())
                })
                .or_else(|| {
                    env.iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("CLAUDE_CONFIG_DIR"))
                        .and_then(|(_, v)| {
                            std::path::Path::new(v)
                                .file_name()
                                .and_then(|n| n.to_str())
                                .map(str::to_owned)
                        })
                })
                .unwrap_or_else(|| {
                    nexus_harness_claude::native::catalog_cache::HOST_ACCOUNT_KEY.to_owned()
                });
            owner.set_shared_catalog_cache(cache, account_key, None);
        }
        // Record the launched Claude CLI version in adapter state (non-blocking; no behavior
        // hangs on whether the version is in the checked list).
        let version_owner = owner.clone();
        let probe_env = env.to_vec();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut ctx = version_owner.probe_context_snapshot();
                if ctx.env.is_empty() && !probe_env.is_empty() {
                    ctx.env = probe_env;
                }
                if let Some(version) =
                    nexus_harness_claude::native::catalog_cache::detect_claude_version(&ctx).await
                {
                    version_owner.record_launch_claude_version(version);
                }
            });
        }
    }

    fn append_session_key_env(
        &self,
        session: &SessionId,
        client_key: &str,
        adopt_existing: bool,
        env: &mut Vec<(String, String)>,
    ) {
        let (Some(registry), Some(nexus_home)) =
            (self.session_key_proofs.get(), self.nexus_home.as_deref())
        else {
            return;
        };
        if adopt_existing {
            if let Some(key_path) =
                registry.adopt_session_key_if_present(nexus_home, &session.0, client_key)
            {
                env.push((
                    crate::daemon::session_key_proof::NEXUS_SESSION_KEY_FILE_ENV.to_string(),
                    key_path.to_string_lossy().into_owned(),
                ));
                return;
            }
        }
        match registry.mint_session_key(nexus_home, &session.0, client_key) {
            Ok(key_path) => {
                env.push((
                    crate::daemon::session_key_proof::NEXUS_SESSION_KEY_FILE_ENV.to_string(),
                    key_path.to_string_lossy().into_owned(),
                ));
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::auth",
                    session = %session,
                    %error,
                    "failed to mint ephemeral session key for headed launch"
                );
            }
        }
    }

    /// Replace the session root PID + kernel start ticks for an unpublished backend so locked-key
    /// signing only sees current root evidence (clears stale root when `os_pid` is absent).
    pub(crate) fn set_unpublished_root_pid(&self, session: &SessionId, os_pid: Option<u32>) {
        match os_pid {
            Some(pid) if pid != 0 => self.record_session_root_pid(session, pid),
            _ => {
                if let Some(registry) = self.session_key_proofs.get() {
                    registry.restore_root_process(&session.0, None);
                }
            }
        }
    }

    /// Detach every harness proxy route associated with `session` during failure cleanup.
    pub(crate) async fn detach_all_proxy_routes(&self, session: &SessionId) {
        if let Some(route) = self.detach_claude_proxy_route(session) {
            let _ = route.retire().await;
        }
        let _ = self.detach_agy_proxy_route(session);
        let _ = self.detach_codex_proxy_route(session);
        let _ = self.detach_hermes_proxy_route(session);
        let _ = self.detach_pi_proxy_route(session);
    }

    fn record_session_root_pid(&self, session: &SessionId, os_pid: u32) {
        if os_pid == 0 {
            return;
        }
        if let Some(registry) = self.session_key_proofs.get() {
            let start_ticks = nexus_common::process_ids::process_identity_for_pid(os_pid)
                .and_then(|id| id.start_time_ticks);
            registry.record_root_process(&session.0, os_pid, start_ticks);
        }
    }

    fn record_session_auxiliary_root_pid(&self, session: &SessionId, os_pid: u32) {
        if os_pid == 0 {
            return;
        }
        if let Some(registry) = self.session_key_proofs.get() {
            let start_ticks = nexus_common::process_ids::process_identity_for_pid(os_pid)
                .and_then(|id| id.start_time_ticks);
            registry.record_auxiliary_root_process(&session.0, os_pid, start_ticks);
        }
    }

    /// Return the supervisor's shared [`AgentMemorySettings`] handle.
    pub fn agent_memory(&self) -> Arc<std::sync::RwLock<nexus_common::AgentMemorySettings>> {
        self.agent_memory.clone()
    }

    /// Resolve effective memory limits and extra launch env for `(harness, agent_id)`.
    pub fn resolved_agent_memory(
        &self,
        harness: &str,
        agent_id: Option<&str>,
    ) -> nexus_common::ResolvedAgentMemory {
        self.agent_memory.read().unwrap().resolve(harness, agent_id)
    }

    /// Attach the broker used for headed Codex requests and bus admission across headed harnesses.
    /// The first attachment wins; later calls are ignored.
    pub(crate) fn attach_delivery_confirmation(
        &self,
        tracker: Arc<crate::daemon::delivery_confirmation::DeliveryConfirmationTracker>,
    ) {
        let _ = self.delivery_confirmation.set(tracker);
    }

    pub fn attach_hook_decisions(
        &self,
        broker: Arc<crate::daemon::hook_decisions::HookDecisionBroker>,
    ) {
        let _ = self.hook_decisions.set(broker);
    }

    /// Return the attached durable hook-decision broker, if configured.
    pub fn hook_decisions(&self) -> Option<Arc<crate::daemon::hook_decisions::HookDecisionBroker>> {
        self.hook_decisions.get().cloned()
    }

    /// The agent-scoped approval port for one Codex launch, or `None` (fail-closed) when no broker
    /// is attached.
    fn codex_approval_port(
        &self,
        agent_id: &str,
    ) -> Option<Arc<dyn nexus_harness_core::HookDecisionPort>> {
        self.hook_decisions.get().map(|broker| {
            Arc::new(crate::daemon::hook_decisions::AgentDecisionPort::new(
                broker.clone(),
                agent_id,
            )) as Arc<dyn nexus_harness_core::HookDecisionPort>
        })
    }

    fn codex_bridge_options(
        &self,
        agent_id: &str,
        agent_name: &str,
        known_thread_id: Option<String>,
        resume_codex_homes: Vec<PathBuf>,
        on_thread_discovered: Option<ThreadDiscovered>,
        force_fresh_app_server: bool,
    ) -> BridgeLaunchOptions {
        let create_thread_if_missing = known_thread_id.is_none();
        let tool_observations = self.gateway_stream.clone().map(|publisher| {
            Arc::new(GatewayCodexToolObservationSink::new(
                publisher,
                agent_name.to_string(),
            )) as Arc<dyn CodexToolObservationSink>
        });
        BridgeLaunchOptions {
            model_reporting: None,
            known_thread_id,
            resume_codex_homes,
            on_thread_discovered,
            runtime_store: self.runtime_store.clone(),
            force_fresh_app_server,
            create_thread_if_missing,
            tool_observations,
            approvals: self.codex_approval_port(agent_id),
            // T-465: synchronous native questions reach the operator through the same broker.
            questions: self.hook_decisions.get().map(|broker| QuestionPort {
                broker: broker.clone() as Arc<dyn nexus_harness_core::ElicitationBrokerPort>,
                agent_id: agent_id.to_string(),
                // Only the active terminal binding can supply native question key evidence.
                operator_input: Some(self.operator_input_probe()),
            }),
            // T-341: body-free app-server lifecycle, approval, and elicitation audit records.
            hook_records: self
                .hook_decisions
                .get()
                .map(|broker| broker.clone() as Arc<dyn nexus_harness_core::HookRecordPort>),
            // Each launch path supplies its Codex-native args (T-473).
            launch_args: Vec::new(),
            memory_limits: nexus_common::ScopeMemoryLimits::default(),
            launch_config: None,
        }
    }

    /// Spawn `program` in a raw daemon-owned **PTY** with the nexus-bus MCP wired, bind it to the
    /// transport under the caller-supplied [`SessionId`], track the session, and return the PTY.
    ///
    /// This is the deterministic, offline raw path. Production Claude and Codex launches go through
    /// [`launch_headed_pty`] instead — a raw PTY makes Claude's TUI never complete an injected turn.
    /// The transcript tailer
    /// is NOT spawned here (the caller supplies the store/sink/bell it needs). On Windows, the
    /// terminal/transport traits are exposed through `ConPtyBackend` so this same raw path uses the
    /// platform ConPTY host instead of a Unix PTY.
    ///
    /// [`launch_headed_pty`]: PtySupervisor::launch_headed_pty
    #[allow(clippy::too_many_arguments)]
    pub async fn launch(
        &self,
        session: &SessionId,
        program: &str,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
    ) -> Result<Arc<MuxHarness>, PtyError> {
        let launch_label = name.unwrap_or(agent_id);
        let cmd = harness_command_with_identity(
            program,
            HarnessIdentity {
                name: launch_label,
                project,
                client_key,
                agent: "other",
            },
            nexus_exe,
            Some(cwd),
        );
        let argv: Vec<String> = cmd
            .get_argv()
            .iter()
            .map(|s| s.to_string_lossy().into_owned())
            .collect();
        let prog = argv.first().map(String::as_str).unwrap_or(program);
        let args = argv.get(1..).unwrap_or(&[]);
        let resolved = self.resolved_agent_memory("other", Some(agent_id));
        let env: Vec<(String, String)> = cmd
            .iter_extra_env_as_str()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let env = merge_agent_memory_env(&resolved, env);
        let scope_limits = resolved.scope_limits();
        let mux = spawn_mux_cmd(
            session,
            nexus_exe,
            prog,
            args,
            cwd,
            size,
            &env,
            &[],
            &resolved.unset_env,
            &scope_limits,
        )
        .await?;
        self.bind_pty_backend(
            session,
            Arc::new(MuxPtyBackend {
                harness: mux.clone(),
            }) as Arc<dyn PtyBackend>,
        )?;
        self.transport
            .bind(session.clone(), mux.clone() as Arc<dyn HarnessInput>);
        Ok(mux)
    }

    /// Spawn the REAL headed harness inside the supervisor's current PTY backend, bind it to the
    /// transport under the caller-supplied [`SessionId`], and track it.
    ///
    /// tmux is the fix for the raw-PTY hang: claude inside a real terminal emulator COMPLETES the
    /// unattended turn (writes its transcript, replies) where the raw PTY left it stuck. The harness
    /// command (MCP + the permission-bypass flags) is built exactly as the raw path; the tmux
    /// session is created with `cd <cwd> && exec <program> <args…>`. The transcript tailer is NOT
    /// spawned here (the caller supplies the store/sink/bell it needs).
    #[allow(clippy::too_many_arguments)]
    pub async fn launch_headed_pty(
        &self,
        session: &SessionId,
        kind: &HarnessId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
        harness_args: &[String],
        events: Option<Arc<dyn EventSink>>,
        bell: Option<Bell>,
    ) -> Result<(), PtyError> {
        self.launch_headed_pty_observed(
            session,
            kind,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            size,
            harness_args,
            events,
            bell,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_headed_launch(
        &self,
        t: SpawnTarget<'_>,
        kind: &HarnessId,
        nexus_exe: &str,
        harness_args: &[String],
        events: Option<Arc<dyn EventSink>>,
        bell: Option<Bell>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        register_completions: bool,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<PreparedHeadedLaunch, PtyError> {
        self.prepare_headed_launch_with_account(
            t,
            kind,
            nexus_exe,
            harness_args,
            events,
            bell,
            model_reporting,
            register_completions,
            mcp_hub,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_headed_launch_with_account(
        &self,
        t: SpawnTarget<'_>,
        kind: &HarnessId,
        nexus_exe: &str,
        harness_args: &[String],
        events: Option<Arc<dyn EventSink>>,
        bell: Option<Bell>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        register_completions: bool,
        mcp_hub: Option<McpHubLaunchConfig>,
        explicit_account: Option<&crate::daemon::account_launch::ResolvedLaunchAccount>,
    ) -> Result<PreparedHeadedLaunch, PtyError> {
        let harness = require_headed_harness(kind)?;
        let launch_label = t.name.unwrap_or(t.agent_id);
        let (program, agent, runtime) = (
            harness.program(),
            harness.agent_token(),
            harness.headed_runtime_kind(),
        );
        let resolved_account = match explicit_account {
            Some(acc) => acc.clone(),
            None => {
                if let Some(store) = self.runtime_store.as_ref() {
                    let home = self
                        .nexus_home
                        .clone()
                        .unwrap_or_else(nexus_common::resolve_nexus_home);
                    let runtime_opt = self
                        .plugin_runtime
                        .read()
                        .ok()
                        .and_then(|guard| guard.clone());
                    let proxy_ctx = self.prepared_proxy_launch_context(t.session, agent);
                    crate::daemon::account_launch::resolve_launch_account_with_proxy_context(
                        store,
                        &home,
                        t.agent_id,
                        Some(&t.session.0),
                        agent,
                        runtime_opt.as_deref(),
                        proxy_ctx,
                    )
                    .await
                    .map_err(|e| PtyError::Spawn(e.to_string()))?
                } else {
                    crate::daemon::account_launch::ResolvedLaunchAccount::default()
                }
            }
        };
        let command = harness
            .headed_pty_command(
                &ContractHarnessIdentity {
                    name: launch_label,
                    project: t.project,
                    client_key: t.client_key,
                    agent,
                },
                &launch_cli(nexus_exe),
                harness_args,
            )
            .map_err(|e| PtyError::Spawn(format!("resolve {program} headed command: {e}")))?;
        let (prog, mut args) = (command.program, command.args);
        let prog = resolve_headed_harness_program(agent, program, &prog, Path::new(t.cwd))?;
        // Check before capture_antigravity_binding can invalidate an existing turn owner.
        if resolved_account.expected_handle.is_some() {
            crate::daemon::account_launch::verify_harness_account_prelaunch(
                agent,
                &prog,
                Some(Path::new(t.cwd)),
                &resolved_account.env_overrides,
                &resolved_account.env_unset,
                resolved_account.expected_handle.as_deref(),
            )
            .await
            .map_err(PtyError::Spawn)?;
        }
        if let Some(store) = &self.runtime_store {
            let observed = crate::daemon::account_launch::probe_harness_account_login(
                agent,
                &prog,
                Some(Path::new(t.cwd)),
                &resolved_account.env_overrides,
                &resolved_account.env_unset,
            )
            .await;
            let _ = nexus_store::repos::AgentRuntimes::new(store)
                .set_account_login_handle(&t.session.0, observed.as_deref())
                .await;
            let ws_opt = self.ws_sink.read().ok().and_then(|g| g.clone());
            if let Some(ws) = ws_opt {
                nexus_contracts::EventSink::project_runtime_binding(
                    &ws,
                    t.session,
                    &nexus_contracts::AgentId(t.agent_id.to_string()),
                )
                .await;
            }
        }
        let (claude_completion, antigravity_completion) = if register_completions {
            (
                self.capture_claude_binding_for_account(
                    t.session,
                    runtime,
                    harness_args,
                    resolved_account.account_ref.as_deref(),
                    &resolved_account.env_overrides,
                ),
                self.capture_antigravity_binding(t.session, runtime, harness_args),
            )
        } else {
            (
                (runtime == HeadedRuntimeKind::ClaudeNative).then(|| {
                    let paths = ClaudeNativeBridgePaths::new(&default_nexus_state_dir(), t.session);
                    let seed = claude_native_resume_id_from_tail(harness_args).map(str::to_string);
                    let owner = Arc::new(if seed.is_some() {
                        ClaudeTurnCompletion::for_resume(seed, Some(paths.hook_log_path))
                    } else {
                        ClaudeTurnCompletion::new(None, Some(paths.hook_log_path))
                    });
                    self.attach_catalog_cache_to_completion(
                        &owner,
                        resolved_account.account_ref.as_deref(),
                        &resolved_account.env_overrides,
                    );
                    owner
                }),
                (runtime == HeadedRuntimeKind::AntigravityNative).then(|| {
                    let paths = AntigravityNativeBridgePaths::new(
                        &antigravity_nexus_state_dir(),
                        t.session,
                    );
                    Arc::new(AntigravityTurnCompletion::for_resume(
                        antigravity_resume_id_from_tail(harness_args).map(str::to_string),
                        Some(paths.hook_log_path),
                    ))
                }),
            )
        };
        if runtime == HeadedRuntimeKind::ClaudeNative {
            let effective_config_dir = effective_claude_config_dir(
                &resolved_account.env_overrides,
                &resolved_account.env_unset,
            );
            let (paths, launch_cfg) = self
                .prepare_claude_native_runtime_with_mcp_hub_and_config(
                    t.session,
                    t.agent_id,
                    t.name,
                    t.project,
                    t.client_key,
                    nexus_exe,
                    t.cwd,
                    &default_nexus_state_dir(),
                    claude_native_resume_id_from_tail(harness_args),
                    mcp_hub.as_ref(),
                )
                .await?;
            if mcp_hub.is_some() {
                args = headed_pty_args_with_mcp_hub(&paths.mcp_config_path());
                args.extend(harness_args.iter().cloned());
                nexus_harness_claude::headed::keep_tail_permission_mode(&mut args);
            }
            let trust_dirs = claude_trust_dirs_for_launch(
                t.cwd,
                &args,
                &nexus_harness_claude::skill::shared_claude_bus_dir(),
            );
            seed_claude_trust_dirs(&trust_dirs, effective_config_dir.as_deref());
            append_claude_settings_arg(&mut args, &paths);
            let desired_skills = launch_cfg
                .as_ref()
                .map(|c| c.skills.as_slice())
                .unwrap_or(&[]);
            if let Some(plugin_dir) =
                nexus_harness_claude::native::bridge::materialize_launch_skills_plugin(
                    &paths,
                    desired_skills,
                )
                .map_err(|e| PtyError::Io(format!("materialize claude launch skills: {e}")))?
            {
                args.push("--plugin-dir".into());
                args.push(plugin_dir.to_string_lossy().into_owned());
            }
            if let Some(instr_path) =
                nexus_harness_claude::native::bridge::materialize_standing_instructions(
                    &paths,
                    launch_cfg.as_ref().and_then(|c| c.instructions.as_ref()),
                )
                .map_err(|e| {
                    PtyError::Io(format!("materialize claude standing instructions: {e}"))
                })?
            {
                args.push("--append-system-prompt-file".into());
                args.push(instr_path.to_string_lossy().into_owned());
            }
            if let Some(store) = &self.runtime_store {
                let model = nexus_harness_claude::headed::model_flag_from_tail(harness_args);
                let effort = nexus_harness_claude::headed::effort_flag_from_tail(harness_args);
                if model.is_some() || effort.is_some() {
                    ClaudeRuntimeStateRepo::new(store)
                        .set_configured_model_effort(
                            t.session,
                            model.as_deref(),
                            effort.as_deref(),
                            false,
                        )
                        .await
                        .map_err(|e| {
                            PtyError::Io(format!("persist claude configured model/effort: {e}"))
                        })?;
                }
            }
        }
        if runtime == HeadedRuntimeKind::AntigravityNative {
            let (custom_settings, mut remaining_args) = if mcp_hub.is_some() {
                resolve_headed_antigravity_settings_override(&args, Path::new(t.cwd))
                    .map_err(PtyError::Io)?
            } else {
                (None, args)
            };
            let paths = self
                .prepare_antigravity_native_runtime_with_mode_custom_settings_and_mcp_hub(
                    t.session,
                    t.agent_id,
                    t.name,
                    t.project,
                    t.client_key,
                    nexus_exe,
                    t.cwd,
                    &add_dir_targets(harness_args),
                    execution_mode_from_tail(harness_args).as_deref(),
                    &antigravity_nexus_state_dir(),
                    antigravity_resume_id_from_tail(harness_args),
                    custom_settings.as_deref(),
                    mcp_hub.as_ref(),
                )
                .await?;
            if mcp_hub.is_some() || !has_settings_arg(&remaining_args) {
                append_antigravity_settings_arg(&mut remaining_args, &paths);
            }
            args = remaining_args;
        }
        let agent_proxy_enabled = self.agent_proxy_enabled(t.agent_id).await;
        if agent == "codex" {
            let launch_cfg = crate::daemon::launch_config::load_launch_config_snapshot_for_spawn(
                &default_nexus_state_dir(),
                t.session,
            )
            .map_err(|e| PtyError::Io(format!("load codex launch config snapshot: {e}")))?;
            if let Some(hub) = &mcp_hub {
                args = nexus_harness_codex::headed::headed_pty_args_with_launch_config(
                    Some(hub),
                    launch_cfg.as_ref(),
                )
                .map_err(PtyError::Io)?;
                args.extend(harness_args.iter().cloned());
            } else if let Some(cfg) = launch_cfg.as_ref() {
                let extra = nexus_harness_codex::headed::codex_launch_config_overrides(None, Some(cfg))
                    .map_err(PtyError::Io)?;
                let mut merged = Vec::with_capacity(extra.len() * 2 + args.len());
                for item in extra {
                    merged.push("-c".into());
                    merged.push(item);
                }
                merged.extend(args);
                args = merged;
            }
            nexus_harness_codex::headed::keep_tail_policy(&mut args);
            if let Some(base_url) = self.codex_proxy_base_url(t.session) {
                nexus_harness_codex::headed::append_codex_proxy_args(&mut args, &base_url)
                    .map_err(PtyError::Spawn)?;
            } else if crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
                "codex",
                agent_proxy_enabled,
            ) {
                return Err(PtyError::Spawn(
                    "proxy_unavailable: headed Codex requires an active proxy route when NEXUS_PROXY_CODEX_ENABLED=1".into(),
                ));
            }
        }
        let resolved_memory = self.resolved_agent_memory(agent, Some(t.agent_id));
        let mut env = merge_agent_memory_env(
            &resolved_memory,
            nexus_runtime_env(
                t.session,
                t.agent_id,
                t.name,
                t.project,
                t.client_key,
                agent,
            ),
        );
        self.append_session_key_env(t.session, t.client_key, false, &mut env);
        append_claude_config_env(&mut env, runtime);
        if runtime == HeadedRuntimeKind::AntigravityNative {
            env.push(("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "1".into()));
            if let Some(hub) = &mcp_hub {
                env.push((NEXUS_MCP_URL_ENV.into(), hub.hub_url.clone()));
                env.push((NEXUS_MCP_TOKEN_ENV.into(), hub.token.clone()));
            }
            if let Some(base_url) = self.agy_proxy_base_url(t.session) {
                env.push(("CLOUD_CODE_URL".into(), base_url));
            } else if crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
                "agy",
                agent_proxy_enabled,
            ) {
                return Err(PtyError::Spawn(
                    "proxy_unavailable: headed Antigravity requires an active proxy route when NEXUS_PROXY_AGY_ENABLED=1".into(),
                ));
            }
        }
        if agent == "claude" {
            // T-1864: Prevent Claude Code from delegating a Nexus-owned relaunch to a pre-spawned
            // `bg-spare` background daemon process that lacks Nexus's identity env (`NEXUS_NAME`,
            // `NEXUS_AGENT_ID`, `NEXUS_SESSION_ID`, `NEXUS_CLIENT_KEY`).
            env.retain(|(k, _)| k != "CLAUDE_CODE_DISABLE_BACKGROUND_DAEMON");
            env.push(("CLAUDE_CODE_DISABLE_BACKGROUND_DAEMON".into(), "1".into()));
            if let Some(base_url) = self.claude_proxy_base_url(t.session) {
                env.push(("ANTHROPIC_BASE_URL".into(), base_url));
            } else if crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
                "claude",
                agent_proxy_enabled,
            ) {
                return Err(PtyError::Spawn(
                    "proxy_unavailable: headed Claude requires an active proxy route when NEXUS_PROXY_CLAUDE_ENABLED=1".into(),
                ));
            }
        }
        validate_nexus_identity_env(&env, &t.session.0, t.agent_id).map_err(PtyError::Spawn)?;
        if agent == "codex" {
            if let Some(hub) = &mcp_hub {
                env.push((NEXUS_MCP_TOKEN_ENV.into(), hub.token.clone()));
            }
        }
        if agent == "pi" {
            let launch_cfg = crate::daemon::launch_config::load_launch_config_snapshot_for_spawn(
                &default_nexus_state_dir(),
                t.session,
            )
            .map_err(|e| PtyError::Io(format!("load pi launch config snapshot: {e}")))?;
            if let Some(instr_path) = materialize_pi_standing_instructions(
                &default_nexus_state_dir(),
                t.session,
                launch_cfg.as_ref().and_then(|c| c.instructions.as_ref()),
            )
            .map_err(|e| PtyError::Io(format!("materialize pi standing instructions: {e}")))?
            {
                append_pi_standing_instructions_arg(&mut args, &instr_path);
            }
            if let Some(proxy_env) = self.pi_proxy_env_overrides(t.session) {
                env.extend(proxy_env);
            } else if crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
                "pi",
                agent_proxy_enabled,
            ) {
                return Err(PtyError::Spawn(
                    "proxy_unavailable: headed Pi requires an active proxy route when NEXUS_PROXY_PI_ENABLED=1".into(),
                ));
            }
        }
        let hermes_bridge = if runtime == HeadedRuntimeKind::HermesGateway {
            let events = events.ok_or_else(|| {
                PtyError::Spawn("hermes gateway launch requires an event sink".into())
            })?;
            let bell = bell
                .ok_or_else(|| PtyError::Spawn("hermes gateway launch requires a bell".into()))?;
            let profile = hermes_gateway_profile(t.session, launch_label)?;
            let hermes_proxy = self.hermes_proxy_route_config(t.session);
            let approval_mode = match self.hook_decisions.get() {
                Some(broker) => broker.approval_mode_for_agent(t.agent_id).await,
                None => None,
            };
            let launch_cfg = crate::daemon::launch_config::load_launch_config_snapshot_for_spawn(
                &default_nexus_state_dir(),
                t.session,
            )
            .map_err(|e| PtyError::Spawn(format!("load Hermes launch config snapshot: {e}")))?;
            write_hermes_gateway_profile_with_launch_config(
                &profile,
                mcp_hub.as_ref(),
                Some(&launch_cli(nexus_exe)),
                hermes_proxy.as_ref().map(|(base, _)| base.as_str()),
                approval_mode,
                launch_cfg.as_ref(),
            )
            .map_err(|e| PtyError::Spawn(format!("write Hermes gateway profile: {e}")))?;
            if let Some((_, proxy_env)) = hermes_proxy {
                env.extend(proxy_env);
            }
            if let Some(hub) = &mcp_hub {
                env.push((NEXUS_MCP_URL_ENV.into(), hub.hub_url.clone()));
                env.push((NEXUS_MCP_TOKEN_ENV.into(), hub.token.clone()));
            }
            env.push((
                "HERMES_HOME".into(),
                profile.home.to_string_lossy().into_owned(),
            ));
            let bridge = match model_reporting {
                Some(r) => HermesGatewayBridge::start_observed(
                    t.session.clone(),
                    profile.bridge_socket.clone(),
                    profile.bridge_token.clone(),
                    events,
                    bell,
                    r,
                ),
                None => HermesGatewayBridge::start(
                    t.session.clone(),
                    profile.bridge_socket.clone(),
                    profile.bridge_token.clone(),
                    events,
                    bell,
                ),
            }
            .map_err(|e| PtyError::Spawn(format!("start native gateway bridge: {e}")))?;
            if let Some(broker) = self.hook_decisions.get().cloned() {
                bridge.attach_hook_record_port(
                    broker.clone() as Arc<dyn nexus_harness_core::HookRecordPort>,
                );
                bridge.attach_decision_port(Arc::new(
                    crate::daemon::hook_decisions::AgentDecisionPort::new(broker, t.agent_id),
                ));
            }
            if let Some(publisher) = self.gateway_stream.clone() {
                let session_id = t.session.0.clone();
                let agent_id = t.agent_id.to_owned();
                bridge.set_model_state_publisher(Arc::new(move |state| {
                    publisher.publish_session_model_state(&session_id, Some(&agent_id), state);
                }));
            }
            env.push((
                "NEXUS_HERMES_BRIDGE_SOCKET".into(),
                bridge.endpoint().to_string(),
            ));
            env.push((
                "NEXUS_HERMES_BRIDGE_TOKEN".into(),
                profile.bridge_token.clone(),
            ));
            Some((bridge, profile.home))
        } else {
            None
        };
        let memory_limits = resolved_memory.scope_limits();
        let mut memory_env_remove = resolved_memory.unset_env;
        crate::daemon::account_launch::apply_resolved_account_env(
            &mut env,
            &mut memory_env_remove,
            &resolved_account,
        );
        if let Some(ref completion) = claude_completion {
            completion.set_probe_context(
                nexus_harness_claude::native::model_catalog::ClaudeProbeContext {
                    cwd: Some(PathBuf::from(t.cwd)),
                    env: env.clone(),
                },
            );
        }
        Ok(PreparedHeadedLaunch {
            prog,
            args,
            env,
            memory_limits,
            memory_env_remove,
            runtime,
            harness_kind: agent.to_string(),
            hermes_bridge,
            claude_completion,
            antigravity_completion,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn launch_headed_pty_observed(
        &self,
        session: &SessionId,
        kind: &HarnessId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
        harness_args: &[String],
        events: Option<Arc<dyn EventSink>>,
        bell: Option<Bell>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> Result<(), PtyError> {
        self.launch_headed_pty_observed_with_mcp_hub(
            session,
            kind,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            size,
            harness_args,
            events,
            bell,
            model_reporting,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn launch_headed_pty_observed_with_mcp_hub(
        &self,
        session: &SessionId,
        kind: &HarnessId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
        harness_args: &[String],
        events: Option<Arc<dyn EventSink>>,
        bell: Option<Bell>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<(), PtyError> {
        let t = SpawnTarget {
            session,
            agent_id,
            name,
            project,
            client_key,
            cwd,
            size,
        };
        let u = self
            .spawn_unpublished_mux_with_mcp_hub(
                t,
                kind,
                nexus_exe,
                harness_args,
                events,
                bell,
                model_reporting,
                mcp_hub,
            )
            .await?;
        self.publish_mux(u).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn spawn_unpublished_mux(
        &self,
        t: SpawnTarget<'_>,
        kind: &HarnessId,
        nexus_exe: &str,
        harness_args: &[String],
        events: Option<Arc<dyn EventSink>>,
        bell: Option<Bell>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> Result<UnpublishedMux, PtyError> {
        self.spawn_unpublished_mux_with_mcp_hub(
            t,
            kind,
            nexus_exe,
            harness_args,
            events,
            bell,
            model_reporting,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn spawn_unpublished_mux_with_mcp_hub(
        &self,
        t: SpawnTarget<'_>,
        kind: &HarnessId,
        nexus_exe: &str,
        harness_args: &[String],
        events: Option<Arc<dyn EventSink>>,
        bell: Option<Bell>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<UnpublishedMux, PtyError> {
        let p = self
            .prepare_headed_launch(
                t,
                kind,
                nexus_exe,
                harness_args,
                events,
                bell,
                model_reporting,
                false,
                mcp_hub,
            )
            .await?;
        let unset: &[&str] = if p.runtime == HeadedRuntimeKind::AntigravityNative {
            STRIPPED_AMBIENT_API_KEYS
        } else if p.runtime == HeadedRuntimeKind::ClaudeNative {
            // Never allow an ambient CLAUDE_CODE_EFFORT_LEVEL to override /effort on headed PTYs.
            &["CLAUDE_CODE_EFFORT_LEVEL"]
        } else {
            &[]
        };
        let mux = spawn_mux_cmd(
            t.session,
            nexus_exe,
            &p.prog,
            &p.args,
            t.cwd,
            t.size,
            &p.env,
            unset,
            &p.memory_env_remove,
            &p.memory_limits,
        )
        .await?;
        Ok(UnpublishedMux {
            session: t.session.clone(),
            runtime: p.runtime,
            harness_kind: p.harness_kind,
            cwd: t.cwd.to_string(),
            mux,
            hermes_bridge: p.hermes_bridge,
            claude_completion: p.claude_completion,
            antigravity_completion: p.antigravity_completion,
            armed: true,
        })
    }

    pub(crate) async fn publish_mux(&self, mut u: UnpublishedMux) -> Result<(), PtyError> {
        let (session, runtime, mux) = (&u.session, u.runtime, u.mux.clone());
        let input_backend = mux.clone() as Arc<dyn HarnessInput>;
        if runtime == HeadedRuntimeKind::ClaudeNative {
            self.persist_claude_process_detail(session, mux.child_pid(), None)
                .await?;
        } else if runtime == HeadedRuntimeKind::AntigravityNative {
            self.persist_antigravity_process_detail(session, mux.child_pid())
                .await?;
        }
        if let Some((_, hermes_home)) = u.hermes_bridge.as_ref() {
            self.persist_hermes_gateway_state(
                session,
                &hermes_home.join("state.db"),
                &u.cwd,
                mux.child_pid(),
                "mux",
            )
            .await?;
        }
        if let Some(o) = u.claude_completion.as_ref() {
            if let Some(old) = self
                .claude_completions
                .lock()
                .unwrap()
                .insert(session.clone(), o.clone())
            {
                old.invalidate();
            }
        }
        if let Some(o) = u.antigravity_completion.as_ref() {
            if let Some(old) = self
                .antigravity_completions
                .lock()
                .unwrap()
                .insert(session.clone(), o.clone())
            {
                old.invalidate();
            }
        }
        let terminal = self.bind_pty_backend_for_witness(
            session,
            Arc::new(MuxPtyBackend {
                harness: mux.clone(),
            }) as Arc<dyn PtyBackend>,
            repaint_witness_for(runtime),
        )?;
        self.set_setup_screen_kind(
            session,
            setup_screen_kind_for_headed(runtime, Some(&u.harness_kind)),
        );
        if let Some((bridge, _)) = u.hermes_bridge.take() {
            if let Some(old) = self
                .native_gateways
                .lock()
                .unwrap()
                .insert(session.clone(), bridge.clone())
            {
                old.revoke_model();
            }
            self.transport.bind(
                session.clone(),
                Arc::new(HermesMuxHarness { mux, bridge }) as Arc<dyn HarnessInput>,
            );
        } else if runtime == HeadedRuntimeKind::ClaudeNative {
            let completion = u
                .claude_completion
                .take()
                .expect("native launch captured its owner");
            self.bind_claude_input(
                session,
                completion.clone(),
                Arc::new(ClaudeRawPtyInput {
                    input: input_backend,
                    terminal,
                    completion,
                }),
            )?;
        } else if runtime == HeadedRuntimeKind::AntigravityNative {
            let completion = u
                .antigravity_completion
                .take()
                .expect("native launch captured its owner");
            self.bind_antigravity_input(
                session,
                completion.clone(),
                Arc::new(AntigravityRawPtyInput {
                    input: input_backend,
                    terminal,
                    completion,
                }),
            )?;
        } else {
            self.transport.bind(session.clone(), input_backend);
        }
        u.armed = false;
        Ok(())
    }
}

impl PtySupervisor {
    /// Prepare launch-local Claude native bridge files and persist sidecar runtime state.
    ///
    /// This is separated from tmux launch so tests can verify Claude's native bridge setup without
    /// spawning a real Claude process. The bridge remains harness-local: it writes settings/hooks
    /// under `state_dir` and never adds daemon RPC, WebSocket, Unix-socket, or gateway control APIs.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_claude_native_runtime(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        state_dir: &Path,
        known_claude_session_id: Option<&str>,
    ) -> Result<ClaudeNativeBridgePaths, PtyError> {
        self.prepare_claude_native_runtime_with_mcp_hub(
            session,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            state_dir,
            known_claude_session_id,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_claude_native_runtime_with_mcp_hub(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        state_dir: &Path,
        known_claude_session_id: Option<&str>,
        mcp_hub: Option<&McpHubLaunchConfig>,
    ) -> Result<ClaudeNativeBridgePaths, PtyError> {
        let (paths, _) = self
            .prepare_claude_native_runtime_with_mcp_hub_and_config(
                session,
                agent_id,
                name,
                project,
                client_key,
                nexus_exe,
                cwd,
                state_dir,
                known_claude_session_id,
                mcp_hub,
            )
            .await?;
        Ok(paths)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_claude_native_runtime_with_mcp_hub_and_config(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        state_dir: &Path,
        known_claude_session_id: Option<&str>,
        mcp_hub: Option<&McpHubLaunchConfig>,
    ) -> Result<(ClaudeNativeBridgePaths, Option<nexus_contracts::LaunchConfig>), PtyError> {
        let launch_label = name.unwrap_or(agent_id);
        nexus_harness_claude::skill::install_bus_skill(cwd);
        let paths = ClaudeNativeBridgePaths::new(state_dir, session);
        let launch_cfg = crate::daemon::launch_config::load_launch_config_snapshot_for_spawn(state_dir, session)
            .map_err(|e| PtyError::Io(format!("load claude launch config snapshot: {e}")))?;
        nexus_harness_claude::native::bridge::write_bridge_identity(&paths, launch_label, session)
            .map_err(|e| PtyError::Io(format!("write claude bridge identity: {e}")))?;
        nexus_harness_claude::native::bridge::write_launch_settings_with_launch_config(
            &paths,
            mcp_hub,
            launch_label,
            project,
            &launch_cli(nexus_exe),
            client_key,
            "claude",
            Some(Path::new(cwd)),
            launch_cfg.as_ref(),
        )
        .map_err(|e| PtyError::Io(format!("write claude native bridge settings: {e}")))?;
        if let Some(store) = &self.runtime_store {
            let repo = ClaudeRuntimeStateRepo::new(store);
            let existing = repo
                .find_by_runtime_id(session)
                .await
                .map_err(|e| PtyError::Io(format!("read claude runtime state: {e}")))?;
            // On daemon reboot or reattach without a prior sidecar row, seed existing hook and
            // message-delta logs to EOF so historical turns are not replayed as live events.
            let mut initial_cursors =
                nexus_harness_claude::storage::ClaudeRuntimeInitialCursors::default();
            if existing.is_none() {
                if let Ok(meta) = std::fs::symlink_metadata(&paths.hook_log_path) {
                    if meta.file_type().is_file() {
                        initial_cursors.hook_cursor = i64::try_from(meta.len()).unwrap_or(0);
                        initial_cursors.hook_file_id = Some(
                            nexus_harness_claude::native::forwarder::file_identity(&meta),
                        );
                    }
                }
                if let Ok(meta) = std::fs::symlink_metadata(&paths.message_delta_log_path) {
                    if meta.file_type().is_file() {
                        initial_cursors.message_delta_cursor =
                            i64::try_from(meta.len()).unwrap_or(0);
                        initial_cursors.message_delta_file_id = Some(
                            nexus_harness_claude::native::forwarder::file_identity(&meta),
                        );
                    }
                }
            }
            repo.upsert_launch_with_initial_cursors(
                ClaudeRuntimeLaunch {
                    runtime_id: session.clone(),
                    bridge_dir: paths.bridge_dir.clone(),
                    claude_session_id: known_claude_session_id.map(str::to_string),
                    launch_cwd: PathBuf::from(cwd),
                    transcript_path: existing
                        .is_none()
                        .then(|| paths.bridge_dir.join("transcript.jsonl")),
                    bridge_pid: None,
                    hook_pids_json: None,
                },
                initial_cursors,
            )
            .await
            .map_err(|e| PtyError::Io(format!("persist claude runtime state: {e}")))?;
        }
        Ok((paths, launch_cfg))
    }

    /// Prepare launch-local Antigravity bridge files (`.agents/plugins/nexus-bridge/` +
    /// `--settings` trust file + hook helper script) and persist sidecar runtime state.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_antigravity_native_runtime(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        extra_trusted_dirs: &[String],
        state_dir: &Path,
        known_antigravity_session_id: Option<&str>,
    ) -> Result<AntigravityNativeBridgePaths, PtyError> {
        self.prepare_antigravity_native_runtime_with_mode(
            session,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            extra_trusted_dirs,
            None,
            state_dir,
            known_antigravity_session_id,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_antigravity_native_runtime_with_mode(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        extra_trusted_dirs: &[String],
        execution_mode: Option<&str>,
        state_dir: &Path,
        known_antigravity_session_id: Option<&str>,
    ) -> Result<AntigravityNativeBridgePaths, PtyError> {
        self.prepare_antigravity_native_runtime_with_mode_and_mcp_hub(
            session,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            extra_trusted_dirs,
            execution_mode,
            state_dir,
            known_antigravity_session_id,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_antigravity_native_runtime_with_mode_and_mcp_hub(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        extra_trusted_dirs: &[String],
        execution_mode: Option<&str>,
        state_dir: &Path,
        known_antigravity_session_id: Option<&str>,
        mcp_hub: Option<&McpHubLaunchConfig>,
    ) -> Result<AntigravityNativeBridgePaths, PtyError> {
        self.prepare_antigravity_native_runtime_with_mode_custom_settings_and_mcp_hub(
            session,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            extra_trusted_dirs,
            execution_mode,
            state_dir,
            known_antigravity_session_id,
            None,
            mcp_hub,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_antigravity_native_runtime_with_mode_custom_settings_and_mcp_hub(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        extra_trusted_dirs: &[String],
        execution_mode: Option<&str>,
        state_dir: &Path,
        known_antigravity_session_id: Option<&str>,
        custom_settings_path: Option<&Path>,
        mcp_hub: Option<&McpHubLaunchConfig>,
    ) -> Result<AntigravityNativeBridgePaths, PtyError> {
        let launch_label = name.unwrap_or(agent_id);
        let paths = AntigravityNativeBridgePaths::new(state_dir, session);
        let launch_cfg = crate::daemon::launch_config::load_launch_config_snapshot_for_spawn(state_dir, session)
            .map_err(|e| PtyError::Io(format!("load antigravity launch config snapshot: {e}")))?;
        nexus_harness_antigravity::native::bridge::write_launch_bridge_with_launch_config(
            &paths,
            Path::new(cwd),
            extra_trusted_dirs,
            custom_settings_path,
            launch_label,
            Some(session),
            project,
            &launch_cli(nexus_exe),
            client_key,
            "agy",
            mcp_hub,
            launch_cfg.as_ref(),
        )
        .map_err(|e| PtyError::Io(format!("write antigravity native bridge files: {e}")))?;
        nexus_harness_antigravity::native::bridge::write_bridge_identity_with_metadata(
            &paths,
            launch_label,
            session,
            Some(agent_id),
            execution_mode,
        )
        .map_err(|e| PtyError::Io(format!("write antigravity bridge identity metadata: {e}")))?;
        if let Some(installed) =
            nexus_harness_antigravity::native::approval::probe_installed_agy_version()
        {
            if let Err(drift) =
                nexus_harness_antigravity::native::approval::verify_agy_screen_detector_version(
                    &installed,
                )
            {
                tracing::warn!(
                    target: "nexus::pty_supervisor",
                    session = %session.0,
                    installed_version = %installed,
                    "{drift}"
                );
            }
        }
        if let Some(store) = &self.runtime_store {
            let repo = AntigravityRuntimeStateRepo::new(store);
            let existing = repo
                .find_by_runtime_id(session)
                .await
                .map_err(|e| PtyError::Io(format!("read antigravity runtime state: {e}")))?;
            // If respawning or resuming without a prior sidecar row, seed BOTH the existing
            // hook log EOF cursor and the transcript path + pre-launch EOF cursor so old turns
            // and old hook records are not replayed while new turns stream cleanly.
            let mut seeded_transcript = None;
            let mut seeded_cursor = None;
            let mut seeded_hook_cursor = None;
            if existing.is_none() {
                if let Ok(meta) = std::fs::symlink_metadata(&paths.hook_log_path) {
                    if meta.file_type().is_file() {
                        seeded_hook_cursor = i64::try_from(meta.len()).ok();
                    }
                }
                if let Some(conv_id) = known_antigravity_session_id {
                    if let Ok(home) = std::env::var("HOME") {
                        if let Some(candidate) =
                            default_transcript_path_for_conversation(Path::new(&home), conv_id)
                        {
                            if let Ok(meta) = std::fs::symlink_metadata(&candidate) {
                                if meta.file_type().is_file() {
                                    seeded_transcript = Some(candidate);
                                    seeded_cursor = i64::try_from(meta.len()).ok();
                                }
                            }
                        }
                    }
                }
            }
            repo.upsert_launch(AntigravityRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: known_antigravity_session_id.map(str::to_string),
                launch_cwd: PathBuf::from(cwd),
                transcript_path: seeded_transcript.clone(),
                bridge_pid: None,
                add_dirs: extra_trusted_dirs.to_vec(),
                execution_mode: execution_mode.map(str::to_string),
            })
            .await
            .map_err(|e| PtyError::Io(format!("persist antigravity runtime state: {e}")))?;
            if let Some(hook_cursor) = seeded_hook_cursor {
                repo.set_cursors(session, Some(hook_cursor), None)
                    .await
                    .map_err(|e| PtyError::Io(format!("seed native hook cursor: {e}")))?;
            }
            if let (Some(path), Some(cursor)) = (seeded_transcript, seeded_cursor) {
                repo.set_transcript_path_and_cursor(session, path, cursor)
                    .await
                    .map_err(|e| {
                        PtyError::Io(format!("seed antigravity transcript cursor: {e}"))
                    })?;
            }
        }
        Ok(paths)
    }

    pub(crate) fn existing_antigravity_turn_completion(
        &self,
        session: &SessionId,
    ) -> Option<Arc<AntigravityTurnCompletion>> {
        self.antigravity_completions
            .lock()
            .unwrap()
            .get(session)
            .cloned()
    }

    pub(crate) fn antigravity_turn_completion(
        &self,
        session: &SessionId,
    ) -> Arc<AntigravityTurnCompletion> {
        self.antigravity_completions
            .lock()
            .unwrap()
            .entry(session.clone())
            .or_insert_with(|| Arc::new(AntigravityTurnCompletion::for_adoption(None)))
            .clone()
    }

    fn capture_antigravity_binding(
        &self,
        session: &SessionId,
        runtime: HeadedRuntimeKind,
        args: &[String],
    ) -> Option<Arc<AntigravityTurnCompletion>> {
        if runtime != HeadedRuntimeKind::AntigravityNative {
            return None;
        }
        let paths = AntigravityNativeBridgePaths::new(&antigravity_nexus_state_dir(), session);
        let owner = Arc::new(AntigravityTurnCompletion::for_resume(
            antigravity_resume_id_from_tail(args).map(str::to_string),
            Some(paths.hook_log_path),
        ));
        if let Some(old) = self
            .antigravity_completions
            .lock()
            .unwrap()
            .insert(session.clone(), owner.clone())
        {
            old.invalidate();
        }
        Some(owner)
    }

    pub(crate) fn with_antigravity_owner<T>(
        &self,
        session: &SessionId,
        owner: &Arc<AntigravityTurnCompletion>,
        attach: impl FnOnce() -> T,
    ) -> Option<T> {
        let owners = self.antigravity_completions.lock().unwrap();
        if !owners
            .get(session)
            .is_some_and(|current| Arc::ptr_eq(current, owner))
            || !owner.is_current()
        {
            return None;
        }
        Some(attach())
    }

    fn bind_antigravity_input(
        &self,
        session: &SessionId,
        owner: Arc<AntigravityTurnCompletion>,
        input: Arc<dyn HarnessInput>,
    ) -> Result<(), PtyError> {
        // Hold input while agy asks a question or permission for this session. The broker may
        // be attached after launch, so the probe reads it at each check.
        let broker = self.hook_decisions.clone();
        let probe_session = session.clone();
        owner
            .typed_inputs
            .attach(&session.0, self.delivery_confirmation.clone());
        owner.set_question_probe(Arc::new(move || {
            broker
                .get()
                .is_some_and(|broker| broker.has_pending_for_session(&probe_session))
        }));
        // Retained queue receipts expire once agy's native queue no longer shows them, and
        // live TUI tray + Sending-to-agent state is published for Lens (T-1095/T-1120).
        let screens = self.terminal_screens.clone();
        let queue_session = session.clone();
        owner.set_queue_rows_probe(Arc::new(move || {
            let terminal = screens.lock().unwrap().get(&queue_session).cloned()?;
            native_queue_rows(&terminal, TuiSubmitStrategy::Antigravity)
        }));
        let screen_state_screens = self.terminal_screens.clone();
        let screen_state_session = session.clone();
        owner.set_queue_screen_probe(Arc::new(move || {
            let terminal = screen_state_screens
                .lock()
                .unwrap()
                .get(&screen_state_session)
                .cloned()?;
            let screen = terminal.contents_for_input()?;
            Some(nexus_harness_antigravity::native::input_queue::native_queue_screen_state(&screen))
        }));
        if let Some(publisher) = self.gateway_stream.clone() {
            owner.set_queue_state_publisher(publisher);
        }
        let screens = self.terminal_screens.clone();
        let queue_session = session.clone();
        owner.set_stop_queue_probe(Arc::new(move || {
            let terminal = screens.lock().unwrap().get(&queue_session).cloned()?;
            antigravity_stop_queue_row(&terminal)
        }));
        let terminal = self.terminal_screen(session);
        let model_choice: Arc<native_model_choice::NativeModelChoice> = Arc::default();
        let harness = Arc::new(AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input,
            completion: owner.clone(),
            terminal,
        });
        if let Some(publisher) = self.gateway_stream.clone() {
            let session_id = session.0.clone();
            let weak_harness = Arc::downgrade(&harness);
            let last_state: Arc<Mutex<Option<serde_json::Value>>> = Arc::default();
            model_choice.set_on_change(Arc::new(move || {
                let Some(harness) = weak_harness.upgrade() else {
                    return;
                };
                let publisher = publisher.clone();
                let session_id = session_id.clone();
                let last_state = last_state.clone();
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        use nexus_pty::HarnessInput;
                        if let Ok(state) = HarnessInput::acp_state(&*harness).await {
                            let mut last = last_state.lock().unwrap();
                            if last.as_ref() != Some(&state) {
                                *last = Some(state.clone());
                                drop(last);
                                publisher.publish_session_model_state(&session_id, None, state);
                            }
                        }
                    });
                }
            }));
        }
        self.with_antigravity_owner(session, &owner, || {
            self.transport.bind(session.clone(), harness)
        })
        .ok_or_else(|| PtyError::Io("native observation binding was replaced during launch".into()))
    }

    /// Backend kind currently bound to a local headed runtime.
    pub fn pty_backend_kind(&self, id: &SessionId) -> Option<&'static str> {
        self.pty_backends
            .lock()
            .unwrap()
            .get(id)
            .map(|backend| backend.kind())
    }

    pub(crate) fn existing_claude_turn_completion(
        &self,
        session: &SessionId,
    ) -> Option<Arc<ClaudeTurnCompletion>> {
        self.claude_completions
            .lock()
            .unwrap()
            .get(session)
            .cloned()
    }

    #[cfg(test)]
    pub(crate) fn insert_claude_turn_completion_for_test(
        &self,
        session: SessionId,
        owner: Arc<ClaudeTurnCompletion>,
    ) {
        self.claude_completions
            .lock()
            .unwrap()
            .insert(session, owner);
    }

    pub(crate) fn claude_turn_completion(&self, session: &SessionId) -> Arc<ClaudeTurnCompletion> {
        self.claude_completions
            .lock()
            .unwrap()
            .entry(session.clone())
            .or_insert_with(|| Arc::new(ClaudeTurnCompletion::for_adoption(None)))
            .clone()
    }

    #[allow(dead_code)]
    fn capture_claude_binding(
        &self,
        session: &SessionId,
        runtime: HeadedRuntimeKind,
        args: &[String],
    ) -> Option<Arc<ClaudeTurnCompletion>> {
        self.capture_claude_binding_for_account(session, runtime, args, None, &[])
    }

    fn capture_claude_binding_for_account(
        &self,
        session: &SessionId,
        runtime: HeadedRuntimeKind,
        args: &[String],
        account_ref: Option<&str>,
        account_env: &[(String, String)],
    ) -> Option<Arc<ClaudeTurnCompletion>> {
        if runtime != HeadedRuntimeKind::ClaudeNative {
            return None;
        }
        let paths = ClaudeNativeBridgePaths::new(&default_nexus_state_dir(), session);
        let resume_seed = claude_native_resume_id_from_tail(args).map(str::to_string);
        let owner = Arc::new(if resume_seed.is_some() {
            ClaudeTurnCompletion::for_resume(resume_seed, Some(paths.hook_log_path))
        } else {
            ClaudeTurnCompletion::new(None, Some(paths.hook_log_path))
        });
        self.attach_catalog_cache_to_completion(&owner, account_ref, account_env);
        if let Some(old) = self
            .claude_completions
            .lock()
            .unwrap()
            .insert(session.clone(), owner.clone())
        {
            old.invalidate();
        }
        Some(owner)
    }

    /// Synchronous observation attachment shares replacement exclusion with owner capture.
    /// This does not reserve the native terminal against a human or own process launch effects.
    pub(crate) fn with_claude_owner<T>(
        &self,
        session: &SessionId,
        owner: &Arc<ClaudeTurnCompletion>,
        attach: impl FnOnce() -> T,
    ) -> Option<T> {
        let owners = self.claude_completions.lock().unwrap();
        if !owners
            .get(session)
            .is_some_and(|current| Arc::ptr_eq(current, owner))
            || !owner.is_current()
        {
            return None;
        }
        Some(attach())
    }

    fn bind_claude_input(
        &self,
        session: &SessionId,
        owner: Arc<ClaudeTurnCompletion>,
        input: Arc<dyn HarnessInput>,
    ) -> Result<(), PtyError> {
        // Hold input while Claude asks a question or permission for this session. The broker
        // may be attached after launch, so the probe reads it at each check.
        let broker = self.hook_decisions.clone();
        let probe_session = session.clone();
        owner
            .typed_inputs
            .attach(&session.0, self.delivery_confirmation.clone());
        owner.set_question_probe(Arc::new(move || {
            broker
                .get()
                .is_some_and(|broker| broker.has_pending_for_session(&probe_session))
        }));
        // Retained queue receipts expire once Claude's native queue no longer shows them.
        let screens = self.terminal_screens.clone();
        let queue_session = session.clone();
        owner.set_queue_rows_probe(Arc::new(move || {
            let terminal = screens.lock().unwrap().get(&queue_session).cloned()?;
            native_queue_rows(&terminal, TuiSubmitStrategy::Claude)
        }));
        // A retained queue receipt whose text is back in the composer (Claude's Esc, the
        // operator's Up) is not gone from Claude: never swept while it shows there.
        let screens = self.terminal_screens.clone();
        let composer_session = session.clone();
        owner.set_composer_probe(Arc::new(move |text: &str| {
            let Some(terminal) = screens.lock().unwrap().get(&composer_session).cloned() else {
                return false;
            };
            composer_shows_queued_text(&terminal, text)
        }));
        let screens = self.terminal_screens.clone();
        let key_session = session.clone();
        owner.set_key_seq_probe(Arc::new(move || {
            screens
                .lock()
                .unwrap()
                .get(&key_session)
                .map_or(0, |terminal| terminal.key_seq())
        }));
        if let Some(store) = self.runtime_store.clone() {
            let persist_session = session.clone();
            owner.set_model_effort_persister(Arc::new(
                move |model: String, effort: Option<String>| {
                    let store = store.clone();
                    let session = persist_session.clone();
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        handle.spawn(async move {
                            if let Err(err) = ClaudeRuntimeStateRepo::new(&store)
                                .set_configured_model_effort(
                                    &session,
                                    Some(&model),
                                    effort.as_deref(),
                                    true,
                                )
                                .await
                            {
                                tracing::warn!(
                                    target: "nexus::pty_supervisor",
                                    session = %session,
                                    error = %err,
                                    "failed to persist confirmed Claude model/effort selection"
                                );
                            }
                        });
                    }
                },
            ));
        }
        if let Some(publisher) = self.gateway_stream.clone() {
            let session_id = session.0.clone();
            owner.set_model_state_publisher(Arc::new(move |state| {
                publisher.publish_session_model_state(&session_id, None, state);
            }));
        }
        self.with_claude_owner(session, &owner, || {
            self.transport.bind(
                session.clone(),
                Arc::new(ClaudeNativeHarness {
                    input,
                    completion: owner.clone(),
                }),
            )
        })
        .ok_or_else(|| PtyError::Io("native observation binding was replaced during launch".into()))
    }

    /// Output stream for the bound local PTY backend.
    pub fn pty_output(&self, id: &SessionId) -> Option<broadcast::Receiver<Vec<u8>>> {
        self.pty_backends
            .lock()
            .unwrap()
            .get(id)
            .map(|backend| backend.output())
    }

    /// Last child exit code observed from the PTY backend for `id`, if exited.
    pub fn last_exit_code(&self, id: &SessionId) -> Option<Option<i32>> {
        self.pty_backends
            .lock()
            .unwrap()
            .get(id)
            .and_then(|backend| backend.last_exit_code())
    }

    /// Local terminal socket endpoint for a PTY-backed runtime, if that runtime exposes one.
    ///
    /// Raw PTY and tmux-backed headed runtimes bind this side-channel. ACP/headless runtimes do not.
    pub fn terminal_endpoint(&self, id: &SessionId) -> Option<TerminalSocketEndpoint> {
        self.terminal.endpoint(id)
    }

    /// Key-only history for the runtime's live terminal binding.
    fn operator_input_probe(&self) -> nexus_harness_core::OperatorInputProbe {
        use nexus_harness_core::OperatorInputObservation::{Observed, Unavailable};

        let terminal = self.terminal.clone();
        Arc::new(move |runtime_id: &str| {
            terminal
                .key_input_snapshot(&SessionId(runtime_id.to_string()))
                .map_or(Unavailable, |(incarnation, last_key_input_at)| Observed {
                    incarnation,
                    last_key_input_at,
                })
        })
    }

    /// Daemon-owned live screen model for a bound headed runtime, when present.
    pub fn terminal_screen(&self, id: &SessionId) -> Option<Arc<ScreenModelBackend>> {
        self.terminal_screens.lock().unwrap().get(id).cloned()
    }

    /// Snapshot all currently bound headed screen models alongside their setup-screen kind.
    pub fn headed_screens(&self) -> Vec<(SessionId, Arc<ScreenModelBackend>, SetupScreenKind)> {
        let screens = self.terminal_screens.lock().unwrap();
        let kinds = self.setup_screen_kinds.lock().unwrap();
        screens
            .iter()
            .map(|(session, screen)| {
                let kind = kinds.get(session).copied().unwrap_or(SetupScreenKind::None);
                (session.clone(), screen.clone(), kind)
            })
            .collect()
    }

    /// Explicitly record which setup-screen detector applies to a bound headed session.
    pub fn set_setup_screen_kind(&self, session: &SessionId, kind: SetupScreenKind) {
        self.setup_screen_kinds
            .lock()
            .unwrap()
            .insert(session.clone(), kind);
    }

    /// Whether `id` is a headed app-server terminal session whose bound terminal screen is
    /// currently held on an interactive setup/sign-in screen (preserving hysteresis across blank
    /// or recovering frames once `waiting_for_setup` is active).
    pub(crate) fn codex_setup_screen_held(&self, id: &SessionId) -> bool {
        let is_app_server_terminal = self.setup_screen_kinds.lock().unwrap().get(id).copied()
            == Some(SetupScreenKind::AppServerTerminal);
        if !is_app_server_terminal {
            return false;
        }
        let Some(screen) = self.terminal_screen(id) else {
            return false;
        };
        if !screen.input_screen_available() {
            return screen.is_waiting_for_setup();
        }
        let contents = screen.contents();
        if nexus_pty::detect_codex_setup_screen(&contents).is_some() {
            screen.set_waiting_for_setup(true);
            return true;
        }
        if nexus_pty::codex_prompt_rendered(&contents) {
            return false;
        }
        screen.is_waiting_for_setup()
    }

    /// Whether `id` is a headed app-server terminal session whose live terminal screen currently
    /// displays a detected setup/sign-in screen.
    pub(crate) fn codex_setup_screen_visible(&self, id: &SessionId) -> bool {
        let is_app_server_terminal = self.setup_screen_kinds.lock().unwrap().get(id).copied()
            == Some(SetupScreenKind::AppServerTerminal);
        if !is_app_server_terminal {
            return false;
        }
        let Some(screen) = self.terminal_screen(id) else {
            return false;
        };
        screen.input_screen_available()
            && nexus_pty::detect_codex_setup_screen(&screen.contents()).is_some()
    }

    #[doc(hidden)]
    pub fn bind_codex_test_terminal(
        &self,
        session: &SessionId,
        backend: Arc<dyn TerminalBackend>,
    ) -> Result<Arc<ScreenModelBackend>, PtyError> {
        let terminal =
            self.bind_terminal_backend(session, backend, RepaintWitness::SettledFrame)?;
        self.set_setup_screen_kind(session, SetupScreenKind::AppServerTerminal);
        Ok(terminal)
    }

    /// Reserve the composer input lane for a pending Lens operator prompt ahead of held bus input.
    pub fn reserve_operator_retry_for_session(&self, session: &SessionId, hold: Duration) {
        if let Some(completion) = self
            .claude_completions
            .lock()
            .unwrap()
            .get(session)
            .cloned()
        {
            completion.reserve_operator_retry(hold);
        }
        if let Some(completion) = self
            .antigravity_completions
            .lock()
            .unwrap()
            .get(session)
            .cloned()
        {
            completion.reserve_operator_retry(hold);
        }
    }

    #[doc(hidden)]
    pub fn bind_claude_test_terminal(
        &self,
        session: &SessionId,
        backend: Arc<dyn TerminalBackend>,
        input: Arc<dyn HarnessInput>,
    ) -> Result<(Arc<ScreenModelBackend>, Arc<ClaudeTurnCompletion>), PtyError> {
        let terminal = self.bind_terminal_backend(
            session,
            backend,
            RepaintWitness::FullWidthComposer(ClaudeRawPtyInput::COMPOSER_PROFILE.strategy),
        )?;
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native-test".into()), None));
        if let Some(old) = self
            .claude_completions
            .lock()
            .unwrap()
            .insert(session.clone(), completion.clone())
        {
            old.invalidate();
        }
        self.bind_claude_input(
            session,
            completion.clone(),
            Arc::new(ClaudeRawPtyInput {
                input,
                terminal: terminal.clone(),
                completion: completion.clone(),
            }),
        )?;
        Ok((terminal, completion))
    }

    pub(crate) fn bus_delivery_waiting_on_question(&self, id: &SessionId) -> bool {
        let waiting = self
            .hook_decisions
            .get()
            .is_some_and(|broker| broker.has_pending_for_session(id));
        if let Some(terminal) = self.terminal_screen(id) {
            terminal.set_waiting_on_question(waiting);
        }
        waiting
    }

    /// Active waiting-delivery / draft-restore notice surfaced for a bound headed runtime.
    pub fn waiting_delivery_notice(&self, id: &SessionId) -> Option<String> {
        self.terminal.waiting_delivery_notice(id)
    }

    /// Active `'delivery stuck'` reason surfaced for a bound headed runtime when an unreadable
    /// composer blocked delivery past its alert threshold.
    pub fn delivery_stuck_reason(&self, id: &SessionId) -> Option<String> {
        self.terminal_screen(id)
            .and_then(|screen| screen.delivery_stuck_reason())
    }

    /// Whether `id` is backed by the headed OpenCode native-plugin bridge.
    pub fn has_opencode_plugin(&self, id: &SessionId) -> bool {
        self.opencode_plugins.lock().unwrap().contains_key(id)
    }

    pub(crate) fn with_current_plugin_model<T>(
        &self,
        session: &SessionId,
        reporting: &nexus_agent::adapter::NativeModelReporting,
        callback: impl FnOnce(&str) -> T,
    ) -> Option<T> {
        let bridges = self.opencode_plugins.lock().unwrap();
        bridges
            .get(session)?
            .with_current_model_binding(reporting, callback)
    }

    pub(crate) fn plugin_model_profile(&self) -> nexus_agent::adapter::NativeModelReportingProfile {
        nexus_agent::adapter::opencode::native::model_profile()
    }

    pub(crate) fn reattach_opencode_plugin_model(
        &self,
        session: &SessionId,
        reporting: nexus_agent::adapter::NativeModelReporting,
    ) -> Option<String> {
        let bridges = self.opencode_plugins.lock().unwrap();
        bridges.get(session)?.reattach_model_reporting(reporting)
    }

    /// Read-only probe of canonical `mux-host` ownership for `session`.
    ///
    /// Never modifies or deletes any manifest.
    pub(crate) async fn probe_mux_owner(&self, session: &SessionId) -> nexus_mux::MuxOwnerProbe {
        let nexus_home = default_nexus_state_dir();
        nexus_mux::probe_canonical_owner(&nexus_home, &session.0, Duration::from_secs(2)).await
    }

    /// Remove a provably dead stale manifest for `session`.
    pub(crate) fn remove_stale_mux_manifest(&self, session: &SessionId) {
        let nexus_home = default_nexus_state_dir();
        if let Err(err) = nexus_mux::remove_manifest(&nexus_home, &session.0) {
            tracing::warn!(
                target: "nexus::revive",
                session = %session,
                error = %err,
                "failed to remove stale mux manifest"
            );
        }
    }

    /// Safely stop a verified stale `v2` `mux-host` viewer whose upstream `codex app-server`
    /// is confirmed dead, and verify `probe_mux_owner` reaches `NoOwner` before returning `Ok(())`.
    /// Never stops `v1` legacy hosts or `std::process::id()`, and enforces one total budget across
    /// upstream revalidation, viewer RPC kill, kernel-attested scope stop, and PID signaling.
    pub(crate) async fn stop_verified_stale_mux_owner(
        &self,
        session: &SessionId,
        expected: &nexus_mux::MuxManifest,
        upstream_sock: &Path,
        expected_witness: &nexus_harness_codex::AppServerDeathWitness,
    ) -> Result<(), String> {
        const STALE_MUX_TEARDOWN_BUDGET: Duration = Duration::from_secs(4);
        let proof = StaleCodexUpstreamProof::DeadWitness(expected_witness.clone());
        self.stop_verified_stale_mux_owner_inner(
            session,
            expected,
            upstream_sock,
            &proof,
            STALE_MUX_TEARDOWN_BUDGET,
        )
        .await
    }

    pub(crate) async fn stop_verified_stale_mux_owner_with_proof(
        &self,
        session: &SessionId,
        expected: &nexus_mux::MuxManifest,
        upstream_sock: &Path,
        proof: &StaleCodexUpstreamProof,
    ) -> Result<(), String> {
        const STALE_MUX_TEARDOWN_BUDGET: Duration = Duration::from_secs(4);
        self.stop_verified_stale_mux_owner_inner(
            session,
            expected,
            upstream_sock,
            proof,
            STALE_MUX_TEARDOWN_BUDGET,
        )
        .await
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn stop_verified_stale_mux_owner_with_budget(
        &self,
        session: &SessionId,
        expected: &nexus_mux::MuxManifest,
        upstream_sock: &Path,
        expected_witness: &nexus_harness_codex::AppServerDeathWitness,
        budget: Duration,
    ) -> Result<(), String> {
        let proof = StaleCodexUpstreamProof::DeadWitness(expected_witness.clone());
        self.stop_verified_stale_mux_owner_inner(
            session,
            expected,
            upstream_sock,
            &proof,
            budget,
        )
        .await
    }

    async fn revalidate_upstream_death_witness(
        session: &SessionId,
        upstream_sock: &Path,
        proof: &StaleCodexUpstreamProof,
        deadline: tokio::time::Instant,
        budget: Duration,
        stage: &str,
    ) -> Result<(), String> {
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "stale v2 mux-host viewer teardown for session {} timed out after {:?} ({stage})",
                session, budget
            ));
        }
        let (upstream_state, peer_pid) = tokio::time::timeout_at(
            deadline,
            nexus_harness_codex::CodexAppServer::probe_socket_state_with_peer_pid(upstream_sock),
        )
        .await
        .map_err(|_| {
            format!(
                "upstream codex socket probe timed out ({stage}) for session {}",
                session
            )
        })?;
        match proof {
            StaleCodexUpstreamProof::DeadWitness(expected_witness) => match upstream_state {
                nexus_harness_codex::SocketProbeState::AbsentOrRefused => {
                    Self::assert_upstream_witness_matches(session, upstream_sock, proof, stage)
                }
                nexus_harness_codex::SocketProbeState::Live => {
                    if nexus_harness_codex::is_shared_app_server_socket(upstream_sock)
                        && peer_pid.is_some_and(|p| p != expected_witness.pid)
                        && nexus_harness_codex::CodexAppServer::is_death_witness_still_dead(
                            expected_witness,
                        )
                    {
                        Ok(())
                    } else {
                        Err(format!(
                            "upstream codex app-server socket {} recovered ({stage}) for session {}",
                            upstream_sock.display(),
                            session
                        ))
                    }
                }
                nexus_harness_codex::SocketProbeState::Uncertain(reason) => Err(format!(
                    "upstream codex app-server socket {} became uncertain ({reason}) ({stage}) for session {}",
                    upstream_sock.display(),
                    session
                )),
            },
            StaleCodexUpstreamProof::ReplacedSharedServer { dead_recorded_pid } => {
                if !nexus_harness_codex::is_shared_app_server_socket(upstream_sock) {
                    return Err(format!(
                        "refusing shared-server replacement teardown on non-shared socket {} ({stage}) for session {}",
                        upstream_sock.display(),
                        session
                    ));
                }
                Self::assert_upstream_witness_matches(session, upstream_sock, proof, stage)?;
                match upstream_state {
                    nexus_harness_codex::SocketProbeState::Live
                        if peer_pid.is_some_and(|p| p != *dead_recorded_pid) =>
                    {
                        Ok(())
                    }
                    nexus_harness_codex::SocketProbeState::AbsentOrRefused => Ok(()),
                    nexus_harness_codex::SocketProbeState::Live => Err(format!(
                        "recorded shared codex app-server pid {} is still serving {} ({stage}) for session {}",
                        dead_recorded_pid,
                        upstream_sock.display(),
                        session
                    )),
                    nexus_harness_codex::SocketProbeState::Uncertain(reason) => Err(format!(
                        "upstream shared codex socket {} became uncertain ({reason}) ({stage}) for session {}",
                        upstream_sock.display(),
                        session
                    )),
                }
            }
        }
    }

    fn assert_upstream_witness_matches(
        session: &SessionId,
        upstream_sock: &Path,
        proof: &StaleCodexUpstreamProof,
        stage: &str,
    ) -> Result<(), String> {
        match proof {
            StaleCodexUpstreamProof::DeadWitness(expected_witness) => {
                match nexus_harness_codex::CodexAppServer::recorded_process_status(upstream_sock) {
                    nexus_harness_codex::RecordedProcessStatus::ProvenDead(witness)
                        if witness == *expected_witness =>
                    {
                        Ok(())
                    }
                    nexus_harness_codex::RecordedProcessStatus::Alive(ids)
                        if nexus_harness_codex::is_shared_app_server_socket(upstream_sock)
                            && ids.os_pid != expected_witness.pid
                            && nexus_harness_codex::CodexAppServer::is_death_witness_still_dead(
                                expected_witness,
                            ) =>
                    {
                        Ok(())
                    }
                    nexus_harness_codex::RecordedProcessStatus::ProvenDead(_) => Err(format!(
                        "upstream app-server.pid death witness changed ({stage}) for session {}",
                        session
                    )),
                    nexus_harness_codex::RecordedProcessStatus::Alive(ids) => Err(format!(
                        "upstream codex app-server process (pid={}, pgid={}) recovered ({stage}) for session {}",
                        ids.os_pid, ids.os_pgid, session
                    )),
                    nexus_harness_codex::RecordedProcessStatus::Unknown(reason) => Err(format!(
                        "upstream app-server.pid became unknown ({reason}) ({stage}) for session {}",
                        session
                    )),
                }
            }
            StaleCodexUpstreamProof::ReplacedSharedServer { dead_recorded_pid } => {
                if !matches!(
                    nexus_common::process_ids::probe_process_identity(*dead_recorded_pid),
                    nexus_common::process_ids::ProcessIdentityProbe::NotFound
                ) {
                    return Err(format!(
                        "recorded previous shared codex app-server pid {} is not proven dead ({stage}) for session {}",
                        dead_recorded_pid, session
                    ));
                }
                Ok(())
            }
        }
    }

    async fn stop_verified_stale_mux_owner_inner(
        &self,
        session: &SessionId,
        expected: &nexus_mux::MuxManifest,
        upstream_sock: &Path,
        expected_witness: &StaleCodexUpstreamProof,
        budget: Duration,
    ) -> Result<(), String> {
        if expected.protocol_version != nexus_mux::PROTOCOL_VERSION {
            return Err(format!(
                "refusing to stop non-v2 mux viewer for session {} (protocol_version={})",
                session, expected.protocol_version
            ));
        }
        if expected.pid == std::process::id() {
            return Err(format!(
                "refusing to stop mux viewer for session {} whose pid {} matches current daemon",
                session, expected.pid
            ));
        }

        let deadline = tokio::time::Instant::now() + budget;
        let remaining_or_err = || {
            deadline
                .checked_duration_since(tokio::time::Instant::now())
                .filter(|rem| !rem.is_zero())
                .ok_or_else(|| {
                    format!(
                        "stale v2 mux-host viewer teardown for session {} timed out after {:?}",
                        session, budget
                    )
                })
        };

        let _ = remaining_or_err()?;
        let current_probe = tokio::time::timeout_at(deadline, self.probe_mux_owner(session))
            .await
            .map_err(|_| {
                format!(
                    "stale v2 mux-host viewer probe for session {} timed out within {:?}",
                    session, budget
                )
            })?;
        let current = match current_probe {
            nexus_mux::MuxOwnerProbe::LiveVerified { manifest, .. } => manifest,
            nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                if stale_manifest {
                    self.remove_stale_mux_manifest(session);
                }
                return Ok(());
            }
            nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                socket_path,
                manifest,
                reason,
                ..
            } => {
                let scope_detail = manifest.scope_unit.as_deref().unwrap_or("<none>");
                return Err(format!(
                    "cannot stop stale v2 mux viewer for session {}: live owner is unresponsive (pid={}, scope_unit={}, socket_path={}): {reason}",
                    session, manifest.pid, scope_detail, socket_path
                ));
            }
            nexus_mux::MuxOwnerProbe::LiveUnverified { reason, .. } => {
                return Err(format!(
                    "cannot stop stale v2 mux viewer for session {}: ownership unverified ({reason})",
                    session
                ));
            }
        };
        if current.protocol_version != nexus_mux::PROTOCOL_VERSION
            || current.pid != expected.pid
            || current.token != expected.token
        {
            return Err(format!(
                "mux viewer ownership changed for session {} before stale v2 teardown (expected pid={}, found pid={}, protocol={})",
                session, expected.pid, current.pid, current.protocol_version
            ));
        }
        #[cfg(unix)]
        let expected_viewer_ident = process_identity_for_pid(current.pid).filter(|i| i.is_live);

        // Revalidate upstream death right at the destructive boundary before touching the viewer.
        Self::revalidate_upstream_death_witness(
            session,
            upstream_sock,
            expected_witness,
            deadline,
            budget,
            "before stale v2 viewer teardown",
        )
        .await?;

        if let Ok(rem) = remaining_or_err() {
            if let Ok(Ok((client, _hello, _snapshot, mut events))) = tokio::time::timeout(
                rem,
                nexus_mux::MuxClient::connect(
                    &current.socket_path,
                    &current.token,
                    nexus_mux::ClientRole::Daemon,
                ),
            )
            .await
            {
                // Revalidate after MuxClient::connect / Hello / snapshot handshake so an upstream
                // recovery or PID-file replacement during connect vetoes ClientFrame::Kill.
                Self::revalidate_upstream_death_witness(
                    session,
                    upstream_sock,
                    expected_witness,
                    deadline,
                    budget,
                    "after mux handshake before kill",
                )
                .await?;
                Self::assert_upstream_witness_matches(
                    session,
                    upstream_sock,
                    expected_witness,
                    "immediately before mux kill",
                )?;
                if let Ok(Ok(())) = tokio::time::timeout_at(deadline, client.kill()).await {
                    let wait_cap = deadline.min(tokio::time::Instant::now() + Duration::from_millis(600));
                    while tokio::time::Instant::now() < wait_cap {
                        match tokio::time::timeout_at(wait_cap, events.recv()).await {
                            Ok(Some(nexus_mux::MuxStreamEvent::Exit { .. })) | Ok(None) => break,
                            Ok(Some(_)) => continue,
                            Err(_) => break,
                        }
                    }
                }
            }
        }

        let wait_until_no_owner = |cap: Duration| async move {
            let sub_deadline = deadline.min(tokio::time::Instant::now() + cap);
            while tokio::time::Instant::now() < sub_deadline {
                match tokio::time::timeout_at(sub_deadline, self.probe_mux_owner(session)).await {
                    Ok(nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest }) => {
                        if stale_manifest {
                            self.remove_stale_mux_manifest(session);
                        }
                        return true;
                    }
                    Ok(_) => {
                        let sleep_until =
                            sub_deadline.min(tokio::time::Instant::now() + Duration::from_millis(25));
                        tokio::time::sleep_until(sleep_until).await;
                    }
                    Err(_) => break,
                }
            }
            false
        };

        if tokio::time::Instant::now() < deadline
            && wait_until_no_owner(Duration::from_millis(800)).await
        {
            return Ok(());
        }

        #[cfg(target_os = "linux")]
        if let Some(unit) = current.scope_unit.as_deref() {
            if remaining_or_err().is_ok() {
                let attested =
                    nexus_harness_codex::app_server::supervisor::linux_scope_unit_for_pid(
                        current.pid,
                        "nexus-mux-",
                    );
                if attested.as_deref() == Some(unit) {
                    Self::revalidate_upstream_death_witness(
                        session,
                        upstream_sock,
                        expected_witness,
                        deadline,
                        budget,
                        "before scope stop",
                    )
                    .await?;
                    let rem = remaining_or_err()?;
                    let _ = nexus_harness_codex::app_server::supervisor::stop_scope_unit_bounded_async(
                        unit,
                        rem.min(Duration::from_millis(1200)),
                    )
                    .await;
                    if tokio::time::Instant::now() < deadline
                        && wait_until_no_owner(Duration::from_secs(1)).await
                    {
                        return Ok(());
                    }
                }
            }
        }

        #[cfg(unix)]
        if tokio::time::Instant::now() < deadline
            && current.pid > 0
            && current.pid != std::process::id()
        {
            if let Some(ident) = expected_viewer_ident
                .filter(|expected_id| process_identity_for_pid(current.pid) == Some(*expected_id))
            {
                Self::revalidate_upstream_death_witness(
                    session,
                    upstream_sock,
                    expected_witness,
                    deadline,
                    budget,
                    "before SIGTERM",
                )
                .await?;
                Self::assert_upstream_witness_matches(
                    session,
                    upstream_sock,
                    expected_witness,
                    "immediately before SIGTERM",
                )?;
                if process_identity_for_pid(current.pid) == Some(ident) {
                    if let Ok(pid) = libc::pid_t::try_from(ident.ids.os_pid) {
                        // SAFETY: `pid > 0` and `pid != std::process::id()`, verified live via procfs
                        // and upstream death witness re-verified immediately before signaling.
                        unsafe {
                            libc::kill(pid, libc::SIGTERM);
                        }
                    }
                }
                if tokio::time::Instant::now() < deadline
                    && !wait_until_no_owner(Duration::from_millis(800)).await
                {
                    Self::revalidate_upstream_death_witness(
                        session,
                        upstream_sock,
                        expected_witness,
                        deadline,
                        budget,
                        "before SIGKILL",
                    )
                    .await?;
                    Self::assert_upstream_witness_matches(
                        session,
                        upstream_sock,
                        expected_witness,
                        "immediately before SIGKILL",
                    )?;
                    if process_identity_for_pid(current.pid) == Some(ident) {
                        if let Ok(pid) = libc::pid_t::try_from(ident.ids.os_pid) {
                            // SAFETY: `pid > 0` and `pid != std::process::id()`, exact identity and
                            // upstream death witness re-verified immediately before signaling.
                            unsafe {
                                libc::kill(pid, libc::SIGKILL);
                            }
                        }
                        if tokio::time::Instant::now() < deadline {
                            let _ = wait_until_no_owner(Duration::from_millis(500)).await;
                        }
                    }
                }
            }
        }

        #[cfg(windows)]
        if tokio::time::Instant::now() < deadline
            && current.pid != 0
            && current.pid != 4
            && current.pid != std::process::id()
        {
            Self::revalidate_upstream_death_witness(
                session,
                upstream_sock,
                expected_witness,
                deadline,
                budget,
                "before TerminateProcess",
            )
            .await?;
            Self::assert_upstream_witness_matches(
                session,
                upstream_sock,
                expected_witness,
                "immediately before TerminateProcess",
            )?;
            // SAFETY: `current.pid` excludes system PIDs (0, 4) and this process, and the
            // upstream death witness was re-verified immediately before terminating.
            unsafe {
                let handle = windows_sys::Win32::System::Threading::OpenProcess(
                    windows_sys::Win32::System::Threading::PROCESS_TERMINATE,
                    0,
                    current.pid,
                );
                if !handle.is_null() {
                    let _ = windows_sys::Win32::System::Threading::TerminateProcess(handle, 1);
                    let _ = windows_sys::Win32::Foundation::CloseHandle(handle);
                }
            }
            if tokio::time::Instant::now() < deadline {
                let _ = wait_until_no_owner(Duration::from_millis(800)).await;
            }
        }

        let _ = remaining_or_err()?;
        let final_probe = tokio::time::timeout_at(deadline, self.probe_mux_owner(session))
            .await
            .map_err(|_| {
                format!(
                    "final mux-owner verification for session {} timed out within {:?}",
                    session, budget
                )
            })?;
        match final_probe {
            nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                if stale_manifest {
                    self.remove_stale_mux_manifest(session);
                }
                Ok(())
            }
            nexus_mux::MuxOwnerProbe::LiveVerified { manifest, .. } => Err(format!(
                "stale v2 mux-host viewer for session {} (pid={}) did not release socket {}",
                session, manifest.pid, manifest.socket_path
            )),
            nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                socket_path,
                manifest,
                reason,
                ..
            } => {
                let scope_detail = manifest.scope_unit.as_deref().unwrap_or("<none>");
                Err(format!(
                    "stale v2 mux-host viewer for session {} left unresponsive live socket {} (pid={}, scope_unit={}): {}",
                    session, socket_path, manifest.pid, scope_detail, reason
                ))
            }
            nexus_mux::MuxOwnerProbe::LiveUnverified {
                socket_path,
                reason,
                ..
            } => Err(format!(
                "stale v2 mux-host viewer for session {} left unverified socket {}: {}",
                session, socket_path, reason
            )),
        }
    }

    /// Verify whether a live `nexus mux-host` process already owns `session` so boot
    /// adoption can re-attach with zero SIGHUP and identical agent PID.
    pub(crate) async fn verify_mux_session_alive(
        &self,
        session: &SessionId,
    ) -> Result<bool, String> {
        match self.probe_mux_owner(session).await {
            nexus_mux::MuxOwnerProbe::LiveVerified { .. } => Ok(true),
            nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                socket_path,
                manifest,
                reason,
                ..
            } => {
                let scope_detail = manifest.scope_unit.as_deref().unwrap_or("<none>");
                Err(format!(
                    "mux owner is alive but unresponsive (pid={}, scope_unit={}, socket_path={}): {}",
                    manifest.pid, scope_detail, socket_path, reason
                ))
            }
            nexus_mux::MuxOwnerProbe::LiveUnverified {
                manifest: Some(m), ..
            } if m.session_id != session.0 => Err(format!(
                "mux manifest owned by {}, expected {}",
                m.session_id, session.0
            )),
            nexus_mux::MuxOwnerProbe::LiveUnverified { reason, .. } => Err(reason),
            nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                if stale_manifest {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        "existing mux-host is dead during adoption check; removing stale manifest for resume"
                    );
                    self.remove_stale_mux_manifest(session);
                }
                Ok(false)
            }
        }
    }

    pub(crate) async fn prepare_adopted_mux(
        &self,
        session: &SessionId,
        runtime: HeadedRuntimeKind,
        harness_kind: Option<&str>,
    ) -> Result<UnpublishedAdoptedMux, PtyError> {
        let nexus_home = default_nexus_state_dir();
        let harness = MuxHarness::adopt(&nexus_home, &session.0)
            .await
            .map(Arc::new)
            .map_err(PtyError::Spawn)?;
        let (claude_launch_cwd, claude_account_ref, claude_account_env) =
            if runtime == HeadedRuntimeKind::ClaudeNative {
                if let Some(store) = &self.runtime_store {
                    let cwd = ClaudeRuntimeStateRepo::new(store)
                        .find_by_runtime_id(session)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|row| row.launch_cwd);
                    let agent_id = nexus_store::repos::AgentRuntimes::new(store)
                        .find_by_runtime_id(&session.0)
                        .await
                        .ok()
                        .flatten()
                        .map(|r| r.agent_id);
                    let (acc_ref, acc_env) = if let Some(aid) = agent_id {
                        match nexus_store::repos::AccountBindings::new(store)
                            .get_one(&aid, "claude")
                            .await
                            .ok()
                            .flatten()
                        {
                            Some(row) => {
                                let env = nexus_store::repos::validate_account_env_rules(
                                    row.profile_mode,
                                    &row.env_overrides,
                                    &row.env_unset,
                                    &nexus_home,
                                )
                                .map(|(clean, _)| clean.into_iter().collect::<Vec<_>>())
                                .unwrap_or_default();
                                (Some(row.account_id), env)
                            }
                            None => (None, Vec::new()),
                        }
                    } else {
                        (None, Vec::new())
                    };
                    (cwd, acc_ref, acc_env)
                } else {
                    (None, None, Vec::new())
                }
            } else {
                (None, None, Vec::new())
            };
        Ok(UnpublishedAdoptedMux {
            session: session.clone(),
            runtime,
            harness_kind: harness_kind.map(str::to_string),
            harness,
            claude_launch_cwd,
            claude_account_ref,
            claude_account_env,
        })
    }

    pub(crate) fn publish_adopted_mux(&self, u: UnpublishedAdoptedMux) -> Result<(), PtyError> {
        let (
            session,
            runtime,
            harness,
            claude_launch_cwd,
            claude_account_ref,
            claude_account_env,
        ) = (
            &u.session,
            u.runtime,
            u.harness,
            u.claude_launch_cwd,
            u.claude_account_ref,
            u.claude_account_env,
        );
        let claude_completion = (runtime == HeadedRuntimeKind::ClaudeNative).then(|| {
            let paths = ClaudeNativeBridgePaths::new(&default_nexus_state_dir(), session);
            let owner = Arc::new(ClaudeTurnCompletion::for_adoption(Some(
                paths.hook_log_path,
            )));
            let mut env = Vec::new();
            append_claude_config_env(&mut env, runtime);
            for (k, v) in &claude_account_env {
                env.retain(|(existing, _)| existing != k);
                env.push((k.clone(), v.clone()));
            }
            self.attach_catalog_cache_to_completion(&owner, claude_account_ref.as_deref(), &env);
            owner.set_probe_context(
                nexus_harness_claude::native::model_catalog::ClaudeProbeContext {
                    cwd: claude_launch_cwd,
                    env,
                },
            );
            if let Some(old) = self
                .claude_completions
                .lock()
                .unwrap()
                .insert(session.clone(), owner.clone())
            {
                old.invalidate();
            }
            owner
        });
        let antigravity_completion = (runtime == HeadedRuntimeKind::AntigravityNative).then(|| {
            let paths = AntigravityNativeBridgePaths::new(&antigravity_nexus_state_dir(), session);
            let owner = Arc::new(AntigravityTurnCompletion::for_adoption(Some(
                paths.hook_log_path,
            )));
            if let Some(old) = self
                .antigravity_completions
                .lock()
                .unwrap()
                .insert(session.clone(), owner.clone())
            {
                old.invalidate();
            }
            owner
        });
        let terminal = self.bind_pty_backend_for_witness(
            session,
            Arc::new(MuxPtyBackend {
                harness: harness.clone(),
            }) as Arc<dyn PtyBackend>,
            repaint_witness_for(runtime),
        )?;
        self.set_setup_screen_kind(
            session,
            setup_screen_kind_for_headed(runtime, u.harness_kind.as_deref()),
        );
        let input_backend = harness as Arc<dyn HarnessInput>;
        if let Some(owner) = claude_completion {
            self.bind_claude_input(
                session,
                owner.clone(),
                Arc::new(ClaudeRawPtyInput {
                    input: input_backend,
                    terminal,
                    completion: owner,
                }),
            )?;
        } else if let Some(owner) = antigravity_completion {
            self.bind_antigravity_input(
                session,
                owner.clone(),
                Arc::new(AntigravityRawPtyInput {
                    input: input_backend,
                    terminal,
                    completion: owner,
                }),
            )?;
        } else {
            self.transport.bind(session.clone(), input_backend);
        }
        Ok(())
    }

    pub async fn adopt_pty_backend(
        &self,
        session: &SessionId,
        _cwd: &str,
        runtime: HeadedRuntimeKind,
    ) -> Result<(), PtyError> {
        if self.pty_backends.lock().unwrap().contains_key(session) {
            return Ok(());
        }
        let u = self.prepare_adopted_mux(session, runtime, None).await?;
        self.publish_adopted_mux(u)
    }

    /// Kill whichever backend is bound to `id` (raw PTY, tmux, codex app-server, or OpenCode plugin)
    /// AND drop it
    /// from tracking. Best-effort; returns whether a backend was found and killed without error.
    /// This is the harness-side of `admin.delete` / `admin.remove --kill`: it runs `tmux
    /// kill-session` so the claude/codex process actually terminates (a removed agent must not
    /// keep running headless). Shared Codex sessions schedule native settlement before viewer
    /// cleanup and return dispatch acknowledgement only; the shared server remains alive.
    pub fn kill(&self, id: &SessionId) -> bool {
        if self.codex_bridge.is_shared_session(id) {
            let viewer = self.capture_codex_viewer(id);
            return self
                .codex_bridge
                .kill_shared_with_completion(id, move || viewer.finish());
        }
        self.subagents.clear_runtime(&id.0);
        if let Some(bridge) = self.native_gateways.lock().unwrap().remove(id) {
            bridge.revoke_model();
        }
        if let Some(owner) = self.claude_completions.lock().unwrap().remove(id) {
            owner.invalidate();
        }
        if let Some(route) = self.detach_claude_proxy_route(id) {
            route.retire_in_background();
        }
        if let Some(route) = self.detach_codex_proxy_route(id) {
            route.retire_in_background();
        }
        if let Some(route) = self.detach_agy_proxy_route(id) {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = route.retire().await;
                });
            }
        }
        if let Some(route) = self.detach_opencode_proxy_route(id) {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = route.retire().await;
                });
            }
        }
        if let Some(route) = self.detach_hermes_proxy_route(id) {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = route.retire().await;
                });
            }
        }
        if let Some(route) = self.detach_pi_proxy_route(id) {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = route.retire().await;
                });
            }
        }
        self.clear_session_proxy_slot(id);
        if let Some(owner) = self.antigravity_completions.lock().unwrap().remove(id) {
            owner.invalidate();
        }
        let mut killed = false;
        self.transport.unbind(id);
        self.terminal.unbind(id);
        self.terminal_screens.lock().unwrap().remove(id);
        self.setup_screen_kinds.lock().unwrap().remove(id);
        self.ctrl_c_guard.remove(id);
        if let Some(backend) = self.pty_backends.lock().unwrap().remove(id) {
            killed |= backend.kill();
        }
        if let Some(bridge) = self.opencode_plugins.lock().unwrap().remove(id) {
            bridge.shutdown();
            killed = true;
        }
        killed | self.codex_bridge.kill(id)
    }

    /// Await the selected native teardown result. Shared Codex keeps its viewer/observer on
    /// uncertainty and retires the captured viewer only after native terminal/idle proof.
    pub async fn kill_and_wait(&self, id: &SessionId) -> bool {
        if self.codex_bridge.is_shared_session(id) {
            let viewer = self.capture_codex_viewer(id);
            return self
                .codex_bridge
                .kill_shared_and_wait_with_completion(id, move || viewer.finish())
                .await;
        }
        self.subagents.clear_runtime(&id.0);
        if let Some(bridge) = self.native_gateways.lock().unwrap().remove(id) {
            bridge.revoke_model();
        }
        if let Some(owner) = self.claude_completions.lock().unwrap().remove(id) {
            owner.invalidate();
        }
        if let Some(route) = self.detach_claude_proxy_route(id) {
            let _ = route.retire().await;
        }
        if let Some(route) = self.detach_codex_proxy_route(id) {
            let _ = route.retire().await;
        }
        if let Some(route) = self.detach_agy_proxy_route(id) {
            let _ = route.retire().await;
        }
        if let Some(route) = self.detach_opencode_proxy_route(id) {
            let _ = route.retire().await;
        }
        if let Some(route) = self.detach_hermes_proxy_route(id) {
            let _ = route.retire().await;
        }
        if let Some(route) = self.detach_pi_proxy_route(id) {
            let _ = route.retire().await;
        }
        self.clear_session_proxy_slot(id);
        if let Some(owner) = self.antigravity_completions.lock().unwrap().remove(id) {
            owner.invalidate();
        }
        let mut killed = false;
        self.transport.unbind(id);
        self.terminal.unbind(id);
        self.terminal_screens.lock().unwrap().remove(id);
        self.setup_screen_kinds.lock().unwrap().remove(id);
        self.ctrl_c_guard.remove(id);
        let backend = self.pty_backends.lock().unwrap().remove(id);
        if let Some(backend) = backend {
            killed |= backend.kill_and_wait().await;
        }
        if let Some(bridge) = self.opencode_plugins.lock().unwrap().remove(id) {
            bridge.shutdown();
            killed = true;
        }
        killed | self.codex_bridge.kill_and_wait(id).await
    }

    /// Acquire exclusive input/dispatch ownership for a live headed Antigravity runtime and
    /// positively verify `VerifiedIdle`, healthy input, empty main composer, no saved draft, and
    /// no recent human typing.
    pub(crate) fn try_acquire_headed_agy_teardown_guard(
        &self,
        id: &SessionId,
    ) -> Result<HeadedAgyTeardownGuard, String> {
        use nexus_contracts::AgentTurnExecutionPort as _;

        let Some(binding) = self.transport.current_binding(id) else {
            return Err(format!("live headed runtime {} is not bound", id.0));
        };
        if !binding.is_alive() {
            return Err(format!("headed runtime {} is no longer alive", id.0));
        }
        let Some(completion) = self.antigravity_completions.lock().unwrap().get(id).cloned() else {
            return Err(
                "native Antigravity turn observer is unavailable; refusing mode switch".into(),
            );
        };
        let Some(lane_guard) = completion.try_lock_operator_input() else {
            return Err(
                "an active turn or operator prompt holds the input lane; wait until the agent is idle"
                    .into(),
            );
        };
        // Re-validate exact binding identity, liveness, active turns, positive VerifiedIdle
        // observation, input health, and empty composer while holding the exclusive input lane.
        let still_current = self
            .transport
            .current_binding(id)
            .is_some_and(|cur| Arc::ptr_eq(&cur, &binding));
        if !still_current || !binding.is_alive() || !completion.is_current() {
            return Err("headed runtime binding changed before teardown admission".into());
        }
        if self.transport.active_turn_sessions().contains(id) {
            return Err(
                "an active turn or operator prompt is in flight; wait until the agent is idle"
                    .into(),
            );
        }
        match completion.observe_turn().state {
            nexus_contracts::TurnState::VerifiedIdle => {}
            nexus_contracts::TurnState::Unknown if completion.bus_idle() => {}
            nexus_contracts::TurnState::NativeOpen => {
                return Err(
                    "an active native turn is in flight; wait until the agent is idle".into(),
                );
            }
            nexus_contracts::TurnState::Unknown => {
                return Err(
                    "native turn state is unknown; refusing mode switch without verified idle evidence"
                        .into(),
                );
            }
            nexus_contracts::TurnState::Unavailable => {
                return Err("native turn state is unavailable; refusing mode switch".into());
            }
        }
        if binding.check_input_health() != nexus_pty::InputHealth::Healthy {
            return Err(
                "headed terminal input health is degraded or unresponsive; refusing mode switch"
                    .into(),
            );
        }
        let Some(screen) = self.terminal_screens.lock().unwrap().get(id).cloned() else {
            return Err("headed terminal screen model is unavailable; refusing mode switch".into());
        };
        HeadedAgyTeardownGuard::verify_screen_idle_and_empty(&screen)?;
        let snap = screen.human_input_snapshot();
        Ok(HeadedAgyTeardownGuard {
            _lane_guard: lane_guard,
            completion,
            screen,
            captured_human_seq: snap.seq,
            captured_mux_viewer_seq: snap.mux_viewer_seq,
        })
    }

    /// Acquire exclusive input/dispatch ownership for a live headed Claude PTY runtime and
    /// positively verify `VerifiedIdle`, healthy input, empty main composer, no saved draft, and
    /// no recent human typing.
    pub(crate) fn try_acquire_headed_claude_teardown_guard(
        &self,
        id: &SessionId,
    ) -> Result<HeadedClaudeTeardownGuard, String> {
        use nexus_contracts::AgentTurnExecutionPort as _;

        let Some(binding) = self.transport.current_binding(id) else {
            return Err(format!("live headed Claude runtime {} is not bound", id.0));
        };
        if !binding.is_alive() {
            return Err(format!("headed Claude runtime {} is no longer alive", id.0));
        }
        let Some(completion) = self.claude_completions.lock().unwrap().get(id).cloned() else {
            return Err(
                "native Claude turn observer is unavailable; refusing mode switch".into(),
            );
        };
        let Some(lane_guard) = completion.try_lock_operator_input() else {
            return Err(
                "an active turn or operator prompt holds the input lane; wait until the agent is idle"
                    .into(),
            );
        };
        let still_current = self
            .transport
            .current_binding(id)
            .is_some_and(|cur| Arc::ptr_eq(&cur, &binding));
        if !still_current || !binding.is_alive() || !completion.is_current() {
            return Err("headed Claude runtime binding changed before teardown admission".into());
        }
        if self.transport.active_turn_sessions().contains(id) {
            return Err(
                "an active turn or operator prompt is in flight; wait until the agent is idle"
                    .into(),
            );
        }
        match completion.observe_turn().state {
            nexus_contracts::TurnState::VerifiedIdle => {}
            nexus_contracts::TurnState::Unknown if completion.bus_idle() => {}
            nexus_contracts::TurnState::NativeOpen => {
                return Err(
                    "an active native turn is in flight; wait until the agent is idle".into(),
                );
            }
            nexus_contracts::TurnState::Unknown => {
                return Err(
                    "native Claude turn state is unknown; refusing mode switch without verified idle evidence"
                        .into(),
                );
            }
            nexus_contracts::TurnState::Unavailable => {
                return Err(
                    "native Claude turn state is unavailable; refusing mode switch".into(),
                );
            }
        }
        if binding.check_input_health() != nexus_pty::InputHealth::Healthy {
            return Err(
                "headed terminal input health is degraded or unresponsive; refusing mode switch"
                    .into(),
            );
        }
        let Some(screen) = self.terminal_screens.lock().unwrap().get(id).cloned() else {
            return Err("headed terminal screen model is unavailable; refusing mode switch".into());
        };
        HeadedClaudeTeardownGuard::verify_screen_idle_and_empty(&screen)?;
        let snap = screen.human_input_snapshot();
        Ok(HeadedClaudeTeardownGuard {
            _lane_guard: lane_guard,
            completion,
            screen,
            captured_human_seq: snap.seq,
            captured_mux_viewer_seq: snap.mux_viewer_seq,
        })
    }

    /// Acquire mode-switch teardown admission for a live headed Codex app-server runtime.
    pub(crate) fn try_acquire_headed_codex_teardown_guard(
        &self,
        id: &SessionId,
    ) -> Result<nexus_harness_codex::app_server::transport::CodexIdleTeardownGuard, String> {
        self.codex_transport().try_acquire_idle_teardown_guard(id)
    }

    /// Return the live headed OpenCode plugin bridge handle for `id`, if bound.
    pub(crate) fn opencode_plugin_bridge(
        &self,
        id: &SessionId,
    ) -> Option<Arc<OpenCodePluginBridge>> {
        self.opencode_plugins.lock().unwrap().get(id).cloned()
    }

    /// Acquire mode-switch teardown admission for a live headed OpenCode plugin runtime.
    pub(crate) fn try_acquire_headed_opencode_teardown_guard(
        &self,
        id: &SessionId,
    ) -> Result<crate::daemon::opencode_plugin_bridge::OpenCodeIdleTeardownGuard, String> {
        let Some(bridge) = self.opencode_plugins.lock().unwrap().get(id).cloned() else {
            return Err(format!("live headed OpenCode runtime {} is not bound", id.0));
        };
        bridge.try_acquire_idle_teardown_guard()
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn terminal_screen_for_test(&self, id: &SessionId) -> Option<Arc<ScreenModelBackend>> {
        self.terminal_screens.lock().unwrap().get(id).cloned()
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn attach_headed_screen_for_test(
        &self,
        id: SessionId,
        screen: Arc<ScreenModelBackend>,
        kind: SetupScreenKind,
    ) {
        self.terminal_screens
            .lock()
            .unwrap()
            .insert(id.clone(), screen);
        self.setup_screen_kinds.lock().unwrap().insert(id, kind);
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn antigravity_completion_for_test(
        &self,
        id: &SessionId,
    ) -> Option<Arc<AntigravityTurnCompletion>> {
        self.antigravity_completions.lock().unwrap().get(id).cloned()
    }

    /// Capture an exact incarnation witness for a session whose bound PTY harness is definitively
    /// dead. Returns `None` if no PTY binding is present, if a Codex app-server bridge owns the
    /// session (retired via `kill_and_wait`), or if the bound harness is still alive.
    pub(crate) fn capture_dead_binding_snapshot(
        &self,
        id: &SessionId,
    ) -> Option<DeadBindingSnapshot> {
        if self.codex_bridge.has(id) {
            return None;
        }
        let binding = self.transport.current_binding(id)?;
        if binding.is_alive() {
            return None;
        }
        let native_gateway = self.native_gateways.lock().unwrap().get(id).cloned();
        let claude_completion = self.claude_completions.lock().unwrap().get(id).cloned();
        let antigravity_completion = self
            .antigravity_completions
            .lock()
            .unwrap()
            .get(id)
            .cloned();
        let terminal_backend = self.terminal.current_backend(id);
        let screen = self.terminal_screens.lock().unwrap().get(id).cloned();
        let backend = self.pty_backends.lock().unwrap().get(id).cloned();

        // Re-verify the transport binding did not rotate while capturing satellite handles.
        let still_current = self
            .transport
            .current_binding(id)
            .is_some_and(|cur| Arc::ptr_eq(&cur, &binding));
        if !still_current || binding.is_alive() {
            return None;
        }
        Some(DeadBindingSnapshot {
            binding,
            native_gateway,
            claude_completion,
            antigravity_completion,
            terminal_backend,
            screen,
            backend,
        })
    }

    /// Conditionally retire only the exact incarnation captured in `snap`.
    ///
    /// If a replacement binding has already been registered for `id`, returns `false` without
    /// touching any map belonging to the replacement incarnation. When the captured dead backend
    /// is removed, invokes `backend.kill()` so any surviving wrapper/mux-host descendant is
    /// explicitly reaped instead of silently dropped.
    pub(crate) fn reap_dead_snapshot(&self, id: &SessionId, snap: &DeadBindingSnapshot) -> bool {
        if !self.transport.unbind_if_current(id, &snap.binding) {
            return false;
        }
        if let Some(expected) = &snap.native_gateway {
            let removed = {
                let mut map = self.native_gateways.lock().unwrap();
                if map.get(id).is_some_and(|cur| Arc::ptr_eq(cur, expected)) {
                    map.remove(id)
                } else {
                    None
                }
            };
            if let Some(bridge) = removed {
                bridge.revoke_model();
            }
        }
        if let Some(expected) = &snap.claude_completion {
            let removed = {
                let mut map = self.claude_completions.lock().unwrap();
                if map.get(id).is_some_and(|cur| Arc::ptr_eq(cur, expected)) {
                    map.remove(id)
                } else {
                    None
                }
            };
            if let Some(owner) = removed {
                owner.invalidate();
            }
        }
        if let Some(expected) = &snap.antigravity_completion {
            let removed = {
                let mut map = self.antigravity_completions.lock().unwrap();
                if map.get(id).is_some_and(|cur| Arc::ptr_eq(cur, expected)) {
                    map.remove(id)
                } else {
                    None
                }
            };
            if let Some(owner) = removed {
                owner.invalidate();
            }
        }
        if let Some(expected) = &snap.terminal_backend {
            self.terminal.unbind_if_same(id, expected);
        }
        if let Some(expected) = &snap.screen {
            let mut map = self.terminal_screens.lock().unwrap();
            if map.get(id).is_some_and(|cur| Arc::ptr_eq(cur, expected)) {
                map.remove(id);
            }
        }
        if let Some(expected) = &snap.backend {
            let removed = {
                let mut map = self.pty_backends.lock().unwrap();
                if map.get(id).is_some_and(|cur| Arc::ptr_eq(cur, expected)) {
                    map.remove(id)
                } else {
                    None
                }
            };
            if let Some(backend) = removed {
                let _ = backend.kill();
            }
        }
        if !self.transport.is_bound(id) {
            self.subagents.clear_runtime(&id.0);
            self.setup_screen_kinds.lock().unwrap().remove(id);
            self.ctrl_c_guard.remove(id);
        }
        true
    }

    /// Release daemon-side bindings (`ScreenModelBackend`, PTY backend handle, terminal socket,
    /// completion owner, and cooldown state) for a session whose bound harness is definitively
    /// dead, without disturbing any live or freshly revived incarnation.
    pub(crate) fn reap_dead_session(&self, id: &SessionId) -> bool {
        let Some(snap) = self.capture_dead_binding_snapshot(id) else {
            return false;
        };
        self.reap_dead_snapshot(id, &snap)
    }

    /// Snapshot counts of retained PTY backends and daemon-side terminal screen models.
    pub fn memory_stats(&self) -> (usize, usize) {
        let backends = self.pty_backends.lock().unwrap().len();
        let screens = self.terminal_screens.lock().unwrap().len();
        (backends, screens)
    }

    /// Detach a survivable (transient systemd-scoped and currently live) `codex app-server`
    /// during daemon shutdown without signaling it or unlinking `codex.sock` / `app-server.pid`.
    pub(crate) fn detach_codex_for_shutdown(&self, id: &SessionId) -> bool {
        self.codex_bridge.detach_for_shutdown(id)
    }

    /// Finalize all remaining `codex_bridge` sessions and shared `codex app-server` slots at the
    /// end of graceful daemon shutdown: survivable scoped shared servers detach cleanly for boot
    /// adoption while non-scoped shared servers and remaining exclusive handles are terminated.
    pub(crate) async fn kill_remaining_codex_for_shutdown(&self) -> usize {
        self.codex_bridge.finalize_for_shutdown().await
    }

    /// Detach one tracked backend during graceful daemon shutdown.
    ///
    /// Standalone headed `mux-host` backends and survivable systemd-scoped `codex-appserver`
    /// backends (plus their companion `mux-host` viewers) detach without killing live processes so
    /// boot adoption reattaches them; non-scoped `codex-appserver` and `opencode-plugin` tear down
    /// both the bridge and their companion viewer `mux-host`.
    pub async fn detach_for_shutdown(&self, id: &SessionId, force_kill_viewer: bool) -> bool {
        // A direct graceful-detach call has not necessarily pre-detached its shared native
        // owner. Only a positively survivable owner may skip native-first retirement.
        let shared = self.codex_bridge.is_shared_session(id);
        let shared_detached =
            shared && !force_kill_viewer && self.codex_bridge.detach_for_shutdown(id);
        if shared && !shared_detached {
            return self.kill_and_wait(id).await;
        }

        if let Some(bridge) = self.native_gateways.lock().unwrap().remove(id) {
            bridge.revoke_model();
        }
        if let Some(owner) = self.claude_completions.lock().unwrap().remove(id) {
            owner.invalidate();
        }
        let detached_claude_route = self.detach_claude_proxy_route(id);
        let _detached_codex_route = self.detach_codex_proxy_route(id);
        let detached_agy_route = self.detach_agy_proxy_route(id);
        let detached_opencode_route = self.detach_opencode_proxy_route(id);
        let detached_hermes_route = self.detach_hermes_proxy_route(id);
        let detached_pi_route = self.detach_pi_proxy_route(id);
        if let Some(owner) = self.antigravity_completions.lock().unwrap().remove(id) {
            owner.invalidate();
        }
        let mut detached = false;
        self.transport.unbind(id);
        self.terminal.unbind(id);
        self.terminal_screens.lock().unwrap().remove(id);
        self.setup_screen_kinds.lock().unwrap().remove(id);
        self.ctrl_c_guard.remove(id);
        let codex_had_session = shared_detached || self.codex_bridge.has(id);
        let codex_detached = if shared_detached {
            true
        } else if !force_kill_viewer && codex_had_session {
            self.codex_bridge.detach_for_shutdown(id)
        } else {
            false
        };
        let kill_viewer = force_kill_viewer
            || (codex_had_session && !codex_detached)
            || self.opencode_plugins.lock().unwrap().contains_key(id);
        if let Some(route) = detached_claude_route {
            if kill_viewer {
                let _ = route.retire().await;
            } else {
                drop(route);
            }
        }
        if let Some(route) = detached_agy_route {
            if kill_viewer {
                let _ = route.retire().await;
            } else {
                drop(route);
            }
        }
        if let Some(route) = detached_opencode_route {
            if kill_viewer {
                let _ = route.retire().await;
            } else {
                drop(route);
            }
        }
        if let Some(route) = detached_hermes_route {
            if kill_viewer {
                let _ = route.retire().await;
            } else {
                drop(route);
            }
        }
        if let Some(route) = detached_pi_route {
            if kill_viewer {
                let _ = route.retire().await;
            } else {
                drop(route);
            }
        }
        let mut wait_viewer_cleanup = false;
        if let Some(backend) = self.pty_backends.lock().unwrap().remove(id) {
            if kill_viewer {
                let killed = backend.kill();
                detached |= killed;
                wait_viewer_cleanup = killed;
            } else {
                detached |= backend.detach_for_shutdown();
            }
        }
        if let Some(bridge) = self.opencode_plugins.lock().unwrap().remove(id) {
            bridge.shutdown();
            detached = true;
        }
        let codex_killed = if codex_detached {
            false
        } else {
            self.codex_bridge.kill_and_wait(id).await
        };
        if wait_viewer_cleanup {
            let nexus_home = default_nexus_state_dir();
            let sock = nexus_mux::mux_socket_path(&nexus_home, &id.0);
            let deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < deadline {
                let manifest_gone = matches!(
                    nexus_mux::read_manifest(&nexus_home, &id.0),
                    Ok(None) | Err(_)
                );
                #[cfg(unix)]
                let socket_gone = !Path::new(&sock).exists();
                #[cfg(not(unix))]
                let socket_gone = {
                    let _ = &sock;
                    true
                };
                if manifest_gone && socket_gone {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        detached | codex_detached | codex_killed
    }

    /// Kill EVERY tracked harness backend (raw PTY + tmux + codex app-server + OpenCode plugin) and clear tracking.
    /// Called on graceful daemon shutdown so harness processes never outlive the daemon.
    /// Returns the count killed.
    pub fn kill_all(&self) -> usize {
        for (_, bridge) in self.native_gateways.lock().unwrap().drain() {
            bridge.revoke_model();
        }
        for (_, owner) in self.claude_completions.lock().unwrap().drain() {
            owner.invalidate();
        }
        for (session, route) in self.claude_proxy_routes.lock().unwrap().drain() {
            self.clear_session_proxy_slot(&session);
            route.retire_in_background();
        }
        for (session, route) in self.codex_proxy_routes.lock().unwrap().drain() {
            self.clear_session_proxy_slot(&session);
            route.retire_in_background();
        }
        for (session, route) in self.agy_proxy_routes.lock().unwrap().drain() {
            self.clear_session_proxy_slot(&session);
            drop(route);
        }
        for (session, route) in self.opencode_proxy_routes.lock().unwrap().drain() {
            self.clear_session_proxy_slot(&session);
            drop(route);
        }
        for (session, route) in self.hermes_proxy_routes.lock().unwrap().drain() {
            self.clear_session_proxy_slot(&session);
            drop(route);
        }
        for (session, route) in self.pi_proxy_routes.lock().unwrap().drain() {
            self.clear_session_proxy_slot(&session);
            drop(route);
        }
        for (_, owner) in self.antigravity_completions.lock().unwrap().drain() {
            owner.invalidate();
        }
        self.terminal.clear();
        self.terminal_screens.lock().unwrap().clear();
        self.setup_screen_kinds.lock().unwrap().clear();
        let backends: Vec<_> = self
            .pty_backends
            .lock()
            .unwrap()
            .drain()
            .map(|(_, v)| v)
            .collect();
        let opencode_bridges: Vec<_> = self
            .opencode_plugins
            .lock()
            .unwrap()
            .drain()
            .map(|(_, v)| v)
            .collect();
        let mut n = 0;
        for backend in backends {
            if backend.kill() {
                n += 1;
            }
        }
        for bridge in opencode_bridges {
            bridge.shutdown();
            n += 1;
        }
        n += self.codex_bridge.kill_all();
        n
    }

    /// Native owned-child resource cleanup, independent of session recovery policy.
    pub(crate) fn reap_exited_owned_children(&self) {
        self.codex_bridge.reap_exited_owned_children();
    }

    pub(crate) fn session_liveness(&self) -> Vec<(SessionId, bool)> {
        let mut sessions: std::collections::HashSet<_> =
            self.pty_backends.lock().unwrap().keys().cloned().collect();
        sessions.extend(self.codex_bridge.tracked_sessions());
        sessions
            .into_iter()
            .filter_map(|id| {
                let alive = self.bound_harness_alive(&id)?;
                Some((id, alive))
            })
            .collect()
    }

    /// Local tracking snapshot only; absence is not a claim that an external process exited.
    /// Read maps separately so no viewer-map lock is held while taking a bridge-owner lock.
    pub(crate) fn has_tracked_backend(&self, session: &SessionId) -> bool {
        let codex = self.codex_bridge.has(session);
        let pty = self.pty_backends.lock().unwrap().contains_key(session);
        let plugin = self.opencode_plugins.lock().unwrap().contains_key(session);
        let gateway = self.native_gateways.lock().unwrap().contains_key(session);
        let input = self.transport.harness_for(session).is_ok();
        codex || pty || plugin || gateway || input
    }

    /// Process behind the local terminal, when this supervisor has a binding for it.
    /// A viewer or a socket listener can outlive the agent it displays.
    pub(crate) fn bound_harness_alive(&self, session: &SessionId) -> Option<bool> {
        if self.codex_bridge.has(session) {
            let transport = self.codex_transport();
            return transport
                .owned_process_alive(session)
                .or_else(|| transport.is_bound(session).then_some(true));
        }
        self.transport
            .harness_for(session)
            .ok()
            .map(|input| input.is_alive())
    }

    /// OS PID of the currently bound local PTY harness process, when known.
    pub(crate) fn bound_harness_pid(&self, session: &SessionId) -> Option<u32> {
        self.pty_backends
            .lock()
            .unwrap()
            .get(session)
            .and_then(|backend| backend.runtime_process_ids())
            .map(|ids| ids.os_pid)
            .filter(|&pid| pid > 0)
    }

    /// A clone of the bound [`PtyTransport`] so `AppState::wire_pty` can install it in the
    /// `RoutingTurnExec`.
    pub fn transport(&self) -> PtyTransport {
        self.transport.clone()
    }

    #[doc(hidden)]
    pub fn bind_test_pty_backend(
        &self,
        session: SessionId,
        backend: Arc<dyn PtyBackend>,
        input: Arc<dyn HarnessInput>,
    ) {
        let _bindings = self.viewer_bindings.lock().unwrap();
        self.pty_backends
            .lock()
            .unwrap()
            .insert(session.clone(), backend);
        self.transport.bind(session, input);
    }

    #[doc(hidden)]
    pub fn capture_dead_binding_snapshot_for_test(
        &self,
        session: &SessionId,
    ) -> Option<DeadBindingSnapshot> {
        self.capture_dead_binding_snapshot(session)
    }

    #[doc(hidden)]
    pub fn reap_dead_snapshot_for_test(
        &self,
        session: &SessionId,
        snap: &DeadBindingSnapshot,
    ) -> bool {
        self.reap_dead_snapshot(session, snap)
    }

    #[doc(hidden)]
    pub fn reap_dead_session_for_test(&self, session: &SessionId) -> bool {
        self.reap_dead_session(session)
    }

    fn capture_codex_viewer(&self, session: &SessionId) -> CapturedCodexViewer {
        let _bindings = self.viewer_bindings.lock().unwrap();
        CapturedCodexViewer {
            session: session.clone(),
            backend: self.pty_backends.lock().unwrap().get(session).cloned(),
            screen: self.terminal_screens.lock().unwrap().get(session).cloned(),
            bindings: Arc::clone(&self.viewer_bindings),
            backends: Arc::clone(&self.pty_backends),
            screens: Arc::clone(&self.terminal_screens),
            setup: Arc::clone(&self.setup_screen_kinds),
            transport: self.transport.clone(),
            terminal: self.terminal.clone(),
            subagents: Arc::clone(&self.subagents),
        }
    }

    #[doc(hidden)]
    pub fn codex_bridge_for_test(&self) -> CodexBridge {
        self.codex_bridge.clone()
    }

    /// A clone of the bound [`CodexAppServerTransport`] so `AppState::wire_pty` can install it
    /// as the codex dispatch layer in `RoutingTurnExec`.
    pub fn codex_transport(&self) -> CodexAppServerTransport {
        self.codex_bridge.transport()
    }

    /// Launch a headed codex session: start the codex app-server bridge, then attach the human TUI
    /// via `codex --remote unix://<sock>`. The TUI viewer defaults to a raw daemon-owned PTY;
    /// tmux is an explicit legacy opt-in.
    ///
    /// Binds the caller-supplied [`SessionId`]. Does NOT call `spawn_pty_reply_reader`.
    /// Codex-specific thread discovery and forwarding are delegated to [`CodexBridge`].
    ///
    /// `codex_exe` defaults to `"codex"` in production; tests supply the fake binary path.
    #[allow(clippy::too_many_arguments)]
    pub async fn launch_codex_appserver(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
        events: Arc<dyn EventSink>,
        codex_exe: &str,
        model: Option<String>,
        state_dir: &str,
        known_thread_id: Option<String>,
        resume_codex_homes: Vec<PathBuf>,
        harness_args: &[String],
        on_thread_discovered: Option<ThreadDiscovered>,
        viewer_backend: &str,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        before_viewer: Option<CodexBeforeViewer<'_>>,
    ) -> Result<(), CodexLaunchFailure> {
        self.launch_codex_appserver_with_mcp_hub(
            session,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            size,
            events,
            codex_exe,
            model,
            state_dir,
            known_thread_id,
            resume_codex_homes,
            harness_args,
            on_thread_discovered,
            viewer_backend,
            model_reporting,
            before_viewer,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn launch_codex_appserver_with_mcp_hub(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
        events: Arc<dyn EventSink>,
        codex_exe: &str,
        model: Option<String>,
        state_dir: &str,
        known_thread_id: Option<String>,
        resume_codex_homes: Vec<PathBuf>,
        harness_args: &[String],
        on_thread_discovered: Option<ThreadDiscovered>,
        viewer_backend: &str,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        before_viewer: Option<CodexBeforeViewer<'_>>,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<(), CodexLaunchFailure> {
        let mut cleanup = CodexLaunchCleanup::Session;
        self.start_codex_appserver_session(
            session,
            agent_id,
            name,
            project,
            client_key,
            nexus_exe,
            cwd,
            size,
            events,
            codex_exe,
            model,
            state_dir,
            known_thread_id,
            resume_codex_homes,
            harness_args,
            on_thread_discovered,
            false,
            viewer_backend,
            model_reporting,
            before_viewer,
            &mut cleanup,
            mcp_hub,
        )
        .await
        .map_err(|cause| CodexLaunchFailure { cause, cleanup })
    }

    /// REVIVE a headed codex app-server session under the SAME Nexus [`SessionId`]. A live
    /// deterministic app-server socket is adopted; only a dead or missing socket is replaced. The
    /// stored Codex thread id, when present, binds a new completion forwarder and launches the human
    /// TUI with `codex resume --remote ... <thread>`.
    #[allow(clippy::too_many_arguments)]
    pub async fn respawn_codex_appserver(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: &str,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
        events: Arc<dyn EventSink>,
        codex_exe: &str,
        model: Option<String>,
        state_dir: &str,
        known_thread_id: Option<String>,
        resume_codex_homes: Vec<PathBuf>,
        on_thread_discovered: Option<ThreadDiscovered>,
        viewer_backend: &str,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> Result<(), PtyError> {
        if !self.codex_bridge.has(session) {
            self.kill(session);
        }
        let mut cleanup = CodexLaunchCleanup::Session;
        self.start_codex_appserver_session(
            session,
            agent_id,
            Some(name),
            project,
            client_key,
            nexus_exe,
            cwd,
            size,
            events,
            codex_exe,
            model,
            state_dir,
            known_thread_id,
            resume_codex_homes,
            &[],
            on_thread_discovered,
            false,
            viewer_backend,
            model_reporting,
            None,
            &mut cleanup,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_codex_appserver_session(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        size: PtySize,
        events: Arc<dyn EventSink>,
        codex_exe: &str,
        model: Option<String>,
        state_dir: &str,
        known_thread_id: Option<String>,
        resume_codex_homes: Vec<PathBuf>,
        harness_args: &[String],
        on_thread_discovered: Option<ThreadDiscovered>,
        force_fresh_app_server: bool,
        viewer_backend: &str,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        before_viewer: Option<CodexBeforeViewer<'_>>,
        cleanup: &mut CodexLaunchCleanup,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<(), PtyError> {
        let launch_label = name.unwrap_or(agent_id);
        let prepared = self
            .prepare_codex_opts_resolved(
                SpawnTarget {
                    session,
                    agent_id,
                    name,
                    project,
                    client_key,
                    cwd,
                    size,
                },
                nexus_exe,
                codex_exe,
                model,
                state_dir,
                mcp_hub,
                false,
                None,
            )
            .await?;
        let codex_exe = prepared.codex_exe;
        let opts = prepared.opts;
        let env = prepared.viewer_env;
        let viewer_unset_env = prepared.viewer_unset_env;
        let shared_memory = prepared.shared_memory;
        let viewer_memory = prepared.viewer_memory;
        let launch_config = prepared.launch_config;
        let codex_proxy_url = prepared.effective_proxy_url;

        self.subagents.bind_agent(&session.0, agent_id);
        let mut bridge_options = self.codex_bridge_options(
            agent_id,
            launch_label,
            known_thread_id.clone(),
            resume_codex_homes,
            on_thread_discovered,
            force_fresh_app_server,
        );
        // T-473: the bridge resolves policy ownership from these args and the config of the Codex
        // home it actually uses; a user policy is never widened, otherwise today's never-ask.
        bridge_options.launch_args = harness_args.to_vec();
        bridge_options.model_reporting = model_reporting;
        bridge_options.memory_limits = shared_memory.scope_limits();
        bridge_options.launch_config = launch_config;
        if codex_proxy_url.is_none()
            && crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
                "codex",
                self.agent_proxy_enabled(agent_id).await,
            )
        {
            return Err(PtyError::Spawn(
                "proxy_unavailable: headed Codex requires an active proxy route when NEXUS_PROXY_CODEX_ENABLED=1".into(),
            ));
        }
        let sock_path = self
            .codex_bridge
            .launch_with_options_and_proxy(session.clone(), opts, events, bridge_options, codex_proxy_url)
            .await
            .map_err(|e| PtyError::Spawn(format!("codex app-server launch failed: {e}")))?;
        let tui_thread_id = self
            .codex_bridge
            .transport()
            .bound_thread_id(session)
            .or(known_thread_id.clone());

        // AppState owns prompt policy/delivery. Capture this native owner before allowing its
        // ordinary initial turn, then prove saved history is readable before attaching the TUI.
        let mut pending = PendingCodexViewer {
            bridge: self.codex_bridge.clone(),
            session: session.clone(),
            binding: None,
        };
        if let Some(before_viewer) = before_viewer {
            let binding = self
                .codex_transport()
                .capture_viewer_readiness(session)
                .map_err(|e| PtyError::Spawn(e.message))?;
            pending.binding = Some(binding);
            *cleanup = CodexLaunchCleanup::CapturedNative;
            pending
                .binding
                .as_ref()
                .unwrap()
                .run_initial_prompt(before_viewer)
                .await
                .map_err(PtyError::Spawn)?;
            pending
                .binding
                .as_ref()
                .unwrap()
                .wait_saved(Duration::from_secs(30))
                .await
                .map_err(|e| PtyError::Spawn(e.message))?;
        }
        let tui_thread_id = pending
            .binding
            .as_ref()
            .map(|binding| binding.thread_id().to_owned())
            .or(tui_thread_id);

        let _ = (viewer_backend, force_fresh_app_server);
        // Launch the human TUI inside `nexus mux-host` against the same local app-server endpoint.
        let sock_str = sock_path.to_string_lossy();
        let cmd = match tui_thread_id.as_deref() {
            Some(thread_id) => remote_resume_command_with_executable(
                &codex_exe,
                &sock_str,
                thread_id,
                Some(cwd),
                harness_args,
            ),
            None => remote_command_with_policy(
                &codex_exe,
                &sock_str,
                Some(cwd),
                harness_args,
                // Same policy the bridge resolved for this launch's app-server thread.
                self.codex_bridge.launch_policy(session).unwrap_or_default(),
            ),
        };
        let argv: Vec<String> = cmd
            .get_argv()
            .iter()
            .map(|s| s.to_string_lossy().into_owned())
            .collect();
        let prog = argv.first().cloned().unwrap_or_else(|| codex_exe.clone());
        let args: Vec<String> = argv.into_iter().skip(1).collect();
        self.clear_codex_tmux_state(session).await?;
        let viewer_limits = viewer_memory.scope_limits();
        let viewer = spawn_mux_cmd(
            session,
            nexus_exe,
            &prog,
            &args,
            cwd,
            size,
            &env,
            &[],
            &viewer_unset_env,
            &viewer_limits,
        )
        .await?;
        let bind = || self.bind_mux_viewer(session, viewer.clone());
        match &pending.binding {
            Some(binding) => {
                if let Err(err) = binding
                    .with_current(bind)
                    .map_err(|e| PtyError::Spawn(e.message))
                    .and_then(|r| r)
                {
                    let _ = viewer.kill();
                    return Err(err);
                }
            }
            None => {
                if let Err(err) = bind() {
                    let _ = viewer.kill();
                    return Err(err);
                }
            }
        }

        pending.binding = None;
        Ok(())
    }

    pub(crate) async fn ensure_shared_app_server_ready(
        &self,
        nexus_exe: &str,
        harness_token: &str,
        state_dir: &str,
        cwd: Option<&str>,
        adopt_only: bool,
    ) -> Result<Option<nexus_harness_codex::app_server::SharedServerReady>, PtyError> {
        let server_dir =
            nexus_harness_codex::CodexAppServer::shared_dir_for_state_dir(Path::new(state_dir));
        if !adopt_only {
            let mut b = std::fs::DirBuilder::new();
            b.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt as _;
                b.mode(0o700);
            }
            b.create(&server_dir).map_err(|e| {
                PtyError::Io(format!("create shared app-server dir {server_dir:?}: {e}"))
            })?;
        }
        let default_prog = native_harness_program(harness_token, NativeProcessPlatform::current())
            .unwrap_or(harness_token);
        let prog = if adopt_only {
            default_prog.to_string()
        } else {
            resolve_codex_executable_in_context(default_prog, cwd.map(Path::new), &[]).map_err(
                |e| PtyError::Spawn(format!("resolve shared app-server executable: {e}")),
            )?
        };
        let shared_memory = self.resolved_agent_memory(harness_token, None);
        let mut base_env = Vec::new();
        for key in [
            "NEXUS_HOME",
            "NEXUS_NO_AUTOSTART",
            "TOKIO_WORKER_THREADS",
            nexus_pty::systemd_scope::NO_SYSTEMD_SCOPE_ENV,
        ] {
            if let Ok(value) = std::env::var(key) {
                if !value.is_empty() {
                    base_env.push((key.to_string(), value));
                }
            }
        }
        let base_env = with_nexus_cli_path(base_env, nexus_exe);
        let opts_env = merge_agent_memory_env(&shared_memory, base_env);
        let opts = SupervisorOpts {
            codex_exe: prog,
            session_dir: server_dir,
            codex_home: None,
            model: None,
            bus_mcp: None,
            mcp_hub: None,
            cwd: cwd.map(PathBuf::from),
            env: opts_env,
        };
        self.codex_bridge
            .ensure_shared_server_ready(opts, &shared_memory.scope_limits(), adopt_only)
            .await
            .map_err(|e| PtyError::Spawn(format!("shared app-server pre-start failed: {e}")))
    }

    pub(crate) fn recommended_appserver_revive_timeout(
        &self,
        base: std::time::Duration,
        state_dir: &str,
        session: &SessionId,
        thread_id: &str,
        resume_homes: &[PathBuf],
    ) -> std::time::Duration {
        self.codex_bridge.recommended_revive_timeout(
            base,
            state_dir,
            session,
            thread_id,
            resume_homes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn spawn_unpublished_codex_appserver(
        &self,
        t: SpawnTarget<'_>,
        nexus_exe: &str,
        events: Arc<dyn EventSink>,
        state_dir: &str,
        thread_id: String,
        resume_codex_homes: Vec<PathBuf>,
        on_thread_discovered: Option<ThreadDiscovered>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        base_timeout: std::time::Duration,
        adopt_existing_mux: bool,
        adopt_server_dir: Option<&Path>,
    ) -> Result<UnpublishedCodexAppServer, PtyError> {
        self.spawn_unpublished_codex_appserver_with_mcp_hub(
            t,
            nexus_exe,
            events,
            state_dir,
            thread_id,
            resume_codex_homes,
            on_thread_discovered,
            model_reporting,
            base_timeout,
            adopt_existing_mux,
            adopt_server_dir,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn spawn_unpublished_codex_appserver_with_mcp_hub(
        &self,
        t: SpawnTarget<'_>,
        nexus_exe: &str,
        events: Arc<dyn EventSink>,
        state_dir: &str,
        thread_id: String,
        resume_codex_homes: Vec<PathBuf>,
        on_thread_discovered: Option<ThreadDiscovered>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        base_timeout: std::time::Duration,
        adopt_existing_mux: bool,
        adopt_server_dir: Option<&Path>,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<UnpublishedCodexAppServer, PtyError> {
        let default_codex =
            native_harness_program("codex", NativeProcessPlatform::current()).unwrap_or("codex");
        let prepared = self
            .prepare_codex_opts_resolved(
                t,
                nexus_exe,
                default_codex,
                None,
                state_dir,
                mcp_hub,
                adopt_existing_mux,
                None,
            )
            .await?;
        let codex_exe = prepared.codex_exe;
        let mut opts = prepared.opts;
        let env = prepared.viewer_env;
        let viewer_unset_env = prepared.viewer_unset_env;
        let shared_memory = prepared.shared_memory;
        let viewer_memory = prepared.viewer_memory;
        let launch_config = prepared.launch_config;
        let codex_proxy_url = prepared.effective_proxy_url;
        if adopt_existing_mux {
            if let Some(dir) = adopt_server_dir {
                opts.session_dir = dir.to_path_buf();
            }
        }
        let mut bo = self.codex_bridge_options(
            t.agent_id,
            t.name.unwrap_or(t.agent_id),
            Some(thread_id.clone()),
            resume_codex_homes,
            on_thread_discovered,
            false,
        );
        // Revive has no user launch args: the resumed home's config decides policy, unless the
        // agent has a default approval mode, which is reapplied on every resume (T-1234).
        if let Some(store) = &self.runtime_store {
            let mode = nexus_store::repos::Agents::new(store)
                .find_by_id(t.agent_id)
                .await
                .ok()
                .flatten()
                .and_then(|row| {
                    nexus_store::repos::parse_agent_default_mode(row.metadata_json.as_deref())
                });
            if let Some(mode) = mode {
                bo.launch_args = crate::daemon::approval_mode::native_mode_args("codex", mode);
            }
        }
        bo.model_reporting = model_reporting;
        bo.memory_limits = shared_memory.scope_limits();
        bo.launch_config = launch_config;
        let bridge = if adopt_existing_mux {
            match self
                .codex_bridge
                .adopt_unpublished_revive_with_timeout_base(opts, events, bo, base_timeout)
                .await
            {
                Ok(Some(bridge)) => bridge,
                Ok(None) => {
                    return Err(PtyError::HostAlreadyRunning(format!(
                        "codex app-server for {} could not be adopted while mux viewer is still running; refusing to pair an existing viewer with a brand-new app-server or spawn a duplicate mux-host",
                        t.session
                    )));
                }
                Err(e) => {
                    return Err(PtyError::Spawn(format!("app-server revive failed: {e}")));
                }
            }
        } else {
            if codex_proxy_url.is_none()
                && crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
                    "codex",
                    self.agent_proxy_enabled(t.agent_id).await,
                )
            {
                return Err(PtyError::Spawn(
                    "proxy_unavailable: headed Codex revive requires an active proxy route when NEXUS_PROXY_CODEX_ENABLED=1"
                        .into(),
                ));
            }
            self.codex_bridge
                .spawn_unpublished_revive_with_timeout_base_and_proxy(
                    opts,
                    events,
                    bo,
                    base_timeout,
                    codex_proxy_url,
                )
                .await
                .map_err(|e| PtyError::Spawn(format!("app-server revive failed: {e}")))?
        };
        let viewer = if adopt_existing_mux {
            if !bridge.adopted_existing() {
                bridge.dispose_loser().await;
                return Err(PtyError::HostAlreadyRunning(format!(
                    "codex app-server for {} could not be adopted while mux viewer is still running; refusing to pair an existing viewer with a brand-new app-server or spawn a duplicate mux-host",
                    t.session
                )));
            }
            let nexus_home = default_nexus_state_dir();
            match MuxHarness::adopt(&nexus_home, &t.session.0).await {
                Ok(mux) => Arc::new(mux),
                Err(err) => {
                    bridge.dispose_loser().await;
                    return Err(PtyError::HostAlreadyRunning(format!(
                        "failed to adopt existing mux viewer for {}: {err}",
                        t.session
                    )));
                }
            }
        } else {
            let sock = bridge.socket().to_string_lossy().into_owned();
            let argv: Vec<String> = remote_resume_command_with_executable(
                &codex_exe,
                &sock,
                &thread_id,
                Some(t.cwd),
                &[],
            )
            .get_argv()
            .iter()
            .map(|s| s.to_string_lossy().into_owned())
            .collect();
            let viewer_limits = viewer_memory.scope_limits();
            match spawn_mux_cmd(
                t.session,
                nexus_exe,
                argv.first().map(String::as_str).unwrap_or(&codex_exe),
                argv.get(1..).unwrap_or(&[]),
                t.cwd,
                t.size,
                &env,
                &[],
                &viewer_unset_env,
                &viewer_limits,
            )
            .await
            {
                Ok(mux) => mux,
                Err(err) => {
                    bridge.dispose_loser().await;
                    return Err(err);
                }
            }
        };
        Ok(UnpublishedCodexAppServer {
            session: t.session.clone(),
            agent_id: t.agent_id.to_owned(),
            bridge,
            viewer,
            viewer_adopted: adopt_existing_mux,
        })
    }

    pub(crate) async fn publish_codex_appserver(
        &self,
        u: UnpublishedCodexAppServer,
    ) -> Result<(), PtyError> {
        self.subagents.bind_agent(&u.session.0, &u.agent_id);
        self.codex_bridge
            .publish_revive(u.session.clone(), u.bridge)
            .await
            .map_err(|e| PtyError::Spawn(format!("publish app-server revive failed: {e}")))?;
        self.clear_codex_tmux_state(&u.session).await?;
        self.bind_mux_viewer(&u.session, u.viewer)
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn adopt_unpublished_codex_appserver_for_test(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        cwd: &str,
        events: Arc<dyn EventSink>,
        state_dir: &str,
        thread_id: String,
        resume_codex_homes: Vec<PathBuf>,
        base_timeout: std::time::Duration,
    ) -> Result<(), PtyError> {
        let target = SpawnTarget {
            session,
            agent_id,
            name,
            project,
            client_key,
            cwd,
            size: PtySize {
                rows: nexus_pty::DEFAULT_UNATTACHED_PTY_ROWS,
                cols: nexus_pty::DEFAULT_UNATTACHED_PTY_COLS,
                pixel_width: 0,
                pixel_height: 0,
            },
        };
        let u = self
            .spawn_unpublished_codex_appserver(
                target,
                "nexus",
                events,
                state_dir,
                thread_id,
                resume_codex_homes,
                None,
                None,
                base_timeout,
                true,
                None,
            )
            .await?;
        u.dispose_loser().await;
        Ok(())
    }

    async fn agent_proxy_enabled(&self, agent_id: &str) -> bool {
        self.agent_proxy_slot_and_enabled(agent_id).await.1
    }

    async fn agent_proxy_slot_and_enabled(
        &self,
        agent_id: &str,
    ) -> (crate::daemon::proxy_control::lifecycle::ProxySlot, bool) {
        let Some(store) = self.runtime_store.as_ref() else {
            return (crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy, true);
        };
        let lifecycles = self.proxy_lifecycles.read().ok().and_then(|g| g.clone());
        if let Some((legacy, generic)) = lifecycles {
            return crate::daemon::account_launch::resolve_agent_proxy_slot_enabled(
                store, agent_id, &legacy, &generic,
            )
            .await;
        }
        let slot =
            crate::daemon::account_launch::agent_proxy_choice_in_store(store, agent_id).await;
        let enabled =
            crate::daemon::account_launch::agent_proxy_enabled_in_store(store, agent_id).await;
        (slot, enabled)
    }

    async fn prepare_codex_opts_resolved(
        &self,
        t: SpawnTarget<'_>,
        nexus_exe: &str,
        codex_exe: &str,
        model: Option<String>,
        state_dir: &str,
        mcp_hub: Option<McpHubLaunchConfig>,
        adopt_only: bool,
        proxy_ctx_override: Option<crate::daemon::account_launch::ProxyLaunchContext>,
    ) -> Result<PreparedCodexOpts, PtyError> {
        let runtime_opt = self
            .plugin_runtime
            .read()
            .ok()
            .and_then(|guard| guard.clone());
        let proxy_ctx = proxy_ctx_override
            .unwrap_or_else(|| self.prepared_proxy_launch_context(t.session, "codex"));
        let (proxy_slot, agent_proxy_enabled) = self.agent_proxy_slot_and_enabled(t.agent_id).await;
        let resolved_account = if let Some(store) = self.runtime_store.as_ref() {
            let home = self
                .nexus_home
                .clone()
                .unwrap_or_else(nexus_common::resolve_nexus_home);
            crate::daemon::account_launch::resolve_launch_account_with_proxy_context(
                store,
                &home,
                t.agent_id,
                Some(&t.session.0),
                "codex",
                runtime_opt.as_deref(),
                proxy_ctx.clone(),
            )
            .await
            .map_err(|e| PtyError::Spawn(e.to_string()))?
        } else {
            crate::daemon::account_launch::ResolvedLaunchAccount::default()
        };
        let (effective_proxy_url, use_proxy_isolated_auth) = if let Some(rt) = runtime_opt.as_deref()
        {
            let decision =
                crate::daemon::account_launch::resolve_launch_proxy_decision_for_agent_slot(
                    "codex",
                    agent_proxy_enabled,
                    Some(proxy_slot),
                    rt,
                    &proxy_ctx,
                );
            if rt.has_enabled_capability("proxy.routing") {
                if decision.proxy_routing_enabled {
                    (decision.proxy_base_url, true)
                } else {
                    (None, false)
                }
            } else if crate::daemon::proxy_control::policy::should_attempt_proxy_route_for_agent(
                "codex",
                agent_proxy_enabled,
            ) {
                let legacy_url = match &proxy_ctx {
                    crate::daemon::account_launch::ProxyLaunchContext::Active { base_url }
                        if !base_url.trim().is_empty() =>
                    {
                        Some(base_url.clone())
                    }
                    _ => None,
                };
                (legacy_url, false)
            } else {
                (None, false)
            }
        } else if crate::daemon::proxy_control::policy::should_attempt_proxy_route_for_agent(
            "codex",
            agent_proxy_enabled,
        ) {
            let legacy_url = match &proxy_ctx {
                crate::daemon::account_launch::ProxyLaunchContext::Active { base_url }
                    if !base_url.trim().is_empty() =>
                {
                    Some(base_url.clone())
                }
                _ => None,
            };
            (legacy_url, false)
        } else {
            (None, false)
        };
        let prepared = self.prepare_codex_opts_with_account(
            t,
            nexus_exe,
            codex_exe,
            model,
            state_dir,
            mcp_hub,
            &resolved_account,
            effective_proxy_url,
            use_proxy_isolated_auth,
            adopt_only,
        )?;
        // T-1864 / T-1865: Sync `state_*.sqlite` via WAL-safe SQLite snapshot (`VACUUM INTO`)
        // into the single isolated/session `CODEX_HOME` (both proxy ON and proxy OFF) so headed
        // Codex app-server never re-indexes gigabytes of `sessions/` on startup and never mutates
        // host `~/.codex`.
        if !adopt_only {
            if let Some(target_codex_home) = prepared.opts.codex_home.as_deref() {
                let stored_codex_home = self
                    .runtime_store
                    .as_ref()
                    .map(|store| nexus_harness_codex::storage::CodexRuntimeStateRepo::new(store));
                let persisted_home = if let Some(repo) = stored_codex_home {
                    repo.find_by_runtime_id(t.session)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| s.codex_home)
                } else {
                    None
                };
                let account_override_home = resolved_account
                    .env_overrides
                    .iter()
                    .rev()
                    .find(|(k, _)| k == "CODEX_HOME")
                    .map(|(_, v)| PathBuf::from(v))
                    .filter(|p| p.as_path() != target_codex_home && p.is_dir());
                let source_home = persisted_home
                    .filter(|p| {
                        p.as_path() != target_codex_home
                            && p.is_dir()
                            && !nexus_harness_codex::skill::is_legacy_synthetic_codex_home(
                                p,
                                Path::new(state_dir),
                            )
                    })
                    .or(account_override_home)
                    .or_else(|| {
                        std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME")
                            .filter(|v| !v.is_empty())
                            .map(|h| PathBuf::from(h).join(".codex"))
                            .filter(|p| p.as_path() != target_codex_home && p.is_dir())
                    })
                    .or_else(|| {
                        nexus_harness_codex::app_server::resolve_machine_codex_home_from_env(
                            target_codex_home,
                        )
                        .ok()
                        .filter(|p| p.as_path() != target_codex_home && p.is_dir())
                    });
                if let Some(src) = source_home.as_deref() {
                    if let Err(err) =
                        nexus_harness_codex::rollout_trim::sync_codex_state_sqlite_into_isolated_home(
                            src,
                            target_codex_home,
                            None,
                        )
                        .await
                    {
                        tracing::warn!(
                            target: "nexus::proxy",
                            event = "proxy.codex.state_sqlite_sync_failed",
                            session_id = %t.session.0,
                            source_codex_home = %src.display(),
                            proxied_codex_home = %target_codex_home.display(),
                            error = %err,
                            "failed to sync state_*.sqlite into single Codex CODEX_HOME"
                        );
                    }
                }
            }
        }
        if !adopt_only && resolved_account.expected_handle.is_some() {
            crate::daemon::account_launch::verify_harness_account_prelaunch(
                "codex",
                &prepared.codex_exe,
                Some(Path::new(t.cwd)),
                &resolved_account.env_overrides,
                &resolved_account.env_unset,
                resolved_account.expected_handle.as_deref(),
            )
            .await
            .map_err(PtyError::Spawn)?;
        }
        if !adopt_only {
            if let Some(store) = &self.runtime_store {
                let observed = crate::daemon::account_launch::probe_harness_account_login(
                    "codex",
                    &prepared.codex_exe,
                    Some(Path::new(t.cwd)),
                    &resolved_account.env_overrides,
                    &resolved_account.env_unset,
                )
                .await;
                let _ = nexus_store::repos::AgentRuntimes::new(store)
                    .set_account_login_handle(&t.session.0, observed.as_deref())
                    .await;
                let ws_opt = self.ws_sink.read().ok().and_then(|g| g.clone());
                if let Some(ws) = ws_opt {
                    ws.project_runtime_binding(t.session, &nexus_contracts::AgentId(t.agent_id.to_string()))
                        .await;
                }
            }
        }
        Ok(prepared)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_codex_opts_with_account(
        &self,
        t: SpawnTarget<'_>,
        nexus_exe: &str,
        codex_exe: &str,
        model: Option<String>,
        state_dir: &str,
        mcp_hub: Option<McpHubLaunchConfig>,
        resolved_account: &crate::daemon::account_launch::ResolvedLaunchAccount,
        effective_proxy_url: Option<String>,
        use_proxy_isolated_auth: bool,
        adopt_only: bool,
    ) -> Result<PreparedCodexOpts, PtyError> {
        nexus_harness_codex::skill::install_skill_only(t.cwd);
        let launch_config = nexus_common::load_launch_config_snapshot_for_spawn(Path::new(state_dir), t.session)
            .map_err(|e| PtyError::Spawn(format!("load launch config snapshot: {e}")))?;
        if let Some(cfg) = launch_config.as_ref() {
            let suppressed = mcp_hub
                .as_ref()
                .map(|h| h.suppressed_servers.as_slice())
                .unwrap_or(&[]);
            cfg.validate(suppressed)
                .map_err(|msg| PtyError::Spawn(format!("invalid Codex launchConfig: {msg}")))?;
        }
        let codex_skills_root = Path::new(state_dir)
            .join("codex-sessions")
            .join(&t.session.0)
            .join("skills");
        let desired_skills = launch_config
            .as_ref()
            .map(|c| c.skills.as_slice())
            .unwrap_or(&[]);
        nexus_common::materialize_managed_launch_skills(&codex_skills_root, desired_skills)
            .map_err(|e| PtyError::Io(format!("materialize Codex launch skills: {e}")))?;
        let codex_exe = resolve_codex_executable_in_context(codex_exe, Some(Path::new(t.cwd)), &[])
            .map_err(|e| PtyError::Spawn(format!("resolve native Codex executable: {e}")))?;
        let has_account_isolation = !resolved_account.env_overrides.is_empty()
            || !resolved_account.env_unset.is_empty()
            || resolved_account.account_ref.is_some();
        // Codex resolves the MCP bearer variable, per-agent `-c` overrides, proxy routing, and
        // per-account `CODEX_HOME`/credentials in its server process. Give any hub-backed,
        // launchConfig-customized, proxied, or account-bound runtime a dedicated server so agents
        // never cross distinct account or proxy auth boundaries.
        let dedicated_server = mcp_hub.is_some()
            || launch_config.as_ref().is_some_and(|c| !c.is_empty())
            || effective_proxy_url.is_some()
            || has_account_isolation;
        let server_dir = if dedicated_server {
            Path::new(state_dir).join("codex-sessions").join(&t.session.0)
        } else {
            nexus_harness_codex::CodexAppServer::shared_dir_for_state_dir(Path::new(state_dir))
        };
        let mut b = std::fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            b.mode(0o700);
        }
        b.create(&server_dir)
            .map_err(|e| PtyError::Io(format!("create Codex server dir {server_dir:?}: {e}")))?;
        let viewer_memory = self.resolved_agent_memory("codex", Some(t.agent_id));
        let shared_memory = if dedicated_server {
            viewer_memory.clone()
        } else {
            self.resolved_agent_memory("codex", None)
        };
        let mut base_env = codex_appserver_env(
            t.session,
            t.agent_id,
            t.name,
            t.project,
            t.client_key,
            nexus_exe,
        );
        self.append_session_key_env(t.session, t.client_key, adopt_only, &mut base_env);
        let mut opts_env = merge_agent_memory_env(&shared_memory, base_env.clone());
        let mut viewer_env = merge_agent_memory_env(&viewer_memory, base_env);
        let mut viewer_unset_env = viewer_memory.unset_env.clone();

        // Apply resolved account env_unset and env_overrides to BOTH app-server and viewer.
        apply_codex_account_env(&mut opts_env, &mut Vec::new(), resolved_account);
        apply_codex_account_env(&mut viewer_env, &mut viewer_unset_env, resolved_account);

        let codex_home = if use_proxy_isolated_auth {
            let proxy_url = effective_proxy_url.as_deref().unwrap_or("");
            let env_api_key = opts_env
                .iter()
                .rev()
                .find(|(k, _)| k == "OPENAI_API_KEY")
                .map(|(_, v)| v.clone())
                .filter(|v| !v.trim().is_empty());
            let has_attached_account = resolved_account
                .account_ref
                .as_deref()
                .is_some_and(|r| !r.trim().is_empty())
                || env_api_key.is_some();
            // Proxy ON with an attached account (or explicit `OPENAI_API_KEY`): isolate
            // `CODEX_HOME` away from machine `~/.codex/auth.json` using a placeholder-only
            // `auth.json` while symlinking shared non-auth state so thread resume works with zero
            // real secrets in the Codex app-server or viewer environment/CODEX_HOME.
            // Proxy ON with NO attached account: keep traffic routed through the pass-through
            // proxy (`OPENAI_BASE_URL`), but symlink the machine's real `auth.json` instead of
            // synthesizing `nx_proxy_placeholder_*` (which upstream rejects with HTTP 401).
            let placeholder_key = if has_attached_account {
                Some(env_api_key.unwrap_or_else(|| {
                    format!(
                        "nx_proxy_placeholder_{}",
                        resolved_account
                            .account_ref
                            .as_deref()
                            .unwrap_or(t.agent_id)
                    )
                }))
            } else {
                None
            };
            // Always reconcile `auth.json` (even on `adopt_only`) so switching between attached
            // placeholder isolation and unattached host auth never leaves a stale file or symlink.
            let proxied_home =
                prepare_proxied_codex_home(&server_dir, placeholder_key.as_deref())?;
            let real_codex_home = std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".codex"))
                .or_else(|| {
                    nexus_harness_codex::app_server::resolve_machine_codex_home_from_env(
                        &server_dir,
                    )
                    .ok()
                });
            let _ = nexus_harness_codex::skill::merge_codex_home_skills(
                &proxied_home,
                real_codex_home.as_deref(),
                &[&codex_skills_root],
            );
            let proxied_home_str = proxied_home.to_string_lossy().into_owned();
            for env_vec in [&mut opts_env, &mut viewer_env] {
                upsert_env_pair(env_vec, "CODEX_HOME", proxied_home_str.clone());
                if let Some(key) = placeholder_key.as_ref() {
                    upsert_env_pair(env_vec, "OPENAI_API_KEY", key.clone());
                }
                if !proxy_url.is_empty() {
                    upsert_env_pair(env_vec, "OPENAI_BASE_URL", proxy_url.to_string());
                }
            }
            Some(proxied_home)
        } else {
            // Proxy OFF / Inactive route: honor per-account `CODEX_HOME` (if supplied by the
            // accounts plugin or binding) and wrap it in a synthetic session `CODEX_HOME` so
            // Codex discovers `nexus-bus` + managed `launchConfig.skills` with zero workspace
            // writes (T-1865 Slice 4).
            let account_codex_home = opts_env
                .iter()
                .rev()
                .find(|(k, _)| k == "CODEX_HOME")
                .map(|(_, v)| PathBuf::from(v));
            if account_codex_home.is_some() {
                if !opts_env.iter().any(|(k, _)| k == "OPENAI_API_KEY")
                    && !viewer_unset_env.iter().any(|k| k == "OPENAI_API_KEY")
                {
                    viewer_unset_env.push("OPENAI_API_KEY".to_string());
                }
                if !opts_env.iter().any(|(k, _)| k == "OPENAI_BASE_URL")
                    && !viewer_unset_env.iter().any(|k| k == "OPENAI_BASE_URL")
                {
                    viewer_unset_env.push("OPENAI_BASE_URL".to_string());
                }
            }
            let host_codex_home = std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".codex"))
                .or_else(|| {
                    nexus_harness_codex::app_server::resolve_machine_codex_home_from_env(
                        &server_dir,
                    )
                    .ok()
                });
            if let Ok(resolved) = nexus_harness_codex::skill::resolve_and_prepare_single_codex_home(
                Path::new(state_dir),
                Some(&t.session.0),
                account_codex_home.as_deref(),
                host_codex_home.as_deref(),
                &[&codex_skills_root],
            ) {
                let home_str = resolved.codex_home.to_string_lossy().into_owned();
                for env_vec in [&mut opts_env, &mut viewer_env] {
                    upsert_env_pair(env_vec, "CODEX_HOME", home_str.clone());
                }
                Some(resolved.codex_home)
            } else {
                account_codex_home
            }
        };

        let bus_mcp = if mcp_hub.is_some() {
            None
        } else {
            Some(codex_appserver_bus_mcp(
                nexus_exe,
                t.name.unwrap_or(t.agent_id),
                t.project,
                t.client_key,
            ))
        };
        let opts = SupervisorOpts {
            codex_exe: codex_exe.clone(),
            session_dir: server_dir,
            codex_home,
            model,
            bus_mcp,
            mcp_hub,
            cwd: Some(PathBuf::from(t.cwd)),
            env: opts_env,
        };
        Ok(PreparedCodexOpts {
            codex_exe,
            opts,
            viewer_env,
            viewer_unset_env,
            shared_memory,
            viewer_memory,
            launch_config,
            effective_proxy_url,
        })
    }

    /// Public async helper for integration tests verifying the exact headed Codex app-server
    /// `SupervisorOpts` (`codex_home`, `env`, `session_dir`), viewer env/unset, and effective
    /// proxy URL produced by the canonical resolver across launch and revive (proxy ON and OFF).
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_headed_codex_opts_for_integration_test(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        codex_exe: &str,
        cwd: &str,
        state_dir: &str,
        adopt_only: bool,
        proxy_ctx_override: Option<crate::daemon::account_launch::ProxyLaunchContext>,
    ) -> Result<
        (
            SupervisorOpts,
            Vec<(String, String)>,
            Vec<String>,
            Option<String>,
        ),
        PtyError,
    > {
        let prepared = self
            .prepare_codex_opts_resolved(
                SpawnTarget {
                    session,
                    agent_id,
                    name,
                    project,
                    client_key,
                    cwd,
                    size: PtySize {
                        rows: 24,
                        cols: 80,
                        pixel_width: 0,
                        pixel_height: 0,
                    },
                },
                nexus_exe,
                codex_exe,
                None,
                state_dir,
                None,
                adopt_only,
                proxy_ctx_override,
            )
            .await?;
        Ok((
            prepared.opts,
            prepared.viewer_env,
            prepared.viewer_unset_env,
            prepared.effective_proxy_url,
        ))
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_headed_launch_with_account_for_test(
        &self,
        session: &SessionId,
        kind: &HarnessId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
        account: &crate::daemon::account_launch::ResolvedLaunchAccount,
    ) -> Result<(Vec<(String, String)>, Vec<String>), PtyError> {
        let prepared = self
            .prepare_headed_launch_with_account(
                SpawnTarget {
                    session,
                    agent_id,
                    name,
                    project,
                    client_key,
                    cwd,
                    size: PtySize {
                        rows: 24,
                        cols: 80,
                        pixel_width: 0,
                        pixel_height: 0,
                    },
                },
                kind,
                nexus_exe,
                &[],
                None,
                None,
                None,
                false,
                None,
                Some(account),
            )
            .await?;
        Ok((prepared.env, prepared.memory_env_remove))
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_headed_launch_for_test(
        &self,
        session: &SessionId,
        kind: &HarnessId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
    ) -> Result<(Vec<(String, String)>, Option<String>, Option<String>), PtyError> {
        let prepared = self
            .prepare_headed_launch(
                SpawnTarget {
                    session,
                    agent_id,
                    name,
                    project,
                    client_key,
                    cwd,
                    size: PtySize {
                        rows: 24,
                        cols: 80,
                        pixel_width: 0,
                        pixel_height: 0,
                    },
                },
                kind,
                nexus_exe,
                &[],
                None,
                None,
                None,
                false,
                None,
            )
            .await?;
        Ok((
            prepared.env,
            prepared.memory_limits.memory_high,
            prepared.memory_limits.memory_max,
        ))
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_headed_launch_with_limits_for_test(
        &self,
        session: &SessionId,
        kind: &HarnessId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        cwd: &str,
    ) -> Result<
        (
            Vec<(String, String)>,
            nexus_common::ScopeMemoryLimits,
            Vec<String>,
        ),
        PtyError,
    > {
        let prepared = self
            .prepare_headed_launch(
                SpawnTarget {
                    session,
                    agent_id,
                    name,
                    project,
                    client_key,
                    cwd,
                    size: PtySize {
                        rows: 24,
                        cols: 80,
                        pixel_width: 0,
                        pixel_height: 0,
                    },
                },
                kind,
                nexus_exe,
                &[],
                None,
                None,
                None,
                false,
                None,
            )
            .await?;
        Ok((
            prepared.env,
            prepared.memory_limits,
            prepared.memory_env_remove,
        ))
    }

    /// Return the shared server environment and the separate server and viewer scope limits.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_codex_opts_with_limits_for_test(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        nexus_exe: &str,
        codex_exe: &str,
        cwd: &str,
        state_dir: &str,
    ) -> Result<
        (
            Vec<(String, String)>,
            nexus_common::ScopeMemoryLimits,
            nexus_common::ScopeMemoryLimits,
        ),
        PtyError,
    > {
        let default_account = crate::daemon::account_launch::ResolvedLaunchAccount::default();
        let effective_proxy_url = self.codex_proxy_base_url(session);
        let prepared = self.prepare_codex_opts_with_account(
            SpawnTarget {
                session,
                agent_id,
                name,
                project,
                client_key,
                cwd,
                size: PtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            },
            nexus_exe,
            codex_exe,
            None,
            state_dir,
            None,
            &default_account,
            effective_proxy_url,
            false,
            false,
        )?;
        Ok((
            prepared.opts.env,
            prepared.shared_memory.scope_limits(),
            prepared.viewer_memory.scope_limits(),
        ))
    }

    fn bind_mux_viewer(
        &self,
        session: &SessionId,
        harness: Arc<MuxHarness>,
    ) -> Result<(), PtyError> {
        self.bind_pty_backend(
            session,
            Arc::new(MuxPtyBackend { harness }) as Arc<dyn PtyBackend>,
        )?;
        self.set_setup_screen_kind(session, SetupScreenKind::AppServerTerminal);
        Ok(())
    }

    #[doc(hidden)]
    pub async fn launch_codex_remote_raw_pty(
        &self,
        session: &SessionId,
        prog: &str,
        args: &[String],
        cwd: &str,
        size: PtySize,
        env: &[(String, String)],
    ) -> Result<(), PtyError> {
        let mux = spawn_mux_cmd(
            session,
            "",
            prog,
            args,
            cwd,
            size,
            env,
            &[],
            &[],
            &nexus_common::ScopeMemoryLimits::default(),
        )
        .await?;
        self.bind_mux_viewer(session, mux)
    }

    async fn clear_codex_tmux_state(&self, session: &SessionId) -> Result<(), PtyError> {
        let Some(store) = &self.runtime_store else {
            return Ok(());
        };
        nexus_harness_codex::storage::CodexRuntimeStateRepo::new(store)
            .clear_tmux(session)
            .await
            .map_err(|e| PtyError::Io(format!("clear codex tmux state: {e}")))
    }

    async fn persist_claude_process_detail(
        &self,
        session: &SessionId,
        bridge_pid: Option<u32>,
        hook_pids_json: Option<&str>,
    ) -> Result<(), PtyError> {
        let Some(store) = &self.runtime_store else {
            return Ok(());
        };
        ClaudeRuntimeStateRepo::new(store)
            .set_process_detail(session, bridge_pid, hook_pids_json)
            .await
            .map_err(|e| PtyError::Io(format!("persist claude process detail: {e}")))
    }

    async fn persist_antigravity_process_detail(
        &self,
        session: &SessionId,
        bridge_pid: Option<u32>,
    ) -> Result<(), PtyError> {
        let Some(store) = &self.runtime_store else {
            return Ok(());
        };
        AntigravityRuntimeStateRepo::new(store)
            .set_process_detail(session, bridge_pid)
            .await
            .map_err(|e| PtyError::Io(format!("persist antigravity process detail: {e}")))
    }

    async fn persist_hermes_gateway_state(
        &self,
        session: &SessionId,
        hermes_db_path: &Path,
        cwd: &str,
        acp_child_pid: Option<u32>,
        viewer_backend: &str,
    ) -> Result<(), PtyError> {
        let Some(store) = &self.runtime_store else {
            return Ok(());
        };
        HermesRuntimeStateRepo::new(store)
            .upsert_launch(HermesRuntimeLaunch {
                runtime_id: session.clone(),
                hermes_db_path: hermes_db_path.to_path_buf(),
                hermes_session_id: None,
                launch_cwd: PathBuf::from(cwd),
                acp_child_pid,
                viewer_backend: viewer_backend.to_string(),
            })
            .await
            .map_err(|e| PtyError::Io(format!("persist hermes gateway state: {e}")))
    }

    /// Whether `id` has a live codex app-server handle (a headed codex session). Used by tests
    /// and health checks; the transport binding is the routing signal (`codex_transport`).
    pub fn has_codex_appserver(&self, id: &SessionId) -> bool {
        self.codex_bridge.has(id)
    }

    /// Persist the process ledger for the currently bound local PTY/tmux backend.
    /// Returns `Ok(true)` only when non-empty OS process IDs were persisted, `Ok(false)` when
    /// no process IDs are known for this binding.
    pub async fn try_stamp_bound_process_ledger(
        &self,
        session: &SessionId,
    ) -> Result<bool, PtyError> {
        let Some(entry) = self
            .pty_backends
            .lock()
            .unwrap()
            .get(session)
            .and_then(|backend| backend.runtime_process_ids())
        else {
            return Ok(false);
        };
        if entry.os_pid == 0 && entry.os_pgid == 0 {
            return Ok(false);
        }
        self.set_runtime_process_ledger(session, entry).await?;
        Ok(true)
    }

    /// Persist the process ledger for the currently bound local PTY/tmux backend.
    pub async fn stamp_bound_process_ledger(&self, session: &SessionId) -> Result<(), PtyError> {
        let _ = self.try_stamp_bound_process_ledger(session).await?;
        Ok(())
    }

    /// Persist the per-agent process ledger for a headed Codex app-server session.
    ///
    /// For sessions sharing the daemon-managed machine `codex app-server` (T-624), stamp THIS
    /// session's own `mux-host` viewer PID/PGID rather than the shared app-server PID so stopping
    /// one Codex agent can never cause boot ledger reaping to terminate sibling agents' shared
    /// server.
    pub async fn stamp_codex_appserver_process_ledger(
        &self,
        session: &SessionId,
    ) -> Result<(), PtyError> {
        if self.codex_bridge.is_shared_session(session) {
            if let Some(shared_entry) = self.codex_bridge.process_ledger(session) {
                self.record_session_auxiliary_root_pid(session, shared_entry.os_pid);
            }
            return self.stamp_bound_process_ledger(session).await;
        }
        let Some(entry) = self.codex_bridge.process_ledger(session) else {
            return Ok(());
        };
        self.set_runtime_process_ledger(session, entry).await
    }

    async fn set_runtime_process_ledger(
        &self,
        session: &SessionId,
        entry: RuntimeProcessIds,
    ) -> Result<(), PtyError> {
        self.record_session_root_pid(session, entry.os_pid);
        let Some(store) = &self.runtime_store else {
            return Ok(());
        };
        nexus_store::repos::AgentRuntimes::new(store)
            .set_process_ids(&session.0, entry)
            .await
            .map_err(|e| PtyError::Io(format!("persist runtime process ledger: {e}")))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn launch_opencode_plugin(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        cwd: &str,
        size: PtySize,
        events: Arc<dyn EventSink>,
        state_dir: &str,
        harness_args: &[String],
        expected_native_key: Option<&str>,
        resume_isolated_store: bool,
        viewer_backend: &str,
        reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> Result<(), PtyError> {
        self.launch_opencode_plugin_with_mcp_hub(
            session,
            agent_id,
            name,
            project,
            client_key,
            cwd,
            size,
            events,
            state_dir,
            harness_args,
            expected_native_key,
            resume_isolated_store,
            viewer_backend,
            reporting,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn launch_opencode_plugin_with_mcp_hub(
        &self,
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        client_key: &str,
        cwd: &str,
        size: PtySize,
        events: Arc<dyn EventSink>,
        state_dir: &str,
        harness_args: &[String],
        expected_native_key: Option<&str>,
        resume_isolated_store: bool,
        viewer_backend: &str,
        reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<(), PtyError> {
        let t = SpawnTarget {
            session,
            agent_id,
            name,
            project,
            client_key,
            cwd,
            size,
        };
        let u = self
            .spawn_unpublished_opencode_plugin_with_mcp_hub(
                t,
                events,
                state_dir,
                harness_args,
                expected_native_key,
                resume_isolated_store,
                viewer_backend,
                reporting,
                mcp_hub,
            )
            .await?;
        self.publish_opencode_plugin(u).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn spawn_unpublished_opencode_plugin(
        &self,
        t: SpawnTarget<'_>,
        events: Arc<dyn EventSink>,
        state_dir: &str,
        harness_args: &[String],
        expected_native_key: Option<&str>,
        resume_isolated_store: bool,
        viewer_backend: &str,
        reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> Result<UnpublishedOpenCodePlugin, PtyError> {
        self.spawn_unpublished_opencode_plugin_with_mcp_hub(
            t,
            events,
            state_dir,
            harness_args,
            expected_native_key,
            resume_isolated_store,
            viewer_backend,
            reporting,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn spawn_unpublished_opencode_plugin_with_mcp_hub(
        &self,
        t: SpawnTarget<'_>,
        events: Arc<dyn EventSink>,
        state_dir: &str,
        harness_args: &[String],
        expected_native_key: Option<&str>,
        resume_isolated_store: bool,
        viewer_backend: &str,
        reporting: Option<nexus_agent::adapter::NativeModelReporting>,
        mcp_hub: Option<McpHubLaunchConfig>,
    ) -> Result<UnpublishedOpenCodePlugin, PtyError> {
        let _ = viewer_backend;
        let acp_policy = OpenCodeHeadedAcpPolicy::from_core_setting(
            std::env::var_os("NEXUS_ACP_HEADED_OPENCODE").as_deref(),
        )
        .map_err(|e| PtyError::Spawn(e.to_string()))?;
        let opencode_bin = resolve_opencode_executable_in_context(Some(Path::new(t.cwd)), &[])
            .map_err(PtyError::Spawn)?;
        if nexus_harness_opencode::opencode_requires_headless_mode(Path::new(&opencode_bin)) {
            return Err(PtyError::Spawn(
                nexus_harness_opencode::OPENCODE_HEADED_UNSUPPORTED_MESSAGE.to_string(),
            ));
        }
        let observed = reporting.is_some();
        let bridge = Arc::new(
            OpenCodePluginBridge::start_with_acp_policy(
                t.session.clone(),
                nexus_contracts::AgentId(t.agent_id.into()),
                events,
                OpenCodePluginBridgeOptions::default(),
                reporting,
                acp_policy,
            )
            .await
            .map_err(|e| PtyError::Spawn(format!("opencode plugin bridge failed: {e}")))?,
        );
        if let Some(broker) = self.hook_decisions.get().cloned() {
            bridge.attach_hook_record_port(
                broker.clone() as Arc<dyn nexus_harness_core::HookRecordPort>,
            );
            bridge.attach_decision_port(Arc::new(
                crate::daemon::hook_decisions::AgentDecisionPort::new(broker, t.agent_id),
            ));
        }
        bridge.attach_subagent_registry(Some(t.agent_id.to_owned()), self.subagents.clone());
        if let Some(publisher) = self.gateway_stream.clone() {
            let session_id = t.session.0.clone();
            let agent_id = t.agent_id.to_owned();
            bridge.set_model_state_publisher(Arc::new(move |state| {
                publisher.publish_session_model_state(&session_id, Some(&agent_id), state);
            }));
        }
        let files = write_opencode_plugin_files(&PathBuf::from(state_dir), t.session)
            .map_err(|e| PtyError::Io(format!("write opencode plugin files: {e}")))?;
        let _ = std::fs::remove_file(&files.ready_path);
        let mut args = vec![files.serve_path.to_string_lossy().into_owned()];
        args.extend(harness_args.iter().cloned());
        let nexus_exe = std::env::current_exe()
            .map_err(|e| PtyError::Spawn(format!("capture Nexus executable: {e}")))?;
        let nexus_exe_str = nexus_exe.to_string_lossy().into_owned();
        let mut launch_config =
            nexus_common::load_launch_config_snapshot_for_spawn(Path::new(state_dir), t.session)
                .map_err(|e| PtyError::Spawn(format!("load launch config snapshot: {e}")))?;
        let suppressed_servers: &[String] = mcp_hub
            .as_ref()
            .map(|h| h.suppressed_servers.as_slice())
            .unwrap_or(&[]);
        // Grants Slice 2b (virtual Hub router): when Hub is active, `launchConfig.mcpServers`
        // have been adopted by the Hub and must not be injected directly into OpenCode's config.
        if mcp_hub.is_some() {
            if let Some(ref mut cfg) = launch_config {
                cfg.mcp_servers.clear();
            }
        }
        if let Some(cfg) = launch_config.as_ref() {
            cfg.validate(suppressed_servers)
                .map_err(|msg| PtyError::Spawn(format!("invalid OpenCode launchConfig: {msg}")))?;
        }
        nexus_agent::adapter::opencode::skill::install(t.cwd);
        let opencode_skills_root = files.data_dir.join("skills");
        let desired_skills = launch_config
            .as_ref()
            .map(|c| c.skills.as_slice())
            .unwrap_or(&[]);
        nexus_common::materialize_managed_launch_skills(&opencode_skills_root, desired_skills)
            .map_err(|e| PtyError::Io(format!("materialize OpenCode launch skills: {e}")))?;
        let opencode_instr_path = nexus_common::materialize_standing_instructions_file(
            &files.data_dir,
            "standing-instructions.md",
            launch_config.as_ref().and_then(|c| c.instructions.as_ref()),
        )
        .map_err(|e| PtyError::Io(format!("materialize OpenCode standing instructions: {e}")))?;
        let resolved_memory = self.resolved_agent_memory("opencode", Some(t.agent_id));
        let mut env = merge_agent_memory_env(
            &resolved_memory,
            opencode_plugin_env_with_mcp_hub(
                t.session,
                t.agent_id,
                t.name,
                t.project,
                t.client_key,
                &nexus_exe_str,
                [
                    std::env::var("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL").as_deref() == Ok("1"),
                    std::env::var("NEXUS_SKIP_AGENT_HOOK_INSTALL").as_deref() == Ok("1"),
                ],
                mcp_hub.as_ref(),
            ),
        );
        self.append_session_key_env(t.session, t.client_key, false, &mut env);
        let mut content = if let Some(cfg) = launch_config.as_ref() {
            nexus_agent::adapter::opencode::harness::merge_launch_config_into_opencode_json(
                serde_json::json!({}),
                cfg,
                suppressed_servers,
            )
            .map_err(|msg| PtyError::Spawn(format!("merge OpenCode launchConfig: {msg}")))?
        } else {
            serde_json::json!({})
        };
        if let Some(instr_path) = opencode_instr_path.as_ref() {
            let path_str = instr_path.to_string_lossy().into_owned();
            if let Some(obj) = content.as_object_mut() {
                let list = obj
                    .entry("instructions")
                    .or_insert_with(|| serde_json::json!([]))
                    .as_array_mut()
                    .ok_or_else(|| {
                        PtyError::Spawn(
                            "OPENCODE_CONFIG_CONTENT instructions must be an array".into(),
                        )
                    })?;
                if !list.iter().any(|v| v.as_str() == Some(path_str.as_str())) {
                    list.push(serde_json::Value::String(path_str));
                }
            }
        }
        // Wire Nexus internal skill directories into OpenCode's native `skills.paths` config
        // (T-1865 Slice 4: zero workspace writes, both `nexus-bus` and managed `launchConfig.skills`
        // discovered by headed OpenCode).
        if let Some(obj) = content.as_object_mut() {
            let mut skill_paths: Vec<String> = Vec::new();
            let shared_skills = nexus_agent::adapter::opencode::skill::shared_skills_dir();
            if shared_skills.is_dir() {
                skill_paths.push(shared_skills.to_string_lossy().into_owned());
            }
            if opencode_skills_root.is_dir() {
                let s = opencode_skills_root.to_string_lossy().into_owned();
                if !skill_paths.iter().any(|p| p == &s) {
                    skill_paths.push(s);
                }
            }
            if !skill_paths.is_empty() {
                let skills_obj = obj
                    .entry("skills")
                    .or_insert_with(|| serde_json::json!({}))
                    .as_object_mut()
                    .ok_or_else(|| {
                        PtyError::Spawn(
                            "OPENCODE_CONFIG_CONTENT skills must be an object".into(),
                        )
                    })?;
                let paths_arr = skills_obj
                    .entry("paths")
                    .or_insert_with(|| serde_json::json!([]))
                    .as_array_mut()
                    .ok_or_else(|| {
                        PtyError::Spawn(
                            "OPENCODE_CONFIG_CONTENT skills.paths must be an array".into(),
                        )
                    })?;
                for path in skill_paths {
                    if !paths_arr.iter().any(|v| v.as_str() == Some(path.as_str())) {
                        paths_arr.push(serde_json::Value::String(path));
                    }
                }
            }
        }
        if !content.as_object().is_none_or(|o| o.is_empty()) {
            env.retain(|(k, _)| k != "OPENCODE_CONFIG_CONTENT");
            env.push(("OPENCODE_CONFIG_CONTENT".into(), content.to_string()));
        }
        env.extend([
            (
                "NEXUS_NATIVE_READY_OWNER".into(),
                bridge.endpoint().ready_owner().into(),
            ),
            (
                "NEXUS_OPENCODE_BRIDGE_URL".into(),
                bridge.endpoint().base_url().into(),
            ),
            (
                "NEXUS_OPENCODE_BRIDGE_TOKEN".into(),
                bridge.endpoint().token().into(),
            ),
            (
                "NEXUS_OPENCODE_PLUGIN_PATH".into(),
                files.plugin_path.to_string_lossy().into_owned(),
            ),
            (
                "NEXUS_OPENCODE_HOME".into(),
                files.data_dir.to_string_lossy().into_owned(),
            ),
            (
                "NEXUS_OPENCODE_READY_PATH".into(),
                files.ready_path.to_string_lossy().into_owned(),
            ),
            ("NEXUS_OPENCODE_BIN".into(), opencode_bin),
        ]);
        if let Some(base_url) = self.opencode_proxy_base_url(t.session) {
            env.push(("NEXUS_PROXY_OPENCODE_BASE_URL".into(), base_url));
            if let Some(providers) = self.opencode_proxy_providers_env(t.session) {
                env.push(("NEXUS_PROXY_OPENCODE_PROVIDERS".into(), providers.into()));
            }
        } else if crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
            "opencode",
            self.agent_proxy_enabled(t.agent_id).await,
        ) {
            return Err(PtyError::Spawn(
                "proxy_unavailable: headed OpenCode requires an active proxy route when NEXUS_PROXY_OPENCODE_ENABLED=1".into(),
            ));
        }
        let stored_db_path = if resume_isolated_store {
            match &self.runtime_store {
                Some(store) => OpenCodeRuntimeStateRepo::new(store)
                    .find_by_runtime_id(t.session)
                    .await
                    .ok()
                    .flatten()
                    .map(|row| row.opencode_db_path)
                    .filter(|p| !p.as_os_str().is_empty()),
                None => None,
            }
        } else {
            None
        };
        let resolved_db_path = stored_db_path
            .clone()
            .unwrap_or_else(|| files.data_dir.join("opencode.db"));
        if resume_isolated_store {
            env.push(("NEXUS_OPENCODE_RESUME_ISOLATED".into(), "1".into()));
            if let Some(ref db_path) = stored_db_path {
                env.push((
                    "NEXUS_OPENCODE_DB_PATH".into(),
                    db_path.to_string_lossy().into_owned(),
                ));
            }
        }
        let node = std::env::var("NEXUS_NODE_BIN").unwrap_or_else(|_| "node".into());
        let scope_limits = resolved_memory.scope_limits();
        let viewer = spawn_mux_cmd(
            t.session,
            &nexus_exe_str,
            &node,
            &args,
            t.cwd,
            t.size,
            &env,
            &[],
            &resolved_memory.unset_env,
            &scope_limits,
        )
        .await?;
        let screen = ScreenModelBackend::wrap(viewer.clone());
        if let Err(err) = wait_for_opencode_plugin_ready_raw(
            viewer.as_ref(),
            screen.as_ref(),
            &files.ready_path,
            OPENCODE_PLUGIN_READY_TIMEOUT,
        )
        .await
        {
            bridge.shutdown();
            let _ = viewer.kill();
            return Err(PtyError::Spawn(err));
        }
        let ready = read_opencode_plugin_ready(&files.ready_path)?;
        let u = UnpublishedOpenCodePlugin {
            session: t.session.clone(),
            bridge,
            viewer,
            db_path: resolved_db_path,
            opencode_session_id: ready.session_id,
            cwd: t.cwd.into(),
            pid: ready.pid,
            viewer_backend: "mux".into(),
        };
        if observed {
            let ok = ready.ready_owner.as_deref() == Some(u.bridge.endpoint().ready_owner())
                && u.opencode_session_id.as_deref().is_some_and(|r| {
                    expected_native_key.is_none_or(|e| e == r) && u.bridge.bind_model_root(r)
                });
            if !ok {
                u.dispose_loser();
                return Err(PtyError::Spawn(
                    "native ready root does not match captured reporting owner".into(),
                ));
            }
        }
        Ok(u)
    }

    pub(crate) async fn publish_opencode_plugin(
        &self,
        u: UnpublishedOpenCodePlugin,
    ) -> Result<(), PtyError> {
        let session = &u.session;
        self.persist_opencode_plugin_state(
            session,
            &u.db_path,
            u.opencode_session_id.as_deref(),
            &u.cwd,
            u.pid,
            &u.viewer_backend,
        )
        .await?;
        let runtime_input: Arc<dyn HarnessInput> = u.viewer.clone() as Arc<dyn HarnessInput>;
        self.bind_pty_backend(
            session,
            Arc::new(MuxPtyBackend { harness: u.viewer }) as Arc<dyn PtyBackend>,
        )?;
        self.set_setup_screen_kind(session, SetupScreenKind::OpenCode);
        let mut bridges = self.opencode_plugins.lock().unwrap();
        if let Some(old) = bridges.remove(session) {
            old.shutdown();
        }
        self.transport.bind(
            session.clone(),
            Arc::new(OpenCodeHeadedHarness::new(
                u.bridge.input() as Arc<dyn HarnessInput>,
                runtime_input,
            )),
        );
        bridges.insert(session.clone(), u.bridge);
        Ok(())
    }

    async fn persist_opencode_plugin_state(
        &self,
        session: &SessionId,
        opencode_db_path: &Path,
        opencode_session_id: Option<&str>,
        cwd: &str,
        plugin_bridge_pid: Option<u32>,
        viewer_backend: &str,
    ) -> Result<(), PtyError> {
        let Some(store) = &self.runtime_store else {
            return Ok(());
        };
        OpenCodeRuntimeStateRepo::new(store)
            .upsert_launch(OpenCodeRuntimeLaunch {
                runtime_id: session.clone(),
                opencode_db_path: opencode_db_path.to_path_buf(),
                opencode_session_id: opencode_session_id.map(str::to_string),
                launch_cwd: PathBuf::from(cwd),
                plugin_bridge_pid,
                viewer_backend: viewer_backend.to_string(),
            })
            .await
            .map_err(|e| PtyError::Io(format!("persist opencode plugin state: {e}")))
    }

    fn bind_terminal_backend(
        &self,
        session: &SessionId,
        backend: Arc<dyn TerminalBackend>,
        repaint_witness: RepaintWitness,
    ) -> Result<Arc<ScreenModelBackend>, PtyError> {
        let _bindings = self.viewer_bindings.lock().unwrap();
        self.bind_terminal_backend_locked(session, backend, repaint_witness)
    }

    fn bind_terminal_backend_locked(
        &self,
        session: &SessionId,
        backend: Arc<dyn TerminalBackend>,
        repaint_witness: RepaintWitness,
    ) -> Result<Arc<ScreenModelBackend>, PtyError> {
        // Every bound terminal gets a daemon-side `MuxScreen` model seeded from `mux-host`, so a
        // fresh attach starts from a coherent snapshot with bounded scrollback and reflow.
        // Terminal queries are answered natively inside `mux-host` via `alacritty_terminal`.
        let model = ScreenModelBackend::wrap_with_witness(backend, repaint_witness);
        self.terminal
            .bind_with_ctrl_c_guard(session.clone(), model.clone(), self.ctrl_c_guard.clone())
            .map_err(PtyError::Io)?;
        self.terminal_screens
            .lock()
            .unwrap()
            .insert(session.clone(), model.clone());
        let kind = match repaint_witness {
            RepaintWitness::FullWidthComposer(strategy) => SetupScreenKind::Tui(strategy),
            RepaintWitness::SettledFrame => SetupScreenKind::None,
        };
        self.setup_screen_kinds
            .lock()
            .unwrap()
            .insert(session.clone(), kind);
        Ok(model)
    }

    /// Share the per-session interrupt repeat cooldown with the bus `"interrupt"` route (T-219).
    pub fn allow_interrupt_now(&self, session: &SessionId) -> bool {
        self.ctrl_c_guard.allow_interrupt_now(session)
    }

    /// The interrupt just allowed was not sent: give back its repeat cooldown.
    pub fn refund_interrupt(&self, session: &SessionId) {
        self.ctrl_c_guard.refund_interrupt(session);
    }

    fn bind_pty_backend(
        &self,
        session: &SessionId,
        backend: Arc<dyn PtyBackend>,
    ) -> Result<Arc<ScreenModelBackend>, PtyError> {
        self.bind_pty_backend_for_witness(session, backend, RepaintWitness::SettledFrame)
    }

    fn bind_pty_backend_for_witness(
        &self,
        session: &SessionId,
        backend: Arc<dyn PtyBackend>,
        repaint_witness: RepaintWitness,
    ) -> Result<Arc<ScreenModelBackend>, PtyError> {
        let _bindings = self.viewer_bindings.lock().unwrap();
        let model = self.bind_terminal_backend_locked(
            session,
            backend.terminal_backend(),
            repaint_witness,
        )?;
        self.pty_backends
            .lock()
            .unwrap()
            .insert(session.clone(), backend);
        Ok(model)
    }
}

fn repaint_witness_for(runtime: HeadedRuntimeKind) -> RepaintWitness {
    match runtime {
        HeadedRuntimeKind::ClaudeNative => {
            RepaintWitness::FullWidthComposer(ClaudeRawPtyInput::COMPOSER_PROFILE.strategy)
        }
        HeadedRuntimeKind::AntigravityNative => {
            RepaintWitness::FullWidthComposer(AntigravityRawPtyInput::COMPOSER_PROFILE.strategy)
        }
        _ => RepaintWitness::SettledFrame,
    }
}

async fn wait_for_opencode_plugin_ready_raw(
    mux: &MuxHarness,
    screen: &ScreenModelBackend,
    ready_path: &Path,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        if opencode_plugin_ready_is_complete(ready_path) {
            return Ok(());
        }
        if !mux.is_alive() {
            tokio::time::sleep(OPENCODE_PLUGIN_READY_POLL).await;
            let last = screen.last_contents();
            let output = if last.trim().is_empty() {
                mux.last_screen_text()
            } else {
                last
            };
            return Err(with_last_screen_output(
                "mux PTY exited before OpenCode plugin reported ready",
                &output,
            ));
        }
        if Instant::now() >= deadline {
            return Err(with_last_screen_output(
                &format!(
                    "OpenCode plugin did not report ready within {}s",
                    timeout.as_secs()
                ),
                &screen.contents(),
            ));
        }
        tokio::time::sleep(OPENCODE_PLUGIN_READY_POLL).await;
    }
}

/// Append the harness's visible screen to a launch failure, matching the tmux path's
/// `last pane output` detail so operators see why the shim died instead of only that it did.
fn with_last_screen_output(detail: &str, screen: &str) -> String {
    let screen = screen.trim();
    if screen.is_empty() {
        detail.to_string()
    } else {
        format!("{detail}; last screen output: {screen}")
    }
}

/// Build the `nexus-bus` MCP config for headed Codex app-server launches. The MCP helper is part of
/// the launched agent, so it must resume the same daemon-owned session key as the agent shell.
fn codex_appserver_bus_mcp(nexus_exe: &str, name: &str, project: &str, client_key: &str) -> BusMcp {
    BusMcp {
        command: launch_cli(nexus_exe),
        args: vec![
            "mcp".to_string(),
            "--as".to_string(),
            name.to_string(),
            "--project".to_string(),
            project.to_string(),
            "--client-key".to_string(),
            client_key.to_string(),
            "--agent".to_string(),
            "codex".to_string(),
        ],
    }
}

struct PreparedCodexOpts {
    codex_exe: String,
    opts: SupervisorOpts,
    viewer_env: Vec<(String, String)>,
    viewer_unset_env: Vec<String>,
    shared_memory: nexus_common::ResolvedAgentMemory,
    viewer_memory: nexus_common::ResolvedAgentMemory,
    launch_config: Option<nexus_contracts::LaunchConfig>,
    effective_proxy_url: Option<String>,
}

fn upsert_env_pair(env: &mut Vec<(String, String)>, key: &str, value: String) {
    env.retain(|(k, _)| k != key);
    env.push((key.to_string(), value));
}

fn apply_codex_account_env(
    env: &mut Vec<(String, String)>,
    unset_out: &mut Vec<String>,
    account: &crate::daemon::account_launch::ResolvedLaunchAccount,
) {
    for key in &account.env_unset {
        env.retain(|(k, _)| k != key);
        if !unset_out.iter().any(|existing| existing == key) {
            unset_out.push(key.clone());
        }
    }
    for (k, v) in &account.env_overrides {
        unset_out.retain(|existing| existing != k);
        upsert_env_pair(env, k, v.clone());
    }
}

/// Build an owner-only (`0o700`) proxy-isolated `CODEX_HOME` directory under `server_dir` so
/// proxied headed Codex app-server and viewer processes NEVER read real machine `~/.codex/auth.json`.
/// Non-auth shared files (`sessions`, `config.toml`, `AGENTS.md`, `instructions.md`, `rules`,
/// `skills`, `prompts`) are symlinked from the real host Codex home so thread resume works cleanly,
/// while `auth.json` (`0o600`) contains strictly the non-secret `nx_proxy_placeholder_*` token.
fn prepare_proxied_codex_home(
    server_dir: &Path,
    placeholder_api_key: Option<&str>,
) -> Result<PathBuf, PtyError> {
    let proxied_dir = server_dir.join("codex-home-proxied");
    if let Ok(meta) = std::fs::symlink_metadata(&proxied_dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(PtyError::Io(format!(
                "refusing unsafe proxied CODEX_HOME path {}",
                proxied_dir.display()
            )));
        }
    } else {
        let mut b = std::fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            b.mode(0o700);
        }
        b.create(&proxied_dir).map_err(|e| {
            PtyError::Io(format!(
                "create proxied CODEX_HOME {}: {e}",
                proxied_dir.display()
            ))
        })?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&proxied_dir, std::fs::Permissions::from_mode(0o700)).map_err(
            |e| {
                PtyError::Io(format!(
                    "chmod proxied CODEX_HOME {}: {e}",
                    proxied_dir.display()
                ))
            },
        )?;
    }

    let real_codex_home = std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME")
        .filter(|v| !v.is_empty())
        .map(|h| PathBuf::from(h).join(".codex"))
        .or_else(|| {
            nexus_harness_codex::app_server::resolve_machine_codex_home_from_env(server_dir).ok()
        });

    #[cfg(unix)]
    if let Some(real_codex) = real_codex_home.as_deref() {
        if real_codex.parent().is_some_and(Path::is_dir) {
            let _ = std::fs::create_dir_all(real_codex.join("sessions"));
        }
        for shared in [
            "sessions",
            "config.toml",
            "AGENTS.md",
            "instructions.md",
            "rules",
            "prompts",
        ] {
            let src = real_codex.join(shared);
            let dst = proxied_dir.join(shared);
            if src.exists() && std::fs::symlink_metadata(&dst).is_err() {
                let _ = std::os::unix::fs::symlink(&src, &dst);
            }
        }
    }

    let auth_path = proxied_dir.join("auth.json");
    let Some(placeholder_api_key) = placeholder_api_key else {
        crate::daemon::proxy_control::codex_route::reconcile_unattached_auth_json(
            real_codex_home.as_deref(),
            &auth_path,
        )
        .map_err(PtyError::Io)?;
        return Ok(proxied_dir);
    };

    // Write placeholder-only `auth.json` atomically (mode 0600); refuse symlinked `auth.json`.
    if let Ok(meta) = std::fs::symlink_metadata(&auth_path) {
        if meta.file_type().is_symlink() {
            std::fs::remove_file(&auth_path).map_err(|e| {
                PtyError::Io(format!(
                    "remove symlinked auth.json in proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                ))
            })?;
        }
    }
    let tmp_path = proxied_dir.join(format!(".auth.json.tmp.{}", uuid::Uuid::new_v4().simple()));
    let payload = serde_json::json!({ "OPENAI_API_KEY": placeholder_api_key }).to_string();
    {
        use std::io::Write as _;
        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path).map_err(|e| {
            PtyError::Io(format!(
                "create temp proxied auth.json {}: {e}",
                tmp_path.display()
            ))
        })?;
        file.write_all(payload.as_bytes()).map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            PtyError::Io(format!("write temp proxied auth.json: {e}"))
        })?;
        file.sync_all().map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            PtyError::Io(format!("sync temp proxied auth.json: {e}"))
        })?;
    }
    std::fs::rename(&tmp_path, &auth_path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp_path);
        PtyError::Io(format!(
            "rename proxied auth.json into {}: {e}",
            auth_path.display()
        ))
    })?;
    Ok(proxied_dir)
}

/// Environment inherited by the Codex app-server process and its shell tool calls. Keep this in
/// sync with `codex_appserver_bus_mcp`: both represent the same agent identity.
fn codex_appserver_env(
    session: &SessionId,
    agent_id: &str,
    name: Option<&str>,
    project: &str,
    client_key: &str,
    nexus_exe: &str,
) -> Vec<(String, String)> {
    let env = nexus_runtime_env(session, agent_id, name, project, client_key, "codex");
    with_nexus_cli_path(env, nexus_exe)
}

fn opencode_plugin_env(
    session: &SessionId,
    agent_id: &str,
    name: Option<&str>,
    project: &str,
    client_key: &str,
    nexus_exe: &str,
    install_opt_outs: [bool; 2],
) -> Vec<(String, String)> {
    opencode_plugin_env_with_mcp_hub(
        session,
        agent_id,
        name,
        project,
        client_key,
        nexus_exe,
        install_opt_outs,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn opencode_plugin_env_with_mcp_hub(
    session: &SessionId,
    agent_id: &str,
    name: Option<&str>,
    project: &str,
    client_key: &str,
    nexus_exe: &str,
    install_opt_outs: [bool; 2],
    mcp_hub: Option<&McpHubLaunchConfig>,
) -> Vec<(String, String)> {
    let mut env = nexus_runtime_env(session, agent_id, name, project, client_key, "opencode");
    // Both raw PTY and tmux receive this captured executable after inherited
    // identity scrubbing. Do not select an ambient agent's CLI or alter PATH.
    env.push(("NEXUS_CLI".into(), launch_cli(nexus_exe)));
    // Explicitly restore both captured policies after tmux's NEXUS_* scrub,
    // and exclude conflicting ambient values in the raw child environment.
    for (key, skip) in [
        "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
        "NEXUS_SKIP_AGENT_HOOK_INSTALL",
    ]
    .into_iter()
    .zip(install_opt_outs)
    {
        env.push((key.into(), if skip { "1" } else { "0" }.into()));
    }
    if let Some(hub) = mcp_hub {
        env.push((NEXUS_MCP_URL_ENV.into(), hub.hub_url.clone()));
        env.push((NEXUS_MCP_TOKEN_ENV.into(), hub.token.clone()));
        if let Ok(suppressed_json) = serde_json::to_string(&hub.suppressed_servers_for_launch()) {
            env.push((NEXUS_MCP_SUPPRESSED_SERVERS_ENV.into(), suppressed_json));
        }
    }
    env
}

pub(crate) fn nexus_runtime_env_with_home(
    session: &SessionId,
    agent_id: &str,
    name: Option<&str>,
    project: &str,
    client_key: &str,
    agent: &str,
    explicit_nexus_home: Option<&str>,
) -> Vec<(String, String)> {
    let mut env = vec![
        ("NEXUS_SESSION_ID".to_string(), session.0.clone()),
        ("NEXUS_AGENT_ID".to_string(), agent_id.to_string()),
        ("NEXUS_CLIENT_KEY".to_string(), client_key.to_string()),
        ("NEXUS_PROJECT".to_string(), project.to_string()),
        ("NEXUS_AGENT".to_string(), agent.to_string()),
        // Agents are agents, never the operator: blank any inherited tier override so a
        // daemon environment can never elevate a spawned agent (B21 — admin is assigned via
        // `admin grant-tier`, never inherited or defaulted).
        ("NEXUS_TIER".to_string(), String::new()),
    ];
    let effective_name = name
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or(agent_id);
    if !effective_name.is_empty() {
        env.push(("NEXUS_NAME".to_string(), effective_name.to_string()));
    }
    if let Some(home) = explicit_nexus_home {
        env.push(("NEXUS_HOME".to_string(), home.to_string()));
    } else if let Ok(value) = std::env::var("NEXUS_HOME") {
        if !value.is_empty() {
            env.push(("NEXUS_HOME".to_string(), value));
        }
    }
    // Launchers first scrub every inherited `NEXUS_*` variable so stale operator identity
    // cannot leak into a harness. Restore only daemon IPC discovery and the operator's explicit
    // Tokio runtime bound; child processes never receive direct durable-store coordinates.
    for key in ["NEXUS_NO_AUTOSTART", "TOKIO_WORKER_THREADS", "NEXUS_TRACE_ID", "NEXUS_BOOT_ID"] {
        if let Ok(value) = std::env::var(key) {
            if !value.is_empty() {
                env.push((key.to_string(), value));
            }
        }
    }
    env
}

/// Fail-closed pre-spawn invariant (T-1864): every Nexus-managed agent launch/relaunch MUST carry
/// the full Nexus identity environment (`NEXUS_SESSION_ID`, `NEXUS_AGENT_ID`, `NEXUS_CLIENT_KEY`,
/// and `NEXUS_NAME`). Never spawn a process that would fail SessionStart identity checks or bus CLI.
pub(crate) fn validate_nexus_identity_env(
    env: &[(String, String)],
    expected_session_id: &str,
    expected_agent_id: &str,
) -> Result<(), String> {
    let find_non_empty = |key: &str| {
        env.iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
    };
    let mut missing = Vec::new();
    for key in [
        "NEXUS_SESSION_ID",
        "NEXUS_AGENT_ID",
        "NEXUS_CLIENT_KEY",
        "NEXUS_NAME",
    ] {
        if find_non_empty(key).is_none() {
            missing.push(key);
        }
    }
    if !missing.is_empty() {
        return Err(format!(
            "refusing to spawn Nexus runtime without full identity env (missing: {})",
            missing.join(", ")
        ));
    }
    if find_non_empty("NEXUS_SESSION_ID") != Some(expected_session_id.trim()) {
        return Err(format!(
            "NEXUS_SESSION_ID mismatch before spawn (expected {expected_session_id})"
        ));
    }
    if find_non_empty("NEXUS_AGENT_ID") != Some(expected_agent_id.trim()) {
        return Err(format!(
            "NEXUS_AGENT_ID mismatch before spawn (expected {expected_agent_id})"
        ));
    }
    Ok(())
}

fn nexus_runtime_env(
    session: &SessionId,
    agent_id: &str,
    name: Option<&str>,
    project: &str,
    client_key: &str,
    agent: &str,
) -> Vec<(String, String)> {
    nexus_runtime_env_with_home(session, agent_id, name, project, client_key, agent, None)
}

const INHERITED_NEXUS_IDENTITY_ENV_KEYS: &[&str] = &[
    "NEXUS_NAME",
    "NEXUS_CLIENT_KEY",
    crate::daemon::session_key_proof::NEXUS_SESSION_KEY_FILE_ENV,
    "NEXUS_PROJECT",
    "NEXUS_AGENT",
    "NEXUS_AGENT_ID",
    "NEXUS_SESSION_ID",
    "NEXUS_RUNTIME_ID",
    "NEXUS_TIER",
    "NEXUS_KIND",
    "CLAUDE_CODE_SESSION_ID",
    NEXUS_MCP_URL_ENV,
    NEXUS_MCP_TOKEN_ENV,
    NEXUS_MCP_SUPPRESSED_SERVERS_ENV,
];

// current_exe resolves symlinks. Restore the desktop alias only when it names
// this exact installation. Never accept an inherited NEXUS_CLI as authority.
fn desktop_cli(nexus_exe: &Path) -> Option<PathBuf> {
    let desktop = nexus_exe.ancestors().nth(3)?;
    if !desktop.is_absolute()
        || !desktop.file_name()?.to_str()?.starts_with("desktop-")
        || desktop.join("runtime/bin/nexus") != nexus_exe
    {
        return None;
    }
    let current = desktop.parent()?.join("current");
    let cli = current.join("runtime/bin/nexus");
    if current.is_symlink()
        && current.canonicalize().ok()? == desktop
        && cli.canonicalize().ok()? == nexus_exe
    {
        Some(cli)
    } else {
        None
    }
}

fn launch_cli(nexus_exe: &str) -> String {
    desktop_cli(Path::new(nexus_exe))
        .and_then(|path| path.into_os_string().into_string().ok())
        .unwrap_or_else(|| nexus_exe.to_owned())
}

pub(crate) fn with_nexus_cli_path(
    env: Vec<(String, String)>,
    nexus_exe: &str,
) -> Vec<(String, String)> {
    with_nexus_cli_path_from(env, nexus_exe, &std::env::var("PATH").unwrap_or_default())
}

pub(crate) fn with_nexus_cli_path_from(
    mut env: Vec<(String, String)>,
    nexus_exe: &str,
    existing_path: &str,
) -> Vec<(String, String)> {
    // Codex shell snapshots can intentionally replace PATH with a conservative login-shell value.
    // Keep the executable as an explicit launch capability so the bus skill never depends on PATH.
    let cli = launch_cli(nexus_exe);
    let path = launch_path(&cli, nexus_exe, existing_path);
    env.push(("NEXUS_CLI".to_string(), cli));
    if let Some(path) = path {
        env.push(("PATH".to_string(), path));
    }
    env
}

fn launch_path(cli: &str, nexus_exe: &str, existing: &str) -> Option<String> {
    let dir = Path::new(cli).parent()?.to_str().filter(|s| !s.is_empty())?;
    let sep = if cfg!(windows) { ';' } else { ':' };
    let mut path = dir.to_owned();
    if !existing.is_empty() {
        let physical = Path::new(nexus_exe).parent();
        for entry in existing.split(sep) {
            if cli != nexus_exe
                && (Path::new(entry) == Path::new(dir) || Some(Path::new(entry)) == physical)
            {
                continue;
            }
            path.push(sep);
            path.push_str(entry);
        }
    }
    Some(path)
}

fn hermes_gateway_profile(
    session: &SessionId,
    name: &str,
) -> Result<HermesGatewayProfile, PtyError> {
    let safe_name: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let base = std::env::temp_dir().join(format!("nexus-hermes-gateway-{}-{safe_name}", session.0));
    let source_home = default_hermes_source_home().map_err(PtyError::Spawn)?;
    Ok(HermesGatewayProfile {
        // The provider recognizes <root>/profiles/<name> as a profile and reads missing state
        // from <root>/auth.json. The profile remains runtime-isolated without copying credentials.
        home: source_home
            .join("profiles")
            .join(format!("nexus-{}-{safe_name}", session.0)),
        source_home,
        bridge_socket: base.join("bridge.sock"),
        bridge_token: uuid::Uuid::new_v4().to_string(),
        nexus_name: name.to_string(),
        session_id: session.clone(),
    })
}

fn default_hermes_source_home() -> Result<PathBuf, String> {
    let source_override = std::env::var_os("NEXUS_HERMES_SOURCE_HOME").map(PathBuf::from);
    let hermes_home = std::env::var_os("HERMES_HOME").map(PathBuf::from);
    let home = nexus_common::user_home_dir();
    resolve_machine_hermes_home(
        source_override.as_deref(),
        hermes_home.as_deref(),
        home.as_deref(),
    )
}

pub(crate) fn resolve_machine_hermes_home(
    source_override: Option<&Path>,
    hermes_home: Option<&Path>,
    home: Option<&Path>,
) -> Result<PathBuf, String> {
    if let Some(source) = source_override.filter(|path| !path.as_os_str().is_empty()) {
        if !source.is_absolute() {
            return Err(format!(
                "NEXUS_HERMES_SOURCE_HOME must be absolute, got {}",
                source.display()
            ));
        }
        return Ok(source.to_path_buf());
    }

    if let Some(selected) = hermes_home.filter(|path| !path.as_os_str().is_empty()) {
        if !selected.is_absolute() {
            return Err(format!(
                "machine HERMES_HOME must be absolute, got {}",
                selected.display()
            ));
        }
        if selected
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|name| name == "profiles")
        {
            return selected
                .parent()
                .and_then(Path::parent)
                .map(Path::to_path_buf)
                .ok_or_else(|| format!("invalid provider profile path {}", selected.display()));
        }
        return Ok(selected.to_path_buf());
    }

    let home = home
        .filter(|path| !path.as_os_str().is_empty())
        .ok_or_else(|| {
            "cannot resolve machine HERMES_HOME: neither HERMES_HOME nor HOME is set".to_string()
        })?;
    if !home.is_absolute() {
        return Err(format!(
            "machine HOME must be absolute to resolve HERMES_HOME, got {}",
            home.display()
        ));
    }
    Ok(home.join(".hermes"))
}

fn append_claude_settings_arg(args: &mut Vec<String>, paths: &ClaudeNativeBridgePaths) {
    args.push("--settings".to_string());
    args.push(paths.settings_path.to_string_lossy().into_owned());
}

#[doc(hidden)]
pub fn resolve_headed_antigravity_settings_override(
    args: &[String],
    cwd: &Path,
) -> Result<(Option<PathBuf>, Vec<String>), String> {
    let (custom_settings, remaining_args) = extract_and_strip_settings_args(args)
        .map_err(|err| format!("parse headed Antigravity --settings override: {err}"))?;
    let resolved = custom_settings.map(|raw| {
        let path = PathBuf::from(&raw);
        if path.is_relative() {
            cwd.join(path)
        } else {
            path
        }
    });
    Ok((resolved, remaining_args))
}

#[doc(hidden)]
pub fn append_antigravity_settings_arg(
    args: &mut Vec<String>,
    paths: &AntigravityNativeBridgePaths,
) {
    let settings_arg = paths.settings_path.to_string_lossy().into_owned();
    if let Some(sep_idx) = args.iter().position(|a| a == "--") {
        args.insert(sep_idx, settings_arg);
        args.insert(sep_idx, "--settings".to_string());
    } else {
        args.push("--settings".to_string());
        args.push(settings_arg);
    }
}

fn antigravity_nexus_state_dir() -> PathBuf {
    default_nexus_state_dir()
}

fn append_claude_config_env(env: &mut Vec<(String, String)>, runtime: HeadedRuntimeKind) {
    let config_dir = std::env::var("CLAUDE_CONFIG_DIR").ok();
    append_claude_config_env_from(env, runtime, config_dir.as_deref());
}

fn append_claude_config_env_from(
    env: &mut Vec<(String, String)>,
    runtime: HeadedRuntimeKind,
    config_dir: Option<&str>,
) {
    if runtime != HeadedRuntimeKind::ClaudeNative {
        return;
    }
    if let Some(config_dir) = config_dir.filter(|value| !value.trim().is_empty()) {
        env.push(("CLAUDE_CONFIG_DIR".to_string(), config_dir.to_string()));
    }
}

#[doc(hidden)]
pub fn default_nexus_state_dir() -> PathBuf {
    nexus_common::resolve_nexus_home()
}

struct OpenCodePluginReady {
    session_id: Option<String>,
    pid: Option<u32>,
    ready_owner: Option<String>,
}

fn read_opencode_plugin_ready(ready_path: &Path) -> Result<OpenCodePluginReady, PtyError> {
    let raw = std::fs::read_to_string(ready_path)
        .map_err(|e| PtyError::Io(format!("read opencode ready file {ready_path:?}: {e}")))?;
    let ready: serde_json::Value = serde_json::from_str(&raw)
        .map_err(|e| PtyError::Io(format!("parse opencode ready file {ready_path:?}: {e}")))?;
    let session_id = ready
        .get("sessionId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let pid = ready
        .get("pid")
        .and_then(|v| v.as_u64())
        .and_then(|pid| u32::try_from(pid).ok());
    let ready_owner = ready
        .get("readyOwner")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    Ok(OpenCodePluginReady {
        session_id,
        pid,
        ready_owner,
    })
}

fn opencode_plugin_ready_is_complete(ready_path: &Path) -> bool {
    read_opencode_plugin_ready(ready_path).is_ok()
}

/// Merge workspace-trust entries for `dirs` into a parsed `~/.claude.json` value, preserving every
/// other key (the user's other projects + top-level state). Pure, so it's unit-tested.
fn merge_claude_trust_dirs(mut root: serde_json::Value, dirs: &[&str]) -> serde_json::Value {
    if !root.is_object() {
        root = serde_json::json!({});
    }
    let obj = root.as_object_mut().unwrap();
    let projects = obj
        .entry("projects")
        .or_insert_with(|| serde_json::json!({}));
    if !projects.is_object() {
        *projects = serde_json::json!({});
    }
    let projects_obj = projects.as_object_mut().unwrap();
    for dir in dirs {
        if dir.trim().is_empty() {
            continue;
        }
        let entry = projects_obj
            .entry((*dir).to_string())
            .or_insert_with(|| serde_json::json!({}));
        if let Some(e) = entry.as_object_mut() {
            e.insert("hasTrustDialogAccepted".into(), serde_json::json!(true));
            e.insert(
                "hasCompletedProjectOnboarding".into(),
                serde_json::json!(true),
            );
        }
    }
    root
}

/// Merge a workspace-trust entry for `cwd` into a parsed `~/.claude.json` value, preserving every
/// other key (the user's other projects + top-level state). Pure, so it's unit-tested.
#[cfg(test)]
fn merge_claude_trust(root: serde_json::Value, cwd: &str) -> serde_json::Value {
    merge_claude_trust_dirs(root, &[cwd])
}

/// Collect the directories Nexus may pre-trust in Claude's user config for this headed launch:
/// the launch `cwd` and, if present in `--add-dir`, strictly Nexus's own internal `shared_bus_dir`
/// (never arbitrary user-supplied `--add-dir` paths).
fn claude_trust_dirs_for_launch(
    cwd: &str,
    args: &[String],
    shared_bus_dir: &Path,
) -> Vec<String> {
    let mut dirs = Vec::new();
    let mut push_unique = |candidate: String| {
        if !candidate.trim().is_empty() && !dirs.iter().any(|existing| existing == &candidate) {
            dirs.push(candidate);
        }
    };
    push_unique(cwd.to_string());

    let shared_canon = std::fs::canonicalize(shared_bus_dir).ok();
    for target in add_dir_targets(args) {
        let target_path = Path::new(&target);
        let target_canon = std::fs::canonicalize(target_path).ok();
        let matches_shared = target_path == shared_bus_dir
            || (shared_canon.is_some() && target_canon == shared_canon);
        if matches_shared {
            push_unique(target);
            if let Some(canon) = target_canon {
                push_unique(canon.to_string_lossy().into_owned());
            }
        }
    }
    dirs
}

/// Resolve the effective `CLAUDE_CONFIG_DIR` for a headed Claude launch, honoring account env
/// overrides and unsets before falling back to the daemon process environment.
fn effective_claude_config_dir(
    env_overrides: &[(String, String)],
    env_unset: &[String],
) -> Option<String> {
    if let Some((_, value)) = env_overrides
        .iter()
        .rev()
        .find(|(key, _)| key == "CLAUDE_CONFIG_DIR")
    {
        return (!value.trim().is_empty()).then(|| value.clone());
    }
    if env_unset.iter().any(|key| key == "CLAUDE_CONFIG_DIR") {
        return None;
    }
    std::env::var("CLAUDE_CONFIG_DIR").ok()
}

fn claude_user_config_path(config_dir: Option<&str>, home: Option<&str>) -> PathBuf {
    if let Some(config_dir) = config_dir.filter(|value| !value.trim().is_empty()) {
        return PathBuf::from(config_dir).join(".claude.json");
    }
    home.filter(|value| !value.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(".claude.json")
}

/// Best-effort: ensure claude trusts `dirs` (skip the "trust this folder?" and Nexus-owned
/// `claude-bus` "Adding a new directory" dialogs) by merging trust entries into Claude's active
/// user config. `CLAUDE_CONFIG_DIR` owns that config when set; otherwise it is `~/.claude.json`.
/// Reads → [`merge_claude_trust_dirs`] → atomic write (tmp+rename). A process-wide lock serializes
/// the daemon's own concurrent launches; racing with claude itself is avoided by seeding BEFORE
/// spawn. Failures are logged, never fatal.
fn seed_claude_trust_dirs(dirs: &[String], config_dir: Option<&str>) {
    use std::sync::OnceLock;
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let _guard = LOCK.get_or_init(|| Mutex::new(())).lock().unwrap();

    let home = nexus_common::user_home_dir().map(|p| p.to_string_lossy().into_owned());
    let path = claude_user_config_path(config_dir, home.as_deref());
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let root: serde_json::Value = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    let dir_refs: Vec<&str> = dirs.iter().map(String::as_str).collect();
    let merged = merge_claude_trust_dirs(root, &dir_refs);
    let serialized = match serde_json::to_string(&merged) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(target: "nexus::pty", error = %e, "seed_claude_trust_dirs: serialize failed");
            return;
        }
    };
    let tmp = path.with_extension("json.nexus-tmp");
    if std::fs::write(&tmp, &serialized).is_err() {
        tracing::warn!(target: "nexus::pty", "seed_claude_trust_dirs: write failed");
        return;
    }
    if std::fs::rename(&tmp, &path).is_err() {
        tracing::warn!(target: "nexus::pty", "seed_claude_trust_dirs: rename failed");
        let _ = std::fs::remove_file(&tmp);
    }
}

fn pi_session_dir(state_dir: &Path, session: &SessionId) -> PathBuf {
    state_dir.join("pi-sessions").join(&session.0)
}

/// Materialize (or prune when `None`) `<state_dir>/pi-sessions/<session_id>/standing-instructions.md`
/// for headed Pi `--append-system-prompt`, never touching `~/.pi/agent` or project `cwd`.
fn materialize_pi_standing_instructions(
    state_dir: &Path,
    session: &SessionId,
    instructions: Option<&nexus_contracts::LaunchStandingInstructions>,
) -> std::io::Result<Option<PathBuf>> {
    let dir = pi_session_dir(state_dir, session);
    if instructions.is_none() && !dir.exists() {
        return Ok(None);
    }
    nexus_common::materialize_standing_instructions_file(
        &dir,
        "standing-instructions.md",
        instructions,
    )
}

fn append_pi_standing_instructions_arg(args: &mut Vec<String>, instr_path: &Path) {
    let already_has_flag = args.iter().any(|arg| {
        arg == "--append-system-prompt" || arg.starts_with("--append-system-prompt=")
    });
    if already_has_flag {
        return;
    }
    let path_str = instr_path.to_string_lossy().into_owned();
    if let Some(pos) = args.iter().position(|arg| arg == "--") {
        args.insert(pos, path_str);
        args.insert(pos, "--append-system-prompt".into());
    } else {
        args.push("--append-system-prompt".into());
        args.push(path_str);
    }
}

fn resolve_headed_harness_program(
    agent: &str,
    expected_program: &str,
    requested_program: &str,
    cwd: &Path,
) -> Result<String, PtyError> {
    let requested_path = Path::new(requested_program);
    if requested_program != expected_program && !requested_path.is_absolute() {
        return Err(PtyError::Spawn(format!(
            "harness registry program mismatch: requested {expected_program}, got {requested_program}"
        )));
    }
    let overrides = harness_bin_env_vars(agent);
    if let Some(explicit) =
        resolve_explicit_override_in_context(agent, overrides, &[]).map_err(PtyError::Spawn)?
    {
        return Ok(explicit.to_string_lossy().into_owned());
    }
    if requested_path.is_absolute() {
        if !is_executable_file(requested_path) {
            return Err(PtyError::Spawn(format!(
                "headed harness executable {} does not exist or is not executable",
                requested_path.display()
            )));
        }
        let canonical =
            std::fs::canonicalize(requested_path).unwrap_or_else(|_| requested_path.to_path_buf());
        return Ok(canonical.to_string_lossy().into_owned());
    }
    resolve_executable_in_context(agent, &[requested_program], overrides, Some(cwd), &[])
        .map(|resolved| resolved.to_string_lossy().into_owned())
        .map_err(PtyError::Spawn)
}

#[cfg(test)]
#[path = "../../tests/unit/pty_supervisor.rs"]
mod tests;
