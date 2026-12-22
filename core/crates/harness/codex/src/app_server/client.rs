//! `CodexAppServerClient` — thin wrapper over [`JsonRpc`] using the
//! [`super::protocol`] builders.
//!
//! This module is deliberately thin: all codex-specific message shapes live in
//! `protocol.rs`; this file only composes `rpc.request / rpc.notify` calls
//! with those builders and parses the scalar fields the caller needs.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::mpsc::UnboundedReceiver;

use super::jsonrpc::{CodexRpcError, JsonRpc, Notification, REQUEST_TIMEOUT};
use super::policy::CodexPolicy;
use super::protocol::{
    initialize_params, method, thread_archive_params, thread_compact_params, thread_fork_params,
    thread_loaded_list_params, thread_read_metadata_params, thread_read_saved_params,
    thread_resume_params_with_config,
    thread_start_params_with_config, thread_unarchive_params, turn_interrupt_params,
    turn_start_params, turn_steer_params, ThreadLaunchConfig,
};
use super::turn_completion::CodexTurnTracker;

/// A connected, initialized Codex app-server client.
///
/// Construct via [`CodexAppServerClient::connect`]; each instance owns exactly
/// one WebSocket connection to the server.
pub struct CodexAppServerClient {
    pub(super) rpc: JsonRpc,
    pub(super) native_settings: bool,
    #[allow(dead_code)] // No production raw-lane activation in this prerequisite.
    pub(super) raw_turns: Mutex<Option<Arc<super::raw_turn::RawTurnState>>>,
    origin: Mutex<Option<CodexTurnTracker>>,
    /// Threads this connection attached itself to through its own `thread/start` or
    /// `thread/resume` requests, in attach order. Protocol-owned evidence of which threads this
    /// client asked for; the first one is the thread the caller bound as the session's main
    /// thread.
    attached: Mutex<Vec<String>>,
    /// Kernel peer process incarnation captured at Unix-socket connection time (`SO_PEERCRED` PID
    /// + Linux `start_time_ticks`) for verifying restoration reconnects (T-997 R3).
    peer_process: Option<CapturedProcessIncarnation>,
}

/// Native acceptance and optional metadata work have separate lifetimes. The
/// transport records the former synchronously before awaiting the latter.
pub(super) struct QueuedNativeStart {
    pub(super) native_turn_id: Option<String>,
    pub(super) configured_readback: Option<super::model_switch::ConfiguredReadback>,
}

/// Once the writer admits an override, cancellation cannot retract or replay it. Preserve
/// the ambiguity if the caller drops its future before receiving the correlated reply.
struct ModelStartReceipt<'a> {
    tracker: &'a CodexTurnTracker,
    thread: &'a str,
    admitted: Option<super::model_switch::Request>,
    queued_admitted: bool,
}

impl ModelStartReceipt<'_> {
    fn finish(&mut self, result: &Result<Option<String>, CodexRpcError>) {
        if std::mem::take(&mut self.queued_admitted) {
            self.tracker.finish_queued_start(self.thread, result);
        }
        if let Some(request) = self.admitted.take() {
            self.tracker
                .with_switch_state(self.thread, |state| state.finish(&request, result));
        }
    }
}
impl Drop for ModelStartReceipt<'_> {
    fn drop(&mut self) {
        self.finish(&Err(CodexRpcError::Closed));
    }
}

/// Extract a thread id from a `thread/start` or `thread/resume` result.
///
/// Real codex nests it at `result.thread.id` (the `Thread` struct); older /
/// hypothetical flat shapes put it at `result.threadId`. Accept both.
fn thread_id_from_result(result: &Value) -> Option<String> {
    result["thread"]["id"]
        .as_str()
        .or_else(|| result["threadId"].as_str())
        .map(str::to_owned)
}

/// Why a `thread/loaded/list` traversal could not positively prove the full loaded-thread set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadedThreadInventoryUncertainty {
    /// Server does not implement `thread/loaded/list` (JSON-RPC `-32601`).
    UnsupportedMethod,
    /// Response omitted `data`, contained a non-id entry, or returned a non-string `nextCursor`.
    MalformedResponse,
    /// Pagination repeated an already-visited cursor.
    RepeatedCursor,
    /// Server still reported a `nextCursor` after traversing the bounded 64-page cap.
    PageCapExceeded,
}

/// Result of traversing `thread/loaded/list` on a `codex app-server`.
///
/// Only `Complete` can positively prove a thread is NOT loaded (cold). An `Incomplete` traversal
/// can still positively prove presence if the target thread appears in `observed`, but absence
/// from `observed` is unproven and must fail closed rather than assume a cold load.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadedThreadInventory {
    Complete(Vec<String>),
    Incomplete {
        observed: Vec<String>,
        reason: LoadedThreadInventoryUncertainty,
    },
}

const THREAD_LOADED_LIST_MAX_PAGES: usize = 64;

/// Captured OS process identity (PID + Linux start-time ticks) for verifying restoration
/// reconnects against the exact server process that archived a thread (T-997 R3).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct CapturedProcessIncarnation {
    pub(super) pid: u32,
    pub(super) start_time_ticks: Option<u64>,
}

impl CapturedProcessIncarnation {
    pub(super) fn capture(pid: u32) -> Option<Self> {
        #[cfg(target_os = "linux")]
        {
            match nexus_common::process_ids::probe_process_identity(pid) {
                nexus_common::process_ids::ProcessIdentityProbe::Found(ident)
                    if ident.is_live && ident.start_time_ticks.is_some() =>
                {
                    Some(Self {
                        pid,
                        start_time_ticks: ident.start_time_ticks,
                    })
                }
                _ => None,
            }
        }
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            if pid == 0 {
                None
            } else {
                Some(Self {
                    pid,
                    start_time_ticks: None,
                })
            }
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
            None
        }
    }
}

impl CodexAppServerClient {
    pub(super) fn check_queued_start_settled(&self) -> nexus_contracts::ports::PortResult<()> {
        if self
            .origin_tracker()
            .is_some_and(|owner| !owner.queued_start_settled())
        {
            Err(nexus_contracts::ports::ContractError {
                code: -32004,
                message: "Codex queued native start remains unsettled".into(),
            })
        } else {
            Ok(())
        }
    }

    pub(super) fn check_raw_start_settled(&self) -> nexus_contracts::ports::PortResult<()> {
        if self
            .raw_turns
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|state| state.start_unsettled())
        {
            Err(nexus_contracts::ports::ContractError {
                code: -32004,
                message: "Codex raw start remains unsettled".into(),
            })
        } else {
            Ok(())
        }
    }
    #[allow(dead_code)] // Trusted internal entry, not a public capability/grant.
    pub(super) fn capture_raw_turn(
        self: &Arc<Self>,
    ) -> Result<super::raw_turn::RawTurnClient, super::raw_requests::RawRequestError> {
        super::raw_turn::RawTurnClient::capture(self)
    }

    /// True once the underlying JSON-RPC WebSocket connection has closed.
    pub fn is_closed(&self) -> bool {
        self.rpc.is_closed()
    }
    /// Connect to a Unix app-server socket and verify BOTH kernel `SO_PEERCRED` PID and Linux
    /// process incarnation (`start_time_ticks`) on the connected stream BEFORE sending any
    /// WebSocket upgrade or JSON-RPC frames (T-997 R3).
    #[cfg(unix)]
    pub(super) async fn connect_verified_unix_peer(
        sock: &Path,
        client_name: &str,
        expected: &CapturedProcessIncarnation,
    ) -> Result<Self, CodexRpcError> {
        let stream = tokio::net::UnixStream::connect(sock)
            .await
            .map_err(|e| CodexRpcError::Connect(e.to_string()))?;
        let peer_pid = stream
            .peer_cred()
            .map_err(|e| CodexRpcError::Connect(format!("read restoration peer credentials: {e}")))?
            .pid()
            .and_then(|pid| u32::try_from(pid).ok())
            .filter(|&pid| pid > 0)
            .ok_or_else(|| {
                CodexRpcError::Connect("restoration socket peer returned invalid pid".into())
            })?;
        if peer_pid != expected.pid {
            return Err(CodexRpcError::Connect(format!(
                "refusing restoration reconnect to replaced endpoint: expected pid {}, connected peer pid {peer_pid}",
                expected.pid
            )));
        }
        #[cfg(target_os = "linux")]
        {
            let Some(expected_ticks) = expected.start_time_ticks else {
                return Err(CodexRpcError::Connect(
                    "refusing restoration reconnect without captured Linux process start time"
                        .into(),
                ));
            };
            match nexus_common::process_ids::probe_process_identity(peer_pid) {
                nexus_common::process_ids::ProcessIdentityProbe::Found(ident)
                    if ident.is_live && ident.start_time_ticks == Some(expected_ticks) => {}
                nexus_common::process_ids::ProcessIdentityProbe::Found(ident) => {
                    return Err(CodexRpcError::Connect(format!(
                        "refusing restoration reconnect: pid {peer_pid} incarnation changed (expected start_time_ticks={expected_ticks}, got {:?}, live={})",
                        ident.start_time_ticks, ident.is_live
                    )));
                }
                nexus_common::process_ids::ProcessIdentityProbe::NotFound => {
                    return Err(CodexRpcError::Connect(format!(
                        "refusing restoration reconnect: captured pid {peer_pid} no longer exists"
                    )));
                }
                nexus_common::process_ids::ProcessIdentityProbe::Unavailable(reason) => {
                    return Err(CodexRpcError::Connect(format!(
                        "refusing restoration reconnect: cannot verify pid {peer_pid} incarnation ({reason})"
                    )));
                }
            }
        }
        let rpc = JsonRpc::connect_unix_stream(stream).await?;
        rpc.request(method::INITIALIZE, initialize_params(client_name))
            .await?;
        rpc.notify(method::INITIALIZED, serde_json::json!({}))
            .await?;
        Ok(Self {
            rpc,
            native_settings: false,
            raw_turns: Mutex::new(None),
            origin: Mutex::new(None),
            attached: Mutex::new(Vec::new()),
            peer_process: Some(expected.clone()),
        })
    }

    /// Connect to a running Codex app-server at `sock`, perform the
    /// `initialize` / `initialized` handshake, and return the ready client.
    ///
    /// Steps:
    /// 1. `JsonRpc::connect(sock)` — local WebSocket transport upgrade.
    /// 2. `request(INITIALIZE, initialize_params(client_name))` — wait for the
    ///    server's `{result: …}` response.
    /// 3. `notify(INITIALIZED, {})` — fire-and-forget confirmation.
    pub async fn connect(sock: &Path, client_name: &str) -> Result<Self, CodexRpcError> {
        Self::connect_inner(sock, client_name, None).await
    }

    pub(super) async fn connect_with_tracker(
        sock: &Path,
        client_name: &str,
        tracker: CodexTurnTracker,
    ) -> Result<Self, CodexRpcError> {
        Self::connect_inner(sock, client_name, Some(tracker)).await
    }

    async fn connect_inner(
        sock: &Path,
        client_name: &str,
        tracker: Option<CodexTurnTracker>,
    ) -> Result<Self, CodexRpcError> {
        let ingress = tracker.clone().map(|tracker| {
            Arc::new(move |note: &Notification| tracker.ingest_native(note))
                as super::jsonrpc::NativeIngress
        });
        let rpc = JsonRpc::connect_with_ingress(sock, ingress).await?;
        let peer_process = rpc.peer_pid().and_then(CapturedProcessIncarnation::capture);
        if let Some(tracker) = tracker.clone() {
            rpc.install_close_observer(Arc::new(move || tracker.observe_disconnect()));
        }
        // Only the tracked Nexus bridge opts into the native per-thread setter.
        // Raw/public clients keep their original protocol and behavior.
        let native_settings = tracker.is_some();
        let mut initialize = initialize_params(client_name);
        if native_settings {
            initialize["capabilities"] = serde_json::json!({"experimentalApi": true});
        }
        rpc.request(method::INITIALIZE, initialize).await?;
        rpc.notify(method::INITIALIZED, serde_json::json!({}))
            .await?;
        Ok(Self {
            rpc,
            native_settings,
            raw_turns: Mutex::new(None),
            origin: Mutex::new(tracker),
            attached: Mutex::new(Vec::new()),
            peer_process,
        })
    }

    pub(super) fn captured_peer_process(&self) -> Option<&CapturedProcessIncarnation> {
        self.peer_process.as_ref()
    }

    pub(super) fn origin_tracker(&self) -> Option<CodexTurnTracker> {
        self.origin.lock().unwrap().clone()
    }

    /// Threads this connection attached through its own requests, in attach order.
    pub fn attached_threads(&self) -> Vec<String> {
        self.attached.lock().unwrap().clone()
    }

    fn remember_attached(&self, thread_id: &str) {
        let mut attached = self.attached.lock().unwrap();
        if !attached.iter().any(|known| known == thread_id) {
            attached.push(thread_id.to_string());
        }
    }

    pub(super) fn install_tracker(&self, tracker: CodexTurnTracker) -> bool {
        let mut origin = self.origin.lock().unwrap();
        if let Some(existing) = origin.as_ref() {
            return existing.same_owner(&tracker);
        }
        let ingress = tracker.clone();
        self.rpc
            .install_ingress(Arc::new(move |note| ingress.ingest_native(note)));
        let closed = tracker.clone();
        self.rpc
            .install_close_observer(Arc::new(move || closed.observe_disconnect()));
        *origin = Some(tracker);
        true
    }

    async fn request_mutation(&self, method: &str, params: Value) -> Result<Value, CodexRpcError> {
        let origin = self.origin_tracker();
        match origin {
            Some(origin) => {
                self.rpc
                    .request_with_admission(method, params, |submit| origin.admit(submit))
                    .await
            }
            None => self.rpc.request(method, params).await,
        }
    }

    async fn request_setup(&self, method: &str, params: Value) -> Result<Value, CodexRpcError> {
        self.request_setup_with_timeout(method, params, REQUEST_TIMEOUT)
            .await
    }

    async fn request_setup_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CodexRpcError> {
        match self.origin_tracker() {
            Some(origin) => {
                self.rpc
                    .request_with_admission_timeout(method, params, timeout, |submit| {
                        origin.admit_setup(submit)
                    })
                    .await
            }
            None => self.rpc.request_with_timeout(method, params, timeout).await,
        }
    }

    async fn request_reconcile_with_timeout(
        &self,
        thread_id: Option<&str>,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CodexRpcError> {
        match self.origin_tracker() {
            Some(origin) => {
                self.rpc
                    .request_with_admission_timeout(method, params, timeout, |submit| {
                        origin.admit_reconcile(thread_id, submit)
                    })
                    .await
            }
            None => self.rpc.request_with_timeout(method, params, timeout).await,
        }
    }

    pub(super) async fn model_list_page(&self, params: Value) -> Result<Value, CodexRpcError> {
        self.rpc.request(method::MODEL_LIST, params).await
    }

    /// Read saved thread history without attaching, changing setup ownership, or starting a turn.
    /// Native includeTurns reads load history from the thread store even for a loaded thread;
    /// a metadata-only read can succeed before a fresh thread has materialized.
    pub async fn thread_read_saved(&self, thread_id: &str) -> Result<Value, CodexRpcError> {
        self.rpc
            .request(method::THREAD_READ, thread_read_saved_params(thread_id))
            .await
    }

    /// Read lightweight thread metadata (`thread.id`, `thread.status`) without hydrating turns.
    pub async fn thread_read_metadata(&self, thread_id: &str) -> Result<Value, CodexRpcError> {
        self.rpc
            .request(method::THREAD_READ, thread_read_metadata_params(thread_id))
            .await
    }

    /// Start a new thread and return its thread id.
    ///
    /// Sends `thread/start` with autonomous defaults. Real codex returns the id nested at
    /// `result.thread.id` (`ThreadStartResponse { thread: Thread, .. }`); we
    /// also accept a flat `result.threadId` for forward-compat.  Returns
    /// [`CodexRpcError::Decode`] when neither is present.
    pub async fn thread_start(&self) -> Result<String, CodexRpcError> {
        self.thread_start_in(None).await
    }

    /// Start a new thread rooted at `cwd` when supplied.
    ///
    /// This is used by launch paths that already know the operator's project directory. Keeping cwd
    /// in the request prevents the app-server from defaulting to the daemon's own working directory.
    pub async fn thread_start_in(&self, cwd: Option<&str>) -> Result<String, CodexRpcError> {
        self.thread_start_with_policy(cwd, CodexPolicy::Autonomous)
            .await
    }

    /// Start a new thread under `policy` (T-473: a user-owned policy sends no override).
    pub async fn thread_start_with_policy(
        &self,
        cwd: Option<&str>,
        policy: CodexPolicy,
    ) -> Result<String, CodexRpcError> {
        self.thread_start_with_config(cwd, policy, &ThreadLaunchConfig::default())
            .await
    }

    /// Start a new thread under `policy` with explicit per-thread launch overrides.
    pub async fn thread_start_with_config(
        &self,
        cwd: Option<&str>,
        policy: CodexPolicy,
        launch: &ThreadLaunchConfig,
    ) -> Result<String, CodexRpcError> {
        let result = self
            .request_setup(
                method::THREAD_START,
                thread_start_params_with_config(cwd, policy, launch),
            )
            .await?;
        let thread = thread_id_from_result(&result).ok_or_else(|| {
            CodexRpcError::Decode(format!("thread/start response missing thread.id: {result}"))
        })?;
        self.remember_attached(&thread);
        if self
            .origin_tracker()
            .is_some_and(|origin| !origin.observe_setup_model(&thread, &result))
        {
            return Err(CodexRpcError::Closed);
        }
        Ok(thread)
    }

    /// Resume an existing thread.
    ///
    /// Sends `thread/resume {threadId}` and returns the raw result value.
    pub async fn thread_resume(&self, thread_id: &str) -> Result<Value, CodexRpcError> {
        self.thread_resume_in(thread_id, None).await
    }

    /// Resume an existing thread, optionally overriding its working directory.
    ///
    /// Explicit Codex resume launches need this override on the first app-server resume request.
    /// Passing only `-C` to the later TUI attach is too late once the bridge has already loaded the
    /// thread with its rollout-stored cwd.
    pub async fn thread_resume_in(
        &self,
        thread_id: &str,
        cwd: Option<&str>,
    ) -> Result<Value, CodexRpcError> {
        self.thread_resume_with_policy(thread_id, cwd, CodexPolicy::Autonomous)
            .await
    }

    /// Resume an existing thread under `policy`; resume carries the same policy as start.
    pub async fn thread_resume_with_policy(
        &self,
        thread_id: &str,
        cwd: Option<&str>,
        policy: CodexPolicy,
    ) -> Result<Value, CodexRpcError> {
        self.thread_resume_with_policy_timeout(thread_id, cwd, policy, REQUEST_TIMEOUT)
            .await
    }

    /// Resume an existing thread under `policy` with an explicit RPC timeout (used to give large
    /// persisted rollouts an adaptive replay budget without raising the default for small threads).
    pub async fn thread_resume_with_policy_timeout(
        &self,
        thread_id: &str,
        cwd: Option<&str>,
        policy: CodexPolicy,
        timeout: Duration,
    ) -> Result<Value, CodexRpcError> {
        self.thread_resume_with_config_timeout(
            thread_id,
            cwd,
            policy,
            &ThreadLaunchConfig::default(),
            timeout,
        )
        .await
    }

    /// Resume an existing thread under `policy` with explicit per-thread launch overrides and an
    /// explicit RPC timeout.
    pub async fn thread_resume_with_config_timeout(
        &self,
        thread_id: &str,
        cwd: Option<&str>,
        policy: CodexPolicy,
        launch: &ThreadLaunchConfig,
        timeout: Duration,
    ) -> Result<Value, CodexRpcError> {
        let result = self
            .request_reconcile_with_timeout(
                Some(thread_id),
                method::THREAD_RESUME,
                thread_resume_params_with_config(thread_id, cwd, policy, launch),
                timeout,
            )
            .await?;
        self.remember_attached(thread_id);
        if self
            .origin_tracker()
            .is_some_and(|origin| !origin.observe_reconcile_model(thread_id, &result))
        {
            return Err(CodexRpcError::Closed);
        }
        Ok(result)
    }

    /// List thread IDs currently loaded in this `codex app-server` process (`thread/loaded/list`).
    ///
    /// Returns [`LoadedThreadInventory::Complete`] only when pagination reaches a terminal page
    /// with valid entries and no `nextCursor`. Unsupported `-32601`, malformed shapes, repeated
    /// cursors, or 64-page truncation return [`LoadedThreadInventory::Incomplete`] so callers
    /// never mistake an incomplete traversal for proof of a cold thread.
    pub async fn thread_loaded_list(&self) -> Result<LoadedThreadInventory, CodexRpcError> {
        let mut loaded = Vec::new();
        let mut seen_cursors = std::collections::HashSet::new();
        let mut cursor: Option<String> = None;
        for page in 0..THREAD_LOADED_LIST_MAX_PAGES {
            let result = match self
                .request_reconcile_with_timeout(
                    None,
                    method::THREAD_LOADED_LIST,
                    thread_loaded_list_params(cursor.as_deref()),
                    REQUEST_TIMEOUT,
                )
                .await
            {
                Ok(result) => result,
                Err(CodexRpcError::Rpc { code: -32601, .. }) => {
                    return Ok(LoadedThreadInventory::Incomplete {
                        observed: loaded,
                        reason: LoadedThreadInventoryUncertainty::UnsupportedMethod,
                    });
                }
                Err(err) => return Err(err),
            };
            let Some(entries) = result.get("data").and_then(Value::as_array) else {
                return Ok(LoadedThreadInventory::Incomplete {
                    observed: loaded,
                    reason: LoadedThreadInventoryUncertainty::MalformedResponse,
                });
            };
            for entry in entries {
                if let Some(id) = entry.as_str().filter(|s| !s.is_empty()) {
                    loaded.push(id.to_string());
                } else if let Some(id) = entry
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    loaded.push(id.to_string());
                } else {
                    return Ok(LoadedThreadInventory::Incomplete {
                        observed: loaded,
                        reason: LoadedThreadInventoryUncertainty::MalformedResponse,
                    });
                }
            }
            match result.get("nextCursor") {
                None | Some(Value::Null) => return Ok(LoadedThreadInventory::Complete(loaded)),
                Some(Value::String(next)) if next.is_empty() => {
                    return Ok(LoadedThreadInventory::Complete(loaded));
                }
                Some(Value::String(next)) => {
                    if !seen_cursors.insert(next.clone()) {
                        return Ok(LoadedThreadInventory::Incomplete {
                            observed: loaded,
                            reason: LoadedThreadInventoryUncertainty::RepeatedCursor,
                        });
                    }
                    if page + 1 == THREAD_LOADED_LIST_MAX_PAGES {
                        return Ok(LoadedThreadInventory::Incomplete {
                            observed: loaded,
                            reason: LoadedThreadInventoryUncertainty::PageCapExceeded,
                        });
                    }
                    cursor = Some(next.clone());
                }
                Some(_) => {
                    return Ok(LoadedThreadInventory::Incomplete {
                        observed: loaded,
                        reason: LoadedThreadInventoryUncertainty::MalformedResponse,
                    });
                }
            }
        }
        Ok(LoadedThreadInventory::Incomplete {
            observed: loaded,
            reason: LoadedThreadInventoryUncertainty::PageCapExceeded,
        })
    }

    /// Archive a thread (`thread/archive`), unloading it from the app-server's in-memory loaded
    /// thread table without deleting its rollout file.
    pub async fn thread_archive(&self, thread_id: &str) -> Result<Value, CodexRpcError> {
        self.request_reconcile_with_timeout(
            Some(thread_id),
            method::THREAD_ARCHIVE,
            thread_archive_params(thread_id),
            REQUEST_TIMEOUT,
        )
        .await
    }

    /// Bounded timeout for archive restoration `thread/unarchive` (T-1285).
    /// Defaults to 15s (half of `REQUEST_TIMEOUT`) so a hung unarchive for an already-live
    /// rollout settles promptly instead of stalling resume indefinitely; tests may override via
    /// `NEXUS_CODEX_RESTORATION_UNARCHIVE_TIMEOUT_MS` (clamped to 100ms..=60s).
    pub(super) fn restoration_unarchive_timeout() -> Duration {
        const DEFAULT_SECS: u64 = 15;
        if let Ok(raw) = std::env::var("NEXUS_CODEX_RESTORATION_UNARCHIVE_TIMEOUT_MS") {
            if let Ok(ms) = raw.trim().parse::<u64>() {
                return Duration::from_millis(ms.clamp(100, 60_000));
            }
        }
        Duration::from_secs(DEFAULT_SECS)
    }

    /// Unarchive a thread (`thread/unarchive`) so it returns to active rollout history ready for a
    /// cold `thread/resume` that applies per-thread `config` overrides.
    pub async fn thread_unarchive(&self, thread_id: &str) -> Result<Value, CodexRpcError> {
        self.request_reconcile_with_timeout(
            Some(thread_id),
            method::THREAD_UNARCHIVE,
            thread_unarchive_params(thread_id),
            Self::restoration_unarchive_timeout(),
        )
        .await
    }

    /// Runtime-owned restoration `thread/unarchive` after a dispatched `thread/archive` (T-997 R3).
    ///
    /// Unlike initial setup RPCs, restoring a thread that was already archived by this runtime
    /// must still execute even after the originating binding attempt's owner has been revoked.
    pub(super) async fn thread_unarchive_restoration(
        &self,
        thread_id: &str,
    ) -> Result<Value, CodexRpcError> {
        self.rpc
            .request_with_timeout(
                method::THREAD_UNARCHIVE,
                thread_unarchive_params(thread_id),
                Self::restoration_unarchive_timeout(),
            )
            .await
    }

    /// Submit a user turn to an existing thread.
    ///
    /// Sends `turn/start {threadId, input:[{type:"text", text}]}`. The server may emit turn
    /// notifications before or after the `turn/start` response, so callers that need the stream
    /// must take the [`notifications`][Self::notifications] receiver **before** calling this
    /// method.
    pub async fn turn_start(&self, thread_id: &str, text: &str) -> Result<(), CodexRpcError> {
        self.turn_start_id(thread_id, text).await?;
        Ok(())
    }

    /// Submit a user turn and return its turn id (`result.turn.id`).
    ///
    /// Like [`turn_start`][Self::turn_start] but returns the turn id so the caller can
    /// [`turn_interrupt`][Self::turn_interrupt] it — used for the warmup turn that only exists to
    /// materialize the thread's rollout (so the human TUI can resume) and should not actually run.
    pub async fn turn_start_id(
        &self,
        thread_id: &str,
        text: &str,
    ) -> Result<Option<String>, CodexRpcError> {
        let result = self
            .request_mutation(method::TURN_START, turn_start_params(thread_id, text))
            .await?;
        Ok(result["turn"]["id"].as_str().map(str::to_owned))
    }

    /// Called only by the three transport entry points holding the binding's start lock.
    pub(super) async fn turn_start_queued(
        &self,
        tracker: &CodexTurnTracker,
        thread: &str,
        text: &str,
    ) -> Result<QueuedNativeStart, CodexRpcError> {
        let mut receipt = ModelStartReceipt {
            tracker,
            thread,
            admitted: None,
            queued_admitted: false,
        };
        let params = turn_start_params(thread, text);
        let result = self
            .rpc
            .request_prepared(method::TURN_START, |submit| {
                receipt.admitted = tracker.admit_queued_start(thread, params, submit)?;
                receipt.queued_admitted = true;
                Ok(())
            })
            .await
            .map(|result| {
                result["turn"]["id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned)
            });
        let selected = receipt.admitted.clone();
        receipt.finish(&result);
        let configured_readback = if let (Some(request), Ok(Some(turn))) = (selected, &result) {
            tracker.capture_configured_readback(thread, &request, turn)
        } else {
            None
        };
        result.map(|native_turn_id| QueuedNativeStart {
            native_turn_id,
            configured_readback,
        })
    }

    /// Best-effort metadata work starts only after the transport has recorded
    /// native active-turn and input ownership. Cancellation cannot erase that
    /// acceptance, and this method never submits or replays a user turn.
    pub(super) async fn read_queued_configuration(
        &self,
        tracker: &CodexTurnTracker,
        thread: &str,
        snapshot: Option<super::model_switch::ConfiguredReadback>,
    ) {
        let Some(snapshot) = snapshot else {
            return;
        };
        let read = self.rpc.request_with_admission(
            method::THREAD_READ,
            serde_json::json!({"threadId": thread, "includeTurns": false}),
            |submit| tracker.admit_configured_readback(thread, &snapshot, submit),
        );
        let outcome = tokio::select! {
            _ = tracker.revoked() => None,
            result = tokio::time::timeout(std::time::Duration::from_secs(2), read) => result.ok().and_then(Result::ok),
        };
        tracker.finish_configured_readback(thread, &snapshot, outcome.as_ref());
    }

    /// Append input to the active regular turn and return the native turn id that accepted it.
    ///
    /// Codex rejects a missing active turn, an expected-id mismatch, and non-steerable review or
    /// compaction turns as JSON-RPC errors; callers decide whether a race warrants one retry or a
    /// fresh `turn/start` fallback.
    pub async fn turn_steer_id(
        &self,
        thread_id: &str,
        expected_turn_id: &str,
        text: &str,
    ) -> Result<String, CodexRpcError> {
        let result = self
            .request_mutation(
                method::TURN_STEER,
                turn_steer_params(thread_id, text, expected_turn_id),
            )
            .await?;
        result["turnId"].as_str().map(str::to_owned).ok_or_else(|| {
            CodexRpcError::Decode(format!("turn/steer response missing turnId: {result}"))
        })
    }

    /// Start native context compaction for a thread.
    ///
    /// Sends `thread/compact/start {threadId}` — the same operation the codex
    /// TUI's `/compact` performs. The server acks the request and emits a
    /// `thread/compacted` notification when done.
    pub async fn thread_compact_start(&self, thread_id: &str) -> Result<(), CodexRpcError> {
        self.request_mutation(
            method::THREAD_COMPACT_START,
            thread_compact_params(thread_id),
        )
        .await?;
        Ok(())
    }

    /// Non-destructively fork a Codex thread up to an optional `last_turn_id` (T-529).
    ///
    /// Sends `thread/fork { threadId, lastTurnId? }` and returns the newly minted `threadId`,
    /// leaving the original thread untouched and resumable.
    pub async fn thread_fork(
        &self,
        thread_id: &str,
        last_turn_id: Option<&str>,
    ) -> Result<String, CodexRpcError> {
        let result = self
            .request_mutation(
                method::THREAD_FORK,
                thread_fork_params(thread_id, last_turn_id),
            )
            .await?;
        thread_id_from_result(&result).ok_or_else(|| {
            CodexRpcError::Decode(format!("thread/fork response missing thread.id: {result}"))
        })
    }

    /// Interrupt a running turn.
    ///
    /// Sends `turn/interrupt {threadId, turnId}`.
    pub async fn turn_interrupt(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<(), CodexRpcError> {
        let params = turn_interrupt_params(thread_id, turn_id);
        match self.origin_tracker() {
            Some(origin) => {
                self.rpc
                    .request_with_admission(method::TURN_INTERRUPT, params, |submit| {
                        origin.admit_interrupt(thread_id, turn_id, submit)
                    })
                    .await?;
            }
            None => {
                self.rpc.request(method::TURN_INTERRUPT, params).await?;
            }
        }
        Ok(())
    }

    /// Consume the unbounded receiver for server→client notifications and
    /// server→client requests.
    ///
    /// Delegates directly to [`JsonRpc::notifications`].  May only be called
    /// once; panics on a second call (same contract as `JsonRpc::notifications`).
    pub fn notifications(&self) -> UnboundedReceiver<Notification> {
        self.rpc.notifications()
    }

    /// Send a response to a server→client request identified by `id`.
    ///
    /// Delegates directly to [`JsonRpc::respond`].  Used by the forwarder to
    /// reply to approval requests without exposing `rpc` publicly.
    pub async fn respond(
        &self,
        id: serde_json::Value,
        result: serde_json::Value,
    ) -> Result<(), CodexRpcError> {
        self.rpc.respond(id, result).await
    }

    pub(super) async fn respond_with_admission(
        &self,
        id: serde_json::Value,
        result: serde_json::Value,
        admit: impl FnOnce(&mut dyn FnMut() -> Result<(), CodexRpcError>) -> Result<(), CodexRpcError>,
    ) -> Result<(), CodexRpcError> {
        self.rpc.respond_with_admission(id, result, admit).await
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "test-stream"))]
impl CodexAppServerClient {
    #[doc(hidden)]
    pub async fn from_test_stream(stream: tokio::io::DuplexStream) -> Self {
        Self {
            rpc: JsonRpc::from_test_stream(stream).await,
            native_settings: false,
            raw_turns: Mutex::new(None),
            origin: Mutex::new(None),
            attached: Mutex::new(Vec::new()),
            peer_process: None,
        }
    }

    #[doc(hidden)]
    pub async fn hold_writer(&self) -> impl Drop + '_ {
        self.rpc.hold_writer().await
    }
}

#[cfg(test)]
#[path = "../../tests/unit/app_server_client.rs"]
mod tests;
