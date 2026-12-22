use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus_contracts::InputHealth;
use nexus_mux::{
    ClientRole, MuxClient, MuxHello, MuxInitialSnapshot, MuxManifest, MuxStreamEvent,
    SpawnMuxRequest,
};
use tokio::sync::{broadcast, mpsc, Notify};

use crate::{
    bracketed_paste, HarnessInput, HumanInputSnapshot, HumanInputTracker, LosslessChunk,
    LosslessConsumerEpoch, LosslessEpochAttachment, PendingAutomatedWrite, PtyError,
    TerminalAttachment, TerminalBackend, TerminalSnapshot, TerminalWriter, WaitingDeliveryNotice,
};

const BROADCAST_CAP: usize = 4096;
const LOSSLESS_SINK_CAP: usize = 4096;
const MAX_PRE_ATTACH_BACKLOG_BYTES: usize = 4 * 1024 * 1024;
const COALESCE_CHUNK_BYTES: usize = 64 * 1024;

/// Live client-side handle to a per-agent `nexus mux-host` process.
///
/// Implements [`TerminalWriter`], [`TerminalBackend`], and [`HarnessInput`]. Dropping or
/// calling [`MuxHarness::detach`] closes only the daemon's connection while leaving the
/// detached `mux-host` process, PTY master FD, authoritative VT screen, and agent child
/// running untouched with the exact same PID.
#[derive(Clone)]
pub struct MuxHarness {
    inner: Arc<MuxHarnessInner>,
}

struct LosslessSink {
    tx: mpsc::Sender<Vec<u8>>,
    awaiting_snapshot: bool,
}

struct EpochLosslessSink {
    tx: mpsc::Sender<LosslessChunk>,
    epoch: Arc<LosslessConsumerEpoch>,
    awaiting_snapshot: bool,
}

struct StreamMirrorState {
    stream_epoch: u64,
    snapshot_bytes: Option<Vec<u8>>,
    snapshot_seq: u64,
    last_seq: u64,
    last_viewer_seq: u64,
    retained_deltas: Vec<Vec<u8>>,
    retained_bytes: usize,
    backlog_overflowed: bool,
    attached_once: bool,
    reconnecting: bool,
    resnapshot_requested: bool,
    sinks: Vec<LosslessSink>,
    epoch_sinks: Vec<EpochLosslessSink>,
}

struct MuxHarnessInner {
    manifest: MuxManifest,
    nexus_home: PathBuf,
    initial_child_pid: Option<u32>,
    client: Mutex<Option<MuxClient>>,
    child_pid: AtomicU32,
    alive: AtomicBool,
    last_exit_code: Mutex<Option<Option<i32>>>,
    coherent: AtomicBool,
    detached: AtomicBool,
    killed: AtomicBool,
    size: Mutex<(u16, u16)>,
    size_tx: broadcast::Sender<(u16, u16)>,
    out_tx: broadcast::Sender<Vec<u8>>,
    stream_state: Mutex<StreamMirrorState>,
    resnapshot_notify: Notify,
    human_input: Arc<HumanInputTracker>,
    waiting_delivery_notice: Arc<WaitingDeliveryNotice>,
    logged_legacy_v1_delivery: AtomicBool,
}

fn pty_error_from_mux(err: nexus_mux::MuxError) -> PtyError {
    match err {
        nexus_mux::MuxError::HostAlreadyRunning {
            session_id,
            socket_path,
        } => PtyError::HostAlreadyRunning(format!(
            "mux host already running for session {session_id} at {socket_path}"
        )),
        other => PtyError::Spawn(other.to_string()),
    }
}

impl MuxHarness {
    /// Spawn a new detached `nexus mux-host` process and attach as `ClientRole::Daemon`.
    pub async fn spawn(req: SpawnMuxRequest) -> Result<Self, PtyError> {
        let nexus_home = req.nexus_home.clone();
        let (manifest, client, hello, snapshot, events) =
            nexus_mux::spawn_detached_mux_host(req)
                .await
                .map_err(pty_error_from_mux)?;
        Ok(Self::from_connected(
            nexus_home, manifest, client, hello, snapshot, events,
        ))
    }

    /// Run `nexus_mux::run_mux_host` inside a local Tokio task while preserving
    /// [`PtyError::HostAlreadyRunning`] on active-owner conflicts.
    pub async fn spawn_in_process_checked(
        config: nexus_mux::MuxHostConfig,
    ) -> Result<Self, PtyError> {
        Self::spawn_in_process_checked_with_pump_pause_for_test(
            config,
            nexus_mux::host::MuxHostTestHooks::default(),
            None,
        )
        .await
    }

    /// Run `nexus_mux::run_mux_host` inside a local Tokio task (used when running inside
    /// `cargo test` binaries where no standalone `nexus` executable is present on disk).
    pub async fn spawn_in_process(config: nexus_mux::MuxHostConfig) -> Result<Self, String> {
        Self::spawn_in_process_checked(config)
            .await
            .map_err(|e| e.to_string())
    }

    #[doc(hidden)]
    pub async fn spawn_in_process_with_hooks_for_test(
        config: nexus_mux::MuxHostConfig,
        hooks: nexus_mux::host::MuxHostTestHooks,
    ) -> Result<Self, String> {
        Self::spawn_in_process_with_pump_pause_for_test(config, hooks, None).await
    }

    #[doc(hidden)]
    pub async fn spawn_in_process_with_pump_pause_for_test(
        config: nexus_mux::MuxHostConfig,
        hooks: nexus_mux::host::MuxHostTestHooks,
        pause_event_pump: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<Self, String> {
        Self::spawn_in_process_checked_with_pump_pause_for_test(config, hooks, pause_event_pump)
            .await
            .map_err(|e| e.to_string())
    }

    async fn spawn_in_process_checked_with_pump_pause_for_test(
        config: nexus_mux::MuxHostConfig,
        hooks: nexus_mux::host::MuxHostTestHooks,
        pause_event_pump: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<Self, PtyError> {
        match nexus_mux::probe_socket_owner(&config.socket_path) {
            nexus_mux::SocketOwnerProbe::NoListener => {}
            nexus_mux::SocketOwnerProbe::ActiveListener
            | nexus_mux::SocketOwnerProbe::Indeterminate(_) => {
                return Err(pty_error_from_mux(nexus_mux::MuxError::HostAlreadyRunning {
                    session_id: config.session_id.clone(),
                    socket_path: config.socket_path.clone(),
                }));
            }
        }
        let nexus_home = config.nexus_home.clone();
        let session_id = config.session_id.clone();
        let token = config.token.clone();
        let socket_path = config.socket_path.clone();
        tokio::spawn(async move {
            let _ = nexus_mux::host::run_mux_host_with_hooks_for_test(config, hooks).await;
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut last_err = String::from("waiting for in-process mux-host");
        while std::time::Instant::now() < deadline {
            if let Ok(Some(manifest)) = nexus_mux::read_manifest(&nexus_home, &session_id) {
                if manifest.token == token {
                    match MuxClient::connect(&socket_path, &token, ClientRole::Daemon).await {
                        Ok((client, hello, snapshot, events)) => {
                            return Ok(Self::from_connected_with_pause(
                                nexus_home,
                                manifest,
                                client,
                                hello,
                                snapshot,
                                events,
                                pause_event_pump,
                            ));
                        }
                        Err(e) => last_err = e.to_string(),
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Err(PtyError::Spawn(format!(
            "timed out waiting for in-process mux-host readiness: {last_err}"
        )))
    }

    /// Best-effort diagnostic rendering of the last captured mux snapshot and deltas
    /// (for post-exit error reporting when the child exited before a screen model attached).
    pub fn last_screen_text(&self) -> String {
        let state = self.inner.stream_state.lock().unwrap();
        let (cols, rows) = *self.inner.size.lock().unwrap();
        let mut screen = nexus_mux::MuxScreen::new(cols, rows, 0);
        if let Some(ref bytes) = state.snapshot_bytes {
            let _ = screen.feed(bytes);
        }
        for delta in &state.retained_deltas {
            let _ = screen.feed(delta);
        }
        screen.full_text()
    }

    /// Adopt an already-running `nexus mux-host` process from `<nexus_home>/mux/`.
    pub async fn adopt(nexus_home: &Path, session_id: &str) -> Result<Self, String> {
        let (manifest, client, hello, snapshot, events) =
            MuxClient::adopt(nexus_home, session_id, ClientRole::Daemon)
                .await
                .map_err(|e| e.to_string())?;
        if !hello.child_alive {
            return Err(format!("mux session {session_id} child is no longer alive"));
        }
        Ok(Self::from_connected(
            nexus_home.to_path_buf(),
            manifest,
            client,
            hello,
            snapshot,
            events,
        ))
    }

    #[doc(hidden)]
    pub fn from_connected_for_test(
        nexus_home: PathBuf,
        manifest: MuxManifest,
        client: MuxClient,
        hello: MuxHello,
        snapshot: MuxInitialSnapshot,
        events: mpsc::Receiver<MuxStreamEvent>,
    ) -> Self {
        Self::from_connected(nexus_home, manifest, client, hello, snapshot, events)
    }

    #[doc(hidden)]
    pub fn from_connected_with_pump_pause_for_test(
        nexus_home: PathBuf,
        manifest: MuxManifest,
        client: MuxClient,
        hello: MuxHello,
        snapshot: MuxInitialSnapshot,
        events: mpsc::Receiver<MuxStreamEvent>,
        pause_event_pump: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Self {
        Self::from_connected_with_pause(
            nexus_home,
            manifest,
            client,
            hello,
            snapshot,
            events,
            pause_event_pump,
        )
    }

    fn from_connected(
        nexus_home: PathBuf,
        manifest: MuxManifest,
        client: MuxClient,
        hello: MuxHello,
        snapshot: MuxInitialSnapshot,
        events: mpsc::Receiver<MuxStreamEvent>,
    ) -> Self {
        Self::from_connected_with_pause(
            nexus_home, manifest, client, hello, snapshot, events, None,
        )
    }

    fn from_connected_with_pause(
        nexus_home: PathBuf,
        manifest: MuxManifest,
        client: MuxClient,
        hello: MuxHello,
        snapshot: MuxInitialSnapshot,
        events: mpsc::Receiver<MuxStreamEvent>,
        pause_event_pump: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Self {
        let (out_tx, _) = broadcast::channel(BROADCAST_CAP);
        let (size_tx, _) = broadcast::channel(16);
        let initial_bytes = (!snapshot.bytes.is_empty()).then_some(snapshot.bytes);
        let human_input = Arc::new(HumanInputTracker::default());
        // Apply initial viewer watermark before any lossless Seed or coherent screen is exposed.
        human_input.advance_to_watermark(snapshot.viewer_input_seq, snapshot.viewer_key_seq);
        let inner = Arc::new(MuxHarnessInner {
            manifest,
            nexus_home,
            initial_child_pid: hello.child_pid,
            client: Mutex::new(Some(client)),
            child_pid: AtomicU32::new(hello.child_pid.unwrap_or(0)),
            alive: AtomicBool::new(hello.child_alive),
            last_exit_code: Mutex::new(None),
            coherent: AtomicBool::new(hello.child_alive),
            detached: AtomicBool::new(false),
            killed: AtomicBool::new(false),
            size: Mutex::new((hello.cols, hello.rows)),
            size_tx,
            out_tx,
            stream_state: Mutex::new(StreamMirrorState {
                stream_epoch: 1,
                snapshot_bytes: initial_bytes,
                snapshot_seq: snapshot.seq,
                last_seq: snapshot.seq,
                last_viewer_seq: snapshot.viewer_input_seq,
                retained_deltas: Vec::new(),
                retained_bytes: 0,
                backlog_overflowed: false,
                attached_once: false,
                reconnecting: false,
                resnapshot_requested: false,
                sinks: Vec::new(),
                epoch_sinks: Vec::new(),
            }),
            resnapshot_notify: Notify::new(),
            human_input,
            waiting_delivery_notice: Arc::new(WaitingDeliveryNotice::default()),
            logged_legacy_v1_delivery: AtomicBool::new(false),
        });

        let pump_inner = inner.clone();
        tokio::spawn(async move {
            run_event_pump(pump_inner, events, pause_event_pump).await;
        });

        Self { inner }
    }

    pub fn manifest(&self) -> &MuxManifest {
        &self.inner.manifest
    }

    pub fn session_id(&self) -> &str {
        &self.inner.manifest.session_id
    }

    pub fn child_pid(&self) -> Option<u32> {
        let pid = self.inner.child_pid.load(Ordering::Acquire);
        (pid > 0).then_some(pid)
    }

    pub fn host_pid(&self) -> u32 {
        self.inner.manifest.pid
    }

    pub fn is_alive(&self) -> bool {
        self.inner.alive.load(Ordering::Acquire)
    }

    /// Exit code reported by `mux-host` when the child process exited:
    /// - `None`: no `MuxStreamEvent::Exit` observed yet
    /// - `Some(Some(code))`: exited with status `code`
    /// - `Some(None)`: exited without a numeric code (e.g. terminated by signal)
    pub fn last_exit_code(&self) -> Option<Option<i32>> {
        *self.inner.last_exit_code.lock().unwrap()
    }

    #[doc(hidden)]
    pub fn is_coherent(&self) -> bool {
        self.inner.coherent.load(Ordering::Acquire)
    }

    #[doc(hidden)]
    pub fn is_killed(&self) -> bool {
        self.inner.killed.load(Ordering::Acquire)
    }

    pub fn output(&self) -> broadcast::Receiver<Vec<u8>> {
        self.inner.out_tx.subscribe()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Vec<u8>> {
        self.output()
    }

    pub fn write(&self, bytes: &[u8]) -> Result<(), String> {
        self.write_bytes(bytes)
    }

    /// Perform an automated write fenced atomically at `mux-host` against `expected_mux_viewer_seq`.
    pub async fn write_automated_fenced(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> Result<(), PtyError> {
        self.begin_automated_fenced_write(bytes, expected_mux_viewer_seq)
            .wait()
            .await
    }

    /// Perform an ordinary prompt-delivery write fenced against `expected_mux_viewer_seq`.
    ///
    /// Uses host-side `FencedInput` on `mux v2` without legacy fallback, and routes ordinary
    /// daemon-fenced deliveries over `ClientFrame::Input` only on adopted legacy `mux v1` hosts.
    pub async fn write_automated_delivery(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> Result<(), PtyError> {
        self.begin_automated_delivery_write(bytes, expected_mux_viewer_seq)
            .wait()
            .await
    }

    /// Whether the connected `mux-host` supports host-fenced automated writes (protocol v2).
    pub fn supports_fenced_input(&self) -> bool {
        self.inner
            .client
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(MuxClient::supports_fenced_input)
    }

    /// Non-destructive detach for daemon shutdown: closes only the daemon's client
    /// connection while `mux-host` and the child process continue running untouched.
    pub fn detach(&self) {
        self.inner.detached.store(true, Ordering::Release);
        let _ = self.inner.client.lock().unwrap().take();
        self.inner.resnapshot_notify.notify_one();
    }

    /// Dispatch a destructive termination (`Kill`) request to the remote `mux-host`.
    ///
    /// Returning `Ok(())` confirms only that the `Kill` frame was queued on the outbound
    /// client channel; actual child termination is observed asynchronously via
    /// [`MuxStreamEvent::Exit`] (or host disconnect), which transitions [`Self::is_alive`]
    /// to `false`. If dispatch fails (disconnected, full, or closed channel), this returns
    /// `Err` without mutating `killed`, `alive`, or `coherent` so callers can inspect
    /// ownership or retry.
    pub fn kill(&self) -> Result<(), String> {
        let client = self
            .inner
            .client
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "mux client disconnected; kill request not dispatched".to_owned())?;
        client
            .try_kill()
            .map_err(|e| format!("failed to dispatch mux kill request: {e}"))?;
        self.inner.killed.store(true, Ordering::Release);
        self.inner.coherent.store(false, Ordering::Release);
        Ok(())
    }

    /// Dispatch a destructive termination (`Kill`) request to `mux-host` and keep the client
    /// connection alive until `mux-host` observes exit (`!self.is_alive()`) or `timeout` elapses.
    ///
    /// Calling [`Self::kill`] and immediately dropping the handle aborts the client writer task
    /// before `ClientFrame::Kill` is flushed to the Unix socket; awaiting exit here ensures the
    /// frame reaches `mux-host` and the owned process actually terminates.
    pub async fn kill_and_wait(&self, timeout: Duration) -> Result<(), String> {
        let client = self
            .inner
            .client
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "mux client disconnected; kill request not dispatched".to_owned())?;
        client
            .kill()
            .await
            .map_err(|e| format!("failed to dispatch mux kill request: {e}"))?;
        self.inner.killed.store(true, Ordering::Release);
        self.inner.coherent.store(false, Ordering::Release);
        let deadline = tokio::time::Instant::now() + timeout;
        while self.inner.alive.load(Ordering::Acquire) {
            if tokio::time::Instant::now() >= deadline {
                return Err("timed out waiting for mux-host exit after kill".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(client);
        Ok(())
    }

    pub fn check_input_health(&self) -> InputHealth {
        if self.inner.alive.load(Ordering::Acquire)
            && !self.inner.killed.load(Ordering::Acquire)
            && self.inner.client.lock().unwrap().is_some()
        {
            InputHealth::Healthy
        } else {
            InputHealth::Dead
        }
    }
}

fn invalidate_epoch_sinks_locked(state: &mut StreamMirrorState) {
    state.stream_epoch = state.stream_epoch.saturating_add(1);
    let epoch = state.stream_epoch;
    for sink in &mut state.epoch_sinks {
        sink.epoch.require_epoch(epoch);
        sink.awaiting_snapshot = true;
    }
}

fn retire_handle(inner: &MuxHarnessInner) {
    inner.alive.store(false, Ordering::Release);
    inner.coherent.store(false, Ordering::Release);
    let _ = inner.client.lock().unwrap().take();
    let mut state = inner.stream_state.lock().unwrap();
    state.reconnecting = false;
    state.resnapshot_requested = false;
    state.sinks.clear();
    for sink in state.epoch_sinks.drain(..) {
        sink.epoch.retire();
    }
}

async fn run_event_pump(
    inner: Arc<MuxHarnessInner>,
    mut events: mpsc::Receiver<MuxStreamEvent>,
    mut pause_event_pump: Option<tokio::sync::watch::Receiver<bool>>,
) {
    loop {
        let mut need_reconnect = false;
        loop {
            if let Some(ref mut pause_rx) = pause_event_pump {
                let mut pause_closed = false;
                while *pause_rx.borrow_and_update() {
                    if inner.detached.load(Ordering::Acquire) || inner.killed.load(Ordering::Acquire)
                    {
                        retire_handle(&inner);
                        return;
                    }
                    if pause_rx.changed().await.is_err() {
                        pause_closed = true;
                        break;
                    }
                }
                if pause_closed {
                    pause_event_pump = None;
                }
            }
            let ev = tokio::select! {
                biased;
                _ = inner.resnapshot_notify.notified() => {
                    let should_reconnect = {
                        let mut state = inner.stream_state.lock().unwrap();
                        let requested = std::mem::take(&mut state.resnapshot_requested);
                        if requested {
                            inner.coherent.store(false, Ordering::Release);
                            invalidate_epoch_sinks_locked(&mut state);
                        }
                        requested
                    };
                    if should_reconnect {
                        need_reconnect = true;
                        break;
                    }
                    continue;
                }
                changed = async {
                    match pause_event_pump.as_mut() {
                        Some(rx) => rx.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if changed.is_err() {
                        pause_event_pump = None;
                    }
                    continue;
                }
                maybe_ev = events.recv() => match maybe_ev {
                    Some(ev) => ev,
                    None => break,
                }
            };
            match ev {
                MuxStreamEvent::Output { seq, bytes } => {
                    let mut state = inner.stream_state.lock().unwrap();
                    let expected = state.last_seq.saturating_add(1);
                    if seq != expected {
                        tracing::warn!(
                            session_id = %inner.manifest.session_id,
                            expected,
                            got = seq,
                            "mux output sequence discontinuity; reconnecting for atomic resnapshot"
                        );
                        inner.coherent.store(false, Ordering::Release);
                        state.sinks.clear();
                        invalidate_epoch_sinks_locked(&mut state);
                        need_reconnect = true;
                        break;
                    }
                    state.last_seq = seq;
                    if !bytes.is_empty() {
                        let _ = inner.out_tx.send(bytes.clone());
                        if state.sinks.is_empty()
                            && state.epoch_sinks.is_empty()
                            && !state.attached_once
                        {
                            if !state.backlog_overflowed {
                                if state.retained_bytes.saturating_add(bytes.len())
                                    <= MAX_PRE_ATTACH_BACKLOG_BYTES
                                {
                                    state.retained_bytes += bytes.len();
                                    state.retained_deltas.push(bytes);
                                } else {
                                    state.retained_deltas.clear();
                                    state.retained_bytes = 0;
                                    state.backlog_overflowed = true;
                                    inner.coherent.store(false, Ordering::Release);
                                }
                            }
                        } else {
                            let mut dropped_for_full = false;
                            if !state.sinks.is_empty() {
                                state.sinks.retain(|sink| {
                                    if sink.awaiting_snapshot {
                                        return true;
                                    }
                                    match sink.tx.try_send(bytes.clone()) {
                                        Ok(()) => true,
                                        Err(mpsc::error::TrySendError::Closed(_)) => false,
                                        Err(mpsc::error::TrySendError::Full(_)) => {
                                            // Drop saturated raw lossless sink so consumer detects disconnect.
                                            dropped_for_full = true;
                                            false
                                        }
                                    }
                                });
                            }
                            if !state.epoch_sinks.is_empty() {
                                let epoch = state.stream_epoch;
                                state.epoch_sinks.retain(|sink| {
                                    if sink.awaiting_snapshot {
                                        return true;
                                    }
                                    match sink.tx.try_send(LosslessChunk::Delta {
                                        epoch,
                                        bytes: bytes.clone(),
                                    }) {
                                        Ok(()) => true,
                                        Err(mpsc::error::TrySendError::Closed(_)) => {
                                            sink.epoch.retire();
                                            false
                                        }
                                        Err(mpsc::error::TrySendError::Full(_)) => {
                                            // Immediately retire ONLY this consumer's epoch while keeping healthy peers untouched.
                                            sink.epoch.retire();
                                            dropped_for_full = true;
                                            false
                                        }
                                    }
                                });
                            }
                            if dropped_for_full
                                && state.sinks.is_empty()
                                && state.epoch_sinks.is_empty()
                            {
                                inner.coherent.store(false, Ordering::Release);
                            }
                        }
                    }
                }
                MuxStreamEvent::Resize { cols, rows } => {
                    *inner.size.lock().unwrap() = (cols, rows);
                    let _ = inner.size_tx.send((cols, rows));
                }
                MuxStreamEvent::Lagged { expected, got } => {
                    tracing::warn!(
                        session_id = %inner.manifest.session_id,
                        expected,
                        got,
                        "mux daemon stream lagged; reconnecting for atomic resnapshot"
                    );
                    inner.coherent.store(false, Ordering::Release);
                    let mut state = inner.stream_state.lock().unwrap();
                    state.sinks.clear();
                    invalidate_epoch_sinks_locked(&mut state);
                    need_reconnect = true;
                    break;
                }
                MuxStreamEvent::ViewerInput {
                    seq,
                    key_seq,
                    key_bearing,
                } => {
                    // Direct `Driver`/`Observer` viewer input is sequenced by `mux-host` before
                    // `write_pty` and before subsequent `Output`, and host queue saturation fails
                    // closed by retiring this Daemon subscriber. Async enqueue is NOT a synchronous
                    // cross-process write fence (synchronous pre-write fencing is provided by
                    // in-process `terminal_socket` `key_write_fence`, while direct mux viewers fail
                    // closed on saturation or sequence discontinuity and recover the monotonic
                    // watermark via `Snapshot` before regaining screen authority).
                    let should_advance = {
                        let mut state = inner.stream_state.lock().unwrap();
                        let expected = state.last_viewer_seq.saturating_add(1);
                        if seq > expected {
                            tracing::warn!(
                                session_id = %inner.manifest.session_id,
                                expected,
                                got = seq,
                                "mux viewer input sequence discontinuity; reconnecting for atomic resnapshot"
                            );
                            inner.coherent.store(false, Ordering::Release);
                            state.sinks.clear();
                            invalidate_epoch_sinks_locked(&mut state);
                            need_reconnect = true;
                            None
                        } else if seq <= state.last_viewer_seq {
                            Some(false)
                        } else {
                            state.last_viewer_seq = seq;
                            Some(true)
                        }
                    };
                    match should_advance {
                        None => break,
                        Some(false) => {}
                        Some(true) => {
                            inner.human_input.advance_to_watermark(seq, key_seq);
                            if key_bearing {
                                inner.human_input.touch_key_input();
                            }
                        }
                    }
                }
                MuxStreamEvent::Exit { exit_code } => {
                    *inner.last_exit_code.lock().unwrap() = Some(exit_code);
                    tracing::warn!(
                        target: "nexus::mux",
                        session_id = %inner.manifest.session_id,
                        child_pid = inner.manifest.child_pid,
                        exit_code = ?exit_code,
                        "mux host child process exited"
                    );
                    retire_handle(&inner);
                    return;
                }
                MuxStreamEvent::Error(msg) => {
                    tracing::warn!(
                        session_id = %inner.manifest.session_id,
                        error = %msg,
                        "mux host returned stream error"
                    );
                    inner.coherent.store(false, Ordering::Release);
                    let mut state = inner.stream_state.lock().unwrap();
                    state.sinks.clear();
                    invalidate_epoch_sinks_locked(&mut state);
                    need_reconnect = true;
                    break;
                }
            }
        }

        if inner.detached.load(Ordering::Acquire)
            || inner.killed.load(Ordering::Acquire)
            || !inner.alive.load(Ordering::Acquire)
        {
            retire_handle(&inner);
            return;
        }

        if !need_reconnect {
            let mut state = inner.stream_state.lock().unwrap();
            state.sinks.clear();
            invalidate_epoch_sinks_locked(&mut state);
        }

        // Attempt bounded automatic reconnect + atomic resnapshot ONLY against the exact
        // pinned host/token/session/child_pid incarnation.
        inner.coherent.store(false, Ordering::Release);
        {
            let mut state = inner.stream_state.lock().unwrap();
            state.reconnecting = true;
            state.resnapshot_requested = false;
        }
        // Drop the stale event receiver before connecting a replacement stream.
        drop(events);

        let mut reconnected = None;
        for attempt in 0..5u32 {
            if inner.detached.load(Ordering::Acquire) || inner.killed.load(Ordering::Acquire) {
                retire_handle(&inner);
                return;
            }
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(50 * u64::from(attempt))).await;
            }
            let manifest = match nexus_mux::read_manifest(
                &inner.nexus_home,
                &inner.manifest.session_id,
            ) {
                Ok(Some(m))
                    if m.session_id == inner.manifest.session_id
                        && m.token == inner.manifest.token
                        && m.pid == inner.manifest.pid
                        && m.socket_path == inner.manifest.socket_path =>
                {
                    m
                }
                Ok(_) | Err(_) => {
                    tracing::warn!(
                        session_id = %inner.manifest.session_id,
                        expected_host_pid = inner.manifest.pid,
                        "mux manifest missing or pinned identity mismatch; retiring stale handle"
                    );
                    retire_handle(&inner);
                    return;
                }
            };

            match MuxClient::connect(&manifest.socket_path, &manifest.token, ClientRole::Daemon)
                .await
            {
                Ok((client, hello, snapshot, new_events)) => {
                    if !hello.child_alive
                        || hello.session_id != inner.manifest.session_id
                        || hello.child_pid != inner.initial_child_pid
                    {
                        tracing::warn!(
                            session_id = %inner.manifest.session_id,
                            expected_child_pid = ?inner.initial_child_pid,
                            got_child_pid = ?hello.child_pid,
                            child_alive = hello.child_alive,
                            "mux reconnect handshake identity mismatch; retiring stale handle"
                        );
                        drop(client);
                        retire_handle(&inner);
                        return;
                    }
                    if inner.detached.load(Ordering::Acquire)
                        || inner.killed.load(Ordering::Acquire)
                    {
                        drop(client);
                        retire_handle(&inner);
                        return;
                    }
                    *inner.client.lock().unwrap() = Some(client);
                    *inner.size.lock().unwrap() = (hello.cols, hello.rows);
                    let _ = inner.size_tx.send((hello.cols, hello.rows));
                    // Restore the monotonic viewer-input watermark BEFORE delivering
                    // `LosslessChunk::Seed` and BEFORE restoring `inner.coherent = true`.
                    inner
                        .human_input
                        .advance_to_watermark(snapshot.viewer_input_seq, snapshot.viewer_key_seq);
                    {
                        let mut state = inner.stream_state.lock().unwrap();
                        let mut next_epoch = state.stream_epoch.saturating_add(1);
                        for sink in &state.epoch_sinks {
                            if sink.awaiting_snapshot {
                                next_epoch = next_epoch.max(sink.epoch.required_epoch());
                            }
                        }
                        state.stream_epoch = next_epoch;
                        state.snapshot_bytes =
                            (!snapshot.bytes.is_empty()).then_some(snapshot.bytes.clone());
                        state.snapshot_seq = snapshot.seq;
                        state.last_seq = snapshot.seq;
                        state.last_viewer_seq = snapshot.viewer_input_seq;
                        state.retained_deltas.clear();
                        state.retained_bytes = 0;
                        state.backlog_overflowed = false;
                        state.reconnecting = false;
                        state.resnapshot_requested = false;
                        state.sinks.retain_mut(|sink| {
                            if sink.tx.is_closed() {
                                return false;
                            }
                            if !snapshot.bytes.is_empty()
                                && sink.tx.try_send(snapshot.bytes.clone()).is_err()
                            {
                                return false;
                            }
                            sink.awaiting_snapshot = false;
                            true
                        });
                        state.epoch_sinks.retain_mut(|sink| {
                            if sink.tx.is_closed() {
                                sink.epoch.retire();
                                return false;
                            }
                            sink.epoch.require_epoch(next_epoch);
                            let seed = LosslessChunk::Seed {
                                epoch: next_epoch,
                                cols: hello.cols,
                                rows: hello.rows,
                                bytes: snapshot.bytes.clone(),
                            };
                            if sink.tx.try_send(seed).is_err() {
                                sink.epoch.retire();
                                return false;
                            }
                            sink.awaiting_snapshot = false;
                            true
                        });
                        state.attached_once =
                            !state.sinks.is_empty() || !state.epoch_sinks.is_empty();
                        inner.coherent.store(true, Ordering::Release);
                    }
                    if !snapshot.bytes.is_empty() {
                        let _ = inner.out_tx.send(snapshot.bytes);
                    }
                    reconnected = Some(new_events);
                    break;
                }
                Err(_) => continue,
            }
        }
        match reconnected {
            Some(new_events) => {
                events = new_events;
            }
            None => {
                retire_handle(&inner);
                return;
            }
        }
    }
}

impl TerminalWriter for MuxHarness {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        let client = self
            .inner
            .client
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "mux client disconnected".to_owned())?;
        client
            .try_send_input(bytes.to_vec())
            .map_err(|e| e.to_string())
    }
}

fn request_resnapshot_locked(inner: &MuxHarnessInner, state: &mut StreamMirrorState) {
    inner.coherent.store(false, Ordering::Release);
    if !state.reconnecting {
        state.resnapshot_requested = true;
        inner.resnapshot_notify.notify_one();
    }
}

fn fail_closed_overflow(
    inner: &MuxHarnessInner,
    state: &mut StreamMirrorState,
) -> Option<mpsc::Receiver<Vec<u8>>> {
    state.retained_deltas.clear();
    state.retained_bytes = 0;
    state.backlog_overflowed = true;
    request_resnapshot_locked(inner, state);
    let (_closed_tx, closed_rx) = mpsc::channel(1);
    Some(closed_rx)
}

fn fail_closed_epoch_overflow(
    inner: &MuxHarnessInner,
    state: &mut StreamMirrorState,
    epoch: Arc<LosslessConsumerEpoch>,
) -> LosslessEpochAttachment {
    epoch.retire();
    state.retained_deltas.clear();
    state.retained_bytes = 0;
    state.backlog_overflowed = true;
    request_resnapshot_locked(inner, state);
    let (_closed_tx, closed_rx) = mpsc::channel(1);
    LosslessEpochAttachment {
        rx: closed_rx,
        epoch,
    }
}

fn send_coalesced_deltas<T>(
    deltas: &[Vec<u8>],
    mut wrap: impl FnMut(Vec<u8>) -> T,
    mut send: impl FnMut(T) -> Result<(), ()>,
) -> Result<(), ()> {
    if deltas.is_empty() {
        return Ok(());
    }
    let mut chunk = Vec::new();
    for delta in deltas {
        if !chunk.is_empty() && chunk.len() + delta.len() > COALESCE_CHUNK_BYTES {
            send(wrap(std::mem::take(&mut chunk)))?;
        }
        chunk.extend_from_slice(delta);
    }
    if !chunk.is_empty() {
        send(wrap(chunk))?;
    }
    Ok(())
}

impl TerminalBackend for MuxHarness {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.inner.out_tx.subscribe(),
            writer: Arc::new(self.clone()),
        }
    }

    fn attach_lossless(&self) -> Option<mpsc::Receiver<Vec<u8>>> {
        let mut state = self.inner.stream_state.lock().unwrap();
        if !self.inner.alive.load(Ordering::Acquire) {
            let (_tx, rx) = mpsc::channel(1);
            return Some(rx);
        }
        if state.backlog_overflowed {
            request_resnapshot_locked(&self.inner, &mut state);
            let (_tx, rx) = mpsc::channel(1);
            return Some(rx);
        }

        let coherent = self.inner.coherent.load(Ordering::Acquire);
        let need_fresh_snapshot = !coherent
            || (state.attached_once
                && (state.last_seq > state.snapshot_seq || !state.retained_deltas.is_empty()));
        if need_fresh_snapshot {
            let (tx, rx) = mpsc::channel(LOSSLESS_SINK_CAP);
            state.sinks.push(LosslessSink {
                tx,
                awaiting_snapshot: true,
            });
            request_resnapshot_locked(&self.inner, &mut state);
            return Some(rx);
        }

        let (tx, rx) = mpsc::channel(LOSSLESS_SINK_CAP);
        // Seed initial snapshot bytes and any pre-attach deltas under the same lock so
        // ScreenModelBackend starts with zero missing or duplicated output.
        if let Some(seed) = state.snapshot_bytes.as_ref().filter(|b| !b.is_empty()) {
            if tx.try_send(seed.clone()).is_err() {
                return fail_closed_overflow(&self.inner, &mut state);
            }
        }

        if send_coalesced_deltas(&state.retained_deltas, |bytes| bytes, |chunk| {
            tx.try_send(chunk).map_err(|_| ())
        })
        .is_err()
        {
            return fail_closed_overflow(&self.inner, &mut state);
        }
        state.retained_deltas.clear();
        state.retained_bytes = 0;

        state.attached_once = true;
        state.sinks.push(LosslessSink {
            tx,
            awaiting_snapshot: false,
        });
        Some(rx)
    }

    fn attach_lossless_epoch(&self) -> Option<LosslessEpochAttachment> {
        let mut state = self.inner.stream_state.lock().unwrap();
        if !self.inner.alive.load(Ordering::Acquire) {
            let (_tx, rx) = mpsc::channel(1);
            let epoch = Arc::new(LosslessConsumerEpoch::new(0));
            epoch.retire();
            return Some(LosslessEpochAttachment { rx, epoch });
        }
        if state.backlog_overflowed {
            let target_epoch = state.stream_epoch.saturating_add(1);
            let epoch = Arc::new(LosslessConsumerEpoch::new(target_epoch));
            let (tx, rx) = mpsc::channel(LOSSLESS_SINK_CAP);
            state.epoch_sinks.push(EpochLosslessSink {
                tx,
                epoch: epoch.clone(),
                awaiting_snapshot: true,
            });
            request_resnapshot_locked(&self.inner, &mut state);
            return Some(LosslessEpochAttachment { rx, epoch });
        }

        let coherent = self.inner.coherent.load(Ordering::Acquire);
        let need_fresh_snapshot = !coherent
            || (state.attached_once
                && (state.last_seq > state.snapshot_seq || !state.retained_deltas.is_empty()));
        if need_fresh_snapshot {
            let target_epoch = state.stream_epoch.saturating_add(1);
            let epoch = Arc::new(LosslessConsumerEpoch::new(target_epoch));
            let (tx, rx) = mpsc::channel(LOSSLESS_SINK_CAP);
            state.epoch_sinks.push(EpochLosslessSink {
                tx,
                epoch: epoch.clone(),
                awaiting_snapshot: true,
            });
            request_resnapshot_locked(&self.inner, &mut state);
            return Some(LosslessEpochAttachment { rx, epoch });
        }

        let cur_epoch = state.stream_epoch;
        let epoch = Arc::new(LosslessConsumerEpoch::new(cur_epoch));
        let (tx, rx) = mpsc::channel(LOSSLESS_SINK_CAP);
        let (cols, rows) = *self.inner.size.lock().unwrap();
        let seed_bytes = state.snapshot_bytes.clone().unwrap_or_default();
        if tx
            .try_send(LosslessChunk::Seed {
                epoch: cur_epoch,
                cols,
                rows,
                bytes: seed_bytes,
            })
            .is_err()
        {
            return Some(fail_closed_epoch_overflow(
                &self.inner,
                &mut state,
                epoch,
            ));
        }

        if send_coalesced_deltas(
            &state.retained_deltas,
            |bytes| LosslessChunk::Delta {
                epoch: cur_epoch,
                bytes,
            },
            |chunk| tx.try_send(chunk).map_err(|_| ()),
        )
        .is_err()
        {
            return Some(fail_closed_epoch_overflow(
                &self.inner,
                &mut state,
                epoch,
            ));
        }
        state.retained_deltas.clear();
        state.retained_bytes = 0;

        state.attached_once = true;
        state.epoch_sinks.push(EpochLosslessSink {
            tx,
            epoch: epoch.clone(),
            awaiting_snapshot: false,
        });
        Some(LosslessEpochAttachment { rx, epoch })
    }

    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        let client = self
            .inner
            .client
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "mux client disconnected".to_owned())?;
        *self.inner.size.lock().unwrap() = (cols.max(2), rows.max(1));
        client.try_resize(cols, rows).map_err(|e| e.to_string())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some(*self.inner.size.lock().unwrap())
    }

    fn native_input_snapshot(&self) -> Result<Option<TerminalSnapshot>, String> {
        if !self.inner.alive.load(Ordering::Acquire) {
            return Err("mux host child exited".into());
        }
        if !self.inner.coherent.load(Ordering::Acquire) {
            return Err("mux host stream resyncing".into());
        }
        let state = self.inner.stream_state.lock().unwrap();
        if !state.epoch_sinks.is_empty()
            && !state.epoch_sinks.iter().any(|s| s.epoch.is_coherent())
        {
            return Err("mux host mirror seed pending".into());
        }
        // Coherent live stream mirrors mux-host's authoritative alacritty_terminal grid
        // directly into ScreenModelBackend without any subprocess capture-pane race.
        Ok(None)
    }

    fn subscribe_size(&self) -> Option<broadcast::Receiver<(u16, u16)>> {
        Some(self.inner.size_tx.subscribe())
    }

    fn shared_human_input(&self) -> Option<Arc<HumanInputTracker>> {
        Some(self.inner.human_input.clone())
    }

    fn record_human_input(&self) {
        let _ = self.inner.human_input.record_input();
    }

    fn record_key_input(&self) {
        self.inner.human_input.record_key_input();
    }

    fn key_input_snapshot(&self) -> Option<(u64, Option<Instant>)> {
        Some(self.inner.human_input.key_input_snapshot())
    }

    fn human_input_snapshot(&self) -> HumanInputSnapshot {
        self.inner.human_input.snapshot()
    }

    fn waiting_delivery_notices(&self) -> Option<&Arc<WaitingDeliveryNotice>> {
        Some(&self.inner.waiting_delivery_notice)
    }

    fn begin_automated_fenced_write(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> PendingAutomatedWrite {
        if !self.inner.alive.load(Ordering::Acquire) {
            return PendingAutomatedWrite::Ready(Err(PtyError::Closed));
        }
        if !self.inner.coherent.load(Ordering::Acquire) {
            return PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(
                "mux stream is not coherent".into(),
            )));
        }
        let Some(client) = self.inner.client.lock().unwrap().clone() else {
            return PendingAutomatedWrite::Ready(Err(PtyError::Closed));
        };
        if !client.supports_fenced_input() {
            return PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(format!(
                "legacy mux protocol v{} does not support fenced automated writes",
                client.protocol_version()
            ))));
        }
        let rx = match client.try_begin_fenced_input(expected_mux_viewer_seq, bytes.to_vec()) {
            Ok(rx) => rx,
            Err(err) => {
                return PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(
                    err.to_string(),
                )));
            }
        };
        let human_input = self.inner.human_input.clone();
        PendingAutomatedWrite::Async(Box::pin(async move {
            match tokio::time::timeout(Duration::from_secs(2), rx).await {
                Ok(Ok(Ok(outcome))) => {
                    if outcome.applied {
                        Ok(())
                    } else {
                        human_input.advance_to_watermark(
                            outcome.viewer_input_seq,
                            outcome.viewer_key_seq,
                        );
                        Err(PtyError::HumanInputInterrupted {
                            expected: expected_mux_viewer_seq,
                            actual: outcome.viewer_input_seq,
                        })
                    }
                }
                Ok(Ok(Err(err))) => Err(PtyError::FencedWriteRejected(err.to_string())),
                Ok(Err(_)) => Err(PtyError::Closed),
                Err(_) => Err(PtyError::FencedWriteRejected(
                    "fenced automated write timed out".into(),
                )),
            }
        }))
    }

    fn begin_automated_delivery_write(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> PendingAutomatedWrite {
        if !self.inner.alive.load(Ordering::Acquire) {
            return PendingAutomatedWrite::Ready(Err(PtyError::Closed));
        }
        if !self.inner.coherent.load(Ordering::Acquire) {
            return PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(
                "mux stream is not coherent".into(),
            )));
        }
        let Some(client) = self.inner.client.lock().unwrap().clone() else {
            return PendingAutomatedWrite::Ready(Err(PtyError::Closed));
        };
        if client.supports_fenced_input() {
            return self.begin_automated_fenced_write(bytes, expected_mux_viewer_seq);
        }
        if client.protocol_version() == nexus_mux::LEGACY_PROTOCOL_VERSION {
            let actual = self.inner.human_input.snapshot().mux_viewer_seq;
            if actual != expected_mux_viewer_seq {
                return PendingAutomatedWrite::Ready(Err(PtyError::HumanInputInterrupted {
                    expected: expected_mux_viewer_seq,
                    actual,
                }));
            }
            if !self
                .inner
                .logged_legacy_v1_delivery
                .swap(true, Ordering::AcqRel)
            {
                tracing::info!(
                    session_id = %self.inner.manifest.session_id,
                    "adopted legacy mux v1 host; using daemon-fenced delivery until next restart upgrades to mux v2"
                );
            }
            let res = client
                .try_send_input(bytes.to_vec())
                .map_err(|err| match err {
                    nexus_mux::MuxError::Closed => PtyError::Closed,
                    other => PtyError::FencedWriteRejected(other.to_string()),
                });
            return PendingAutomatedWrite::Ready(res);
        }
        PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(format!(
            "unsupported mux protocol v{} for automated delivery",
            client.protocol_version()
        ))))
    }

    fn check_input_health(&self) -> InputHealth {
        MuxHarness::check_input_health(self)
    }
}

#[async_trait]
impl HarnessInput for MuxHarness {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        let mut payload = bracketed_paste(text);
        payload.push(b'\r');
        let expected_mux_viewer_seq = self.human_input_snapshot().mux_viewer_seq;
        self.write_automated_delivery(&payload, expected_mux_viewer_seq)
            .await
            .map_err(|e| e.to_string())
    }

    fn is_alive(&self) -> bool {
        self.is_alive()
    }

    fn check_input_health(&self) -> InputHealth {
        self.check_input_health()
    }

    fn check_prompt_readiness(&self) -> crate::PromptReadiness {
        match self.check_input_health() {
            InputHealth::Healthy => {
                crate::PromptReadiness::Unknown("generic_mux_no_prompt_parser".into())
            }
            InputHealth::Dead => crate::PromptReadiness::NotReady("backend_dead".into()),
            InputHealth::Unresponsive(reason) => {
                crate::PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}
