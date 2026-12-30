//! Daemon-side terminal screen model backed by `nexus_mux::MuxScreen` (`alacritty_terminal`).
//!
//! Wraps any [`TerminalBackend`] and continuously feeds its output byte stream into a single
//! canonical `MuxScreen`, tracking grid contents, native `SGR 2` dim separation, soft-wrap
//! reflow, cursor position/visibility, and bounded scrollback independent of any attached viewer.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use nexus_mux::{MuxScreen, DEFAULT_COLS, DEFAULT_ROWS, DEFAULT_SNAPSHOT_SCROLLBACK_LINES};
use tokio::sync::{broadcast, mpsc, Notify};

use crate::{
    HumanInputSnapshot, HumanInputTracker, LosslessChunk, LosslessConsumerEpoch,
    PendingAutomatedWrite, PtyError, TerminalAttachment, TerminalBackend, TerminalSnapshot,
    TuiSubmitStrategy, WaitingDeliveryNotice,
};

pub const DEFAULT_UNATTACHED_PTY_COLS: u16 = DEFAULT_COLS;
pub const DEFAULT_UNATTACHED_PTY_ROWS: u16 = DEFAULT_ROWS;
const COALESCE_BUDGET_BYTES: usize = 64 * 1024;
const RESIZE_NUDGE: Duration = Duration::from_millis(40);
const REPAINT_SETTLE: Duration = Duration::from_millis(150);
const REPAINT_RETRY: Duration = Duration::from_secs(2);
const REPAINT_MAX_RETRY: Duration = Duration::from_secs(16);

/// What post-nudge screen evidence restores coherence after output loss or a parser fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepaintWitness {
    /// General terminal without full-width composer borders: settled non-empty screen at the
    /// restored dimensions after the repaint nudge.
    SettledFrame,
    /// Headed TUI with a bordered composer: two-phase width epoch (witness `nudge_cols`, then
    /// restore `target_cols`) plus a cleared, bracketed (`?2026h`..`?2026l` or DECTCEM
    /// `?25l`..`?25h`) full-width closed composer frame at the restored dimensions.
    FullWidthComposer(TuiSubmitStrategy),
}

pub(crate) struct ScreenParsers {
    screen: MuxScreen,
}

impl ScreenParsers {
    fn new(cols: u16, rows: u16) -> Self {
        // `ScreenModelBackend::snapshot` only ever serializes `DEFAULT_SNAPSHOT_SCROLLBACK_LINES`,
        // while `mux-host` retains the full `DEFAULT_SCROLLBACK_LINES` history. Capping the
        // daemon's shadow VT grid to the snapshot window avoids holding 5x unreadable scrollback
        // cells per headed session inside the daemon process.
        Self {
            screen: MuxScreen::new(cols, rows, DEFAULT_SNAPSHOT_SCROLLBACK_LINES),
        }
    }

    pub(crate) fn process(&mut self, bytes: &[u8]) -> Vec<u8> {
        self.screen.feed_committed(bytes).bytes
    }

    fn draft_panes(&self, strategy: Option<TuiSubmitStrategy>) -> (String, String) {
        let hint_row = strategy.and_then(|s| s.mode_hint_row(&self.screen));
        (
            self.screen.full_text(),
            self.screen.non_dim_text_without_hint_row(hint_row),
        )
    }
}

/// Deterministic pause gate for tests verifying consumer-side fail-closed coherence
/// while the screen reader task is held before observing closure or applying a seed.
#[doc(hidden)]
pub struct ReaderPauseGate {
    paused: AtomicBool,
    in_pause: AtomicBool,
    pause_notify: Notify,
    resume_notify: Notify,
    reached_pause_notify: Notify,
}

impl Default for ReaderPauseGate {
    fn default() -> Self {
        Self::new()
    }
}

impl ReaderPauseGate {
    pub fn new() -> Self {
        Self {
            paused: AtomicBool::new(false),
            in_pause: AtomicBool::new(false),
            pause_notify: Notify::new(),
            resume_notify: Notify::new(),
            reached_pause_notify: Notify::new(),
        }
    }

    pub fn pause(&self) {
        self.paused.store(true, Ordering::Release);
        self.pause_notify.notify_waiters();
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::Release);
        self.resume_notify.notify_waiters();
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    pub async fn wait_until_paused(&self) {
        loop {
            let notified = self.reached_pause_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_pause.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    async fn wait_pause_requested(&self) {
        loop {
            let notified = self.pause_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.paused.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    async fn wait_if_paused(&self) {
        while self.paused.load(Ordering::Acquire) {
            let notified = self.resume_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.paused.load(Ordering::Acquire) {
                break;
            }
            self.in_pause.store(true, Ordering::Release);
            self.reached_pause_notify.notify_waiters();
            notified.await;
            self.in_pause.store(false, Ordering::Release);
        }
    }
}

pub struct ScreenModelBackend {
    inner: Arc<dyn TerminalBackend>,
    parsers: Mutex<Option<ScreenParsers>>,
    /// Canonical committed output, published under the same lock as parser application/seed.
    /// Cleared (`None`) when `read_screen` exits so attached viewers observe `RecvError::Closed`.
    viewer_output: Mutex<Option<broadcast::Sender<Vec<u8>>>>,
    output_notify: std::sync::RwLock<Option<Arc<Notify>>>,
    frame_notify: Notify,
    output_coherent: AtomicBool,
    consumer_epoch: Mutex<Option<Arc<LosslessConsumerEpoch>>>,
    parser_faulted: AtomicBool,
    repaint_witness: RepaintWitness,
    screen_invalidated: Arc<Notify>,
    resize_invalidated: AtomicBool,
    nudged_width: AtomicBool,
    // Serializes viewer resizes with the temporary repaint nudge and retains the target
    // dimensions even if restoring the backend's size fails during recovery.
    size: Mutex<(u16, u16)>,
    human_input: Arc<HumanInputTracker>,
    interrupted_clear: Mutex<Option<(String, u64)>>,
    manual_drafts: Mutex<Vec<String>>,
    waiting_delivery_notice: Arc<WaitingDeliveryNotice>,
    delivery_stuck: Mutex<Option<String>>,
    /// Held while an attached keystroke is recorded and written, and while a key-fenced daemon
    /// write checks the last keystroke and writes.
    key_write_fence: Arc<Mutex<()>>,
    /// Active coordination gate while an unsubmitted daemon paste (`enters == 0`) sits in the
    /// composer. Attached human keystrokes interrupt it and wait briefly for it to clear and
    /// release before writing into the empty composer.
    pre_enter_paste: Arc<Mutex<Option<Arc<PreEnterPasteState>>>>,
    /// No daemon key is written before this instant: the gap after an interrupt key, so the
    /// harness never reads it together with our next key (Escape + Enter is Meta+Enter).
    daemon_keys_quiet_until: Mutex<Option<Instant>>,
    /// When the program last painted, and when the daemon last wrote to it. Text written after
    /// the last paint is not on the screen yet, so the screen says nothing about it.
    last_paint: Mutex<Option<Instant>>,
    last_daemon_write: Mutex<Option<Instant>>,
    // Live winsize changes, fanned out to every attached socket client so all viewers
    // adopt a resize immediately.
    size_events: broadcast::Sender<(u16, u16)>,
}

pub struct InputFrame {
    pub full: String,
    pub non_dim: String,
    pub physical_rows: Vec<String>,
    pub cursor_row: u16,
    pub cursor_col: u16,
}

impl InputFrame {
    fn capture(model: &ScreenParsers, strategy: TuiSubmitStrategy) -> Self {
        let (cursor_row, cursor_col) = model.screen.cursor_position();
        let (full, non_dim) = model.draft_panes(Some(strategy));
        let (physical_rows, _) = model.screen.physical_rows();
        Self {
            full,
            non_dim,
            physical_rows,
            cursor_row,
            cursor_col,
        }
    }
}

/// Coordination state for an unsubmitted daemon paste (`enters == 0`) in [`ScreenModelBackend`].
pub struct PreEnterPasteState {
    interrupted: AtomicBool,
    released: AtomicBool,
    revoked: AtomicBool,
    interrupted_notify: Notify,
    released_notify: Notify,
}

impl PreEnterPasteState {
    fn new() -> Self {
        Self {
            interrupted: AtomicBool::new(false),
            released: AtomicBool::new(false),
            revoked: AtomicBool::new(false),
            interrupted_notify: Notify::new(),
            released_notify: Notify::new(),
        }
    }

    pub fn is_interrupted(&self) -> bool {
        self.interrupted.load(Ordering::Acquire)
    }

    pub fn is_revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
    }

    pub fn mark_interrupted(&self) {
        self.interrupted.store(true, Ordering::Release);
        self.interrupted_notify.notify_waiters();
    }

    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
        self.interrupted.store(true, Ordering::Release);
        self.interrupted_notify.notify_waiters();
    }

    pub async fn wait_interrupted(&self) {
        loop {
            let notified = self.interrupted_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.interrupted.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    pub async fn wait_released(&self, max_wait: Duration) -> bool {
        tokio::time::timeout(max_wait, async {
            loop {
                let notified = self.released_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.released.load(Ordering::Acquire) {
                    return;
                }
                notified.await;
            }
        })
        .await
        .is_ok()
    }

    fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.released_notify.notify_waiters();
    }
}

/// RAII guard keeping an unsubmitted paste gate active until dropped.
pub struct PreEnterPasteGuard {
    slot: Arc<Mutex<Option<Arc<PreEnterPasteState>>>>,
    state: Arc<PreEnterPasteState>,
}

impl PreEnterPasteGuard {
    pub fn is_interrupted(&self) -> bool {
        self.state.is_interrupted()
    }

    pub fn is_revoked(&self) -> bool {
        self.state.is_revoked()
    }

    pub fn is_active_unrevoked(&self) -> bool {
        !self.state.is_revoked()
            && self
                .slot
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|cur| Arc::ptr_eq(cur, &self.state))
    }

    pub async fn wait_interrupted(&self) {
        self.state.wait_interrupted().await;
    }
}

impl Drop for PreEnterPasteGuard {
    fn drop(&mut self) {
        {
            let mut slot = self.slot.lock().unwrap();
            if slot
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &self.state))
            {
                *slot = None;
            }
        }
        self.state.release();
    }
}

impl ScreenModelBackend {
    /// Wrap `inner`, seeding the model at the backend's current size and subscribing to its
    /// lossless output stream on a dedicated reader thread.
    pub fn wrap(inner: Arc<dyn TerminalBackend>) -> Arc<Self> {
        Self::wrap_with_witness(inner, RepaintWitness::SettledFrame)
    }

    pub fn wrap_with_witness(
        inner: Arc<dyn TerminalBackend>,
        repaint_witness: RepaintWitness,
    ) -> Arc<Self> {
        Self::wrap_internal(inner, repaint_witness, None)
    }

    #[doc(hidden)]
    pub fn wrap_with_reader_gate_for_test(
        inner: Arc<dyn TerminalBackend>,
        repaint_witness: RepaintWitness,
        gate: Arc<ReaderPauseGate>,
    ) -> Arc<Self> {
        Self::wrap_internal(inner, repaint_witness, Some(gate))
    }

    fn wrap_internal(
        inner: Arc<dyn TerminalBackend>,
        repaint_witness: RepaintWitness,
        pause_gate: Option<Arc<ReaderPauseGate>>,
    ) -> Arc<Self> {
        let (mut cols, mut rows) = inner.current_size().unwrap_or((DEFAULT_COLS, DEFAULT_ROWS));
        let (size_events, _) = broadcast::channel(16);
        let (viewer_output, _) = broadcast::channel(256);
        let waiting_delivery_notice = inner
            .waiting_delivery_notices()
            .cloned()
            .unwrap_or_default();
        let (mut reader, initial_epoch) = ScreenReader::open(inner.as_ref());
        let mut initial_coherent = initial_epoch.is_none();
        let mut initial_parsers = Some(ScreenParsers::new(cols, rows));
        let mut initial_parser_faulted = false;
        let mut initial_pending_chunk: Option<ScreenChunk> = None;

        // When no test pause gate is installed, apply an already-queued initial Seed
        // synchronously before returning so immediate post-adopt/post-spawn input-health
        // probes do not race OS reader thread startup. Coherence is still granted strictly
        // AFTER parsing succeeds and only if the backend has not already advanced required_epoch.
        if pause_gate.is_none() {
            if let (ScreenReader::Epoch(_), Some(ep)) = (&mut reader, initial_epoch.as_ref()) {
                match reader.try_recv() {
                    TryRecvOutcome::Chunk(ScreenChunk::Epoch(LosslessChunk::Seed {
                        epoch,
                        cols: seed_cols,
                        rows: seed_rows,
                        bytes,
                    })) => {
                        let mut next = ScreenParsers::new(seed_cols, seed_rows);
                        let res = catch_unwind(AssertUnwindSafe(|| {
                            if !bytes.is_empty() {
                                next.process(&bytes);
                            }
                            next.screen.at_snapshot_boundary()
                        }));
                        match res {
                            Ok(true) => {
                                cols = seed_cols;
                                rows = seed_rows;
                                initial_parsers = Some(next);
                                initial_coherent = true;
                                ep.mark_applied(epoch);
                            }
                            Ok(false) | Err(_) => {
                                initial_parsers = None;
                                initial_coherent = false;
                                initial_parser_faulted = true;
                            }
                        }
                    }
                    TryRecvOutcome::Chunk(other) => {
                        initial_pending_chunk = Some(other);
                    }
                    TryRecvOutcome::Empty | TryRecvOutcome::Error(_) => {}
                }
            }
        }

        let remote_sizes = inner.subscribe_size();
        let human_input = inner
            .shared_human_input()
            .unwrap_or_else(|| Arc::new(HumanInputTracker::default()));
        let model = Arc::new(Self {
            inner,
            parsers: Mutex::new(initial_parsers),
            viewer_output: Mutex::new(Some(viewer_output)),
            output_notify: std::sync::RwLock::new(None),
            frame_notify: Notify::new(),
            output_coherent: AtomicBool::new(initial_coherent),
            consumer_epoch: Mutex::new(initial_epoch),
            parser_faulted: AtomicBool::new(initial_parser_faulted),
            repaint_witness,
            screen_invalidated: Arc::default(),
            resize_invalidated: AtomicBool::new(false),
            nudged_width: AtomicBool::new(false),
            size: Mutex::new((cols, rows)),
            human_input,
            interrupted_clear: Mutex::default(),
            manual_drafts: Mutex::default(),
            waiting_delivery_notice,
            delivery_stuck: Mutex::default(),
            key_write_fence: Arc::default(),
            pre_enter_paste: Arc::default(),
            daemon_keys_quiet_until: Mutex::default(),
            last_paint: Mutex::default(),
            last_daemon_write: Mutex::default(),
            size_events,
        });
        if initial_parser_faulted {
            model.screen_invalidated.notify_one();
        }
        let weak = Arc::downgrade(&model);
        let screen_invalidated = model.screen_invalidated.clone();
        std::thread::Builder::new()
            .name("terminal-screen-model".into())
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .expect("build terminal screen model runtime")
                    .block_on(read_screen(
                        weak,
                        reader,
                        remote_sizes,
                        screen_invalidated,
                        pause_gate,
                        initial_pending_chunk,
                    ));
            })
            .expect("spawn terminal screen model reader");
        model
    }

    fn close_viewer_output(&self) {
        if let Ok(mut tx) = self.viewer_output.lock() {
            drop(tx.take());
        }
        self.frame_notify.notify_waiters();
    }

    fn subscribe_viewer_output(&self) -> Option<broadcast::Receiver<Vec<u8>>> {
        self.viewer_output
            .lock()
            .ok()
            .and_then(|tx| tx.as_ref().map(broadcast::Sender::subscribe))
    }

    /// Register an event-driven wakeup notifier invoked whenever new PTY output commits to this
    /// screen model (e.g. sign-in screen detection and prompt-return resolution).
    pub fn set_output_notify(&self, notify: Arc<Notify>) {
        if let Ok(mut guard) = self.output_notify.write() {
            if guard.as_ref().is_some_and(|existing| Arc::ptr_eq(existing, &notify)) {
                return;
            }
            *guard = Some(notify);
        }
    }

    /// Event-driven wakeup notified whenever committed PTY output updates the screen model.
    pub fn frame_notify(&self) -> &Notify {
        &self.frame_notify
    }

    fn send_viewer_output(&self, bytes: Vec<u8>) {
        if bytes.is_empty() {
            return;
        }
        if let Ok(tx) = self.viewer_output.lock() {
            if let Some(sender) = tx.as_ref() {
                let _ = sender.send(bytes);
            }
        }
        if let Ok(guard) = self.output_notify.read() {
            if let Some(notify) = guard.as_ref() {
                notify.notify_one();
            }
        }
        self.frame_notify.notify_waiters();
    }

    // An unwind can leave the grid partially updated. Discard it under the lock
    // and wake the reader even if the harness is idle and sends nothing else.
    pub(crate) fn with_parsers<T>(
        &self,
        action: impl FnOnce(&mut ScreenParsers) -> T,
    ) -> Option<T> {
        self.with_locked_parsers(&mut *self.parsers.lock().ok()?, action)
    }

    fn with_locked_parsers<T>(
        &self,
        slot: &mut Option<ScreenParsers>,
        action: impl FnOnce(&mut ScreenParsers) -> T,
    ) -> Option<T> {
        let parsers = slot.as_mut()?;
        match catch_unwind(AssertUnwindSafe(|| action(parsers))) {
            Ok(value) => Some(value),
            Err(_) => {
                *slot = None;
                self.output_coherent.store(false, Ordering::Release);
                self.parser_faulted.store(true, Ordering::Release);
                self.screen_invalidated.notify_one();
                None
            }
        }
    }

    fn consumer_epoch_coherent(&self) -> bool {
        self.consumer_epoch
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|ep| ep.is_coherent())
    }

    /// Apply a remote resize broadcast from `inner` (e.g. an active `mux-host` driver).
    fn apply_remote_resize(&self, cols: u16, rows: u16) {
        let mut size = self.size.lock().unwrap();
        let mut parsers = self.parsers.lock().unwrap();
        // A repaint nudge restores `size` itself, while the grid still follows the backend's echo
        // of the narrower width: then this echo has to widen the grid again.
        let grid_differs = parsers
            .as_ref()
            .is_some_and(|model| model.screen.size() != (cols, rows));
        if *size == (cols, rows) && !grid_differs {
            return;
        }
        self.nudged_width.store(false, Ordering::Release);
        if self.output_coherent.load(Ordering::Acquire) && self.consumer_epoch_coherent() {
            self.with_locked_parsers(&mut parsers, |model| {
                model.screen.resize(cols, rows);
            });
        } else {
            *parsers = None;
            self.resize_invalidated.store(true, Ordering::Release);
            self.screen_invalidated.notify_one();
        }
        *size = (cols, rows);
        let _ = self.size_events.send((cols, rows));
    }

    /// Phase 1 for `FullWidthComposer`: resize to `nudge_cols` only and wait to witness an
    /// authoritative `nudge_cols` redraw before restoring `target_cols`.
    fn begin_nudge_epoch(&self, reader: &mut ScreenReader) -> Result<(u16, u16, u16), String> {
        let size = self.size.lock().unwrap();
        let (target_cols, target_rows) = *size;
        *self.parsers.lock().unwrap() = None;
        let nudge_cols = if target_cols > 2 {
            target_cols - 1
        } else {
            target_cols + 1
        };
        if self.nudged_width.swap(false, Ordering::AcqRel) {
            if let Some(ep) = reader.resubscribe(self.inner.as_ref()) {
                *self.consumer_epoch.lock().unwrap() = Some(ep);
            }
            let _ = self.inner.resize(target_cols, target_rows);
            std::thread::sleep(RESIZE_NUDGE);
        }
        if let Some(ep) = reader.resubscribe(self.inner.as_ref()) {
            *self.consumer_epoch.lock().unwrap() = Some(ep);
        }
        self.inner.resize(nudge_cols, target_rows)?;
        self.nudged_width.store(true, Ordering::Release);
        *self.parsers.lock().unwrap() = Some(ScreenParsers::new(nudge_cols, target_rows));
        Ok((nudge_cols, target_cols, target_rows))
    }

    fn nudge_epoch_witnessed(
        &self,
        strategy: TuiSubmitStrategy,
        nudge_cols: u16,
        target_rows: u16,
    ) -> bool {
        self.with_parsers(|parsers| {
            parsers.screen.size() == (nudge_cols, target_rows)
                && strategy.has_full_width_composer(&parsers.screen)
        })
        .unwrap_or(false)
    }

    /// Phase 2 for `FullWidthComposer`: restore `target_cols` after witnessing the
    /// `nudge_cols` epoch, discarding `nudge_cols` parser and preparing for the cleared,
    /// synchronized target-width frame.
    fn begin_target_frame(
        &self,
        reader: &mut ScreenReader,
        expected_cols: u16,
        expected_rows: u16,
    ) -> Result<bool, String> {
        let size = self.size.lock().unwrap();
        if *size != (expected_cols, expected_rows) {
            return Ok(false);
        }
        *self.parsers.lock().unwrap() = None;
        if let Some(ep) = reader.resubscribe(self.inner.as_ref()) {
            *self.consumer_epoch.lock().unwrap() = Some(ep);
        }
        self.inner.resize(expected_cols, expected_rows)?;
        self.nudged_width.store(false, Ordering::Release);
        *self.parsers.lock().unwrap() = Some(ScreenParsers::new(expected_cols, expected_rows));
        Ok(true)
    }

    fn has_setup_screen(
        &self,
        strategy: TuiSubmitStrategy,
        expected_cols: u16,
        expected_rows: u16,
    ) -> bool {
        self.with_parsers(|parsers| {
            let contents = parsers.screen.full_text();
            parsers.screen.size() == (expected_cols, expected_rows)
                && (strategy.detect_operator_action(&contents).is_some()
                    || strategy.blocking_dialog(&contents).is_some())
        })
        .unwrap_or(false)
    }

    fn confirm_target_composer(
        &self,
        strategy: TuiSubmitStrategy,
        target_cols: u16,
        target_rows: u16,
    ) -> bool {
        let size = self.size.lock().unwrap();
        if *size != (target_cols, target_rows) {
            return false;
        }
        self.with_parsers(|parsers| {
            let complete = parsers.screen.size() == (target_cols, target_rows)
                && strategy.has_full_width_composer(&parsers.screen);
            if complete {
                self.output_coherent.store(true, Ordering::Release);
            }
            complete
        })
        .unwrap_or(false)
    }

    fn confirm_target_setup_screen(
        &self,
        strategy: TuiSubmitStrategy,
        target_cols: u16,
        target_rows: u16,
    ) -> bool {
        let size = self.size.lock().unwrap();
        if *size != (target_cols, target_rows) {
            return false;
        }
        self.with_parsers(|parsers| {
            let contents = parsers.screen.full_text();
            let complete = parsers.screen.size() == (target_cols, target_rows)
                && (strategy.detect_operator_action(&contents).is_some()
                    || strategy.blocking_dialog(&contents).is_some());
            if complete {
                self.output_coherent.store(true, Ordering::Release);
            }
            complete
        })
        .unwrap_or(false)
    }

    /// Recovery for `SettledFrame` (non-composer terminals): nudge and restore width,
    /// then wait for quiet non-empty output outside any sync update.
    fn request_settled_repaint(&self, reader: &mut ScreenReader) -> Result<(u16, u16), String> {
        let size = self.size.lock().unwrap();
        let (cols, rows) = *size;
        *self.parsers.lock().unwrap() = None;
        let nudge_cols = if cols > 2 { cols - 1 } else { cols + 1 };
        if let Some(ep) = reader.resubscribe(self.inner.as_ref()) {
            *self.consumer_epoch.lock().unwrap() = Some(ep);
        }
        self.inner.resize(nudge_cols, rows)?;
        self.nudged_width.store(true, Ordering::Release);
        std::thread::sleep(RESIZE_NUDGE);
        if let Some(ep) = reader.resubscribe(self.inner.as_ref()) {
            *self.consumer_epoch.lock().unwrap() = Some(ep);
        }
        self.inner.resize(cols, rows)?;
        self.nudged_width.store(false, Ordering::Release);
        *self.parsers.lock().unwrap() = Some(ScreenParsers::new(cols, rows));
        Ok((cols, rows))
    }

    fn confirm_settled_frame(&self, target_cols: u16, target_rows: u16) -> bool {
        let size = self.size.lock().unwrap();
        if *size != (target_cols, target_rows) {
            return false;
        }
        self.with_parsers(|parsers| {
            let complete = parsers.screen.size() == (target_cols, target_rows)
                && !parsers.screen.full_text().trim().is_empty();
            if complete {
                self.output_coherent.store(true, Ordering::Release);
            }
            complete
        })
        .unwrap_or(false)
    }

    /// Plain visible terminal contents held by the daemon-side screen model.
    pub fn contents(&self) -> String {
        self.contents_for_input().unwrap_or_default()
    }

    /// Best-effort last parsed screen text for post-exit diagnostic messages even after
    /// the backend has closed and `output_coherent` is false. Never use for input gating.
    pub fn last_contents(&self) -> String {
        self.parsers
            .lock()
            .unwrap()
            .as_ref()
            .map(|model| model.screen.full_text())
            .unwrap_or_default()
    }

    /// Authoritative visible terminal contents for headed approval/elicitation detection and
    /// pre-write verification (`T-569`).
    ///
    /// Fails closed on `native_input_snapshot() == Err(_)` (e.g. dead/resyncing `mux-host`).
    pub fn approval_screen_contents(&self) -> String {
        match self.inner.native_input_snapshot() {
            Ok(Some(snapshot)) => {
                let mut screen = MuxScreen::new(snapshot.cols, snapshot.rows, 0);
                let _ = screen.feed(&snapshot.bytes);
                screen.full_text()
            }
            Ok(None) => self.contents(),
            Err(_) => String::new(),
        }
    }

    /// A missing screen is distinct from a coherent empty composer.
    pub fn contents_for_input(&self) -> Option<String> {
        self.input_screen(|model| model.screen.full_text())
    }

    /// Visible terminal contents excluding dim (`SGR 2`) placeholder text, while preserving
    /// horizontal composer borders (`─`).
    pub fn non_dim_contents(&self) -> String {
        self.input_screen(|model| model.screen.non_dim_text())
            .unwrap_or_default()
    }

    /// Atomically capture `(full_contents, non_dim_contents)` from the exact same processed
    /// byte sequence and terminal grid size so draft classification cannot observe a torn
    /// redraw between the two views.
    pub fn draft_panes(&self) -> (String, String) {
        self.input_screen(|model| model.draft_panes(None))
            .unwrap_or_default()
    }

    /// Capture both panes with the active harness's composer decorations filtered.
    pub fn draft_panes_for(&self, strategy: TuiSubmitStrategy) -> (String, String) {
        self.input_screen(|model| model.draft_panes(Some(strategy)))
            .unwrap_or_default()
    }

    /// Capture both panes only when the coherent input screen is available.
    pub fn draft_panes_for_input(&self, strategy: TuiSubmitStrategy) -> Option<(String, String)> {
        self.input_screen(|model| model.draft_panes(Some(strategy)))
    }

    /// Verify the current screen grants the harness's composer keyboard ownership.
    pub fn composer_has_focus(&self, strategy: TuiSubmitStrategy) -> bool {
        self.input_screen(|model| strategy.composer_has_focus(&model.screen))
            .unwrap_or(false)
    }

    /// Cursor position and visibility (`(row, col, hidden)`) from the coherent screen model.
    pub fn cursor_state_for_input(&self) -> Option<(u16, u16, bool)> {
        self.input_screen(|model| {
            let (row, col) = model.screen.cursor_position();
            (row, col, !model.screen.cursor_visible())
        })
    }

    /// Capture both pane views with the same screen evidence that permits a composer write.
    pub fn composer_panes_for_input(
        &self,
        strategy: TuiSubmitStrategy,
    ) -> Option<(String, String)> {
        self.input_screen(|model| {
            strategy
                .composer_has_focus(&model.screen)
                .then(|| model.draft_panes(Some(strategy)))
        })
        .flatten()
    }

    /// Capture focused composer facts for a harness-owned queue admission policy.
    /// Receipt identity and permission to emit a key remain with the caller.
    pub fn stop_queue_admission_screen(
        &self,
        strategy: TuiSubmitStrategy,
    ) -> Option<nexus_harness_core::stop_queue::StopQueueScreen<'_>> {
        use nexus_harness_core::stop_queue::{StopQueueDraft, StopQueueScreen};
        let (full, non_dim) = self.composer_panes_for_input(strategy)?;
        let draft = match strategy.inspect_composer_draft(&full, &non_dim) {
            crate::ComposerDraftState::Empty => StopQueueDraft::Empty,
            crate::ComposerDraftState::Readable(text) => StopQueueDraft::Readable(text),
            crate::ComposerDraftState::Uncertain(_) => StopQueueDraft::Uncertain,
        };
        Some(StopQueueScreen {
            output_coherent: true,
            blocking_dialog: strategy.blocking_dialog(&full).is_some(),
            prompt_rendered: strategy.prompt_rendered(&full),
            full,
            draft,
            // composer_panes_for_input already captured this exact admission evidence.
            composer_has_focus: Box::new(|| true),
            owns_text: false,
        })
    }

    /// Read-only continuation facts; focus is checked lazily by the native policy after its
    /// queue/draft predicates, under the caller's existing key and generation fences.
    pub fn stop_queue_continuation_screen(
        &self,
        strategy: TuiSubmitStrategy,
        text: &str,
    ) -> nexus_harness_core::stop_queue::StopQueueScreen<'_> {
        use nexus_harness_core::stop_queue::{StopQueueDraft, StopQueueScreen};
        let view = self.paste_view(strategy);
        let draft = match strategy.inspect_composer_draft(&view.full, &view.non_dim) {
            crate::ComposerDraftState::Empty => StopQueueDraft::Empty,
            crate::ComposerDraftState::Readable(text) => StopQueueDraft::Readable(text),
            crate::ComposerDraftState::Uncertain(_) => StopQueueDraft::Uncertain,
        };
        StopQueueScreen {
            output_coherent: view.output_coherent,
            blocking_dialog: strategy.blocking_dialog(&view.full).is_some(),
            prompt_rendered: strategy.prompt_rendered(&view.full),
            draft,
            composer_has_focus: Box::new(move || self.composer_has_focus(strategy)),
            owns_text: strategy.owned_bus_paste(&view, text).is_some(),
            full: view.full,
        }
    }

    /// Coherent read-only evidence for owned paste recovery, including the cursor and exact
    /// dimensions. A redraw/resize cannot tear the text and cursor into different snapshots.
    pub fn paste_view(&self, strategy: TuiSubmitStrategy) -> crate::bus_paste::PasteView {
        self.input_screen(|model| {
            let (full, non_dim) = model.draft_panes(Some(strategy));
            let (cols, rows) = model.screen.size();
            let (cursor_row, cursor_col) = model.screen.cursor_position();
            crate::bus_paste::PasteView {
                output_coherent: true,
                full,
                non_dim,
                cols,
                rows,
                cursor_row,
                cursor_col,
            }
        })
        .unwrap_or_else(|| crate::bus_paste::PasteView {
            output_coherent: false,
            full: String::new(),
            non_dim: String::new(),
            cols: 0,
            rows: 0,
            cursor_row: 0,
            cursor_col: 0,
        })
    }

    /// Read current keyboard evidence under the caller's key fence.
    pub fn with_input_frame<T>(
        &self,
        strategy: TuiSubmitStrategy,
        read: impl FnOnce(InputFrame) -> T,
    ) -> Option<T> {
        match self.inner.native_input_snapshot().ok()? {
            Some(snapshot) => {
                let mut model = ScreenParsers {
                    screen: MuxScreen::new(snapshot.cols, snapshot.rows, 0),
                };
                model.process(&snapshot.bytes);
                let frame = InputFrame::capture(&model, strategy);
                self.input_screen(|_| read(frame))
            }
            None => self.input_screen(|model| read(InputFrame::capture(model, strategy))),
        }
    }

    /// A failed or incomplete terminal model cannot authorize automatic input.
    pub fn input_screen_available(&self) -> bool {
        self.input_screen(|_| ()).is_some()
    }

    fn input_screen<T>(&self, read: impl FnOnce(&mut ScreenParsers) -> T) -> Option<T> {
        if !self.consumer_epoch_coherent() {
            return None;
        }
        self.with_parsers(|model| {
            (self.output_coherent.load(Ordering::Acquire) && self.consumer_epoch_coherent())
                .then(|| read(model))
        })
        .flatten()
    }

    /// Retain the original draft on this terminal binding if a pre-paste clear failed.
    pub fn retain_interrupted_draft(&self, original: &str, human_seq: u64) {
        *self.interrupted_clear.lock().unwrap() = Some((original.to_owned(), human_seq));
    }

    /// Called under the input lane lock after the current draft was read and checked for
    /// racing keystrokes. A partial draft must never become the next attempt's saved draft.
    pub fn recover_interrupted_draft(
        &self,
        current: Option<&str>,
        human_seq: u64,
    ) -> Result<Option<String>, &'static str> {
        let mut pending = self.interrupted_clear.lock().unwrap();
        let Some((original, _)) = pending.as_ref() else {
            return Ok(None);
        };
        if current.is_some_and(|text| text != original) {
            return Err(
                "finish editing or clear the partially changed draft to resume bus delivery",
            );
        }
        let (original, before_clear) = pending.take().expect("pending draft checked above");
        if current.is_some() {
            return Ok(None);
        }
        if human_seq == before_clear {
            return Ok(Some(original));
        }
        self.save_draft_for_operator(&original);
        Ok(None)
    }

    /// Keep displaced text on this binding for explicit local recovery.
    pub fn save_draft_for_operator(&self, text: &str) {
        let mut drafts = self.manual_drafts.lock().unwrap();
        if !drafts.iter().any(|saved| saved == text) {
            drafts.push(text.to_owned());
        }
        drop(drafts);
        self.set_waiting_delivery_notice(Some(
            "Saved draft available with nexus attach <name> --saved-drafts".into(),
        ));
    }

    /// Serialize a synchronous ownership check and PTY write against the next
    /// attached input generation. No lock is held over an async wait.
    pub fn with_input_generation<T>(&self, expected: u64, action: impl FnOnce() -> T) -> Option<T> {
        let input = self.human_input.state.lock().unwrap();
        (input.seq == expected).then(action)
    }

    /// Serialize a synchronous ownership check and PTY write against both the next
    /// attached input generation and `mux-host` viewer watermark. No lock is held over an async wait.
    pub fn with_input_generation_and_mux_seq<T>(
        &self,
        expected_seq: u64,
        expected_mux_viewer_seq: u64,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        self.with_input_generation_and_mux_seq_with_key_seq(
            expected_seq,
            expected_mux_viewer_seq,
            |_| action(),
        )
    }

    /// Pass the key sequence from the same locked input snapshot to the write.
    /// The callback must not read the input tracker again.
    pub fn with_input_generation_and_mux_seq_with_key_seq<T>(
        &self,
        expected_seq: u64,
        expected_mux_viewer_seq: u64,
        action: impl FnOnce(u64) -> T,
    ) -> Option<T> {
        let input = self.human_input.state.lock().unwrap();
        (input.seq == expected_seq && input.mux_watermark_seq == expected_mux_viewer_seq)
            .then(|| action(input.key_seq))
    }

    /// Record attached human input bytes arriving on this daemon-owned PTY.
    pub fn record_human_input(&self) {
        self.human_input.record_input();
        if !self
            .inner
            .shared_human_input()
            .is_some_and(|shared| Arc::ptr_eq(&shared, &self.human_input))
        {
            self.inner.record_human_input();
        }
    }

    /// Record attached human input at an explicit monotonic timestamp (used for deterministic tests).
    pub fn record_human_input_at(&self, at: Instant) {
        self.human_input.record_input_at(at);
    }

    /// A probe of this terminal's last real (key-bearing) attached keystroke.
    pub fn key_input_probe(&self) -> Arc<dyn Fn() -> Option<Instant> + Send + Sync> {
        let tracker = self.human_input.clone();
        Arc::new(move || tracker.key_input_snapshot().1)
    }

    /// A probe of this terminal's monotonic human-input sequence number.
    pub fn human_seq_probe(&self) -> Arc<dyn Fn() -> u64 + Send + Sync> {
        let tracker = self.human_input.clone();
        Arc::new(move || tracker.snapshot().seq)
    }

    /// Monotonic count of real (key-bearing) attached keystrokes on this terminal.
    pub fn key_seq(&self) -> u64 {
        self.human_input.key_seq()
    }

    pub fn human_input_snapshot(&self) -> HumanInputSnapshot {
        self.human_input.snapshot()
    }

    /// Update or clear the surfaced waiting-delivery notice and broadcast transitions to attached
    /// terminal viewers.
    pub fn set_waiting_delivery_notice(&self, notice: Option<String>) {
        self.waiting_delivery_notice.set_composer(notice);
    }

    /// Give the question hold priority while retaining the current composer notice.
    pub fn set_waiting_on_question(&self, waiting: bool) {
        self.waiting_delivery_notice
            .set_waiting_on_question(waiting);
    }

    /// Give the setup-screen hold highest priority while retaining any other notice.
    pub fn set_waiting_for_setup(&self, waiting: bool) {
        self.waiting_delivery_notice.set_waiting_for_setup(waiting);
    }

    /// Whether the setup-screen hold flag is currently active on this terminal screen.
    pub fn is_waiting_for_setup(&self) -> bool {
        self.waiting_delivery_notice.is_waiting_for_setup()
    }

    /// Arm the pre-Enter gate before writing an unsubmitted daemon paste (`enters == 0`).
    pub fn begin_pre_enter_paste(&self) -> PreEnterPasteGuard {
        let state = Arc::new(PreEnterPasteState::new());
        let prev = self.pre_enter_paste.lock().unwrap().replace(state.clone());
        if let Some(prev) = prev {
            prev.release();
        }
        PreEnterPasteGuard {
            slot: self.pre_enter_paste.clone(),
            state,
        }
    }

    /// The program painted at or after `at`: it is running, and what it was sent before that
    /// moment and has taken shows on the screen.
    pub fn painted_since(&self, at: Instant) -> bool {
        self.last_paint.lock().unwrap().is_some_and(|last| last >= at)
    }

    /// Timestamp of the daemon's most recent PTY write, if any.
    pub fn last_daemon_write(&self) -> Option<Instant> {
        *self.last_daemon_write.lock().unwrap()
    }

    /// The daemon's last write, while the program has painted nothing since.
    pub fn unpainted_daemon_write(&self) -> Option<Instant> {
        let written = (*self.last_daemon_write.lock().unwrap())?;
        (!self.painted_since(written)).then_some(written)
    }

    fn note_paint(&self) {
        *self.last_paint.lock().unwrap() = Some(Instant::now());
    }

    /// Take the key fence: no attached keystroke is recorded or written while it is held.
    pub fn lock_key_fence(&self) -> std::sync::MutexGuard<'_, ()> {
        self.key_write_fence.lock().unwrap()
    }

    /// Keep daemon keys off this terminal for `gap` from now.
    pub fn quiet_daemon_keys_for(&self, gap: std::time::Duration) {
        let until = Instant::now() + gap;
        let mut quiet = self.daemon_keys_quiet_until.lock().unwrap();
        if quiet.is_none_or(|at| at < until) {
            *quiet = Some(until);
        }
    }

    /// How long daemon keys must still wait after the last interrupt key; `None` once clear.
    pub fn daemon_keys_quiet_remaining(&self) -> Option<std::time::Duration> {
        let quiet = *self.daemon_keys_quiet_until.lock().unwrap();
        quiet
            .map(|at| at.saturating_duration_since(Instant::now()))
            .filter(|left| !left.is_zero())
    }

    /// Read the currently surfaced waiting-delivery notice, if a bus message is held waiting.
    pub fn waiting_delivery_notice(&self) -> Option<String> {
        self.waiting_delivery_notice.current()
    }

    /// Record or clear a stuck-delivery reason for health alerting.
    pub fn set_delivery_stuck(&self, reason: Option<String>) {
        *self.delivery_stuck.lock().unwrap() = reason;
    }

    /// Active stuck-delivery reason on this terminal screen, if any.
    pub fn delivery_stuck_reason(&self) -> Option<String> {
        self.delivery_stuck.lock().unwrap().clone()
    }

    /// Perform an automated write fenced against `expected_mux_viewer_seq`.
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
    pub async fn write_automated_delivery(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> Result<(), PtyError> {
        self.begin_automated_delivery_write(bytes, expected_mux_viewer_seq)
            .wait()
            .await
    }

    /// Issue a non-destructive 1-column width nudge (`cols - 1` -> `cols`) so an idle headed
    /// TUI (such as Antigravity after a daemon restart) receives SIGWINCH and repaints its
    /// focused composer cursor. Serializes against `self.size` so concurrent viewer resizes
    /// are preserved, and never invalidates a coherent lossless-epoch screen model.
    pub async fn nudge_composer_redraw(&self) -> Result<(), String> {
        let (orig_cols, orig_rows, nudge_cols) = {
            let size = self.size.lock().unwrap();
            let (cols, rows) = *size;
            let nudge_cols = if cols > 2 { cols - 1 } else { cols + 1 };
            self.inner.resize(nudge_cols, rows)?;
            self.nudged_width.store(true, Ordering::Release);
            (cols, rows, nudge_cols)
        };
        tokio::time::sleep(RESIZE_NUDGE).await;
        let mut size = self.size.lock().unwrap();
        let current = *size;
        let (target_cols, target_rows) = if current == (nudge_cols, orig_rows)
            || current == (orig_cols, orig_rows)
        {
            *size = (orig_cols, orig_rows);
            (orig_cols, orig_rows)
        } else {
            current
        };
        self.nudged_width.store(false, Ordering::Release);
        self.inner.resize(target_cols, target_rows)
    }
}

impl Drop for ScreenModelBackend {
    fn drop(&mut self) {
        if self.nudged_width.swap(false, Ordering::AcqRel) {
            if let Ok(size) = self.size.lock() {
                let (cols, rows) = *size;
                let _ = self.inner.resize(cols, rows);
            }
        }
        self.screen_invalidated.notify_one();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryPhase {
    None,
    Pending,
    AwaitingNudgeEpoch {
        strategy: TuiSubmitStrategy,
        nudge_cols: u16,
        target_cols: u16,
        target_rows: u16,
    },
    AwaitingTargetFrame {
        strategy: TuiSubmitStrategy,
        target_cols: u16,
        target_rows: u16,
    },
    AwaitingSettledFrame {
        target_cols: u16,
        target_rows: u16,
    },
}

enum ScreenChunk {
    Legacy(Vec<u8>),
    Epoch(LosslessChunk),
}

enum TryRecvOutcome {
    Chunk(ScreenChunk),
    Empty,
    Error(broadcast::error::RecvError),
}

enum ScreenReader {
    Epoch(mpsc::Receiver<LosslessChunk>),
    Lossless(mpsc::Receiver<Vec<u8>>),
    Broadcast(crate::ByteReader),
}

impl ScreenReader {
    fn open(inner: &dyn TerminalBackend) -> (Self, Option<Arc<LosslessConsumerEpoch>>) {
        if let Some(att) = inner.attach_lossless_epoch() {
            (Self::Epoch(att.rx), Some(att.epoch))
        } else if let Some(rx) = inner.attach_lossless() {
            (Self::Lossless(rx), None)
        } else {
            (Self::Broadcast(inner.attach().reader), None)
        }
    }

    async fn recv(&mut self) -> Result<ScreenChunk, broadcast::error::RecvError> {
        match self {
            Self::Epoch(rx) => rx
                .recv()
                .await
                .map(ScreenChunk::Epoch)
                .ok_or(broadcast::error::RecvError::Closed),
            Self::Lossless(rx) => rx
                .recv()
                .await
                .map(ScreenChunk::Legacy)
                .ok_or(broadcast::error::RecvError::Closed),
            Self::Broadcast(rx) => rx.recv().await.map(ScreenChunk::Legacy),
        }
    }

    fn try_recv(&mut self) -> TryRecvOutcome {
        match self {
            Self::Epoch(rx) => match rx.try_recv() {
                Ok(chunk) => TryRecvOutcome::Chunk(ScreenChunk::Epoch(chunk)),
                Err(mpsc::error::TryRecvError::Empty) => TryRecvOutcome::Empty,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    TryRecvOutcome::Error(broadcast::error::RecvError::Closed)
                }
            },
            Self::Lossless(rx) => match rx.try_recv() {
                Ok(bytes) => TryRecvOutcome::Chunk(ScreenChunk::Legacy(bytes)),
                Err(mpsc::error::TryRecvError::Empty) => TryRecvOutcome::Empty,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    TryRecvOutcome::Error(broadcast::error::RecvError::Closed)
                }
            },
            Self::Broadcast(rx) => match rx.try_recv() {
                Ok(bytes) => TryRecvOutcome::Chunk(ScreenChunk::Legacy(bytes)),
                Err(broadcast::error::TryRecvError::Empty) => TryRecvOutcome::Empty,
                Err(broadcast::error::TryRecvError::Closed) => {
                    TryRecvOutcome::Error(broadcast::error::RecvError::Closed)
                }
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    TryRecvOutcome::Error(broadcast::error::RecvError::Lagged(skipped))
                }
            },
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Epoch(rx) => rx.is_empty(),
            Self::Lossless(rx) => rx.is_empty(),
            Self::Broadcast(rx) => rx.is_empty(),
        }
    }

    fn is_closed(&self) -> bool {
        match self {
            Self::Epoch(rx) => rx.is_closed(),
            Self::Lossless(rx) => rx.is_closed(),
            Self::Broadcast(rx) => rx.is_closed(),
        }
    }

    fn resubscribe(&mut self, inner: &dyn TerminalBackend) -> Option<Arc<LosslessConsumerEpoch>> {
        match self {
            Self::Epoch(_) | Self::Lossless(_) => {
                let (next, epoch) = Self::open(inner);
                *self = next;
                epoch
            }
            Self::Broadcast(rx) => {
                *rx = rx.resubscribe();
                None
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_reader_error(
    model: &ScreenModelBackend,
    reader: &mut ScreenReader,
    error: broadcast::error::RecvError,
    closed: &mut bool,
    settle_at: &mut Option<tokio::time::Instant>,
    phase: &mut RecoveryPhase,
    retry_at: &mut Option<tokio::time::Instant>,
    pending_chunk: &mut Option<ScreenChunk>,
) -> bool {
    if matches!(error, broadcast::error::RecvError::Closed) {
        if let ScreenReader::Epoch(_) = reader {
            if let Some(next) = model.inner.attach_lossless_epoch() {
                let retired = next.epoch.is_retired();
                *pending_chunk = None;
                *settle_at = None;
                *model.consumer_epoch.lock().unwrap() = Some(next.epoch);
                *reader = ScreenReader::Epoch(next.rx);
                *closed = retired;
                *retry_at = None;
                if !retired {
                    *model.parsers.lock().unwrap() = None;
                    model.output_coherent.store(false, Ordering::Release);
                    *phase = RecoveryPhase::Pending;
                }
                return retired;
            }
        } else {
            let dead = model.inner.check_input_health() == crate::InputHealth::Dead
                || match reader {
                    ScreenReader::Lossless(_) => model
                        .inner
                        .attach_lossless()
                        .is_some_and(|next_rx| next_rx.is_closed()),
                    ScreenReader::Broadcast(_) => model.inner.attach().reader.is_closed(),
                    ScreenReader::Epoch(_) => false,
                };
            if dead {
                *pending_chunk = None;
                // Mark output incoherent so fresh snapshots/guarded submits fail closed,
                // while retaining the final parsed screen for post-exit diagnostics (`contents()`).
                model.output_coherent.store(false, Ordering::Release);
                *settle_at = None;
                *closed = true;
                *retry_at = None;
                return true;
            }
        }
    }

    *pending_chunk = None;
    *model.parsers.lock().unwrap() = None;
    model.output_coherent.store(false, Ordering::Release);
    *settle_at = None;
    *phase = RecoveryPhase::Pending;

    if matches!(reader, ScreenReader::Epoch(_)) {
        if let Some(next) = model.inner.attach_lossless_epoch() {
            let retired = next.epoch.is_retired();
            *model.consumer_epoch.lock().unwrap() = Some(next.epoch);
            *reader = ScreenReader::Epoch(next.rx);
            *closed = retired;
            *retry_at = None;
            return retired;
        }
    }

    *closed = matches!(error, broadcast::error::RecvError::Closed);
    if retry_at.is_none() {
        eprintln!("terminal screen model unavailable ({error}); requesting repaint");
        let delay = if *closed {
            REPAINT_RETRY
        } else {
            Duration::ZERO
        };
        *retry_at = Some(tokio::time::Instant::now() + delay);
    }
    false
}

async fn wait_pause_request(gate: &Option<Arc<ReaderPauseGate>>) {
    match gate {
        Some(g) => g.wait_pause_requested().await,
        None => std::future::pending().await,
    }
}

async fn recv_remote_size(
    remote: &mut Option<broadcast::Receiver<(u16, u16)>>,
) -> Option<(u16, u16)> {
    let rx = remote.as_mut()?;
    loop {
        match rx.recv().await {
            Ok(sz) => return Some(sz),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => {
                *remote = None;
                return None;
            }
        }
    }
}

struct CloseViewerOutputOnExit(Weak<ScreenModelBackend>);

impl Drop for CloseViewerOutputOnExit {
    fn drop(&mut self) {
        if let Some(model) = self.0.upgrade() {
            model.close_viewer_output();
        }
    }
}

async fn read_screen(
    backend: Weak<ScreenModelBackend>,
    mut reader: ScreenReader,
    mut remote_sizes: Option<broadcast::Receiver<(u16, u16)>>,
    screen_invalidated: Arc<Notify>,
    pause_gate: Option<Arc<ReaderPauseGate>>,
    mut pending_chunk: Option<ScreenChunk>,
) {
    use broadcast::error::RecvError;
    use tokio::time::{sleep_until, Instant};

    let _close_viewer_output = CloseViewerOutputOnExit(backend.clone());

    enum Event {
        Invalidated,
        Retry,
        Output(Result<ScreenChunk, RecvError>),
        RemoteResize((u16, u16)),
        Settled,
        SyncExpired,
    }
    let mut tracker = FrameProofTracker::default();
    let mut phase = RecoveryPhase::None;
    let mut retry_at = None;
    let mut settle_at = None;
    let mut backoff = REPAINT_RETRY;
    let mut closed = false;
    loop {
        if let Some(gate) = &pause_gate {
            gate.wait_if_paused().await;
        }
        let sync_deadline = backend.upgrade().and_then(|model| {
            model
                .with_parsers(|parsers| parsers.screen.synchronized_update_deadline())
                .flatten()
        });
        let event = if let Some(chunk) = pending_chunk.take() {
            Event::Output(Ok(chunk))
        } else {
            tokio::select! {
                biased;
                _ = wait_pause_request(&pause_gate), if pause_gate.is_some() => {
                    continue;
                }
                _ = screen_invalidated.notified() => Event::Invalidated,
                _ = sleep_until(retry_at.unwrap_or_else(Instant::now)),
                    if retry_at.is_some() => Event::Retry,
                Some(sz) = recv_remote_size(&mut remote_sizes), if remote_sizes.is_some() => {
                    Event::RemoteResize(sz)
                }
                _ = sleep_until(sync_deadline.map(Instant::from_std).unwrap_or_else(Instant::now)),
                    if sync_deadline.is_some() => Event::SyncExpired,
                received = reader.recv(), if !closed => Event::Output(received),
                _ = sleep_until(settle_at.unwrap_or_else(Instant::now)),
                    if settle_at.is_some() => Event::Settled,
            }
        };
        let Some(model) = backend.upgrade() else {
            break;
        };
        match event {
            Event::SyncExpired => {
                model.with_parsers(|parsers| {
                    if let Some(commit) = parsers
                        .screen
                        .finish_expired_synchronized_update(std::time::Instant::now())
                    {
                        // Query replies belong to the native backend owner, never a second mirror.
                        model.send_viewer_output(commit.bytes);
                    }
                });
            }
            Event::RemoteResize((cols, rows)) => {
                model.apply_remote_resize(cols, rows);
            }
            Event::Output(Ok(ScreenChunk::Epoch(LosslessChunk::Seed {
                epoch,
                cols,
                rows,
                bytes,
            }))) => {
                let mut next = ScreenParsers::new(cols, rows);
                let res = catch_unwind(AssertUnwindSafe(|| {
                    if !bytes.is_empty() {
                        next.process(&bytes);
                    }
                    next.screen.at_snapshot_boundary()
                }));
                let applied = {
                    let mut size = model.size.lock().unwrap();
                    let mut slot = model.parsers.lock().unwrap();
                    match res {
                        Ok(true) => {
                            let repaint = next
                                .screen
                                .serialize_snapshot(DEFAULT_SNAPSHOT_SCROLLBACK_LINES);
                            *slot = Some(next);
                            model.send_viewer_output(repaint);
                            *size = (cols, rows);
                            model.output_coherent.store(true, Ordering::Release);
                            if let Some(ep) = model.consumer_epoch.lock().unwrap().as_ref() {
                                ep.mark_applied(epoch);
                            }
                            true
                        }
                        Ok(false) | Err(_) => {
                            *slot = None;
                            model.output_coherent.store(false, Ordering::Release);
                            model.parser_faulted.store(true, Ordering::Release);
                            model.screen_invalidated.notify_one();
                            false
                        }
                    }
                };
                if applied {
                    let _ = model.size_events.send((cols, rows));
                    tracker = FrameProofTracker::default();
                    phase = RecoveryPhase::None;
                    retry_at = None;
                    settle_at = None;
                    backoff = REPAINT_RETRY;
                }
            }
            Event::Output(Ok(ScreenChunk::Epoch(LosslessChunk::Delta {
                epoch,
                mut bytes,
            }))) => {
                let mut trailing_error = None;
                while bytes.len() < COALESCE_BUDGET_BYTES {
                    match reader.try_recv() {
                        TryRecvOutcome::Chunk(ScreenChunk::Epoch(LosslessChunk::Delta {
                            epoch: next_epoch,
                            bytes: more,
                        })) if next_epoch == epoch => {
                            bytes.extend_from_slice(&more);
                        }
                        TryRecvOutcome::Chunk(other) => {
                            pending_chunk = Some(other);
                            break;
                        }
                        TryRecvOutcome::Empty => break,
                        TryRecvOutcome::Error(error) => {
                            trailing_error = Some(error);
                            break;
                        }
                    }
                }
                model.with_parsers(|parsers| {
                    tracker.feed(&bytes);
                    let committed = parsers.process(&bytes);
                    model.note_paint();
                    model.send_viewer_output(committed);
                });
                if let Some(error) = trailing_error {
                    if handle_reader_error(
                        &model,
                        &mut reader,
                        error,
                        &mut closed,
                        &mut settle_at,
                        &mut phase,
                        &mut retry_at,
                        &mut pending_chunk,
                    ) {
                        break;
                    }
                }
            }
            Event::Output(Ok(ScreenChunk::Legacy(mut bytes))) => {
                let mut trailing_error = None;
                if phase == RecoveryPhase::None {
                    while bytes.len() < COALESCE_BUDGET_BYTES {
                        match reader.try_recv() {
                            TryRecvOutcome::Chunk(ScreenChunk::Legacy(chunk)) => {
                                bytes.extend_from_slice(&chunk);
                            }
                            TryRecvOutcome::Chunk(other) => {
                                pending_chunk = Some(other);
                                break;
                            }
                            TryRecvOutcome::Empty => break,
                            TryRecvOutcome::Error(error) => {
                                trailing_error = Some(error);
                                break;
                            }
                        }
                    }
                }
                let processed = model
                    .with_parsers(|parsers| {
                        tracker.feed(&bytes);
                        let committed = parsers.process(&bytes);
                        model.note_paint();
                        model.send_viewer_output(committed);
                    })
                    .is_some();
                if let Some(error) = trailing_error {
                    if handle_reader_error(
                        &model,
                        &mut reader,
                        error,
                        &mut closed,
                        &mut settle_at,
                        &mut phase,
                        &mut retry_at,
                        &mut pending_chunk,
                    ) {
                        break;
                    }
                    continue;
                }
                if !processed {
                    continue;
                }
                let proof = tracker.proof();
                match phase {
                    RecoveryPhase::AwaitingNudgeEpoch {
                        strategy,
                        nudge_cols,
                        target_cols,
                        target_rows,
                    } => {
                        let composer_witnessed = !proof.in_sync_update
                            && !proof.cursor_hidden
                            && model.nudge_epoch_witnessed(strategy, nudge_cols, target_rows);
                        let cleared_setup_witnessed = proof.saw_full_screen_clear
                            && proof.completed_cleared_frame
                            && !proof.in_sync_update
                            && !proof.cursor_hidden
                            && model.has_setup_screen(strategy, nudge_cols, target_rows);
                        if composer_witnessed || cleared_setup_witnessed {
                            settle_at = None;
                            match model.begin_target_frame(&mut reader, target_cols, target_rows) {
                                Ok(true) => {
                                    tracker = FrameProofTracker::default();
                                    phase = RecoveryPhase::AwaitingTargetFrame {
                                        strategy,
                                        target_cols,
                                        target_rows,
                                    };
                                    retry_at = Some(Instant::now() + REPAINT_RETRY);
                                }
                                Ok(false) | Err(_) => {
                                    phase = RecoveryPhase::Pending;
                                }
                            }
                        } else if proof.saw_full_screen_clear
                            && !proof.in_sync_update
                            && !proof.cursor_hidden
                            && model.has_setup_screen(strategy, nudge_cols, target_rows)
                        {
                            settle_at = Some(Instant::now() + REPAINT_SETTLE);
                        } else {
                            settle_at = None;
                        }
                    }
                    RecoveryPhase::AwaitingTargetFrame {
                        strategy,
                        target_cols,
                        target_rows,
                    } => {
                        if proof.saw_full_screen_clear
                            && proof.completed_cleared_frame
                            && !proof.in_sync_update
                            && !proof.cursor_hidden
                            && (model.confirm_target_composer(strategy, target_cols, target_rows)
                                || model.confirm_target_setup_screen(
                                    strategy,
                                    target_cols,
                                    target_rows,
                                ))
                        {
                            phase = RecoveryPhase::None;
                            retry_at = None;
                            settle_at = None;
                            backoff = REPAINT_RETRY;
                        } else if proof.saw_full_screen_clear
                            && !proof.in_sync_update
                            && !proof.cursor_hidden
                            && model.has_setup_screen(strategy, target_cols, target_rows)
                        {
                            settle_at = Some(Instant::now() + REPAINT_SETTLE);
                        } else {
                            settle_at = None;
                        }
                    }
                    RecoveryPhase::AwaitingSettledFrame { .. } => {
                        settle_at = if proof.in_sync_update || proof.cursor_hidden {
                            None
                        } else {
                            Some(Instant::now() + REPAINT_SETTLE)
                        };
                    }
                    RecoveryPhase::None | RecoveryPhase::Pending => {}
                }
            }
            Event::Settled => {
                settle_at = None;
                let proof = tracker.proof();
                match phase {
                    RecoveryPhase::AwaitingNudgeEpoch {
                        strategy,
                        nudge_cols,
                        target_cols,
                        target_rows,
                    } => {
                        if reader.is_empty()
                            && proof.saw_full_screen_clear
                            && !proof.in_sync_update
                            && !proof.cursor_hidden
                            && model.has_setup_screen(strategy, nudge_cols, target_rows)
                        {
                            match model.begin_target_frame(&mut reader, target_cols, target_rows) {
                                Ok(true) => {
                                    tracker = FrameProofTracker::default();
                                    phase = RecoveryPhase::AwaitingTargetFrame {
                                        strategy,
                                        target_cols,
                                        target_rows,
                                    };
                                    retry_at = Some(Instant::now() + REPAINT_RETRY);
                                }
                                Ok(false) | Err(_) => {
                                    phase = RecoveryPhase::Pending;
                                }
                            }
                        }
                    }
                    RecoveryPhase::AwaitingTargetFrame {
                        strategy,
                        target_cols,
                        target_rows,
                    } => {
                        if reader.is_empty()
                            && proof.saw_full_screen_clear
                            && !proof.in_sync_update
                            && !proof.cursor_hidden
                            && model.confirm_target_setup_screen(strategy, target_cols, target_rows)
                        {
                            phase = RecoveryPhase::None;
                            retry_at = None;
                            backoff = REPAINT_RETRY;
                        }
                    }
                    RecoveryPhase::AwaitingSettledFrame {
                        target_cols,
                        target_rows,
                    } => {
                        if reader.is_empty()
                            && !proof.in_sync_update
                            && !proof.cursor_hidden
                            && model.confirm_settled_frame(target_cols, target_rows)
                        {
                            phase = RecoveryPhase::None;
                            retry_at = None;
                            backoff = REPAINT_RETRY;
                        }
                    }
                    RecoveryPhase::None | RecoveryPhase::Pending => {}
                }
            }
            Event::Retry => {
                settle_at = None;
                if closed {
                    if model.inner.check_input_health() == crate::InputHealth::Dead {
                        break;
                    }
                    let (next_reader, next_epoch) = ScreenReader::open(model.inner.as_ref());
                    reader = next_reader;
                    *model.consumer_epoch.lock().unwrap() = next_epoch;
                    closed = reader.is_closed();
                    if closed {
                        break;
                    }
                }
                if !closed {
                    tracker = FrameProofTracker::default();
                    phase = match model.repaint_witness {
                        RepaintWitness::FullWidthComposer(strategy) => {
                            match model.begin_nudge_epoch(&mut reader) {
                                Ok((nudge_cols, target_cols, target_rows)) => {
                                    RecoveryPhase::AwaitingNudgeEpoch {
                                        strategy,
                                        nudge_cols,
                                        target_cols,
                                        target_rows,
                                    }
                                }
                                Err(_) => RecoveryPhase::Pending,
                            }
                        }
                        RepaintWitness::SettledFrame => {
                            match model.request_settled_repaint(&mut reader) {
                                Ok((target_cols, target_rows)) => {
                                    RecoveryPhase::AwaitingSettledFrame {
                                        target_cols,
                                        target_rows,
                                    }
                                }
                                Err(_) => RecoveryPhase::Pending,
                            }
                        }
                    };
                }
                retry_at = Some(Instant::now() + backoff);
                backoff = (backoff * 2).min(REPAINT_MAX_RETRY);
            }
            Event::Output(Err(error)) => {
                if handle_reader_error(
                    &model,
                    &mut reader,
                    error,
                    &mut closed,
                    &mut settle_at,
                    &mut phase,
                    &mut retry_at,
                    &mut pending_chunk,
                ) {
                    break;
                }
            }
            Event::Invalidated => {
                let faulted = model.parser_faulted.swap(false, Ordering::AcqRel);
                let resized = model.resize_invalidated.swap(false, Ordering::AcqRel);
                if matches!(reader, ScreenReader::Epoch(_)) {
                    if faulted && model.parsers.lock().unwrap().is_none() {
                        pending_chunk = None;
                        settle_at = None;
                        phase = RecoveryPhase::Pending;
                        retry_at = None;
                        if let Some(next) = model.inner.attach_lossless_epoch() {
                            let retired = next.epoch.is_retired();
                            *model.consumer_epoch.lock().unwrap() = Some(next.epoch);
                            reader = ScreenReader::Epoch(next.rx);
                            closed = retired;
                            if retired {
                                break;
                            }
                        }
                    }
                    continue;
                }
                if model.parsers.lock().unwrap().is_none() {
                    settle_at = None;
                    phase = RecoveryPhase::Pending;
                    if resized {
                        backoff = REPAINT_RETRY;
                        retry_at = Some(Instant::now());
                    } else if retry_at.is_none() {
                        eprintln!(
                            "terminal screen model unavailable (parser fault); requesting repaint"
                        );
                        retry_at = Some(Instant::now());
                    }
                }
            }
        }
    }
}

#[doc(hidden)]
pub fn draft_panes_from_ansi(bytes: &[u8], cols: u16, rows: u16) -> (String, String) {
    captured_draft_panes(bytes, cols, rows, None)
}

#[doc(hidden)]
pub fn captured_draft_panes(
    bytes: &[u8],
    cols: u16,
    rows: u16,
    strategy: Option<TuiSubmitStrategy>,
) -> (String, String) {
    let mut screen = MuxScreen::new(cols, rows, 0);
    let _ = screen.feed(bytes);
    ScreenParsers { screen }.draft_panes(strategy)
}

#[derive(Clone, Copy, Debug, Default)]
struct FrameProof {
    saw_full_screen_clear: bool,
    in_sync_update: bool,
    cursor_hidden: bool,
    painted_after_clear: bool,
    completed_cleared_frame: bool,
}

impl FrameProof {
    fn revoke_clear(&mut self) {
        self.saw_full_screen_clear = false;
        self.painted_after_clear = false;
        self.completed_cleared_frame = false;
    }
}

#[derive(Default)]
enum ScanState {
    #[default]
    Ground,
    Esc,
    Csi {
        private: bool,
        buf: Vec<u8>,
    },
    Osc,
    OscEsc,
}

/// Lightweight CSI/ESC witness tracker for recovery frame-bracket verification
/// (`ESC c`, `CSI 2 J`, `CSI ? 2026 h/l`, `CSI ? 25 h/l`, alt-screen switches).
#[derive(Default)]
struct FrameProofTracker {
    state: ScanState,
    frame: FrameProof,
}

impl FrameProofTracker {
    fn proof(&self) -> FrameProof {
        self.frame
    }

    fn feed(&mut self, bytes: &[u8]) {
        for &b in bytes {
            match &mut self.state {
                ScanState::Ground => match b {
                    0x1b => self.state = ScanState::Esc,
                    0x21..=0x7e | 0x80..=0xff
                        if self.frame.saw_full_screen_clear
                            && (self.frame.in_sync_update || self.frame.cursor_hidden) =>
                    {
                        self.frame.painted_after_clear = true;
                    }
                    _ => {}
                },
                ScanState::Esc => match b {
                    b'[' => {
                        self.state = ScanState::Csi {
                            private: false,
                            buf: Vec::new(),
                        };
                    }
                    b']' => self.state = ScanState::Osc,
                    b'c' => {
                        self.frame.saw_full_screen_clear = true;
                        self.frame.in_sync_update = false;
                        self.frame.cursor_hidden = false;
                        self.frame.painted_after_clear = false;
                        self.frame.completed_cleared_frame = false;
                        self.state = ScanState::Ground;
                    }
                    _ => self.state = ScanState::Ground,
                },
                ScanState::Osc => match b {
                    0x07 => self.state = ScanState::Ground,
                    0x1b => self.state = ScanState::OscEsc,
                    _ => {}
                },
                ScanState::OscEsc => {
                    self.state = if b == b'\\' {
                        ScanState::Ground
                    } else {
                        ScanState::Osc
                    };
                }
                ScanState::Csi { private, buf } => match b {
                    b'?' if buf.is_empty() && !*private => {
                        *private = true;
                    }
                    0x30..=0x3f => {
                        if buf.len() < 64 {
                            buf.push(b);
                        }
                    }
                    0x20..=0x2f => {}
                    0x40..=0x7e => {
                        let is_private = *private;
                        let params = std::mem::take(buf);
                        self.state = ScanState::Ground;
                        self.dispatch_csi(is_private, &params, b);
                    }
                    _ => self.state = ScanState::Ground,
                },
            }
        }
    }

    fn dispatch_csi(&mut self, private: bool, raw_params: &[u8], final_byte: u8) {
        let params: Vec<u16> = if raw_params.is_empty() {
            Vec::new()
        } else {
            String::from_utf8_lossy(raw_params)
                .split(';')
                .filter_map(|p| p.parse::<u16>().ok())
                .collect()
        };

        if !private {
            if final_byte == b'J' && params.as_slice() == [2] {
                self.frame.saw_full_screen_clear = true;
                self.frame.painted_after_clear = false;
                self.frame.completed_cleared_frame = false;
            }
            return;
        }

        match final_byte {
            b'h' => {
                let mut saw_buffer_switch = false;
                let enters_sync = params.contains(&2026);
                for &p in &params {
                    match p {
                        47 | 1047 | 1049 => {
                            saw_buffer_switch = true;
                            self.frame.revoke_clear();
                        }
                        2026 => {
                            self.frame.in_sync_update = true;
                            self.frame.completed_cleared_frame = false;
                        }
                        25 => {
                            if self.frame.cursor_hidden
                                && !self.frame.in_sync_update
                                && !enters_sync
                                && !saw_buffer_switch
                                && self.frame.saw_full_screen_clear
                                && self.frame.painted_after_clear
                            {
                                self.frame.completed_cleared_frame = true;
                            }
                            self.frame.cursor_hidden = false;
                        }
                        _ => {}
                    }
                }
                if saw_buffer_switch {
                    self.frame.revoke_clear();
                }
            }
            b'l' => {
                let mut saw_buffer_switch = false;
                let hides_cursor = params.contains(&25);
                for &p in &params {
                    match p {
                        47 | 1047 | 1049 => {
                            saw_buffer_switch = true;
                            self.frame.revoke_clear();
                        }
                        25 => {
                            self.frame.cursor_hidden = true;
                            self.frame.completed_cleared_frame = false;
                        }
                        2026 => {
                            if self.frame.in_sync_update
                                && !self.frame.cursor_hidden
                                && !hides_cursor
                                && !saw_buffer_switch
                                && self.frame.saw_full_screen_clear
                                && self.frame.painted_after_clear
                            {
                                self.frame.completed_cleared_frame = true;
                            }
                            self.frame.in_sync_update = false;
                        }
                        _ => {}
                    }
                }
                if saw_buffer_switch {
                    self.frame.revoke_clear();
                }
            }
            _ => {}
        }
    }
}

impl TerminalBackend for ScreenModelBackend {
    fn attach(&self) -> TerminalAttachment {
        let writer = self.inner.attach().writer;
        // The receiver is cut under the publication lock, not at the lagging raw source.
        let _parsers = self.parsers.lock().unwrap();
        let reader = self.subscribe_viewer_output().unwrap_or_else(|| {
            let (_tx, rx) = broadcast::channel(1);
            rx
        });
        TerminalAttachment { reader, writer }
    }

    fn attach_with_snapshot(
        &self,
    ) -> Result<(TerminalAttachment, Option<TerminalSnapshot>), String> {
        // Obtain the native writer outside parser/publication locking to preserve mux lock order.
        let writer = self.inner.attach().writer;
        let slot = self
            .parsers
            .lock()
            .map_err(|_| "screen model parser lock poisoned")?;
        if !self.output_coherent.load(Ordering::Acquire) || !self.consumer_epoch_coherent() {
            return Err("terminal screen model is not coherent".into());
        }
        let model = slot
            .as_ref()
            .ok_or("terminal screen model is unavailable")?;
        if !model.screen.at_snapshot_boundary() {
            return Err("terminal screen model is awaiting a complete native frame".into());
        }
        let (cols, rows) = model.screen.size();
        let snapshot = TerminalSnapshot {
            cols,
            rows,
            bytes: model
                .screen
                .serialize_snapshot(DEFAULT_SNAPSHOT_SCROLLBACK_LINES),
        };
        let reader = self
            .subscribe_viewer_output()
            .ok_or_else(|| "terminal screen model is closed".to_string())?;
        let attachment = TerminalAttachment { reader, writer };
        Ok((attachment, Some(snapshot)))
    }

    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        let mut size = self.size.lock().unwrap();
        self.inner.resize(cols, rows)?;
        *self.delivery_stuck.lock().unwrap() = None;
        let mut parsers = self.parsers.lock().unwrap();
        self.nudged_width.store(false, Ordering::Release);
        if self.output_coherent.load(Ordering::Acquire) && self.consumer_epoch_coherent() {
            self.with_locked_parsers(&mut parsers, |model| {
                model.screen.resize(cols, rows);
            });
        } else {
            *parsers = None;
            self.resize_invalidated.store(true, Ordering::Release);
            self.screen_invalidated.notify_one();
        }
        *size = (cols, rows);
        let _ = self.size_events.send((cols, rows));
        Ok(())
    }

    fn subscribe_size(&self) -> Option<broadcast::Receiver<(u16, u16)>> {
        Some(self.size_events.subscribe())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some(*self.size.lock().unwrap())
    }

    fn requires_initial_snapshot(&self) -> bool {
        true
    }

    fn snapshot(&self) -> Option<TerminalSnapshot> {
        self.input_screen(|model| {
            let (cols, rows) = model.screen.size();
            let bytes = model
                .screen
                .serialize_snapshot(DEFAULT_SNAPSHOT_SCROLLBACK_LINES);
            TerminalSnapshot { cols, rows, bytes }
        })
    }

    fn native_input_snapshot(&self) -> Result<Option<TerminalSnapshot>, String> {
        let snap = self.inner.native_input_snapshot()?;
        if snap.is_none()
            && (!self.output_coherent.load(Ordering::Acquire) || !self.consumer_epoch_coherent())
        {
            return Err("screen model consumer not coherent".into());
        }
        Ok(snap)
    }

    fn record_human_input(&self) {
        ScreenModelBackend::record_human_input(self);
    }

    fn record_key_input(&self) {
        self.human_input.record_key_input();
    }

    fn key_input_snapshot(&self) -> Option<(u64, Option<Instant>)> {
        Some(self.human_input.key_input_snapshot())
    }

    fn key_write_fence(&self) -> Option<Arc<Mutex<()>>> {
        Some(self.key_write_fence.clone())
    }

    fn intercept_pre_enter_paste(&self) -> Option<Arc<PreEnterPasteState>> {
        let gate = self.pre_enter_paste.lock().unwrap().clone()?;
        if gate.is_revoked() {
            return None;
        }
        gate.mark_interrupted();
        Some(gate)
    }

    fn revoke_pre_enter_paste(&self) {
        if let Some(gate) = self.pre_enter_paste.lock().unwrap().take() {
            gate.revoke();
        }
    }

    fn saved_drafts(&self) -> Vec<String> {
        let pending = self.interrupted_clear.lock().unwrap();
        let mut drafts = self.manual_drafts.lock().unwrap().clone();
        if let Some((text, _)) = pending.as_ref() {
            if !drafts.contains(text) {
                drafts.push(text.clone());
            }
        }
        drafts
    }

    fn human_input_snapshot(&self) -> HumanInputSnapshot {
        ScreenModelBackend::human_input_snapshot(self)
    }

    fn waiting_delivery_notices(&self) -> Option<&Arc<WaitingDeliveryNotice>> {
        Some(&self.waiting_delivery_notice)
    }

    fn set_delivery_stuck(&self, reason: Option<String>) {
        ScreenModelBackend::set_delivery_stuck(self, reason);
    }

    fn delivery_stuck_reason(&self) -> Option<String> {
        ScreenModelBackend::delivery_stuck_reason(self)
    }

    fn begin_automated_fenced_write(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> PendingAutomatedWrite {
        if !self.input_screen_available() {
            return PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(
                "screen model is not coherent".into(),
            )));
        }
        *self.last_daemon_write.lock().unwrap() = Some(Instant::now());
        self.inner
            .begin_automated_fenced_write(bytes, expected_mux_viewer_seq)
    }

    fn begin_automated_delivery_write(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> PendingAutomatedWrite {
        if !self.input_screen_available() {
            return PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(
                "screen model is not coherent".into(),
            )));
        }
        *self.last_daemon_write.lock().unwrap() = Some(Instant::now());
        self.inner
            .begin_automated_delivery_write(bytes, expected_mux_viewer_seq)
    }

    fn check_input_health(&self) -> crate::InputHealth {
        self.inner.check_input_health()
    }
}
