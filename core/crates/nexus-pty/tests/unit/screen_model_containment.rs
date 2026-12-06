mod screen_model_containment {
    use crate::screen_model::{RepaintWitness, ScreenModelBackend};
    use crate::{TerminalAttachment, TerminalBackend, TuiSubmitStrategy};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::time::{Duration, Instant};
    use tokio::sync::{broadcast, mpsc};

    struct TestBackend {
        outputs: broadcast::Sender<Vec<u8>>,
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
        size: Mutex<(u16, u16)>,
        resizes: Mutex<Vec<(u16, u16)>>,
        lag_on_attach: AtomicBool,
        native_viewport: AtomicBool,
        fail_resize: AtomicBool,
        resize_attempts: AtomicUsize,
    }

    struct TestWriter(Arc<Mutex<Vec<Vec<u8>>>>);
    impl crate::TerminalWriter for TestWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.0.lock().unwrap().push(bytes.to_vec());
            Ok(())
        }
    }

    impl TerminalBackend for TestBackend {
        fn attach(&self) -> TerminalAttachment {
            let reader = self.outputs.subscribe();
            if self.lag_on_attach.swap(false, Ordering::SeqCst) {
                for _ in 0..33 {
                    let _ = self.outputs.send(b"pre-reset output".to_vec());
                }
            }
            TerminalAttachment {
                reader,
                writer: Arc::new(TestWriter(self.writes.clone())),
            }
        }

        fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
            self.resize_attempts.fetch_add(1, Ordering::SeqCst);
            if self.fail_resize.load(Ordering::SeqCst) {
                return Err("fixture resize refused".into());
            }
            *self.size.lock().unwrap() = (cols, rows);
            self.resizes.lock().unwrap().push((cols, rows));
            Ok(())
        }

        fn current_size(&self) -> Option<(u16, u16)> {
            Some(*self.size.lock().unwrap())
        }

        fn native_input_snapshot(&self) -> Result<Option<crate::TerminalSnapshot>, String> {
            Ok(self
                .native_viewport
                .load(Ordering::SeqCst)
                .then(|| crate::TerminalSnapshot {
                    cols: 80,
                    rows: 24,
                    bytes: b"native fixture viewport".to_vec(),
                }))
        }
    }

    fn fixture() -> (Arc<TestBackend>, Arc<ScreenModelBackend>) {
        fixture_with(
            false,
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Claude),
        )
    }

    fn test_backend(lag_on_attach: bool) -> Arc<TestBackend> {
        let (outputs, _) = broadcast::channel(32);
        Arc::new(TestBackend {
            outputs,
            writes: Arc::new(Mutex::new(Vec::new())),
            size: Mutex::new((80, 24)),
            resizes: Mutex::new(Vec::new()),
            lag_on_attach: AtomicBool::new(lag_on_attach),
            native_viewport: AtomicBool::new(false),
            fail_resize: AtomicBool::new(false),
            resize_attempts: AtomicUsize::new(0),
        })
    }

    fn fixture_with(
        lag_on_attach: bool,
        witness: RepaintWitness,
    ) -> (Arc<TestBackend>, Arc<ScreenModelBackend>) {
        let backend = test_backend(lag_on_attach);
        let model = ScreenModelBackend::wrap_with_witness(backend.clone(), witness);
        (backend, model)
    }

    /// The model's reader thread held at its loop top, so a test can fault the
    /// parser and queue output before recovery runs (T-1072).
    fn paused_fixture() -> (
        Arc<TestBackend>,
        Arc<ScreenModelBackend>,
        Arc<crate::screen_model::ReaderPauseGate>,
    ) {
        let backend = test_backend(false);
        let gate = Arc::new(crate::screen_model::ReaderPauseGate::new());
        let model = ScreenModelBackend::wrap_with_reader_gate_for_test(
            backend.clone(),
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Claude),
            gate.clone(),
        );
        gate.pause();
        let reached = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(2), gate.wait_until_paused()).await
            });
        assert!(
            reached.is_ok(),
            "screen model reader reaches the pause gate"
        );
        (backend, model, gate)
    }

    /// A bounded receive: a viewer that never gets its bytes fails the test
    /// instead of hanging the build slot (T-1072).
    fn recv_within(rx: &mut broadcast::Receiver<Vec<u8>>, timeout: Duration) -> Option<Vec<u8>> {
        let deadline = Instant::now() + timeout;
        loop {
            match rx.try_recv() {
                Ok(bytes) => return Some(bytes),
                Err(broadcast::error::TryRecvError::Empty) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => return None,
            }
        }
    }

    fn wait_for(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        while !condition() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        condition()
    }

    fn assert_unavailable(model: &ScreenModelBackend) {
        assert!(!model.input_screen_available());
        assert!(model.snapshot().is_none());
        assert!(model.contents().is_empty());
        assert!(model.non_dim_contents().is_empty());
        assert_eq!(
            model.draft_panes_for(TuiSubmitStrategy::Claude),
            Default::default()
        );
        assert_eq!(
            model.draft_panes_for(TuiSubmitStrategy::Antigravity),
            Default::default()
        );
        assert!(
            !model
                .paste_view(TuiSubmitStrategy::Antigravity)
                .output_coherent
        );
    }

    #[test]
    fn t544_native_viewport_cannot_authorize_keys_while_output_is_unavailable() {
        let (backend, model) = fixture();
        backend.native_viewport.store(true, Ordering::SeqCst);
        assert_eq!(
            model.with_input_frame(TuiSubmitStrategy::Antigravity, |frame| frame.full),
            Some(String::from("native fixture viewport"))
        );
        let _: Option<()> = model.with_parsers(|_| panic!("simulated screen model loss"));
        assert_unavailable(&model);
        let writer = model.attach().writer;
        let outcome = model.with_input_frame(TuiSubmitStrategy::Antigravity, |_| {
            writer.write_bytes(b"\r")
        });
        assert!(outcome.is_none());
        assert!(backend.writes.lock().unwrap().is_empty());
    }

    #[test]
    fn t503_parser_fault_quarantines_both_views_without_poisoning_other_sessions() {
        let (backend, model) = fixture();
        let (other, healthy) = fixture();
        let fault: Option<()> = model.with_parsers(|parsers| {
            parsers.process(b"partially updated fixture");
            panic!("simulated parser failure");
        });
        assert!(fault.is_none());
        assert_unavailable(&model);
        assert!(model.resize(90, 18).is_ok());
        assert_eq!(model.current_size(), Some((90, 18)));
        assert!(model.snapshot().is_none());
        let mut viewers = model.attach().reader;
        backend.outputs.send(b"\x1b[?2004h".to_vec()).unwrap();
        assert_eq!(
            recv_within(&mut viewers, Duration::from_secs(2)).as_deref(),
            Some(&b"\x1b[?2004h"[..])
        );
        backend.outputs.send(b"\x1b[6n".to_vec()).unwrap();

        other.outputs.send(b"other session".to_vec()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            healthy.contents().contains("other session")
        }));
        assert!(healthy.snapshot().is_some());
        assert!(backend.writes.lock().unwrap().is_empty());

        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().last() == Some(&(89, 18))
        }));
        let (cols, rows) = model.current_size().unwrap();
        let nudge_border = "─".repeat(usize::from(cols - 1));
        let phase1 =
            format!("\x1b[?2026h\x1b[2J\x1b[H{nudge_border}\r\n❯ \r\n{nudge_border}\x1b[?2026l");
        backend.outputs.send(phase1.into_bytes()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().last() == Some(&(90, 18))
        }));
        assert_unavailable(&model);

        let border = "─".repeat(cols.into());
        let repaint = format!(
            "\x1b[2J\x1b[3J\x1b[H\x1b[?2026hclean repaint\r\n{border}\r\n❯ \r\n{border}\x1b[?2026l"
        );
        backend.outputs.send(repaint.into_bytes()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            model.input_screen_available()
        }));
        assert!(model.contents().starts_with("clean repaint\n"));
        assert_eq!(
            model
                .snapshot()
                .map(|snapshot| (snapshot.cols, snapshot.rows)),
            Some((cols, rows))
        );
    }

    // T-1072: t503 hung because viewer output was lost while the parser was
    // quarantined, and the test waited for it with no timeout. Both loss paths
    // are pinned here deterministically with the reader pause gate.
    #[test]
    fn t1072_output_queued_before_a_repaint_still_reaches_viewers() {
        let (backend, model, gate) = paused_fixture();
        let mut viewers = model.attach().reader;
        let fault: Option<()> = model.with_parsers(|_| panic!("simulated parser failure"));
        assert!(fault.is_none());
        // Queued while the reader is held: recovery's resubscribe used to drop it.
        backend.outputs.send(b"\x1b[?2004h".to_vec()).unwrap();
        gate.resume();
        assert_eq!(
            recv_within(&mut viewers, Duration::from_secs(2)).as_deref(),
            Some(&b"\x1b[?2004h"[..])
        );
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().last() == Some(&(79, 24))
        }));
        assert_unavailable(&model);
        assert!(backend.writes.lock().unwrap().is_empty());
    }

    #[test]
    fn t1072_output_while_no_parser_exists_still_reaches_viewers_unanswered() {
        let (backend, model, gate) = paused_fixture();
        let mut viewers = model.attach().reader;
        // The repaint request fails, so recovery leaves no parser until its retry.
        backend.fail_resize.store(true, Ordering::SeqCst);
        let fault: Option<()> = model.with_parsers(|_| panic!("simulated parser failure"));
        assert!(fault.is_none());
        gate.resume();
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resize_attempts.load(Ordering::SeqCst) >= 1
        }));
        assert!(
            model.with_parsers(|_| ()).is_none(),
            "no parser while recovery waits"
        );

        backend.outputs.send(b"\x1b[?2004h".to_vec()).unwrap();
        assert_eq!(
            recv_within(&mut viewers, Duration::from_secs(2)).as_deref(),
            Some(&b"\x1b[?2004h"[..])
        );
        // A query passes to viewers like any output, and the model answers nothing.
        backend.outputs.send(b"\x1b[6n".to_vec()).unwrap();
        assert_eq!(
            recv_within(&mut viewers, Duration::from_secs(2)).as_deref(),
            Some(&b"\x1b[6n"[..])
        );
        assert!(backend.writes.lock().unwrap().is_empty());
        assert_unavailable(&model);
    }

    #[test]
    fn reviewer_t544_closed_composer_only_is_not_complete_repaint_proof() {
        let (backend, model) = fixture_with(
            true,
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                && model.with_parsers(|_| ()).is_some()
        }));
        assert_unavailable(&model);

        // Differential closed-composer-only update in Phase 1 (80 cols while nudged to 79).
        let border80 = "─".repeat(80);
        let partial = format!("\x1b[1;1H{border80}\r\n> \r\n{border80}\x1b[2;3H");
        backend.outputs.send(partial.as_bytes().to_vec()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_unavailable(&model);
        assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));

        // Advance cleanly to Phase 2 (80x24) by witnessing a real 79-col redraw.
        let border79 = "─".repeat(79);
        let nudge_frame =
            format!("\x1b[?2026h\x1b[2J\x1b[H{border79}\r\n> \r\n{border79}\x1b[?2026l");
        backend.outputs.send(nudge_frame.into_bytes()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
        }));
        assert_unavailable(&model);

        // Paul's exact control at restored width: closed 80-col composer without clear or BSU/ESU.
        backend.outputs.send(partial.into_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_unavailable(&model);
        assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));

        // Even with CSI 2 J, a frame without synchronized update completion (?2026h..?2026l)
        // must not restore coherence.
        let cleared_unsynced = format!("\x1b[2J\x1b[H{border80}\r\n> \r\n{border80}\x1b[2;3H");
        backend.outputs.send(cleared_unsynced.into_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_unavailable(&model);
        assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
    }

    #[test]
    fn t544_delayed_same_size_full_frame_before_nudge_epoch_is_rejected() {
        let (backend, model) = fixture_with(
            true,
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                && model.with_parsers(|_| ()).is_some()
        }));
        assert_unavailable(&model);

        // Emit a complete delayed pre-nudge 80-col full synced frame before Phase 1 ever sees
        // a 79-col redraw: its 80-col borders wrap on the 79-col parser, so Phase 1 never
        // advances and 80x24 is not even requested yet.
        let border80 = "─".repeat(80);
        let delayed_same_size = format!(
            "\x1b[2J\x1b[3J\x1b[H\x1b[?2026hstale 80-col screen\r\n{border80}\r\n> \r\n{border80}\r\n? for shortcuts\x1b[3;3H\x1b[?2026l"
        );
        backend
            .outputs
            .send(delayed_same_size.into_bytes())
            .unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_unavailable(&model);
        assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
        assert_eq!(backend.resizes.lock().unwrap().as_slice(), [(79, 24)]);
    }

    #[test]
    fn t544_lag_recovery_proves_two_phase_epoch_and_complete_synced_frame() {
        let (backend, model) = fixture_with(
            true,
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                && model.with_parsers(|_| ()).is_some()
        }));
        assert_unavailable(&model);

        // Plain non-composer text cannot satisfy Phase 1.
        backend
            .outputs
            .send(b"\x1b[2J\x1b[Hplain non-composer output".to_vec())
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert_unavailable(&model);
        assert_eq!(backend.resizes.lock().unwrap().as_slice(), [(79, 24)]);

        // Phase 1: source responds to SIGWINCH(79) with a 79-col synced composer repaint.
        let border79 = "─".repeat(79);
        let phase1 =
            format!("\x1b[?2026h\x1b[2J\x1b[Hheader\r\n{border79}\r\n> \r\n{border79}\x1b[?2026l");
        backend.outputs.send(phase1.into_bytes()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
        }));
        assert_unavailable(&model);

        // Phase 2 negative: footer-only synced update without full-screen clear stays unavailable.
        backend
            .outputs
            .send(b"\x1b[?2026h\x1b[Jfooter only\x1b[?2026l".to_vec())
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert_unavailable(&model);

        // Phase 2 split positive matching real agy 1.5.20: standalone CSI 2 J CSI 3 J CSI H,
        // then BSU ?2026h + first chunk (stays unavailable until closing ESU ?2026l).
        let border80 = "─".repeat(80);
        backend
            .outputs
            .send(b"\x1b[2J\x1b[3J\x1b[H".to_vec())
            .unwrap();
        backend
            .outputs
            .send(format!("\x1b[?2026hfresh repaint\r\n{border80}\r\n> \r\n").into_bytes())
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert_unavailable(&model);

        // Closing chunk without ESU ?2026l still stays unavailable while in_sync_update == true.
        backend
            .outputs
            .send(format!("{border80}\r\n? for shortcuts\x1b[3;3H").into_bytes())
            .unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert_unavailable(&model);

        // ESU ?2026l completes the cleared synced frame and restores coherence immediately.
        backend.outputs.send(b"\x1b[?2026l".to_vec()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            model.input_screen_available()
        }));
        assert!(model.composer_has_focus(TuiSubmitStrategy::Antigravity));
        assert!(model.contents().starts_with("fresh repaint\n"));
        assert_eq!(
            model
                .snapshot()
                .map(|snapshot| (snapshot.cols, snapshot.rows)),
            Some((80, 24))
        );
    }

    #[test]
    fn reviewer_t544_scrollback_erase_or_alt_exit_is_not_a_visible_screen_clear() {
        // Neither ED3 (scrollback-only), ?1049l (restoring main buffer without clearing), nor
        // ?1049h (alt-screen mode switch) proves active visible-grid erasure.
        for non_clear in ["\x1b[3J", "\x1b[?1049l", "\x1b[?1049h"] {
            let (backend, model) = fixture_with(
                true,
                RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
            );
            assert!(wait_for(Duration::from_secs(2), || {
                backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                    && model.with_parsers(|_| ()).is_some()
            }));
            let border79 = "─".repeat(79);
            backend
                .outputs
                .send(
                    format!("\x1b[?2026h\x1b[2J\x1b[H{border79}\r\n> \r\n{border79}\x1b[?2026l")
                        .into_bytes(),
                )
                .unwrap();
            assert!(wait_for(Duration::from_secs(2), || {
                backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
                    && model.with_parsers(|_| ()).is_some()
            }));
            assert_unavailable(&model);
            let border80 = "─".repeat(80);
            backend
                .outputs
                .send(
                    format!(
                        "{non_clear}\x1b[H\x1b[?2026h{border80}\r\n> \r\n{border80}\x1b[2;3H\x1b[?2026l"
                    )
                    .into_bytes(),
                )
                .unwrap();
            std::thread::sleep(Duration::from_millis(300));
            assert_unavailable(&model);
            assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
            assert!(backend.writes.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn reviewer_t544_clear_before_buffer_switch_or_origin_ed0_is_not_active_grid_clear() {
        let border79 = "─".repeat(79);
        let border80 = "─".repeat(80);
        let advance_to_phase2 = |backend: &Arc<TestBackend>, model: &Arc<ScreenModelBackend>| {
            assert!(wait_for(Duration::from_secs(2), || {
                backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                    && model.with_parsers(|_| ()).is_some()
            }));
            backend
                .outputs
                .send(
                    format!("\x1b[?2026h\x1b[2J\x1b[H{border79}\r\n> \r\n{border79}\x1b[?2026l")
                        .into_bytes(),
                )
                .unwrap();
            assert!(wait_for(Duration::from_secs(2), || {
                backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
                    && model.with_parsers(|_| ()).is_some()
            }));
            assert_unavailable(model);
        };

        for prefix in [
            // ED2 cleared the alternate buffer, not the restored main buffer.
            "\x1b[?1049h\x1b[2J\x1b[?1049l",
            "\x1b[?47h\x1b[2J\x1b[?47l",
            "\x1b[?1047h\x1b[2J\x1b[?1047l",
            // Origin-relative home is row 5, not physical row 1: ED0 leaves rows 1..4 untouched.
            "\x1b[5;24r\x1b[?6h\x1b[H\x1b[0J\x1b[?6l\x1b[r",
        ] {
            let (backend, model) = fixture_with(
                true,
                RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
            );
            advance_to_phase2(&backend, &model);
            backend
                .outputs
                .send(
                    format!(
                        "{prefix}\x1b[H\x1b[?2026h{border80}\r\n> \r\n{border80}\x1b[2;3H\x1b[?2026l"
                    )
                    .into_bytes(),
                )
                .unwrap();
            std::thread::sleep(Duration::from_millis(300));
            assert_unavailable(&model);
            assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
            assert!(backend.writes.lock().unwrap().is_empty());
        }

        // Compound DECRST `CSI ? 1049 ; 2026 l` and `CSI ? 2026 ; 1049 l` must both revoke
        // any prior ED2 proof rather than confirming on the restored buffer.
        for compound_close in ["\x1b[?1049;2026l", "\x1b[?2026;1049l"] {
            let (backend, model) = fixture_with(
                true,
                RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
            );
            advance_to_phase2(&backend, &model);
            backend
                .outputs
                .send(
                    format!(
                        "\x1b[?1049h\x1b[2J\x1b[H\x1b[?2026h{border80}\r\n> \r\n{border80}\x1b[2;3H{compound_close}"
                    )
                    .into_bytes(),
                )
                .unwrap();
            std::thread::sleep(Duration::from_millis(300));
            assert_unavailable(&model);
            assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
            assert!(backend.writes.lock().unwrap().is_empty());
        }

        // Paired positive: buffer switch FOLLOWED by ED2 on the final active buffer and a
        // complete synchronized composer restores coherence cleanly.
        let (backend, model) = fixture_with(
            true,
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        advance_to_phase2(&backend, &model);
        backend
            .outputs
            .send(
                format!(
                    "\x1b[?1049h\x1b[?1049l\x1b[2J\x1b[H\x1b[?2026hrecovered\r\n{border80}\r\n> \r\n{border80}\r\n? for shortcuts\x1b[3;3H\x1b[?2026l"
                )
                .into_bytes(),
            )
            .unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            model.input_screen_available()
        }));
        assert!(model.composer_has_focus(TuiSubmitStrategy::Antigravity));
        assert!(model.contents().starts_with("recovered\n"));
        assert!(backend.writes.lock().unwrap().is_empty());
    }

    #[test]
    fn t544_tmux_dectcem_cursor_bracket_recovers_while_stray_cursor_show_is_rejected() {
        let border79 = "─".repeat(79);
        let border80 = "─".repeat(80);
        let (backend, model) = fixture_with(
            true,
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                && model.with_parsers(|_| ()).is_some()
        }));

        // Phase 1 using tmux 3.5a DECTCEM framing (no ?2026): stays in Phase 1 while cursor is
        // hidden, then advances to Phase 2 (80x24) once ?25h completes the 79-col redraw.
        backend
            .outputs
            .send(
                format!("\x1b[?25l\x1b[2J\x1b[3J\x1b[H{border79}\r\n> \r\n{border79}").into_bytes(),
            )
            .unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(backend.resizes.lock().unwrap().as_slice(), [(79, 24)]);
        backend.outputs.send(b"\x1b[?25h".to_vec()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
                && model.with_parsers(|_| ()).is_some()
        }));
        assert_unavailable(&model);

        // Negative 1: stray `?25h` without prior `?25l` after ED2 + 80-col composer must stay
        // unavailable.
        backend
            .outputs
            .send(
                format!("\x1b[2J\x1b[H{border80}\r\n> \r\n{border80}\x1b[2;3H\x1b[?25h")
                    .into_bytes(),
            )
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert_unavailable(&model);
        assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));

        // Negative 2: compound `?25;1049h` or `?1049;25h` revokes clear proof on buffer switch.
        for compound_show in ["\x1b[?25;1049h", "\x1b[?1049;25h"] {
            backend
                .outputs
                .send(
                    format!(
                        "\x1b[?25l\x1b[2J\x1b[H{border80}\r\n> \r\n{border80}\x1b[2;3H{compound_show}"
                    )
                    .into_bytes(),
                )
                .unwrap();
            std::thread::sleep(Duration::from_millis(150));
            assert_unavailable(&model);
            assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
        }

        // Exact tmux 3.5a positive: `?25l` debounce -> `2J 3J H` -> 80-col full screen (still
        // unavailable while cursor stays hidden) -> `?25h` completes and restores coherence.
        backend
            .outputs
            .send(b"\x1b[?25l\x1b[J? for shortcuts".to_vec())
            .unwrap();
        backend
            .outputs
            .send(b"\x1b[2J\x1b[3J\x1b[H".to_vec())
            .unwrap();
        backend
            .outputs
            .send(
                format!(
                    "tmux repaint\r\n{border80}\r\n> \r\n{border80}\r\n? for shortcuts\x1b[3;3H"
                )
                .into_bytes(),
            )
            .unwrap();
        std::thread::sleep(Duration::from_millis(150));
        assert_unavailable(&model);

        backend.outputs.send(b"\x1b[?25h".to_vec()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            model.input_screen_available()
        }));
        assert!(model.composer_has_focus(TuiSubmitStrategy::Antigravity));
        assert!(model.contents().starts_with("tmux repaint\n"));
        assert_eq!(
            model
                .snapshot()
                .map(|snapshot| (snapshot.cols, snapshot.rows)),
            Some((80, 24))
        );
        assert!(backend.writes.lock().unwrap().is_empty());
    }

    #[test]
    fn reviewer_t544_reopened_bracket_in_same_chunk_vetoes_admission_until_closed() {
        let border79 = "─".repeat(79);
        let border80 = "─".repeat(80);
        for (reopen, close) in [("\x1b[?25l", "\x1b[?25h"), ("\x1b[?2026h", "\x1b[?2026l")] {
            let (backend, model) = fixture_with(
                true,
                RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
            );
            assert!(wait_for(Duration::from_secs(2), || {
                backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                    && model.with_parsers(|_| ()).is_some()
            }));
            backend
                .outputs
                .send(
                    format!("\x1b[?25l\x1b[2J\x1b[H{border79}\r\n> \r\n{border79}\x1b[?25h")
                        .into_bytes(),
                )
                .unwrap();
            assert!(wait_for(Duration::from_secs(2), || {
                backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
                    && model.with_parsers(|_| ()).is_some()
            }));
            assert_unavailable(&model);

            // Single chunk completes a cleared DECTCEM frame and immediately reopens a new
            // bracket (`?25l` or `?2026h`): must stay unavailable while the latest bracket is open.
            backend
                .outputs
                .send(
                    format!(
                        "\x1b[?25l\x1b[2J\x1b[Hreopened\r\n{border80}\r\n> \r\n{border80}\r\n? for shortcuts\x1b[3;3H\x1b[?25h{reopen}"
                    )
                    .into_bytes(),
                )
                .unwrap();
            std::thread::sleep(Duration::from_millis(200));
            assert_unavailable(&model);
            assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
            assert!(backend.writes.lock().unwrap().is_empty());

            // Once the trailing bracket closes, recovery confirms cleanly.
            backend.outputs.send(close.as_bytes().to_vec()).unwrap();
            assert!(wait_for(Duration::from_secs(2), || {
                model.input_screen_available()
            }));
            assert!(model.composer_has_focus(TuiSubmitStrategy::Antigravity));
            assert!(model.contents().starts_with("reopened\n"));
            assert!(backend.writes.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn t544_agy_tall_closed_composers_grant_focus_and_ink_while_open_composer_refuses_authority() {
        // 80x24 live geometry (vega/peeta): scrolled inline paste shows `> ↑ 22 more lines`
        // 15 non-empty lines from the bottom inside a closed composer.
        let border_80 = "─".repeat(80);
        let mut frame_80 = String::from("\x1b[2J\x1b[H");
        for i in 1..=7 {
            frame_80.push_str(&format!("transcript line {i}\r\n"));
        }
        frame_80.push_str(&format!("{border_80}\r\n> ↑ 22 more lines\r\n"));
        for i in 23..=33 {
            frame_80.push_str(&format!("  message line {i}\r\n"));
        }
        frame_80.push_str(&format!(
            "  </nexus-batch>\r\n{border_80}\r\n? for shortcuts\x1b[21;17H"
        ));
        let mut screen_80 = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = screen_80.feed(frame_80.as_bytes());
        let pane_80 = screen_80.full_text();
        assert_eq!(
            pane_80
                .lines()
                .skip(8)
                .filter(|line| !line.trim().is_empty())
                .count(),
            15
        );
        assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&pane_80));
        assert!(TuiSubmitStrategy::Antigravity
            .blocking_dialog(&pane_80)
            .is_none());
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink(&pane_80, &pane_80),
            crate::ComposerInk::Ink
        );
        assert!(TuiSubmitStrategy::Antigravity.composer_has_focus(&screen_80));
        assert!(TuiSubmitStrategy::Antigravity.has_full_width_composer(&screen_80));

        // 125x64 live geometry (quill): tall inline paste pushes `>` 22 non-empty lines above
        // the bottom inside a closed composer.
        let border_125 = "─".repeat(125);
        let mut frame_125 = String::from("\x1b[2J\x1b[H");
        for i in 1..=40 {
            frame_125.push_str(&format!("transcript line {i}\r\n"));
        }
        frame_125.push_str(&format!(
            "{border_125}\r\n> <nexus-batch source=\"bus\">\r\n"
        ));
        for i in 1..=18 {
            frame_125.push_str(&format!("  message line {i}\r\n"));
        }
        frame_125.push_str(&format!(
            "  </nexus-batch>\r\n{border_125}\r\n? for shortcuts\x1b[61;17H"
        ));
        let mut screen_125 = nexus_mux::MuxScreen::new(125, 64, 0);
        let _ = screen_125.feed(frame_125.as_bytes());
        let pane_125 = screen_125.full_text();
        assert_eq!(
            pane_125
                .lines()
                .skip(41)
                .filter(|line| !line.trim().is_empty())
                .count(),
            22
        );
        assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&pane_125));
        assert!(TuiSubmitStrategy::Antigravity
            .blocking_dialog(&pane_125)
            .is_none());
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink(&pane_125, &pane_125),
            crate::ComposerInk::Ink
        );
        assert!(TuiSubmitStrategy::Antigravity.composer_has_focus(&screen_125));
        assert!(TuiSubmitStrategy::Antigravity.has_full_width_composer(&screen_125));

        // Open composer (missing bottom border) must grant NO write authority and NO
        // dialog-scan exclusion even when the cursor sits inside the open range.
        let open_frame = format!(
            "\x1b[2J\x1b[H{border_80}\r\n> ↑ 22 more lines\r\n  Run this command?  Enter to confirm\r\n   1. Allow\r\n   2. Deny\x1b[2;10H"
        );
        let mut open_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = open_screen.feed(open_frame.as_bytes());
        let open_pane = open_screen.full_text();
        assert!(!TuiSubmitStrategy::Antigravity.composer_has_focus(&open_screen));
        assert!(!TuiSubmitStrategy::Antigravity.has_full_width_composer(&open_screen));
        assert!(TuiSubmitStrategy::Antigravity
            .blocking_dialog(&open_pane)
            .is_some());
    }

    #[test]
    fn t544_non_composer_backend_recovers_after_lag_without_borders() {
        // Non-composer terminals (e.g. OpenCode, Codex viewer, raw shells) use the default
        // `RepaintWitness::SettledFrame`: they stay unavailable through invisible probes, then
        // recover once plain non-empty output settles at the restored dimensions and stop nudging.
        let (backend, model) = fixture_with(true, RepaintWitness::SettledFrame);
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().len() >= 2
        }));
        assert_eq!(
            backend.resizes.lock().unwrap().as_slice(),
            [(79, 24), (80, 24)]
        );
        assert_unavailable(&model);

        // Invisible terminal mode/query bytes alone must not restore coherence.
        backend
            .outputs
            .send(b"\x1b[?2004h\x1b[6n".to_vec())
            .unwrap();
        std::thread::sleep(Duration::from_millis(250));
        assert_unavailable(&model);

        // Plain non-composer output (no `─` borders) restores coherence after the settle window.
        backend
            .outputs
            .send(b"\x1b[2J\x1b[HOpenCode session ready\r\n$ ".to_vec())
            .unwrap();
        assert_unavailable(&model);
        assert!(wait_for(Duration::from_secs(2), || {
            model.input_screen_available()
        }));
        assert!(model.contents().contains("OpenCode session ready"));
        assert_eq!(
            model
                .snapshot()
                .map(|snapshot| (snapshot.cols, snapshot.rows)),
            Some((80, 24))
        );

        // Once recovered, the reader stops scheduling retry nudges.
        let resizes_after_recovery = backend.resizes.lock().unwrap().len();
        std::thread::sleep(Duration::from_millis(2200));
        assert_eq!(
            backend.resizes.lock().unwrap().len(),
            resizes_after_recovery
        );
    }

    struct LosslessTestBackend {
        outputs: broadcast::Sender<Vec<u8>>,
        lossless_sinks: Arc<Mutex<Vec<mpsc::Sender<Vec<u8>>>>>,
        capacity: usize,
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
        size: Mutex<(u16, u16)>,
        resizes: Mutex<Vec<(u16, u16)>>,
    }

    impl LosslessTestBackend {
        fn new(broadcast_capacity: usize, lossless_capacity: usize) -> Arc<Self> {
            let (outputs, _) = broadcast::channel(broadcast_capacity);
            Arc::new(Self {
                outputs,
                lossless_sinks: Arc::new(Mutex::new(Vec::new())),
                capacity: lossless_capacity,
                writes: Arc::new(Mutex::new(Vec::new())),
                size: Mutex::new((80, 24)),
                resizes: Mutex::new(Vec::new()),
            })
        }

        fn send_blocking(&self, chunk: Vec<u8>) -> bool {
            let snapshot = {
                let mut guard = self.lossless_sinks.lock().unwrap();
                guard.retain(|sink| !sink.is_closed());
                guard.clone()
            };
            let mut delivered = false;
            let mut failed = Vec::new();
            for sink in snapshot {
                if sink.blocking_send(chunk.clone()).is_ok() {
                    delivered = true;
                } else {
                    failed.push(sink);
                }
            }
            if !failed.is_empty() {
                let mut guard = self.lossless_sinks.lock().unwrap();
                guard.retain(|sink| {
                    !sink.is_closed() && !failed.iter().any(|dead| sink.same_channel(dead))
                });
            }
            let _ = self.outputs.send(chunk);
            delivered
        }

        fn live_sink_count(&self) -> usize {
            let mut guard = self.lossless_sinks.lock().unwrap();
            guard.retain(|sink| !sink.is_closed());
            guard.len()
        }

        fn all_sinks_empty(&self) -> bool {
            let mut guard = self.lossless_sinks.lock().unwrap();
            guard.retain(|sink| !sink.is_closed());
            !guard.is_empty()
                && guard
                    .iter()
                    .all(|sink| sink.capacity() == sink.max_capacity())
        }
    }

    impl TerminalBackend for LosslessTestBackend {
        fn attach(&self) -> TerminalAttachment {
            TerminalAttachment {
                reader: self.outputs.subscribe(),
                writer: Arc::new(TestWriter(self.writes.clone())),
            }
        }

        fn attach_lossless(&self) -> Option<mpsc::Receiver<Vec<u8>>> {
            let (tx, rx) = mpsc::channel(self.capacity);
            let mut guard = self.lossless_sinks.lock().unwrap();
            guard.retain(|sink| !sink.is_closed());
            guard.push(tx);
            Some(rx)
        }

        fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
            *self.size.lock().unwrap() = (cols, rows);
            self.resizes.lock().unwrap().push((cols, rows));
            Ok(())
        }

        fn current_size(&self) -> Option<(u16, u16)> {
            Some(*self.size.lock().unwrap())
        }
    }

    #[test]
    fn lossless_screen_model_never_lags_or_nudges_with_stalled_broadcast_viewer() {
        let backend = LosslessTestBackend::new(32, 4096);
        let model = ScreenModelBackend::wrap_with_witness(
            backend.clone(),
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        // External viewer attaches to the lossy broadcast and never drains it during the burst.
        let mut slow_viewer = model.attach().reader;

        let producer_backend = backend.clone();
        let producer = std::thread::spawn(move || {
            for i in 0..9_999u32 {
                assert!(producer_backend.send_blocking(format!("burst-{i:05}\r\n").into_bytes()));
            }
            assert!(producer_backend.send_blocking(b"\x1b[2J\x1b[Hfinal-chunk-09999".to_vec()));
        });
        producer.join().expect("producer finishes cleanly");

        assert!(wait_for(Duration::from_secs(5), || {
            model.contents().contains("final-chunk-09999")
        }));
        assert!(model.input_screen_available());
        assert!(
            model
                .paste_view(TuiSubmitStrategy::Antigravity)
                .output_coherent
        );
        assert!(
            backend.resizes.lock().unwrap().is_empty(),
            "lossless screen feed must never fire width-nudge resizes under burst"
        );
        assert!(matches!(
            slow_viewer.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(_))
        ));
    }

    #[test]
    fn lossless_screen_model_preserves_byte_order_across_5000_chunks() {
        let backend = LosslessTestBackend::new(32, 256);
        let model = ScreenModelBackend::wrap(backend.clone());

        let producer_backend = backend.clone();
        let producer = std::thread::spawn(move || {
            // Split CSI cursor-home sequences across consecutive chunks for 2,500 frames
            // (5,000 chunks total). Any dropped or reordered chunk would corrupt the CSI stream.
            for frame in 0..2_490u32 {
                assert!(producer_backend.send_blocking(b"\x1b[1;".to_vec()));
                assert!(producer_backend
                    .send_blocking(format!("1Hframe-{frame:04}\x1b[K").into_bytes()));
            }
            // Write the final 10 frames (20 chunks) onto distinct rows 2..=11 to prove exact tail
            // ordering and completeness.
            for idx in 0..10u32 {
                let row = idx + 2;
                let frame = 2_490 + idx;
                assert!(producer_backend.send_blocking(format!("\x1b[{row};").into_bytes()));
                assert!(
                    producer_backend.send_blocking(format!("1Htail-{frame:04}\x1b[K").into_bytes())
                );
            }
        });
        producer.join().expect("ordered producer finishes cleanly");

        assert!(wait_for(Duration::from_secs(5), || {
            model.contents().contains("tail-2499")
        }));
        assert!(model.input_screen_available());
        assert!(backend.resizes.lock().unwrap().is_empty());
        let contents = model.contents();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.first().copied(), Some("frame-2489"));
        for idx in 0..10usize {
            let expected = format!("tail-{:04}", 2_490 + idx);
            assert_eq!(lines.get(idx + 1).copied(), Some(expected.as_str()));
        }
    }

    #[test]
    fn lossless_screen_model_close_and_parser_fault_resubscribe_never_hang() {
        // Part A: dropping the screen model while a producer is blocked on a full bounded
        // lossless channel must immediately wake the producer and prune the closed sink.
        let backend = LosslessTestBackend::new(16, 2);
        let model = ScreenModelBackend::wrap(backend.clone());
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let pause_model = model.clone();
        let entered_t = entered.clone();
        let release_t = release.clone();
        let pauser = std::thread::spawn(move || {
            let _ = pause_model.with_parsers(|_| {
                entered_t.wait();
                release_t.wait();
            });
            drop(pause_model);
        });
        entered.wait();
        // Send a 64 KiB pin chunk (reaching COALESCE_BUDGET_BYTES on its own) so `read_screen`
        // skips `try_recv()` coalescing completely and blocks directly on `parsers.lock()`.
        assert!(backend.send_blocking(vec![b' '; 64 * 1024]));
        assert!(wait_for(Duration::from_secs(2), || {
            backend.all_sinks_empty()
        }));

        let sent = Arc::new(AtomicUsize::new(0));
        let sent_t = sent.clone();
        let producer_backend = backend.clone();
        let producer = std::thread::spawn(move || {
            for i in 0..500u32 {
                if !producer_backend.send_blocking(format!("drop-{i}\r\n").into_bytes()) {
                    break;
                }
                sent_t.fetch_add(1, Ordering::SeqCst);
            }
        });
        assert!(wait_for(Duration::from_secs(2), || {
            sent.load(Ordering::SeqCst) >= 2
        }));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(
            sent.load(Ordering::SeqCst),
            2,
            "producer must backpressure at channel capacity while consumer is paused"
        );

        drop(model);
        release.wait();
        pauser.join().expect("pauser exits cleanly");
        producer
            .join()
            .expect("producer wakes and exits cleanly on model drop");
        assert_eq!(backend.live_sink_count(), 0);

        // Part B: after a parser fault while a producer is blocked in `blocking_send` on a full
        // bounded lossless channel, recovery resubscribes to a fresh lossless channel and drops
        // the old receiver before resizing, unblocking the producer and completing recovery.
        let recovery_backend = LosslessTestBackend::new(16, 2);
        let recovery_model = ScreenModelBackend::wrap_with_witness(
            recovery_backend.clone(),
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Claude),
        );
        let fault_entered = Arc::new(Barrier::new(2));
        let fault_release = Arc::new(Barrier::new(2));
        let fault_model = recovery_model.clone();
        let fault_entered_t = fault_entered.clone();
        let fault_release_t = fault_release.clone();
        let fault_pauser = std::thread::spawn(move || {
            let _: Option<()> = fault_model.with_parsers(|_| {
                fault_entered_t.wait();
                fault_release_t.wait();
                panic!("simulated lossless fault");
            });
        });
        fault_entered.wait();
        assert!(recovery_backend.send_blocking(vec![b' '; 64 * 1024]));
        assert!(wait_for(Duration::from_secs(2), || {
            recovery_backend.all_sinks_empty()
        }));

        let old_tx = recovery_backend.lossless_sinks.lock().unwrap()[0].clone();
        let blocked_sent = Arc::new(AtomicUsize::new(0));
        let blocked_sent_t = blocked_sent.clone();
        let blocked_producer = std::thread::spawn(move || {
            for i in 0..10_000u32 {
                if old_tx
                    .blocking_send(format!("pre-fault-{i}\r\n").into_bytes())
                    .is_err()
                {
                    return false;
                }
                blocked_sent_t.fetch_add(1, Ordering::SeqCst);
            }
            true
        });
        assert!(wait_for(Duration::from_secs(2), || {
            blocked_sent.load(Ordering::SeqCst) >= 2
        }));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(blocked_sent.load(Ordering::SeqCst), 2);

        // Trigger the parser fault while chunk 2 is blocked in `blocking_send`.
        fault_release.wait();
        fault_pauser.join().expect("fault pauser exits cleanly");
        assert_unavailable(&recovery_model);
        assert!(
            !blocked_producer
                .join()
                .expect("blocked producer wakes when resubscribe drops old receiver"),
            "old blocked send must observe closed receiver instead of hanging"
        );

        assert!(wait_for(Duration::from_secs(2), || {
            recovery_backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                && recovery_model.with_parsers(|_| ()).is_some()
        }));
        let border79 = "─".repeat(79);
        assert!(recovery_backend.send_blocking(
            format!("\x1b[?2026h\x1b[2J\x1b[H{border79}\r\n❯ \r\n{border79}\x1b[?2026l")
                .into_bytes()
        ));

        assert!(wait_for(Duration::from_secs(2), || {
            recovery_backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
                && recovery_model.with_parsers(|_| ()).is_some()
        }));
        let border80 = "─".repeat(80);
        assert!(recovery_backend.send_blocking(
            format!(
                "\x1b[2J\x1b[H\x1b[?2026hrecovered lossless\r\n{border80}\r\n❯ \r\n{border80}\x1b[?2026l"
            )
            .into_bytes()
        ));
        assert!(wait_for(Duration::from_secs(2), || {
            recovery_model.input_screen_available()
        }));
        assert!(recovery_model
            .contents()
            .starts_with("recovered lossless\n"));
        assert_eq!(recovery_backend.live_sink_count(), 1);
    }

    #[test]
    fn lossless_screen_model_backpressures_producer_when_consumer_paused_without_drops() {
        let backend = LosslessTestBackend::new(16, 4);
        let model = ScreenModelBackend::wrap(backend.clone());

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let pause_model = model.clone();
        let entered_t = entered.clone();
        let release_t = release.clone();
        let pauser = std::thread::spawn(move || {
            let _ = pause_model.with_parsers(|_| {
                entered_t.wait();
                release_t.wait();
            });
        });
        entered.wait();
        // Send a 64 KiB pin chunk (reaching COALESCE_BUDGET_BYTES on its own) so `read_screen`
        // skips `try_recv()` coalescing completely and blocks directly on `parsers.lock()`.
        assert!(backend.send_blocking(vec![b' '; 64 * 1024]));
        assert!(wait_for(Duration::from_secs(2), || {
            backend.all_sinks_empty()
        }));

        let sent = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let sent_t = sent.clone();
        let done_t = done.clone();
        let producer_backend = backend.clone();
        let producer = std::thread::spawn(move || {
            for i in 0..64u32 {
                assert!(producer_backend.send_blocking(format!("chunk-{i:03}\r\n").into_bytes()));
                sent_t.fetch_add(1, Ordering::SeqCst);
            }
            done_t.store(true, Ordering::SeqCst);
        });

        assert!(wait_for(Duration::from_secs(2), || {
            sent.load(Ordering::SeqCst) >= 4
        }));
        std::thread::sleep(Duration::from_millis(80));
        assert_eq!(
            sent.load(Ordering::SeqCst),
            4,
            "bounded lossless channel must backpressure producer at channel capacity"
        );
        assert!(!done.load(Ordering::SeqCst));

        release.wait();
        pauser.join().expect("pauser releases lock");
        producer.join().expect("producer completes after resume");

        assert!(done.load(Ordering::SeqCst));
        assert_eq!(sent.load(Ordering::SeqCst), 64);
        assert!(wait_for(Duration::from_secs(2), || {
            model.contents().contains("chunk-063")
        }));
        assert!(model.input_screen_available());
        assert!(backend.resizes.lock().unwrap().is_empty());
        let contents = model.contents();
        let tail: Vec<&str> = contents.lines().rev().take(10).collect();
        let expected: Vec<String> = (54..64).rev().map(|i| format!("chunk-{i:03}")).collect();
        let expected_refs: Vec<&str> = expected.iter().map(String::as_str).collect();
        assert_eq!(tail, expected_refs);
    }

    #[cfg(unix)]
    #[test]
    fn pty_session_lossless_screen_model_survives_large_burst_without_nudge() {
        use portable_pty::{CommandBuilder, PtySize};

        struct SpyPtyBackend {
            inner: crate::PtySession,
            resizes: Mutex<Vec<(u16, u16)>>,
        }

        impl TerminalBackend for SpyPtyBackend {
            fn attach(&self) -> TerminalAttachment {
                self.inner.attach()
            }

            fn attach_lossless(&self) -> Option<mpsc::Receiver<Vec<u8>>> {
                self.inner.attach_lossless()
            }

            fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
                self.resizes.lock().unwrap().push((cols, rows));
                TerminalBackend::resize(&self.inner, cols, rows)
            }

            fn current_size(&self) -> Option<(u16, u16)> {
                self.inner.current_size()
            }
        }

        let mut cmd = CommandBuilder::new("sh");
        cmd.args([
            "-c",
            "read _; awk 'BEGIN { for (i = 1; i <= 6000; i++) printf \"pty-burst-%05d\\n\", i }'",
        ]);
        let session = crate::PtySession::spawn(
            cmd,
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .expect("spawn sh burst pty");
        let spy = Arc::new(SpyPtyBackend {
            inner: session.clone(),
            resizes: Mutex::new(Vec::new()),
        });
        let model = ScreenModelBackend::wrap(spy.clone());
        let _slow_viewer = model.attach().reader;

        session.write(b"go\n").expect("trigger burst");
        assert!(wait_for(Duration::from_secs(5), || {
            model.contents().contains("pty-burst-06000")
        }));
        assert!(model.input_screen_available());
        assert!(spy.resizes.lock().unwrap().is_empty());
        assert!(model.contents().contains("pty-burst-05999"));
        let _ = session.kill();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mux_harness_lossless_screen_model_receives_output_without_broadcast_viewer() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let tmp_dir = std::env::temp_dir().join(format!(
            "nexus-mux-lossless-test-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&tmp_dir).expect("create temp mux dir");
        let sock_path = tmp_dir.join("mux.sock");
        let sid = format!("test-lossless-{nanos}");
        let token = format!("tok-{nanos}");

        let mut cfg = nexus_mux::MuxHostConfig::new(
            &sid,
            &tmp_dir,
            sock_path.to_string_lossy(),
            &token,
            "/bin/sh",
        );
        cfg.args = vec![
            "-c".into(),
            "read _; printf 'headless-burst-1\\r\\nheadless-burst-2\\r\\n'; sleep 30".into(),
        ];
        cfg.cwd = Some(tmp_dir.clone());
        cfg.cols = 80;
        cfg.rows = 24;

        let harness = crate::MuxHarness::spawn_in_process(cfg)
            .await
            .expect("spawn in-process mux harness");
        let harness_arc = Arc::new(harness.clone());
        let model = ScreenModelBackend::wrap(harness_arc);

        // No broadcast viewer attached: lossless screen model must still receive output.
        harness.write(b"go\n").expect("trigger mux burst");

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut saw_output = false;
        while Instant::now() < deadline {
            let contents = model.contents();
            if contents.contains("headless-burst-1") && contents.contains("headless-burst-2") {
                saw_output = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            saw_output,
            "expected lossless screen model output without broadcast viewer, got: {:?}",
            model.contents()
        );
        assert!(model.input_screen_available());

        drop(model);
        let _ = harness.kill();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn resize_releases_parsers_lock_before_calling_inner_resize() {
        struct BlockingResizeBackend {
            inner: Arc<LosslessTestBackend>,
            entered: Arc<Barrier>,
            release: Arc<Barrier>,
        }

        impl TerminalBackend for BlockingResizeBackend {
            fn attach(&self) -> TerminalAttachment {
                self.inner.attach()
            }

            fn attach_lossless(&self) -> Option<mpsc::Receiver<Vec<u8>>> {
                self.inner.attach_lossless()
            }

            fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
                self.entered.wait();
                self.release.wait();
                self.inner.resize(cols, rows)
            }

            fn current_size(&self) -> Option<(u16, u16)> {
                self.inner.current_size()
            }
        }

        let inner = LosslessTestBackend::new(16, 16);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let backend = Arc::new(BlockingResizeBackend {
            inner: inner.clone(),
            entered: entered.clone(),
            release: release.clone(),
        });
        let model = ScreenModelBackend::wrap(backend);

        let resize_model = model.clone();
        let resizer = std::thread::spawn(move || resize_model.resize(100, 30));
        entered.wait();

        // While `inner.resize` is blocked, `read_screen` must still acquire `parsers.lock()`
        // and process incoming output without stalling or deadlocking.
        assert!(inner.send_blocking(b"alive-during-resize\r\n".to_vec()));
        assert!(wait_for(Duration::from_secs(2), || {
            model.contents().contains("alive-during-resize")
        }));

        release.wait();
        resizer
            .join()
            .expect("resize thread joins")
            .expect("resize succeeds");
        assert_eq!(model.current_size(), Some((100, 30)));
    }

    #[test]
    fn t546_lag_recovery_accepts_cleared_setup_screen_and_rejects_partial_setup_screen() {
        let (backend, model) = fixture_with(
            true,
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Claude),
        );
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24)]
                && model.with_parsers(|_| ()).is_some()
        }));
        assert_unavailable(&model);

        // Partial / un-cleared setup frame (no CSI 2 J) must NEVER advance Phase 1 or restore coherence.
        let partial_setup = "\x1b[?2026h\x1b[1;1HWelcome to Claude Code\r\nChoose the text style that looks best with your terminal\r\n❯ ✔ Dark mode\x1b[?2026l";
        backend
            .outputs
            .send(partial_setup.as_bytes().to_vec())
            .unwrap();
        std::thread::sleep(Duration::from_millis(250));
        assert_unavailable(&model);
        assert_eq!(backend.resizes.lock().unwrap().as_slice(), [(79, 24)]);

        // Phase 1: cleared bracketed setup screen advances to Phase 2 (80x24).
        let setup_body = "Welcome to Claude Code v2.1.328\r\nLet's get started.\r\nChoose the text style that looks best with your terminal\r\n  Auto (match terminal)\r\n❯ ✔ Dark mode\r\n  Light mode\r\n";
        let phase1 = format!("\x1b[?2026h\x1b[2J\x1b[H{setup_body}\x1b[?2026l");
        backend.outputs.send(phase1.into_bytes()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().as_slice() == [(79, 24), (80, 24)]
                && model.with_parsers(|_| ()).is_some()
        }));
        assert_unavailable(&model);

        // Phase 2 negative: un-cleared setup update at 80 cols stays unavailable.
        backend
            .outputs
            .send(partial_setup.as_bytes().to_vec())
            .unwrap();
        std::thread::sleep(Duration::from_millis(250));
        assert_unavailable(&model);

        // Phase 2 positive: complete cleared bracketed setup frame restores snapshot & detection,
        // while prompt_rendered stays false and zero automated writes occur.
        let phase2 = format!("\x1b[2J\x1b[3J\x1b[H\x1b[?2026h{setup_body}\x1b[?2026l");
        backend.outputs.send(phase2.into_bytes()).unwrap();
        assert!(wait_for(Duration::from_secs(2), || {
            model.input_screen_available()
        }));
        assert!(model.snapshot().is_some());
        let contents = model.contents();
        assert!(!TuiSubmitStrategy::Claude.prompt_rendered(&contents));
        assert_eq!(
            TuiSubmitStrategy::Claude.detect_operator_action(&contents),
            Some(crate::WAITING_FOR_SETUP)
        );
        assert!(backend.writes.lock().unwrap().is_empty());
    }
}

use crate::WaitingDeliveryNotice;

#[test]
fn clearing_waiting_for_setup_also_clears_stale_operator_action_composer_notice() {
    let notice = WaitingDeliveryNotice::default();
    notice.set_composer(Some("operator action required: waiting for setup".into()));
    notice.set_waiting_for_setup(true);
    assert_eq!(
        notice.current().as_deref(),
        Some("bus message waiting: waiting for setup")
    );

    notice.set_waiting_for_setup(false);
    assert_eq!(
        notice.current(),
        None,
        "clearing waiting_for_setup must clear stale operator-action composer notice"
    );

    // Non-operator composer notices must remain intact.
    notice.set_composer(Some("bus message waiting: pausing while you type".into()));
    notice.set_waiting_for_setup(true);
    notice.set_waiting_for_setup(false);
    assert_eq!(
        notice.current().as_deref(),
        Some("bus message waiting: pausing while you type")
    );
}
