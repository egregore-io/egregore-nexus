//! Shared headed draft-preservation and paste-normalization tests for `nexus-pty`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus_pty::{
    ComposerDraftState, HumanInputTracker, ScreenModelBackend, TerminalAttachment, TerminalBackend,
    TerminalWriter, TuiSubmitStrategy, HUMAN_TYPING_QUIET_WINDOW,
};
use tokio::sync::broadcast;

struct DummyWriter;
impl TerminalWriter for DummyWriter {
    fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

struct MockTerminal {
    tx: broadcast::Sender<Vec<u8>>,
}

impl TerminalBackend for MockTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(DummyWriter),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((100, 24))
    }
}

fn wait_for_contents(model: &ScreenModelBackend, needle: &str) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while !model.contents().contains(needle) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn screen_model_strips_dim_placeholder_but_keeps_human_draft() {
    let (tx, _rx) = broadcast::channel(16);
    let model = ScreenModelBackend::wrap(Arc::new(MockTerminal { tx: tx.clone() }));

    // Empty composer with a dimmed placeholder hint should have NO non-dim draft text.
    tx.send(b"\x1b[2J\x1b[H\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n> \x1b[2mAsk anything...\x1b[0m\r\n\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n".to_vec())
        .unwrap();
    wait_for_contents(&model, "Ask anything");
    let non_dim = model.non_dim_contents();
    assert!(
        !non_dim.contains("Ask anything"),
        "dim placeholder text must be excluded from non_dim_contents: {non_dim:?}"
    );
    assert!(
        !TuiSubmitStrategy::Antigravity.has_human_draft(&non_dim),
        "dimmed placeholder must not be treated as a human draft"
    );

    // Real typed human draft (non-dim) MUST be preserved in non_dim_contents and detected.
    tx.send(b"\x1b[2J\x1b[H\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n> human typing draft\r\n\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n".to_vec())
        .unwrap();
    wait_for_contents(&model, "human typing draft");
    let non_dim_draft = model.non_dim_contents();
    assert!(non_dim_draft.contains("human typing draft"));
    assert!(TuiSubmitStrategy::Antigravity.has_human_draft(&non_dim_draft));

    // Same dim vs non-dim behavior for Claude's `❯` composer.
    tx.send(b"\x1b[2J\x1b[H\xe2\x9d\xaf \x1b[2mTry \"explain this\"\x1b[0m\r\n\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n".to_vec())
        .unwrap();
    wait_for_contents(&model, "explain this");
    assert!(
        !TuiSubmitStrategy::Claude.has_human_draft(&model.non_dim_contents()),
        "Claude dimmed placeholder must not be treated as a human draft"
    );

    tx.send(b"\x1b[2J\x1b[H\xe2\x9d\xaf unfinished claude draft\r\n\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n".to_vec())
        .unwrap();
    wait_for_contents(&model, "unfinished claude draft");
    assert!(TuiSubmitStrategy::Claude.has_human_draft(&model.non_dim_contents()));
    // Dimmed composer borders (`─`) must survive non_dim_contents so footer lines below the
    // composer are never mistaken for a human draft.
    tx.send(b"\x1b[2J\x1b[H\x1b[2m\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\x1b[0m\r\n> \x1b[2mAsk anything...\x1b[0m\r\n\x1b[2m\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\x1b[0m\r\nstatus footer below border\r\n".to_vec())
        .unwrap();
    wait_for_contents(&model, "status footer below border");
    assert!(
        !TuiSubmitStrategy::Antigravity.has_human_draft(&model.non_dim_contents()),
        "footer below a dimmed rule border must not trigger human-draft detection"
    );
}

#[test]
fn tmux_submit_strategies_detect_drafts_and_normalize_submitted_text() {
    let claude_empty = "assistant reply\n❯   \n────────────────────\n";
    let claude_draft = "assistant reply\n❯ wait don't overwrite\n────────────────────\n";
    assert!(!TuiSubmitStrategy::Claude.has_human_draft(claude_empty));
    assert!(TuiSubmitStrategy::Claude.has_human_draft(claude_draft));
    // Unrelated human text in the composer must NOT satisfy paste verification!
    assert!(!TuiSubmitStrategy::Claude.contains_pasted_draft(
        claude_draft,
        "our bus turn",
        "our bus turn"
    ));
    assert!(TuiSubmitStrategy::Claude.contains_pasted_draft(
        "assistant reply\n❯ our bus turn\n────────────────────\n",
        "our bus turn",
        "our bus turn"
    ));

    let agy_empty = "────────────────────\n>   \n────────────────────\n";
    let agy_draft = "────────────────────\n> still editing\n────────────────────\n";
    assert!(!TuiSubmitStrategy::Antigravity.has_human_draft(agy_empty));
    assert!(TuiSubmitStrategy::Antigravity.has_human_draft(agy_draft));
    assert!(!TuiSubmitStrategy::Antigravity.contains_pasted_draft(
        agy_draft,
        "our bus turn",
        "our bus turn"
    ));
    assert!(TuiSubmitStrategy::Antigravity.contains_pasted_draft(
        "────────────────────\n> our bus turn\n────────────────────\n",
        "our bus turn",
        "our bus turn"
    ));
}

#[test]
fn t24_human_typing_quiet_window_constant_and_tracker_enforce_five_seconds() {
    assert_eq!(HUMAN_TYPING_QUIET_WINDOW, Duration::from_secs(5));

    let tracker = HumanInputTracker::default();
    let t0 = Instant::now();
    assert!(tracker.is_quiet(t0, HUMAN_TYPING_QUIET_WINDOW));
    assert_eq!(tracker.snapshot().seq, 0);

    let snap1 = tracker.record_input_at(t0);
    assert_eq!(snap1.seq, 1);
    assert_eq!(snap1.last_input_at, Some(t0));
    assert!(!tracker.is_quiet(t0 + Duration::from_secs(4), HUMAN_TYPING_QUIET_WINDOW));
    assert!(tracker.is_quiet(t0 + Duration::from_secs(5), HUMAN_TYPING_QUIET_WINDOW));

    let (tx, _rx) = broadcast::channel(16);
    let model = ScreenModelBackend::wrap(Arc::new(MockTerminal { tx }));
    assert_eq!(model.human_input_snapshot().seq, 0);
    model.record_human_input();
    assert_eq!(model.human_input_snapshot().seq, 1);
    assert!(model.human_input_snapshot().last_input_at.is_some());

    assert_eq!(model.waiting_delivery_notice(), None);
    model.set_waiting_delivery_notice(Some("bus message waiting".into()));
    assert_eq!(
        model.waiting_delivery_notice().as_deref(),
        Some("bus message waiting")
    );
    model.set_waiting_delivery_notice(None);
    assert_eq!(model.waiting_delivery_notice(), None);
}

#[test]
fn t24_inspect_composer_draft_distinguishes_empty_readable_multiline_and_uncertain() {
    for (strategy, prefix) in [
        (TuiSubmitStrategy::Claude, "❯"),
        (TuiSubmitStrategy::Antigravity, ">"),
    ] {
        let empty = format!("────────────────────\n{prefix} \n────────────────────\n");
        assert_eq!(
            strategy.inspect_composer_draft(&empty, &empty),
            ComposerDraftState::Empty
        );

        let single = format!("────────────────────\n{prefix} hello world\n────────────────────\n");
        assert_eq!(
            strategy.inspect_composer_draft(&single, &single),
            ComposerDraftState::Readable("hello world".to_string())
        );

        let multiline = format!(
            "────────────────────\n{prefix} first line\nsecond line\nthird line\n────────────────────\n"
        );
        assert_eq!(
            strategy.inspect_composer_draft(&multiline, &multiline),
            ComposerDraftState::Readable("first line\nsecond line\nthird line".to_string())
        );

        // Collapsed paste placeholder cannot be read with certainty -> Uncertain.
        let collapsed = format!(
            "────────────────────\n{prefix} [Pasted text #1 +12 lines]\n────────────────────\n"
        );
        assert!(
            matches!(
                strategy.inspect_composer_draft(&collapsed, &collapsed),
                ComposerDraftState::Uncertain(_)
            ),
            "collapsed paste must be classified as Uncertain for {strategy:?}"
        );

        // Multi-line content with missing bottom border (truncated/scrolled off) -> Uncertain.
        let truncated = format!("────────────────────\n{prefix} line one\nline two\nline three\n");
        assert!(
            matches!(
                strategy.inspect_composer_draft(&truncated, &truncated),
                ComposerDraftState::Uncertain(_)
            ),
            "unbounded multi-line composer must be classified as Uncertain for {strategy:?}"
        );

        // Replacement characters indicate unreadable screen state -> Uncertain.
        let corrupted =
            format!("────────────────────\n{prefix} bad \u{fffd} bytes\n────────────────────\n");
        assert!(
            matches!(
                strategy.inspect_composer_draft(&corrupted, &corrupted),
                ComposerDraftState::Uncertain(_)
            ),
            "replacement characters must be classified as Uncertain for {strategy:?}"
        );
    }
}

#[test]
fn agy_empty_live_composer_with_dim_prompt_and_scrollback_user_message_is_empty() {
    let (tx, _rx) = broadcast::channel(16);
    let model = ScreenModelBackend::wrap(Arc::new(MockTerminal { tx: tx.clone() }));

    // Reproduces the live Antigravity screenshot:
    // - prior submitted user message in scrollback formatted as `────\n> <text>`
    // - sign-in update warning in scrollback (not a sign-in screen; live composer is rendered)
    // - live bottom composer with dimmed `> ` (SGR 2) and optional dimmed placeholder.
    let sample_agent_frame = concat!(
        "\x1b[2J\x1b[H",
        "─────────────────────────────────────────\r\n",
        "> i dont' think the messages for yhou is getting sentg\r\n",
        "─────────────────────────────────────────\r\n",
        "Sign-in update needed ... Run /logout to sign in again.\r\n",
        "\x1b[2m───────────────────────────────────────────────────────────────────────────────\x1b[0m\r\n",
        "\x1b[2m> \x1b[0m\r\n",
    );
    tx.send(sample_agent_frame.as_bytes().to_vec()).unwrap();
    wait_for_contents(&model, "Sign-in update needed");

    let full = model.contents();
    let non_dim = model.non_dim_contents();
    assert!(
        TuiSubmitStrategy::Antigravity.prompt_rendered(&full),
        "live Antigravity composer must be recognized as rendered: {full:?}"
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Empty,
        "dimmed empty live composer must NEVER walk up into scrollback; full={full:?} non_dim={non_dim:?}"
    );

    // Same with dimmed placeholder text + bottom border + status footer.
    let agent_frame_with_placeholder_and_footer = concat!(
        "\x1b[2J\x1b[H",
        "─────────────────────────────────────────\r\n",
        "> i dont' think the messages for yhou is getting sentg\r\n",
        "─────────────────────────────────────────\r\n",
        "Sign-in update needed ... Run /logout to sign in again.\r\n",
        "\x1b[2m───────────────────────────────────────────────────────────────────────────────\x1b[0m\r\n",
        "\x1b[2m> Ask anything...\x1b[0m\r\n",
        "\x1b[2m───────────────────────────────────────────────────────────────────────────────\x1b[0m\r\n",
        "status footer line\r\n",
    );
    tx.send(agent_frame_with_placeholder_and_footer.as_bytes().to_vec())
        .unwrap();
    wait_for_contents(&model, "status footer line");

    let full = model.contents();
    let non_dim = model.non_dim_contents();
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Empty,
        "dimmed live composer with placeholder and footer must be Empty; full={full:?} non_dim={non_dim:?}"
    );

    // Positive mirror: dimmed `>` with REAL non-dim typed draft MUST still be detected and
    // extracted accurately (never reading scrollback).
    let dim_prompt_real_draft = concat!(
        "\x1b[2J\x1b[H",
        "─────────────────────────────────────────\r\n",
        "> i dont' think the messages for yhou is getting sentg\r\n",
        "─────────────────────────────────────────\r\n",
        "\x1b[2m───────────────────────────────────────────────────────────────────────────────\x1b[0m\r\n",
        "\x1b[2m>\x1b[0m real live draft\r\n",
        "\x1b[2m───────────────────────────────────────────────────────────────────────────────\x1b[0m\r\n",
    );
    tx.send(dim_prompt_real_draft.as_bytes().to_vec()).unwrap();
    wait_for_contents(&model, "real live draft");

    let full = model.contents();
    let non_dim = model.non_dim_contents();
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Readable("real live draft".to_string()),
        "real non-dim draft after dimmed prompt must remain Readable"
    );
}

#[test]
fn literal_block_glyphs_are_preserved_and_inverted_space_cursor_is_empty() {
    for (strategy, prefix) in [
        (TuiSubmitStrategy::Antigravity, ">"),
        (TuiSubmitStrategy::Claude, "❯"),
    ] {
        for draft in ["█", "██", "a█b", "a\n█\nb"] {
            let pane = format!("────────────────────\n{prefix} {draft}\n────────────────────\n");
            assert_eq!(
                strategy.inspect_composer_draft(&pane, &pane),
                ComposerDraftState::Readable(draft.to_string()),
                "literal U+2588 draft {draft:?} must be preserved byte-for-byte for {strategy:?}"
            );
            assert!(
                strategy.has_human_draft(&pane),
                "literal U+2588 draft {draft:?} must report has_human_draft=true for {strategy:?}"
            );
        }
    }

    // Real terminal block cursors are rendered as inverted spaces (`\x1b[7m \x1b[m`), which
    // become ordinary spaces in `vt100::Screen::contents()` and classify as Empty without
    // stripping literal `U+2588`.
    let (tx, _rx) = broadcast::channel(16);
    let model = ScreenModelBackend::wrap(Arc::new(MockTerminal { tx: tx.clone() }));
    let inverted_space_cursor = concat!(
        "\x1b[2J\x1b[H",
        "─────────────────────────────────────────\r\n",
        "> i dont' think the messages for yhou is getting sentg\r\n",
        "─────────────────────────────────────────\r\n",
        "\x1b[2m─────────────────────────────────────────\x1b[0m\r\n",
        "\x1b[2m> \x1b[0m\x1b[7m \x1b[m\r\n",
    );
    tx.send(inverted_space_cursor.as_bytes().to_vec()).unwrap();
    wait_for_contents(&model, "messages for yhou");
    let (full, non_dim) = model.draft_panes();
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Empty,
        "inverted-space live cursor must classify as Empty; full={full:?} non_dim={non_dim:?}"
    );
}

#[test]
fn incoherent_full_and_non_dim_panes_fail_closed_to_uncertain() {
    // Shorter/redrawn non-dim capture must fail closed to Uncertain (never Empty).
    let full = "history\n────────────────────\n> keep my draft\n────────────────────\n";
    let short_non_dim = "startup";
    assert!(matches!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(full, short_non_dim),
        ComposerDraftState::Uncertain(_)
    ));

    // Empty secondary capture must fail closed to Uncertain (protects against failed tmux capture).
    assert!(matches!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(full, ""),
        ComposerDraftState::Uncertain(_)
    ));

    // Stale empty full capture paired with newer non-dim draft must fail closed (never Empty).
    let stale_empty_full = "────────────────────\n> \n────────────────────\n";
    let newer_draft_non_dim = "────────────────────\n> keep my draft\n────────────────────\n";
    assert!(matches!(
        TuiSubmitStrategy::Antigravity
            .inspect_composer_draft(stale_empty_full, newer_draft_non_dim),
        ComposerDraftState::Uncertain(_)
    ));

    // Missing closing horizontal rule in non-dim capture must fail closed to Uncertain.
    let missing_border_non_dim = "history\n────────────────────\n> keep my draft\n";
    assert!(matches!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(full, missing_border_non_dim),
        ComposerDraftState::Uncertain(_)
    ));
}

#[test]
fn screen_model_draft_panes_stays_atomic_under_concurrent_redraws() {
    use std::sync::Mutex;
    use tokio::sync::mpsc;

    struct LosslessMockTerminal {
        tx: broadcast::Sender<Vec<u8>>,
        lossless_rx: Mutex<Option<mpsc::Receiver<Vec<u8>>>>,
    }

    impl TerminalBackend for LosslessMockTerminal {
        fn attach(&self) -> TerminalAttachment {
            TerminalAttachment {
                reader: self.tx.subscribe(),
                writer: Arc::new(DummyWriter),
            }
        }

        fn attach_lossless(&self) -> Option<mpsc::Receiver<Vec<u8>>> {
            self.lossless_rx.lock().unwrap().take()
        }

        fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }

        fn current_size(&self) -> Option<(u16, u16)> {
            Some((100, 24))
        }
    }

    let (tx, _rx) = broadcast::channel(16);
    let (lossless_tx, lossless_rx) = mpsc::channel(64);
    let model = ScreenModelBackend::wrap(Arc::new(LosslessMockTerminal {
        tx,
        lossless_rx: Mutex::new(Some(lossless_rx)),
    }));

    let draft_frame = concat!(
        "\x1b[2J\x1b[H",
        "history\r\n",
        "────────────────────\r\n",
        "> keep my draft\r\n",
        "────────────────────\r\n",
    )
    .as_bytes()
    .to_vec();
    let empty_frame = concat!(
        "\x1b[2J\x1b[H",
        "history\r\n",
        "\x1b[2m────────────────────\x1b[0m\r\n",
        "\x1b[2m> Ask anything...\x1b[0m\r\n",
        "\x1b[2m────────────────────\x1b[0m\r\n",
    )
    .as_bytes()
    .to_vec();

    lossless_tx.blocking_send(draft_frame.clone()).unwrap();
    wait_for_contents(&model, "keep my draft");

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_writer = stop.clone();
    let writer = std::thread::spawn(move || {
        let mut toggle = false;
        while !stop_writer.load(std::sync::atomic::Ordering::Relaxed) {
            let frame = if toggle {
                draft_frame.clone()
            } else {
                empty_frame.clone()
            };
            if lossless_tx.blocking_send(frame).is_err() {
                break;
            }
            toggle = !toggle;
        }
    });

    for _ in 0..400 {
        let (full, non_dim) = model.draft_panes();
        let state = TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim);
        assert!(
            matches!(
                state,
                ComposerDraftState::Empty | ComposerDraftState::Readable(_)
            ),
            "atomic draft_panes() must never tear into Uncertain; state={state:?} full={full:?} non_dim={non_dim:?}"
        );
    }

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    writer.join().unwrap();
}

struct SizedMockTerminal {
    tx: broadcast::Sender<Vec<u8>>,
    size: (u16, u16),
}

impl TerminalBackend for SizedMockTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(DummyWriter),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some(self.size)
    }
}

#[test]
fn dimmed_wide_char_history_preserves_ready_empty_and_readable_composers() {
    for draft in ["", "keep draft"] {
        let (tx, _keepalive) = broadcast::channel(16);
        let model = ScreenModelBackend::wrap(Arc::new(SizedMockTerminal {
            tx: tx.clone(),
            size: (80, 24),
        }));
        let frame = format!(
            "\x1b[2J\x1b[H\x1b[2m{}history\x1b[0m\x1b[10;1H────────────────────\x1b[11;1H> {draft}\x1b[12;1H────────────────────\x1b[14;1HEND_OF_FRAME",
            "界".repeat(42)
        );
        tx.send(frame.into_bytes()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while !model.non_dim_contents().contains("END_OF_FRAME") && Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert!(model.non_dim_contents().contains("END_OF_FRAME"));
        let (full, non_dim) = model.draft_panes();
        assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&full));
        let expected = if draft.is_empty() {
            ComposerDraftState::Empty
        } else {
            ComposerDraftState::Readable(draft.to_string())
        };
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
            expected,
            "80-col dimmed wide-char history must not drift row alignment; draft={draft:?} full={full:?} non_dim={non_dim:?}"
        );
    }

    // Odd-column wide-char wrap (`a` + 42×`界` at 80 cols) + real non-dim italic (`SGR 3`) draft
    // must keep exact row/column correspondence AND never strip real italic text.
    let (tx, _keepalive) = broadcast::channel(16);
    let model = ScreenModelBackend::wrap(Arc::new(SizedMockTerminal {
        tx: tx.clone(),
        size: (80, 24),
    }));
    let frame = format!(
        "\x1b[2J\x1b[H\x1b[2ma{}history\x1b[0m\x1b[10;1H────────────────────\x1b[11;1H> \x1b[3mitalic draft\x1b[0m\x1b[12;1H────────────────────\x1b[14;1HEND_OF_FRAME",
        "界".repeat(42)
    );
    tx.send(frame.into_bytes()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    while !model.non_dim_contents().contains("END_OF_FRAME") && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let (full, non_dim) = model.draft_panes();
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Readable("italic draft".to_string()),
        "odd-column dimmed wide-char wrap + non-dim italic draft must stay Readable; full={full:?} non_dim={non_dim:?}"
    );
}

fn eval_screen_model_frame(
    bytes: &[u8],
    cols: u16,
    rows: u16,
    chunk_size: usize,
) -> (String, String) {
    let (tx, _keepalive) = broadcast::channel(4096);
    let model = ScreenModelBackend::wrap(Arc::new(SizedMockTerminal {
        tx: tx.clone(),
        size: (cols, rows),
    }));
    for chunk in bytes.chunks(chunk_size.max(1)) {
        tx.send(chunk.to_vec()).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while !model.contents().contains("FRAME_DONE") && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(
        model.contents().contains("FRAME_DONE"),
        "timed out waiting for FRAME_DONE; contents={:?}",
        model.contents()
    );
    model.draft_panes()
}

#[test]
fn adversarial_italic_controls_never_alias_dim_marker() {
    let oversized_zero_sgr3 = format!("\x1b[{}3m", "0".repeat(257));
    let controls: [(&str, &str); 4] = [
        ("csi_embedded_del", "\x1b[3\x7fm"),
        ("csi_embedded_bel", "\x1b[3\x07m"),
        ("oversized_leading_zero_sgr3", oversized_zero_sgr3.as_str()),
        ("osc_cancelled_into_sgr3", "\x1b]0;interrupted\x1b[3m"),
    ];

    let mut failures = Vec::new();
    for (name, style) in controls {
        let frame = format!(
            "\x1b[0m\x1b[2J\x1b[H────────────────────\r\n> {style}keep draft\x1b[0m\r\n────────────────────\r\nFRAME_DONE"
        );
        let bytes = frame.as_bytes();
        let expected = ComposerDraftState::Readable("keep draft".to_string());

        // 1. Live ScreenModelBackend whole-buffer
        let (full, non_dim) = eval_screen_model_frame(bytes, 80, 24, bytes.len());
        let got_whole = TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim);
        if got_whole != expected {
            failures.push(format!("{name} [screen_model whole]: got {got_whole:?}"));
        }

        // 2. Live ScreenModelBackend byte-by-byte fragmented
        let (full_frag, non_dim_frag) = eval_screen_model_frame(bytes, 80, 24, 1);
        let got_frag =
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full_frag, &non_dim_frag);
        if got_frag != expected {
            failures.push(format!("{name} [screen_model frag]: got {got_frag:?}"));
        }

        // 3. Tmux single-capture draft_panes_from_ansi
        let (full_ansi, non_dim_ansi) =
            nexus_pty::screen_model::draft_panes_from_ansi(bytes, 80, 24);
        let got_ansi =
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full_ansi, &non_dim_ansi);
        if got_ansi != expected {
            failures.push(format!("{name} [draft_panes_from_ansi]: got {got_ansi:?}"));
        }
    }
    assert!(
        failures.is_empty(),
        "adversarial italic controls aliased dim marker:\n{}",
        failures.join("\n")
    );
}

#[test]
fn sgr_color_save_restore_wide_history_and_literal_block_controls() {
    let readable_styles = [
        ("sgr_3_italic", "\x1b[3m"),
        ("sgr_23_not_italic", "\x1b[23m"),
        ("sgr_38_rgb_with_2", "\x1b[38;2;2;12;22m"),
        ("sgr_48_256_idx_2", "\x1b[48;5;2m"),
        ("sgr_38_colon_rgb_with_2", "\x1b[38:2:2:12:22m"),
        ("sgr_2_then_22", "\x1b[2;22m"),
        ("sgr_2_then_0", "\x1b[2m\x1b[0m"),
    ];

    for (name, style) in readable_styles {
        let frame = format!(
            "\x1b[0m\x1b[2J\x1b[H────────────────────\r\n> {style}keep draft\x1b[0m\r\n────────────────────\r\nFRAME_DONE"
        );
        let bytes = frame.as_bytes();
        let (full, non_dim) = eval_screen_model_frame(bytes, 80, 24, bytes.len());
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
            ComposerDraftState::Readable("keep draft".to_string()),
            "ScreenModelBackend failed for {name}"
        );
        let (full_ansi, non_dim_ansi) =
            nexus_pty::screen_model::draft_panes_from_ansi(bytes, 80, 24);
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full_ansi, &non_dim_ansi),
            ComposerDraftState::Readable("keep draft".to_string()),
            "draft_panes_from_ansi failed for {name}"
        );
    }

    // ?1049h / ?1049l: non-dim saved before alt screen, dim on alt screen, non-dim restored on exit.
    let alt_restore_non_dim = concat!(
        "\x1b[0m\x1b[?1049h\x1b[2malt dim\x1b[?1049l",
        "\x1b[2J\x1b[H────────────────────\r\n> keep draft\r\n────────────────────\r\nFRAME_DONE"
    );
    let (full, non_dim) =
        nexus_pty::screen_model::draft_panes_from_ansi(alt_restore_non_dim.as_bytes(), 80, 24);
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Readable("keep draft".to_string()),
        "?1049h/?1049l must restore non-dim state"
    );

    // ?1049h / ?1049l: dim saved before alt screen, cleared on alt screen, dim restored on exit.
    let alt_restore_dim = concat!(
        "\x1b[2J\x1b[H────────────────────\r\n> ",
        "\x1b[2m\x1b[?1049h\x1b[0malt bright\x1b[?1049l",
        "Ask anything...\x1b[0m\r\n────────────────────\r\nFRAME_DONE"
    );
    let (full, non_dim) =
        nexus_pty::screen_model::draft_panes_from_ansi(alt_restore_dim.as_bytes(), 80, 24);
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Empty,
        "?1049h/?1049l must restore dim state"
    );

    // ESC 7 / ESC 8 (DECSC / DECRC): dim saved, cleared, then restored.
    let decsc_restore_dim = concat!(
        "\x1b[2J\x1b[H────────────────────\r\n> ",
        "\x1b[2m\x1b7\x1b[0m\x1b8",
        "Ask anything...\x1b[0m\r\n────────────────────\r\nFRAME_DONE"
    );
    let (full, non_dim) =
        nexus_pty::screen_model::draft_panes_from_ansi(decsc_restore_dim.as_bytes(), 80, 24);
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Empty,
        "ESC 7 / ESC 8 must restore dim state"
    );

    // ESC c (RIS): resets dim and saved_dim.
    let ris_clears_dim = concat!(
        "\x1b[2m\x1b7\x1bc",
        "────────────────────\r\n> keep draft\r\n────────────────────\r\nFRAME_DONE"
    );
    let (full, non_dim) =
        nexus_pty::screen_model::draft_panes_from_ansi(ris_clears_dim.as_bytes(), 80, 24);
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Readable("keep draft".to_string()),
        "ESC c (RIS) must reset dim state"
    );

    // 79 / 80 / 81-col wide and combining history + literal `█` draft.
    let histories = [
        "界".repeat(42),
        format!("a{}", "界".repeat(42)),
        "🙂e\u{301}".repeat(42),
    ];
    for cols in [79u16, 80, 81] {
        for history in &histories {
            for draft in ["", "keep █ draft"] {
                let frame = format!(
                    "\x1b[2J\x1b[H\x1b[2m{history}history\x1b[0m\x1b[10;1H────────────────────\x1b[11;1H> {draft}\x1b[12;1H────────────────────\x1b[14;1HFRAME_DONE"
                );
                let bytes = frame.as_bytes();
                let expected = if draft.is_empty() {
                    ComposerDraftState::Empty
                } else {
                    ComposerDraftState::Readable(draft.to_string())
                };
                let (full, non_dim) = eval_screen_model_frame(bytes, cols, 24, bytes.len());
                assert_eq!(
                    TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &non_dim),
                    expected,
                    "ScreenModelBackend wide/combining history failed at cols={cols} draft={draft:?}"
                );
                let (full_ansi, non_dim_ansi) =
                    nexus_pty::screen_model::draft_panes_from_ansi(bytes, cols, 24);
                assert_eq!(
                    TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full_ansi, &non_dim_ansi),
                    expected,
                    "draft_panes_from_ansi wide/combining history failed at cols={cols} draft={draft:?}"
                );
            }
        }
    }
}

#[test]
fn agy_colored_mode_hint_is_empty_but_real_user_text_is_a_draft() {
    // T-665: agy mode hints are never-draft regardless of ANSI fg or footer presence,
    // while real user prose (even starting with "Auto mode:") stays a readable draft.
    let hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let muted = "\x1b[38;2;154;160;166m";
    for (text, style, footer, expected) in [
        (hint, muted, "? for shortcuts", ComposerDraftState::Empty),
        (
            "Auto mode:",
            muted,
            "? for shortcuts",
            ComposerDraftState::Empty,
        ),
        (
            "Auto mode: my notes",
            muted,
            "? for shortcuts",
            ComposerDraftState::Readable("Auto mode: my notes".to_string()),
        ),
        (
            "Auto mode: my notes",
            "\x1b[m",
            "",
            ComposerDraftState::Readable("Auto mode: my notes".to_string()),
        ),
        (hint, "\x1b[m", "", ComposerDraftState::Empty),
        (hint, "\x1b[m", "? for shortcuts", ComposerDraftState::Empty),
        (hint, muted, "", ComposerDraftState::Empty),
    ] {
        let rule = "─".repeat(80);
        let frame = format!(
            "previous turn\r\n{rule}\r\n\x1b[38;2;138;180;248m>\x1b[m {style}{text}\x1b[m\r\n{rule}\r\n{muted}{footer}\x1b[50Gauto · model\x1b[m\x1b[3;3H"
        );
        let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
            frame.as_bytes(),
            80,
            24,
            Some(TuiSubmitStrategy::Antigravity),
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
            expected
        );
    }
}

#[test]
fn agy_wrapped_shortcuts_footer_keeps_colored_hint_empty_and_real_input_intact() {
    let hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let muted = "\x1b[38;2;154;160;166m";
    for cols in [80u16, 125] {
        for (text, style, expected) in [
            (hint, muted, ComposerDraftState::Empty),
            (hint, "\x1b[m", ComposerDraftState::Empty),
            (
                "Auto mode: my actual draft",
                muted,
                ComposerDraftState::Readable("Auto mode: my actual draft".into()),
            ),
            (
                "Auto mode: my actual draft",
                "\x1b[m",
                ComposerDraftState::Readable("Auto mode: my actual draft".into()),
            ),
        ] {
            let rule = "─".repeat(cols as usize);
            let footer = format!(
                "? for shortcuts · {}",
                "long model and context status · ".repeat(8)
            );
            let frame = format!("previous turn\r\n{rule}\r\n\x1b[38;2;138;180;248m>\x1b[m {style}{text}\x1b[m\r\n{rule}\r\n{muted}{footer}\x1b[m\x1b[3;3H");
            let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
                frame.as_bytes(),
                cols,
                24,
                Some(TuiSubmitStrategy::Antigravity),
            );
            assert_eq!(
                TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
                expected,
                "cols={cols}, text={text:?}, style={style:?}"
            );
        }
    }
}

#[test]
fn agy_running_task_row_and_divider_keeps_hint_empty_and_draft_intact() {
    let hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let muted = "\x1b[0;38;2;154;160;166m";
    let caret = "\x1b[0;38;2;138;180;248m>";
    let border = "\x1b[0;38;2;60;64;67m";
    let cols = 120u16;
    let rows = 40u16;
    let rule = format!("{border}{}\x1b[m", "─".repeat(cols as usize));
    let footer =
        format!("{muted}? for shortcuts   auto · Gemini 4 Neon · high   1 task(s) · /tasks\x1b[m");
    let one_row_tray = "  ● [15:38:27] flock -x /tmp/work.lock cargo test ... running";
    let two_row_tray = format!(
        "{one_row_tray}\r\n  ● [15:39:02] cargo test -p nexus-pty --test draft_preservation ... running"
    );

    // Positive controls: 1-row and 2-row running-task trays with muted mode hint.
    for tray in [one_row_tray, two_row_tray.as_str()] {
        let frame = format!(
            "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{caret}\x1b[m {muted}{hint}\x1b[m\r\n{rule}\r\n{tray}\r\n{rule}\r\n{footer}\x1b[3;3H"
        );
        let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
            frame.as_bytes(),
            cols,
            rows,
            Some(TuiSubmitStrategy::Antigravity),
        );
        assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&full));
        assert_eq!(TuiSubmitStrategy::Antigravity.blocking_dialog(&full), None);
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
            ComposerDraftState::Empty,
            "tray={tray:?}"
        );
    }

    // Controls on the same running-task tray layout:
    // 1) Hint text is never-draft even in default fg (T-665).
    // 2) Real draft starting with "Auto mode:" in muted or default fg -> Readable(draft).
    for (text, style, expected) in [
        (hint, "\x1b[m", ComposerDraftState::Empty),
        (
            "Auto mode: my actual draft",
            muted,
            ComposerDraftState::Readable("Auto mode: my actual draft".to_owned()),
        ),
        (
            "Auto mode: my actual draft",
            "\x1b[m",
            ComposerDraftState::Readable("Auto mode: my actual draft".to_owned()),
        ),
    ] {
        let frame = format!(
            "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{caret}\x1b[m {style}{text}\x1b[m\r\n{rule}\r\n{one_row_tray}\r\n{rule}\r\n{footer}\x1b[3;3H"
        );
        let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
            frame.as_bytes(),
            cols,
            rows,
            Some(TuiSubmitStrategy::Antigravity),
        );
        assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&full));
        assert_eq!(TuiSubmitStrategy::Antigravity.blocking_dialog(&full), None);
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
            expected,
            "text={text:?}, style={style:?}"
        );
    }

    // 3) Multi-line real draft inside live composer with a stale muted hint composer directly
    //    above it in scrollback: `agy_composer_bottom_border` must NEVER jump over the draft.
    let multiline_frame = format!(
        "\x1b[2J\x1b[H{rule}\r\n{caret}\x1b[m {muted}{hint}\x1b[m\r\n{rule}\r\n{rule}\r\n{caret}\x1b[m line 1\r\n  line 2\r\n{rule}\r\n{footer}\x1b[6;3H"
    );
    let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
        multiline_frame.as_bytes(),
        cols,
        rows,
        Some(TuiSubmitStrategy::Antigravity),
    );
    assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&full));
    assert_eq!(TuiSubmitStrategy::Antigravity.blocking_dialog(&full), None);
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
        ComposerDraftState::Readable("line 1\n  line 2".to_owned())
    );

    // 4) Blocking dialog between `prev_border` and `footer_divider` with stale muted hint above
    //    `prev_border`: `blocking_dialog` is Some and the hint is never-draft (Empty).
    let dialog_frame = format!(
        "\x1b[2J\x1b[H{rule}\r\n{caret}\x1b[m {muted}{hint}\x1b[m\r\n{rule}\r\n  Allow this command?\r\n  1. Allow\r\n{rule}\r\n{footer}\x1b[3;3H"
    );
    let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
        dialog_frame.as_bytes(),
        cols,
        rows,
        Some(TuiSubmitStrategy::Antigravity),
    );
    assert!(TuiSubmitStrategy::Antigravity
        .blocking_dialog(&full)
        .is_some());
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
        ComposerDraftState::Empty
    );
}

#[test]
fn agy_esc_to_cancel_footer_keeps_hint_empty_and_draft_intact() {
    let hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let muted = "\x1b[0;38;2;154;160;166m";
    let caret = "\x1b[0;38;2;138;180;248m>";
    let border = "\x1b[0;38;2;60;64;67m";

    for (cols, footer_body) in [
        (120u16, "esc to cancel   auto · Gemini 4 Neon · high"),
        (
            80u16,
            "esc to cancel   auto · Gemini 4 Neon · high · extended wrapped status line for 80 cols",
        ),
    ] {
        let rule = format!("{border}{}\x1b[m", "─".repeat(cols as usize));
        for (text, style, expected) in [
            (hint, muted, ComposerDraftState::Empty),
            (hint, "\x1b[m", ComposerDraftState::Empty),
            (
                "Auto mode: my actual draft",
                muted,
                ComposerDraftState::Readable("Auto mode: my actual draft".to_owned()),
            ),
            (
                "Auto mode: my actual draft",
                "\x1b[m",
                ComposerDraftState::Readable("Auto mode: my actual draft".to_owned()),
            ),
        ] {
            let frame = format!(
                "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{caret}\x1b[m {style}{text}\x1b[m\r\n{rule}\r\n{muted}{footer_body}\x1b[m\x1b[3;3H"
            );
            let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
                frame.as_bytes(),
                cols,
                40,
                Some(TuiSubmitStrategy::Antigravity),
            );
            assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&full));
            assert_eq!(TuiSubmitStrategy::Antigravity.blocking_dialog(&full), None);
            assert_eq!(
                TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
                expected,
                "cols={cols}, text={text:?}, style={style:?}"
            );
        }
    }
}

#[test]
fn agy_running_task_tray_with_esc_to_cancel_footer_keeps_hint_empty_and_draft_intact() {
    let hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let muted = "\x1b[0;38;2;154;160;166m";
    let caret = "\x1b[0;38;2;138;180;248m>";
    let border = "\x1b[0;38;2;60;64;67m";
    let cols = 120u16;
    let rule = format!("{border}{}\x1b[m", "─".repeat(cols as usize));
    let tray = "  ● [15:38:27] flock -x /tmp/work.lock cargo test ... running";
    let footer = format!("{muted}esc to cancel   auto · Gemini 4 Neon · high   1 task(s)\x1b[m");

    for (text, style, expected) in [
        (hint, muted, ComposerDraftState::Empty),
        (hint, "\x1b[m", ComposerDraftState::Empty),
        (
            "Auto mode: real draft with tray",
            "\x1b[m",
            ComposerDraftState::Readable("Auto mode: real draft with tray".to_owned()),
        ),
    ] {
        let frame = format!(
            "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{caret}\x1b[m {style}{text}\x1b[m\r\n{rule}\r\n{tray}\r\n{rule}\r\n{footer}\x1b[3;3H"
        );
        let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
            frame.as_bytes(),
            cols,
            40,
            Some(TuiSubmitStrategy::Antigravity),
        );
        assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(&full));
        assert_eq!(TuiSubmitStrategy::Antigravity.blocking_dialog(&full), None);
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
            expected,
            "text={text:?}, style={style:?}"
        );
    }
}

#[test]
fn agy_mode_hints_and_footer_rows_are_never_draft() {
    let muted = "\x1b[0;38;2;154;160;166m";
    let caret = "\x1b[0;38;2;138;180;248m>";
    let border = "\x1b[0;38;2;60;64;67m";

    let auto_hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let plan_hint = "Plan mode: research & plan only (shift+tab to cycle)";
    let accept_hint = "Accept-edits mode: file edits auto-approved (shift+tab to cycle)";

    // 1. Styled (muted-fg) agy mode hints — including narrow-pane wrap, software reverse-video
    //    cursor on 'A', non-standard subagent footer, indented footer, and empty footer — are
    //    masked at the VT cell layer so ALL classifiers treat them as Empty (even when the
    //    outbound paste happens to share the exact placeholder text, until the TUI repaints it
    //    in default input foreground).
    let styled_cases: &[(u16, String, &str, &str)] = &[
        (
            52,
            format!("{caret}\x1b[m {muted}{auto_hint}\x1b[m"),
            "subagent 5m22s",
            auto_hint,
        ),
        (
            80,
            format!(
                "{caret}\x1b[m \x1b[7mA\x1b[27m{muted}uto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[m"
            ),
            "  ? for shortcuts   auto · Gemini 4 Neon",
            auto_hint,
        ),
        (
            80,
            format!(
                "{caret}\x1b[m \x1b[7mA\x1b[27m{muted}uto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[m"
            ),
            "  subagent 1m10s",
            auto_hint,
        ),
        (
            80,
            format!("{caret}\x1b[m {muted}{plan_hint}\x1b[m"),
            "",
            plan_hint,
        ),
    ];

    for (cols, composer_body, footer_text, literal_hint) in styled_cases {
        let rule = format!("{border}{}\x1b[m", "─".repeat(*cols as usize));
        let frame = format!(
            "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{composer_body}\r\n{rule}\r\n{muted}{footer_text}\x1b[m\x1b[3;3H"
        );
        let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
            frame.as_bytes(),
            *cols,
            24,
            Some(TuiSubmitStrategy::Antigravity),
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
            ComposerDraftState::Empty,
            "styled hint must be Empty: cols={cols} body={composer_body:?} footer={footer_text:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink(&full, &filtered),
            nexus_pty::ComposerInk::Empty,
            "styled hint must be masked to Empty in composer_ink: body={composer_body:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink_for_paste(
                &full,
                &filtered,
                "unrelated bus payload",
            ),
            nexus_pty::ComposerInk::Empty,
            "styled hint must remain Empty for unrelated paste: body={composer_body:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink_for_paste(&full, &filtered, literal_hint),
            nexus_pty::ComposerInk::Empty,
            "unpainted styled placeholder must remain Empty even if written equals hint text"
        );
        assert!(
            !TuiSubmitStrategy::Antigravity.has_human_draft(&filtered),
            "has_human_draft must be false for styled hint: body={composer_body:?}"
        );
    }

    // 2. Unmasked default-fg mode hints and exact/column-separated footer chrome:
    //    - Pre-paste draft inspection treats them as never-draft (Empty / has_human_draft=false).
    //    - Post-paste ownership-aware ink (`composer_ink` and `composer_ink_for_paste`) preserves
    //      Ink when the authored paste literally equals that string (T-665 R2), while treating
    //      an unmasked placeholder that does NOT match `written` as Empty.
    let unmasked_agy_cases: &[(&str, &str)] = &[
        (plan_hint, "subagent 1m04s"),
        (accept_hint, ""),
        ("? for shortcuts   auto · Gemini 4 Neon", ""),
        ("esc to cancel", ""),
        ("shift+tab to cycle", ""),
    ];

    for (literal, footer_text) in unmasked_agy_cases {
        let rule = format!("{border}{}\x1b[m", "─".repeat(80));
        let frame = format!(
            "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{caret}\x1b[m {literal}\r\n{rule}\r\n{muted}{footer_text}\x1b[m\x1b[3;3H"
        );
        let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
            frame.as_bytes(),
            80,
            24,
            Some(TuiSubmitStrategy::Antigravity),
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.inspect_composer_draft(&full, &filtered),
            ComposerDraftState::Empty,
            "unmasked hint/footer must be never-draft before paste: literal={literal:?}"
        );
        assert!(
            !TuiSubmitStrategy::Antigravity.has_human_draft(&filtered),
            "has_human_draft must be false for hint/footer: literal={literal:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink(&full, &filtered),
            nexus_pty::ComposerInk::Ink,
            "ownership-phase composer_ink must not suppress default-fg ink: literal={literal:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink_for_paste(
                &full,
                &filtered,
                "unrelated bus payload",
            ),
            nexus_pty::ComposerInk::Empty,
            "unmasked hint/footer must stay Empty when it does not match written: literal={literal:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink_for_paste(&full, &filtered, "Auto mode:"),
            nexus_pty::ComposerInk::Empty,
            "short prefix payload must not match unmasked hint/footer: literal={literal:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink_for_paste(&full, &filtered, literal),
            nexus_pty::ComposerInk::Ink,
            "owned paste matching literal hint/footer must report Ink: literal={literal:?}"
        );
    }

    // 3. Claude footer/mode chrome: never-draft pre-paste, ownership-aware Ink post-paste.
    let claude_rule = "─".repeat(80);
    for chrome in [
        "⏵⏵ bypass permissions on (shift+tab to cycle)",
        "? for shortcuts",
        "esc to interrupt",
    ] {
        let pane = format!("{claude_rule}\n❯ {chrome}\n{claude_rule}\n");
        assert_eq!(
            TuiSubmitStrategy::Claude.inspect_composer_draft(&pane, &pane),
            ComposerDraftState::Empty,
            "claude footer chrome must be never-draft: {chrome:?}"
        );
        assert!(!TuiSubmitStrategy::Claude.has_human_draft(&pane));
        assert_eq!(
            TuiSubmitStrategy::Claude.composer_ink(&pane, &pane),
            nexus_pty::ComposerInk::Ink,
            "claude default-fg owned ink must not be suppressed: {chrome:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Claude.composer_ink_for_paste(&pane, &pane, "unrelated bus payload"),
            nexus_pty::ComposerInk::Empty
        );
        assert_eq!(
            TuiSubmitStrategy::Claude.composer_ink_for_paste(
                &pane,
                &pane,
                &format!("{chrome}\n"),
            ),
            nexus_pty::ComposerInk::Ink,
            "claude owned paste with trailing newline matching chrome literal must report Ink: {chrome:?}"
        );
    }

    // 4. R1 negative controls (both Antigravity and Claude across ALL classifiers):
    //    prefix-plus-prose single-line drafts and multiline drafts beginning with chrome-like
    //    lines MUST remain real human drafts (Readable / has_human_draft=true / Ink).
    let real_drafts = [
        "Auto mode: my notes",
        "Auto mode:",
        "Auto",
        "please check ? for shortcuts in docs",
        "update shift+tab handler",
        "? for shortcuts: document the handler",
        "? for shortcuts should open the help modal",
        "esc to cancel the pending request",
        "esc to cancel: explain the cancellation path",
        "esc to interrupt the build",
        "esc to interrupt: explain SIGINT handling",
        "shift+tab to switch modes in tests",
        "shift+tab to cycle through panes in tmux",
        "⏵⏵ bypass permissions on (shift+tab to cycle) needs a regression test",
        "esc to cancel\nplease preserve this actual draft",
        "? for shortcuts\nplease preserve this actual draft",
        "esc to interrupt\nplease preserve this actual draft",
        "shift+tab to cycle\nplease preserve this actual draft",
        "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\nplease preserve this actual draft",
        "Auto mode: edits\nplease preserve (shift+tab to cycle)",
    ];

    let rule = "─".repeat(80);
    for real_draft in real_drafts {
        for (strategy, glyph, footer) in [
            (TuiSubmitStrategy::Antigravity, ">", "? for shortcuts"),
            (
                TuiSubmitStrategy::Claude,
                "❯",
                "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            ),
        ] {
            let mut lines = real_draft.lines();
            let first = lines.next().unwrap_or("");
            let mut body = format!("{glyph} {first}");
            for cont in lines {
                body.push('\n');
                body.push_str(cont);
            }
            let pane = format!("previous turn\n{rule}\n{body}\n{rule}\n{footer}\n");
            assert_eq!(
                strategy.inspect_composer_draft(&pane, &pane),
                ComposerDraftState::Readable(real_draft.to_string()),
                "strategy={strategy:?} real draft must stay preserved: {real_draft:?}"
            );
            assert!(
                strategy.has_human_draft(&pane),
                "strategy={strategy:?} has_human_draft must be true: {real_draft:?}"
            );
            assert_eq!(
                strategy.composer_ink(&pane, &pane),
                nexus_pty::ComposerInk::Ink,
                "strategy={strategy:?} composer_ink must be Ink: {real_draft:?}"
            );
            assert_eq!(
                strategy.composer_ink_for_paste(&pane, &pane, "unrelated bus payload"),
                nexus_pty::ComposerInk::Ink,
                "strategy={strategy:?} composer_ink_for_paste must be Ink: {real_draft:?}"
            );
        }
    }
}

#[test]
fn composer_ink_for_paste_preserves_owned_multiline_residuals() {
    let muted = "\x1b[0;38;2;154;160;166m";
    let caret = "\x1b[0;38;2;138;180;248m>";
    let border = "\x1b[0;38;2;60;64;67m";
    let auto_hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let auto_multiline = format!("{auto_hint}\nplease preserve");
    let rule = "─".repeat(80);

    // 1. Owned residuals after partial line-oriented cleanup (e.g. Ctrl+A/Ctrl+K removing later
    //    or earlier lines of a multiline paste) must remain ComposerInk::Ink so cleanup does
    //    not terminate prematurely before zero owned residual remains.
    let owned_residual_cases: &[(&str, &str)] = &[
        ("esc to cancel", "esc to cancel\nplease preserve"),
        ("esc to cancel", "please preserve\nesc to cancel"),
        ("esc to cancel", "first line\nesc to cancel\nlast line"),
        (
            "esc to cancel\n? for shortcuts",
            "esc to cancel\n? for shortcuts\nplease preserve",
        ),
        (
            "esc to cancel\n? for shortcuts",
            "esc to cancel\nplease preserve\n? for shortcuts",
        ),
        (
            "esc to cancel",
            "esc to cancel: explain the cancellation path",
        ),
        ("esc to interrupt", "esc to interrupt\nplease preserve\n"),
        (auto_hint, &auto_multiline),
    ];

    for (rendered_residual, written) in owned_residual_cases {
        for (strategy, glyph, footer) in [
            (
                TuiSubmitStrategy::Antigravity,
                ">",
                "? for shortcuts   auto · Gemini 4 Neon",
            ),
            (
                TuiSubmitStrategy::Claude,
                "❯",
                "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            ),
        ] {
            let mut lines = rendered_residual.split('\n');
            let first = lines.next().unwrap_or("");
            let mut body = format!("{glyph} {first}");
            for cont in lines {
                body.push('\n');
                body.push_str(cont);
            }
            let pane = format!("previous turn\n{rule}\n{body}\n{rule}\n{footer}\n");
            assert_eq!(
                strategy.composer_ink_for_paste(&pane, &pane, written),
                nexus_pty::ComposerInk::Ink,
                "strategy={strategy:?} residual={rendered_residual:?} of written={written:?} must stay Ink"
            );
        }
    }

    // 2. Soft-wrapped AGY mode hint residual when the second line of `written` was already deleted.
    let narrow_rule = format!("{border}{}\x1b[m", "─".repeat(52));
    let wrapped_frame = format!(
        "\x1b[2J\x1b[Hprevious turn\r\n{narrow_rule}\r\n{caret}\x1b[m {auto_hint}\r\n{narrow_rule}\r\n{muted}subagent 5m22s\x1b[m\x1b[3;3H"
    );
    let (wrapped_full, wrapped_filtered) = nexus_pty::screen_model::captured_draft_panes(
        wrapped_frame.as_bytes(),
        52,
        24,
        Some(TuiSubmitStrategy::Antigravity),
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink_for_paste(
            &wrapped_full,
            &wrapped_filtered,
            &format!("{auto_hint}\nplease preserve"),
        ),
        nexus_pty::ComposerInk::Ink,
        "soft-wrapped owned first-line hint residual must stay Ink"
    );

    // 3. Once the composer actually empties and repaints a muted VT placeholder, `composer_ink_for_paste`
    //    must report Empty even when `written` contained that placeholder text as one of its lines.
    let styled_empty_frame = format!(
        "\x1b[2J\x1b[Hprevious turn\r\n{narrow_rule}\r\n{caret}\x1b[m {muted}{auto_hint}\x1b[m\r\n{narrow_rule}\r\n{muted}subagent 5m22s\x1b[m\x1b[3;3H"
    );
    let (empty_full, empty_filtered) = nexus_pty::screen_model::captured_draft_panes(
        styled_empty_frame.as_bytes(),
        52,
        24,
        Some(TuiSubmitStrategy::Antigravity),
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink_for_paste(
            &empty_full,
            &empty_filtered,
            &format!("{auto_hint}\nplease preserve"),
        ),
        nexus_pty::ComposerInk::Empty,
        "muted VT placeholder after complete deletion must report Empty"
    );

    // 4. Negative controls: unrelated chrome must remain Empty when `written` does not own it.
    for (rendered_chrome, unrelated_written) in [
        ("esc to cancel", "unrelated payload"),
        ("? for shortcuts", "please check ? for shortcuts in docs"),
        (auto_hint, "Auto mode:"),
        ("esc to cancel   auto · Gemini 4 Neon", "esc to cancel"),
        ("esc to cancel\n? for shortcuts", "unrelated\npayload"),
    ] {
        let mut lines = rendered_chrome.split('\n');
        let first = lines.next().unwrap_or("");
        let mut body = format!("> {first}");
        for cont in lines {
            body.push('\n');
            body.push_str(cont);
        }
        let pane = format!("previous turn\n{rule}\n{body}\n{rule}\n");
        assert_eq!(
            TuiSubmitStrategy::Antigravity.composer_ink_for_paste(
                &pane,
                &pane,
                unrelated_written,
            ),
            nexus_pty::ComposerInk::Empty,
            "unrelated chrome={rendered_chrome:?} for written={unrelated_written:?} must remain Empty"
        );
    }
}

#[test]
fn claude_dim_contextual_suggestion_is_empty_without_clobbering_real_draft() {
    let rule = "─".repeat(80);
    let bypass_footer = "⏵⏵ bypass permissions on (shift+tab to cycle)";
    let shortcuts_footer = "? for shortcuts";
    let statusline_and_footer =
        "Opus 5.5 · 14% ctx\r\n⏵⏵ bypass permissions on (shift+tab to cycle)";

    // 1. Unfocused Claude Code contextual dim prompt suggestion (SGR 2) with Claude footer chrome
    //    must classify as Empty / ComposerInk::Empty so /compact and bus delivery proceed without stalling.
    for (suggestion, footer) in [
        ("check prism's review and package T-1087", bypass_footer),
        ("yes, go ahead and commit the hotfix", shortcuts_footer),
        (
            "now run the targeted regression tests   ↵ send",
            statusline_and_footer,
        ),
    ] {
        let frame = format!(
            "\x1b[2J\x1b[Hprevious turn finished\r\n{rule}\r\n❯ \x1b[2m{suggestion}\x1b[22m\r\n{rule}\r\n{footer}\r\n"
        );
        let (full, filtered) = nexus_pty::screen_model::captured_draft_panes(
            frame.as_bytes(),
            80,
            24,
            Some(TuiSubmitStrategy::Claude),
        );
        assert_eq!(
            TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &filtered),
            ComposerDraftState::Empty,
            "unfocused Claude dim suggestion {suggestion:?} must classify as Empty"
        );
        assert_eq!(
            TuiSubmitStrategy::Claude.composer_ink(&full, &filtered),
            nexus_pty::ComposerInk::Empty,
            "unfocused Claude dim suggestion {suggestion:?} must report ComposerInk::Empty"
        );
    }

    // 2. Focused Claude Code contextual prompt suggestion (`invert(s[0]) + dim(s[1..])` from
    //    Claude Code's `Rr` renderer) must ALSO classify as Empty / ComposerInk::Empty.
    let focused_frame = format!(
        "\x1b[2J\x1b[Hprevious turn finished\r\n{rule}\r\n❯ \x1b[7mc\x1b[27m\x1b[2mheck prism's review and package T-1087\x1b[22m\r\n{rule}\r\n{bypass_footer}\r\n"
    );
    let (focused_full, focused_filtered) = nexus_pty::screen_model::captured_draft_panes(
        focused_frame.as_bytes(),
        80,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&focused_full, &focused_filtered),
        ComposerDraftState::Empty,
        "focused Claude inverse-first-char + dim-rest suggestion must classify as Empty"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.composer_ink(&focused_full, &focused_filtered),
        nexus_pty::ComposerInk::Empty
    );

    // 3. Ink-wrapped multi-row Claude contextual suggestion (focused & unfocused) inside a closed composer.
    let narrow_rule = "─".repeat(48);
    let wrapped_unfocused = format!(
        "\x1b[2J\x1b[Hdone\r\n{narrow_rule}\r\n❯ \x1b[2mcheck prism's review and package\x1b[22m\r\n  \x1b[2mthe daemon hotfix next\x1b[22m\r\n{narrow_rule}\r\n{bypass_footer}\r\n"
    );
    let (wu_full, wu_filtered) = nexus_pty::screen_model::captured_draft_panes(
        wrapped_unfocused.as_bytes(),
        48,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&wu_full, &wu_filtered),
        ComposerDraftState::Empty,
        "Ink-wrapped unfocused dim suggestion must classify as Empty"
    );
    let wrapped_focused = format!(
        "\x1b[2J\x1b[Hdone\r\n{narrow_rule}\r\n❯ \x1b[7mc\x1b[27m\x1b[2mheck prism's review and package\x1b[22m\r\n  \x1b[2mthe daemon hotfix next\x1b[22m\r\n{narrow_rule}\r\n{bypass_footer}\r\n"
    );
    let (wf_full, wf_filtered) = nexus_pty::screen_model::captured_draft_panes(
        wrapped_focused.as_bytes(),
        48,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&wf_full, &wf_filtered),
        ComposerDraftState::Empty,
        "Ink-wrapped focused inverse+dim suggestion must classify as Empty"
    );

    // 4. Negative controls: NEVER clobber a real human draft (normal, 1-char inverted, multi-char
    //    inverted, collapsed paste, or bare dim-only text without Claude footer chrome).
    let real_draft_frame = format!(
        "\x1b[2J\x1b[Hdone\r\n{rule}\r\n❯ wait don't compact yet\r\n{rule}\r\n{bypass_footer}\r\n"
    );
    let (rd_full, rd_filtered) = nexus_pty::screen_model::captured_draft_panes(
        real_draft_frame.as_bytes(),
        80,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&rd_full, &rd_filtered),
        ComposerDraftState::Readable("wait don't compact yet".into())
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.composer_ink(&rd_full, &rd_filtered),
        nexus_pty::ComposerInk::Ink
    );

    let one_char_inv_draft = format!(
        "\x1b[2J\x1b[Hdone\r\n{rule}\r\n❯ \x1b[7mw\x1b[27m\r\n{rule}\r\n{bypass_footer}\r\n"
    );
    let (c1_full, c1_filtered) = nexus_pty::screen_model::captured_draft_panes(
        one_char_inv_draft.as_bytes(),
        80,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&c1_full, &c1_filtered),
        ComposerDraftState::Readable("w".into()),
        "1-char human draft under inverse cursor without dim suffix must stay Readable"
    );

    let multi_char_inv_draft = format!(
        "\x1b[2J\x1b[Hdone\r\n{rule}\r\n❯ \x1b[7mw\x1b[27mait\r\n{rule}\r\n{bypass_footer}\r\n"
    );
    let (cm_full, cm_filtered) = nexus_pty::screen_model::captured_draft_panes(
        multi_char_inv_draft.as_bytes(),
        80,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&cm_full, &cm_filtered),
        ComposerDraftState::Readable("wait".into()),
        "human draft with inverse cursor at col 0 must stay Readable"
    );

    let dim_pasted_marker = format!(
        "\x1b[2J\x1b[Hdone\r\n{rule}\r\n❯ \x1b[2m[Pasted text #1 +5 lines]\x1b[22m\r\n{rule}\r\n{bypass_footer}\r\n"
    );
    let (dp_full, dp_filtered) = nexus_pty::screen_model::captured_draft_panes(
        dim_pasted_marker.as_bytes(),
        80,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert!(matches!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&dp_full, &dp_filtered),
        ComposerDraftState::Uncertain(_)
    ));

    let bare_no_footer_dim =
        format!("\x1b[2J\x1b[Hdone\r\n{rule}\r\n❯ \x1b[2mleftover dim text\x1b[22m\r\n{rule}\r\n");
    let (bf_full, bf_filtered) = nexus_pty::screen_model::captured_draft_panes(
        bare_no_footer_dim.as_bytes(),
        80,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert!(matches!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&bf_full, &bf_filtered),
        ComposerDraftState::Uncertain(_)
    ));
    assert_eq!(
        TuiSubmitStrategy::Claude.composer_ink(&bf_full, &bf_filtered),
        nexus_pty::ComposerInk::Unclear
    );
}

#[test]
fn busy_agy_tall_task_tray_keeps_the_editable_queue_target() {
    let agy = TuiSubmitStrategy::Antigravity;
    let rule = "─".repeat(80);
    let tray = "  ● [15:38:27] compiling\n".repeat(14);
    let pane = format!("{rule}\n> \n{rule}\n{tray}{rule}\nesc to cancel   auto · 14 task(s)\n");
    assert!(agy.prompt_rendered(&pane));
    assert_eq!(agy.prompt_diagnostic(&pane), "rendered");
    assert_eq!(agy.prompt_diagnostic(""), "empty_screen");
    assert_eq!(agy.prompt_diagnostic("working"), "missing_composer_anchor");
    assert_eq!(
        agy.prompt_diagnostic(&pane.replace("●", "quoted")),
        "agy_unrecognized_task_rows"
    );
    assert_eq!(
        agy.inspect_composer_draft(&pane, &pane),
        ComposerDraftState::Empty
    );
    let draft = pane.replace("> ", "> operator text");
    assert_eq!(
        agy.inspect_composer_draft(&draft, &draft),
        ComposerDraftState::Readable("operator text".into())
    );
    for stale in [
        pane.replace("esc to cancel", "transcript"),
        pane.replace("compiling", "Allow this command?"),
        pane.replace("●", "quoted"),
        pane.replace(&tray, &tray.repeat(3)),
        format!("{pane}new output"),
    ] {
        assert!(!agy.prompt_rendered(&stale));
    }
}

#[test]
fn agy_tall_task_tray_after_turn_requires_matching_shortcuts_footer() {
    let agy = TuiSubmitStrategy::Antigravity;
    let rule = "─".repeat(100);
    let tray = "  ● [15:38:27] compiling\n".repeat(14);
    let footer = "? for shortcuts   auto · Gemini 4 Neon · high   14 task(s) · /tasks";
    let pane = format!("{rule}\n> draft\n{rule}\n{tray}{rule}\n{footer}\n");
    assert!(agy.prompt_rendered(&pane));
    assert_eq!(
        agy.inspect_composer_draft(&pane, &pane),
        ComposerDraftState::Readable("draft".into())
    );
    for (invalid, reason) in [
        (
            pane.replace("14 task", "114 task"),
            "agy_shortcuts_task_count_unverified",
        ),
        (pane.replace(footer, "private text"), "agy_unknown_footer"),
        (
            pane.replace("compiling", "Allow this command?"),
            "agy_dialog_visible",
        ),
        (pane.replace(&tray, &tray.repeat(3)), "agy_tray_over_limit"),
        (pane.replace("●", "quoted"), "agy_unrecognized_task_rows"),
        (
            pane.replace(&format!("{rule}\n{footer}"), &format!("text\n{footer}")),
            "agy_missing_divider",
        ),
    ] {
        assert!(!agy.prompt_rendered(&invalid));
        assert_eq!(agy.prompt_diagnostic(&invalid), reason);
    }
}
