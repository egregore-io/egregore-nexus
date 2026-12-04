//! T-581: Overflowed Claude composer recognition, default unattached PTY dimensions, and
//! `'delivery stuck'` flag lifecycle on `ScreenModelBackend`.

use nexus_pty::{
    ByteWriter, ComposerDraftState, ComposerInk, ScreenModelBackend, TerminalAttachment,
    TerminalBackend, TerminalWriter, TuiSubmitStrategy, DEFAULT_UNATTACHED_PTY_COLS,
    DEFAULT_UNATTACHED_PTY_ROWS,
};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

const RULE: &str = "────────────────────────────────────────────────────────────────";

struct NoopWriter;
impl TerminalWriter for NoopWriter {
    fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

struct DummyTerminal {
    tx: broadcast::Sender<Vec<u8>>,
    size: Mutex<(u16, u16)>,
}

impl TerminalBackend for DummyTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(NoopWriter) as ByteWriter,
        }
    }

    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        *self.size.lock().unwrap() = (cols, rows);
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some(*self.size.lock().unwrap())
    }
}

#[test]
fn unattached_pty_defaults_are_120x40() {
    assert_eq!(DEFAULT_UNATTACHED_PTY_COLS, 120);
    assert_eq!(DEFAULT_UNATTACHED_PTY_ROWS, 40);
}

#[test]
fn overflowed_composer_is_ready_and_matches_pasted_tail_but_stays_uncertain_for_drafts() {
    let strategy = TuiSubmitStrategy::Claude;
    let overflow_pane = format!(
        "● earlier assistant reply\n\
         ─── ↑ 3 more ───────────────────────────────────────────────────\n\
           line four of pasted prompt\n\
           line five tail\n\
         {RULE}\n\
           ⏵⏵ bypass permissions on (shift+tab to cycle)"
    );
    // Simulate Claude dimming `↑ 3 more` out of the non-dim screen capture, leaving a rule.
    let non_dim_pane = format!(
        "● earlier assistant reply\n\
         ───          ───────────────────────────────────────────────────\n\
           line four of pasted prompt\n\
           line five tail\n\
         {RULE}\n\
           ⏵⏵ bypass permissions on (shift+tab to cycle)"
    );

    assert!(strategy.prompt_rendered(&overflow_pane));
    assert_eq!(
        strategy.composer_ink(&overflow_pane, &non_dim_pane),
        ComposerInk::Ink
    );
    assert!(matches!(
        strategy.inspect_composer_draft(&overflow_pane, &non_dim_pane),
        ComposerDraftState::Uncertain(_)
    ));

    let full_paste = "line one\nline two\nline three\nline four of pasted prompt\nline five tail";
    assert!(strategy.composer_holds_paste(&overflow_pane, full_paste));
    assert!(!strategy.composer_holds_paste(&overflow_pane, "completely different paste"));

    let operator_appended = format!(
        "● earlier assistant reply\n\
         ─── ↑ 3 more ───────────────────────────────────────────────────\n\
           line four of pasted prompt\n\
           line five tail and operator note\n\
         {RULE}\n\
           ⏵⏵ bypass permissions on (shift+tab to cycle)"
    );
    assert!(strategy.composer_keeps_paste(&operator_appended, full_paste));
    assert!(!strategy.composer_keeps_paste(&operator_appended, "unrelated paste"));
}

#[test]
fn non_overflow_arrow_lines_do_not_match_as_overflow_composer() {
    let strategy = TuiSubmitStrategy::Claude;
    for fake_top in [
        "─── ↑ 3 more items ─────────────────────────────────────────────",
        "↑ 3 more",
        "─── ↑ more ─────────────────────────────────────────────────────",
        "─── ↑ 3more ────────────────────────────────────────────────────",
    ] {
        let pane = format!(
            "● assistant prose quoting\n\
             {fake_top}\n\
               some body line\n\
             {RULE}\n\
               footer"
        );
        assert!(
            !strategy.prompt_rendered(&pane),
            "must reject non-overflow border: {fake_top}"
        );
        assert_eq!(
            strategy.composer_ink(&pane, &pane),
            ComposerInk::Hidden,
            "must not classify fake overflow as Ink: {fake_top}"
        );
    }
}

#[test]
fn screen_model_delivery_stuck_flag_clears_on_resize() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(8);
    let backend = Arc::new(DummyTerminal {
        tx,
        size: Mutex::new((80, 24)),
    });
    let screen = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);

    assert_eq!(screen.delivery_stuck_reason(), None);
    screen.set_delivery_stuck(Some("delivery stuck: composer unreadable".into()));
    assert_eq!(
        screen.delivery_stuck_reason().as_deref(),
        Some("delivery stuck: composer unreadable")
    );

    screen
        .resize(DEFAULT_UNATTACHED_PTY_COLS, DEFAULT_UNATTACHED_PTY_ROWS)
        .unwrap();
    assert_eq!(screen.delivery_stuck_reason(), None);
}
