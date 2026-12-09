use nexus_harness_antigravity::native::input_queue::{
    StopQueuePolicy, SEND_NOW_HINT, SEND_NOW_KEY as NATIVE_KEY,
};

use nexus_harness_core::stop_queue::{
    NativeStopQueuePolicy, StopQueueDraft, StopQueueScreen, StopQueueView,
};
use std::cell::Cell;

const BORDER: &str = "────────────────────────────────────────";

fn screen<'a>(rows: &str) -> StopQueueScreen<'a> {
    StopQueueScreen {
        output_coherent: true,
        full: format!("{rows}\n{BORDER}\n> \n{BORDER}"),
        blocking_dialog: false,
        prompt_rendered: true,
        draft: StopQueueDraft::Empty,
        composer_has_focus: Box::new(|| true),
        owns_text: true,
    }
}

fn queue(text: &str) -> String {
    format!("▸ {text} {SEND_NOW_HINT}")
}

#[test]
fn capture_requires_one_native_row_and_an_empty_focused_coherent_composer() {
    let valid = queue("captured");
    assert!(StopQueuePolicy.capture(&screen(&valid)).is_some());
    for rows in [String::new(), format!("{valid}\n{valid}"), queue("")] {
        assert!(StopQueuePolicy.capture(&screen(&rows)).is_none());
    }
    for invalid in 0..5 {
        let mut view = screen(&valid);
        match invalid {
            0 => view.output_coherent = false,
            1 => view.composer_has_focus = Box::new(|| false),
            2 => view.blocking_dialog = true,
            3 => view.draft = StopQueueDraft::Readable("operator draft".into()),
            4 => view.draft = StopQueueDraft::Uncertain,
            _ => unreachable!(),
        }
        assert!(StopQueuePolicy.capture(&view).is_none());
    }
}

#[test]
fn continuation_requires_exact_returned_text_and_ownership_or_the_captured_native_row() {
    let queued = queue("captured");
    let row = StopQueuePolicy.capture(&screen(&queued)).unwrap();
    assert_eq!(
        StopQueuePolicy.continuation(&screen(&queued), "captured", &row),
        StopQueueView::Ready(NATIVE_KEY)
    );
    assert_eq!(
        StopQueuePolicy.continuation(&screen(""), "captured", &row),
        StopQueueView::WaitForRedraw
    );
    let mut returned = screen("");
    returned.draft = StopQueueDraft::Readable("captured".into());
    assert_eq!(
        StopQueuePolicy.continuation(&returned, "captured", &row),
        StopQueueView::Ready(b"\r")
    );
    returned.owns_text = false;
    assert_eq!(
        StopQueuePolicy.continuation(&returned, "captured", &row),
        StopQueueView::Refuse
    );
    returned.owns_text = true;
    returned.composer_has_focus = Box::new(|| false);
    assert_eq!(
        StopQueuePolicy.continuation(&returned, "captured", &row),
        StopQueueView::Refuse
    );
    returned.composer_has_focus = Box::new(|| true);
    returned.full = screen(&queued).full;
    assert_eq!(
        StopQueuePolicy.continuation(&returned, "captured", &row),
        StopQueueView::Refuse
    );
    returned.draft = StopQueueDraft::Empty;
    returned.composer_has_focus = Box::new(|| false);
    assert_eq!(
        StopQueuePolicy.continuation(&returned, "captured", &row),
        StopQueueView::Refuse
    );
    returned.full = screen("").full;
    returned.composer_has_focus = Box::new(|| true);
    returned.draft = StopQueueDraft::Readable("captured ".into());
    assert_eq!(
        StopQueuePolicy.continuation(&returned, "captured", &row),
        StopQueueView::Refuse
    );
}

#[test]
fn redraw_dialog_and_queue_vetoes_precede_the_live_focus_probe() {
    let queued = queue("captured");
    let row = StopQueuePolicy.capture(&screen(&queued)).unwrap();
    let focus_calls = Cell::new(0);
    let mut view = screen(&queued);
    view.composer_has_focus = Box::new(|| {
        focus_calls.set(focus_calls.get() + 1);
        true
    });
    view.output_coherent = false;
    view.blocking_dialog = true;
    view.prompt_rendered = false;
    assert_eq!(
        StopQueuePolicy.continuation(&view, "captured", &row),
        StopQueueView::WaitForRedraw
    );
    view.output_coherent = true;
    assert_eq!(
        StopQueuePolicy.continuation(&view, "captured", &row),
        StopQueueView::Refuse
    );
    view.blocking_dialog = false;
    assert_eq!(
        StopQueuePolicy.continuation(&view, "captured", &row),
        StopQueueView::WaitForRedraw
    );
    view.prompt_rendered = true;
    view.full = screen(&queue("edited")).full;
    assert_eq!(
        StopQueuePolicy.continuation(&view, "captured", &row),
        StopQueueView::Refuse
    );
    view.full = screen("").full;
    assert_eq!(
        StopQueuePolicy.continuation(&view, "captured", &row),
        StopQueueView::WaitForRedraw
    );
    view.draft = StopQueueDraft::Uncertain;
    assert_eq!(
        StopQueuePolicy.continuation(&view, "captured", &row),
        StopQueueView::Refuse
    );
    assert_eq!(focus_calls.get(), 0);
}

#[test]
fn antigravity_requires_the_send_now_offer_and_preserves_preview_metadata() {
    assert!(StopQueuePolicy.capture(&screen("▸ captured")).is_none());
    let row = StopQueuePolicy
        .capture(&screen(&queue("captured...")))
        .unwrap();
    assert_eq!(row.preview, "captured");
    assert!(row.truncated && row.send_now);
    assert_eq!(
        StopQueuePolicy.continuation(&screen(&queue("captured...")), "captured\nmore", &row),
        StopQueueView::Ready(NATIVE_KEY)
    );
    for changed in [queue("captured"), "▸ captured...".into()] {
        assert_eq!(
            StopQueuePolicy.continuation(&screen(&changed), "captured\nmore", &row),
            StopQueueView::Refuse
        );
    }
}
