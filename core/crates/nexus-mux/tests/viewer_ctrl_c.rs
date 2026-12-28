//! Tests for viewer `Ctrl+C` (`0x03`) interception in agent terminals vs plain shells.

use nexus_mux::{filter_viewer_ctrl_c, ViewerCtrlCRule};

#[test]
fn plain_shell_passes_ctrl_c_unchanged() {
    let mut has_typed = false;
    assert_eq!(
        filter_viewer_ctrl_c(ViewerCtrlCRule::PassThrough, None, &mut has_typed, b"\x03"),
        b"\x03"
    );
    assert_eq!(
        filter_viewer_ctrl_c(
            ViewerCtrlCRule::PassThrough,
            Some(b"\x15"),
            &mut has_typed,
            b"cmd\x03\x03"
        ),
        b"cmd\x03\x03"
    );
}

#[test]
fn agent_terminal_clears_typed_text_and_drops_empty_or_repeated_ctrl_c() {
    let mut has_typed = false;
    // Empty input box: Ctrl+C is dropped completely.
    assert!(
        filter_viewer_ctrl_c(
            ViewerCtrlCRule::DropOrClearInput,
            Some(b"\x15"),
            &mut has_typed,
            b"\x03"
        )
        .is_empty()
    );
    assert!(!has_typed);

    // Typed text followed by Ctrl+C emits the configured clear sequence instead of 0x03.
    let out = filter_viewer_ctrl_c(
        ViewerCtrlCRule::DropOrClearInput,
        Some(b"\x15"),
        &mut has_typed,
        b"hello\x03",
    );
    assert_eq!(out, b"hello\x15");
    assert!(!has_typed);

    // Repeated Ctrl+C right after clearing does nothing.
    assert!(
        filter_viewer_ctrl_c(
            ViewerCtrlCRule::DropOrClearInput,
            Some(b"\x15"),
            &mut has_typed,
            b"\x03\x03"
        )
        .is_empty()
    );

    // Submitting with Enter resets the typed-text state so a following Ctrl+C is dropped.
    let submitted = filter_viewer_ctrl_c(
        ViewerCtrlCRule::DropOrClearInput,
        Some(b"\x15"),
        &mut has_typed,
        b"run task\r\x03",
    );
    assert_eq!(submitted, b"run task\r");
    assert!(!has_typed);
}

#[test]
fn agent_terminal_without_clear_sequence_always_drops_ctrl_c() {
    let mut has_typed = false;
    let out = filter_viewer_ctrl_c(
        ViewerCtrlCRule::DropOrClearInput,
        None,
        &mut has_typed,
        b"draft\x03more",
    );
    assert_eq!(out, b"draftmore");
    assert!(has_typed);
}
