#![cfg(test)]

use std::borrow::Cow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::{send_terminal_input, write_raw_mode_enter, write_raw_mode_exit, PolledResize};
use crate::cli::commands::terminal_viewport::{
    render_clipped_viewport, FocusSequenceFilter, InputActivityClassifier, LocalResizeAction,
    TerminalViewportState, RAW_MODE_ENTER_SEQ, RAW_MODE_EXIT_SEQ,
};

#[tokio::test]
async fn resize_poll_survives_continuous_relay_activity() {
    static COLS: AtomicUsize = AtomicUsize::new(80);
    fn sample() -> Option<(u16, u16)> {
        Some((COLS.load(Ordering::SeqCst) as u16, 24))
    }
    let mut watch = PolledResize::new(sample);
    COLS.store(120, Ordering::SeqCst);
    let deadline = tokio::time::sleep(Duration::from_secs(2));
    tokio::pin!(deadline);
    let mut relay_wakes = 0;
    loop {
        tokio::select! {
            _ = &mut deadline => panic!("active relay traffic starved resize polling"),
            _ = watch.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(10)) => relay_wakes += 1,
        }
    }
    assert!(
        relay_wakes > 0,
        "fixture must cancel polling before it completes"
    );
    assert_eq!(watch.last, Some((120, 24)));
}

#[test]
fn focus_filter_detects_whole_and_split_sequences_and_strips_them() {
    let mut filter = FocusSequenceFilter::new();

    // Whole focus-in and focus-out in one chunk with surrounding bytes.
    let out = filter.feed(b"abc\x1b[Idef\x1b[Oghi");
    assert!(out.focus_in);
    assert!(out.focus_out);
    assert_eq!(out.ended_focused, Some(false));
    assert_eq!(out.forward_bytes, b"abcdefghi");
    assert!(!filter.has_pending());

    // Split across ESC + "[I".
    let out1 = filter.feed(b"hello\x1b");
    assert!(!out1.focus_in);
    assert!(!out1.focus_out);
    assert_eq!(out1.forward_bytes, b"hello");
    assert!(filter.has_pending());

    let out2 = filter.feed(b"[I world");
    assert!(out2.focus_in);
    assert!(!out2.focus_out);
    assert_eq!(out2.ended_focused, Some(true));
    assert_eq!(out2.forward_bytes, b" world");
    assert!(!filter.has_pending());

    // Split across ESC[ + "O".
    let out3 = filter.feed(b"\x1b[");
    assert!(!out3.focus_in);
    assert!(!out3.focus_out);
    assert!(out3.forward_bytes.is_empty());
    assert!(filter.has_pending());

    let out4 = filter.feed(b"O");
    assert!(!out4.focus_in);
    assert!(out4.focus_out);
    assert_eq!(out4.ended_focused, Some(false));
    assert!(out4.forward_bytes.is_empty());
    assert!(!filter.has_pending());

    // Split across three single-byte reads: ESC, [, I.
    assert!(filter.feed(b"\x1b").forward_bytes.is_empty());
    assert!(filter.feed(b"[").forward_bytes.is_empty());
    let out5 = filter.feed(b"I");
    assert!(out5.focus_in);
    assert!(out5.forward_bytes.is_empty());
    assert!(!filter.has_pending());
}

#[test]
fn focus_filter_flushes_standalone_escape_and_preserves_ansi_and_detach() {
    let mut filter = FocusSequenceFilter::new();

    // Bare Escape held pending until timeout flush.
    let out = filter.feed(b"\x1b");
    assert!(out.forward_bytes.is_empty());
    assert!(filter.has_pending());
    assert_eq!(filter.flush_pending(), vec![0x1b]);
    assert!(!filter.has_pending());
    assert!(filter.flush_pending().is_empty());

    // Trailing "\x1b[" also flushes cleanly.
    let out_csi = filter.feed(b"\x1b[");
    assert!(out_csi.forward_bytes.is_empty());
    assert!(filter.has_pending());
    assert_eq!(filter.flush_pending(), b"\x1b[");

    // Normal ANSI arrow keys and bracketed paste pass through untouched.
    let arrows = filter.feed(b"\x1b[A\x1b[B\x1b[1;5C");
    assert!(!arrows.focus_in);
    assert!(!arrows.focus_out);
    assert_eq!(arrows.forward_bytes, b"\x1b[A\x1b[B\x1b[1;5C");
    assert!(!filter.has_pending());

    // Double ESC followed by focus-in forwards the first ESC and strips focus-in.
    let dbl = filter.feed(b"\x1b\x1b[I");
    assert!(dbl.focus_in);
    assert_eq!(dbl.forward_bytes, vec![0x1b]);

    // Ctrl-] (0x1d) passes straight through transparently alongside focus sequences.
    let passthrough = filter.feed(&[b'\x1b', b'[', b'I', b'a', 0x1d, b'b']);
    assert!(passthrough.focus_in);
    assert_eq!(passthrough.forward_bytes, vec![b'a', 0x1d, b'b']);
}

#[test]
fn raw_mode_sequences_enable_focus_reporting_and_restore_cleanly() {
    let mut enter_buf = Vec::new();
    write_raw_mode_enter(&mut enter_buf).unwrap();
    assert_eq!(enter_buf, RAW_MODE_ENTER_SEQ);
    assert_eq!(enter_buf, b"\x1b[?1004h");

    let mut exit_buf = Vec::new();
    write_raw_mode_exit(&mut exit_buf).unwrap();
    assert_eq!(exit_buf, RAW_MODE_EXIT_SEQ);
    assert_eq!(exit_buf, b"\x1b[?1004l\x1b[?7h\x1b[?25h\x1b[0m");
}

#[test]
fn clipped_viewport_prevents_bottom_footer_row_overlap_and_pads_smaller_pty() {
    // Reproduce T-548: PTY is 100x40 (Lens) with distinct content on rows 39 (index 38) and 40 (index 39).
    let mut pty_parser = vt100::Parser::new(40, 100, 0);
    for row in 0..38 {
        pty_parser.process(format!("\x1b[{};1Hline-{row:02}", row + 1).as_bytes());
    }
    pty_parser.process(b"\x1b[39;1H~/project/file.rs (main)");
    pty_parser.process(b"\x1b[40;1Haccept edits on | shift+tab to cycle");
    // Place cursor on row 40 (out of bounds for 39-row local pane).
    pty_parser.process(b"\x1b[40;10H");

    // Local tmux pane is 100x39. Pre-populate stale content on row 39 to ensure it is wiped cleanly.
    let mut local_term = vt100::Parser::new(39, 100, 0);
    local_term.process(b"\x1b[39;1HSTALE_GARBAGE_SHOULD_NOT_SURVIVE");

    let rendered = render_clipped_viewport(pty_parser.screen(), 100, 39);
    local_term.process(&rendered);

    let local_screen = local_term.screen();
    let rows: Vec<String> = local_screen.rows(0, 100).collect();
    assert_eq!(rows.len(), 39);
    assert_eq!(rows[0].trim_end(), "line-00");
    assert_eq!(rows[37].trim_end(), "line-37");
    assert_eq!(rows[38].trim_end(), "~/project/file.rs (main)");
    assert!(
        !rows[38].contains("accept edits") && !rows[38].contains("STALE_GARBAGE"),
        "row 39 must never overlap with row 40 or retain stale bytes: {:?}",
        rows[38]
    );
    assert!(
        local_screen.hide_cursor(),
        "out-of-bounds PTY cursor row (39 >= 39) must remain hidden in passive viewport"
    );

    // Also test smaller PTY (80x24) inside a larger local viewer (100x39):
    // rows 24..39 and cols 80..100 must be cleared/padded cleanly.
    let mut small_pty = vt100::Parser::new(24, 80, 0);
    small_pty.process(b"\x1b[1;1HSMALL_TOP\x1b[24;1HSMALL_BOTTOM\x1b[12;5H");

    let mut big_local = vt100::Parser::new(39, 100, 0);
    for r in 1..=39 {
        big_local.process(format!("\x1b[{r};82HSTALE_RIGHT_{r:02}").as_bytes());
    }
    big_local.process(b"\x1b[30;1HSTALE_LOWER_ROW");

    let padded = render_clipped_viewport(small_pty.screen(), 100, 39);
    big_local.process(&padded);
    let big_rows: Vec<String> = big_local.screen().rows(0, 100).collect();
    assert_eq!(big_rows[0].trim_end(), "SMALL_TOP");
    assert_eq!(big_rows[23].trim_end(), "SMALL_BOTTOM");
    for (idx, row) in big_rows.iter().enumerate().skip(24) {
        assert!(
            row.trim().is_empty(),
            "row {idx} beyond pty_rows must be cleared cleanly, got {row:?}"
        );
    }
    assert!(!big_local.screen().hide_cursor());
    assert_eq!(big_local.screen().cursor_position(), (11, 4));
}

#[test]
fn clipped_viewport_clips_wide_chars_at_right_edge_and_preserves_rightmost_col() {
    // 20x4 PTY:
    // Row 1: "abcdefgh" (cols 0..8) + wide '你' (cols 8..10) -> rendered at local_cols = 9,
    //        col 8 is local_cols - 1, so '你' MUST be clipped to a space and NEVER wrap to row 2.
    // Row 2: "1234567" (cols 0..7) + wide '好' (cols 7..9) -> fits cleanly in cols 7..9!
    // Row 3: "ABCDEFGHI" (9 single-cell chars filling cols 0..9) -> col 8 ('I') must NOT be erased by EL!
    let mut pty = vt100::Parser::new(4, 20, 0);
    pty.process("\x1b[1;1Habcdefgh你Z".as_bytes());
    pty.process("\x1b[2;1H1234567好W".as_bytes());
    pty.process(b"\x1b[3;1HABCDEFGHIJ");
    pty.process(b"\x1b[4;1Hrow4");

    let rendered = render_clipped_viewport(pty.screen(), 9, 4);
    let mut local = vt100::Parser::new(4, 9, 0);
    local.process(&rendered);
    let rows: Vec<String> = local.screen().rows(0, 9).collect();

    assert_eq!(rows[0], "abcdefgh ");
    assert_eq!(rows[1], "1234567好");
    assert_eq!(rows[2], "ABCDEFGHI");
    assert_eq!(rows[3].trim_end(), "row4");
}

#[test]
fn clipped_viewport_round_trips_colors_and_text_attributes() {
    let mut pty = vt100::Parser::new(3, 20, 0);
    pty.process(
        b"\x1b[1;1H\x1b[1;3;4;7;31;48;5;208mSTYLED\x1b[0m \x1b[38;2;12;34;56;48;2;90;80;70mRGB",
    );

    let rendered = render_clipped_viewport(pty.screen(), 20, 3);
    let mut local = vt100::Parser::new(3, 20, 0);
    local.process(&rendered);

    let s = local.screen();
    let styled_cell = s.cell(0, 0).unwrap();
    assert_eq!(styled_cell.contents(), "S");
    assert!(styled_cell.bold());
    assert!(styled_cell.italic());
    assert!(styled_cell.underline());
    assert!(styled_cell.inverse());
    assert_eq!(styled_cell.fgcolor(), vt100::Color::Idx(1));
    assert_eq!(styled_cell.bgcolor(), vt100::Color::Idx(208));

    let space_cell = s.cell(0, 6).unwrap();
    assert!(!space_cell.bold());
    assert_eq!(space_cell.fgcolor(), vt100::Color::Default);
    assert_eq!(space_cell.bgcolor(), vt100::Color::Default);

    let rgb_cell = s.cell(0, 7).unwrap();
    assert_eq!(rgb_cell.contents(), "R");
    assert_eq!(rgb_cell.fgcolor(), vt100::Color::Rgb(12, 34, 56));
    assert_eq!(rgb_cell.bgcolor(), vt100::Color::Rgb(90, 80, 70));
}

#[test]
fn viewport_state_transitions_between_active_passthrough_and_passive_clipped_modes() {
    // Connect at 100x39 while daemon snapshot arrives at 100x40 before our initial 100x39 echo.
    let mut state = TerminalViewportState::new(100, 39);
    assert!(state.is_active());

    // Initial snapshot size (100x40) arrives first -> temporarily passive clipped until our echo lands.
    assert!(state.on_daemon_resize(100, 40).is_some());
    assert!(!state.is_active());
    assert!(state.is_passive_render());

    // Daemon echoes our initial Resize(100, 39) -> re-establishes active passthrough with clean repaint!
    let repaint = state.on_daemon_resize(100, 39).unwrap();
    assert!(repaint.starts_with(b"\x1b[?2026h\x1b[0m\x1b[H\x1b[2J"));
    assert!(state.is_active());
    assert!(!state.is_passive_render());

    // Raw output passes through untouched while active & size matches.
    let raw = b"hello active passthrough\r\n";
    let out = state.on_daemon_output(raw);
    assert!(matches!(out, Cow::Borrowed(slice) if slice == raw));

    // Another viewer (Lens) resizes PTY to 100x40 -> this client becomes passive.
    let passive_frame = state.on_daemon_resize(100, 40).unwrap();
    assert!(!passive_frame.is_empty());
    assert!(!state.is_active());
    assert!(state.is_passive_render());

    // Subsequent daemon output renders clipped 100x39 viewport (never raw 100x40 bytes!).
    let burst = b"\x1b[39;1H~/repo/path\x1b[40;1Haccept edits on";
    let passive_out = state.on_daemon_output(burst);
    assert!(matches!(passive_out, Cow::Owned(_)));
    let mut local_term = vt100::Parser::new(39, 100, 0);
    local_term.process(&passive_out);
    assert_eq!(
        local_term.screen().rows(0, 100).nth(38).unwrap().trim_end(),
        "~/repo/path"
    );

    // Local SIGWINCH while passive does NOT send Resize to daemon; re-clips to new local size.
    let action = state.on_local_resize(90, 30);
    match action {
        LocalResizeAction::RenderPassive(bytes) => {
            let mut resized_local = vt100::Parser::new(30, 90, 0);
            resized_local.process(&bytes);
            assert_eq!(resized_local.screen().size(), (30, 90));
        }
        other => panic!("passive SIGWINCH must never send Resize, got {other:?}"),
    }
    assert!(!state.is_active());
    assert_eq!(state.local_size(), (90, 30));

    // Focus-in while passive reclaims ownership at current local_size (90, 30).
    assert_eq!(state.on_focus_in(), Some((90, 30)));
    assert!(state.is_active());
    // Receiving the matching Resize echo repaints cleanly and resumes raw passthrough.
    let reclaim_repaint = state.on_daemon_resize(90, 30).unwrap();
    assert!(reclaim_repaint.starts_with(b"\x1b[?2026h\x1b[0m\x1b[H\x1b[2J"));
    assert!(!state.is_passive_render());
    assert!(matches!(
        state.on_daemon_output(b"after reclaim"),
        Cow::Borrowed(b"after reclaim")
    ));

    // Typing while passive/mismatched also emits Resize(local_size) BEFORE forwarding input.
    assert!(state.on_daemon_resize(120, 40).is_some());
    assert!(!state.is_active());
    assert_eq!(state.on_user_input(), Some((90, 30)));
    assert_eq!(state.on_user_input(), None); // resize to (90, 30) already in-flight; no duplicate
    assert!(state.on_daemon_resize(90, 30).is_some());
    assert_eq!(state.on_user_input(), None);
}

#[test]
fn viewport_state_rapid_in_flight_resizes_never_self_demote() {
    let mut state = TerminalViewportState::new(100, 39);
    // Drain initial connect resize.
    assert!(state.on_daemon_resize(100, 39).is_none());
    assert!(state.is_active());

    // Rapid local resizes: 101x39, 102x39, 103x39.
    assert_eq!(
        state.on_local_resize(101, 39),
        LocalResizeAction::SendResize {
            cols: 101,
            rows: 39
        }
    );
    assert_eq!(
        state.on_local_resize(102, 39),
        LocalResizeAction::SendResize {
            cols: 102,
            rows: 39
        }
    );
    assert_eq!(
        state.on_local_resize(103, 39),
        LocalResizeAction::SendResize {
            cols: 103,
            rows: 39
        }
    );

    // Intermediate echoes match in-flight FIFO without self-demoting `active`.
    assert!(state.on_daemon_resize(101, 39).is_some());
    assert!(state.is_active());
    assert!(state.on_daemon_resize(102, 39).is_some());
    assert!(state.is_active());

    // Final echo matching `local_size` clears `in_passive_render` and returns full repaint.
    let final_repaint = state.on_daemon_resize(103, 39).unwrap();
    assert!(final_repaint.starts_with(b"\x1b[?2026h\x1b[0m\x1b[H\x1b[2J"));
    assert!(state.is_active());
    assert!(!state.is_passive_render());
    assert!(matches!(
        state.on_daemon_output(b"live"),
        Cow::Borrowed(b"live")
    ));
}

#[test]
fn review_same_size_focus_out_and_foreign_broadcast_prevent_passive_sigwinch_steal() {
    // Two raw clients A and B both start at 100x40.
    let mut client_a = TerminalViewportState::new(100, 40);
    assert!(client_a.on_daemon_resize(100, 40).is_none()); // A's initial echo
    assert!(client_a.is_active());

    let mut client_b = TerminalViewportState::new(100, 40);
    // B's connect resize broadcasts (100, 40) to BOTH clients.
    assert!(client_b.on_daemon_resize(100, 40).is_none()); // matches B's in-flight
    assert!(client_b.is_active());
    // A has no in-flight resize: equal-size foreign broadcast MUST revoke A's ownership!
    assert!(client_a.on_daemon_resize(100, 40).is_none());
    assert!(!client_a.is_active());

    // A's passive local SIGWINCH must render passively and NEVER emit Resize to steal from B.
    match client_a.on_local_resize(90, 35) {
        LocalResizeAction::RenderPassive(frame) => {
            assert!(!frame.is_empty());
        }
        other => panic!("passive A must not send Resize after B claimed same size, got {other:?}"),
    }
    assert!(!client_a.is_active());

    // Even when A loses focus explicitly (\x1b[O) BEFORE an old in-flight echo returns,
    // the delayed echo cannot re-arm A's ownership.
    let mut a2 = TerminalViewportState::new(100, 40);
    assert!(a2.on_daemon_resize(100, 40).is_none());
    assert_eq!(
        a2.on_local_resize(102, 40),
        LocalResizeAction::SendResize {
            cols: 102,
            rows: 40
        }
    );
    a2.on_focus_out();
    assert!(!a2.is_active());
    // Delayed echo of (102, 40) arrives after focus-out -> must NOT re-arm active!
    assert!(a2.on_daemon_resize(102, 40).is_none());
    assert!(!a2.is_active());
    assert!(matches!(
        a2.on_local_resize(95, 38),
        LocalResizeAction::RenderPassive(_)
    ));

    // Meanwhile, if B was later demoted at the same size (100x40), typing in B reclaims cleanly.
    assert!(client_b.on_daemon_resize(100, 40).is_none()); // foreign same-size broadcast
    assert!(!client_b.is_active());
    assert_eq!(client_b.on_user_input(), Some((100, 40)));
    assert!(client_b.is_active());
    // Same chunk with focus-in + keystroke does not emit duplicate Resize while in-flight.
    assert_eq!(client_b.on_user_input(), None);
}

#[test]
fn attach_banner_has_no_hijacked_detach_key() {
    let banner = crate::cli::commands::attach::attach_banner("mux");
    assert!(!banner.contains("Ctrl-b d"), "{banner}");
    assert!(!banner.contains("Ctrl-]"), "{banner}");
    assert!(banner.contains("agent keeps running"), "{banner}");
}

#[tokio::test]
async fn review_equal_size_passive_query_replies_forward_unchanged_without_reclaim() {
    use crate::daemon::terminal_socket::{read_terminal_frame, TerminalFrame};

    // Equal-size client A (100x40) becomes active, then is demoted by B's unmatched Resize(100,40).
    let mut viewport = TerminalViewportState::new(100, 40);
    assert!(viewport.on_daemon_resize(100, 40).is_none());
    assert!(viewport.is_active());
    assert!(viewport.on_daemon_resize(100, 40).is_none()); // B claimed same size
    assert!(!viewport.is_active());

    // Equal-size passive client still passes raw output queries through to local emulator.
    assert!(matches!(
        viewport.on_daemon_output(b"\x1b[5n\x1b[6n\x1b[c"),
        Cow::Borrowed(b"\x1b[5n\x1b[6n\x1b[c")
    ));

    let (mut client_write, mut daemon_read) = tokio::io::duplex(4096);
    let mut focus_filter = FocusSequenceFilter::new();
    let mut classifier = InputActivityClassifier::new();

    // Feed single DSR, coalesced CPR+DA, chunk-split CPR+DECRPM, and split OSC color reply.
    let reply_chunks: &[&[u8]] = &[
        b"\x1b[0n",
        b"\x1b[1;1R\x1b[?1;2c",
        b"\x1b[1;",
        b"1R\x1b[?2026;2$y",
        b"\x1b]10;rgb:ffff/ffff/ffff\x1b",
        b"\\",
    ];
    let mut expected_payloads: Vec<Vec<u8>> = Vec::new();
    for chunk in reply_chunks {
        let filtered = focus_filter.feed(chunk);
        assert!(!filtered.focus_in && !filtered.focus_out);
        if !filtered.forward_bytes.is_empty() {
            let has_human = classifier.classify_chunk(&filtered.forward_bytes);
            assert!(
                !has_human,
                "automatic reply chunk {:?} must not classify as human input",
                String::from_utf8_lossy(&filtered.forward_bytes)
            );
            expected_payloads.push(filtered.forward_bytes.clone());
            send_terminal_input(
                &mut client_write,
                &mut viewport,
                filtered.forward_bytes,
                has_human,
            )
            .await
            .unwrap();
        }
    }

    // Verify EVERY chunk arrived as exact Input bytes with ZERO Resize frames, and A stays passive.
    for expected in expected_payloads {
        let frame = read_terminal_frame(&mut daemon_read).await.unwrap();
        assert_eq!(frame, TerminalFrame::Input(expected));
    }
    assert!(!viewport.is_active());
    assert!(matches!(
        viewport.on_local_resize(90, 35),
        LocalResizeAction::RenderPassive(_)
    ));

    // Paired positive: genuine human keystroke (and arrow key) reclaims with Resize BEFORE Input.
    let key = focus_filter.feed(b"\x1b[A");
    let has_human = classifier.classify_chunk(&key.forward_bytes);
    assert!(has_human);
    send_terminal_input(
        &mut client_write,
        &mut viewport,
        key.forward_bytes,
        has_human,
    )
    .await
    .unwrap();
    assert_eq!(
        read_terminal_frame(&mut daemon_read).await.unwrap(),
        TerminalFrame::Resize { cols: 90, rows: 35 }
    );
    assert_eq!(
        read_terminal_frame(&mut daemon_read).await.unwrap(),
        TerminalFrame::Input(b"\x1b[A".to_vec())
    );
    assert!(viewport.is_active());

    // Mixed reply + keystroke also reclaims cleanly while forwarding exact bytes.
    viewport.on_focus_out();
    assert!(!viewport.is_active());
    let mixed = focus_filter.feed(b"\x1b[0nx");
    let has_human = classifier.classify_chunk(&mixed.forward_bytes);
    assert!(has_human);
    send_terminal_input(
        &mut client_write,
        &mut viewport,
        mixed.forward_bytes,
        has_human,
    )
    .await
    .unwrap();
    assert_eq!(
        read_terminal_frame(&mut daemon_read).await.unwrap(),
        TerminalFrame::Resize { cols: 90, rows: 35 }
    );
    assert_eq!(
        read_terminal_frame(&mut daemon_read).await.unwrap(),
        TerminalFrame::Input(b"\x1b[0nx".to_vec())
    );
    assert!(viewport.is_active());
}
