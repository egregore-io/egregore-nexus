use nexus_mux::MuxScreen;

#[test]
fn dim_cells_separated_from_full_text_without_dual_parser() {
    let mut screen = MuxScreen::new(80, 10, 500);
    // Dim horizontal border + bold prompt prefix + dim placeholder text.
    screen.feed("\x1b[2m────────────────────\x1b[0m\r\n\x1b[1m> \x1b[0;2mType a message...\x1b[0m\r\nnormal line".as_bytes());

    let full = screen.full_text();
    let non_dim = screen.non_dim_text();

    assert!(full.contains("────────────────────"), "full={full:?}");
    assert!(non_dim.contains("────────────────────"), "dimmed horizontal rule must remain in non_dim: {non_dim:?}");
    assert!(full.contains("> Type a message..."), "full={full:?}");
    assert!(full.contains("normal line"), "full={full:?}");
    assert!(
        !non_dim.contains("Type a message..."),
        "dim placeholder must be absent from non_dim: {non_dim:?}"
    );
    assert!(non_dim.contains(">"), "prompt glyph stays: {non_dim:?}");
    assert!(non_dim.contains("normal line"), "non_dim={non_dim:?}");
}

#[test]
fn soft_wrap_reflow_on_resize_preserves_logical_line() {
    let mut screen = MuxScreen::new(20, 8, 500);
    screen.feed(b"0123456789abcdefghijKLMNOPQRST");

    // At width 20, the 30-char line soft-wraps across rows 0 and 1.
    let (rows_narrow, wrapped_narrow) = screen.physical_rows();
    assert_eq!(rows_narrow[0], "0123456789abcdefghij");
    assert!(wrapped_narrow[0], "row 0 should be marked soft-wrapped");
    assert_eq!(rows_narrow[1], "KLMNOPQRST");
    assert_eq!(screen.full_text(), "0123456789abcdefghijKLMNOPQRST");

    // Widen to 40 columns: alacritty_terminal reflows the wrapped line back onto 1 row.
    screen.resize(40, 8);
    let (rows_wide, wrapped_wide) = screen.physical_rows();
    assert_eq!(rows_wide[0], "0123456789abcdefghijKLMNOPQRST");
    assert!(!wrapped_wide[0], "row 0 should no longer be wrapped");
    assert_eq!(screen.full_text(), "0123456789abcdefghijKLMNOPQRST");
}

#[test]
fn native_terminal_query_replies_captured_on_feed() {
    let mut screen = MuxScreen::new(80, 24, 500);
    // Move cursor to row 5, col 10 (1-indexed), then issue DSR (CSI 6 n) and DA1 (CSI c).
    let replies = screen.feed(b"\x1b[5;10H\x1b[6n\x1b[c");

    let combined: Vec<u8> = replies.into_iter().flatten().collect();
    let text = String::from_utf8_lossy(&combined);
    assert!(
        text.contains("\x1b[5;10R"),
        "expected DSR cursor report \\x1b[5;10R, got {text:?}"
    );
    assert!(
        text.contains("\x1b[?"),
        "expected DA1 device attributes reply, got {text:?}"
    );
}

#[test]
fn bounded_scrollback_and_snapshot_roundtrip_fidelity() {
    let mut src = MuxScreen::new(40, 6, 50);
    for i in 1..=20 {
        let line = format!("\x1b[38;2;120;200;80mLINE-{i:02}\x1b[0m\r\n");
        src.feed(line.as_bytes());
    }
    src.feed(b"\x1b[1m> ready\x1b[0m\x1b[?2004h");
    assert!(
        src.history_size() >= 14,
        "expected scrollback history, got {}",
        src.history_size()
    );

    let snapshot = src.serialize_snapshot(50);

    // Replay snapshot into a brand-new MuxScreen of the same size and compare visible grid +
    // scrollback + cursor + modes.
    let mut dst = MuxScreen::new(40, 6, 50);
    dst.feed(&snapshot);

    assert_eq!(dst.full_text(), src.full_text());
    assert_eq!(dst.cursor_position(), src.cursor_position());
    assert_eq!(dst.cursor_visible(), src.cursor_visible());
    assert_eq!(dst.is_alt_screen(), src.is_alt_screen());
    assert!(
        dst.history_size() >= 14,
        "replayed snapshot must preserve scrollback history: {}",
        dst.history_size()
    );
}

#[test]
fn alt_screen_snapshot_roundtrip() {
    let mut src = MuxScreen::new(40, 5, 100);
    src.feed(b"primary line\r\n");
    src.feed(b"\x1b[?1049h\x1b[2;3HALT_CONTENT\x1b[?25l");
    assert!(src.is_alt_screen());
    assert!(!src.cursor_visible());

    let snapshot = src.serialize_snapshot(100);
    let mut dst = MuxScreen::new(40, 5, 100);
    dst.feed(&snapshot);

    assert!(dst.is_alt_screen());
    assert!(!dst.cursor_visible());
    assert_eq!(dst.full_text(), src.full_text());
    assert_eq!(dst.cursor_position(), src.cursor_position());
}

#[test]
fn snapshot_preserves_soft_wrap_and_reflows_after_replay() {
    let mut src = MuxScreen::new(20, 6, 100);
    src.feed(b"0123456789abcdefghijKLMNOPQRST\r\nsecond line");

    let snap = src.serialize_snapshot(100);
    let mut dst = MuxScreen::new(20, 6, 100);
    dst.feed(&snap);

    let (rows_narrow, wrapped_narrow) = dst.physical_rows();
    assert_eq!(rows_narrow[0], "0123456789abcdefghij");
    assert!(
        wrapped_narrow[0],
        "replayed snapshot must preserve soft-wrap WRAPLINE flag"
    );
    assert_eq!(rows_narrow[1], "KLMNOPQRST");
    assert_eq!(dst.full_text(), src.full_text());

    // Widening the replayed terminal must reflow the soft-wrapped line cleanly onto one row.
    dst.resize(40, 6);
    let (rows_wide, wrapped_wide) = dst.physical_rows();
    assert_eq!(rows_wide[0], "0123456789abcdefghijKLMNOPQRST");
    assert!(!wrapped_wide[0]);
}

#[test]
fn snapshot_preserves_pending_right_margin_wrap_for_ascii() {
    let mut src = MuxScreen::new(20, 6, 100);
    src.feed(b"0123456789abcdefghij");

    let snap = src.serialize_snapshot(100);
    let mut dst = MuxScreen::new(20, 6, 100);
    dst.feed(&snap);

    src.feed(b"X");
    dst.feed(b"X");

    assert!(src.row_wrapped(0));
    assert!(dst.row_wrapped(0));
    assert_eq!(dst.full_text(), src.full_text());
    assert_eq!(dst.physical_rows(), src.physical_rows());
    assert_eq!(src.cursor_position(), (1, 1));
    assert_eq!(dst.cursor_position(), (1, 1));
}

#[test]
fn snapshot_hard_break_after_right_margin_does_not_soft_wrap() {
    let mut src = MuxScreen::new(20, 6, 100);
    src.feed(b"0123456789abcdefghij\r\n");

    let snap = src.serialize_snapshot(100);
    let mut dst = MuxScreen::new(20, 6, 100);
    dst.feed(&snap);

    src.feed(b"X");
    dst.feed(b"X");

    assert!(!src.row_wrapped(0));
    assert!(!dst.row_wrapped(0));
    assert_eq!(dst.full_text(), src.full_text());
    assert_eq!(dst.physical_rows(), src.physical_rows());
    assert_eq!(src.cursor_position(), (1, 1));
    assert_eq!(dst.cursor_position(), (1, 1));
}

#[test]
fn snapshot_preserves_pending_right_margin_wrap_for_wide_char() {
    let mut src = MuxScreen::new(20, 6, 100);
    src.feed("0123456789abcdefgh中".as_bytes());

    let snap = src.serialize_snapshot(100);
    let mut dst = MuxScreen::new(20, 6, 100);
    dst.feed(&snap);

    src.feed(b"X");
    dst.feed(b"X");

    assert!(src.row_wrapped(0));
    assert!(dst.row_wrapped(0));
    assert_eq!(dst.full_text(), src.full_text());
    assert_eq!(dst.physical_rows(), src.physical_rows());
    assert_eq!(src.cursor_position(), (1, 1));
    assert_eq!(dst.cursor_position(), (1, 1));
}
