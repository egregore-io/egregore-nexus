//! Terminal-text extractor: turns raw PTY bytes (ANSI escapes, alternate-screen, cursor moves,
//! redraws) into the visible reply TEXT that a human would read.
//!
//! Powered by `nexus_mux::MuxScreen` (`alacritty_terminal`).

use nexus_mux::MuxScreen;

/// Incrementally consumes raw PTY bytes and yields newly-committed visible text lines.
pub struct ScreenText {
    screen: MuxScreen,
    emitted_rows: u16,
    was_alternate_screen: bool,
}

impl ScreenText {
    /// Create a new extractor for a terminal of the given dimensions.
    ///
    /// `rows` / `cols` should match the PTY's window size; 40 × 120 is the default for
    /// unattended agents.
    pub fn new(rows: u16, cols: u16) -> Self {
        Self {
            screen: MuxScreen::new(cols, rows, 0),
            emitted_rows: 0,
            was_alternate_screen: false,
        }
    }

    /// Feed a chunk of raw PTY bytes; return any text lines that have **committed** (the cursor
    /// has moved past them) since the last call.
    pub fn feed(&mut self, bytes: &[u8]) -> Vec<String> {
        if bytes.is_empty() {
            return Vec::new();
        }

        let _ = self.screen.feed(bytes);

        let now_alternate = self.screen.is_alt_screen();
        if self.was_alternate_screen && !now_alternate {
            self.emitted_rows = 0;
        }
        self.was_alternate_screen = now_alternate;

        let (cursor_row, _cursor_col) = self.screen.cursor_position();
        let (_total_cols, total_rows) = self.screen.size();

        let commit_up_to = cursor_row.min(total_rows);
        if commit_up_to <= self.emitted_rows {
            return Vec::new();
        }

        let mut result = Vec::new();
        for row_idx in self.emitted_rows..commit_up_to {
            let trimmed = self.screen.row_text(row_idx);
            if !trimmed.is_empty() {
                result.push(trimmed);
            }
        }

        self.emitted_rows = commit_up_to;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::ScreenText;

    /// Helper: create a ScreenText with the default unattached size.
    fn st() -> ScreenText {
        ScreenText::new(
            crate::DEFAULT_UNATTACHED_PTY_ROWS,
            crate::DEFAULT_UNATTACHED_PTY_COLS,
        )
    }

    #[test]
    fn simple_stream_extracts_lines() {
        let mut s = st();
        let lines = s.feed(b"hello\r\nPONG\r\n");
        assert!(
            lines.iter().any(|l| l.contains("hello")),
            "expected 'hello' in committed lines, got: {lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("PONG")),
            "expected 'PONG' in committed lines, got: {lines:?}"
        );
    }

    #[test]
    fn ansi_noisy_stream_strips_escapes() {
        let mut s = st();
        let input = b"\x1b[2J\x1b[H\x1b[32mthinking...\x1b[0m\r\nPONG\r\n";
        let lines = s.feed(input);
        assert!(
            lines.iter().any(|l| l.contains("PONG")),
            "expected 'PONG' in output, got: {lines:?}"
        );
        assert!(
            !lines.iter().any(|l| l.contains('\x1b')),
            "output must not contain raw ESC bytes, got: {lines:?}"
        );
    }

    #[test]
    fn chunk_boundary_stability() {
        let mut s = st();
        let first = s.feed(b"PO");
        assert!(
            first.is_empty(),
            "partial line 'PO' should not be emitted yet, got: {first:?}"
        );
        let second = s.feed(b"NG\r\n");
        assert_eq!(
            second,
            vec!["PONG".to_string()],
            "full line should be committed after newline, got: {second:?}"
        );
    }

    #[test]
    fn no_re_emit_after_committed() {
        let mut s = st();
        let first = s.feed(b"hello\r\n");
        assert!(
            first.iter().any(|l| l.contains("hello")),
            "expected 'hello' on first feed, got: {first:?}"
        );
        let second = s.feed(b"");
        assert!(
            second.is_empty(),
            "empty feed must not re-emit already-committed lines, got: {second:?}"
        );
        let third = s.feed(b"world\r\n");
        assert!(
            !third.iter().any(|l| l.contains("hello")),
            "'hello' must not be re-emitted on third feed, got: {third:?}"
        );
        assert!(
            third.iter().any(|l| l.contains("world")),
            "expected 'world' on third feed, got: {third:?}"
        );
    }

    #[test]
    fn in_place_redraw_suppressed() {
        let mut s = st();
        let partial = s.feed(b"thinking...\r");
        assert!(
            partial.is_empty(),
            "in-progress redraw line must not be committed, got: {partial:?}"
        );
        let final_lines = s.feed(b"PONG\r\n");
        assert!(
            final_lines.iter().any(|l| l.contains("PONG")),
            "expected 'PONG' after overwrite, got: {final_lines:?}"
        );
        assert!(
            !final_lines.iter().any(|l| l.contains("thinking")),
            "'thinking...' must not appear in committed output, got: {final_lines:?}"
        );
    }
}
