//! Viewport ownership, focus-sequence filtering, and clipped passive rendering for
//! `nexus terminal-client` (T-548).
//!
//! Multiple viewers (e.g. Lens at `100x40` and a `tmux` pane at `100x39`) can attach to the
//! same daemon-owned PTY concurrently. The latest-active viewer owns the PTY winsize and enjoys
//! zero-overhead raw byte passthrough; any other attached viewer automatically falls back to
//! passive clipped rendering from an in-client `vt100::Parser` shadow screen so mismatched rows
//! never wrap, scroll, or overlap.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::io::Write as _;

const MAX_IN_FLIGHT_RESIZES: usize = 16;
const MAX_RESPONSE_SEQUENCE_LEN: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum ActivityParseState {
    #[default]
    Ground,
    Esc,
    Csi,
    Osc,
    OscEsc,
    Dcs,
    DcsEsc,
}

/// Streaming VT input classifier separating automatic terminal query responses (DSR/CPR/DA/
/// DECRPM/XTWINOPS/Kitty/OSC/DCS — single, coalesced, or split across stdin reads) from genuine
/// human keyboard activity without ever dropping or rewriting transported bytes.
#[derive(Debug, Clone, Default)]
pub struct InputActivityClassifier {
    state: ActivityParseState,
    buf: Vec<u8>,
}

impl InputActivityClassifier {
    pub fn new() -> Self {
        Self::default()
    }

    /// Observe raw bytes that are about to be forwarded as `TerminalFrame::Input`.
    /// Returns `true` iff the chunk contains any genuine human keyboard activity (as opposed to
    /// pure automatic terminal query replies).
    pub fn classify_chunk(&mut self, bytes: &[u8]) -> bool {
        let mut has_human = false;

        for &b in bytes {
            match self.state {
                ActivityParseState::Ground => {
                    if b == 0x1b {
                        self.state = ActivityParseState::Esc;
                        self.buf.clear();
                        self.buf.push(b);
                    } else {
                        has_human = true;
                    }
                }
                ActivityParseState::Esc => match b {
                    b'[' => {
                        self.state = ActivityParseState::Csi;
                        self.buf.push(b);
                    }
                    b']' => {
                        self.state = ActivityParseState::Osc;
                        self.buf.push(b);
                    }
                    b'P' => {
                        self.state = ActivityParseState::Dcs;
                        self.buf.push(b);
                    }
                    0x1b => {
                        has_human = true;
                        self.buf.clear();
                        self.buf.push(b);
                    }
                    _ => {
                        // Alt+key, SS3 arrow (\x1bOA), etc.
                        has_human = true;
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    }
                },
                ActivityParseState::Csi => {
                    self.buf.push(b);
                    if (0x40..=0x7e).contains(&b) {
                        if !is_automatic_csi_response(&self.buf) {
                            has_human = true;
                        }
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    } else if self.buf.len() > MAX_RESPONSE_SEQUENCE_LEN
                        || !(0x20..=0x3f).contains(&b)
                    {
                        has_human = true;
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    }
                }
                ActivityParseState::Osc => {
                    self.buf.push(b);
                    if b == 0x07 {
                        if !is_automatic_osc_response(&self.buf) {
                            has_human = true;
                        }
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    } else if b == 0x1b {
                        self.state = ActivityParseState::OscEsc;
                    } else if self.buf.len() > MAX_RESPONSE_SEQUENCE_LEN {
                        has_human = true;
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    }
                }
                ActivityParseState::OscEsc => {
                    self.buf.push(b);
                    if b == b'\\' {
                        if !is_automatic_osc_response(&self.buf) {
                            has_human = true;
                        }
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    } else {
                        has_human = true;
                        if b == 0x1b {
                            self.state = ActivityParseState::Esc;
                            self.buf.clear();
                            self.buf.push(b);
                        } else {
                            self.state = ActivityParseState::Ground;
                            self.buf.clear();
                        }
                    }
                }
                ActivityParseState::Dcs => {
                    self.buf.push(b);
                    if b == 0x1b {
                        self.state = ActivityParseState::DcsEsc;
                    } else if self.buf.len() > MAX_RESPONSE_SEQUENCE_LEN {
                        has_human = true;
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    }
                }
                ActivityParseState::DcsEsc => {
                    self.buf.push(b);
                    if b == b'\\' {
                        if !is_automatic_dcs_response(&self.buf) {
                            has_human = true;
                        }
                        self.state = ActivityParseState::Ground;
                        self.buf.clear();
                    } else {
                        has_human = true;
                        if b == 0x1b {
                            self.state = ActivityParseState::Esc;
                            self.buf.clear();
                            self.buf.push(b);
                        } else {
                            self.state = ActivityParseState::Ground;
                            self.buf.clear();
                        }
                    }
                }
            }
        }

        has_human
    }

    pub fn reset(&mut self) {
        self.state = ActivityParseState::Ground;
        self.buf.clear();
    }
}

fn is_digits_and_semicolons(bytes: &[u8], require_non_empty: bool) -> bool {
    if require_non_empty && bytes.is_empty() {
        return false;
    }
    if bytes.is_empty() {
        return true;
    }
    let mut saw_digit = false;
    let mut prev_sep = true;
    for &b in bytes {
        if b.is_ascii_digit() {
            saw_digit = true;
            prev_sep = false;
        } else if b == b';' {
            if prev_sep {
                return false;
            }
            prev_sep = true;
        } else {
            return false;
        }
    }
    saw_digit && !prev_sep
}

fn is_automatic_csi_response(seq: &[u8]) -> bool {
    let Some(body) = seq.strip_prefix(b"\x1b[") else {
        return false;
    };
    let Some((&final_byte, params)) = body.split_last() else {
        return false;
    };
    match final_byte {
        // DSR (\x1b[0n, \x1b[?6n) & CPR (\x1b[1;1R, \x1b[?1;1R)
        b'n' | b'R' => {
            let digits = params.strip_prefix(b"?").unwrap_or(params);
            is_digits_and_semicolons(digits, true)
        }
        // DA1/DA2/DA3 (\x1b[?1;2c, \x1b[>0;10;1c, \x1b[=0c)
        b'c' => {
            let digits = match params.first() {
                Some(b'?' | b'>' | b'=') => &params[1..],
                _ => params,
            };
            is_digits_and_semicolons(digits, false)
        }
        // DECRPM (\x1b[?2026;2$y, \x1b[20;2$y)
        b'y' => {
            let Some(before_dollar) = params.strip_suffix(b"$") else {
                return false;
            };
            let digits = before_dollar.strip_prefix(b"?").unwrap_or(before_dollar);
            digits.contains(&b';') && is_digits_and_semicolons(digits, true)
        }
        // XTWINOPS size/cell reports (\x1b[4;...t, \x1b[6;...t, \x1b[8;...t)
        b't' => {
            matches!(params.first(), Some(b'4' | b'6' | b'8'))
                && is_digits_and_semicolons(params, true)
        }
        // Kitty keyboard protocol query reply (\x1b[?0u)
        b'u' => params
            .strip_prefix(b"?")
            .is_some_and(|digits| !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)),
        _ => false,
    }
}

fn is_automatic_osc_response(seq: &[u8]) -> bool {
    let Some(body) = seq.strip_prefix(b"\x1b]") else {
        return false;
    };
    let body = body
        .strip_suffix(b"\x07")
        .or_else(|| body.strip_suffix(b"\x1b\\"));
    let Some(body) = body else {
        return false;
    };
    let Some(semi) = body.iter().position(|&b| b == b';') else {
        return false;
    };
    matches!(
        &body[..semi],
        b"4" | b"10" | b"11" | b"12" | b"104" | b"110" | b"111" | b"112"
    )
}

fn is_automatic_dcs_response(seq: &[u8]) -> bool {
    seq.starts_with(b"\x1bP") && seq.ends_with(b"\x1b\\") && seq.len() > 4
}

/// Enter raw-mode terminal sequence: enable DECSET 1004 focus reporting (`\x1b[?1004h`).
pub(crate) const RAW_MODE_ENTER_SEQ: &[u8] = b"\x1b[?1004h";

/// Exit raw-mode terminal sequence: disable focus reporting, re-enable auto-wrap, show cursor,
/// and reset SGR attributes BEFORE restoring termios/console mode so the shell is never left dirty.
pub(crate) const RAW_MODE_EXIT_SEQ: &[u8] = b"\x1b[?1004l\x1b[?7h\x1b[?25h\x1b[0m";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum FocusParseState {
    #[default]
    Ground,
    Esc,
    EscBracket,
}

/// Output produced by [`FocusSequenceFilter::feed`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FocusFilterOutput {
    pub focus_in: bool,
    pub focus_out: bool,
    /// If one or more focus sequences completed in this chunk, reflects the last one seen
    /// (`Some(true)` for focus-in, `Some(false)` for focus-out).
    pub ended_focused: Option<bool>,
    pub forward_bytes: Vec<u8>,
}

/// Stateful stdin filter that detects and strips DECSET 1004 focus-in (`\x1b[I`) and focus-out
/// (`\x1b[O`) sequences even when split across arbitrary read chunk boundaries.
#[derive(Debug, Clone, Default)]
pub struct FocusSequenceFilter {
    state: FocusParseState,
}

impl FocusSequenceFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed a chunk of raw stdin bytes and return detected focus transitions alongside the
    /// sanitized bytes that should be forwarded to the harness / checked for `DETACH_BYTE`.
    pub fn feed(&mut self, bytes: &[u8]) -> FocusFilterOutput {
        let mut out = FocusFilterOutput {
            forward_bytes: Vec::with_capacity(bytes.len()),
            ..Default::default()
        };

        for &b in bytes {
            match self.state {
                FocusParseState::Ground => {
                    if b == 0x1b {
                        self.state = FocusParseState::Esc;
                    } else {
                        out.forward_bytes.push(b);
                    }
                }
                FocusParseState::Esc => match b {
                    b'[' => {
                        self.state = FocusParseState::EscBracket;
                    }
                    0x1b => {
                        // Previous ESC was standalone; new ESC starts a fresh sequence.
                        out.forward_bytes.push(0x1b);
                    }
                    _ => {
                        out.forward_bytes.push(0x1b);
                        out.forward_bytes.push(b);
                        self.state = FocusParseState::Ground;
                    }
                },
                FocusParseState::EscBracket => match b {
                    b'I' => {
                        out.focus_in = true;
                        out.ended_focused = Some(true);
                        self.state = FocusParseState::Ground;
                    }
                    b'O' => {
                        out.focus_out = true;
                        out.ended_focused = Some(false);
                        self.state = FocusParseState::Ground;
                    }
                    0x1b => {
                        out.forward_bytes.extend_from_slice(b"\x1b[");
                        self.state = FocusParseState::Esc;
                    }
                    _ => {
                        out.forward_bytes.extend_from_slice(b"\x1b[");
                        out.forward_bytes.push(b);
                        self.state = FocusParseState::Ground;
                    }
                },
            }
        }

        out
    }

    /// Whether a trailing `\x1b` or `\x1b[` is buffered awaiting the next byte.
    pub fn has_pending(&self) -> bool {
        self.state != FocusParseState::Ground
    }

    /// Flush any buffered prefix (e.g. a bare `Escape` keypress after a short timeout).
    pub fn flush_pending(&mut self) -> Vec<u8> {
        let state = std::mem::take(&mut self.state);
        match state {
            FocusParseState::Ground => Vec::new(),
            FocusParseState::Esc => vec![0x1b],
            FocusParseState::EscBracket => b"\x1b[".to_vec(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
struct CellStyle {
    fg: vt100::Color,
    bg: vt100::Color,
    bold: bool,
    italic: bool,
    underline: bool,
    inverse: bool,
}

impl CellStyle {
    fn from_cell(cell: &vt100::Cell) -> Self {
        Self {
            fg: cell.fgcolor(),
            bg: cell.bgcolor(),
            bold: cell.bold(),
            italic: cell.italic(),
            underline: cell.underline(),
            inverse: cell.inverse(),
        }
    }

    #[allow(unused_assignments)]
    fn write_diff(self, prev: Self, out: &mut Vec<u8>) {
        if self == prev {
            return;
        }
        if self == Self::default() {
            out.extend_from_slice(b"\x1b[0m");
            return;
        }

        out.extend_from_slice(b"\x1b[");
        let mut first = true;
        macro_rules! push_param {
            ($val:expr) => {{
                if first {
                    first = false;
                } else {
                    out.push(b';');
                }
                let _ = write!(out, "{}", $val);
            }};
        }

        if self.fg != prev.fg {
            match self.fg {
                vt100::Color::Default => push_param!(39),
                vt100::Color::Idx(i) if i < 8 => push_param!(30 + i),
                vt100::Color::Idx(i) if i < 16 => push_param!(82 + i),
                vt100::Color::Idx(i) => {
                    push_param!(38);
                    push_param!(5);
                    push_param!(i);
                }
                vt100::Color::Rgb(r, g, b) => {
                    push_param!(38);
                    push_param!(2);
                    push_param!(r);
                    push_param!(g);
                    push_param!(b);
                }
            }
        }
        if self.bg != prev.bg {
            match self.bg {
                vt100::Color::Default => push_param!(49),
                vt100::Color::Idx(i) if i < 8 => push_param!(40 + i),
                vt100::Color::Idx(i) if i < 16 => push_param!(92 + i),
                vt100::Color::Idx(i) => {
                    push_param!(48);
                    push_param!(5);
                    push_param!(i);
                }
                vt100::Color::Rgb(r, g, b) => {
                    push_param!(48);
                    push_param!(2);
                    push_param!(r);
                    push_param!(g);
                    push_param!(b);
                }
            }
        }
        if self.bold != prev.bold {
            push_param!(if self.bold { 1 } else { 22 });
        }
        if self.italic != prev.italic {
            push_param!(if self.italic { 3 } else { 23 });
        }
        if self.underline != prev.underline {
            push_param!(if self.underline { 4 } else { 24 });
        }
        if self.inverse != prev.inverse {
            push_param!(if self.inverse { 7 } else { 27 });
        }

        out.push(b'm');
    }
}

/// Safely render a `vt100::Screen` (sized `pty_cols x pty_rows`) into a passive viewer's
/// `local_cols x local_rows` viewport so rows never wrap, scroll, or overlap.
pub fn render_clipped_viewport(
    screen: &vt100::Screen,
    local_cols: u16,
    local_rows: u16,
) -> Vec<u8> {
    if local_cols == 0 || local_rows == 0 {
        return Vec::new();
    }

    let (pty_rows, pty_cols) = screen.size();
    let mut out = Vec::with_capacity(usize::from(local_rows) * usize::from(local_cols) + 128);
    // Synchronized update + DECAWM off (never wrap/scroll bottom-right) + hide cursor + reset + home.
    out.extend_from_slice(b"\x1b[?2026h\x1b[?7l\x1b[?25l\x1b[0m\x1b[H");

    let mut cur_style = CellStyle::default();

    for row in 0..local_rows {
        let _ = write!(out, "\x1b[{};1H", row + 1);
        let mut rendered_cols = 0u16;

        if row < pty_rows {
            let max_cols = pty_cols.min(local_cols);
            for col in 0..max_cols {
                let Some(cell) = screen.cell(row, col) else {
                    continue;
                };
                if cell.is_wide_continuation() {
                    continue;
                }
                let next_style = CellStyle::from_cell(cell);
                // Critical wide-char clip guard: a 2-cell glyph in the last local column would
                // overflow or wrap the right edge, so replace it with a single space instead.
                if cell.is_wide() && col + 1 >= local_cols {
                    next_style.write_diff(cur_style, &mut out);
                    cur_style = next_style;
                    out.push(b' ');
                    rendered_cols = col + 1;
                    break;
                }

                next_style.write_diff(cur_style, &mut out);
                cur_style = next_style;
                if cell.has_contents() {
                    out.extend_from_slice(cell.contents().as_bytes());
                } else {
                    out.push(b' ');
                }
                rendered_cols = col + if cell.is_wide() { 2 } else { 1 };
            }
        }

        if rendered_cols < local_cols {
            if cur_style != CellStyle::default() {
                out.extend_from_slice(b"\x1b[0m");
                cur_style = CellStyle::default();
            }
            // Erase from `rendered_cols` through end-of-line (and clear blank rows when
            // `row >= pty_rows` or `pty_cols < local_cols`). Never emit `\x1b[K` when the
            // cursor is sitting on column `local_cols - 1` under `?7l`, which would erase it.
            out.extend_from_slice(b"\x1b[K");
        } else if cur_style != CellStyle::default() {
            out.extend_from_slice(b"\x1b[0m");
            cur_style = CellStyle::default();
        }
    }

    let (cr, cc) = screen.cursor_position();
    if !screen.hide_cursor() && cr < local_rows && cc < local_cols {
        let _ = write!(out, "\x1b[{};{}H\x1b[?25h", cr + 1, cc + 1);
    }
    out.extend_from_slice(b"\x1b[?7h\x1b[?2026l");
    out
}

/// Action returned by [`TerminalViewportState::on_local_resize`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalResizeAction {
    /// This viewer is active: forward `TerminalFrame::Resize { cols, rows }` to the daemon.
    SendResize { cols: u16, rows: u16 },
    /// This viewer is passive: do not steal PTY ownership; emit locally re-clipped frame bytes.
    RenderPassive(Vec<u8>),
}

/// Per-client active/passive viewport ownership state machine.
pub struct TerminalViewportState {
    local_size: (u16, u16),
    pty_size: (u16, u16),
    active: bool,
    in_passive_render: bool,
    alt_screen: bool,
    in_flight_resizes: VecDeque<(u16, u16)>,
    parser: vt100::Parser,
}

impl TerminalViewportState {
    /// Initialize for a fresh client connection, registering the initial `Resize(local_cols, local_rows)`
    /// as in-flight and starting in active mode.
    pub fn new(local_cols: u16, local_rows: u16) -> Self {
        let mut in_flight_resizes = VecDeque::with_capacity(MAX_IN_FLIGHT_RESIZES);
        in_flight_resizes.push_back((local_cols, local_rows));
        Self {
            local_size: (local_cols, local_rows),
            pty_size: (local_cols, local_rows),
            active: true,
            in_passive_render: false,
            alt_screen: false,
            in_flight_resizes,
            parser: vt100::Parser::new(local_rows, local_cols, 0),
        }
    }

    /// Initialize when local terminal dimensions could not be sampled at connect time.
    pub fn new_without_initial_resize(fallback_cols: u16, fallback_rows: u16) -> Self {
        Self {
            local_size: (fallback_cols, fallback_rows),
            pty_size: (fallback_cols, fallback_rows),
            active: true,
            in_passive_render: false,
            alt_screen: false,
            in_flight_resizes: VecDeque::new(),
            parser: vt100::Parser::new(fallback_rows, fallback_cols, 0),
        }
    }

    pub fn is_alt_screen(&self) -> bool {
        self.alt_screen
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn is_active(&self) -> bool {
        self.active
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn is_passive_render(&self) -> bool {
        self.in_passive_render
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn local_size(&self) -> (u16, u16) {
        self.local_size
    }

    fn push_in_flight(&mut self, size: (u16, u16)) {
        if self.in_flight_resizes.len() >= MAX_IN_FLIGHT_RESIZES {
            self.in_flight_resizes.pop_front();
        }
        self.in_flight_resizes.push_back(size);
    }

    /// Handle an inbound `TerminalFrame::Resize { cols, rows }` broadcast from the daemon.
    pub fn on_daemon_resize(&mut self, cols: u16, rows: u16) -> Option<Vec<u8>> {
        self.pty_size = (cols, rows);
        self.parser.set_size(rows, cols);

        if let Some(idx) = self
            .in_flight_resizes
            .iter()
            .position(|&sz| sz == (cols, rows))
        {
            self.in_flight_resizes.drain(..=idx);
            self.active = true;
            if (cols, rows) == self.local_size {
                if self.in_passive_render {
                    self.in_passive_render = false;
                    return Some(self.render_active_repaint());
                }
                return None;
            }
            // Matched an older in-flight resize while local_size already moved ahead.
            self.in_passive_render = true;
            return Some(self.render_passive_viewport());
        }

        // Any broadcast that did not match an entry in `in_flight_resizes` came from another
        // viewer (or pre-resize attach state) — NEVER infer continued ownership from dimensional
        // equality alone. Revoke ownership so a later passive SIGWINCH cannot steal the PTY.
        self.active = false;
        if (cols, rows) == self.local_size {
            return None;
        }
        self.in_passive_render = true;
        Some(self.render_passive_viewport())
    }

    /// Handle an inbound `TerminalFrame::Output(bytes)` frame from the daemon.
    /// Always feeds the shadow `vt100::Parser` so passive and active transitions stay exact.
    pub fn on_daemon_output<'a>(&mut self, bytes: &'a [u8]) -> Cow<'a, [u8]> {
        self.parser.process(bytes);
        if self.pty_size == self.local_size && !self.in_passive_render {
            self.alt_screen = self.parser.screen().alternate_screen();
            Cow::Borrowed(bytes)
        } else {
            self.in_passive_render = true;
            Cow::Owned(self.render_passive_viewport())
        }
    }

    /// Called when the local terminal receives focus-in (`\x1b[I`).
    /// Returns `Some((cols, rows))` if the client must send `TerminalFrame::Resize` to reclaim
    /// PTY ownership.
    pub fn on_focus_in(&mut self) -> Option<(u16, u16)> {
        self.request_ownership_if_needed()
    }

    /// Called when the local terminal receives focus-out (`\x1b[O`).
    /// Revokes active ownership and clears any pending self-echoes so a delayed echo or
    /// subsequent passive `SIGWINCH` cannot steal the PTY from another viewer.
    pub fn on_focus_out(&mut self) {
        self.active = false;
        self.in_flight_resizes.clear();
    }

    /// Called right before forwarding non-empty user keyboard input.
    /// Returns `Some((cols, rows))` if the client must send `TerminalFrame::Resize` BEFORE
    /// sending `TerminalFrame::Input`.
    pub fn on_user_input(&mut self) -> Option<(u16, u16)> {
        self.request_ownership_if_needed()
    }

    fn request_ownership_if_needed(&mut self) -> Option<(u16, u16)> {
        if self.active
            && (self.pty_size == self.local_size
                || self.in_flight_resizes.back() == Some(&self.local_size))
        {
            None
        } else {
            self.active = true;
            self.push_in_flight(self.local_size);
            Some(self.local_size)
        }
    }

    /// Handle a local `SIGWINCH` / console window size change.
    pub fn on_local_resize(&mut self, new_cols: u16, new_rows: u16) -> LocalResizeAction {
        self.local_size = (new_cols, new_rows);
        if self.active {
            self.push_in_flight((new_cols, new_rows));
            LocalResizeAction::SendResize {
                cols: new_cols,
                rows: new_rows,
            }
        } else {
            self.in_passive_render = true;
            LocalResizeAction::RenderPassive(self.render_passive_viewport())
        }
    }

    fn sync_alt_screen(&mut self, out: &mut Vec<u8>) {
        let target_alt = self.parser.screen().alternate_screen();
        if target_alt != self.alt_screen {
            out.extend_from_slice(if target_alt {
                b"\x1b[?1049h"
            } else {
                b"\x1b[?1049l"
            });
            self.alt_screen = target_alt;
        }
    }

    fn render_passive_viewport(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        self.sync_alt_screen(&mut out);
        out.extend_from_slice(&render_clipped_viewport(
            self.parser.screen(),
            self.local_size.0,
            self.local_size.1,
        ));
        out
    }

    fn render_active_repaint(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        self.sync_alt_screen(&mut out);
        let screen = self.parser.screen();
        out.extend_from_slice(b"\x1b[?2026h\x1b[0m\x1b[H\x1b[2J");
        out.extend_from_slice(&screen.state_formatted());
        let (cr, cc) = screen.cursor_position();
        let _ = write!(out, "\x1b[{};{}H", cr + 1, cc + 1);
        out.extend_from_slice(RAW_MODE_ENTER_SEQ);
        out.extend_from_slice(b"\x1b[?2026l");
        out
    }
}
