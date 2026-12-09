//! Antigravity's native input queue, read from its terminal screen.
//!
//! While a turn is running, agy keeps submitted input in its own queue and paints each entry as a
//! `▸ <first line>` row directly above the composer (a multi-line input is previewed as its first
//! line followed by `...`). The newest entry carries agy's own hint, `(alt+m to send immediately)`;
//! Alt+M sends that queued input at once. Rows are read only in the region directly above the live
//! composer, so a transcript quoting the same shape is never a queue entry.

use nexus_harness_core::stop_queue::{
    NativeStopQueuePolicy, StopQueueDraft, StopQueueScreen, StopQueueView,
};

/// Antigravity's offered native queue entry and post-Stop continuation rules.
pub struct StopQueuePolicy;

impl NativeStopQueuePolicy for StopQueuePolicy {
    type Row = QueueEntry;
    type CapturedRow = QueueEntry;

    fn capture(&self, screen: &StopQueueScreen<'_>) -> Option<Self::CapturedRow> {
        if !screen.output_coherent
            || !(screen.composer_has_focus)()
            || screen.blocking_dialog
            || screen.draft != StopQueueDraft::Empty
        {
            return None;
        }
        let rows = native_queue_entries(&screen.full);
        let [row] = rows.as_slice() else {
            return None;
        };
        (row.send_now && !row.preview.is_empty()).then(|| row.clone())
    }

    fn continuation(
        &self,
        screen: &StopQueueScreen<'_>,
        text: &str,
        row: &Self::Row,
    ) -> StopQueueView {
        if !screen.output_coherent {
            return StopQueueView::WaitForRedraw;
        }
        if screen.blocking_dialog {
            return StopQueueView::Refuse;
        }
        if !screen.prompt_rendered {
            return StopQueueView::WaitForRedraw;
        }
        let rows = native_queue_entries(&screen.full);
        if !rows.is_empty() && rows.as_slice() != std::slice::from_ref(row) {
            return StopQueueView::Refuse;
        }
        match &screen.draft {
            StopQueueDraft::Empty if rows.is_empty() => StopQueueView::WaitForRedraw,
            StopQueueDraft::Readable(draft)
                if draft == text
                    && rows.is_empty()
                    && (screen.composer_has_focus)()
                    && screen.owns_text =>
            {
                StopQueueView::Ready(b"\r")
            }
            StopQueueDraft::Empty if (screen.composer_has_focus)() => {
                StopQueueView::Ready(SEND_NOW_KEY)
            }
            _ => StopQueueView::Refuse,
        }
    }
}

/// Hint agy paints on the queue entry Alt+M sends now.
pub const SEND_NOW_HINT: &str = "(alt+m to send immediately)";

/// Footer agy paints beneath the queue tray while `Alt+M` is actively flushing queued items.
pub const SENDING_TO_AGENT_HINT: &str = "Sending to agent...";

/// Alt+M ("send immediately") as a terminal key: ESC followed by `m`.
pub const SEND_NOW_KEY: &[u8] = b"\x1bm";

/// Glyphs agy uses for a queue row.
const QUEUE_BULLETS: [char; 4] = ['▸', '‣', '►', '▶'];

/// One native queue entry as painted above the composer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueEntry {
    /// The visible preview text, without the bullet, the send-now hint or a trailing `...`.
    pub preview: String,
    /// The preview ends in `...`: agy shows only the start of the input.
    pub truncated: bool,
    /// The entry carries agy's send-now hint.
    pub send_now: bool,
}

/// Live TUI queue tray parsed directly above agy's composer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NativeQueueScreenState {
    pub entries: Vec<QueueEntry>,
    /// True while agy displays `⎿  Sending to agent...` directly beneath the tray after `Alt+M`.
    pub sending: bool,
}

fn is_rule(line: &str) -> bool {
    line.chars().filter(|ch| *ch == '─').count() >= 8
}

fn is_caret_prompt(line: &str) -> bool {
    let trimmed = line.trim_start();
    trimmed == ">" || trimmed.starts_with("> ") || trimmed.starts_with(">\u{a0}")
}

/// Row index of the live composer's top border: the border directly above the last `>` prompt.
fn composer_top_border(lines: &[&str]) -> Option<usize> {
    let prompt = lines.iter().rposition(|line| is_caret_prompt(line))?;
    let border = (0..prompt)
        .rev()
        .find(|&idx| !lines[idx].trim().is_empty())?;
    is_rule(lines[border]).then_some(border)
}

fn queue_row_body(line: &str) -> Option<&str> {
    let trimmed = line.trim_start();
    let mut chars = trimmed.chars();
    let bullet = chars.next()?;
    if !QUEUE_BULLETS.contains(&bullet) {
        return None;
    }
    let rest = chars.as_str();
    (rest.starts_with(' ') || rest.starts_with('\u{a0}')).then(|| rest.trim_start())
}

fn parse_entry(rows: &[&str]) -> QueueEntry {
    let mut text = rows
        .iter()
        .map(|row| row.trim())
        .collect::<Vec<_>>()
        .join(" ");
    let send_now = text.trim_end().ends_with(SEND_NOW_HINT);
    if send_now {
        text.truncate(text.trim_end().len() - SEND_NOW_HINT.len());
    }
    let mut preview = text.trim_end().to_owned();
    let truncated = preview.ends_with("...") || preview.ends_with('…');
    if truncated {
        preview = preview
            .trim_end_matches("...")
            .trim_end_matches('…')
            .trim_end()
            .to_owned();
    }
    QueueEntry {
        preview,
        truncated,
        send_now,
    }
}

fn is_sending_indicator(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.eq_ignore_ascii_case(SENDING_TO_AGENT_HINT) {
        return true;
    }
    if let Some(rest) = trimmed.strip_prefix('⎿') {
        let rest = rest.trim();
        return rest.eq_ignore_ascii_case(SENDING_TO_AGENT_HINT)
            || rest.eq_ignore_ascii_case("Sending to agent");
    }
    false
}

/// Native queue tray entries and sending-now indicator above the live composer, top to bottom.
pub fn native_queue_screen_state(screen: &str) -> NativeQueueScreenState {
    let lines: Vec<&str> = screen.lines().collect();
    let Some(border) = composer_top_border(&lines) else {
        return NativeQueueScreenState::default();
    };
    let mut idx = border;
    while idx > 0 && lines[idx - 1].trim().is_empty() {
        idx -= 1;
    }
    let mut sending = false;
    while idx > 0 && is_sending_indicator(lines[idx - 1]) {
        sending = true;
        idx -= 1;
    }
    let mut entries = Vec::new();
    let mut continuation: Vec<&str> = Vec::new();
    while idx > 0 {
        let line = lines[idx - 1];
        if let Some(body) = queue_row_body(line) {
            let mut rows = vec![body];
            rows.extend(continuation.drain(..).rev());
            entries.push(parse_entry(&rows));
        } else if line.starts_with("  ") && !line.trim().is_empty() && continuation.len() < 8 {
            continuation.push(line);
        } else {
            break;
        }
        idx -= 1;
    }
    entries.reverse();
    NativeQueueScreenState { entries, sending }
}

/// Native queue entries above the live composer, top to bottom. A soft-wrapped entry's
/// continuation rows (indented, without a bullet) are joined to it.
pub fn native_queue_entries(screen: &str) -> Vec<QueueEntry> {
    native_queue_screen_state(screen).entries
}

fn ink(text: &str) -> String {
    text.chars().filter(|ch| !ch.is_whitespace()).collect()
}

/// Whether a queue entry previews `written`: the same text apart from whitespace, or, for a
/// truncated preview, the start of it.
pub fn queue_entry_shows(entry: &QueueEntry, written: &str) -> bool {
    queue_entry_shows_with_kind(
        entry,
        written,
        &nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
    )
}

/// Variant of [`queue_entry_shows`] that checks Bus IDs only when trusted origin is Bus.
pub fn queue_entry_shows_with_kind(
    entry: &QueueEntry,
    written: &str,
    kind: &nexus_common::input_receipt::InputReceiptKind,
) -> bool {
    use nexus_common::input_receipt::{queue_carries_expected_ids, record_ids};

    if kind.is_bus() {
        return queue_carries_expected_ids(kind.expected_ids(), &entry.preview);
    }
    let preview = ink(&entry.preview);
    let written = ink(written);
    if preview.is_empty() || written.is_empty() {
        return false;
    }
    if !record_ids(&entry.preview).is_empty() {
        return !entry.truncated && written == preview;
    }
    if entry.truncated {
        written.starts_with(&preview)
    } else {
        written == preview
    }
}

/// Number of queue entries above the composer that preview `written`.
pub fn queued_entries_showing(screen: &str, written: &str) -> usize {
    queued_entries_showing_with_kind(
        screen,
        written,
        &nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
    )
}

/// Variant of [`queued_entries_showing`] that checks Bus IDs only when trusted origin is Bus.
pub fn queued_entries_showing_with_kind(
    screen: &str,
    written: &str,
    kind: &nexus_common::input_receipt::InputReceiptKind,
) -> usize {
    native_queue_entries(screen)
        .iter()
        .filter(|entry| queue_entry_shows_with_kind(entry, written, kind))
        .count()
}

/// Whether agy currently offers Alt+M for a queued input (false while already sending).
pub fn send_now_available(screen: &str) -> bool {
    let state = native_queue_screen_state(screen);
    !state.sending && state.entries.iter().any(|entry| entry.send_now)
}
