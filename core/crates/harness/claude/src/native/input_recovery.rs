//! Conservative native dialog veto for automatic owned-paste recovery.
//! This never grants input authority; the caller must separately prove the exact owned root
//! composer, native idle fact, unchanged frame and live input registration.

use nexus_harness_core::stop_queue::{
    NativeStopQueuePolicy, StopQueueDraft, StopQueueScreen, StopQueueView,
};

/// Claude's portable `chat:sendNow` chord (Ctrl+X, Ctrl+S).
/// Native Ctrl+Enter requires the kitty keyboard protocol; this plain control-byte chord
/// works without that negotiation and must be emitted as one fenced write.
pub const SEND_QUEUED_NOW_KEY: &[u8] = b"\x18\x13";

/// Claude's literal native queue rows and post-Stop continuation rules.
pub struct StopQueuePolicy;

impl NativeStopQueuePolicy for StopQueuePolicy {
    type Row = str;
    type CapturedRow = String;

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
        (!row.is_empty()).then(|| row.clone())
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
        if !rows.is_empty() && !(rows.len() == 1 && rows[0] == row) {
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
                StopQueueView::Ready(SEND_QUEUED_NOW_KEY)
            }
            _ => StopQueueView::Refuse,
        }
    }
}

pub fn blocks_owned_paste_recovery(outside_composer: &str) -> bool {
    // The collapsed-paste toast is transient. Wait for a settled ordinary frame before taking
    // the immutable witness; do not normalize arbitrary changed footer chrome into acceptance.
    if outside_composer
        .lines()
        .any(|line| line.trim() == "paste again to expand")
    {
        return true;
    }
    let lower = outside_composer.to_ascii_lowercase();
    if has_startup_confirmation_chrome_lower(&lower) {
        return true;
    }
    if lower.contains("welcome to claude code")
        && (lower.contains("dark mode")
            || lower.contains("light mode")
            || lower.contains("let's get started")
            || lower.contains("auto (match terminal)"))
    {
        return true;
    }
    [
        "do you want to proceed?",
        "do you want to make this edit",
        "do you want to create this file",
        "allow claude to",
        "permission request",
        "requires approval",
        "waiting for approval",
        "enter to select",
        "select login method",
        "claude account with subscription",
        "anthropic console account",
        "choose the text style that looks best with your terminal",
        "to change this later, run /theme",
        "do you trust the files in this folder?",
        "yes, i trust this folder",
        "quick safety check",
        "not logged in",
        "please run /login",
        "claude.ai/oauth",
        "console.anthropic.com",
        "paste code here",
        "sign in required",
        "login required",
        "authentication required",
        "please sign in",
        "compacting conversation",
        "compacting context",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
}

/// Lower-case chrome of a native dialog that owns the keyboard.
const DIALOG_MARKERS: &[&str] = &[
    "do you want to proceed?",
    "do you want to make this edit",
    "do you want to create this file",
    "do you want to allow",
    "allow claude to",
    "requesting permission for:",
    "needs approval for",
    "run this command?",
    "requires approval",
    "waiting for approval",
    "approval required",
    "permission request",
    "enter to select",
    "enter to confirm",
    "ctrl+k approve",
];
// Sign-in screens are operator actions, recognised by the composer driver's own detector.

/// Rows scanned at the bottom of a screen that has no closed live composer.
const DIALOG_TAIL_ROWS: usize = 20;

/// The known dialog chrome `text` contains, if any.
pub fn dialog_marker(text: &str) -> Option<&'static str> {
    let lower = text.to_ascii_lowercase();
    DIALOG_MARKERS
        .iter()
        .any(|marker| lower.contains(marker))
        .then_some("a native dialog is open")
}

/// The number of a choice row as Claude paints it in a dialog: `❯ 1. Yes` (the selection) or
/// `  2. No`, optionally inside a box's `│` edges.
fn option_number(row: &str) -> Option<(u32, bool)> {
    let body = row.trim_matches([' ', '\u{a0}', '│']);
    let (selected, body) = match body.strip_prefix('❯') {
        Some(rest) => (true, rest.trim_start_matches([' ', '\u{a0}'])),
        None => (false, body),
    };
    let digits = body.bytes().take_while(u8::is_ascii_digit).count();
    if !(1..=2).contains(&digits) || !body[digits..].starts_with(". ") {
        return None;
    }
    Some((body[..digits].parse().ok()?, selected))
}

/// Claude's own option list: a selection row (`❯ N. …`) with at least one other numbered choice
/// row (`  M. …`, M ≠ N) within a few rows of it, as Claude paints every permission, question
/// and selection dialog. A lone `❯ 1. …` row is not one.
fn option_list(rows: &[&str]) -> bool {
    rows.iter().enumerate().any(|(row, line)| {
        let Some((number, true)) = option_number(line) else {
            return false;
        };
        let near = row.saturating_sub(6)..(row + 7).min(rows.len());
        near.filter(|&other| other != row).any(|other| {
            matches!(option_number(rows[other]), Some((sibling, false)) if sibling != number)
        })
    })
}

/// An overflowed composer top border painted when the pasted text exceeds the composer box
/// height and scrolls `❯` above the viewport (`─── ↑ 3 more ───`).
fn is_overflow_top_border(line: &str) -> bool {
    let trimmed = line.trim();
    if !trimmed.starts_with("───")
        || !trimmed.ends_with("───")
        || trimmed.chars().filter(|&ch| ch == '─').count() < 6
    {
        return false;
    }
    let inner = trimmed.trim_matches('─').trim();
    let Some(after_arrow) = inner.strip_prefix('↑') else {
        return false;
    };
    if !after_arrow.starts_with(char::is_whitespace) {
        return false;
    }
    let after_ws = after_arrow.trim_start();
    let digits = after_ws.bytes().take_while(u8::is_ascii_digit).count();
    digits > 0 && &after_ws[digits..] == " more"
}

/// Number of non-empty footer rows below a normal composer's bottom border.
const MAX_COMPOSER_FOOTER_ROWS: usize = 12;

/// Closing border row for a composer body starting at `body_start`: prefer a flush left `─`
/// border row (so indented quoted `────────` lines inside a paste don't falsely close it).
fn composer_closing_border(lines: &[&str], body_start: usize) -> Option<usize> {
    let rows = body_start..lines.len();
    rows.clone()
        .find(|&idx| lines[idx].starts_with('─') && is_border(lines[idx]))
        .or_else(|| rows.clone().find(|&idx| is_border(lines[idx])))
}

/// Top border and closing bottom border of the live composer, whether its `❯` row is visible
/// directly below a pure rule or scrolled above an `─── ↑ N more ───` overflow top border.
fn composer_top_and_end(lines: &[&str]) -> Option<(usize, usize)> {
    let normal = composer_prompt_row(lines).and_then(|prompt| {
        let end = composer_closing_border(lines, prompt + 1)?;
        Some((prompt - 1, end))
    });
    let overflow = (0..lines.len()).rev().find_map(|top| {
        if !is_overflow_top_border(lines[top]) {
            return None;
        }
        let end = composer_closing_border(lines, top + 1)?;
        if end <= top + 1 {
            return None;
        }
        let non_empty_footer = lines[end + 1..]
            .iter()
            .filter(|line| !line.trim().is_empty())
            .count();
        (non_empty_footer < MAX_COMPOSER_FOOTER_ROWS).then_some((top, end))
    });
    match (normal, overflow) {
        (Some((n_top, n_end)), Some((o_top, o_end))) => {
            if o_top > n_top {
                Some((o_top, o_end))
            } else {
                Some((n_top, n_end))
            }
        }
        (Some(n), None) => Some(n),
        (None, Some(o)) => Some(o),
        (None, None) => None,
    }
}

/// The live composer as rows `(top_border, bottom border)`: its top border is a horizontal rule
/// directly above `❯` or an overflow top border (`─── ↑ N more ───`), closed by a border below.
fn live_composer(lines: &[&str]) -> Option<(usize, usize)> {
    composer_top_and_end(lines)
}

/// Extract the single-line draft inside Claude's live composer using the redraw-tolerant
/// `composer_top_and_end` + `blocking_dialog` detector (zero footer-text allowlist).
/// Returns `None` when no closed single-line composer is visible or a blocking dialog is active.
pub fn live_composer_single_line_draft(screen: &str) -> Option<&str> {
    if blocking_dialog(screen).is_some() {
        return None;
    }
    let lines: Vec<&str> = screen.lines().collect();
    let (top, end) = live_composer(&lines)?;
    if end != top + 2 {
        return None;
    }
    let inline_footer = lines[end].trim().trim_start_matches('─').trim();
    if !inline_footer.is_empty() && has_dialog_hint(inline_footer) {
        return None;
    }
    let footer = &lines[end + 1..];
    if footer.iter().any(|line| has_dialog_hint(line)) {
        return None;
    }
    lines[top + 1].trim().strip_prefix('❯').map(str::trim)
}

/// Whether `line` contains an interactive approval/selection dialog hint (case-insensitive).
pub fn has_dialog_hint(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    lower.contains("enter to approve")
        || lower.contains("enter to confirm")
        || lower.contains("enter to select")
        || lower.contains("esc to cancel")
        || lower.contains("esc to exit")
}

/// A native Claude dialog (permission, question, selection) that owns the keyboard, tracked by
/// the hook-decision broker or not. Anchored to the dialog's own chrome, never to composer ink:
///
/// - With a live composer on screen (prompt row under its top border, closed below), every row
///   inside it is composer text (a paste that quotes `❯ 1. Yes` stays our paste) and transcript
///   above it is history; only chrome painted below its bottom border can be a dialog.
/// - Claude hides its composer while a dialog is open: then an option list in Claude's layout
///   (a `❯ N.` selection row with sibling numbered rows) or a dialog marker in the screen's tail
///   is one.
pub fn blocking_dialog(screen: &str) -> Option<&'static str> {
    let lines: Vec<&str> = screen.lines().collect();
    if let Some((top, end)) = live_composer(&lines) {
        let opening = lines[top].trim();
        let single_dash_titled = !is_rule(opening) && !is_titled_rule(opening, "──");
        if !single_dash_titled {
            let footer = &lines[end + 1..];
            if option_list(footer) {
                return Some("a native dialog is asking for a choice");
            }
            return dialog_marker(&footer.join("\n"));
        }
    }
    if option_list(&lines) {
        return Some("a native dialog is asking for a choice");
    }
    // A single-dash titled composer border (named sessions on Claude 2.1.354+ or a clipped
    // title rule) must still allow `option_list(&lines)` above and require a real footer
    // witness before narrowing the dialog scan to the footer.
    if let Some(end) = clipped_composer_end(&lines) {
        return dialog_marker(&lines[end + 1..].join("\n"));
    }
    dialog_marker(&lines[lines.len().saturating_sub(DIALOG_TAIL_ROWS)..].join("\n"))
}

/// The read-only native progress line can repaint its spinner or count while the root is idle.
pub fn is_background_wait_status(line: &str) -> bool {
    let line = line.trim();
    let line = match line.split_once(' ') {
        Some((spinner, status))
            if matches!(spinner, "*" | "·" | "✢" | "✳" | "✶" | "✻" | "✽" | "✦") =>
        {
            status
        }
        _ => line,
    };
    let Some((count, tail)) = line
        .strip_prefix("Waiting for ")
        .and_then(|s| s.split_once(' '))
    else {
        return false;
    };
    let Ok(count) = count.parse::<u32>() else {
        return false;
    };
    count > 0
        && matches!(
            (count, tail.trim_end_matches(['.', '…'])),
            (1, "background agent to finish") | (2.., "background agents to finish")
        )
}

/// Keep the native task's label and status while excluding its right-aligned elapsed clock.
pub fn background_task_without_elapsed(line: &str) -> Option<&str> {
    if !line.trim_start().starts_with("◯ ") {
        return None;
    }
    let (task, elapsed) = line.trim_end().rsplit_once("  ")?;
    let valid = |part: &str, unit: char| {
        part.strip_suffix(unit)
            .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|c| c.is_ascii_digit()))
    };
    if !(valid(elapsed, 's')
        || elapsed
            .split_once(' ')
            .is_some_and(|(minutes, seconds)| valid(minutes, 'm') && valid(seconds, 's')))
    {
        return None;
    }
    Some(task.trim_end())
}

/// The expansion toast replaces this native footer status in place.
pub fn is_permission_mode_advice(line: &str) -> bool {
    matches!(
        line.trim(),
        "⏵⏵ bypass permissions on"
            | "⏵⏵ bypass permissions on (shift+tab to cycle)"
            | "⏵⏵ bypass permissions on (shift+tab to cycle) · ← for agents · ↓ to manage"
    )
}

/// Status Claude paints under each natively queued input (`v2.1.334+` and legacy `v2.1.328`).
pub const QUEUED_STATUS: &str = "⎿  Queued · ctrl+x ctrl+s to send now";
/// Legacy queued status painted by Claude Code `v2.1.328`.
pub const QUEUED_STATUS_LEGACY: &str = "⎿  Queued · ctrl+enter to send now";
const QUEUED_STATUSES: &[&str] = &[QUEUED_STATUS, QUEUED_STATUS_LEGACY];
/// Claude's own hint in the empty composer while inputs are queued.
pub const QUEUE_EDIT_HINT: &str = "Press up to edit queued messages";

fn is_rule(line: &str) -> bool {
    let line = line.trim();
    line.chars().count() >= 8 && line.chars().all(|ch| ch == '─')
}

fn has_composer_footer_witness(lines: &[&str], end: usize) -> bool {
    let closing = lines[end];
    if !is_border(closing) {
        return false;
    }
    // Claude can paint footer advice directly into the closing border tail.
    if !is_rule(closing) {
        return true;
    }
    lines[end + 1..].iter().take(4).any(|row| {
        let trimmed = row.trim();
        is_permission_mode_advice(trimmed)
            || trimmed.starts_with("⏵⏵ ")
            || trimmed.starts_with("⏸ ")
            || trimmed.contains("? for shortcuts")
            || trimmed == "paste again to expand"
    })
}

fn clipped_composer_end(lines: &[&str]) -> Option<usize> {
    let prompt = lines.iter().rposition(|row| row.starts_with('❯'))?;
    let opening = lines[prompt.checked_sub(1)?].trim();
    if !is_titled_rule(opening, "─") {
        return None;
    }
    let end = composer_closing_border(lines, prompt + 1)?;
    has_composer_footer_witness(lines, end).then_some(end)
}

/// Top border row of Claude's live composer: either a pure horizontal rule (`────────...`) or
/// Claude Code's named-session titled top border (`────────... <session title> ─`).
/// Excludes overflow borders (`─── ↑ N more ───`), boxed frames, prompt glyphs, and titled
/// dialog markers.
pub fn is_composer_top_border(line: &str) -> bool {
    let trimmed = line.trim();
    is_rule(trimmed) || is_titled_rule(trimmed, "─")
}

fn is_titled_rule(trimmed: &str, right_cap: &str) -> bool {
    if is_overflow_top_border(trimmed)
        || !trimmed.starts_with("───")
        || !trimmed.ends_with(right_cap)
        || trimmed.chars().filter(|&ch| ch == '─').count() < 8
    {
        return false;
    }
    let inner = trimmed.trim_start_matches('─').trim_end_matches('─');
    let starts_ws = inner.chars().next().is_some_and(char::is_whitespace);
    let ends_ws = inner.chars().next_back().is_some_and(char::is_whitespace);
    if !starts_ws || !ends_ws {
        return false;
    }
    let title = inner.trim();
    if title.is_empty()
        || title.chars().any(|ch| {
            matches!(
                ch,
                '│' | '┌' | '┐' | '└' | '┘' | '├' | '┤' | '┬' | '┴' | '┼' | '❯'
            )
        })
    {
        return false;
    }
    dialog_marker(title).is_none()
}

/// A composer border row; Claude can paint its footer advice into the bottom border's tail.
fn is_border(line: &str) -> bool {
    line.trim_start().starts_with("────────")
}

fn is_queued_status(line: &str) -> bool {
    line.trim().strip_prefix('⎿').is_some_and(|status| {
        QUEUED_STATUSES.iter().any(|candidate| {
            status
                .split_whitespace()
                .eq(candidate.trim_start_matches('⎿').split_whitespace())
        })
    })
}

/// The activity line (spinner) and tip Claude paints between its queue and the composer.
fn is_activity_chrome(line: &str) -> bool {
    let line = line.trim();
    if line.starts_with('⎿') {
        return !is_queued_status(line);
    }
    line.split_once(' ').is_some_and(|(glyph, text)| {
        matches!(glyph, "*" | "·" | "✢" | "✳" | "✶" | "✻" | "✽" | "✦") && text.contains('…')
    })
}

/// The activity spinner row heading the indented block that ends just above row `below`
/// (exclusive): Claude paints its todo list and task rows under the spinner, between the
/// native queue and the composer. Only indented rows may sit between; a queue status, a `❯`
/// row, a border or unindented text means there is no such block.
fn activity_block_start(lines: &[&str], below: usize) -> Option<usize> {
    for row in (below.saturating_sub(48)..below).rev() {
        let line = lines[row];
        if line.trim().is_empty() {
            continue;
        }
        if is_activity_chrome(line) && !line.trim_start().starts_with('⎿') {
            return Some(row);
        }
        if !line.starts_with(' ') || is_queued_status(line) || is_border(line) || line.contains('❯')
        {
            return None;
        }
    }
    None
}

/// Row index of the live composer's prompt line: the last `❯` row directly under a top border.
fn composer_prompt_row(lines: &[&str]) -> Option<usize> {
    (1..lines.len())
        .rev()
        .find(|&idx| lines[idx].starts_with('❯') && is_composer_top_border(lines[idx - 1]))
}

/// Claude's native input queue, read only in the region directly above the live composer:
/// each entry is a `❯ <text>` row (plus indented continuation rows) followed by its
/// [`QUEUED_STATUS`] row, below the transcript and above the activity line. Text elsewhere on
/// screen, such as a transcript quoting the same shape, is never a queue entry. Entries are
/// returned top to bottom, each as its visible rows joined by `\n` (soft wraps included).
pub fn native_queue_entries(screen: &str) -> Vec<String> {
    let lines: Vec<&str> = screen.lines().collect();
    let Some((mut idx, _)) = composer_top_and_end(&lines) else {
        return Vec::new();
    };
    // Below the queue: blank rows, the activity line and its tip.
    while idx > 0 {
        let line = lines[idx - 1];
        if line.trim().is_empty() || is_activity_chrome(line) {
            idx -= 1;
        } else if let Some(spinner) = activity_block_start(&lines, idx) {
            // Rows Claude paints under its spinner (a todo list, task rows) belong to it.
            idx = spinner;
        } else {
            break;
        }
    }
    let mut entries = Vec::new();
    loop {
        // `idx` is one past the next candidate status row.
        let Some(status) = (0..idx).rev().find(|&row| !lines[row].trim().is_empty()) else {
            break;
        };
        if !is_queued_status(lines[status]) {
            break;
        }
        let mut body = Vec::new();
        let mut start = None;
        for row in (0..status).rev().take(64) {
            let line = lines[row];
            if line.trim().is_empty() {
                continue;
            }
            if let Some(first) = line.strip_prefix('❯') {
                body.push(first.trim_start_matches([' ', '\u{a0}']).trim_end());
                start = Some(row);
                break;
            }
            if !line.starts_with("  ") || is_queued_status(line) || is_border(line) {
                break;
            }
            body.push(line.trim());
        }
        let Some(start) = start else {
            break;
        };
        body.reverse();
        entries.push(body.join("\n"));
        idx = start;
    }
    entries.reverse();
    entries
}

/// Whether a native queue entry shows `written`: the same text apart from whitespace (the
/// queue soft-wraps it) or Claude's collapsed `[Pasted text #N +K lines]` placeholder.
pub fn queue_entry_shows(entry: &str, written: &str) -> bool {
    queue_entry_shows_with_kind(
        entry,
        written,
        &nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
    )
}

/// Variant of [`queue_entry_shows`] that checks Bus IDs only when trusted origin is Bus.
pub fn queue_entry_shows_with_kind(
    entry: &str,
    written: &str,
    kind: &nexus_common::input_receipt::InputReceiptKind,
) -> bool {
    use nexus_common::input_receipt::{queue_carries_expected_ids, record_ids};

    if kind.is_bus() {
        return queue_carries_expected_ids(kind.expected_ids(), entry);
    }
    let ink = |text: &str| {
        text.chars()
            .filter(|ch| !ch.is_whitespace())
            .collect::<String>()
    };
    let written = ink(written);
    if !record_ids(entry).is_empty() {
        return !written.is_empty() && ink(entry) == written;
    }
    !written.is_empty() && (ink(entry) == written || is_paste_placeholder(entry.trim()))
}

fn is_paste_placeholder(text: &str) -> bool {
    let Some(rest) = text.strip_prefix("[Pasted text #") else {
        return false;
    };
    let Some((id, rest)) = rest.split_once(" +") else {
        return false;
    };
    let Some(lines) = rest.strip_suffix(" lines]") else {
        return false;
    };
    let decimal =
        |s: &str| !s.is_empty() && !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit());
    decimal(id) && decimal(lines)
}

/// Whether the composer's only row is Claude's own [`QUEUE_EDIT_HINT`], an empty box: the
/// hint sits under a native queue entry and Claude's footer offers "esc to interrupt". When the
/// operator types the same words, Claude drops that footer advice, so the row is a draft.
/// `prompt_idx`/`end_idx` are the composer's prompt row and bottom border row in `pane`.
pub fn is_queue_edit_hint(pane: &str, prompt_idx: usize, end_idx: usize) -> bool {
    let lines: Vec<&str> = pane.lines().collect();
    let Some(prompt) = lines.get(prompt_idx) else {
        return false;
    };
    let Some(body) = prompt.strip_prefix('❯') else {
        return false;
    };
    if end_idx != prompt_idx + 1 || body.trim_matches([' ', '\u{a0}']) != QUEUE_EDIT_HINT {
        return false;
    }
    let footer_advice = |line: &str| line.trim_start_matches('─').contains("esc to interrupt");
    let footer = lines
        .get(end_idx)
        .is_some_and(|border| footer_advice(border))
        || lines
            .get(end_idx + 1)
            .is_some_and(|line| footer_advice(line));
    footer
        && composer_prompt_row(&lines) == Some(prompt_idx)
        && !native_queue_entries(pane).is_empty()
}

/// Whether an already-lowercased screen shows Claude Code's startup confirmation dialogs:
/// added-directory trust, bypass-permissions warning, custom API key confirmation, Consumer Terms
/// review, or any exit-blocking confirmation dialog (`enter to confirm` + `esc to exit`).
fn has_startup_confirmation_chrome_lower(lower: &str) -> bool {
    lower.contains("adding a new directory:")
        || lower.contains("moving to a new directory:")
        || lower.contains("now in a new directory:")
        || lower.contains("is this a directory you created or one you trust?")
        || lower.contains("add and trust this folder?")
        || lower.contains("warning: claude code running in bypass permissions mode")
        || lower.contains(
            "by proceeding, you accept all responsibility for actions taken while running in bypass permissions mode",
        )
        || lower.contains("detected a custom api key in your environment")
        || lower.contains("do you want to use this api key?")
        || lower.contains("consumer terms and privacy policy")
        || ((lower.contains("enter to confirm") || lower.contains("enter to select"))
            && lower.contains("esc to exit"))
}

/// Whether `pane` contains Claude Code onboarding, theme-picker, login-method, folder-trust, or
/// startup confirmation chrome that must prevent a borderless `❯` cursor from passing as a ready
/// composer prompt.
pub fn has_onboarding_chrome(pane: &str) -> bool {
    let lower = pane.to_ascii_lowercase();
    has_startup_confirmation_chrome_lower(&lower)
        || lower.contains("choose the text style that looks best with your terminal")
        || lower.contains("to change this later, run /theme")
        || lower.contains("select login method")
        || lower.contains("claude account with subscription")
        || lower.contains("anthropic console account")
        || lower.contains("do you trust the files in this folder?")
        || lower.contains("yes, i trust this folder")
        || lower.contains("quick safety check")
        || (lower.contains("welcome to claude code")
            && (lower.contains("dark mode")
                || lower.contains("light mode")
                || lower.contains("let's get started")
                || lower.contains("auto (match terminal)")))
}

/// Whether an already-lowercased screen shows Claude-specific interactive setup, onboarding,
/// theme-picker, startup confirmation, or sign-in chrome.
pub fn has_setup_screen_lower(lower: &str) -> bool {
    has_startup_confirmation_chrome_lower(lower)
        || lower.contains("choose the text style that looks best with your terminal")
        || lower.contains("to change this later, run /theme")
        || (lower.contains("welcome to claude code")
            && (lower.contains("dark mode")
                || lower.contains("light mode")
                || lower.contains("let's get started")
                || lower.contains("auto (match terminal)")))
        || lower.contains("select login method")
        || lower.contains("claude account with subscription")
        || lower.contains("anthropic console account")
        || lower.contains("please run /login")
        || lower.contains("claude.ai/oauth")
        || lower.contains("console.anthropic.com")
        || (lower.contains("/login")
            && (lower.contains("login")
                || lower.contains("sign in")
                || lower.contains("authenticate")
                || lower.contains("account")))
}

/// Strictly match composer box text against an interrupted delivered prompt's `raw_text`.
///
/// Handles Claude's rendering: optional leading `'\u{a0}'` (NBSP) or `' '` on line 0,
/// `"  "` two-space continuation indents on lines `1..N`, terminal-width soft-wrapping, and
/// trailing newline/ASCII-space rendering normalization. Enforces exact non-whitespace ("ink")
/// equality and line-indent consistency; callers must separately prove zero post-Stop human
/// keystrokes (`key_seq == interrupt_key_mark`) so whitespace-only human edits never match.
pub fn matches_interrupted_composer_text(raw_text: &str, box_text: &str) -> bool {
    let raw_norm = nexus_common::input_receipt::normalize_line_endings(raw_text);
    let raw_trimmed = raw_norm.trim_end_matches('\n');
    let box_norm = nexus_common::input_receipt::normalize_line_endings(box_text);
    let box_trimmed = box_norm.trim_end_matches('\n');

    let ink = |text: &str| {
        text.chars()
            .filter(|ch| !ch.is_whitespace())
            .collect::<String>()
    };
    let raw_ink = ink(raw_trimmed);
    if raw_trimmed.is_empty() || raw_ink.is_empty() {
        return false;
    }

    let raw_lines: Vec<&str> = raw_trimmed.split('\n').collect();
    let box_lines_raw: Vec<&str> = box_trimmed.split('\n').collect();
    if box_lines_raw.len() < raw_lines.len() {
        return false;
    }

    let mut tail_stripped = Vec::with_capacity(box_lines_raw.len().saturating_sub(1));
    for line in &box_lines_raw[1..] {
        if line.is_empty() {
            tail_stripped.push("");
        } else if let Some(rest) = line.strip_prefix("  ") {
            tail_stripped.push(rest);
        } else {
            return false;
        }
    }

    let box_0 = box_lines_raw[0];
    let mut line0_candidates = [None, None, None];
    let mut count = 0;
    line0_candidates[count] = Some(box_0);
    count += 1;
    if let Some(rest) = box_0.strip_prefix('\u{a0}') {
        line0_candidates[count] = Some(rest);
        count += 1;
    } else if let Some(rest) = box_0.strip_prefix(' ') {
        line0_candidates[count] = Some(rest);
        count += 1;
    }

    line0_candidates[..count]
        .iter()
        .flatten()
        .any(|first_line| {
            let mut stripped = Vec::with_capacity(box_lines_raw.len());
            stripped.push(*first_line);
            stripped.extend_from_slice(&tail_stripped);
            stripped_lines_match(&raw_lines, &stripped, &raw_ink, &ink)
        })
}

fn stripped_lines_match(
    raw_lines: &[&str],
    stripped: &[&str],
    raw_ink: &str,
    ink: &dyn Fn(&str) -> String,
) -> bool {
    if stripped.len() < raw_lines.len() {
        return false;
    }
    let joined = stripped.join("\n");
    if ink(&joined) != raw_ink {
        return false;
    }
    if stripped.len() == raw_lines.len() {
        return raw_lines
            .iter()
            .zip(stripped.iter())
            .all(|(raw, box_line)| raw.trim_end_matches(' ') == box_line.trim_end_matches(' '));
    }
    partition_wrapped_lines(raw_lines, stripped)
}

fn partition_wrapped_lines(raw_lines: &[&str], stripped: &[&str]) -> bool {
    let mut j = 0usize;
    for raw_line in raw_lines {
        if j >= stripped.len() {
            return false;
        }
        if raw_line.trim_matches(' ').is_empty() {
            if !stripped[j].is_empty() {
                return false;
            }
            j += 1;
            continue;
        }
        let first_chunk = stripped[j].trim_end_matches(' ');
        if first_chunk.is_empty() {
            return false;
        }
        let Some(mut rem) = raw_line.trim_end_matches(' ').strip_prefix(first_chunk) else {
            return false;
        };
        j += 1;
        while !rem.trim_end_matches(' ').is_empty() {
            if j >= stripped.len() {
                return false;
            }
            let chunk = stripped[j].trim_end_matches(' ');
            if chunk.is_empty() {
                return false;
            }
            if let Some(rest) = rem.strip_prefix(chunk) {
                rem = rest;
            } else if let Some(rest) = rem.trim_start_matches(' ').strip_prefix(chunk) {
                rem = rest;
            } else {
                return false;
            }
            j += 1;
        }
    }
    j == stripped.len()
}

#[cfg(test)]
mod blocking_dialog_real_screen_tests {
    use super::blocking_dialog;

    #[test]
    fn real_claude_2_1_358_named_and_unnamed_screens_do_not_false_positive_on_dialog_prose() {
        let screens = [
            // Unnamed narrow 80x28 (Claude Code v2.1.358)
            concat!(
                "● permission request\n",
                "  tmux focus-events off · add 'set -g focus-events on' to ~/.tmux.conf and re…\n",
                "────────────────────────────────────────────────────────────────────────────────\n",
                "❯\u{a0}Try \"refactor <filepath>\"\n",
                "────────────────────────────────────────────────────────────────────────────────\n",
                "  ⏵⏵ auto mode on (shift+tab to cycle) · ← for agents\n",
            ),
            // Named narrow 80x28 (single-dash titled border, Claude Code v2.1.358)
            concat!(
                "● permission request\n",
                "──────────────────────────────────────────────────────────── Egregore lens (2) ─\n",
                "❯\u{a0}Try \"how do I log an error?\"\n",
                "────────────────────────────────────────────────────────────────────────────────\n",
                "  ⏵⏵ auto mode on (shift+tab to cycle) · ← for agents\n",
            ),
            // Named wide 140x32 with bypass permissions footer (Claude Code v2.1.358)
            concat!(
                "● permission request\n",
                "──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── Egregore lens (2) ─\n",
                "❯\u{a0}Try \"write a test for <filepath>\"\n",
                "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
                "  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← for agents\n",
            ),
            // Named narrow 80x28 after long bracketed paste ("paste again to expand" replaces mode advice)
            concat!(
                "● permission request\n",
                "──────────────────────────────────────────────────────────── Egregore lens (2) ─\n",
                "❯\u{a0}[Pasted text #1 +40 lines]\n",
                "────────────────────────────────────────────────────────────────────────────────\n",
                "  paste again to expand\n",
            ),
            // Named session with status line + "? for shortcuts" alongside other text
            concat!(
                "● permission request\n",
                "──────────────────────────────────────────────────────────── Egregore lens (2) ─\n",
                "❯\u{a0}\n",
                "────────────────────────────────────────────────────────────────────────────────\n",
                "  project-status · ? for shortcuts\n",
            ),
            // Named session with footer advice painted into the closing border tail
            concat!(
                "● permission request\n",
                "──────────────────────────────────────────────────────────── Egregore lens (2) ─\n",
                "❯\u{a0}\n",
                "────────────────────────────────────────────────────── shift+tab to cycle ──\n",
            ),
        ];
        for screen in screens {
            assert_eq!(
                blocking_dialog(screen),
                None,
                "real Claude 2.1.358 composer screen must not report a blocking dialog:\n{screen}"
            );
        }
    }

    #[test]
    fn real_claude_2_1_358_dialogs_and_footerless_clipped_title_are_detected() {
        let model_dialog = concat!(
            "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n",
            "  Select model\n",
            "  Your pick is the default for new sessions. For other models, use --model.\n\n",
            "    1.  Default (recommended)  Opus 5.6 · For complex work and everyday tasks\n",
            "    2.  Opus 5.6               For complex work and everyday tasks\n",
            "  ❯ 5.  Haiku 5.5 ✔            Fastest for quick answers\n\n",
            "  ↑/↓ to navigate · s to use this session only · enter to save · esc to cancel\n",
        );
        assert!(blocking_dialog(model_dialog).is_some());

        let trust_dialog = concat!(
            "────────────────────────────────────────────────────────────────────────────────\n",
            " Trust this folder?\n\n",
            " /home/operator\n\n",
            " ❯ No, exit\n",
            "   Yes, I trust this folder\n\n",
            " enter to confirm · esc to cancel\n",
        );
        assert!(blocking_dialog(trust_dialog).is_some());

        // Single-dash titled border with NO footer must NOT mask a permission request above it.
        let clipped_no_footer = concat!(
            "● permission request\n",
            "──────────────────────────────────────────────────────────── triage ─\n",
            "❯ \n",
            "────────────────────────────────────────────────────────────────────────────────\n",
        );
        assert!(blocking_dialog(clipped_no_footer).is_some());
    }
}
