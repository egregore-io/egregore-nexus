//! Subagent transcript / details view detection for headed interactive TUIs.
//!
//! Anchored strictly to active UI chrome (never scrollback/body text):
//! - **Composer + footer view** (`inspect_composer_footer_subagent_view`):
//!   - Dimmed composer placeholder `Message @<name>…` (empty non-dim composer)
//!   - Footer task list row `◯ main` (U+25EF) or `( ) main` (`TERM=linux`) below composer
//!   - Footer hints `esc to return to team lead` (exit via `Esc`) or `esc to stop` (running
//!     subagent where `Esc` would abort/stop it — must hold without sending `Esc`).
//! - **Top breadcrumb header panel** (`inspect_breadcrumb_header_subagent_view`):
//!   - Top header breadcrumb `main › <name>` (U+203A) accompanied by header/viewport chrome
//!     (`─`, `ID: `, `steps`, `worked `, or `(<start>–<end> of <total> lines)`), with `Esc`
//!     backing out to main only when the navigation footer confirms it is safe.

use crate::tmux::{is_horizontal_rule_line, LocatedComposerRegion};

/// Key sequence used to exit a subagent transcript view and return to the main conversation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubagentExitKey {
    /// Single Escape (`0x1b` on raw PTY).
    Escape,
}

impl SubagentExitKey {
    /// Raw terminal byte sequence for direct PTY writes.
    pub const fn raw_bytes(self) -> &'static [u8] {
        match self {
            Self::Escape => b"\x1b",
        }
    }
}

/// Classification of whether a headed terminal is showing the agent's main conversation
/// or a subagent's transcript / details view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminalViewState {
    /// Normal main conversation view (no active subagent transcript chrome detected).
    MainConversation,
    /// Terminal is currently displaying a subagent's transcript / details view.
    SubagentTranscript {
        /// Diagnostic label identifying the matched UI chrome.
        indicator: &'static str,
        /// Safe key to return to the main conversation, or `None` when pressing the exit key
        /// would interrupt/stop a running subagent instead of switching views.
        exit_key: Option<SubagentExitKey>,
    },
}

/// Inspect composer placeholder and below-composer footer chrome for a subagent transcript view.
pub(crate) fn inspect_composer_footer_subagent_view(
    full_pane: &str,
    composer: Option<&LocatedComposerRegion>,
    composer_is_empty: bool,
) -> TerminalViewState {
    let Some(located) = composer else {
        return TerminalViewState::MainConversation;
    };

    // 1. Dimmed composer placeholder `Message @<name>…` (only when non-dim composer is empty,
    //    so a human typing literal "Message @foo..." is never mistaken for the placeholder).
    let trimmed_region = located.region.trim();
    let has_message_at_placeholder = composer_is_empty
        && trimmed_region.starts_with("Message @")
        && (trimmed_region.ends_with('…') || trimmed_region.ends_with("..."));

    // 2. Footer chrome strictly below the active composer.
    let lines: Vec<&str> = full_pane.lines().collect();
    let footer_start = if located.closed {
        (located.end_idx + 1).min(lines.len())
    } else {
        (located.prompt_idx + 1).min(lines.len())
    };
    let footer_lines: Vec<&str> = lines[footer_start..]
        .iter()
        .copied()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();

    let mut has_unviewed_main_row = false;
    let mut has_return_to_lead = false;
    let mut has_esc_to_stop = false;
    let mut has_esc_to_interrupt = false;
    let mut has_down_manage = false;

    for line in &footer_lines {
        if is_unviewed_main_footer_row(line) {
            has_unviewed_main_row = true;
        }
        let lower = line.to_ascii_lowercase();
        if lower.contains("esc to return to team lead") {
            has_return_to_lead = true;
        }
        if lower.contains("esc to stop") {
            has_esc_to_stop = true;
        }
        if lower.contains("esc to interrupt") {
            has_esc_to_interrupt = true;
        }
        if lower.contains("↓ to manage")
            || lower.contains("↓ to resume subagent")
            || lower.contains("down to manage")
        {
            has_down_manage = true;
        }
    }

    let in_subagent_view = has_message_at_placeholder
        || has_unviewed_main_row
        || has_return_to_lead
        || (has_esc_to_stop && has_down_manage);

    if !in_subagent_view {
        return TerminalViewState::MainConversation;
    }

    if has_esc_to_stop {
        return TerminalViewState::SubagentTranscript {
            indicator: "running subagent view (esc to stop)",
            exit_key: None,
        };
    }

    if has_esc_to_interrupt {
        return TerminalViewState::SubagentTranscript {
            indicator: "active turn view (esc to interrupt)",
            exit_key: None,
        };
    }

    if has_return_to_lead {
        return TerminalViewState::SubagentTranscript {
            indicator: "teammate transcript view (esc to return to team lead)",
            exit_key: Some(SubagentExitKey::Escape),
        };
    }

    if has_unviewed_main_row {
        return TerminalViewState::SubagentTranscript {
            indicator: "subagent transcript view (◯ main footer)",
            exit_key: Some(SubagentExitKey::Escape),
        };
    }

    TerminalViewState::SubagentTranscript {
        indicator: "subagent transcript view (Message @ placeholder)",
        exit_key: Some(SubagentExitKey::Escape),
    }
}

/// Matches an unviewed main row (`◯ main` U+25EF or `( ) main` on `TERM=linux`) in the footer list.
fn is_unviewed_main_footer_row(trimmed: &str) -> bool {
    let rest = if let Some(r) = trimmed.strip_prefix("◯ main") {
        r
    } else if let Some(r) = trimmed.strip_prefix("( ) main") {
        r
    } else {
        return false;
    };
    rest.is_empty() || rest.starts_with(char::is_whitespace)
}

/// Inspect top-header breadcrumb (`main › <name>`) and panel chrome for a subagent details panel.
pub(crate) fn inspect_breadcrumb_header_subagent_view(
    full_pane: &str,
    composer: Option<&LocatedComposerRegion>,
) -> TerminalViewState {
    let raw_lines: Vec<&str> = full_pane.lines().collect();
    if raw_lines.is_empty() {
        return TerminalViewState::MainConversation;
    }

    // Anchor strictly to the top screen header rows (rows 0..=2) rather than skipping
    // arbitrary blank lines into conversation body text.
    let top_header_limit = raw_lines.len().min(3);
    let Some(header_idx) = raw_lines[..top_header_limit].iter().position(|line| {
        line.trim()
            .strip_prefix("main › ")
            .is_some_and(|rest| !rest.trim().is_empty())
    }) else {
        return TerminalViewState::MainConversation;
    };

    let meta_end = (header_idx + 5).min(raw_lines.len());
    let has_header_meta = raw_lines[header_idx + 1..meta_end].iter().any(|line| {
        let trimmed = line.trim();
        trimmed.contains("ID: ")
            || trimmed.contains(" steps")
            || trimmed.contains("worked ")
            || trimmed.contains(" · ")
    });
    let has_header_divider = raw_lines[header_idx + 1..meta_end]
        .iter()
        .any(|line| is_horizontal_rule_line(line.trim()));

    let non_empty: Vec<&str> = raw_lines
        .iter()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .collect();
    let tail_start = non_empty.len().saturating_sub(4);
    let has_detail_footer = non_empty[tail_start..].iter().any(|line| {
        let lower = line.to_ascii_lowercase();
        (lower.contains(" of ") && lower.contains(" lines)"))
            || (lower.contains("esc")
                && (lower.contains("back") || lower.contains("close") || lower.contains("cancel")))
    });

    let stop_visible = non_empty
        .iter()
        .any(|line| line.to_ascii_lowercase().contains("esc to stop"));
    let interrupt_visible = non_empty
        .iter()
        .any(|line| line.to_ascii_lowercase().contains("esc to interrupt"));
    if !(has_header_meta || has_header_divider || has_detail_footer || stop_visible) {
        return TerminalViewState::MainConversation;
    }

    // A transcript can quote a bordered composer. In a pane with a details
    // header, the footer must establish who owns the input before any write.
    let footer_start = composer.map_or(header_idx + 1, |composer| {
        if composer.closed {
            composer.end_idx + 1
        } else {
            composer.prompt_idx + 1
        }
    });
    let mut footer = raw_lines[footer_start..]
        .iter()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
        .rev();
    let last = footer.next();
    let previous = footer.next();
    let bordered_composer = composer.is_some_and(|composer| {
        composer.closed
            && composer
                .prompt_idx
                .checked_sub(1)
                .is_some_and(|idx| is_horizontal_rule_line(raw_lines[idx].trim()))
    });
    if let (true, Some(line), None) = (bordered_composer, last, previous) {
        let main_footer = line.starts_with("? for shortcuts")
            || line.split_once(" · ").is_some_and(|(mode, _)| {
                matches!(mode, "auto" | "plan" | "accept-edits" | "default")
            });
        if main_footer && !line.to_ascii_lowercase().contains("esc to stop") {
            return TerminalViewState::MainConversation;
        }
    }

    let navigation_visible = matches!((previous, last), (Some(count), Some(navigation))
        if count.starts_with('(') && count.contains(" of ") && count.ends_with(" lines)")
            && navigation.eq_ignore_ascii_case("↑/↓ navigate · esc back"));
    let exit_key = (navigation_visible && !stop_visible && !interrupt_visible)
        .then_some(SubagentExitKey::Escape);
    TerminalViewState::SubagentTranscript {
        indicator: "subagent details panel (main › header)",
        exit_key,
    }
}
