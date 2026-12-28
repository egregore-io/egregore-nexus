//! Headed TUI composer inspection, draft-preservation, and setup/dialog detection.
//!
//! Operates directly on `nexus_mux::MuxScreen` (`alacritty_terminal`) frames without
//! shelling out to external terminal multiplexers.

use nexus_mux::MuxScreen;

/// Primary prompt glyph rendered in the composer once interactive.
const CLAUDE_PROMPT_GLYPH: &str = "❯";
/// Trailing non-empty lines to scan for the prompt glyph. Post-compaction footers can leave
/// several status lines below the composer, so the tail must be wide enough to catch the live
/// input box without treating old scrollback as ready.
const PROMPT_SCAN_TAIL_LINES: usize = 12;
/// Collapse placeholder rendered for large pastes in the input box.
const PASTED_PLACEHOLDER_PREFIX: &str = "[Pasted text";

/// Result of inspecting a headed TUI composer for an active human draft.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ComposerDraftState {
    /// Composer prompt is rendered and empty (after stripping dim placeholder hints).
    Empty,
    /// Composer holds a complete, readable draft whose exact text can be saved and restored.
    Readable(String),
    /// Composer holds a draft or state that cannot be read with certainty (collapsed paste
    /// marker, missing bottom border with multi-line content, or unreadable screen state).
    Uncertain(String),
}

/// Detected quota or rate-limit prompt/screen on a headed TUI (T-1864).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuotaScreenHit {
    /// Machine-readable reason tag (`"quota_exhausted"` or `"rate_limited"`).
    pub reason: &'static str,
    /// Concise, sanitized reset time or retry window parsed from the screen when shown.
    pub reset_at: Option<String>,
}

/// What a headed composer shows after the driver's own paste.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComposerInk {
    /// No live composer is visible: a dialog or question covers it, or the screen is unreadable.
    Hidden,
    /// The composer is empty (including any queue-edit hint shown under a queued row).
    Empty,
    /// The composer holds ink.
    Ink,
    /// The full and dim-stripped captures disagree for now; read again.
    Unclear,
}

/// Prompt-readiness and draft-verification strategy for interactive TUIs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TuiSubmitStrategy {
    Claude,
    Antigravity,
}

impl TuiSubmitStrategy {
    pub(crate) fn mode_hint_row(self, screen: &MuxScreen) -> Option<u16> {
        match self {
            Self::Claude => claude_suggestion_hint_row(screen),
            Self::Antigravity => agy_mode_hint_row(screen),
        }
    }

    /// Structural evidence only. Never put composer contents in a delivery reason.
    pub fn prompt_diagnostic(self, pane: &str) -> &'static str {
        if pane.trim().is_empty() {
            return "empty_screen";
        }
        if self.prompt_rendered(pane) {
            return "rendered";
        }
        match self.locate_composer_region(pane) {
            None => "missing_composer_anchor",
            Some(region) if !region.closed => "open_or_clipped_composer",
            Some(region) if self == Self::Antigravity => agy_task_tray_below(pane, region.end_idx)
                .err()
                .unwrap_or("rendered"),
            Some(_) => "unrecognized_composer_tail",
        }
    }

    /// Whether the interactive composer prompt is rendered in the visible tail of `pane`.
    pub fn prompt_rendered(self, pane: &str) -> bool {
        match self {
            Self::Claude => claude_prompt_rendered(pane),
            Self::Antigravity => {
                let Some(composer) = self.locate_composer_region(pane) else {
                    return false;
                };
                // A long closed composer can extend beyond the usual prompt scan window;
                // anchor on its bottom edge when closed, or on the prompt row itself when open.
                let anchor_idx = if composer.closed {
                    composer.end_idx
                } else {
                    composer.prompt_idx
                };
                pane.lines()
                    .skip(anchor_idx + 1)
                    .filter(|line| !line.trim().is_empty())
                    .count()
                    < PROMPT_SCAN_TAIL_LINES
                    || (composer.closed && agy_task_tray_below(pane, composer.end_idx).is_ok())
            }
        }
    }

    /// Positive prompt or valid busy-queue readiness check (T-1864).
    ///
    /// Rejects any blocking dialog first, then requires positive evidence of either a rendered
    /// interactive composer or a valid Antigravity busy task tray (`esc to cancel` below a closed
    /// composer with bounded `● [HH:MM:SS]` task rows).
    pub fn prompt_or_busy_queue_ready(self, pane: &str) -> bool {
        if self.detect_quota_exhausted(pane).is_some() {
            return false;
        }
        if self.blocking_dialog(pane).is_some() {
            return false;
        }
        self.prompt_rendered(pane)
    }

    /// Inspect active footer rows strictly below a closed composer border for Claude's active-turn
    /// interrupt hint (`esc to interrupt`). Returns `Some(true)` while busy and `Some(false)` only
    /// when genuine Claude footer chrome is visibly painted without the hint. A missing, clipped
    /// or partially redrawn footer (or no closed composer) is `None`: absence of evidence is not
    /// idle evidence.
    pub fn claude_footer_shows_interrupt_hint(self, pane: &str) -> Option<bool> {
        if self != Self::Claude {
            return None;
        }
        let located = self.locate_composer_region(pane)?;
        if !located.closed {
            return None;
        }
        let lines: Vec<&str> = pane.lines().collect();
        let start = located.end_idx + 1;
        if start >= lines.len() {
            return None;
        }
        let limit = (start + 4).min(lines.len());
        let mut footer_witnessed = false;
        let mut clipped_busy_hint = false;
        for &line in &lines[start..limit] {
            if is_agy_pure_rule_border(line) {
                break;
            }
            if line
                .replace('\u{a0}', " ")
                .to_ascii_lowercase()
                .contains("esc to interrupt")
            {
                return Some(true);
            }
            clipped_busy_hint |= claude_footer_line_has_clipped_interrupt_hint(line);
            footer_witnessed |= claude_footer_line_matches(line);
        }
        (!clipped_busy_hint && footer_witnessed).then_some(false)
    }

    /// Inspect active UI chrome (composer placeholder / footer / top detail header, never
    /// scrollback/body text) to determine whether the terminal is showing the agent's main
    /// conversation or a subagent's transcript / details view.
    pub fn inspect_terminal_view(
        self,
        full_pane: &str,
        non_dim_pane: &str,
    ) -> crate::TerminalViewState {
        match self {
            Self::Claude => {
                let composer = self.locate_composer_region(full_pane);
                let composer_is_empty = composer.as_ref().is_some_and(|full| {
                    self.inspect_composer_draft(full_pane, non_dim_pane)
                        == ComposerDraftState::Empty
                        || is_composer_region_empty(&full.region)
                });
                crate::subagent_view::inspect_composer_footer_subagent_view(
                    full_pane,
                    composer.as_ref(),
                    composer_is_empty,
                )
            }
            Self::Antigravity => crate::subagent_view::inspect_breadcrumb_header_subagent_view(
                full_pane,
                self.locate_composer_region(full_pane).as_ref(),
            ),
        }
    }

    /// Detect an interactive operator-action screen (such as harness sign-in / OAuth login)
    /// blocking prompt readiness.
    ///
    /// Inspects `screen` ONLY when `!self.prompt_rendered(screen)` so normal conversation text
    /// mentioning "sign in" or "login" while the composer prompt is rendered never false-positives.
    pub fn detect_operator_action(self, screen: &str) -> Option<&'static str> {
        if self.prompt_rendered(screen) {
            return None;
        }
        detect_sign_in_screen(self, screen)
    }

    /// Detect a provider quota or rate-limit screen blocking this headed TUI (T-1864).
    ///
    /// Guards against false positives from normal chat scrollback mentioning "quota" or
    /// "rate limit" above a live interactive composer while catching both bare quota screens
    /// and boxed quota picker dialogs (e.g. agy's quota-limit prompt or Claude's usage-limit
    /// prompt) and extracting the reset time when shown.
    pub fn detect_quota_exhausted(self, screen: &str) -> Option<QuotaScreenHit> {
        let non_empty: Vec<&str> = screen
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        if non_empty.is_empty() {
            return None;
        }
        let tail_start = non_empty.len().saturating_sub(24);
        let tail = non_empty[tail_start..].join("\n");
        let tail_lower = tail.to_ascii_lowercase();

        // When a normal interactive composer is rendered with no blocking dialog, ignore
        // scrollback above it unless the active composer/dialog region itself IS a quota picker.
        if self.prompt_rendered(screen) && self.blocking_dialog(screen).is_none() {
            let located = self.locate_composer_region(screen);
            let region_is_quota_picker = located.as_ref().is_some_and(|loc| {
                let active_from = loc.prompt_idx.saturating_sub(4);
                let active_text: String = screen
                    .lines()
                    .skip(active_from)
                    .collect::<Vec<_>>()
                    .join("\n");
                let active_lower = active_text.to_ascii_lowercase();
                let region_lower = loc.region.to_ascii_lowercase();
                let looks_like_picker = region_lower.trim_start().starts_with("1.")
                    || region_lower.trim_start().starts_with("2.")
                    || active_lower.contains("switch model")
                    || active_lower.contains("switch to extra usage")
                    || active_lower.contains("stop and wait for limit")
                    || active_lower.contains("wait for quota")
                    || active_lower.contains("enter to select");
                looks_like_picker && matches_quota_screen_lower(self, &active_lower).is_some()
            });
            if !region_is_quota_picker {
                return None;
            }
        }

        let reason = matches_quota_screen_lower(self, &tail_lower)?;
        let reset_at = extract_quota_reset_hint(&tail);
        Some(QuotaScreenHit { reason, reset_at })
    }

    /// Whether the bottom composer currently contains non-empty draft text.
    ///
    /// Pass dim-stripped screen text (`ScreenModelBackend::non_dim_contents`) so dimmed
    /// placeholder hints are ignored while real typed drafts are preserved.
    pub fn has_human_draft(self, pane: &str) -> bool {
        self.locate_composer_region(pane).is_some_and(|located| {
            !is_composer_region_empty(&located.region)
                && !is_never_draft_hint_or_footer(
                    self,
                    &normalize_extracted_composer_draft(&located.region),
                )
        })
    }

    /// Inspect the bottom composer and classify it as empty, readable with certainty, or
    /// uncertain (collapsed paste, truncated/unbounded composer, or unreadable screen).
    pub fn inspect_composer_draft(self, full_pane: &str, non_dim_pane: &str) -> ComposerDraftState {
        let Some(full) = self.locate_composer_region(full_pane) else {
            return ComposerDraftState::Uncertain("composer prompt could not be located".into());
        };
        if let Some(reason) = uncertain_composer_marker(&full.region) {
            return ComposerDraftState::Uncertain(reason.to_string());
        }
        if full.overflowed {
            return ComposerDraftState::Uncertain(
                "composer draft appears truncated or scrolled".into(),
            );
        }
        if !panes_correspond_for_composer(full_pane, non_dim_pane, &full) {
            return ComposerDraftState::Uncertain(
                "full and dim-stripped screen captures diverged".into(),
            );
        }

        // Slice `non_dim_pane` at the exact live `prompt_idx` found in `full_pane` rather than
        // re-scanning with `rposition`. When the live prompt glyph (`>` / `❯`) is dimmed (SGR 2),
        // `DimMaskFilter` masks it to `' '`, and a fresh `rposition` would walk up into scrollback
        // and misread a previously submitted user message as a live draft.
        let (non_dim_region, non_dim_closed) = self.composer_region_from(
            non_dim_pane,
            full.prompt_idx,
            full.prompt_prefix_chars,
            full.end_idx,
        );
        if let Some(reason) = uncertain_composer_marker(&non_dim_region) {
            return ComposerDraftState::Uncertain(reason.to_string());
        }

        if is_composer_region_empty(&full.region) {
            return ComposerDraftState::Empty;
        }
        if is_composer_region_empty(&non_dim_region) {
            if is_empty_dim_or_queue_hint(self, full_pane, &full) {
                return ComposerDraftState::Empty;
            }
            return ComposerDraftState::Uncertain(
                "composer shows dim-only text that is not a known placeholder".into(),
            );
        }

        let has_extra_lines = non_dim_region.contains('\n');
        if has_extra_lines && (!full.closed || !non_dim_closed) {
            return ComposerDraftState::Uncertain(
                "composer bottom border missing; multi-line draft may be truncated or scrolled"
                    .into(),
            );
        }

        let draft = normalize_extracted_composer_draft(&non_dim_region);
        if draft.is_empty()
            || is_never_draft_hint_or_footer(self, &draft)
            || (self == Self::Claude
                && nexus_harness_claude::native::input_recovery::is_queue_edit_hint(
                    full_pane,
                    full.prompt_idx,
                    full.end_idx,
                ))
        {
            ComposerDraftState::Empty
        } else {
            ComposerDraftState::Readable(draft)
        }
    }

    /// Whether the live composer holds ONLY a single collapsed `[Pasted text #N +M lines]`
    /// placeholder with no extra text, closed composer borders, and coherent panes.
    pub fn is_sole_paste_placeholder(self, full_pane: &str, non_dim_pane: &str) -> bool {
        let Some(full) = self.locate_composer_region(full_pane) else {
            return false;
        };
        if !full.closed
            || full.overflowed
            || !panes_correspond_for_composer(full_pane, non_dim_pane, &full)
        {
            return false;
        }
        let (non_dim_region, non_dim_closed) = self.composer_region_from(
            non_dim_pane,
            full.prompt_idx,
            full.prompt_prefix_chars,
            full.end_idx,
        );
        if !non_dim_closed {
            return false;
        }
        let normalize_placeholder = |region: &str| {
            let trimmed = region
                .strip_prefix('\u{a0}')
                .or_else(|| region.strip_prefix(' '))
                .unwrap_or(region);
            sole_paste_placeholder(trimmed.trim())
        };
        normalize_placeholder(&full.region) && normalize_placeholder(&non_dim_region)
    }

    /// Whether the live composer contains a collapsed paste placeholder (even if accompanied by
    /// whitespace, multiple placeholders, or truncation markers).
    pub fn has_collapsed_paste_marker(self, full_pane: &str, non_dim_pane: &str) -> bool {
        let Some(full) = self.locate_composer_region(full_pane) else {
            return false;
        };
        if !panes_correspond_for_composer(full_pane, non_dim_pane, &full) {
            return false;
        }
        let (non_dim_region, _) = self.composer_region_from(
            non_dim_pane,
            full.prompt_idx,
            full.prompt_prefix_chars,
            full.end_idx,
        );
        let has_marker = |region: &str| {
            region.contains(PASTED_PLACEHOLDER_PREFIX)
                || region.contains("[Pasted ")
                || region.contains("[Pasted#")
        };
        has_marker(&full.region) || has_marker(&non_dim_region)
    }

    /// Measure current composer content `(lines, chars)` for clear-progress tracking.
    pub fn composer_content_metrics(self, full_pane: &str) -> Option<(usize, usize)> {
        let located = self.locate_composer_region(full_pane)?;
        let overflow_lines = if located.overflowed {
            full_pane
                .lines()
                .nth(located.prompt_idx.saturating_sub(1))
                .and_then(parse_overflow_more_count)
                .unwrap_or(0)
        } else {
            0
        };
        let trimmed_chars = located.region.trim().chars().count();
        let lines = if trimmed_chars == 0 && overflow_lines == 0 {
            0
        } else {
            overflow_lines + located.region.lines().count().max(1)
        };
        Some((lines, trimmed_chars))
    }

    /// A native dialog that owns the keyboard (a permission or question with numbered options,
    /// a selection list, an approval prompt), whether or not the hook-decision broker tracks it.
    /// No key may be written while one is visible. `pane` is the full visible screen.
    pub fn blocking_dialog(self, pane: &str) -> Option<&'static str> {
        match self {
            Self::Claude => nexus_harness_claude::native::input_recovery::blocking_dialog(pane),
            Self::Antigravity => {
                let lines: Vec<_> = pane.lines().collect();
                let Some(composer) = self.closed_composer(pane) else {
                    let tail = lines.len().saturating_sub(24);
                    return agy_dialog_marker(&lines[tail..].join("\n"));
                };
                // Dialog chrome can replace the input or appear beside a still-painted
                // composer. Exclude the editable text, and retain the chrome on a shared rule row.
                let above = &lines[..composer.prompt_idx];
                let start = above
                    .iter()
                    .rposition(|line| line.trim().is_empty())
                    .map_or(0, |row| row + 1)
                    .max(above.len().saturating_sub(PROMPT_SCAN_TAIL_LINES));
                agy_dialog_marker(&above[start..].join("\n")).or_else(|| {
                    let below = lines.get(composer.end_idx..).unwrap_or_default();
                    agy_dialog_marker(&below.join("\n"))
                })
            }
        }
    }

    pub(crate) fn composer_has_focus(self, screen: &MuxScreen) -> bool {
        if self == Self::Claude {
            // This composer uses its existing screen and key-fence checks.
            return true;
        }
        let pane = screen.full_text();
        let Some(composer) = self.closed_composer(&pane) else {
            return false;
        };
        if !self.prompt_rendered(&pane)
            || self.detect_operator_action(&pane).is_some()
            || self.blocking_dialog(&pane).is_some()
        {
            return false;
        }
        let (cols, rows) = screen.size();
        if !screen.cursor_visible() {
            // Ink/React TUIs hide the hardware cursor (?25l) and paint a software reverse-video
            // cursor inside the focused composer while repainting ticking timers/footers below it
            // (leaving the hidden hardware cursor parked outside the composer). Require a software
            // inverse-video cell inside the live composer region as positive focus evidence.
            let mut logical_row = 0usize;
            let mut logical_start = 0u16;
            for r in 0..rows {
                if (composer.prompt_idx..composer.end_idx).contains(&logical_row) {
                    for c in 0..cols {
                        if screen.cell_is_inverse(r, c) {
                            let logical_col =
                                usize::from(c) + usize::from(r - logical_start) * usize::from(cols);
                            if logical_row != composer.prompt_idx
                                || logical_col >= composer.prompt_prefix_chars
                            {
                                return true;
                            }
                        }
                    }
                }
                if !screen.row_wrapped(r) {
                    logical_row += 1;
                    logical_start = r + 1;
                }
            }
            return false;
        }
        // The screen text joins soft-wrapped rows. Locate the visible hardware cursor in that same view.
        let (row, col) = screen.cursor_position();
        let previous_rows = (0..row).filter(|&row| !screen.row_wrapped(row));
        let logical_start = previous_rows.clone().next_back().map_or(0, |row| row + 1);
        let logical_row = previous_rows.count();
        let logical_col =
            usize::from(col) + usize::from(row - logical_start) * usize::from(cols);
        (composer.prompt_idx..composer.end_idx).contains(&logical_row)
            && (logical_row != composer.prompt_idx || logical_col >= composer.prompt_prefix_chars)
    }

    /// After a width nudge, require both composer edges to reach the current right margin.
    /// Check physical rows so a soft-wrapped warning sharing the opening rule is preserved.
    pub(crate) fn has_full_width_composer(self, screen: &MuxScreen) -> bool {
        let (cols, rows) = screen.size();
        let Some(last_col) = cols.checked_sub(1) else {
            return false;
        };
        let pane = screen.full_text();
        let Some(composer) = self.closed_composer(&pane) else {
            return false;
        };
        let Some(opening_idx) = composer.prompt_idx.checked_sub(1) else {
            return false;
        };
        let lines: Vec<_> = pane.lines().collect();
        let opening = lines[opening_idx];
        let prompt = lines[composer.prompt_idx];
        let closing = lines[composer.end_idx];
        let pure_rule_borders = matches!(self, Self::Claude);
        let has_borders = if pure_rule_borders {
            let opening_ok = if composer.overflowed {
                is_overflow_top_border(opening)
            } else {
                prompt.starts_with(CLAUDE_PROMPT_GLYPH)
                    && opening.starts_with("───")
                    && nexus_harness_claude::native::input_recovery::is_composer_top_border(opening)
            };
            opening_ok && closing.starts_with("────────") && closing.chars().all(|ch| ch == '─')
        } else {
            true // The locator verifies the opening rule and prompt.
        };
        if !has_borders
            || (lines[composer.end_idx + 1..]
                .iter()
                .filter(|line| !line.trim().is_empty())
                .count()
                >= PROMPT_SCAN_TAIL_LINES
                && !(self == Self::Antigravity
                    && agy_task_tray_below(&pane, composer.end_idx).is_ok()))
        {
            return false;
        }
        let end_rows = logical_line_end_rows(screen, rows, cols);
        let Some(&opening_row) = end_rows.get(opening_idx) else {
            return false;
        };
        let Some(&closing_row) = end_rows.get(composer.end_idx) else {
            return false;
        };
        if closing_row > 0 && screen.row_wrapped(closing_row - 1) {
            return false;
        }
        if pure_rule_borders && opening_row > 0 && screen.row_wrapped(opening_row - 1) {
            return false;
        }
        let opening_reaches_margin = screen.cell_char(opening_row, last_col) == Some('─');
        let closing_reaches_margin = screen.cell_char(closing_row, last_col).is_some_and(|ch| {
            if pure_rule_borders {
                ch == '─'
            } else {
                !ch.is_whitespace()
            }
        });
        opening_reaches_margin && closing_reaches_margin
    }

    /// What the live composer shows after our own paste. The caller saw it empty before the
    /// paste and no real keystroke has arrived since, so any ink in it is that paste, however
    /// the TUI renders it: inline, as one or several `[Pasted text #N ...]` placeholders,
    /// placeholder plus inline text, partially or scrolled.
    pub fn composer_ink(self, full_pane: &str, non_dim_pane: &str) -> ComposerInk {
        if self.blocking_dialog(full_pane).is_some() || !self.prompt_rendered(full_pane) {
            return ComposerInk::Hidden;
        }
        let Some(full) = self.locate_composer_region(full_pane) else {
            return ComposerInk::Hidden;
        };
        // Fixed-border composers always render a bottom rule; an unclosed region means there
        // is no live composer. Scrolling composers may push the bottom rule off-screen.
        if self == Self::Claude && !full.closed {
            return ComposerInk::Hidden;
        }
        if uncertain_composer_marker(&full.region).is_some() {
            return ComposerInk::Ink;
        }
        if is_composer_region_empty(&full.region) {
            return ComposerInk::Empty;
        }
        if !panes_correspond_for_composer(full_pane, non_dim_pane, &full) {
            return ComposerInk::Unclear;
        }
        let (non_dim_region, _) = self.composer_region_from(
            non_dim_pane,
            full.prompt_idx,
            full.prompt_prefix_chars,
            full.end_idx,
        );
        if uncertain_composer_marker(&non_dim_region).is_some() {
            return ComposerInk::Ink;
        }
        if is_composer_region_empty(&non_dim_region) {
            if is_empty_dim_or_queue_hint(self, full_pane, &full) {
                return ComposerInk::Empty;
            }
            return ComposerInk::Unclear;
        }
        ComposerInk::Ink
    }

    /// What the live composer shows after our own paste of `written`.
    ///
    /// Same contract as [`Self::composer_ink`], except that an unmasked default-foreground
    /// placeholder or footer string is still treated as `ComposerInk::Empty` when it does NOT
    /// match `written` (or an owned residual subset/line/prefix/suffix of `written`), while an
    /// authored `written` payload — including partial line-oriented cleanup residuals left on
    /// screen — whose literal text matches a known mode hint or footer chrome string is preserved
    /// as `ComposerInk::Ink` (T-665).
    pub fn composer_ink_for_paste(
        self,
        full_pane: &str,
        non_dim_pane: &str,
        written: &str,
    ) -> ComposerInk {
        let ink = self.composer_ink(full_pane, non_dim_pane);
        if ink != ComposerInk::Ink {
            // T-1298: On a narrow or short Claude viewport, a multi-line paste can push
            // Claude's bottom composer rule off-screen (`!full.closed`), causing `composer_ink`
            // to return `Hidden`. When no blocking dialog is open, the prompt is rendered, and
            // our own paste (or a paste placeholder) is visibly painted in the unclosed
            // composer region, recognize it as `ComposerInk::Ink` so Enter can be submitted.
            if self == Self::Claude
                && ink == ComposerInk::Hidden
                && self.blocking_dialog(full_pane).is_none()
                && self.prompt_rendered(full_pane)
            {
                if let Some(full) = self.locate_composer_region(full_pane) {
                    if !full.closed && panes_correspond_for_composer(full_pane, non_dim_pane, &full)
                    {
                        let (non_dim_region, _) = self.composer_region_from(
                            non_dim_pane,
                            full.prompt_idx,
                            full.prompt_prefix_chars,
                            full.end_idx,
                        );
                        if uncertain_composer_marker(&non_dim_region).is_some() {
                            return ComposerInk::Ink;
                        }
                        let rendered = normalize_extracted_composer_draft(&non_dim_region);
                        if !rendered.is_empty()
                            && composer_text_matches_written(&rendered, written)
                        {
                            return ComposerInk::Ink;
                        }
                    }
                }
            }
            return ink;
        }
        let Some(full) = self.locate_composer_region(full_pane) else {
            return ComposerInk::Hidden;
        };
        if uncertain_composer_marker(&full.region).is_some() {
            return ComposerInk::Ink;
        }
        let (non_dim_region, _) = self.composer_region_from(
            non_dim_pane,
            full.prompt_idx,
            full.prompt_prefix_chars,
            full.end_idx,
        );
        if uncertain_composer_marker(&non_dim_region).is_some() {
            return ComposerInk::Ink;
        }
        let rendered = normalize_extracted_composer_draft(&non_dim_region);
        let is_claude_queue_hint = self == Self::Claude
            && nexus_harness_claude::native::input_recovery::is_queue_edit_hint(
                full_pane,
                full.prompt_idx,
                full.end_idx,
            );
        if (is_never_draft_hint_or_footer(self, &rendered) || is_claude_queue_hint)
            && !composer_text_matches_written(&rendered, written)
        {
            return ComposerInk::Empty;
        }
        ComposerInk::Ink
    }

    /// Whether the live composer holds exactly `written`, compared without whitespace so the
    /// TUI's soft wrapping is no difference, or one sole collapsed paste placeholder. This is
    /// only what the screen shows; ownership is the caller's: it saw the composer empty before
    /// its own paste and no keystroke has arrived since.
    pub fn composer_holds_paste(self, pane: &str, written: &str) -> bool {
        let Some(located) = self.locate_composer_region(pane) else {
            return false;
        };
        if !located.closed {
            return false;
        }
        let rendered = located.region.replace('\u{a0}', " ");
        let rendered = rendered.trim();
        if sole_paste_placeholder(rendered) {
            return true;
        }
        let ink = |text: &str| {
            text.chars()
                .filter(|ch| !ch.is_whitespace())
                .collect::<String>()
        };
        let written = ink(written);
        if located.overflowed {
            let shown = ink(rendered);
            return !written.is_empty() && !shown.is_empty() && written.ends_with(&shown);
        }
        !written.is_empty() && ink(rendered) == written
    }

    /// Whether our paste of `written` is still in the live composer after the operator typed
    /// into it: a collapsed `[Pasted text #N ...]` placeholder, our whole text (compared without
    /// whitespace, so soft wrapping is no difference) followed by theirs, or, only in a composer
    /// scrolled past the screen (no bottom border), our first and last nonblank lines both still
    /// there. False when the composer cannot be located or our text was removed or altered.
    pub fn composer_keeps_paste(self, pane: &str, written: &str) -> bool {
        let Some(located) = self.locate_composer_region(pane) else {
            return false;
        };
        let region = located.region.replace('\u{a0}', " ");
        if region.contains("[Pasted text #") {
            return true;
        }
        let ink = |text: &str| {
            text.chars()
                .filter(|ch| !ch.is_whitespace())
                .collect::<String>()
        };
        let ours = ink(written);
        if ours.is_empty() {
            return false;
        }
        let shown = ink(&region);
        if shown.starts_with(&ours) {
            return true;
        }
        if located.overflowed {
            let last = written.lines().map(ink).rfind(|line| !line.is_empty());
            return last.is_some_and(|line| shown.contains(&line));
        }
        if located.closed {
            return false;
        }
        let lines: Vec<String> = written
            .lines()
            .map(ink)
            .filter(|line| !line.is_empty())
            .collect();
        match (lines.first(), lines.last()) {
            (Some(first), Some(last)) => shown.contains(first) && shown.contains(last),
            _ => false,
        }
    }

    /// Whether the live composer shows `written` anywhere in it (compared without whitespace) or
    /// a collapsed `[Pasted text #N ...]` placeholder that may stand for it. Only what the screen
    /// shows, never who put it there.
    pub fn composer_shows_text(self, pane: &str, written: &str) -> bool {
        let Some(located) = self.locate_composer_region(pane) else {
            return false;
        };
        let region = located.region.replace('\u{a0}', " ");
        if region.contains("[Pasted text #") {
            return true;
        }
        let ink = |text: &str| {
            text.chars()
                .filter(|ch| !ch.is_whitespace())
                .collect::<String>()
        };
        let ours = ink(written);
        !ours.is_empty() && ink(&region).contains(&ours)
    }

    /// Whether the bottom composer currently shows our pasted turn (matching either a large-paste
    /// placeholder or the normalized leading/trailing needle of the text we pasted).
    pub fn contains_pasted_draft(self, pane: &str, first: &str, last: &str) -> bool {
        let Some(located) = self.locate_composer_region(pane) else {
            return false;
        };
        let region = located.region;
        if region.contains(PASTED_PLACEHOLDER_PREFIX) || region.contains("[Pasted") {
            return true;
        }
        (!first.is_empty() && region.contains(first)) || (!last.is_empty() && region.contains(last))
    }

    /// A complete current composer containing exactly the writer's text, or one sole native
    /// paste placeholder. This is only a view fingerprint: ownership also requires a witnessed
    /// empty-to-paste transition, unchanged input generation and the captured native owner.
    /// Never use the permissive prefix/placeholder matcher above as recovery authority.
    pub fn owned_bus_paste(
        self,
        view: &crate::bus_paste::PasteView,
        written: &str,
    ) -> Option<String> {
        let observed = self.observe_owned_bus_paste(view, written)?;
        observed.initial_enter_ready.then_some(observed.fingerprint)
    }

    /// Revalidate the exact owned draft for the delayed Enter.
    pub fn owned_bus_paste_for_recovery(
        self,
        view: &crate::bus_paste::PasteView,
        written: &str,
    ) -> Option<String> {
        self.observe_owned_bus_paste(view, written)
            .map(|observed| observed.fingerprint)
    }

    /// Sample ownership and the state of the advisory expansion hint together.
    pub fn observe_owned_bus_paste(
        self,
        view: &crate::bus_paste::PasteView,
        written: &str,
    ) -> Option<crate::bus_paste::OwnedBusPaste> {
        let pane = &view.full;
        if !view.output_coherent || !self.prompt_rendered(pane) || written.is_empty() {
            return None;
        }
        let located = self.locate_composer_region(pane)?;
        if !located.closed || located.prompt_idx >= located.end_idx {
            return None;
        }
        if (view.cursor_row as usize) < located.prompt_idx
            || (view.cursor_row as usize) >= located.end_idx
        {
            return None;
        }
        let mut lines: Vec<_> = pane.lines().collect();
        let prompt = lines.get(located.prompt_idx)?.trim_start();
        let open = (0..located.prompt_idx)
            .rev()
            .find(|idx| !lines[*idx].trim().is_empty())?;
        let border = lines[open].trim();
        let bordered_prompt = match self {
            Self::Antigravity => is_caret_prompt_line(prompt) && agy_opening_rule(border),
            Self::Claude => {
                prompt.starts_with(CLAUDE_PROMPT_GLYPH)
                    && nexus_harness_claude::native::input_recovery::is_composer_top_border(border)
            }
        };
        if !bordered_prompt {
            return None;
        }
        // An old composer can survive a partial modal redraw. Reject known blocking chrome
        // outside the owned input, even if its old cursor/text still look plausible. Ambiguous
        // historical blocking text deliberately refuses recovery rather than risking a key.
        let has_native_wait_chrome = self == Self::Claude;
        let background_status = has_native_wait_chrome
            .then(|| (0..open).rev().find(|&idx| !lines[idx].trim().is_empty()))
            .flatten()
            .filter(|&idx| {
                nexus_harness_claude::native::input_recovery::is_background_wait_status(lines[idx])
            });
        let hint = has_native_wait_chrome
            .then(|| {
                (located.end_idx + 1..lines.len())
                    .find(|&idx| lines[idx].trim() == "paste again to expand")
            })
            .flatten();
        let outside = lines
            .iter()
            .enumerate()
            .filter(|(idx, _)| (*idx < open || *idx > located.end_idx) && Some(*idx) != hint)
            .map(|(_, line)| *line)
            .collect::<Vec<_>>()
            .join("\n");
        let lower = outside.to_ascii_lowercase();
        if has_native_wait_chrome
            && nexus_harness_claude::native::input_recovery::blocks_owned_paste_recovery(&outside)
        {
            return None;
        }
        if detect_sign_in_screen(self, &outside).is_some()
            || [
                "needs approval for",
                "requesting permission for:",
                "run this command?",
                "requires approval",
                "waiting for approval",
                "approval required",
                "permission request",
                "do you want to proceed?",
                "ctrl+k approve",
                "compacting conversation",
                "compacting context",
            ]
            .iter()
            .any(|text| lower.contains(text))
        {
            return None;
        }
        // Current native input chrome uses one NBSP after the glyph. Preserve payload spaces;
        // normalize only that single glyph separator. The full fingerprint below remains exact.
        let region = located
            .region
            .strip_prefix('\u{a0}')
            .map(|tail| format!(" {tail}"))
            .unwrap_or_else(|| located.region.clone());
        let rendered = normalize_extracted_composer_draft(&region);
        let normalized = written.replace("\r\n", "\n").replace('\r', "\n");
        let exact = rendered == normalized.trim_end_matches('\n');
        // TUIs paint a trailing blank cursor cell after a collapsed paste. Only one complete
        // placeholder may occupy the region; whitespace is retained in the immutable witness.
        let placeholder = sole_paste_placeholder(rendered.trim());
        if !exact && !placeholder {
            return None;
        }
        // Preserve the complete visible frame, including chrome above the composer. A new
        // unknown dialog or subagent card must not inherit the old root's key authority merely
        // because it left that composer intact. This deliberately refuses unrelated redraws too.
        if let Some(idx) = background_status {
            lines[idx] = "Waiting for background agents to finish";
            let mut task_rows = false;
            for line in &mut lines[located.end_idx + 1..] {
                if line.trim() == "● main" {
                    task_rows = true;
                } else if task_rows {
                    let Some(task) =
                        nexus_harness_claude::native::input_recovery::background_task_without_elapsed(line)
                    else { break };
                    *line = task;
                }
            }
        }
        // The native composer paints the expansion hint and its non-interactive mode/shortcut
        // advice in the same footer row. Preserve that row's position.
        let footer = located.end_idx + 1;
        if (hint == Some(footer))
            || (has_native_wait_chrome
                && lines.get(footer).is_some_and(|line| {
                    nexus_harness_claude::native::input_recovery::is_permission_mode_advice(line)
                }))
        {
            lines[footer] = "";
        }
        let fingerprint = if has_native_wait_chrome {
            lines.join("\n").trim_end_matches('\n').to_owned()
        } else {
            pane.clone()
        };
        Some(crate::bus_paste::OwnedBusPaste {
            fingerprint,
            initial_enter_ready: hint.is_none(),
        })
    }

    fn closed_composer(self, pane: &str) -> Option<LocatedComposerRegion> {
        self.locate_composer_region(pane)
            .filter(|composer| composer.closed)
    }

    fn locate_composer_region(self, pane: &str) -> Option<LocatedComposerRegion> {
        let lines: Vec<&str> = pane.lines().collect();
        let (prompt_idx, prompt_prefix_chars, first_tail, overflowed) = match self {
            Self::Claude => {
                // The live composer's prompt row: the last row that starts with the glyph directly
                // under a rule, or an overflowed top border hiding the prompt row. Continuation
                // rows may quote `❯` (a paste of a terminal screen); they are composer text, not
                // another prompt row.
                let normal = (1..lines.len()).rev().find(|&idx| {
                    lines[idx].starts_with(CLAUDE_PROMPT_GLYPH)
                        && is_horizontal_rule_line(lines[idx - 1])
                });
                let overflow = locate_overflow_composer(&lines);
                match (normal, overflow) {
                    (Some(n_idx), Some((o_top, _))) if o_top > n_idx => {
                        (o_top + 1, 0, lines[o_top + 1], true)
                    }
                    (None, Some((o_top, _))) => (o_top + 1, 0, lines[o_top + 1], true),
                    (Some(idx), _) => {
                        let tail = &lines[idx][CLAUDE_PROMPT_GLYPH.len()..];
                        (idx, 1, tail, false)
                    }
                    (None, None) => {
                        let idx = lines
                            .iter()
                            .rposition(|l| l.contains(CLAUDE_PROMPT_GLYPH))?;
                        let (before, tail) = lines[idx].rsplit_once(CLAUDE_PROMPT_GLYPH)?;
                        (idx, before.chars().count() + 1, tail, false)
                    }
                }
            }
            Self::Antigravity => {
                let idx = (1..lines.len()).rev().find(|&idx| {
                    is_caret_prompt_line(lines[idx]) && agy_opening_rule(lines[idx - 1])
                })?;
                let trimmed = lines[idx].trim_start();
                let leading_ws_chars = lines[idx].chars().count() - trimmed.chars().count();
                let tail = trimmed.strip_prefix('>').unwrap_or("");
                (idx, leading_ws_chars + 1, tail, false)
            }
        };
        let mut region = String::from(first_tail);
        let mut found_closing_border = false;
        let mut end_idx = lines.len();
        for (offset, line) in lines[prompt_idx + 1..].iter().enumerate() {
            if self.closing_rule(line) {
                found_closing_border = true;
                end_idx = prompt_idx + 1 + offset;
                break;
            }
            region.push('\n');
            region.push_str(line);
        }
        Some(LocatedComposerRegion {
            prompt_idx,
            prompt_prefix_chars,
            end_idx,
            region,
            closed: found_closing_border,
            overflowed,
        })
    }

    fn closing_rule(self, line: &str) -> bool {
        match self {
            Self::Claude => is_horizontal_rule_line(line),
            Self::Antigravity => line.starts_with("────────"),
        }
    }

    fn composer_region_from(
        self,
        pane: &str,
        prompt_idx: usize,
        prompt_prefix_chars: usize,
        max_end_idx: usize,
    ) -> (String, bool) {
        let lines: Vec<&str> = pane.lines().collect();
        let first_tail = match lines.get(prompt_idx) {
            None => "",
            Some(line) => match self {
                Self::Claude => {
                    if prompt_prefix_chars == 0 {
                        line
                    } else if let Some(tail) = line.strip_prefix(CLAUDE_PROMPT_GLYPH) {
                        tail
                    } else if let Some((_, tail)) = line.rsplit_once(CLAUDE_PROMPT_GLYPH) {
                        tail
                    } else {
                        slice_after_char_col(line, prompt_prefix_chars)
                    }
                }
                Self::Antigravity => {
                    if is_caret_prompt_line(line) {
                        line.trim_start().strip_prefix('>').unwrap_or("")
                    } else {
                        slice_after_char_col(line, prompt_prefix_chars)
                    }
                }
            },
        };
        let mut region = String::from(first_tail);
        let mut found_closing_border = false;
        if prompt_idx + 1 < lines.len() {
            let scan_end = max_end_idx.min(lines.len());
            for line in &lines[prompt_idx + 1..scan_end] {
                if self.closing_rule(line) {
                    found_closing_border = true;
                    break;
                }
                region.push('\n');
                region.push_str(line);
            }
            if !found_closing_border
                && lines
                    .get(max_end_idx)
                    .is_some_and(|line| self.closing_rule(line))
            {
                found_closing_border = true;
            }
        }
        (region, found_closing_border)
    }
}

fn logical_line_end_rows(screen: &MuxScreen, rows: u16, _cols: u16) -> Vec<u16> {
    let mut end_rows = Vec::with_capacity(usize::from(rows));
    let mut wrapping = false;
    for row in 0..rows {
        let has_contents = !screen.row_text(row).is_empty();
        if !has_contents && wrapping {
            end_rows.push(row - 1);
        }
        let row_wrapped = screen.row_wrapped(row);
        if !row_wrapped {
            end_rows.push(row);
        }
        wrapping = row_wrapped;
    }
    if wrapping && rows > 0 {
        end_rows.push(rows - 1);
    }
    end_rows
}

fn sole_paste_placeholder(text: &str) -> bool {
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

pub(crate) struct LocatedComposerRegion {
    pub(crate) prompt_idx: usize,
    pub(crate) prompt_prefix_chars: usize,
    pub(crate) end_idx: usize,
    pub(crate) region: String,
    pub(crate) closed: bool,
    overflowed: bool,
}

fn panes_correspond_for_composer(
    full_pane: &str,
    non_dim_pane: &str,
    full: &LocatedComposerRegion,
) -> bool {
    let full_lines: Vec<&str> = full_pane.lines().collect();
    let non_dim_lines: Vec<&str> = non_dim_pane.lines().collect();

    if non_dim_pane.trim().is_empty() {
        return false;
    }

    if non_dim_lines
        .iter()
        .skip(full_lines.len())
        .any(|line| !line.trim().is_empty())
    {
        return false;
    }

    if full.closed
        && !non_dim_lines
            .get(full.end_idx)
            .is_some_and(|line| is_horizontal_rule_line(line))
    {
        return false;
    }

    for (idx, full_line) in full_lines.iter().enumerate() {
        let nd_line = non_dim_lines.get(idx).copied().unwrap_or("");
        if is_horizontal_rule_line(full_line) && !is_horizontal_rule_line(nd_line) {
            return false;
        }
        if is_overflow_top_border(full_line) && nd_line.chars().filter(|&ch| ch == '─').count() < 6
        {
            return false;
        }
        if !is_non_ws_subsequence(nd_line, full_line) {
            return false;
        }
    }

    true
}

fn is_non_ws_subsequence(needle: &str, haystack: &str) -> bool {
    let mut hay = haystack.chars().filter(|ch| !ch.is_whitespace());
    for ch in needle.chars().filter(|ch| !ch.is_whitespace()) {
        if !hay.any(|h| h == ch) {
            return false;
        }
    }
    true
}

fn slice_after_char_col(line: &str, col: usize) -> &str {
    match line.char_indices().nth(col) {
        Some((byte_idx, _)) => &line[byte_idx..],
        None => "",
    }
}

fn is_composer_region_empty(region: &str) -> bool {
    region.trim().is_empty()
}

fn uncertain_composer_marker(region: &str) -> Option<&'static str> {
    if region.contains('\u{fffd}') {
        return Some("composer contains unreadable replacement characters");
    }
    if region.contains(PASTED_PLACEHOLDER_PREFIX)
        || region.contains("[Pasted ")
        || region.contains("[Pasted#")
        || region.contains("[Image #")
        || region.contains("[Attachment")
    {
        return Some("composer contains a collapsed paste or attachment placeholder");
    }
    let lower = region.to_ascii_lowercase();
    if lower.contains("lines hidden") || lower.contains("more lines") || lower.contains("... (+") {
        return Some("composer draft appears truncated or scrolled");
    }
    None
}

fn normalize_extracted_composer_draft(region: &str) -> String {
    let mut lines: Vec<&str> = region.split('\n').collect();
    if let Some(first) = lines.first_mut() {
        *first = first.strip_prefix(' ').unwrap_or(first);
    }
    while lines.last().is_some_and(|line| line.is_empty()) {
        lines.pop();
    }
    lines.join("\n")
}


fn is_menu_option_rest(rest: &str) -> bool {
    let rest = rest.trim_start_matches([' ', '\u{a0}']);
    if rest.starts_with(['✔', '✓', '●', '○', '◉', '☐', '☑']) {
        return true;
    }
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    (1..=2).contains(&digits) && rest[digits..].starts_with(". ")
}

fn is_claude_menu_cursor_line(line: &str) -> bool {
    let trimmed = line.trim_matches([' ', '\u{a0}', '│']);
    let Some(rest) = trimmed.strip_prefix(CLAUDE_PROMPT_GLYPH) else {
        return false;
    };
    is_menu_option_rest(rest)
}

fn footer_shows_not_logged_in(lines: &[&str]) -> bool {
    lines.iter().any(|line| {
        let lower = line.to_ascii_lowercase();
        lower.contains("not logged in") || lower.contains("please run /login")
    })
}

fn parse_overflow_more_count(line: &str) -> Option<usize> {
    let trimmed = line.trim();
    if !trimmed.starts_with("───")
        || !trimmed.ends_with("───")
        || trimmed.chars().filter(|&ch| ch == '─').count() < 6
    {
        return None;
    }
    let inner = trimmed.trim_matches('─').trim();
    let after_arrow = inner.strip_prefix('↑')?;
    if !after_arrow.starts_with(char::is_whitespace) {
        return None;
    }
    let after_ws = after_arrow.trim_start();
    let digits = after_ws.bytes().take_while(u8::is_ascii_digit).count();
    if digits > 0 && &after_ws[digits..] == " more" {
        after_ws[..digits].parse::<usize>().ok()
    } else {
        None
    }
}

fn is_overflow_top_border(line: &str) -> bool {
    parse_overflow_more_count(line).is_some()
}

fn locate_overflow_composer(lines: &[&str]) -> Option<(usize, usize)> {
    for top_idx in (0..lines.len()).rev() {
        if !is_overflow_top_border(lines[top_idx]) {
            continue;
        }
        let end_idx = lines[top_idx + 1..]
            .iter()
            .position(|line| is_horizontal_rule_line(line))
            .map(|offset| top_idx + 1 + offset)?;
        if end_idx <= top_idx + 1 {
            continue;
        }
        let footer = &lines[end_idx + 1..];
        if footer_shows_not_logged_in(footer)
            || footer.iter().filter(|l| !l.trim().is_empty()).count() >= PROMPT_SCAN_TAIL_LINES
        {
            continue;
        }
        return Some((top_idx, end_idx));
    }
    None
}

/// Whether the glyph-prompt input box is rendered in the tail of `pane`.
fn claude_prompt_rendered(pane: &str) -> bool {
    let lines: Vec<&str> = pane.lines().collect();

    // 1. Live bordered composer: `❯` directly under a horizontal rule `────`, or an overflowed
    //    top border (`─── ↑ N more ───`) with a closing rule and short footer.
    let normal = (1..lines.len()).rev().find(|&idx| {
        lines[idx].starts_with(CLAUDE_PROMPT_GLYPH) && is_horizontal_rule_line(lines[idx - 1])
    });
    let overflow = locate_overflow_composer(&lines);
    match (normal, overflow) {
        (Some(n_idx), Some((_, o_end))) if o_end > n_idx => return true,
        (None, Some(_)) => return true,
        (Some(prompt_idx), _) => {
            let end_idx = lines[prompt_idx + 1..]
                .iter()
                .position(|line| is_horizontal_rule_line(line))
                .map(|offset| prompt_idx + 1 + offset);
            let anchor = end_idx.unwrap_or(prompt_idx);
            let footer = &lines[anchor + 1..];
            if footer_shows_not_logged_in(footer) {
                return false;
            }
            return footer.iter().filter(|line| !line.trim().is_empty()).count()
                < PROMPT_SCAN_TAIL_LINES;
        }
        (None, None) => {}
    }

    // 2. Borderless synthetic `❯ ` prompt fixtures (must NOT match onboarding/menu cursors or
    //    unauthenticated footers).
    let non_empty: Vec<(usize, &str)> = lines
        .iter()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(idx, line)| (idx, *line))
        .collect();
    let start = non_empty.len().saturating_sub(PROMPT_SCAN_TAIL_LINES);
    let Some(&(prompt_idx, prompt_line)) = non_empty[start..]
        .iter()
        .rev()
        .find(|(_, line)| line.contains(CLAUDE_PROMPT_GLYPH))
    else {
        return false;
    };
    if is_claude_menu_cursor_line(prompt_line) {
        return false;
    }
    if footer_shows_not_logged_in(&lines[prompt_idx + 1..]) {
        return false;
    }
    let after_glyph = prompt_line
        .rsplit_once(CLAUDE_PROMPT_GLYPH)
        .map(|(_, tail)| tail.trim())
        .unwrap_or("");
    if !after_glyph.is_empty()
        && (nexus_harness_claude::native::input_recovery::has_onboarding_chrome(pane)
            || lines[prompt_idx + 1..]
                .iter()
                .any(|line| nexus_harness_claude::native::input_recovery::has_dialog_hint(line)))
    {
        return false;
    }
    true
}

pub(crate) fn is_horizontal_rule_line(line: &str) -> bool {
    line.chars().filter(|ch| *ch == '─').count() >= 8
}

fn is_caret_prompt_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    trimmed == ">" || trimmed.starts_with("> ") || trimmed.starts_with(">\u{a0}")
}

fn agy_footer_prefix(footer: &str) -> bool {
    footer.starts_with("? for shortcuts") || footer.starts_with("esc to cancel")
}

fn agy_prompt_span_above(screen: &MuxScreen, border: u16) -> Option<u16> {
    let mut prompt_row = border.checked_sub(1)?;
    while prompt_row > 0 && screen.row_wrapped(prompt_row - 1) {
        prompt_row -= 1;
    }
    if prompt_row == 0
        || !is_caret_prompt_line(&screen.row_text(prompt_row))
        || !agy_opening_rule(&screen.row_text(prompt_row - 1))
    {
        return None;
    }
    Some(prompt_row)
}

fn is_agy_pure_rule_border(line: &str) -> bool {
    let trimmed = line.trim_end();
    trimmed.starts_with("────────") && trimmed.chars().all(|ch| ch == '─')
}

// A long task tray can outlive the active turn. Both states need an anchored
// footer and a bounded set of timestamped rows. Log structural labels only.
const AGY_MAX_TASK_ROWS: usize = 32;

fn agy_task_tray_below(pane: &str, bottom: usize) -> Result<(), &'static str> {
    let tail: Vec<_> = pane.trim_end().lines().skip(bottom + 1).collect();
    let (footer, above) = tail.split_last().ok_or("agy_missing_footer")?;
    let (divider, tasks) = above.split_last().ok_or("agy_missing_divider")?;
    let footer = footer.trim_start();
    if !agy_footer_prefix(footer) {
        return Err("agy_unknown_footer");
    }
    if !is_agy_pure_rule_border(divider) {
        return Err("agy_missing_divider");
    }
    if tasks.len() > AGY_MAX_TASK_ROWS {
        return Err("agy_tray_over_limit");
    }
    if !agy_task_rows(tasks) {
        return Err("agy_unrecognized_task_rows");
    }
    if agy_dialog_marker(&tail.join("\n")).is_some() {
        return Err("agy_dialog_visible");
    }
    if footer.starts_with("? for shortcuts")
        && !footer.ends_with(&format!(" {} task(s) · /tasks", tasks.len()))
    {
        return Err("agy_shortcuts_task_count_unverified");
    }
    Ok(())
}

fn agy_task_rows<S: AsRef<str>>(rows: &[S]) -> bool {
    (1..=AGY_MAX_TASK_ROWS).contains(&rows.len())
        && rows.iter().all(|row| {
            let Some(time) = row.as_ref().trim_start().strip_prefix("● [") else {
                return false;
            };
            time.as_bytes().get(..10).is_some_and(|prefix| {
                prefix.iter().enumerate().all(|(i, byte)| match i {
                    2 | 5 => *byte == b':',
                    8 => *byte == b']',
                    9 => *byte == b' ',
                    _ => byte.is_ascii_digit(),
                })
            })
        })
}

fn is_valid_agy_tray<S: AsRef<str>>(tray_lines: &[S]) -> bool {
    if !(1..PROMPT_SCAN_TAIL_LINES).contains(&tray_lines.len()) && !agy_task_rows(tray_lines) {
        return false;
    }
    if tray_lines
        .iter()
        .any(|line| is_caret_prompt_line(line.as_ref()))
    {
        return false;
    }
    let tray = tray_lines
        .iter()
        .map(AsRef::as_ref)
        .collect::<Vec<_>>()
        .join("\n");
    !tray.trim().is_empty() && agy_dialog_marker(&tray).is_none()
}

fn agy_composer_hint_span(
    screen: &MuxScreen,
    last_border: u16,
    is_border: &impl Fn(String) -> bool,
) -> Option<(u16, u16)> {
    if let Some(prompt_row) = agy_prompt_span_above(screen, last_border) {
        return Some((prompt_row, last_border));
    }
    let prev_border = (0..last_border).rfind(|r| is_border(screen.row_text(*r)))?;
    let tray_rows = usize::from(last_border - prev_border - 1);
    if !(1..=AGY_MAX_TASK_ROWS).contains(&tray_rows) {
        return None;
    }
    let mut tray_lines = Vec::with_capacity(tray_rows);
    for r in (prev_border + 1)..last_border {
        tray_lines.push(screen.row_text(r));
    }
    if !is_valid_agy_tray(&tray_lines) {
        return None;
    }
    let prompt_row = agy_prompt_span_above(screen, prev_border)?;
    Some((prompt_row, prev_border))
}

const AGY_MODE_HINTS: [&str; 4] = [
    "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)",
    "Plan mode: research & plan only (shift+tab to cycle)",
    "Accept-edits mode: file edits auto-approved (shift+tab to cycle)",
    "Ask mode: ask before edits & commands (shift+tab to cycle)",
];

fn collapse_hint_whitespace(text: &str) -> String {
    let mut collapsed = String::with_capacity(text.len());
    for word in text.replace('\u{a0}', " ").split_whitespace() {
        if !collapsed.is_empty() {
            collapsed.push(' ');
        }
        collapsed.push_str(word);
    }
    collapsed
}

fn composer_text_matches_written(rendered: &str, written: &str) -> bool {
    let strip_ws = |text: &str| {
        text.chars()
            .filter(|ch| !ch.is_whitespace())
            .collect::<String>()
    };
    let actual = strip_ws(rendered);
    if actual.is_empty() {
        return false;
    }
    let expected = strip_ws(written);
    if expected.is_empty() {
        return false;
    }
    if expected == actual || expected.starts_with(&actual) || expected.ends_with(&actual) {
        return true;
    }
    let written_lines: Vec<String> = written
        .replace('\r', "\n")
        .split('\n')
        .map(strip_ws)
        .filter(|line| !line.is_empty())
        .collect();
    for start in 0..written_lines.len() {
        if written_lines[start].starts_with(&actual) || written_lines[start].ends_with(&actual) {
            return true;
        }
        let mut slice = String::new();
        for line in &written_lines[start..] {
            slice.push_str(line);
            if slice == actual {
                return true;
            }
            if slice.len() >= actual.len() {
                break;
            }
        }
    }
    let rendered_lines: Vec<String> = rendered
        .replace('\r', "\n")
        .split('\n')
        .map(strip_ws)
        .filter(|line| !line.is_empty())
        .collect();
    if rendered_lines.len() > 1 {
        let mut cursor = 0usize;
        let all_match_in_order = rendered_lines.iter().all(|r_line| {
            let Some(rel) = written_lines[cursor..].iter().position(|w_line| {
                w_line == r_line || w_line.starts_with(r_line) || w_line.ends_with(r_line)
            }) else {
                return false;
            };
            cursor += rel + 1;
            true
        });
        if all_match_in_order {
            return true;
        }
    }
    false
}

fn is_agy_mode_hint_template(collapsed: &str) -> bool {
    let Some((prefix, _)) = collapsed.split_once(" mode:") else {
        return false;
    };
    !prefix.is_empty()
        && prefix.starts_with(|ch: char| ch.is_ascii_uppercase())
        && prefix
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-')
        && collapsed.ends_with("(shift+tab to cycle)")
}

fn is_agy_known_mode_hint_prefix(collapsed: &str) -> bool {
    if !collapsed.contains(" mode:") {
        return false;
    }
    let prefix_candidate = collapsed
        .trim_end_matches('…')
        .trim_end_matches("...")
        .trim_end();
    !prefix_candidate.is_empty()
        && prefix_candidate.contains(" mode:")
        && AGY_MODE_HINTS
            .iter()
            .any(|known| known.starts_with(prefix_candidate))
}

fn is_agy_mode_hint_text(collapsed: &str) -> bool {
    is_agy_known_mode_hint_prefix(collapsed) || is_agy_mode_hint_template(collapsed)
}

/// Stricter Antigravity mode-hint check for text-only classification (without a footer color
/// witness): accepts exact known mode hints (including soft/hard-wrapped copies), explicitly
/// ellipsis-truncated prefixes of known hints, or a single-line `<Mode> mode: ... (shift+tab to cycle)`
/// placeholder. Never matches arbitrary multiline drafts or bare `"Auto mode:"` user text.
fn is_agy_never_draft_mode_hint(raw_text: &str, collapsed: &str) -> bool {
    if !collapsed.contains(" mode:") {
        return false;
    }
    if AGY_MODE_HINTS.iter().any(|known| collapsed == *known) {
        return true;
    }
    if collapsed.ends_with('…') || collapsed.ends_with("...") {
        let prefix_candidate = collapsed
            .trim_end_matches('…')
            .trim_end_matches("...")
            .trim_end();
        if !prefix_candidate.is_empty()
            && prefix_candidate.contains(" mode:")
            && AGY_MODE_HINTS
                .iter()
                .any(|known| known.starts_with(prefix_candidate))
        {
            return true;
        }
    }
    !raw_text.contains('\n') && is_agy_mode_hint_template(collapsed)
}

fn has_footer_column_suffix(rest: &str) -> bool {
    rest.is_empty()
        || rest.starts_with("  ")
        || rest.starts_with('\t')
        || rest.starts_with(" · ")
}

fn is_never_draft_footer_line(raw_line: &str) -> bool {
    let normalized = raw_line.replace('\u{a0}', " ");
    let trimmed = normalized.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    for prefix in [
        "? for shortcuts",
        "esc to cancel",
        "esc to interrupt",
        "shift+tab to cycle",
    ] {
        if lower
            .strip_prefix(prefix)
            .is_some_and(has_footer_column_suffix)
        {
            return true;
        }
    }
    if lower == "(shift+tab to cycle)" {
        return true;
    }
    let collapsed = collapse_hint_whitespace(trimmed);
    let collapsed_lower = collapsed.to_ascii_lowercase();
    collapsed.starts_with("⏵⏵ ") && collapsed_lower.ends_with("(shift+tab to cycle)")
}

fn is_agy_footer_witnessed_mode_hint(
    full_pane: &str,
    full: &LocatedComposerRegion,
    full_draft: &str,
) -> bool {
    if !full.closed {
        return false;
    }
    let collapsed = collapse_hint_whitespace(full_draft);
    let hint_ok = is_agy_known_mode_hint_prefix(&collapsed)
        || (!full_draft.contains('\n') && is_agy_mode_hint_template(&collapsed));
    if !hint_ok {
        return false;
    }
    let lines: Vec<&str> = full_pane.lines().collect();
    let Some(last_non_empty) = lines.iter().rposition(|line| !line.trim().is_empty()) else {
        return false;
    };
    let Some(last_border) = lines[..=last_non_empty]
        .iter()
        .rposition(|line| is_agy_pure_rule_border(line))
    else {
        return false;
    };
    let footer_ok =
        last_border + 1 <= last_non_empty && agy_footer_prefix(lines[last_border + 1].trim_start());
    if !footer_ok {
        return false;
    }
    last_border == full.end_idx
        || (last_border > full.end_idx && is_valid_agy_tray(&lines[full.end_idx + 1..last_border]))
}

fn is_empty_dim_or_queue_hint(
    strategy: TuiSubmitStrategy,
    full_pane: &str,
    full: &LocatedComposerRegion,
) -> bool {
    let full_draft = normalize_extracted_composer_draft(&full.region);
    if is_known_dim_placeholder(strategy, &full_draft) {
        return true;
    }
    match strategy {
        TuiSubmitStrategy::Claude => {
            nexus_harness_claude::native::input_recovery::is_queue_edit_hint(
                full_pane,
                full.prompt_idx,
                full.end_idx,
            ) || is_claude_footer_witnessed_dim_suggestion(full_pane, full, &full_draft)
        }
        _ => is_agy_footer_witnessed_mode_hint(full_pane, full, &full_draft),
    }
}

/// Whether `raw_line` ends with a clipped prefix of Claude's `esc to interrupt` busy hint (or a
/// trailing `·` separator whose right-hand hint was clipped off), making idle unproven.
fn claude_footer_line_has_clipped_interrupt_hint(raw_line: &str) -> bool {
    let normalized = raw_line.replace('\u{a0}', " ");
    let trimmed = normalized
        .trim_end()
        .trim_end_matches('…')
        .trim_end()
        .to_ascii_lowercase();
    if trimmed.is_empty() {
        return false;
    }
    const HINT: &str = "esc to interrupt";
    if let Some((_, tail)) = trimmed.rsplit_once('·') {
        let tail = tail.trim();
        if tail.is_empty() || (tail.len() < HINT.len() && HINT.starts_with(tail)) {
            return true;
        }
    }
    for len in (3..HINT.len()).rev() {
        let prefix = &HINT[..len];
        if let Some(before) = trimmed.strip_suffix(prefix) {
            let boundary = before
                .chars()
                .next_back()
                .is_none_or(|ch| !ch.is_ascii_alphanumeric());
            if boundary {
                return true;
            }
        }
    }
    false
}

/// Whether `line` (below Claude's composer closing border) is genuine Claude Code footer chrome
/// (permission/mode bar, shortcut hint, or send/accept prompt-suggestion hint).
fn claude_footer_line_matches(raw_line: &str) -> bool {
    if is_never_draft_footer_line(raw_line) {
        return true;
    }
    let normalized = raw_line.replace('\u{a0}', " ");
    let trimmed = normalized.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    lower.contains("shift+tab to cycle")
        || lower.contains("? for shortcuts")
        || lower.contains("bypass permissions")
        || lower.contains("accept edits")
        || lower.contains("plan mode")
        || lower.contains("esc to interrupt")
        || lower.contains("esc to cancel")
        || lower.contains("tab to accept")
        || lower.contains("↵ send")
        || trimmed.starts_with("⏵⏵ ")
        || trimmed.starts_with("⏸ ")
}

/// Claude Code renders its shortcut/mode footer within the rows immediately below the composer's
/// closing `─` rule (occasionally with a 1-row statusline above or below it).
fn claude_footer_witnessed_in_lines(lines: &[&str], end_idx: usize) -> bool {
    let Some(last_non_empty) = lines.iter().rposition(|line| !line.trim().is_empty()) else {
        return false;
    };
    let start = end_idx + 1;
    if start > last_non_empty {
        return false;
    }
    let limit = (start + 4).min(last_non_empty + 1);
    for &line in &lines[start..limit] {
        if is_agy_pure_rule_border(line) {
            break;
        }
        if claude_footer_line_matches(line) {
            return true;
        }
    }
    false
}

/// Claude Code 2.1.x renders dynamic contextual prompt suggestions in `SGR 2` (dim) inside an
/// empty composer (`value.length === 0`). Real user-typed or pasted drafts are never painted
/// wholly dim. Require a closed, non-overflowed composer backed by Claude's footer chrome so bare
/// synthetic dim fixtures still fail closed while genuine contextual suggestions classify as Empty.
fn is_claude_footer_witnessed_dim_suggestion(
    full_pane: &str,
    full: &LocatedComposerRegion,
    full_draft: &str,
) -> bool {
    if !full.closed || full.overflowed || full_draft.is_empty() {
        return false;
    }
    let lines: Vec<&str> = full_pane.lines().collect();
    claude_footer_witnessed_in_lines(&lines, full.end_idx)
}

/// When Claude Code's terminal is focused (`terminalFocus === true`), its placeholder/suggestion
/// renderer paints the first character inverted (`SGR 7`) under the block cursor and all remaining
/// characters dim (`SGR 2`): `invert(s[0]) + dim(s[1..])`. Mask that hint row only when:
/// - the composer is closed between `─` borders with a genuine Claude footer witness below it,
/// - cell `(prompt_row, 2)` is an inverted non-whitespace char,
/// - every other non-whitespace cell in `prompt_row..bottom` is `SGR 2` dim, and
/// - at least one `SGR 2` dim non-whitespace cell follows the cursor (so a real 1-char human draft
///   under an inverted cursor is NEVER masked).
fn claude_suggestion_hint_row(screen: &MuxScreen) -> Option<u16> {
    let (cols, rows) = screen.size();
    if cols < 4 || rows < 3 {
        return None;
    }
    let row_texts: Vec<String> = (0..rows).map(|r| screen.row_text(r)).collect();
    let row_refs: Vec<&str> = row_texts.iter().map(String::as_str).collect();
    let last_non_empty = row_refs.iter().rposition(|line| !line.trim().is_empty())?;
    let bottom = (0..=last_non_empty)
        .rev()
        .find(|&r| is_agy_pure_rule_border(row_refs[r]))?;
    if !claude_footer_witnessed_in_lines(&row_refs, bottom) {
        return None;
    }
    // Walk up from `bottom` to find the closing composer's `❯ ` prompt row directly below its top
    // horizontal rule.
    let mut top = None;
    let mut prompt_row = None;
    for r in (0..bottom).rev() {
        if nexus_harness_claude::native::input_recovery::is_composer_top_border(row_refs[r]) {
            top = Some(r);
            break;
        }
        let line = row_refs[r];
        if line.starts_with("❯ ") || line.starts_with("❯\u{a0}") {
            prompt_row = Some(r);
        }
    }
    let (top, prompt_row) = (top?, prompt_row?);
    if prompt_row != top + 1 {
        return None;
    }
    let pr = prompt_row as u16;
    let bot = bottom as u16;
    if !screen.cell_is_inverse(pr, 2)
        || !screen
            .cell_char(pr, 2)
            .is_some_and(|ch| !ch.is_whitespace())
    {
        return None;
    }
    let mut saw_dim = false;
    for r in pr..bot {
        let start_col = if r == pr { 3 } else { 0 };
        for col in start_col..cols {
            if screen
                .cell_char(r, col)
                .is_some_and(|ch| !ch.is_whitespace())
            {
                if !screen.cell_is_dim(r, col) {
                    return None;
                }
                saw_dim = true;
            }
        }
    }
    saw_dim.then_some(pr)
}

fn is_known_dim_placeholder(strategy: TuiSubmitStrategy, full_draft: &str) -> bool {
    if is_never_draft_hint_or_footer(strategy, full_draft) {
        return true;
    }
    let collapsed = collapse_hint_whitespace(full_draft);
    (collapsed.starts_with("Try \"")
        && (collapsed.ends_with('"') || collapsed.ends_with('…') || collapsed.ends_with("...")))
        || (collapsed.starts_with("Message @")
            && (collapsed.ends_with('…') || collapsed.ends_with("...")))
        || matches!(collapsed.as_str(), "Ask anything..." | "Ask anything…")
}

/// Treat harness mode-hint placeholders and footer/shortcut chrome rows as never-draft so
/// draft preservation never captures and re-pastes TUI chrome into a live composer (T-665).
///
/// Only matches exact/column-separated chrome lines and never collapses arbitrary multiline
/// user prose across newlines (so e.g. `esc to cancel\nplease preserve this actual draft` or
/// `? for shortcuts: document the handler` remain real human drafts).
fn is_never_draft_hint_or_footer(strategy: TuiSubmitStrategy, text: &str) -> bool {
    let collapsed = collapse_hint_whitespace(text);
    if collapsed.is_empty() {
        return true;
    }
    if strategy == TuiSubmitStrategy::Antigravity
        && is_agy_never_draft_mode_hint(text, &collapsed)
    {
        return true;
    }
    let mut has_non_empty = false;
    for line in text.lines() {
        let line_collapsed = collapse_hint_whitespace(line);
        if line_collapsed.is_empty() {
            continue;
        }
        has_non_empty = true;
        let is_chrome = is_never_draft_footer_line(line)
            || (strategy == TuiSubmitStrategy::Antigravity
                && is_agy_never_draft_mode_hint(line, &line_collapsed));
        if !is_chrome {
            return false;
        }
    }
    has_non_empty
}

/// Some headed TUIs paint their empty mode hint in a muted non-default foreground without SGR 2.
/// A typed or pasted copy uses the default input foreground and is left unmasked.
fn agy_mode_hint_row(screen: &MuxScreen) -> Option<u16> {
    let (cols, rows) = screen.size();
    let last_non_empty = (0..rows).rfind(|r| !screen.row_text(*r).trim().is_empty())?;
    let is_border = |text: String| is_agy_pure_rule_border(&text);
    // Status text can wrap onto several physical rows. The composer bottom rule
    // (or the composer closing rule above a running-task/subagent tray) owns the
    // hint, while the footer row below the divider may also supply the foreground witness.
    let last_border = (0..=last_non_empty).rfind(|r| is_border(screen.row_text(*r)))?;
    let (prompt_row, bottom) = agy_composer_hint_span(screen, last_border, &is_border)?;
    let (physical_rows, _) = screen.physical_rows();
    let mut prompt = String::new();
    for r in prompt_row..bottom {
        if let Some(row_str) = physical_rows.get(usize::from(r)) {
            prompt.push_str(row_str);
        }
    }
    let hint = prompt
        .strip_prefix("> ")
        .or_else(|| prompt.strip_prefix(">\u{a0}"))?;
    let collapsed = collapse_hint_whitespace(hint);
    let all_hint_cells_match = |ref_row: u16, ref_col: u16| {
        (prompt_row..bottom).all(|r| {
            let start_col = if r == prompt_row { 2 } else { 0 };
            (start_col..cols).all(|col| {
                screen.cell_is_inverse(r, col)
                    || screen.cell_blank_or_matches_non_default_fg(r, col, ref_row, ref_col)
            })
        })
    };
    if last_border + 1 <= last_non_empty {
        let footer_row = last_border + 1;
        let footer = screen.row_text(footer_row);
        if agy_footer_prefix(footer.trim_start())
            && is_agy_mode_hint_text(&collapsed)
            && (0..cols)
                .find(|&col| {
                    screen
                        .cell_char(footer_row, col)
                        .is_some_and(|ch| !ch.is_whitespace())
                })
                .is_some_and(|footer_fg_col| {
                    screen.cell_has_non_default_fg(footer_row, footer_fg_col)
                        && all_hint_cells_match(footer_row, footer_fg_col)
                })
        {
            return Some(prompt_row);
        }
    }
    // Also mask genuine muted/non-default-fg mode hints when paired with a non-standard
    // footer (such as `subagent 5m22s`) or no footer at all, while leaving default-fg
    // user input or owned pastes untouched.
    if !is_agy_never_draft_mode_hint(hint, &collapsed) {
        return None;
    }
    let mut ref_cell = None;
    'find_ref: for r in prompt_row..bottom {
        let start_col = if r == prompt_row { 2 } else { 0 };
        for col in start_col..cols {
            if !screen.cell_is_inverse(r, col)
                && screen
                    .cell_char(r, col)
                    .is_some_and(|ch| !ch.is_whitespace())
            {
                ref_cell = Some((r, col));
                break 'find_ref;
            }
        }
    }
    let (ref_row, ref_col) = ref_cell?;
    (screen.cell_has_non_default_fg(ref_row, ref_col) && all_hint_cells_match(ref_row, ref_col))
        .then_some(prompt_row)
}

// vt100 can join the last soft-wrapped warning line and the top rule into one logical
// line. The rule belongs to the composer even when text precedes its horizontal run.
fn agy_opening_rule(line: &str) -> bool {
    let line = line.trim_end();
    line.len() - line.trim_end_matches('─').len() >= "────────".len()
}

fn agy_dialog_marker(chrome: &str) -> Option<&'static str> {
    nexus_harness_claude::native::input_recovery::dialog_marker(chrome).or_else(|| {
        let lower = chrome.to_ascii_lowercase();
        [
            "allow this command?",
            "do you trust",
            "accept this file edit?",
            "allow creation of this file?",
            "allow access to this file?",
            "run this command?",
            "allow calling this tool?",
            "allow sandbox bypass for command execution?",
            "allow administrator elevation?",
            "allow remote debugging?",
            "do you want to proceed?",
        ]
        .iter()
        .any(|marker| lower.contains(marker))
        .then_some("a native dialog is open")
    })
}

fn has_shared_setup_screen(lower: &str) -> bool {
    let has_shared_needle = [
        "please sign in",
        "sign in with",
        "sign in to",
        "sign in required",
        "login required",
        "please log in",
        "log in to",
        "not logged in",
        "not authenticated",
        "authentication required",
        "authenticate with",
        "enter authorization code",
        "enter verification code",
        "paste code here",
        "do you trust the files in this folder?",
        "do you trust the contents of this directory?",
        "yes, i trust this folder",
        "quick safety check",
    ]
    .iter()
    .any(|needle| lower.contains(needle));
    if has_shared_needle {
        return true;
    }

    lower.lines().any(|line| {
        let trimmed = line
            .trim()
            .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != ' ' && c != '/');
        matches!(
            trimmed,
            "sign in" | "log in" | "authenticate" | "login" | "/login"
        )
    })
}

/// Whether an app-server terminal screen shows an interactive ready composer prompt (not a
/// setup/auth menu, numbered selection cursor, or transient loading/signing-in screen).
pub fn codex_prompt_rendered(screen: &str) -> bool {
    nexus_harness_codex::setup_screen::prompt_rendered(screen)
}

/// Detect an interactive setup, onboarding, folder-trust, or sign-in screen for an app-server
/// terminal session.
pub fn detect_codex_setup_screen(screen: &str) -> Option<&'static str> {
    nexus_harness_codex::setup_screen::is_setup_screen(screen).then_some(crate::WAITING_FOR_SETUP)
}

/// Detect a Codex usage/quota/rate-limit screen and extract its reset time when shown (T-1864).
pub fn detect_codex_quota_screen(screen: &str) -> Option<QuotaScreenHit> {
    if !nexus_harness_codex::setup_screen::is_quota_screen(screen) {
        return None;
    }
    let non_empty: Vec<&str> = screen
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let tail_start = non_empty.len().saturating_sub(24);
    let tail = non_empty[tail_start..].join("\n");
    let lower = tail.to_ascii_lowercase();
    let reason = if lower.contains("rate limit") && !lower.contains("usage limit") && !lower.contains("quota") {
        "rate_limited"
    } else {
        "quota_exhausted"
    };
    Some(QuotaScreenHit {
        reason,
        reset_at: extract_quota_reset_hint(&tail),
    })
}

/// Detect an OpenCode usage/quota/rate-limit screen and extract its reset time when shown.
/// Guards against false positives from normal chat scrollback when a live OpenCode composer
/// prompt is rendered without an active limit overlay.
pub fn detect_opencode_quota_screen(screen: &str) -> Option<QuotaScreenHit> {
    let non_empty: Vec<&str> = screen
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    if non_empty.is_empty() {
        return None;
    }
    // Live-composer guard: inspect the composer/footer region (lines after the last horizontal
    // rule, or at most the last 3 non-empty lines). If it shows an active OpenCode input bar
    // without a quota/rate-limit banner inside the composer region itself, ignore earlier chat
    // scrollback above it.
    let composer_start = non_empty
        .iter()
        .rposition(|line| is_horizontal_rule_line(line))
        .map(|idx| idx + 1)
        .unwrap_or_else(|| non_empty.len().saturating_sub(3));
    let composer_region = non_empty[composer_start..]
        .join("\n")
        .to_ascii_lowercase();
    let has_live_composer = composer_region.contains("ask anything")
        || composer_region.contains("ctrl+p commands")
        || composer_region.contains("tab agents")
        || composer_region.contains("ctrl+x")
        || composer_region.contains("? for help");
    if has_live_composer
        && matches_quota_screen_lower(TuiSubmitStrategy::Antigravity, &composer_region).is_none()
    {
        return None;
    }

    let tail_start = non_empty.len().saturating_sub(24);
    let tail = non_empty[tail_start..].join("\n");
    let lower = tail.to_ascii_lowercase();
    let reason = matches_quota_screen_lower(TuiSubmitStrategy::Antigravity, &lower)?;
    Some(QuotaScreenHit {
        reason,
        reset_at: extract_quota_reset_hint(&tail),
    })
}

fn matches_quota_screen_lower(strategy: TuiSubmitStrategy, lower: &str) -> Option<&'static str> {
    let shared_quota = [
        "you have reached your quota",
        "you've reached your quota",
        "quota limit reached",
        "model quota limit",
        "quota exceeded",
        "quota exhausted",
        "quota_exhausted",
        "exhausted your capacity",
        "capacity exhausted",
        "out of quota",
        "no quota remaining",
        "out of ai credits",
        "your quota will reset",
        "quota resets",
        "resource_exhausted",
        "usage limit reached",
        "you've hit your limit",
        "you have hit your limit",
        "you've hit your 5-hour limit",
        "you've hit your weekly limit",
        "overage limit reached",
        "daily limit reached",
        "session limit reached",
        "model limit reached",
        "credits exhausted",
        "you have reached your limit",
        "you've reached your limit",
    ];
    if shared_quota.iter().any(|needle| lower.contains(needle)) {
        return Some("quota_exhausted");
    }

    let shared_rate = [
        "rate limit exceeded",
        "rate limit reached",
        "too many requests",
        "rate_limit_exceeded",
    ];
    if shared_rate.iter().any(|needle| lower.contains(needle)) {
        return Some("rate_limited");
    }

    match strategy {
        TuiSubmitStrategy::Antigravity => {
            if (lower.contains("quota") || lower.contains("allowance"))
                && (lower.contains("reset")
                    || lower.contains("switch model")
                    || lower.contains("limit")
                    || lower.contains("try again")
                    || lower.contains("upgrade"))
            {
                return Some("quota_exhausted");
            }
        }
        TuiSubmitStrategy::Claude => {
            if (lower.contains("hit your limit") || lower.contains("claude usage limit"))
                && (lower.contains("resets")
                    || lower.contains("extra usage")
                    || lower.contains("upgrade")
                    || lower.contains("stop and wait"))
            {
                return Some("quota_exhausted");
            }
        }
    }

    None
}

/// Extract a concise, sanitized reset time / retry window from a quota or rate-limit message
/// (e.g. `"in 4h 32m"`, `"at 11:00 PM"`, `"5pm (Asia/Manila)"`, `"Dec 20, 4am"`).
pub fn extract_quota_reset_hint(text: &str) -> Option<String> {
    const PREFIXES: &[(&str, &str)] = &[
        ("your quota will reset after ", "in "),
        ("quota will reset after ", "in "),
        ("will reset after ", "in "),
        ("resets after ", "in "),
        ("reset after ", "in "),
        ("your quota will reset in ", "in "),
        ("quota will reset in ", "in "),
        ("will reset in ", "in "),
        ("resets in ", "in "),
        ("reset in ", "in "),
        ("your quota will reset at ", "at "),
        ("quota will reset at ", "at "),
        ("will reset at ", "at "),
        ("resets at ", "at "),
        ("reset at ", "at "),
        ("try again in ", "in "),
        ("try again at ", "at "),
        ("retry after ", "in "),
        ("retry in ", "in "),
        ("available again at ", "at "),
        ("available in ", "in "),
        ("resets ", ""),
    ];

    for raw_line in text.lines() {
        let line = raw_line.replace('\u{a0}', " ");
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();
        for &(needle, out_prefix) in PREFIXES {
            let Some(pos) = lower.find(needle) else {
                continue;
            };
            let after_start = pos + needle.len();
            if after_start >= trimmed.len() {
                continue;
            }
            let tail = trimmed[after_start..].trim_start();
            if tail.is_empty() {
                continue;
            }
            // For bare "resets ", require a time/date-like token so prose like "resets the cache"
            // never gets misread as a reset timestamp.
            if needle == "resets " {
                let first = tail.as_bytes()[0];
                let lower_tail = tail.to_ascii_lowercase();
                let date_like = first.is_ascii_digit()
                    || [
                        "mon", "tue", "wed", "thu", "fri", "sat", "sun", "jan", "feb", "mar",
                        "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec", "today",
                        "tomorrow", "midnight", "noon",
                    ]
                    .iter()
                    .any(|tok| lower_tail.starts_with(tok));
                if !date_like {
                    continue;
                }
            }
            let cut = cut_reset_clause(tail);
            let cleaned = sanitize_reset_hint(cut);
            if cleaned.is_empty() {
                continue;
            }
            let formatted = if out_prefix.is_empty()
                || cleaned
                    .to_ascii_lowercase()
                    .starts_with(out_prefix)
            {
                cleaned
            } else {
                format!("{out_prefix}{cleaned}")
            };
            return Some(truncate_reset_hint(&formatted, 64));
        }
    }
    None
}

fn cut_reset_clause(s: &str) -> &str {
    let mut end = s.len();
    let bytes = s.as_bytes();
    for (idx, ch) in s.char_indices() {
        if matches!(ch, ';' | '|' | '│' | '─' | '·' | '\n' | '\r') {
            end = idx;
            break;
        }
        if ch == '.' && (idx + 1 >= bytes.len() || bytes[idx + 1].is_ascii_whitespace()) {
            end = idx;
            break;
        }
    }
    &s[..end]
}

fn sanitize_reset_hint(s: &str) -> String {
    let filtered: String = s
        .chars()
        .filter(|ch| !ch.is_control())
        .collect();
    let mut trimmed = filtered
        .trim()
        .trim_end_matches(|c: char| matches!(c, '.' | ',' | ';' | ':'))
        .trim()
        .to_string();
    // Strip an unmatched trailing ')' (e.g. from "(resets at 5pm)") while keeping "(Asia/Manila)".
    while trimmed.ends_with(')')
        && trimmed.chars().filter(|&c| c == ')').count()
            > trimmed.chars().filter(|&c| c == '(').count()
    {
        trimmed.pop();
        trimmed = trimmed.trim_end().to_string();
    }
    trimmed
}

fn truncate_reset_hint(s: &str, max_len: usize) -> String {
    if s.len() <= max_len {
        return s.to_string();
    }
    let mut end = max_len;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].trim_end().to_string()
}

/// Detect an interactive setup, onboarding, folder-trust, or sign-in screen when the composer
/// prompt is NOT rendered.
fn detect_sign_in_screen(strategy: TuiSubmitStrategy, screen: &str) -> Option<&'static str> {
    let lower = screen.to_ascii_lowercase();
    if has_shared_setup_screen(&lower) {
        return Some(crate::WAITING_FOR_SETUP);
    }

    match strategy {
        TuiSubmitStrategy::Antigravity => {
            if lower.contains("accounts.google.com") || lower.contains("sign in with google") {
                return Some(crate::WAITING_FOR_SETUP);
            }
        }
        TuiSubmitStrategy::Claude => {
            if nexus_harness_claude::native::input_recovery::has_setup_screen_lower(&lower) {
                return Some(crate::WAITING_FOR_SETUP);
            }
        }
    }

    None
}

#[cfg(test)]
#[path = "../tests/unit/tmux.rs"]
mod tests;
