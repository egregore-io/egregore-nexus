include!("screen_model_containment.rs");
use super::*;

#[test]
fn prompt_rendered_only_matches_glyph_in_the_tail() {
    let scrollback = format!(
        "{CLAUDE_PROMPT_GLYPH} old\n{}",
        (0..=PROMPT_SCAN_TAIL_LINES)
            .map(|idx| format!("l{idx}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(!claude_prompt_rendered(&scrollback));
    let live = format!("transcript line\n\n{CLAUDE_PROMPT_GLYPH} ");
    assert!(claude_prompt_rendered(&live));
}

#[test]
fn prompt_rendered_tolerates_post_compaction_footer_noise() {
    let mut pane = format!("compact summary\n{CLAUDE_PROMPT_GLYPH} ");
    for line in [
        "esc to interrupt",
        "ctrl-r to expand",
        "tokens compacted",
        "session resumed",
        "nexus hook ready",
        "status: idle",
    ] {
        pane.push('\n');
        pane.push_str(line);
    }
    assert!(
        claude_prompt_rendered(&pane),
        "post-compaction status/footer lines should not hide the live prompt"
    );
}

#[test]
fn t1030_dim_only_non_placeholder_and_agy_scrollback_classification() {
    let rule = "────────────────────────────────────────";
    for (strategy, glyph) in [
        (TuiSubmitStrategy::Claude, CLAUDE_PROMPT_GLYPH),
        (TuiSubmitStrategy::Antigravity, ">"),
    ] {
        // Closed prior turn in scrollback above an empty live composer stays Empty.
        let scrollback_closed = format!(
            "{rule}\n{glyph} old prompt\n{rule}\nassistant reply\n{rule}\n{glyph} \n{rule}\n"
        );
        assert_eq!(
            strategy.inspect_composer_draft(&scrollback_closed, &scrollback_closed),
            ComposerDraftState::Empty,
            "closed scrollback turn above empty live composer must stay Empty for {strategy:?}"
        );
    }

    // Unclosed submitted prompt in scrollback above live Antigravity composer (mirrors
    // fixtures/t464/agy-1.5.18-before.txt) must anchor on the live composer, never walk up
    // into scrollback.
    let agy_unclosed_scrollback_empty = format!(
        "{rule}\n> old prompt\n\n▸ Thought for 6s, 161 tokens\n\n  READY\n\n{rule}\n> \n{rule}\n? for shortcuts   plan · Gemini 4 Neon · high\n"
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(
            &agy_unclosed_scrollback_empty,
            &agy_unclosed_scrollback_empty
        ),
        ComposerDraftState::Empty
    );
    let agy_unclosed_scrollback_live = format!(
        "{rule}\n> old prompt\n\n▸ Thought for 6s, 161 tokens\n\n  READY\n\n{rule}\n> live draft\n{rule}\n? for shortcuts   plan · Gemini 4 Neon · high\n"
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity
            .inspect_composer_draft(&agy_unclosed_scrollback_live, &agy_unclosed_scrollback_live),
        ComposerDraftState::Readable("live draft".into())
    );

    // Dim-only non-placeholder text in composer must return Uncertain (never Empty), while
    // Claude's dim ghost suggestion `Try "..."` stays Empty.
    let claude_ghost_full = format!("{rule}\n❯ Try \"fix typecheck errors\"\n{rule}\n");
    let claude_ghost_non_dim = format!("{rule}\n❯ \n{rule}\n");
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&claude_ghost_full, &claude_ghost_non_dim),
        ComposerDraftState::Empty
    );

    let dim_non_placeholder_full = format!("{rule}\n❯ leftover dim text\n{rule}\n");
    assert!(matches!(
        TuiSubmitStrategy::Claude
            .inspect_composer_draft(&dim_non_placeholder_full, &claude_ghost_non_dim),
        ComposerDraftState::Uncertain(_)
    ));

    // Negative control (R2): literal `"dim placeholder"` is NOT a native TUI placeholder and
    // must classify as Uncertain + Unclear for both Claude and Antigravity.
    let claude_dim_literal_full = format!("{rule}\n❯ dim placeholder\n{rule}\n");
    assert!(matches!(
        TuiSubmitStrategy::Claude
            .inspect_composer_draft(&claude_dim_literal_full, &claude_ghost_non_dim),
        ComposerDraftState::Uncertain(_)
    ));
    assert_eq!(
        TuiSubmitStrategy::Claude.composer_ink(&claude_dim_literal_full, &claude_ghost_non_dim),
        ComposerInk::Unclear
    );

    // Antigravity: colored/masked partial mode hint ("Auto mode:") with footer witness classifies
    // as Empty; dim-only "Auto mode:" without footer witness or arbitrary dim-only text stays
    // Uncertain; unmasked default-fg "Auto mode:" stays Readable.
    let agy_masked = format!("{rule}\n> \n{rule}\n? for shortcuts   auto · model\n");
    let agy_hint_prefix_full =
        format!("{rule}\n> Auto mode:\n{rule}\n? for shortcuts   auto · model\n");
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&agy_hint_prefix_full, &agy_masked),
        ComposerDraftState::Empty
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink(&agy_hint_prefix_full, &agy_masked),
        ComposerInk::Empty
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity
            .inspect_composer_draft(&agy_hint_prefix_full, &agy_hint_prefix_full),
        ComposerDraftState::Readable("Auto mode:".into())
    );

    let agy_no_footer_full = format!("{rule}\n> Auto mode:\n{rule}\n");
    let agy_no_footer_masked = format!("{rule}\n> \n{rule}\n");
    assert!(matches!(
        TuiSubmitStrategy::Antigravity
            .inspect_composer_draft(&agy_no_footer_full, &agy_no_footer_masked),
        ComposerDraftState::Uncertain(_)
    ));

    let agy_dim_leftover_full =
        format!("{rule}\n> leftover dim text\n{rule}\n? for shortcuts   auto · model\n");
    assert!(matches!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&agy_dim_leftover_full, &agy_masked),
        ComposerDraftState::Uncertain(_)
    ));
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink(&agy_dim_leftover_full, &agy_masked),
        ComposerInk::Unclear
    );

    let agy_dim_literal_full =
        format!("{rule}\n> dim placeholder\n{rule}\n? for shortcuts   auto · model\n");
    assert!(matches!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&agy_dim_literal_full, &agy_masked),
        ComposerDraftState::Uncertain(_)
    ));
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink(&agy_dim_literal_full, &agy_masked),
        ComposerInk::Unclear
    );

    let agy_wrapped_masked = format!("{rule}\n> \n\n{rule}\n? for shortcuts   auto · model\n");
    let agy_wrapped_hint_prefix_full =
        format!("{rule}\n> Auto mode:\nedits & safe\n{rule}\n? for shortcuts   auto · model\n");
    assert_eq!(
        TuiSubmitStrategy::Antigravity
            .inspect_composer_draft(&agy_wrapped_hint_prefix_full, &agy_wrapped_masked),
        ComposerDraftState::Empty
    );

    let agy_multiline_template_full = format!(
        "{rule}\n> Auto mode: my notes\nstill typing (shift+tab to cycle)\n{rule}\n? for shortcuts   auto · model\n"
    );
    assert!(matches!(
        TuiSubmitStrategy::Antigravity
            .inspect_composer_draft(&agy_multiline_template_full, &agy_wrapped_masked),
        ComposerDraftState::Uncertain(_)
    ));
}

#[test]
fn t1165_claude_titled_top_border_full_width_owned_bus_paste_and_queue_hint() {
    let top_border = format!("{} Egregore lens (2) ──", "─".repeat(59));
    assert_eq!(top_border.chars().count(), 80);
    let bottom_border = "─".repeat(80);

    // 1. has_full_width_composer accepts a titled Claude top border reaching the right margin.
    let frame = format!(
        "\x1b[2J\x1b[H● reply mentioning permission request\r\n{top_border}\r\n❯ \r\n{bottom_border}\r\n  ⏵⏵ bypass permissions on"
    );
    let mut screen = nexus_mux::MuxScreen::new(80, 24, 0);
    let _ = screen.feed(frame.as_bytes());
    assert!(
        TuiSubmitStrategy::Claude.has_full_width_composer(&screen),
        "titled Claude top border ending in ── at the right margin must satisfy has_full_width_composer"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.blocking_dialog(&screen.full_text()),
        None
    );

    // 2. observe_owned_bus_paste accepts an exact bus paste under a titled Claude top border.
    let bus_pane = format!(
        "● normal reply\n{top_border}\n❯ hello bus\n{bottom_border}\n  ⏵⏵ bypass permissions on"
    );
    let view = crate::bus_paste::PasteView {
        output_coherent: true,
        full: bus_pane.clone(),
        non_dim: bus_pane,
        cols: 80,
        rows: 24,
        cursor_row: 2,
        cursor_col: 11,
    };
    assert!(
        TuiSubmitStrategy::Claude
            .observe_owned_bus_paste(&view, "hello bus")
            .is_some(),
        "observe_owned_bus_paste must recognize a titled Claude top border"
    );

    // 3. inspect_composer_draft classifies Claude's queue-edit hint as Empty under a titled top border.
    let queued_pane = format!(
        "❯ queued prompt\n  ⎿  Queued · ctrl+enter to send now\n\n✶ Working…\n{top_border}\n❯ Press up to edit queued messages\n{} esc to interrupt ───────────\n  ⏵⏵ bypass permissions on",
        "─".repeat(50)
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&queued_pane, &queued_pane),
        ComposerDraftState::Empty
    );

    // 4. Focused SGR 7 + SGR 2 contextual suggestion under a titled top border must still
    //    return mode_hint_row == Some(2) and classify as Empty (never a fake 1-char draft).
    let suggestion_frame = format!(
        "\x1b[2J\x1b[H● reply\r\n{top_border}\r\n❯ \x1b[7mT\x1b[27m\x1b[2mry \"refactor tests\"\x1b[22m\r\n{bottom_border}\r\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\r\n"
    );
    let mut suggestion_screen = nexus_mux::MuxScreen::new(80, 24, 0);
    let _ = suggestion_screen.feed(suggestion_frame.as_bytes());
    assert_eq!(
        TuiSubmitStrategy::Claude.mode_hint_row(&suggestion_screen),
        Some(2),
        "claude_suggestion_hint_row must recognize a titled Claude top border"
    );
    let (full_sugg, filtered_sugg) = crate::screen_model::captured_draft_panes(
        suggestion_frame.as_bytes(),
        80,
        24,
        Some(TuiSubmitStrategy::Claude),
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&full_sugg, &filtered_sugg),
        ComposerDraftState::Empty,
        "focused SGR 7 + SGR 2 suggestion under titled top border must not become a 1-char draft"
    );
}

include!("owned_bus_paste.rs");
