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

include!("owned_bus_paste.rs");
