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
fn t1030_quoted_prompt_in_paste_does_not_report_empty() {
    let rule = "────────────────────────────────────────";
    for (strategy, glyph) in [
        (TuiSubmitStrategy::Claude, CLAUDE_PROMPT_GLYPH),
        (TuiSubmitStrategy::Antigravity, ">"),
    ] {
        // 1. Pasted body containing `────────\n❯ ` / `────────\n> ` must anchor on outer box.
        let pane_with_header = format!(
            "history\n{rule}\n{glyph} pasted screenshot:\n{rule}\n{glyph} \n{rule}\nfooter"
        );
        let state = strategy.inspect_composer_draft(&pane_with_header, &pane_with_header);
        assert_ne!(
            state,
            ComposerDraftState::Empty,
            "quoted prompt inside paste must not report Empty for {strategy:?}"
        );

        // 2. Paste starting with a newline before `────────\n❯ ` / `────────\n> ` must not report Empty.
        let pane_empty_first =
            format!("history\n{rule}\n{glyph} \n{rule}\n{glyph} \n{rule}\nfooter");
        let state_empty_first =
            strategy.inspect_composer_draft(&pane_empty_first, &pane_empty_first);
        assert_ne!(
            state_empty_first,
            ComposerDraftState::Empty,
            "empty first line before quoted prompt in paste must not report Empty for {strategy:?}"
        );

        // 3. Control: closed prior turn in scrollback above an empty live composer stays Empty.
        let scrollback_closed = format!(
            "{rule}\n{glyph} old prompt\n{rule}\nassistant reply\n{rule}\n{glyph} \n{rule}\n"
        );
        assert_eq!(
            strategy.inspect_composer_draft(&scrollback_closed, &scrollback_closed),
            ComposerDraftState::Empty,
            "closed scrollback turn above empty live composer must stay Empty for {strategy:?}"
        );
    }

    // Indented quoted `────────\n> ` in Antigravity paste must also not report Empty.
    let agy_indented =
        format!("history\n{rule}\n> pasted:\n  {rule}\n  > \n{rule}\n? for shortcuts");
    assert_ne!(
        TuiSubmitStrategy::Antigravity.inspect_composer_draft(&agy_indented, &agy_indented),
        ComposerDraftState::Empty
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
