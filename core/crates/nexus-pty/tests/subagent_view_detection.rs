use nexus_pty::{SubagentExitKey, TerminalViewState, TuiSubmitStrategy};

#[test]
fn claude_detects_subagent_view_via_placeholder_footer_and_teammate_hint() {
    // 1. Completed/idle local subagent view with dimmed `Message @worker…` placeholder + `◯ main` footer
    let full_completed = "\
Subagent transcript output here
──────────────────────────────
❯ Message @worker…
──────────────────────────────
◯ main
● worker · completed
";
    let non_dim_completed = "\
Subagent transcript output here
──────────────────────────────
❯\x20
──────────────────────────────
 main
● worker · completed
";
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(full_completed, non_dim_completed),
        TerminalViewState::SubagentTranscript {
            indicator: "subagent transcript view (◯ main footer)",
            exit_key: Some(SubagentExitKey::Escape),
        }
    );

    // 2. Non-running teammate view with `esc to return to team lead` footer hint
    let full_teammate = "\
Teammate transcript output
──────────────────────────────
❯ Message @reviewer…
──────────────────────────────
esc to return to team lead
◯ main
● reviewer · idle
";
    let non_dim_teammate = "\
Teammate transcript output
──────────────────────────────
❯\x20
──────────────────────────────
esc to return to team lead
 main
● reviewer · idle
";
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(full_teammate, non_dim_teammate),
        TerminalViewState::SubagentTranscript {
            indicator: "teammate transcript view (esc to return to team lead)",
            exit_key: Some(SubagentExitKey::Escape),
        }
    );

    // 3. Running local subagent where `Esc` would stop/abort it (`esc to stop`): exit_key MUST be None!
    let full_running = "\
Working on task...
──────────────────────────────
❯ Message @worker…
──────────────────────────────
esc to stop · ↓ to manage
◯ main
● worker · running
";
    let non_dim_running = "\
Working on task...
──────────────────────────────
❯\x20
──────────────────────────────
esc to stop · ↓ to manage
 main
● worker · running
";
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(full_running, non_dim_running),
        TerminalViewState::SubagentTranscript {
            indicator: "running subagent view (esc to stop)",
            exit_key: None,
        }
    );

    // 4. Subagent view whose footer warns `esc to interrupt` must NEVER authorize Escape.
    let full_interrupt = "\
Working on task...
──────────────────────────────
❯ Message @worker…
──────────────────────────────
  ⏵⏵ bypass permissions on · esc to interrupt
◯ main
● worker · running
";
    let non_dim_interrupt = "\
Working on task...
──────────────────────────────
❯\x20
──────────────────────────────
  ⏵⏵ bypass permissions on · esc to interrupt
 main
● worker · running
";
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(full_interrupt, non_dim_interrupt),
        TerminalViewState::SubagentTranscript {
            indicator: "active turn view (esc to interrupt)",
            exit_key: None,
        }
    );

    // 5. Normal busy main conversation with `esc to interrupt · ↓ to manage` must stay MainConversation.
    let full_main_busy = "\
● Working...
──────────────────────────────
❯\x20
──────────────────────────────
  ⏵⏵ bypass permissions on · esc to interrupt · ↓ to manage
";
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(full_main_busy, full_main_busy),
        TerminalViewState::MainConversation
    );
}

#[test]
fn claude_main_conversation_with_quoted_subagent_chrome_in_body_never_false_positives() {
    let full_main = "\
❯ Can you check why triage got stuck?
When viewing a subagent, Claude shows:
Message @worker…
◯ main
esc to return to team lead
esc to stop · ↓ to manage
──────────────────────────────
❯\x20
──────────────────────────────
● main
◯ worker · completed
";
    let non_dim_main = full_main;
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(full_main, non_dim_main),
        TerminalViewState::MainConversation,
        "quoted subagent indicators in conversation scrollback must NEVER trigger SubagentTranscript"
    );
}

#[test]
fn agy_detects_subagent_details_panel_and_ignores_quoted_body_text() {
    let full_subagent = "\
main › Codebase Researcher
worked 12s · 4 steps · ID: sub-9f2a
──────────────────────────────
Reading core/crates/nexus-pty/src/tmux.rs
  (1–12 of 12 lines)
↑/↓ navigate · esc back
";
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_terminal_view(full_subagent, full_subagent),
        TerminalViewState::SubagentTranscript {
            indicator: "subagent details panel (main › header)",
            exit_key: Some(SubagentExitKey::Escape),
        }
    );

    // Main conversation quoting `main › Codebase Researcher` in body text must NOT false-positive
    let full_main_quoted = "\
> Explain what agy renders for subagents
The subagent panel header starts with:
\"main › Codebase Researcher\" and \"worked 12s · 4 steps · ID: sub-9f2a\".
──────────────────────────────
>\x20
──────────────────────────────
";
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_terminal_view(full_main_quoted, full_main_quoted),
        TerminalViewState::MainConversation,
        "main conversation quoting agy subagent header in body must NEVER trigger SubagentTranscript"
    );
}

#[test]
fn agy_main_conversation_with_literal_breadcrumb_example_and_visible_composer_is_main() {
    // R1: ordinary main response presenting a literal `main › <name>` + metadata example
    // right at the top of the viewport while the bordered main `>` composer is rendered.
    let full_main_literal_example = "\
main › Codebase Researcher
worked 12s · 4 steps · ID: sub-9f2a
──────────────────────────────
>\x20
──────────────────────────────
";
    // Without main footer chrome, these same rows can be a partial details view.
    assert!(matches!(
        TuiSubmitStrategy::Antigravity
            .inspect_terminal_view(full_main_literal_example, full_main_literal_example),
        TerminalViewState::SubagentTranscript { exit_key: None, .. }
    ));
    let with_footer = format!("{full_main_literal_example}? for shortcuts");
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_terminal_view(&with_footer, &with_footer),
        TerminalViewState::MainConversation,
        "R1: visible main composer must prevent literal breadcrumb example from authorizing Escape"
    );

    // Also ensure a literal breadcrumb appearing in lower body rows (below top header rows)
    // does not trigger even without a visible composer.
    let body_only_breadcrumb = "\
\n\n\n\
main › Codebase Researcher
worked 12s · 4 steps · ID: sub-9f2a
";
    assert_eq!(
        TuiSubmitStrategy::Antigravity
            .inspect_terminal_view(body_only_breadcrumb, body_only_breadcrumb),
        TerminalViewState::MainConversation,
        "R1: breadcrumb outside top header rows must not classify as SubagentTranscript"
    );
}

#[test]
fn claude_long_footer_beyond_eight_lines_preserves_esc_to_stop_veto() {
    // R2: long footer (> 8 non-empty lines below composer) with `esc to stop · ↓ to manage`
    // on non-empty footer row 9 must STILL veto Escape (`exit_key: None`).
    let full_long_footer = "\
Running subagent...
──────────────────────────────
❯ Message @worker…
──────────────────────────────
◯ main
● worker · running
helper row 1
helper row 2
helper row 3
helper row 4
helper row 5
helper row 6
esc to stop · ↓ to manage
";
    let non_dim_long_footer = "\
Running subagent...
──────────────────────────────
❯\x20
──────────────────────────────
 main
● worker · running
helper row 1
helper row 2
helper row 3
helper row 4
helper row 5
helper row 6
esc to stop · ↓ to manage
";
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(full_long_footer, non_dim_long_footer),
        TerminalViewState::SubagentTranscript {
            indicator: "running subagent view (esc to stop)",
            exit_key: None,
        },
        "R2: still-visible `esc to stop` on footer line 9+ must veto Escape"
    );
}

#[test]
fn details_view_uses_the_footer_below_a_quoted_composer() {
    let example = "main › Worker\nworked 3s · 1 steps · ID: child\n────────────────────\nTranscript example:\n────────────────────\n> \n────────────────────\n";
    let classify = |footer: &str| {
        let pane = format!("{example}{footer}");
        TuiSubmitStrategy::Antigravity.inspect_terminal_view(&pane, &pane)
    };
    assert!(matches!(
        classify("(1–7 of 7 lines)\n↑/↓ navigate · esc back"),
        TerminalViewState::SubagentTranscript {
            exit_key: Some(SubagentExitKey::Escape),
            ..
        }
    ));
    for footer in ["(1–7 of 7 lines)", "↑/↓ navigate · esc back", "esc to stop"] {
        assert!(matches!(
            classify(footer),
            TerminalViewState::SubagentTranscript { exit_key: None, .. }
        ));
    }
    assert_eq!(
        classify("? for shortcuts     auto · model"),
        TerminalViewState::MainConversation
    );
    let nested_example =
        "(1–7 of 7 lines)\n↑/↓ navigate · esc back\n────────────────────\n> \n────────────────────";
    assert!(matches!(
        classify(nested_example),
        TerminalViewState::SubagentTranscript { exit_key: None, .. }
    ));
    assert_eq!(
        classify(&format!("{nested_example}\nauto · model")),
        TerminalViewState::MainConversation
    );
}

#[test]
fn agy_details_repaint_without_navigation_holds_input() {
    let header = "main › Worker\nworked 3s · 1 steps · ID: child\n────────────────────\n";
    let quote = "Transcript example:\n────────────────────\n> \n────────────────────\n";
    let nav = "(1–7 of 7 lines)\n↑/↓ navigate · esc back";
    for body in [
        quote.to_owned(),
        format!("{quote}auto · esc to stop"),
        "Output\nesc to stop\n".to_owned(),
        "Output\n(1–7 of 7 lines)".to_owned(),
        format!("Output\nesc to stop\n{nav}"),
        format!("esc to stop\n{quote}{nav}"),
    ] {
        let pane = format!("{header}{body}");
        let state = TuiSubmitStrategy::Antigravity.inspect_terminal_view(&pane, &pane);
        assert!(
            matches!(
                state,
                TerminalViewState::SubagentTranscript { exit_key: None, .. }
            ),
            "unexpected action for {body:?}: {state:?}"
        );
    }
    let main = format!("{header}The details hint says esc to stop.\n{quote}? for shortcuts");
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_terminal_view(&main, &main),
        TerminalViewState::MainConversation
    );
}

#[test]
fn details_repaint_with_footer_currently_missing_does_not_certify_main() {
    let pane = "main › Worker\nworked 3s · 1 steps · ID: child\n────────────────────\nTranscript example:\n────────────────────\n> \n────────────────────\n";
    let view = TuiSubmitStrategy::Antigravity.inspect_terminal_view(pane, pane);
    assert!(
        matches!(
            view,
            TerminalViewState::SubagentTranscript { exit_key: None, .. }
        ),
        "observed {view:?}"
    );
}

#[test]
fn details_with_stop_hint_and_no_composer_must_not_authorize_escape() {
    let pane = "main › Worker\nworked 3s · 1 steps · ID: child\n────────────────────\nOutput\nesc to stop\n";
    let view = TuiSubmitStrategy::Antigravity.inspect_terminal_view(pane, pane);
    assert!(
        matches!(
            view,
            TerminalViewState::SubagentTranscript { exit_key: None, .. }
        ),
        "observed {view:?}"
    );
}

#[test]
fn claude_busy_main_footer_is_not_subagent_navigation() {
    let main = "● Working on the main turn\n──────────────────────────────\n❯ \n──────────────────────────────\n  ⏵⏵ bypass permissions on · esc to interrupt · ↓ to manage\n";
    assert!(TuiSubmitStrategy::Claude.prompt_rendered(main));
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_terminal_view(main, main),
        TerminalViewState::MainConversation,
    );
}

#[test]
fn agy_busy_main_footer_is_not_subagent_navigation() {
    let main = "Working on the main turn\n──────────────────────────────\n> \n──────────────────────────────\n? for shortcuts · auto · esc to interrupt\n";
    assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(main));
    assert_eq!(
        TuiSubmitStrategy::Antigravity.inspect_terminal_view(main, main),
        TerminalViewState::MainConversation,
    );
}
