use nexus_pty::{bus_paste::PasteView, TuiSubmitStrategy};
const BEFORE: &str = include_str!("fixtures/composer-paste/agy-1.5.18-before.txt");
const BATCH: &str = "<nexus-batch>\n<nexus id=\"m_t464\">fixture</nexus>\n</nexus-batch>";
fn derived(body: &str) -> PasteView {
    let mut lines: Vec<String> = BEFORE.lines().map(str::to_string).collect();
    let root = lines.iter().rposition(|line| line.trim() == ">").unwrap();
    let replacement: Vec<String> = body
        .split('\n')
        .enumerate()
        .map(|(i, line)| {
            if i == 0 {
                format!("> {line}")
            } else {
                line.into()
            }
        })
        .collect();
    lines.splice(root..=root, replacement);
    lines.truncate(38);
    PasteView {
        output_coherent: true,
        full: lines.join("\n"),
        non_dim: lines.join("\n"),
        cols: 120,
        rows: 38,
        cursor_row: root as u16,
        cursor_col: 2,
    }
}
#[test]
fn exact_batch_and_one_opaque_native_placeholder_are_only_view_candidates() {
    let strategy = TuiSubmitStrategy::Antigravity;
    let exact = derived(BATCH);
    assert!(strategy.owned_bus_paste(&exact, BATCH).is_some());
    assert!(strategy
        .owned_bus_paste(&exact, &BATCH.replace("m_t464", "m_other"))
        .is_none());
    let placeholder = derived("[Pasted text #71 +3 lines]");
    let witness = strategy.owned_bus_paste(&placeholder, BATCH).unwrap();
    assert_ne!(
        strategy
            .owned_bus_paste(&derived("[Pasted text #72 +3 lines]"), BATCH)
            .unwrap(),
        witness,
        "another placeholder must never inherit the first witness"
    );
    for body in [
        "manual [Pasted text #71 +3 lines]",
        "[Pasted text #71 +3 lines] manual",
        "[Pasted text #71 +3 lines]\nmore text",
        "[Pasted text #0 +3 lines]",
        "[Pasted text #71 +0 lines]",
        "[Pasted text]",
        "Compacting conversation… (99s · esc to cancel)",
    ] {
        assert!(
            strategy.owned_bus_paste(&derived(body), BATCH).is_none(),
            "{body}"
        );
    }
}
#[test]
fn transcript_auth_approval_and_output_gap_cannot_supply_a_composer_witness() {
    let strategy = TuiSubmitStrategy::Antigravity;
    let mut history = derived("");
    history.full = format!("{BATCH}\n{}", history.full);
    history.cursor_row += 3;
    assert!(strategy.owned_bus_paste(&history, BATCH).is_none());
    for text in [
        "Sign in with Google\n> enter verification code",
        "Allow this command?\n> 1. Allow\n  2. Deny",
        "```\n> [Pasted text #71 +3 lines]\n```",
    ] {
        let mut view = derived("");
        view.full = text.into();
        view.non_dim = text.into();
        view.cursor_row = 1;
        assert!(strategy.owned_bus_paste(&view, BATCH).is_none());
    }
    // Retained old input chrome is not authority while a real blocking banner is visible.
    for banner in [
        "Sign in with Google",
        "self needs approval for Bash",
        "Compacting conversation… (6s · esc to cancel)",
    ] {
        let mut blocked = derived(BATCH);
        blocked.full = format!("{banner}\n{}", blocked.full);
        blocked.cursor_row += 1;
        assert!(strategy.owned_bus_paste(&blocked, BATCH).is_none());
    }
    let mut gap = derived(BATCH);
    gap.output_coherent = false;
    assert!(strategy.owned_bus_paste(&gap, BATCH).is_none());
    let mut cursor = derived(BATCH);
    cursor.cursor_row = 37;
    assert!(strategy.owned_bus_paste(&cursor, BATCH).is_none());
}

#[test]
fn captured_native_placeholder_with_nbsp_and_cursor_blank_remains_exact() {
    // Text captured from real --bare CLI 2.1.328 at120x38; cursor coordinates are a derived
    // adversarial fixture here. Native sidecar captures separately establish actual coordinates.
    let pane = include_str!("fixtures/composer-paste/claude-2.1.328-placeholder.txt");
    let row = pane.lines().position(|l| l.starts_with('❯')).unwrap();
    let mut view = PasteView {
        output_coherent: true,
        full: pane.into(),
        non_dim: pane.into(),
        cols: 120,
        rows: 38,
        cursor_row: row as u16,
        cursor_col: 2,
    };
    let owned = TuiSubmitStrategy::Claude
        .owned_bus_paste(&view, BATCH)
        .unwrap();
    view.full = view.full.replace("#1 +3", "#2 +3");
    assert_ne!(
        TuiSubmitStrategy::Claude
            .owned_bus_paste(&view, BATCH)
            .unwrap(),
        owned
    );
    view.full = view.full.replace("[Pasted", "person's text [Pasted");
    assert!(TuiSubmitStrategy::Claude
        .owned_bus_paste(&view, BATCH)
        .is_none());
}

#[test]
fn transient_native_paste_toast_cannot_become_the_immutable_frame_witness() {
    let pane = include_str!("fixtures/composer-paste/claude-2.1.328-placeholder.txt");
    let row = pane.lines().position(|l| l.starts_with('❯')).unwrap();
    let mut view = PasteView {
        output_coherent: true,
        full: pane.into(),
        non_dim: pane.into(),
        cols: 120,
        rows: 38,
        cursor_row: row as u16,
        cursor_col: 27,
    };
    let ordinary = TuiSubmitStrategy::Claude
        .owned_bus_paste(&view, BATCH)
        .unwrap();
    let lines: Vec<_> = pane.lines().collect();
    view.full = format!(
        "{}\n  paste again to expand",
        lines[..lines.len() - 1].join("\n")
    );
    assert!(TuiSubmitStrategy::Claude
        .owned_bus_paste(&view, BATCH)
        .is_none());
    view.full = pane.into();
    assert_eq!(
        TuiSubmitStrategy::Claude
            .owned_bus_paste(&view, BATCH)
            .unwrap(),
        ordinary
    );
    view.full = format!("An unknown new dialog\n{}", view.full);
    view.cursor_row += 1;
    assert_ne!(
        TuiSubmitStrategy::Claude
            .owned_bus_paste(&view, BATCH)
            .unwrap(),
        ordinary
    );
}

#[test]
fn native_dialog_above_retained_root_never_grants_recovery_authority() {
    let pane = include_str!("fixtures/composer-paste/claude-2.1.328-placeholder.txt");
    let row = pane.lines().position(|l| l.starts_with('❯')).unwrap();
    for banner in [
        "Do you want to make this edit to fixture.rs?",
        "Do you want to create this file?",
        "Enter to select · Tab to switch",
        "Select login method",
    ] {
        let view = PasteView {
            output_coherent: true,
            full: format!("{banner}\n{pane}"),
            non_dim: format!("{banner}\n{pane}"),
            cols: 120,
            rows: 38,
            cursor_row: row as u16 + 1,
            cursor_col: 27,
        };
        assert!(
            TuiSubmitStrategy::Claude
                .owned_bus_paste(&view, BATCH)
                .is_none(),
            "{banner}"
        );
    }
}

#[test]
fn background_spinner_and_expansion_hint_do_not_replace_the_owned_witness() {
    let strategy = TuiSubmitStrategy::Claude;
    let fixture = |status: &str, footer: &str| {
        let full = format!(
            "{status}\n──────────────────────────\n❯ [Pasted text #11 +7 lines]\n──────────────────────────\n{footer}"
        );
        PasteView {
            output_coherent: true,
            non_dim: full.clone(),
            full,
            cols: 120,
            rows: 38,
            cursor_row: 2,
            cursor_col: 27,
        }
    };
    let original = fixture("* Waiting for 1 background agent to finish", "");
    let repaint = fixture("✻ Waiting for 2 background agents to finish", "");
    let with_toast = fixture(
        "✽ Waiting for 2 background agents to finish",
        "  paste again to expand",
    );
    let witness = strategy.owned_bus_paste(&original, BATCH).unwrap();
    assert_eq!(
        strategy.owned_bus_paste(&repaint, BATCH),
        Some(witness.clone())
    );
    assert!(strategy.owned_bus_paste(&with_toast, BATCH).is_none());
    assert_eq!(
        strategy.owned_bus_paste_for_recovery(&with_toast, BATCH),
        Some(witness.clone())
    );
    for mode_advice in [
        "  ⏵⏵ bypass permissions on",
        "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
        "  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← for agents · ↓ to manage",
    ] {
        let after_hint = fixture("* Waiting for 1 background agent to finish", mode_advice);
        assert_eq!(
            strategy.owned_bus_paste(&after_hint, BATCH),
            Some(witness.clone())
        );
    }
    let dialog = fixture(
        "* Waiting for 1 background agent to finish",
        "Do you want to make this edit?",
    );
    assert!(strategy
        .owned_bus_paste_for_recovery(&dialog, BATCH)
        .is_none());
    let changed = fixture(
        "* Waiting for 1 background agent to finish",
        "New interactive card",
    );
    assert_ne!(
        strategy.owned_bus_paste_for_recovery(&changed, BATCH),
        Some(witness)
    );
    let clock = "  ● main\n  ◯ general-purpose  Wait on fixture provider               ";
    let before_tick = fixture(
        "* Waiting for 1 background agent to finish",
        &format!("{clock}0s"),
    );
    let after_tick = fixture(
        "✻ Waiting for 1 background agent to finish",
        &format!("{clock}1m 2s"),
    );
    assert_eq!(
        strategy.owned_bus_paste(&before_tick, BATCH),
        strategy.owned_bus_paste(&after_tick, BATCH)
    );
    let changed_task = fixture(
        "* Waiting for 1 background agent to finish",
        "  ● main\n  ◯ general-purpose  A different task                  1s",
    );
    assert_ne!(
        strategy.owned_bus_paste(&before_tick, BATCH),
        strategy.owned_bus_paste(&changed_task, BATCH)
    );
}
