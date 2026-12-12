//! T-1298: Claude composer parser must recognize our own paste when vertical wrapping pushes
//! the closing horizontal rule (`────`) off the bottom of the screen.

use nexus_pty::{ComposerInk, TuiSubmitStrategy};

#[test]
fn t1298_claude_composer_ink_for_paste_recognizes_vertical_overflow_without_bottom_border() {
    let written = "<nexus-batch>  <nexus id=\"m_eb28cb18253c4e7094ad659c2671a3a9\" from=\"review-check-reminder\" kind=\"notification\">Hourly reminder (set by Earl 2026-11-27): check every ticket in review in Lens and Nexus. For each: is a reviewer actually assigned and running; has it waited more than an hour without a verdict; has a PASS not been merged or packaged; has a HOLD not been picked up by its builder.</nexus>\n</nexus-batch>\n";

    // Simulated 61x25 Claude Code screen where the ~13-line wrapped paste fills the bottom of the
    // viewport and pushes the closing `────` horizontal rule off-screen (`full.closed == false`).
    let screen = "\
Some prior Claude output line 1\n\
Some prior Claude output line 2\n\
─────────────────────────────────────────────────────────────\n\
❯ <nexus-batch>  <nexus id=\"m_eb28cb18253c4e7094ad659c2671a3a9\"\n\
 from=\"review-check-reminder\" kind=\"notification\">Hourly remi\n\
nder (set by Earl 2026-11-27): check every ticket in review i\n\
n Lens and Nexus. For each: is a reviewer actually assigned a\n\
nd running; has it waited more than an hour without a verdict\n\
; has a PASS not been merged or packaged; has a HOLD not been\n\
 picked up by its builder.</nexus>";

    assert_eq!(
        TuiSubmitStrategy::Claude.composer_ink_for_paste(screen, screen, written),
        ComposerInk::Ink,
        "vertical overflow with our visibly painted paste must be recognized as ComposerInk::Ink"
    );

    // Must still return Hidden when a blocking dialog covers the screen.
    let dialog_screen = "\
─────────────────────────────────────────────────────────────\n\
❯ <nexus-batch>  <nexus id=\"m_eb28cb18253c4e7094ad659c2671a3a9\"\n\
Do you want to proceed?\n\
1. Yes\n\
2. No";
    assert_eq!(
        TuiSubmitStrategy::Claude.composer_ink_for_paste(dialog_screen, dialog_screen, written),
        ComposerInk::Hidden,
        "blocking dialog must never be mistaken for writable ComposerInk::Ink"
    );

    // Must still return Hidden when an unclosed composer does NOT hold our paste.
    let unrelated_screen = "\
─────────────────────────────────────────────────────────────\n\
❯ completely unrelated text in an unclosed frame";
    assert_eq!(
        TuiSubmitStrategy::Claude.composer_ink_for_paste(
            unrelated_screen,
            unrelated_screen,
            written
        ),
        ComposerInk::Hidden,
        "unrelated text in an unclosed composer must remain Hidden"
    );
}
