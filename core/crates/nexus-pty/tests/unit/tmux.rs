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

include!("owned_bus_paste.rs");
