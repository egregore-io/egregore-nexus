use nexus_harness_antigravity::native::approval::{
    parse_agy_live_subagents, AgyLiveSubagentsSnapshot, AgyScreenSubagentRow,
};
use nexus_harness_antigravity::native::transcript::parse_hook_record;
use serde_json::json;

#[test]
fn parses_live_agy_subagent_rows_and_status_count() {
    let screen = "\
────────────────────────────────────────────────────────────────────────────────
  ● Agent(self: Shell Runner) · Gemini 4 Neon  Blocked · Bash · 5s
  ● Agent(Explore: Scan repo) · Gemini 4 Neon · Running · 13s
  ● Agent(Old: Finished) · Gemini 4 Neon · Done · 2s
────────────────────────────────────────────────────────────────────────────────
? for shortcuts                                         accept-edits · Gemini 4 Neon · high · 2 subagent(s)
";
    let snap = parse_agy_live_subagents(screen);
    assert_eq!(
        snap,
        AgyLiveSubagentsSnapshot {
            active_count: Some(2),
            rows: vec![
                AgyScreenSubagentRow {
                    who: "self: Shell Runner".into(),
                    model: Some("Gemini 4 Neon".into()),
                    status: Some("Blocked".into()),
                },
                AgyScreenSubagentRow {
                    who: "Explore: Scan repo".into(),
                    model: Some("Gemini 4 Neon".into()),
                    status: Some("Running".into()),
                },
            ],
        }
    );
}

#[test]
fn drops_rows_when_subagent_count_is_zero_and_parses_hook_at() {
    let zero_screen = "\
  ● Agent(self: Shell Runner) · Gemini 4 Neon · Running · 5s
esc to cancel · 0 subagent(s)
";
    let snap = parse_agy_live_subagents(zero_screen);
    assert_eq!(snap.active_count, Some(0));
    assert!(snap.rows.is_empty());

    let rec = parse_hook_record(
        &json!({
            "event": "SessionStart",
            "at": 1_795_947_816_500_u64,
            "payload": { "conversationId": "conv-sub-1" }
        }),
        64,
    );
    assert!(rec.valid);
    assert_eq!(rec.hook_at_ms, Some(1_795_947_816_500));
}
