//! T-395 RED/GREEN control for a refused `/compact` (live run28). Written against the API both
//! 74db25fa and its fix-forward share, so it compiles on both: on 74db25fa the refusal record
//! yields no compaction signal at all (the episode stays open), after the fix it yields one that
//! carries Claude's words.
//!
//! Run: `cargo test -p nexus-harness-claude --test native_compaction_refusal`

use nexus_harness_claude::native::transcript::parse_transcript_value;
use serde_json::json;

#[test]
fn a_refused_compact_record_is_a_compaction_signal_with_claudes_words() {
    let refusal = json!({
        "parentUuid": "p2", "isSidechain": false, "type": "system", "subtype": "local_command",
        "content": "<local-command-stdout>Not enough messages to compact.</local-command-stdout>",
        "level": "info", "uuid": "u2", "timestamp": "2026-11-28T07:23:31.000Z",
        "sessionId": "claude-native-1"
    });
    let marker = parse_transcript_value(&refusal).and_then(|record| record.compaction);
    let marker =
        marker.expect("the refusal must be a compaction signal, or the episode never closes");
    assert_eq!(
        marker.summary.as_deref(),
        Some("Not enough messages to compact.")
    );
}
