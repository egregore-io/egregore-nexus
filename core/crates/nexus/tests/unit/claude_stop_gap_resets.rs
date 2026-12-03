use super::*;

fn gap_tail_poll(owner: &ClaudeTurnCompletion, path: &Path) {
    let floor = owner.model_byte_floor(path).unwrap();
    // Production starts at its captured watermark. Reopening from zero would keep rediscovering
    // the malformed line and hide the later-pass reset bug this fixture must exercise.
    let read = ClaudeTranscriptRead::open_tail(path, floor, usize::MAX).unwrap();
    let models = read.response_models_after(floor);
    owner.observe_models(path, &models, Some(&read), true);
}

fn gap_append_malformed_with_hidden_new_input(path: &Path) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    writeln!(file, "not-json").unwrap();
    writeln!(file, "{}", gap_new_input()).unwrap();
}

fn gap_new_input() -> Value {
    json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
        "parentUuid":"assistant-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
        "message":{"role":"user","content":"[redacted]"}})
}

fn gap_assert_not_terminal(owner: &ClaudeTurnCompletion, case: &str) {
    assert!(
        owner.has_open_turn(),
        "{case}: poisoned current hook cannot acquire terminal authority through a reset"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle,
        "{case}"
    );
}

#[test]
fn t937_empty_ancestry_gap_poison_survives_same_hook_input_and_duplicate_hook() {
    for duplicate_hook in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = t937_owner(&path);
        // No root was parsed before the gap: prompt_id is still None when it is poisoned.
        gap_append_malformed_with_hidden_new_input(&path);
        gap_tail_poll(&owner, &path);
        if duplicate_hook {
            owner.observe_hooks(
                &[t937_hook("prompt-old", 200, 1796265008181)],
                Some(200),
                true,
            );
        }
        t937_write_rows(&path, &t937_native_rows());
        gap_tail_poll(&owner, &path);
        gap_assert_not_terminal(
            &owner,
            if duplicate_hook {
                "same hook repeated"
            } else {
                "same hook native anchor"
            },
        );
    }
}

#[test]
fn t937_gap_poison_survives_mismatched_native_input_ancestry_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    t937_write_rows(&path, &t937_native_rows()[..2]);
    gap_tail_poll(&owner, &path);
    gap_append_malformed_with_hidden_new_input(&path);
    gap_tail_poll(&owner, &path);
    // A mismatched native prompt may discard old nodes, but it cannot erase the current hook's
    // gap fence. Even a later same-hook root with fresh timestamps must remain non-authoritative.
    t937_write_rows(&path, &[gap_new_input()]);
    gap_tail_poll(&owner, &path);
    let mut rows = t937_native_rows();
    rows[0]["timestamp"] = json!("2026-12-03T02:30:12.900Z");
    rows[1]["timestamp"] = json!("2026-12-03T02:30:12.950Z");
    rows[2]["timestamp"] = json!("2026-12-03T02:30:12.990Z");
    t937_write_rows(&path, &rows);
    gap_tail_poll(&owner, &path);
    gap_assert_not_terminal(&owner, "mismatched native reset");
}

#[test]
fn t937_genuine_new_hook_prompt_can_admit_fresh_post_gap_native_ancestry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    t937_write_rows(&path, &t937_native_rows()[..2]);
    gap_tail_poll(&owner, &path);
    gap_append_malformed_with_hidden_new_input(&path);
    gap_tail_poll(&owner, &path);
    owner.observe_hooks(
        &[t937_hook("prompt-new", 200, 1796265013800)],
        Some(200),
        true,
    );
    let mut rows = t937_native_rows();
    rows[0]["uuid"] = json!("fresh-user");
    rows[0]["promptId"] = json!("prompt-new");
    rows[0]["timestamp"] = json!("2026-12-03T02:30:13.900Z");
    rows[1]["uuid"] = json!("fresh-assistant");
    rows[1]["parentUuid"] = json!("fresh-user");
    rows[1]["message"]["id"] = json!("fresh-api");
    rows[1]["timestamp"] = json!("2026-12-03T02:30:14.100Z");
    rows[2]["uuid"] = json!("fresh-interruption");
    rows[2]["parentUuid"] = json!("fresh-assistant");
    rows[2]["promptId"] = json!("prompt-new");
    rows[2]["interruptedMessageId"] = json!("fresh-api");
    rows[2]["timestamp"] = json!("2026-12-03T02:30:14.200Z");
    t937_write_rows(&path, &rows);
    gap_tail_poll(&owner, &path);
    assert!(
        !owner.has_open_turn(),
        "a genuine new hook is a distinct turn admission, not a poison reset bypass"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn t937_malformed_tail_after_verified_idle_becomes_unknown_not_stale_idle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    t937_write_rows(&path, &t937_native_rows());
    gap_tail_poll(&owner, &path);
    let idle = owner.observe_turn();
    assert_eq!(idle.state, nexus_contracts::TurnState::VerifiedIdle);
    gap_append_malformed_with_hidden_new_input(&path);
    gap_tail_poll(&owner, &path);
    let uncertain = owner.observe_turn();
    assert_eq!(
        uncertain.state,
        nexus_contracts::TurnState::Unknown,
        "an unread native input after idle cannot retain prior idle authority"
    );
    assert_ne!(
        uncertain.stamp, idle.stamp,
        "queue observation must publish the loss of idle authority"
    );
}
