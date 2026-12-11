use super::*;

pub(super) const RETAINED_QUEUE_ORPHAN_GRACE: Duration = Duration::from_millis(300);
pub(super) const RETAINED_QUEUE_UNKNOWN_TURN_GRACE: Duration = Duration::from_millis(1_500);
pub(super) const MODEL_QUEUE_LANE_WAIT: Duration = Duration::from_millis(300);
pub(super) const QUEUED_SETTLEMENT_RECHECK: Duration = Duration::from_millis(50);

#[test]
fn claude_lifecycle_stats_rearm_delivery() {
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        session_start_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        turn_end_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        compaction_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        user_input_events: 1,
        ..Default::default()
    }));
    assert!(!should_ring_delivery_for_stats(ClaudeForwarderStats {
        text_events: 1,
        ..Default::default()
    }));
}

#[test]
fn claude_lifecycle_stats_select_archive_event() {
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            session_start_events: 1,
            ..Default::default()
        }),
        Some("SessionStart".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            turn_end_events: 1,
            ..Default::default()
        }),
        Some("Stop".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            compaction_events: 1,
            turn_end_events: 1,
            ..Default::default()
        }),
        Some("Compact".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            user_input_events: 1,
            ..Default::default()
        }),
        None
    );
}

// T-937: metadata from the real native interruption recorded 66 ms after the Stop request.
// Identifiers and input/output bodies are minimized; only native relationships/time survive.
const T937_NATIVE_INTERRUPTION: &str =
    include_str!("../fixtures/claude-interruption-minimized.jsonl");

struct T937ModelCapture {
    profile: nexus_contracts::model_report::ModelProfileIdentity,
}
impl nexus_contracts::model_report::ModelObservationSink for T937ModelCapture {
    fn accepts_profile(
        &self,
        profile: &nexus_contracts::model_report::ModelProfileIdentity,
    ) -> bool {
        self.profile.matches(profile)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        root == "native"
    }
    fn observe(&self, _update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
        true
    }
    fn revoke(&self) {}
}

fn t937_native_rows() -> Vec<Value> {
    T937_NATIVE_INTERRUPTION
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn t937_hook(prompt: &str, offset: u64, at: u64) -> ClaudeHookRecord {
    nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event":"UserPromptSubmit", "at":at,
            "payload":{"session_id":"native","prompt_id":prompt,"prompt":"[redacted]"}
        }),
        offset,
    )
}

fn t937_owner(path: &Path) -> ClaudeTurnCompletion {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(T937ModelCapture {
        profile: profile.identity().clone(),
    });
    let pair = profile.capture(sink).unwrap();
    let source = nexus_harness_claude::native::model_reporting::capture_response_source(
        &path.with_extension("no-hooks"),
        0,
        Some("native"),
        Some(("native", path)),
    )
    .unwrap()
    .unwrap();
    assert!(owner.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));
    owner.observe_hooks(
        &[t937_hook("prompt-old", 100, 1796265008181)],
        Some(100),
        true,
    );
    owner
}

fn t937_write_rows(path: &Path, rows: &[Value]) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    for row in rows {
        writeln!(file, "{row}").unwrap();
    }
}

fn t937_poll(owner: &ClaudeTurnCompletion, path: &Path) {
    let read = ClaudeTranscriptRead::open(path).unwrap();
    let floor = owner.model_byte_floor(path).unwrap();
    owner.observe_models(path, &read.response_models_after(floor), Some(&read), true);
}

#[test]
fn t937_structured_native_interruption_ends_exact_open_claude_turn_without_stop_hook() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let rows = t937_native_rows();
    t937_write_rows(&path, &rows[..2]);
    t937_poll(&owner, &path);
    assert!(owner.has_open_turn());
    let before = owner.snapshot();
    t937_write_rows(&path, &rows[2..]);
    t937_poll(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle,
        "native harness interruption at +66 ms is terminal without a later Stop hook"
    );
    assert!(!owner.has_open_turn());
    assert!(owner.snapshot() > before);
    let terminal_generation = owner.snapshot();
    t937_write_rows(&path, &rows[2..]);
    t937_poll(&owner, &path);
    assert_eq!(
        owner.snapshot(),
        terminal_generation,
        "duplicate native interruption is not another boundary"
    );
    // Replaying the opened source cannot terminalize a later hook prompt.
    owner.observe_hooks(
        &[t937_hook("prompt-new", 200, 1796265012813)],
        Some(200),
        true,
    );
    t937_poll(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::NativeOpen
    );
}

#[test]
fn t937_native_interruption_rejects_plaintext_foreign_stale_and_wrong_ancestry() {
    for case in [
        "plaintext",
        "foreign",
        "sidechain",
        "wrong-message",
        "wrong-parent",
        "wrong-prompt",
        "old-time",
        "non-harness",
        "conflicting-root",
        "duplicate-record-id",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = t937_owner(&path);
        let mut rows = t937_native_rows();
        let terminal = &mut rows[2];
        match case {
            "plaintext" => {
                terminal
                    .as_object_mut()
                    .unwrap()
                    .remove("interruptedMessageId");
                terminal["message"]["content"] =
                    json!([{"type":"text","text":"[Request interrupted by user]"}]);
            }
            "foreign" => terminal["sessionId"] = json!("foreign-root"),
            "sidechain" => terminal["isSidechain"] = json!(true),
            "wrong-message" => terminal["interruptedMessageId"] = json!("different-api-message"),
            "wrong-parent" => terminal["parentUuid"] = json!("root-user-old"),
            "wrong-prompt" => terminal["promptId"] = json!("different-prompt"),
            "old-time" => terminal["timestamp"] = json!("2026-12-03T02:30:08.000Z"),
            "non-harness" => terminal["rowSource"] = json!("user"),
            "conflicting-root" => terminal["session_id"] = json!("foreign-root"),
            "duplicate-record-id" => terminal["uuid"] = json!("assistant-old"),
            _ => unreachable!(),
        }
        t937_write_rows(&path, &rows);
        t937_poll(&owner, &path);
        assert!(
            owner.has_open_turn(),
            "{case} cannot prove native termination"
        );
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle,
            "{case}"
        );
    }
}

#[test]
fn t937_old_interruption_never_closes_newer_hook_or_native_input() {
    for hook_already_arrived in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = t937_owner(&path);
        let mut rows = t937_native_rows();
        rows.push(json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"interrupt-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"[redacted]"}}));
        if hook_already_arrived {
            owner.observe_hooks(
                &[t937_hook("prompt-new", 200, 1796265013407)],
                Some(200),
                true,
            );
        }
        t937_write_rows(&path, &rows);
        t937_poll(&owner, &path);
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle,
            "the +66 ms old interruption must not close the +107 ms new native input"
        );
        if hook_already_arrived {
            assert!(owner.has_open_turn());
        } else {
            assert_eq!(
                owner.observe_turn().state,
                nexus_contracts::TurnState::Unknown
            );
            owner.observe_hooks(
                &[t937_hook("prompt-new", 200, 1796265013407)],
                Some(200),
                true,
            );
            assert_eq!(
                owner.observe_turn().state,
                nexus_contracts::TurnState::NativeOpen
            );
        }
    }
}

#[test]
fn t1254_stop_snapshot_cannot_settle_after_new_native_input_before_its_hook() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();
    let rows = vec![
        t937_native_rows()[0].clone(),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"root-user-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"new native prompt"}}),
    ];
    t937_write_rows(&path, &rows);
    t937_poll(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);
    assert!(owner.has_open_turn(), "the predecessor's submit hook is still the latest hook");

    assert!(
        !owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a prior Stop snapshot cannot publish idle across a newer native input"
    );
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);
}

#[test]
fn t1254_stop_snapshot_cannot_settle_after_distinct_input_in_the_same_millisecond() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let old = t937_native_rows()[0].clone();
    t937_write_rows(&path, std::slice::from_ref(&old));
    t937_poll(&owner, &path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();

    t937_write_rows(&path, &[json!({
        "type":"user", "isSidechain":false, "sessionId":"native", "uuid":"root-user-new",
        "parentUuid":"root-user-old", "promptId":"prompt-new", "timestamp":old["timestamp"],
        "message":{"role":"user", "content":"a distinct queued prompt"}
    })]);
    t937_poll(&owner, &path);
    assert!(owner.has_open_turn(), "the new submit hook has not arrived yet");
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);

    assert!(
        !owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a distinct native input invalidates the prior Stop even at the same timestamp"
    );
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);
}

#[test]
fn t1254_stop_cannot_settle_hook_when_native_input_was_already_ahead_at_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    t937_write_rows(&path, &[
        t937_native_rows()[0].clone(),
        json!({"type":"user", "isSidechain":false, "sessionId":"native", "uuid":"root-user-new",
            "parentUuid":"root-user-old", "promptId":"prompt-new", "timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user", "content":"a distinct queued prompt"}}),
    ]);
    t937_poll(&owner, &path);
    assert!(owner.has_open_turn(), "the new submit hook has not arrived yet");
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);

    if let Some(stop) = owner.open_turn_snapshot_for_stop() {
        assert!(
            !owner.close_interrupted_open_turn_returned_to_composer(&stop),
            "a new Stop snapshot cannot prove idle for a stale hook when native input is ahead"
        );
    }
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);
}

#[test]
fn t1254_stop_can_settle_after_first_native_root_for_the_same_open_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();

    t937_write_rows(&path, &t937_native_rows()[..1]);
    t937_poll(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::NativeOpen);
    assert!(
        owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a delayed matching native root confirms the captured prompt, not a successor"
    );
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::VerifiedIdle);
}

#[test]
fn t937_native_interruption_respects_eof_history_and_exact_source_continuity() {
    for case in [
        "historical",
        "foreign-path",
        "replaced-file",
        "changed-prefix",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        if case == "historical" {
            t937_write_rows(&path, &t937_native_rows());
        }
        let owner = t937_owner(&path);
        match case {
            "historical" => t937_poll(&owner, &path),
            "foreign-path" => {
                let other = dir.path().join("foreign.jsonl");
                std::fs::write(&other, T937_NATIVE_INTERRUPTION).unwrap();
                let read = ClaudeTranscriptRead::open(&other).unwrap();
                owner.observe_models(&other, &read.response_models_after(0), Some(&read), true);
            }
            "replaced-file" => {
                std::fs::rename(&path, dir.path().join("old.jsonl")).unwrap();
                std::fs::write(&path, T937_NATIVE_INTERRUPTION).unwrap();
                t937_poll(&owner, &path);
            }
            "changed-prefix" => {
                t937_write_rows(&path, &t937_native_rows()[..2]);
                t937_poll(&owner, &path);
                let bytes = std::fs::read(&path).unwrap();
                let mut changed = bytes.clone();
                let position = changed
                    .windows(b"api-old".len())
                    .position(|w| w == b"api-old")
                    .unwrap();
                changed[position] = b'z';
                std::fs::write(&path, &changed).unwrap();
                t937_write_rows(&path, &t937_native_rows()[2..]);
                t937_poll(&owner, &path);
            }
            _ => unreachable!(),
        }
        assert!(
            owner.has_open_turn(),
            "{case} is not live terminal authority"
        );
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle,
            "{case}"
        );
    }
}

#[test]
fn t937_partial_native_tail_never_promotes_interrupted_owner_to_verified_idle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    t937_write_rows(&path, &t937_native_rows());
    let read = ClaudeTranscriptRead::open(&path).unwrap();
    owner.observe_models(&path, &read.response_models_after(0), Some(&read), false);
    assert!(
        owner.has_open_turn(),
        "a partial tail may hide a newer native input"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn t937_native_interruption_ancestry_capacity_exhaustion_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let mut rows = t937_native_rows();
    rows.pop();
    let mut parent = "assistant-old".to_owned();
    for index in 0..4097 {
        let id = format!("link-{index}");
        rows.push(
            json!({"type":"system","isSidechain":false,"sessionId":"native","uuid":id,
            "parentUuid":parent,"timestamp":"2026-12-03T02:30:10.000Z"}),
        );
        parent = id;
    }
    rows.push(
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"last-assistant",
        "parentUuid":parent,"timestamp":"2026-12-03T02:30:11.000Z",
        "message":{"role":"assistant","id":"last-api","content":[]}}),
    );
    let mut terminal = t937_native_rows().pop().unwrap();
    terminal["parentUuid"] = json!("last-assistant");
    terminal["interruptedMessageId"] = json!("last-api");
    rows.push(terminal);
    t937_write_rows(&path, &rows);
    t937_poll(&owner, &path);
    assert!(
        owner.has_open_turn(),
        "capacity exhaustion must never evict ancestry and accept an old marker as fresh"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[path = "claude_stop_fast_poll.rs"]
mod stop_fast_poll_tests;

#[path = "claude_stop_gap_resets.rs"]
mod stop_gap_reset_tests;

#[test]
fn t937_malformed_middle_cannot_hide_new_input_after_native_interruption() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    t937_write_rows(&path, &t937_native_rows());
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "not-json").unwrap();
    writeln!(
        file,
        "{}",
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
        "parentUuid":"interrupt-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
        "message":{"role":"user","content":"[redacted]"}})
    )
    .unwrap();
    drop(file);
    // The existing model scanner recovers after malformed lines and reports EOF. The typed
    // turn scanner must independently refuse terminal authority rather than inherit that EOF.
    let read = ClaudeTranscriptRead::open(&path).unwrap();
    let models = read.response_models_after(0);
    assert_eq!(read.scanned_end(), read.len());
    owner.observe_models(&path, &models, Some(&read), true);
    assert!(
        owner.has_open_turn(),
        "unread turn metadata cannot prove absence of a newer native input"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn t937_corrupt_first_record_between_polls_blocks_later_old_interruption() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let old = t937_native_rows();
    t937_write_rows(&path, &old[..2]);
    t937_poll(&owner, &path);
    let anchored_floor = owner.model_byte_floor(&path).unwrap();
    assert!(owner.has_open_turn());

    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "not-json").unwrap();
    writeln!(
        file,
        "{}",
        json!({
            "type":"user", "isSidechain":false, "sessionId":"native",
            "uuid":"root-user-new", "parentUuid":"assistant-old", "promptId":"prompt-new",
            "timestamp":"2026-12-03T02:30:12.813Z", "message":{"role":"user","content":"[redacted]"}
        })
    )
    .unwrap();
    drop(file);
    // The production tail begins after the previously anchored input/assistant. Corruption
    // is its FIRST row, so this pass has no typed records and cannot enter native authority.
    let read = ClaudeTranscriptRead::open_tail(&path, anchored_floor, 1_048_576).unwrap();
    let (typed, complete) = read.native_turn_records_after(anchored_floor);
    assert!(typed.is_empty());
    assert!(!complete);
    let models = read.response_models_after(anchored_floor);
    assert_eq!(read.scanned_end(), read.len());
    owner.observe_models(&path, &models, Some(&read), true);
    let skipped_floor = owner.model_byte_floor(&path).unwrap();
    assert_eq!(skipped_floor, read.len());
    assert!(skipped_floor > anchored_floor);

    // A later complete tail can contain only the old interruption. Advancing the model
    // watermark over the corrupt pass must not restore that old prompt's terminal authority.
    t937_write_rows(&path, &old[2..]);
    let read = ClaudeTranscriptRead::open_tail(&path, skipped_floor, 1_048_576).unwrap();
    let (typed, complete) = read.native_turn_records_after(skipped_floor);
    assert_eq!(typed.len(), 1);
    assert!(complete);
    owner.observe_models(
        &path,
        &read.response_models_after(skipped_floor),
        Some(&read),
        true,
    );
    assert!(
        owner.has_open_turn(),
        "an empty corrupt poll must poison old interruption ancestry"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn t937_old_root_replay_cannot_reanchor_after_a_newer_native_input() {
    for split_pass in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = t937_owner(&path);
        let old = t937_native_rows();
        t937_write_rows(&path, &old[..2]);
        if split_pass {
            t937_poll(&owner, &path);
        }
        t937_write_rows(
            &path,
            &[
                json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"assistant-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"[redacted]"}}),
            ],
        );
        if split_pass {
            t937_poll(&owner, &path);
        }
        // Exact old native rows copied beyond the current append floor are still historical.
        t937_write_rows(&path, &old);
        t937_poll(&owner, &path);
        assert!(
            owner.has_open_turn(),
            "old copied ancestry cannot close work accepted for a newer native prompt"
        );
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle
        );
    }
}

fn t1130_bridge_paths(dir: &Path) -> ClaudeNativeBridgePaths {
    ClaudeNativeBridgePaths {
        bridge_dir: dir.to_path_buf(),
        settings_path: dir.join("settings.json"),
        hook_log_path: dir.join("hooks.jsonl"),
        message_delta_log_path: dir.join("message_display.jsonl"),
        identity_path: dir.join("identity.env"),
        statusline_path: dir.join("statusline.json"),
    }
}

fn t1130_append_session_start(hooks_path: &Path, sid: &str, transcript: &Path) -> ClaudeHookRecord {
    use std::io::Write;
    let payload = json!({
        "event": "SessionStart",
        "at": 1796695280838_u64,
        "payload": {
            "session_id": sid,
            "transcript_path": transcript.to_string_lossy(),
            "source": "resume"
        }
    });
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(hooks_path)
        .unwrap();
    writeln!(file, "{payload}").unwrap();
    drop(file);
    let end_offset = std::fs::metadata(hooks_path).unwrap().len();
    nexus_harness_claude::native::transcript::parse_hook_record(&payload, end_offset)
}

#[test]
fn t1130_deferred_attach_binds_same_id_session_start_seen_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = t1130_bridge_paths(dir.path());
    let transcript = dir.path().join("seed-session.jsonl");
    std::fs::write(&transcript, "").unwrap();
    // Pre-existing historical hook record before cold respawn.
    let _old = t1130_append_session_start(&paths.hook_log_path, "seed-session", &transcript);

    let owner = ClaudeTurnCompletion::for_resume(
        Some("seed-session".into()),
        Some(paths.hook_log_path.clone()),
    );
    // Simulate cold-boot defer_online window: fresh SessionStart arrives and forwarder advances
    // state.offset past it BEFORE model reporting is attached.
    let fresh = t1130_append_session_start(&paths.hook_log_path, "seed-session", &transcript);
    let file_len = std::fs::metadata(&paths.hook_log_path).unwrap().len();
    owner.observe_hooks(&[fresh], Some(file_len), true);

    let captured = owner.capture_model_source(&paths, None).unwrap();
    match captured {
        ClaudeModelSource::Ready(source) => {
            assert_eq!(source.root(), "seed-session");
        }
        ClaudeModelSource::Pending { .. } => {
            panic!("T-1130: deferred attach must bind same-ID SessionStart observed before Online");
        }
    }
}

#[test]
fn t1130_deferred_attach_binds_rotated_id_session_start_seen_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = t1130_bridge_paths(dir.path());
    let old_transcript = dir.path().join("old-session.jsonl");
    let new_transcript = dir.path().join("rotated-session.jsonl");
    std::fs::write(&old_transcript, "").unwrap();
    std::fs::write(&new_transcript, "").unwrap();
    let _old = t1130_append_session_start(&paths.hook_log_path, "old-session", &old_transcript);

    let owner = ClaudeTurnCompletion::for_resume(
        Some("old-session".into()),
        Some(paths.hook_log_path.clone()),
    );
    let fresh = t1130_append_session_start(&paths.hook_log_path, "rotated-session", &new_transcript);
    let file_len = std::fs::metadata(&paths.hook_log_path).unwrap().len();
    owner.observe_hooks(&[fresh], Some(file_len), true);

    let captured = owner
        .capture_model_source(&paths, Some(("old-session", old_transcript.as_path())))
        .unwrap();
    match captured {
        ClaudeModelSource::Ready(source) => {
            assert_eq!(source.root(), "rotated-session");
        }
        ClaudeModelSource::Pending { .. } => {
            panic!("T-1130: deferred attach must bind rotated SessionStart observed before Online");
        }
    }
}

#[test]
fn t1130_deferred_attach_fails_closed_on_conflicting_session_starts_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = t1130_bridge_paths(dir.path());
    let t_a = dir.path().join("sid-a.jsonl");
    let t_b = dir.path().join("sid-b.jsonl");
    std::fs::write(&t_a, "").unwrap();
    std::fs::write(&t_b, "").unwrap();
    std::fs::write(&paths.hook_log_path, "").unwrap();

    let owner = ClaudeTurnCompletion::for_resume(
        Some("sid-seed".into()),
        Some(paths.hook_log_path.clone()),
    );
    let r1 = t1130_append_session_start(&paths.hook_log_path, "sid-a", &t_a);
    let r2 = t1130_append_session_start(&paths.hook_log_path, "sid-b", &t_b);
    let file_len = std::fs::metadata(&paths.hook_log_path).unwrap().len();
    owner.observe_hooks(&[r1, r2], Some(file_len), true);

    let err = owner.capture_model_source(&paths, None);
    assert!(
        err.is_err(),
        "T-1130: conflicting fresh SessionStart IDs before deferred attach must still fail closed"
    );
}

#[test]
fn t1254_claude_21334_attachment_chain_and_tool_use_interrupt_closes_open_turn() {
    // Real Claude Code 2.1.334 transcript shape observed on live sessions:
    // 1. `user` input row at T
    // 2. `attachment` rows chained via parentUuid with timestamps slightly earlier than `user`
    // 3. `assistant` row (tool_use) parented to the last `attachment`
    // 4. `user` tool_result row (`Link`) parented to `assistant`
    // 5. `user` harness interruption row (`interruptedMessageId` matching `assistant`) parented to `tool_result`
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let rows = vec![
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "u-root",
            "parentUuid": null,
            "promptId": "prompt-old",
            "timestamp": "2026-12-03T02:30:08.500Z",
            "message": {"role": "user", "content": "run a command"}
        }),
        json!({
            "type": "attachment",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "att-1",
            "parentUuid": "u-root",
            "timestamp": "2026-12-03T02:30:08.467Z"
        }),
        json!({
            "type": "attachment",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "att-2",
            "parentUuid": "att-1",
            "timestamp": "2026-12-03T02:30:08.520Z"
        }),
        json!({
            "type": "assistant",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "asst-1",
            "parentUuid": "att-2",
            "timestamp": "2026-12-03T02:30:09.100Z",
            "message": {
                "id": "msg-tool-1",
                "role": "assistant",
                "model": "claude-opus-5-5",
                "content": [{"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"command": "sleep 10"}}]
            }
        }),
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "tool-res-1",
            "parentUuid": "asst-1",
            "promptId": "prompt-old",
            "timestamp": "2026-12-03T02:30:10.000Z",
            "message": {
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": "toolu_1", "content": "rejected"}]
            }
        }),
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "int-1",
            "parentUuid": "tool-res-1",
            "promptId": "prompt-old",
            "rowSource": "harness",
            "interruptedMessageId": "msg-tool-1",
            "timestamp": "2026-12-03T02:30:10.005Z",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]
            }
        }),
    ];
    t937_write_rows(&path, &rows);
    t937_poll(&owner, &path);
    assert!(
        !owner.has_open_turn(),
        "T-1254: attachment chain + tool_result + harness interruption must close the open turn"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn t1254_attachment_chain_rejects_stale_assistant_message_id_and_sidechain_links() {
    for case in ["stale-earlier-msg", "sidechain-attachment", "backdated-interrupt"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = t937_owner(&path);
        let mut rows = vec![
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "u-root",
                "parentUuid": null,
                "promptId": "prompt-old",
                "timestamp": "2026-12-03T02:30:08.500Z",
                "message": {"role": "user", "content": "step"}
            }),
            json!({
                "type": "attachment",
                "isSidechain": case == "sidechain-attachment",
                "sessionId": "native",
                "uuid": "att-1",
                "parentUuid": "u-root",
                "timestamp": "2026-12-03T02:30:08.480Z"
            }),
            json!({
                "type": "assistant",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "asst-1",
                "parentUuid": "att-1",
                "timestamp": "2026-12-03T02:30:09.000Z",
                "message": {"id": "msg-1", "role": "assistant", "model": "claude-opus-5-5", "content": []}
            }),
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "tr-1",
                "parentUuid": "asst-1",
                "promptId": "prompt-old",
                "timestamp": "2026-12-03T02:30:09.200Z",
                "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "ok"}]}
            }),
            json!({
                "type": "assistant",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "asst-2",
                "parentUuid": "tr-1",
                "timestamp": "2026-12-03T02:30:09.500Z",
                "message": {"id": "msg-2", "role": "assistant", "model": "claude-opus-5-5", "content": []}
            }),
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "tr-2",
                "parentUuid": "asst-2",
                "promptId": "prompt-old",
                "timestamp": "2026-12-03T02:30:09.700Z",
                "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t2", "content": "rejected"}]}
            }),
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "int-1",
                "parentUuid": "tr-2",
                "promptId": "prompt-old",
                "rowSource": "harness",
                "interruptedMessageId": if case == "stale-earlier-msg" { "msg-1" } else { "msg-2" },
                "timestamp": if case == "backdated-interrupt" { "2026-12-03T02:30:09.600Z" } else { "2026-12-03T02:30:09.800Z" },
                "message": {"role": "user", "content": [{"type": "text", "text": "[Request interrupted by user]"}]}
            }),
        ];
        if case == "sidechain-attachment" {
            rows[6]["interruptedMessageId"] = json!("msg-2");
        }
        t937_write_rows(&path, &rows);
        t937_poll(&owner, &path);
        assert!(
            owner.has_open_turn(),
            "T-1254 negative control ({case}) must remain open"
        );
    }
}

#[test]
fn t1255_reused_prompt_id_on_queued_submit_closes_on_fresh_stop_and_rejects_stale_stop() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let submit = |pid: &str, offset: u64, at: u64| {
        nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({
                "event": "UserPromptSubmit",
                "at": at,
                "payload": {"session_id": "native", "prompt_id": pid, "prompt": "hello"}
            }),
            offset,
        )
    };
    let stop = |pid: &str, offset: u64, at: u64| {
        nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({
                "event": "Stop",
                "at": at,
                "payload": {"session_id": "native", "prompt_id": pid, "stop_hook_active": false}
            }),
            offset,
        )
    };

    // Exact PA 8.2 live hooks.jsonl sequence (00:00:34 -> 00:01:03):
    // Turn 1 opens and closes with prompt_id `13d6773d`.
    owner.observe_hooks(&[submit("13d6773d", 100, 1_000)], Some(100), true);
    assert!(owner.has_open_turn());
    owner.observe_hooks(&[stop("13d6773d", 200, 2_000)], Some(200), true);
    assert!(!owner.has_open_turn());

    // Turn 2 (queued mid-turn) fires UserPromptSubmit reusing prior closed prompt_id `13d6773d`,
    // then finishes with Stop carrying a fresh prompt_id `a17fa1b1`.
    owner.observe_hooks(&[submit("13d6773d", 300, 2_014)], Some(300), true);
    assert!(owner.has_open_turn());
    owner.observe_hooks(&[stop("13d6773d", 350, 2_000)], Some(350), true);
    assert!(
        owner.has_open_turn(),
        "the previous turn's delayed Stop is not proof that its reused-ID successor ended"
    );
    owner.observe_hooks(&[stop("a17fa1b1", 400, 10_000)], Some(400), true);
    assert!(
        !owner.has_open_turn(),
        "T-1255: Stop with fresh prompt_id must close sole open turn whose UserPromptSubmit reused a prior closed prompt_id"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );

    // Negative control 1: a late/duplicate Stop carrying an ALREADY-CLOSED prompt_id (`13d6773d`)
    // must NEVER close a newer turn opened with a fresh prompt_id (`fresh-3`).
    owner.observe_hooks(&[submit("fresh-3", 500, 11_000)], Some(500), true);
    assert!(owner.has_open_turn());
    owner.observe_hooks(&[stop("13d6773d", 600, 11_500)], Some(600), true);
    assert!(
        owner.has_open_turn(),
        "stale Stop for already-closed prompt_id must not close fresh open turn"
    );
    owner.observe_hooks(&[stop("fresh-3", 700, 12_000)], Some(700), true);
    assert!(!owner.has_open_turn());

    // Negative control 2: overlapping submits (ambiguous) with mismatched Stop must stay open.
    owner.observe_hooks(&[submit("13d6773d", 800, 13_000)], Some(800), true);
    owner.observe_hooks(&[submit("13d6773d", 900, 13_100)], Some(900), true);
    owner.observe_hooks(&[stop("brand-new-overlap", 1000, 14_000)], Some(1000), true);
    assert!(
        owner.has_open_turn(),
        "ambiguous overlapping turns must not close on mismatched Stop"
    );
}

#[test]
fn t1255_session_start_compact_clears_open_turn_while_startup_stays_fail_closed() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let submit = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "UserPromptSubmit",
            "at": 1_000,
            "payload": {"session_id": "native", "prompt_id": "p1", "prompt": "hello"}
        }),
        100,
    );
    owner.observe_hooks(&[submit], Some(100), true);
    assert!(owner.has_open_turn());

    // SessionStart(source="startup") on same session while open stays fail-closed.
    let startup = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "SessionStart",
            "at": 1_500,
            "payload": {"session_id": "native", "source": "startup"}
        }),
        150,
    );
    owner.observe_hooks(&[startup], Some(150), true);
    assert!(
        owner.has_open_turn(),
        "SessionStart(startup) must not close an open turn"
    );

    // An operator `/compact` (manual PreCompact, which Claude only runs between turns) followed
    // by SessionStart(source="compact") proves the still-open turn is stale and clears it.
    let manual = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact",
            "at": 1_800,
            "payload": {"session_id": "native", "prompt_id": "pc-manual", "trigger": "manual"}
        }),
        180,
    );
    owner.observe_hooks(&[manual], Some(180), true);
    assert!(owner.has_open_turn(), "PreCompact alone does not end a turn");
    let compact = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "SessionStart",
            "at": 2_000,
            "payload": {"session_id": "native", "source": "compact"}
        }),
        200,
    );
    owner.observe_hooks(&[compact], Some(200), true);
    assert!(
        !owner.has_open_turn(),
        "T-1255: SessionStart(source=compact) must clear stuck open turn"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

struct T1255NoopObserver;
#[async_trait::async_trait]
impl nexus_pty::TurnAcceptanceObserver for T1255NoopObserver {
    async fn accepted(&self) {}
}

#[tokio::test]
async fn t1255_manual_hook_for_other_instructions_cannot_credit_queued_compact() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let queued = owner.register_accepted_input(
        "/compact keep the build output", Arc::new(T1255NoopObserver),
    );
    let hook = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact", "at": 5_000,
            "payload": {
                "session_id": "native", "trigger": "manual",
                "custom_instructions": "keep the device enrollment notes"
            }
        }),
        200,
    );
    owner.observe_hooks(&[hook], Some(200), true);
    assert!(
        !queued.has_bound_receipt() && !queued.was_accepted(),
        "a manual compaction with different custom instructions is not this queued /compact"
    );
}

#[test]
fn t1255_delayed_manual_compact_completion_cannot_clear_newer_native_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = t937_owner(&path);
    let pre = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({"event":"PreCompact", "at":1796265011000_u64,
               "payload":{"session_id":"native","trigger":"manual"}}),
        200,
    );
    owner.observe_hooks(&[pre], Some(200), true);

    // The transcript reader observes the successor first, before its submit hook.
    t937_write_rows(&path, &[
        t937_native_rows()[0].clone(),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"root-user-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"new native prompt"}}),
    ]);
    t937_poll(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);

    // The compact completion was written earlier than the successor input, but
    // reaches the turn tracker later because hooks and transcript have separate readers.
    let completed = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({"event":"SessionStart", "at":1796265012000_u64,
               "payload":{"session_id":"native","source":"compact"}}),
        300,
    );
    owner.observe_hooks(&[completed], Some(300), true);
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle,
        "a manual compact completion cannot promote the lane to idle across newer native input"
    );
}

#[tokio::test]
async fn t1255_auto_compaction_does_not_credit_pending_manual_compact() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let reg = owner.register_accepted_input("/compact", Arc::new(T1255NoopObserver));
    let auto = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact",
            "at": 5_000,
            "payload": {"session_id": "native", "prompt_id": "other-turn", "trigger": "auto"}
        }),
        200,
    );
    owner.observe_hooks(&[auto], Some(200), true);
    assert!(
        !reg.has_bound_receipt() && !reg.was_accepted(),
        "automatic compaction is not a receipt for a pending user /compact"
    );
}

#[test]
fn t1255_delayed_manual_compact_completion_cannot_clear_newer_submit_hook() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let mut observe = |offset, payload| {
        let hook =
            nexus_harness_claude::native::transcript::parse_hook_record(&payload, offset);
        owner.observe_hooks(&[hook], Some(offset), true);
    };
    observe(
        100,
        json!({"event":"UserPromptSubmit", "at":1_000,
               "payload":{"session_id":"native","prompt_id":"old","prompt":"old prompt"}}),
    );
    observe(
        200,
        json!({"event":"PreCompact", "at":2_000,
               "payload":{"session_id":"native","trigger":"manual"}}),
    );
    observe(
        300,
        json!({"event":"UserPromptSubmit", "at":4_000,
               "payload":{"session_id":"native","prompt_id":"new","prompt":"new prompt"}}),
    );
    assert!(owner.has_open_turn());
    // Hook ingestion has observed the new submit, but the independently read
    // transcript has not observed it. A delayed completion for the earlier
    // compaction keeps its original event time.
    observe(
        400,
        json!({"event":"SessionStart", "at":3_000,
               "payload":{"session_id":"native","source":"compact"}}),
    );
    assert!(
        owner.has_open_turn(),
        "an older compaction completion must not close a newer submit visible only in hooks"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn t1255_in_turn_auto_compaction_does_not_end_the_foreground_prompt() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let records = [
        json!({"event": "UserPromptSubmit", "at": 1_000,
               "payload": {"session_id": "native", "prompt_id": "p1", "prompt": "hello"}}),
        json!({"event": "PreCompact", "at": 2_000,
               "payload": {"session_id": "native", "prompt_id": "p1", "trigger": "auto"}}),
        json!({"event": "SessionStart", "at": 3_000,
               "payload": {"session_id": "native", "source": "compact"}}),
        json!({"event": "Stop", "at": 4_000,
               "payload": {"session_id": "native", "prompt_id": "p1", "stop_hook_active": false}}),
    ];
    for (i, payload) in records.iter().enumerate() {
        let offset = (i as u64 + 1) * 100;
        let hook = nexus_harness_claude::native::transcript::parse_hook_record(payload, offset);
        owner.observe_hooks(&[hook], Some(offset), true);
        assert_eq!(
            owner.has_open_turn(), i < 3,
            "automatic compaction's context replacement is not the foreground Stop (step {})", i
        );
    }
}

#[tokio::test]
async fn t1255_pre_compact_hook_credits_pending_slash_compact_prompt_only() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let compact_obs = Arc::new(T1255NoopObserver);
    let normal_obs = Arc::new(T1255NoopObserver);
    let reg_compact = owner.register_accepted_input("/compact", compact_obs);
    let reg_normal = owner.register_accepted_input("hello world", normal_obs);

    let pre_compact = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact",
            "at": 5_000,
            "payload": {"session_id": "native", "prompt_id": "pc1", "trigger": "manual"}
        }),
        200,
    );
    owner.observe_hooks(&[pre_compact], Some(200), true);
    assert!(
        reg_compact.has_bound_receipt() && reg_compact.was_accepted(),
        "T-1255: PreCompact hook must credit a pending verbatim /compact prompt immediately"
    );
    assert!(
        !reg_normal.has_bound_receipt() && !reg_normal.was_accepted(),
        "PreCompact must never credit an ordinary non-compact prompt"
    );
}
