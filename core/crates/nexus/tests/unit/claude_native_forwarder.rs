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
const NATIVE_INTERRUPTION: &str =
    include_str!("../fixtures/claude-interruption-minimized.jsonl");

struct Modelcapture {
    profile: nexus_contracts::model_report::ModelProfileIdentity,
}
impl nexus_contracts::model_report::ModelObservationSink for Modelcapture {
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

fn native_rows() -> Vec<Value> {
    NATIVE_INTERRUPTION
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn hook_case(prompt: &str, offset: u64, at: u64) -> ClaudeHookRecord {
    nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event":"UserPromptSubmit", "at":at,
            "payload":{"session_id":"native","prompt_id":prompt,"prompt":"[redacted]"}
        }),
        offset,
    )
}

fn owner_case(path: &Path) -> ClaudeTurnCompletion {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(Modelcapture {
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
        &[hook_case("prompt-old", 100, 1796265008181)],
        Some(100),
        true,
    );
    owner
}

fn write_rows(path: &Path, rows: &[Value]) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    for row in rows {
        writeln!(file, "{row}").unwrap();
    }
}

fn poll_case(owner: &ClaudeTurnCompletion, path: &Path) {
    let read = ClaudeTranscriptRead::open(path).unwrap();
    let floor = owner.model_byte_floor(path).unwrap();
    owner.observe_models(path, &read.response_models_after(floor), Some(&read), true);
}

#[test]
fn structured_native_interruption_ends_exact_open_claude_turn_without_stop_hook() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let rows = native_rows();
    write_rows(&path, &rows[..2]);
    poll_case(&owner, &path);
    assert!(owner.has_open_turn());
    let before = owner.snapshot();
    write_rows(&path, &rows[2..]);
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle,
        "native harness interruption at +66 ms is terminal without a later Stop hook"
    );
    assert!(!owner.has_open_turn());
    assert!(owner.snapshot() > before);
    let terminal_generation = owner.snapshot();
    write_rows(&path, &rows[2..]);
    poll_case(&owner, &path);
    assert_eq!(
        owner.snapshot(),
        terminal_generation,
        "duplicate native interruption is not another boundary"
    );
    // Replaying the opened source cannot terminalize a later hook prompt.
    owner.observe_hooks(
        &[hook_case("prompt-new", 200, 1796265012813)],
        Some(200),
        true,
    );
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::NativeOpen
    );
}

#[test]
fn native_interruption_rejects_plaintext_foreign_stale_and_wrong_ancestry() {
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
        let owner = owner_case(&path);
        let mut rows = native_rows();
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
        write_rows(&path, &rows);
        poll_case(&owner, &path);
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
fn old_interruption_never_closes_newer_hook_or_native_input() {
    for hook_already_arrived in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = owner_case(&path);
        let mut rows = native_rows();
        rows.push(json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"interrupt-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"[redacted]"}}));
        if hook_already_arrived {
            owner.observe_hooks(
                &[hook_case("prompt-new", 200, 1796265013407)],
                Some(200),
                true,
            );
        }
        write_rows(&path, &rows);
        poll_case(&owner, &path);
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
                &[hook_case("prompt-new", 200, 1796265013407)],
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
fn stop_snapshot_cannot_settle_after_new_native_input_before_its_hook() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();
    let rows = vec![
        native_rows()[0].clone(),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"root-user-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"new native prompt"}}),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);
    assert!(owner.has_open_turn(), "the predecessor's submit hook is still the latest hook");

    assert!(
        !owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a prior Stop snapshot cannot publish idle across a newer native input"
    );
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);
}

#[test]
fn stop_snapshot_cannot_settle_after_distinct_input_in_the_same_millisecond() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let old = native_rows()[0].clone();
    write_rows(&path, std::slice::from_ref(&old));
    poll_case(&owner, &path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();

    write_rows(&path, &[json!({
        "type":"user", "isSidechain":false, "sessionId":"native", "uuid":"root-user-new",
        "parentUuid":"root-user-old", "promptId":"prompt-new", "timestamp":old["timestamp"],
        "message":{"role":"user", "content":"a distinct queued prompt"}
    })]);
    poll_case(&owner, &path);
    assert!(owner.has_open_turn(), "the new submit hook has not arrived yet");
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);

    assert!(
        !owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a distinct native input invalidates the prior Stop even at the same timestamp"
    );
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);
}

#[test]
fn stop_cannot_settle_hook_when_native_input_was_already_ahead_at_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    write_rows(&path, &[
        native_rows()[0].clone(),
        json!({"type":"user", "isSidechain":false, "sessionId":"native", "uuid":"root-user-new",
            "parentUuid":"root-user-old", "promptId":"prompt-new", "timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user", "content":"a distinct queued prompt"}}),
    ]);
    poll_case(&owner, &path);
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
fn stop_can_settle_after_first_native_root_for_the_same_open_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();

    write_rows(&path, &native_rows()[..1]);
    poll_case(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::NativeOpen);
    assert!(
        owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a delayed matching native root confirms the captured prompt, not a successor"
    );
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::VerifiedIdle);
}

#[test]
fn native_interruption_respects_eof_history_and_exact_source_continuity() {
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
            write_rows(&path, &native_rows());
        }
        let owner = owner_case(&path);
        match case {
            "historical" => poll_case(&owner, &path),
            "foreign-path" => {
                let other = dir.path().join("foreign.jsonl");
                std::fs::write(&other, NATIVE_INTERRUPTION).unwrap();
                let read = ClaudeTranscriptRead::open(&other).unwrap();
                owner.observe_models(&other, &read.response_models_after(0), Some(&read), true);
            }
            "replaced-file" => {
                std::fs::rename(&path, dir.path().join("old.jsonl")).unwrap();
                std::fs::write(&path, NATIVE_INTERRUPTION).unwrap();
                poll_case(&owner, &path);
            }
            "changed-prefix" => {
                write_rows(&path, &native_rows()[..2]);
                poll_case(&owner, &path);
                let bytes = std::fs::read(&path).unwrap();
                let mut changed = bytes.clone();
                let position = changed
                    .windows(b"api-old".len())
                    .position(|w| w == b"api-old")
                    .unwrap();
                changed[position] = b'z';
                std::fs::write(&path, &changed).unwrap();
                write_rows(&path, &native_rows()[2..]);
                poll_case(&owner, &path);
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
fn partial_native_tail_never_promotes_interrupted_owner_to_verified_idle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    write_rows(&path, &native_rows());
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
fn native_interruption_ancestry_capacity_exhaustion_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let mut rows = native_rows();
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
    let mut terminal = native_rows().pop().unwrap();
    terminal["parentUuid"] = json!("last-assistant");
    terminal["interruptedMessageId"] = json!("last-api");
    rows.push(terminal);
    write_rows(&path, &rows);
    poll_case(&owner, &path);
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
fn malformed_middle_cannot_hide_new_input_after_native_interruption() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    write_rows(&path, &native_rows());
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
fn corrupt_first_record_between_polls_blocks_later_old_interruption() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let old = native_rows();
    write_rows(&path, &old[..2]);
    poll_case(&owner, &path);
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
    write_rows(&path, &old[2..]);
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
fn old_root_replay_cannot_reanchor_after_a_newer_native_input() {
    for split_pass in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = owner_case(&path);
        let old = native_rows();
        write_rows(&path, &old[..2]);
        if split_pass {
            poll_case(&owner, &path);
        }
        write_rows(
            &path,
            &[
                json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"assistant-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"[redacted]"}}),
            ],
        );
        if split_pass {
            poll_case(&owner, &path);
        }
        // Exact old native rows copied beyond the current append floor are still historical.
        write_rows(&path, &old);
        poll_case(&owner, &path);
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

fn bridge_paths(dir: &Path) -> ClaudeNativeBridgePaths {
    ClaudeNativeBridgePaths {
        bridge_dir: dir.to_path_buf(),
        settings_path: dir.join("settings.json"),
        hook_log_path: dir.join("hooks.jsonl"),
        message_delta_log_path: dir.join("message_display.jsonl"),
        identity_path: dir.join("identity.env"),
        statusline_path: dir.join("statusline.json"),
    }
}

fn append_session_start(hooks_path: &Path, sid: &str, transcript: &Path) -> ClaudeHookRecord {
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
fn deferred_attach_binds_same_id_session_start_seen_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = bridge_paths(dir.path());
    let transcript = dir.path().join("seed-session.jsonl");
    std::fs::write(&transcript, "").unwrap();
    // Pre-existing historical hook record before cold respawn.
    let _old = append_session_start(&paths.hook_log_path, "seed-session", &transcript);

    let owner = ClaudeTurnCompletion::for_resume(
        Some("seed-session".into()),
        Some(paths.hook_log_path.clone()),
    );
    // Simulate cold-boot defer_online window: fresh SessionStart arrives and forwarder advances
    // state.offset past it BEFORE model reporting is attached.
    let fresh = append_session_start(&paths.hook_log_path, "seed-session", &transcript);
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
fn deferred_attach_binds_rotated_id_session_start_seen_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = bridge_paths(dir.path());
    let old_transcript = dir.path().join("old-session.jsonl");
    let new_transcript = dir.path().join("rotated-session.jsonl");
    std::fs::write(&old_transcript, "").unwrap();
    std::fs::write(&new_transcript, "").unwrap();
    let _old = append_session_start(&paths.hook_log_path, "old-session", &old_transcript);

    let owner = ClaudeTurnCompletion::for_resume(
        Some("old-session".into()),
        Some(paths.hook_log_path.clone()),
    );
    let fresh = append_session_start(&paths.hook_log_path, "rotated-session", &new_transcript);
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
fn deferred_attach_fails_closed_on_conflicting_session_starts_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = bridge_paths(dir.path());
    let t_a = dir.path().join("sid-a.jsonl");
    let t_b = dir.path().join("sid-b.jsonl");
    std::fs::write(&t_a, "").unwrap();
    std::fs::write(&t_b, "").unwrap();
    std::fs::write(&paths.hook_log_path, "").unwrap();

    let owner = ClaudeTurnCompletion::for_resume(
        Some("sid-seed".into()),
        Some(paths.hook_log_path.clone()),
    );
    let r1 = append_session_start(&paths.hook_log_path, "sid-a", &t_a);
    let r2 = append_session_start(&paths.hook_log_path, "sid-b", &t_b);
    let file_len = std::fs::metadata(&paths.hook_log_path).unwrap().len();
    owner.observe_hooks(&[r1, r2], Some(file_len), true);

    let err = owner.capture_model_source(&paths, None);
    assert!(
        err.is_err(),
        "T-1130: conflicting fresh SessionStart IDs before deferred attach must still fail closed"
    );
}

#[test]
fn claude_21334_attachment_chain_and_tool_use_interrupt_closes_open_turn() {
    // Real Claude Code 2.1.334 transcript shape observed on live sessions:
    // 1. `user` input row at T
    // 2. `attachment` rows chained via parentUuid with timestamps slightly earlier than `user`
    // 3. `assistant` row (tool_use) parented to the last `attachment`
    // 4. `user` tool_result row (`Link`) parented to `assistant`
    // 5. `user` harness interruption row (`interruptedMessageId` matching `assistant`) parented to `tool_result`
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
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
    write_rows(&path, &rows);
    poll_case(&owner, &path);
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
fn attachment_chain_rejects_stale_assistant_message_id_and_sidechain_links() {
    for case in ["stale-earlier-msg", "sidechain-attachment", "backdated-interrupt"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = owner_case(&path);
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
        write_rows(&path, &rows);
        poll_case(&owner, &path);
        assert!(
            owner.has_open_turn(),
            "T-1254 negative control ({case}) must remain open"
        );
    }
}

#[test]
fn reused_prompt_id_on_queued_submit_closes_on_fresh_stop_and_rejects_stale_stop() {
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
fn session_start_compact_clears_open_turn_while_startup_stays_fail_closed() {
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

struct Noopobserver;
#[async_trait::async_trait]
impl nexus_pty::TurnAcceptanceObserver for Noopobserver {
    async fn accepted(&self) {}
}

#[tokio::test]
async fn manual_hook_for_other_instructions_cannot_credit_queued_compact() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let queued = owner.register_accepted_input(
        "/compact keep the build output", Arc::new(Noopobserver),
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
fn delayed_manual_compact_completion_cannot_clear_newer_native_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let pre = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({"event":"PreCompact", "at":1796265011000_u64,
               "payload":{"session_id":"native","trigger":"manual"}}),
        200,
    );
    owner.observe_hooks(&[pre], Some(200), true);

    // The transcript reader observes the successor first, before its submit hook.
    write_rows(&path, &[
        native_rows()[0].clone(),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"root-user-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"new native prompt"}}),
    ]);
    poll_case(&owner, &path);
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
async fn auto_compaction_does_not_credit_pending_manual_compact() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let reg = owner.register_accepted_input("/compact", Arc::new(Noopobserver));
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
fn delayed_manual_compact_completion_cannot_clear_newer_submit_hook() {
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
fn in_turn_auto_compaction_does_not_end_the_foreground_prompt() {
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
async fn pre_compact_hook_credits_pending_slash_compact_prompt_only() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let compact_obs = Arc::new(Noopobserver);
    let normal_obs = Arc::new(Noopobserver);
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

#[test]
fn interruption_after_tool_result_on_fresh_inflight_api_call_closes_turn() {
    // Reproduces live PA Stop #1: assistant calls a tool, tool_result is written, Claude starts
    // a new API call and is interrupted before any assistant block flushes for the new message_id.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);

    let rows = vec![
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u1",
            "parentUuid":null,"promptId":"prompt-old","timestamp":"2026-12-03T02:30:08.500Z",
            "message":{"role":"user","content":"run a check"}}),
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a1",
            "parentUuid":"u1","timestamp":"2026-12-03T02:30:09.000Z",
            "message":{"id":"msg_first","role":"assistant","content":[{"type":"tool_use","id":"tu1","name":"Bash","input":{}}]}}),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"tr1",
            "parentUuid":"a1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:10.000Z",
            "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"ok"}]}}),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert!(owner.has_open_turn());
    let before_rev = owner.observe_turn().stamp.unwrap().revision;

    // Interruption parented to the childless tool_result Link with a fresh unseen API message_id.
    write_rows(
        &path,
        &[json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int1",
            "parentUuid":"tr1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:11.000Z",
            "rowSource":"harness","interruptedMessageId":"msg_second_inflight",
            "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}})],
    );
    poll_case(&owner, &path);
    let obs = owner.observe_turn();
    assert_eq!(obs.state, nexus_contracts::TurnState::VerifiedIdle);
    assert!(!owner.has_open_turn());
    assert!(obs.stamp.unwrap().revision > before_rev);

    // Negative guard: once a tool_result already has a child assistant row, an unrelated
    // message_id parented back to that tool_result must still fail closed.
    let dir2 = tempfile::tempdir().unwrap();
    let path2 = dir2.path().join("native.jsonl");
    std::fs::write(&path2, "").unwrap();
    let owner2 = owner_case(&path2);
    let mut rows2 = rows;
    rows2.push(json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a2",
        "parentUuid":"tr1","timestamp":"2026-12-03T02:30:10.500Z",
        "message":{"id":"msg_second_flushed","role":"assistant","content":[{"type":"text","text":"hi"}]}}));
    rows2.push(json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int_bad",
        "parentUuid":"tr1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:11.000Z",
        "rowSource":"harness","interruptedMessageId":"msg_unrelated",
        "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}));
    write_rows(&path2, &rows2);
    poll_case(&owner2, &path2);
    assert!(owner2.has_open_turn());
    assert_ne!(owner2.observe_turn().state, nexus_contracts::TurnState::VerifiedIdle);
}

#[test]
fn interruption_on_first_api_call_before_first_assistant_row_closes_turn() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);

    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u1",
                "parentUuid":null,"promptId":"prompt-old","timestamp":"2026-12-03T02:30:08.500Z",
                "message":{"role":"user","content":"start"}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int1",
                "parentUuid":"u1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:09.000Z",
                "rowSource":"harness","interruptedMessageId":"msg_first_inflight",
                "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
        ],
    );
    poll_case(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::VerifiedIdle);
    assert!(!owner.has_open_turn());
}

#[test]
fn transcript_input_before_submit_hook_promotes_ancestry_for_stop() {
    // Reproduces live PA Stop #2: Claude writes the transcript user row ~20-30 ms before the
    // UserPromptSubmit hook lands in hooks.jsonl, and a fast poll reads the transcript first.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();

    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(Modelcapture {
        profile: profile.identity().clone(),
    });
    let pair = profile.capture(sink).unwrap();
    let source = nexus_harness_claude::native::model_reporting::capture_response_source(
        &path.with_extension("no-hooks"),
        0,
        Some("native"),
        Some(("native", &path)),
    )
    .unwrap()
    .unwrap();
    assert!(owner.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));

    // 1. Transcript Input arrives and is polled BEFORE UserPromptSubmit hook lands.
    write_rows(
        &path,
        &[json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-early",
            "parentUuid":null,"promptId":"prompt-early","timestamp":"2026-12-03T02:30:10.000Z",
            "message":{"role":"user","content":"hello"}})],
    );
    poll_case(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::Unknown);

    // 2. UserPromptSubmit hook arrives 28 ms later and must promote pending_transcript_turn.
    owner.observe_hooks(
        &[hook_case("prompt-early", 100, 1796265010028)],
        Some(100),
        true,
    );
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::NativeOpen);

    // 3. Assistant row + structured Interrupted row chain cleanly from the promoted root.
    write_rows(
        &path,
        &[
            json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a-early",
                "parentUuid":"root-early","timestamp":"2026-12-03T02:30:11.000Z",
                "message":{"id":"msg_early","role":"assistant","content":[{"type":"text","text":"working"}]}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int-early",
                "parentUuid":"a-early","promptId":"prompt-early","timestamp":"2026-12-03T02:30:12.000Z",
                "rowSource":"harness","interruptedMessageId":"msg_early",
                "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
        ],
    );
    poll_case(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::VerifiedIdle);
    assert!(!owner.has_open_turn());
}

#[test]
fn is_meta_user_row_with_same_prompt_id_does_not_exhaust_ancestry() {
    // Reproduces live PA Stop #4: Claude emits a type="user", isMeta=true row carrying the same
    // promptId mid-turn (e.g. image resize note); it must chain as a Link, not a duplicate Input.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);

    let rows = vec![
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u1",
            "parentUuid":null,"promptId":"prompt-old","timestamp":"2026-12-03T02:30:08.500Z",
            "message":{"role":"user","content":"inspect image"}}),
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a1",
            "parentUuid":"u1","timestamp":"2026-12-03T02:30:09.000Z",
            "message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"tu1","name":"Read","input":{}}]}}),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"tr1",
            "parentUuid":"a1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:09.500Z",
            "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"img"}]}}),
        json!({"type":"user","isMeta":true,"isSidechain":false,"sessionId":"native","uuid":"meta1",
            "parentUuid":"tr1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:09.600Z",
            "message":{"role":"user","content":"[image resized]"}}),
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a2",
            "parentUuid":"meta1","timestamp":"2026-12-03T02:30:10.000Z",
            "message":{"id":"msg_2","role":"assistant","content":[{"type":"text","text":"looking"}]}}),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int1",
            "parentUuid":"a2","promptId":"prompt-old","timestamp":"2026-12-03T02:30:11.000Z",
            "rowSource":"harness","interruptedMessageId":"msg_2",
            "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert_eq!(owner.observe_turn().state, nexus_contracts::TurnState::VerifiedIdle);
    assert!(!owner.has_open_turn());
}

#[test]
fn pre_hook_duplicate_distinct_inputs_for_same_prompt_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();

    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(Modelcapture {
        profile: profile.identity().clone(),
    });
    let pair = profile.capture(sink).unwrap();
    let source = nexus_harness_claude::native::model_reporting::capture_response_source(
        &path.with_extension("no-hooks"),
        0,
        Some("native"),
        Some(("native", &path)),
    )
    .unwrap()
    .unwrap();
    assert!(owner.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));

    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-1",
                "parentUuid":null,"promptId":"prompt-dup","timestamp":"2026-12-03T02:30:10.000Z",
                "message":{"role":"user","content":"first"}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-2",
                "parentUuid":"root-1","promptId":"prompt-dup","timestamp":"2026-12-03T02:30:10.010Z",
                "message":{"role":"user","content":"second"}}),
        ],
    );
    poll_case(&owner, &path);
    owner.observe_hooks(
        &[hook_case("prompt-dup", 100, 1796265010028)],
        Some(100),
        true,
    );
    write_rows(
        &path,
        &[json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int-dup",
            "parentUuid":"root-2","promptId":"prompt-dup","timestamp":"2026-12-03T02:30:11.000Z",
            "rowSource":"harness","interruptedMessageId":"msg_dup",
            "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}})],
    );
    poll_case(&owner, &path);
    assert!(owner.has_open_turn());
    assert_ne!(owner.observe_turn().state, nexus_contracts::TurnState::VerifiedIdle);
}

#[tokio::test]
async fn headed_claude_interrupt_route_emits_verified_idle_turn_end_and_online() {
    use async_trait::async_trait;
    use nexus_contracts::ports::StopMode;
    use nexus_contracts::{
        AgentTurnExecutionPort, AgentUpdateKind, Caller, EventSink, Locality, NexusBatch,
        PortResult, Presence, RemoveRequest, RemoveResponse, SessionId, SpawnRequest,
        SpawnResponse, Tier, TurnObservation, WsEvent,
    };
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
    use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use crate::daemon::routing::route_request;
    use crate::daemon::AppState;

    struct HeadedClaudeStopExec {
        completion: Arc<ClaudeTurnCompletion>,
        transcript_path: PathBuf,
    }

    #[async_trait]
    impl AgentTurnExecutionPort for HeadedClaudeStopExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not used in T-1781 test")
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not used in T-1781 test")
        }
        fn observe_turn(&self, _: &SessionId) -> TurnObservation {
            self.completion.observe_turn()
        }
        async fn stop_active_turn(&self, _: &SessionId, _: StopMode) -> PortResult<()> {
            // Simulate Escape interrupting a fresh in-flight API call after tool_result + isMeta.
            let completion = self.completion.clone();
            let path = self.transcript_path.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                write_rows(
                    &path,
                    &[json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int-live",
                        "parentUuid":"meta-live","promptId":"prompt-live","timestamp":"2026-12-03T02:30:11.000Z",
                        "rowSource":"harness","interruptedMessageId":"msg_fresh_after_meta",
                        "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}})],
                );
                poll_case(&completion, &path);
            });
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(Modelcapture {
        profile: profile.identity().clone(),
    });
    let pair = profile.capture(sink).unwrap();
    let source = nexus_harness_claude::native::model_reporting::capture_response_source(
        &path.with_extension("no-hooks"),
        0,
        Some("native"),
        Some(("native", &path)),
    )
    .unwrap()
    .unwrap();
    assert!(completion.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));

    // Exercise ALL 3 PA Stop regressions in one live turn:
    // (1) Input polled before UserPromptSubmit hook, (2) isMeta row mid-turn,
    // (3) Stop interrupts a fresh in-flight API call right after a Link node.
    write_rows(
        &path,
        &[json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u-live",
            "parentUuid":null,"promptId":"prompt-live","timestamp":"2026-12-03T02:30:08.500Z",
            "message":{"role":"user","content":"check status"}})],
    );
    poll_case(&completion, &path);
    completion.observe_hooks(
        &[hook_case("prompt-live", 100, 1796265008528)],
        Some(100),
        true,
    );
    write_rows(
        &path,
        &[
            json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a-live",
                "parentUuid":"u-live","timestamp":"2026-12-03T02:30:09.000Z",
                "message":{"id":"msg_prior","role":"assistant","content":[{"type":"tool_use","id":"tu1","name":"Read","input":{}}]}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"tr-live",
                "parentUuid":"a-live","promptId":"prompt-live","timestamp":"2026-12-03T02:30:09.500Z",
                "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"ok"}]}}),
            json!({"type":"user","isMeta":true,"isSidechain":false,"sessionId":"native","uuid":"meta-live",
                "parentUuid":"tr-live","promptId":"prompt-live","timestamp":"2026-12-03T02:30:09.600Z",
                "message":{"role":"user","content":"[image resized]"}}),
        ],
    );
    poll_case(&completion, &path);
    assert_eq!(completion.observe_turn().state, nexus_contracts::TurnState::NativeOpen);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1781_pa".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_t1781_pa".into(),
            project: "default".into(),
            name: Some("pa".into()),
            default_harness: Some("claude".into()),
            role: Some("assistant".into()),
            tier: Some("standard".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("pa".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: Some("assistant".into()),
            tier: "standard".into(),
            harness_session_id: None,
            client_key: Some("ck_pa".into()),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store).set_agent_id(&sid, "a_t1781_pa").await.unwrap();
    Sessions::new(&store).set_presence(&sid, Presence::Online).await.unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: "a_t1781_pa".into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let exec = Arc::new(HeadedClaudeStopExec {
        completion,
        transcript_path: path,
    });
    let mut state = AppState::wire_with_turn_exec(store.clone(), &nexus_common::Config::default(), exec);
    state.ws = state.ws.with_gateway_stream(publisher);
    let mut ws_rx = state.ws.subscribe();

    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "check status" }),
        })
        .await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("busy")
    );

    let caller = Caller {
        session: SessionId::from("local-operator"),
        agent_id: None,
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let resp = route_request(
        &state,
        Some(caller),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "interrupt",
            "params": {
                "name": "pa",
                "target": sid.0,
                "agentId": "a_t1781_pa",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_t1781_pa_stop"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);
    assert_eq!(resp.result.as_ref().unwrap()["interrupted"], json!(true));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut saw_turn_end = false;
    let mut saw_online = false;
    let mut saw_verified_idle_frame = false;
    while tokio::time::Instant::now() < deadline
        && (!saw_turn_end || !saw_online || !saw_verified_idle_frame)
    {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(30), ws_rx.recv()).await {
            if notif.method == "agent.update"
                && notif.params.as_ref().and_then(|p| p.get("kind")).and_then(|v| v.as_str())
                    == Some("turn_end")
            {
                saw_turn_end = true;
            }
            if notif.method == "agent.status"
                && notif.params.as_ref().and_then(|p| p.get("presence")).and_then(|v| v.as_str())
                    == Some("online")
            {
                saw_online = true;
            }
        }
        while let Ok(frame) = frames.try_recv() {
            if matches!(
                frame,
                GatewayStreamFrame::TurnObservation {
                    ref session_id,
                    ref observation,
                    ref stop_id,
                    ..
                } if session_id == &sid.0
                    && observation.state == nexus_contracts::TurnState::VerifiedIdle
                    && observation.owner.is_some()
                    && observation.revision.is_some()
                    && stop_id.is_some()
            ) {
                saw_verified_idle_frame = true;
            }
        }
    }

    assert!(saw_turn_end, "headed Claude Stop must emit definite TurnEnd");
    assert!(saw_online, "headed Claude Stop must flip Presence::Busy -> Online");
    assert!(
        saw_verified_idle_frame,
        "headed Claude Stop must push stamped VerifiedIdle TurnObservation to Gateway"
    );
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("online")
    );
}
