use super::{AntigravityTurnCompletion, ClaudeTurnCompletion, HeadedTurnState};
use nexus_contracts::TurnState;
use std::fs;
use std::io::Write;
use std::path::Path;

const CLAUDE_START: &str = concat!(
    r#"{"event":"UserPromptSubmit","payload":{"session_id":"root","prompt_id":"p1","prompt":"warm up"}}"#,
    "\n",
);
const CLAUDE_STOP: &str = concat!(
    r#"{"event":"Stop","payload":{"session_id":"root","prompt_id":"p1","stop_hook_active":false}"#,
    "\n}\n",
);
const CLAUDE_RESUME: &str = concat!(
    r#"{"event":"SessionStart","payload":{"session_id":"root","source":"resume"}}"#,
    "\n",
);
const AGY_START: &str = concat!(
    r#"{"event":"PreInvocation","payload":{"conversationId":"root","invocationNum":0,"lastUserInput":"warm up"}}"#,
    "\n",
);
const AGY_STOP: &str = concat!(
    r#"{"event":"Stop","payload":{"conversationId":"root","fullyIdle":true,"lastUserInput":"warm up"}}"#,
    "\n",
);

fn append(path: &Path, contents: &str) {
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(contents.as_bytes())
        .unwrap();
}

#[test]
fn adopted_claude_bus_restarts_from_completed_native_turn_without_replay() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");
    fs::write(&path, [CLAUDE_START, CLAUDE_STOP, CLAUDE_RESUME].concat()).unwrap();
    let owner = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    owner.attach_resume_identity(Some("root".to_owned()));
    assert!(!owner.recovery_idle());
    owner.seed_adopted_idle(&path);
    assert!(
        owner.recovery_idle(),
        "idle adopted Claude must admit queued bus input"
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(owner.submission_snapshot(), 0);
    assert_eq!(owner.snapshot(), 0);
    append(&path, CLAUDE_START);
    assert!(
        !owner.recovery_idle(),
        "an unread native start invalidates the proof"
    );
    assert_eq!(
        owner.observe_turn().state,
        TurnState::Unknown,
        "an unread native start invalidates adopted VerifiedIdle"
    );
}

#[test]
fn adopted_agy_bus_requires_current_exact_native_stop() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");
    let history = [AGY_START, AGY_STOP].concat();
    fs::write(&path, &history).unwrap();
    let owner = AntigravityTurnCompletion::for_adoption(Some(path.clone()));
    owner.attach_resume_identity(Some("root".to_owned()));
    owner.seed_adopted_idle(&path);
    assert!(
        owner.recovery_idle(),
        "idle adopted agy must admit queued bus input"
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(owner.submission_snapshot(), 0);
    fs::write(temp.path().join("replacement"), &history).unwrap();
    fs::rename(temp.path().join("replacement"), &path).unwrap();
    assert!(
        !owner.recovery_idle(),
        "same bytes at a different inode prove nothing"
    );
    assert_eq!(
        owner.observe_turn().state,
        TurnState::Unknown,
        "inode replacement invalidates adopted VerifiedIdle"
    );
}

#[test]
fn adopted_bus_keeps_ambiguous_and_open_history_deferred() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");
    let claude_cases = [
        CLAUDE_START.to_owned(),
        [CLAUDE_START, CLAUDE_START, CLAUDE_STOP].concat(),
        [CLAUDE_START, &CLAUDE_STOP.replace("p1", "p2")].concat(),
        [CLAUDE_START, &CLAUDE_STOP.replace("root", "foreign")].concat(),
        [CLAUDE_START, CLAUDE_STOP, r#"{"event":"#].concat(),
    ];
    for history in claude_cases {
        fs::write(&path, history).unwrap();
        let owner = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
        owner.attach_resume_identity(Some("root".to_owned()));
        owner.seed_adopted_idle(&path);
        assert!(!owner.recovery_idle());
    }
    for stop in [
        AGY_STOP.replace("true", "false"),
        AGY_STOP.replace("warm up", "other prompt"),
        AGY_STOP.replace("root", "foreign"),
    ] {
        fs::write(&path, [AGY_START, &stop].concat()).unwrap();
        let owner = AntigravityTurnCompletion::for_adoption(Some(path.clone()));
        owner.attach_resume_identity(Some("root".to_owned()));
        owner.seed_adopted_idle(&path);
        assert!(!owner.recovery_idle());
    }
}

#[test]
fn respawned_claude_refreshes_idle_only_on_matching_resume() {
    use nexus_harness_claude::native::{
        forwarder::ClaudeHookObservationSink, transcript::parse_hook_record,
    };
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");
    let history = [CLAUDE_START, CLAUDE_STOP].concat();
    for (hook, expected_idle) in [
        (CLAUDE_RESUME.to_owned(), true),
        (CLAUDE_RESUME.replace("root", "rotated"), false),
        (CLAUDE_RESUME.replace("resume", "clear"), false),
    ] {
        fs::write(&path, &history).unwrap();
        let owner = ClaudeTurnCompletion::for_resume(Some("root".into()), Some(path.clone()));
        append(&path, &hook);
        let len = fs::metadata(&path).unwrap().len();
        owner.seed_adopted_idle(&path);
        assert!(
            !owner.recovery_idle(),
            "unread tail must not certify initial idle"
        );
        owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::from_str(&hook).unwrap(),
                len - 1,
            )],
            Some(len),
            true,
        );
        assert_eq!(owner.recovery_idle(), expected_idle);
        assert_eq!(
            owner.observe_turn().state,
            if expected_idle {
                TurnState::VerifiedIdle
            } else {
                TurnState::Unknown
            }
        );
        assert_eq!(owner.submission_snapshot(), 0);
    }
}

#[test]
fn respawned_agy_can_use_same_root_terminal_without_new_startup_hook() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");
    fs::write(&path, [AGY_START, AGY_STOP].concat()).unwrap();
    let owner = AntigravityTurnCompletion::for_resume(Some("root".into()), Some(path.clone()));
    owner.seed_adopted_idle(&path);
    assert!(owner.recovery_idle());
    let fresh = AntigravityTurnCompletion::new(Some("root".into()), Some(path.clone()));
    fresh.seed_adopted_idle(&path);
    assert!(!fresh.recovery_idle());
}

#[test]
fn adopted_fresh_claude_idle_after_unclipped_startup_session_start() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");
    let claude_startup = CLAUDE_RESUME.replace("resume", "startup");

    fs::write(&path, &claude_startup).unwrap();
    let owner = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    owner.attach_resume_identity(Some("root".to_owned()));
    owner.seed_adopted_idle(&path);
    assert!(
        owner.recovery_idle(),
        "fresh unclipped Claude with startup SessionStart must be idle"
    );
    append(&path, CLAUDE_START);
    assert!(
        !owner.recovery_idle(),
        "appending UserPromptSubmit must invalidate the adopted idle proof"
    );

    fs::write(&path, [&claude_startup, CLAUDE_START].concat()).unwrap();
    let open = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    open.attach_resume_identity(Some("root".to_owned()));
    open.seed_adopted_idle(&path);
    assert!(
        !open.recovery_idle(),
        "open UserPromptSubmit after startup SessionStart must stay deferred"
    );

    fs::write(&path, CLAUDE_RESUME.replace("resume", "clear")).unwrap();
    let clear = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    clear.attach_resume_identity(Some("root".to_owned()));
    clear.seed_adopted_idle(&path);
    assert!(
        !clear.recovery_idle(),
        "uncertain SessionStart(clear) must stay deferred"
    );
}

#[test]
fn adopted_claude_compaction_and_model_switch_hooks_preserve_idle_proof() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");
    let pre_compact = concat!(
        r#"{"event":"PreCompact","payload":{"session_id":"root","prompt_id":"pc1","hook_event_name":"PreCompact"}}"#,
        "\n",
    );
    let subagent_stop = concat!(
        r#"{"event":"SubagentStop","payload":{"session_id":"root","prompt_id":"pc1","hook_event_name":"SubagentStop"}}"#,
        "\n",
    );
    let session_compact = concat!(
        r#"{"event":"SessionStart","payload":{"session_id":"root","prompt_id":"pc1","hook_event_name":"SessionStart","source":"compact"}}"#,
        "\n",
    );
    let post_compact = concat!(
        r#"{"event":"PostCompact","payload":{"session_id":"root","prompt_id":"pc1","hook_event_name":"PostCompact"}}"#,
        "\n",
    );
    let model_switch = concat!(
        r#"{"event":"PostModelSwitch","payload":{"session_id":"root","hook_event_name":"PostModelSwitch","source":"picker"}}"#,
        "\n",
    );
    let start2 = CLAUDE_START.replace("p1", "p2");
    let stop2 = CLAUDE_STOP.replace("p1", "p2");

    // 1. Plank's exact post-compaction live tail:
    //    UserPromptSubmit(p1) -> Stop(p1) -> PreCompact -> SubagentStop -> SessionStart(compact)
    //    -> UserPromptSubmit(p2) -> Stop(p2)
    fs::write(
        &path,
        [
            CLAUDE_START,
            CLAUDE_STOP,
            pre_compact,
            subagent_stop,
            session_compact,
            &start2,
            &stop2,
        ]
        .concat(),
    )
    .unwrap();
    let archive_agent = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    archive_agent.attach_resume_identity(Some("root".to_owned()));
    archive_agent.seed_adopted_idle(&path);
    assert!(
        archive_agent.recovery_idle(),
        "completed turn after PreCompact + SessionStart(compact) must prove adopted idle"
    );

    // 2. Mid-turn auto-compaction (including legacy PostCompact) that completed with Stop(p2).
    fs::write(
        &path,
        [
            CLAUDE_START,
            CLAUDE_STOP,
            &start2,
            pre_compact,
            post_compact,
            session_compact,
            &stop2,
        ]
        .concat(),
    )
    .unwrap();
    let mid_compact = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    mid_compact.attach_resume_identity(Some("root".to_owned()));
    mid_compact.seed_adopted_idle(&path);
    assert!(
        mid_compact.recovery_idle(),
        "mid-turn compaction followed by matching Stop must prove adopted idle"
    );

    // 3. PostModelSwitch between completed turns.
    fs::write(
        &path,
        [CLAUDE_START, CLAUDE_STOP, model_switch, &start2, &stop2].concat(),
    )
    .unwrap();
    let switched = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    switched.attach_resume_identity(Some("root".to_owned()));
    switched.seed_adopted_idle(&path);
    assert!(
        switched.recovery_idle(),
        "PostModelSwitch before a completed turn must preserve adopted idle proof"
    );

    // 4. Negative controls: open compaction / open mid-turn / unmatched earlier start MUST fail closed.
    for (label, history) in [
        (
            "open mid-turn compaction without Stop",
            [CLAUDE_START, pre_compact, session_compact].concat(),
        ),
        (
            "in-progress PreCompact without Stop",
            [CLAUDE_START, CLAUDE_STOP, pre_compact].concat(),
        ),
        (
            "earlier unmatched Start before compaction",
            [
                CLAUDE_START,
                pre_compact,
                session_compact,
                &start2,
                &stop2,
            ]
            .concat(),
        ),
    ] {
        fs::write(&path, history).unwrap();
        let owner = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
        owner.attach_resume_identity(Some("root".to_owned()));
        owner.seed_adopted_idle(&path);
        assert!(
            !owner.recovery_idle(),
            "{label} must stay fail-closed (not idle)"
        );
    }
}

#[test]
fn adopted_claude_live_stop_closing_pre_restart_turn_refreshes_idle_proof() {
    use nexus_harness_claude::native::{
        forwarder::ClaudeHookObservationSink, transcript::parse_hook_record,
    };
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hooks.jsonl");

    // Daemon restarted while turn p1 was open (UserPromptSubmit without Stop).
    fs::write(&path, CLAUDE_START).unwrap();
    let owner = ClaudeTurnCompletion::for_adoption(Some(path.clone()));
    owner.attach_resume_identity(Some("root".to_owned()));
    owner.seed_adopted_idle(&path);
    assert!(
        !owner.recovery_idle(),
        "open pre-restart turn must stay non-idle"
    );

    // Matching Stop(p1) lands after daemon restart.
    append(&path, CLAUDE_STOP);
    let len = fs::metadata(&path).unwrap().len();
    owner.observe_hooks(
        &[parse_hook_record(
            &serde_json::from_str(CLAUDE_STOP).unwrap(),
            len - 1,
        )],
        Some(len),
        true,
    );
    assert!(
        owner.recovery_idle(),
        "live Stop closing a pre-restart open turn must establish adopted idle proof"
    );

    // Negative control: mismatched Stop(p2) must NOT establish idle proof.
    let bad_path = temp.path().join("hooks-mismatch.jsonl");
    fs::write(&bad_path, CLAUDE_START).unwrap();
    let bad_owner = ClaudeTurnCompletion::for_adoption(Some(bad_path.clone()));
    bad_owner.attach_resume_identity(Some("root".to_owned()));
    bad_owner.seed_adopted_idle(&bad_path);
    let bad_stop = CLAUDE_STOP.replace("p1", "p2");
    append(&bad_path, &bad_stop);
    let bad_len = fs::metadata(&bad_path).unwrap().len();
    bad_owner.observe_hooks(
        &[parse_hook_record(
            &serde_json::from_str(&bad_stop).unwrap(),
            bad_len - 1,
        )],
        Some(bad_len),
        true,
    );
    assert!(
        !bad_owner.recovery_idle(),
        "mismatched Stop prompt_id must remain fail-closed"
    );
}
