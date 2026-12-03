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
fn t520_adopted_claude_bus_restarts_from_completed_native_turn_without_replay() {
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
    assert_eq!(owner.observe_turn().state, TurnState::Unknown);
    assert_eq!(owner.submission_snapshot(), 0);
    assert_eq!(owner.snapshot(), 0);
    append(&path, CLAUDE_START);
    assert!(
        !owner.recovery_idle(),
        "an unread native start invalidates the proof"
    );
}

#[test]
fn t520_adopted_agy_bus_requires_current_exact_native_stop() {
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
    assert_eq!(owner.observe_turn().state, TurnState::Unknown);
    assert_eq!(owner.submission_snapshot(), 0);
    fs::write(temp.path().join("replacement"), &history).unwrap();
    fs::rename(temp.path().join("replacement"), &path).unwrap();
    assert!(
        !owner.recovery_idle(),
        "same bytes at a different inode prove nothing"
    );
}

#[test]
fn t520_adopted_bus_keeps_ambiguous_and_open_history_deferred() {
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
fn t520_respawned_claude_refreshes_idle_only_on_matching_resume() {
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
        assert_eq!(owner.observe_turn().state, TurnState::Unknown);
        assert_eq!(owner.submission_snapshot(), 0);
    }
}

#[test]
fn t520_respawned_agy_can_use_same_root_terminal_without_new_startup_hook() {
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
fn t588_adopted_fresh_claude_idle_after_unclipped_startup_session_start() {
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
