use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_harness_claude::native::bridge::{write_launch_settings, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::forwarder::{
    forward_once, forward_once_with_tool_observations, ClaudeToolObservationSink,
};
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::{
    repos::{Agents, NativeThreadBindings, NewAgent, NewNativeThreadBinding, NewSession, Sessions},
    Store,
};
use nexus_transcript::{ToolCallObservation, ToolCallPhase};
use serde_json::json;

#[derive(Default)]
struct CaptureHooks(Mutex<Vec<nexus_harness_claude::native::transcript::ClaudeHookRecord>>);

struct CaptureModelFloor {
    floor: u64,
    inner: CaptureModels,
}
#[async_trait]
impl nexus_harness_claude::native::forwarder::ClaudeHookObservationSink for CaptureModelFloor {
    fn observe_hooks(
        &self,
        _: &[nexus_harness_claude::native::transcript::ClaudeHookRecord],
        _: Option<u64>,
        _: bool,
    ) {
    }
    fn model_byte_floor(&self, _: &std::path::Path) -> Option<u64> {
        Some(self.floor)
    }
    fn observe_models(
        &self,
        path: &std::path::Path,
        records: &[(
            nexus_harness_claude::native::model_reporting::ClaudeResponseModel,
            u64,
        )],
        source: Option<&nexus_harness_claude::native::model_reporting::ClaudeTranscriptRead>,
        complete: bool,
    ) {
        self.inner.0.lock().unwrap().push((
            path.to_owned(),
            records.to_vec(),
            source.map(|s| s.len()),
            complete,
        ));
    }
}

#[tokio::test]
async fn native_model_admission_floor_survives_display_discovery_at_later_eof() {
    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    use nexus_harness_claude::native::model_reporting::ClaudeTranscriptCheckpoint;
    let (store, session, paths, sink) = setup("model-floor-before-display").await;
    let path = paths.bridge_dir.join("real-native.jsonl");
    let row = json!({"type":"assistant","isSidechain":false,"sessionId":"native","message":{"type":"message","role":"assistant","id":"history","model":"old","content":[]}});
    let old = row.to_string();
    std::fs::write(&path, &old).unwrap();
    let floor = ClaudeTranscriptCheckpoint::capture(&path).unwrap();
    let capture = Arc::new(CaptureModelFloor {
        floor: floor.byte_floor(),
        inner: CaptureModels::default(),
    });
    let mut fresh = row;
    fresh["message"]["id"] = json!("first-after-attach");
    fresh["message"]["model"] = json!("new-response");
    std::fs::write(&path, format!("{old}\n{fresh}")).unwrap();
    std::fs::write(
        &paths.hook_log_path,
        json!({"event":"SessionStart","session_id":"native","transcript_path":path}).to_string(),
    )
    .unwrap();
    let stats = forward_once_with_observations(
        store,
        session,
        paths,
        Arc::new(sink),
        None,
        Some(capture.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        stats.text_events, 0,
        "display keeps its intentional history skip"
    );
    let calls = capture.inner.0.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].1.len(),
        1,
        "display discovery EOF cannot consume the first newly admitted model response"
    );
    assert_eq!(calls[0].1[0].0.native_message_id, "first-after-attach");
    assert_eq!(calls[0].1[0].0.model, Ok(Some("new-response".into())));
}

#[test]
fn native_model_admission_captures_source_before_first_response_and_excludes_partial_history() {
    use nexus_harness_claude::native::model_reporting::{
        capture_response_source, ClaudeTranscriptRead,
    };
    let dir = temp_dir("response-admission");
    let hook = dir.join("hooks.jsonl");
    let transcript = dir.join("native.jsonl");
    let start = json!({"event":"SessionStart","session_id":"native","transcript_path":transcript});
    assert!(capture_response_source(&hook, 0, None, None)
        .unwrap()
        .is_none());
    std::fs::write(&hook, "{\"event\":\"SessionStart\"").unwrap();
    assert!(
        capture_response_source(&hook, 0, None, None)
            .unwrap()
            .is_none(),
        "partial native hook is pending, not a completed invalid source"
    );
    std::fs::write(&hook, "{ invalid }").unwrap();
    assert!(
        capture_response_source(&hook, 0, None, None).is_err(),
        "malformed completed input is not readiness"
    );
    std::fs::write(&hook, start.to_string()).unwrap();
    let proof = capture_response_source(&hook, 0, None, None)
        .unwrap()
        .expect("positive new SessionStart resolves source before first prompt");
    assert_eq!(proof.root(), "native");
    let checkpoint = proof.into_checkpoint();
    assert_eq!(
        checkpoint.byte_floor(),
        0,
        "missing at admission is explicit, not later EOF"
    );
    let row = json!({"type":"assistant","sessionId":"native","isSidechain":false,"message":{"type":"message","role":"assistant","id":"first","model":"actual","content":[]}}).to_string();
    std::fs::write(&transcript, &row).unwrap();
    let first = ClaudeTranscriptRead::open(&transcript).unwrap();
    assert!(first.continues(&checkpoint));
    assert_eq!(first.response_models_after(0).len(), 1);
    // A partially written OLD object at admission cannot acquire a new observed timestamp.
    std::fs::write(&transcript, &row.as_bytes()[..10]).unwrap();
    let partial = capture_response_source(&hook, 0, Some("native"), None)
        .unwrap()
        .unwrap()
        .into_checkpoint();
    let mut next: serde_json::Value = serde_json::from_str(&row).unwrap();
    next["message"]["id"] = json!("second");
    std::fs::write(&transcript, format!("{row}\n{next}")).unwrap();
    let complete = ClaudeTranscriptRead::open(&transcript).unwrap();
    assert!(complete.continues(&partial));
    let facts = complete.response_models_after(partial.byte_floor());
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].0.native_message_id, "second");
    assert!(
        capture_response_source(&hook, start.to_string().len() as u64, None, None)
            .unwrap()
            .is_none(),
        "historical SessionStart cannot lend a fresh owner its root"
    );
    assert!(capture_response_source(&hook, 0, Some("foreign"), None).is_err());
    drop((checkpoint, first, partial, complete));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn resume_model_admission_waits_for_fresh_session_start_before_confirming_or_rotating() {
    use nexus_harness_claude::native::model_reporting::{
        capture_response_source, capture_response_source_for_resume,
    };
    let dir = temp_dir("resume-response-admission");
    let hook = dir.join("hooks.jsonl");
    let old = dir.join("old.jsonl");
    let rotated = dir.join("rotated.jsonl");
    std::fs::write(&old, "old-history\n").unwrap();
    std::fs::write(&rotated, "rot-history\n").unwrap();

    let history = format!(
        "{}\n",
        json!({"event":"SessionStart","session_id":"old-root","transcript_path":old})
    );
    std::fs::write(&hook, &history).unwrap();
    let after = history.len() as u64;

    // Strict non-resume capture still falls back to exact retained historical/stored source.
    let strict = capture_response_source(&hook, after, Some("old-root"), Some(("old-root", &old)))
        .unwrap()
        .expect("strict non-resume capture keeps historical/stored fallback");
    assert_eq!(strict.root(), "old-root");
    assert_eq!(
        strict.into_checkpoint().byte_floor(),
        "old-history\n".len() as u64
    );

    // Resume capture must NOT eagerly fall back to historical/stored old-root before a fresh
    // post-offset SessionStart arrives.
    assert!(
        capture_response_source_for_resume(
            &hook,
            after,
            Some("old-root"),
            Some(("old-root", &old))
        )
        .unwrap()
        .is_none(),
        "unconfirmed resume seed must stay Pending until a fresh post-offset SessionStart lands"
    );

    // Single fresh rotated SessionStart resolves to rotated-root with its exact byte floor.
    let rotated_start = format!(
        "{}\n",
        json!({"event":"SessionStart","session_id":"rotated-root","transcript_path":rotated})
    );
    std::fs::write(&hook, format!("{history}{rotated_start}")).unwrap();
    let captured = capture_response_source_for_resume(
        &hook,
        after,
        Some("old-root"),
        Some(("old-root", &old)),
    )
    .unwrap()
    .expect("single fresh rotated SessionStart must resolve");
    assert_eq!(captured.root(), "rotated-root");
    assert_eq!(
        captured.into_checkpoint().byte_floor(),
        "rot-history\n".len() as u64
    );

    // Single fresh SessionStart confirming old-root without transcript_path may use stored/history.
    let confirm_no_path = format!(
        "{}\n",
        json!({"event":"SessionStart","session_id":"old-root"})
    );
    std::fs::write(&hook, format!("{history}{confirm_no_path}")).unwrap();
    let confirmed = capture_response_source_for_resume(
        &hook,
        after,
        Some("old-root"),
        Some(("old-root", &old)),
    )
    .unwrap()
    .expect("fresh SessionStart confirming old-root resolves to old-root");
    assert_eq!(confirmed.root(), "old-root");
    assert_eq!(
        confirmed.into_checkpoint().byte_floor(),
        "old-history\n".len() as u64
    );

    // Single fresh rotated SessionStart WITHOUT transcript_path stays Pending (must not fall back to old).
    let rotated_no_path = format!(
        "{}\n",
        json!({"event":"SessionStart","session_id":"rotated-root"})
    );
    std::fs::write(&hook, format!("{history}{rotated_no_path}")).unwrap();
    assert!(
        capture_response_source_for_resume(
            &hook,
            after,
            Some("old-root"),
            Some(("old-root", &old)),
        )
        .unwrap()
        .is_none(),
        "rotated SessionStart without transcript_path must stay Pending, never fall back to old"
    );

    // Two conflicting fresh SessionStart IDs after offset must fail closed.
    let conflict = format!(
        "{history}{}\n{}\n",
        json!({"event":"SessionStart","session_id":"a","transcript_path":dir.join("a.jsonl")}),
        json!({"event":"SessionStart","session_id":"b","transcript_path":dir.join("b.jsonl")})
    );
    std::fs::write(&hook, conflict).unwrap();
    assert!(
        capture_response_source_for_resume(
            &hook,
            after,
            Some("old-root"),
            Some(("old-root", &old))
        )
        .is_err(),
        "conflicting fresh SessionStart IDs must fail closed"
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn native_model_source_requires_retained_file_and_unchanged_prefix() {
    use nexus_harness_claude::native::model_reporting::ClaudeTranscriptRead;
    let dir = temp_dir("model-source-continuity");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"old record\n").unwrap();
    let initial = ClaudeTranscriptRead::open(&path).unwrap();
    let floor = initial.checkpoint();
    assert_eq!(floor.byte_floor(), 11);
    std::fs::write(&path, b"old record\nnew record\n").unwrap();
    let appended = ClaudeTranscriptRead::open(&path).unwrap();
    assert!(appended.continues(&floor));
    let next = appended.checkpoint();
    std::fs::write(&path, b"short").unwrap();
    assert!(
        !ClaudeTranscriptRead::open(&path).unwrap().continues(&next),
        "observed truncation loses source authority"
    );
    std::fs::write(&path, b"NEW record\nnew record\n").unwrap();
    assert!(
        !ClaudeTranscriptRead::open(&path).unwrap().continues(&next),
        "regrown changed prefix is not an append"
    );
    std::fs::rename(&path, dir.join("rotated.jsonl")).unwrap();
    std::fs::write(&path, b"old record\nnew record\n").unwrap();
    assert!(
        !ClaudeTranscriptRead::open(&path).unwrap().continues(&next),
        "same bytes at replacement path do not inherit retained file identity"
    );
    std::fs::remove_file(&path).unwrap();
    assert!(ClaudeTranscriptRead::open(&path).is_err());
    drop((initial, appended, floor, next));
    std::fs::remove_dir_all(dir).unwrap();
}

#[derive(Default)]
struct CaptureModels(
    Mutex<
        Vec<(
            std::path::PathBuf,
            Vec<(
                nexus_harness_claude::native::model_reporting::ClaudeResponseModel,
                u64,
            )>,
            Option<u64>,
            bool,
        )>,
    >,
);

#[async_trait]
impl nexus_harness_claude::native::forwarder::ClaudeHookObservationSink for CaptureModels {
    fn observe_hooks(
        &self,
        _: &[nexus_harness_claude::native::transcript::ClaudeHookRecord],
        _: Option<u64>,
        _: bool,
    ) {
    }
    fn observe_models(
        &self,
        path: &std::path::Path,
        records: &[(
            nexus_harness_claude::native::model_reporting::ClaudeResponseModel,
            u64,
        )],
        source: Option<&nexus_harness_claude::native::model_reporting::ClaudeTranscriptRead>,
        complete: bool,
    ) {
        self.0.lock().unwrap().push((
            path.to_owned(),
            records.to_vec(),
            source.map(|s| s.len()),
            complete,
        ));
    }
}

#[tokio::test]
async fn native_response_models_use_actual_transcript_records_and_offsets_without_text() {
    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    use nexus_harness_claude::native::transcript::parse_transcript_value;
    let (store, session, paths, sink) = setup("response-model-offsets").await;
    let models = Arc::new(CaptureModels::default());
    let record = json!({"type":"assistant", "isSidechain":false, "sessionId":"native-root", "message":{"type":"message", "role":"assistant", "id":"msg-thinking", "model":"claude-response-exact", "content":[{"type":"thinking", "thinking":"private"}]}});
    let parsed = parse_transcript_value(&record).unwrap();
    assert!(parsed.assistant_text.is_empty());
    assert_eq!(
        parsed.response_model.as_ref().unwrap().native_message_id,
        "msg-thinking"
    );
    let first = record.to_string();
    let mut child = record.clone();
    child["isSidechain"] = json!(true);
    child["message"]["id"] = json!("child-msg");
    let bytes = format!("{first}\n{}\n{{\"type\":", child);
    let path = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&path, &bytes).unwrap();
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(models.clone()),
    )
    .await
    .unwrap();
    {
        let calls = models.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, path);
        assert_eq!(calls[0].1.len(), 1, "child metadata is not parent evidence");
        assert_eq!(calls[0].1[0].1, first.len() as u64);
        assert_eq!(
            calls[0].1[0].0.model,
            Ok(Some("claude-response-exact".into()))
        );
        assert_eq!(calls[0].2, Some(bytes.len() as u64));
        assert!(!calls[0].3, "partial native record must remain explicit");
    }
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(models.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        models.0.lock().unwrap().len(),
        1,
        "unchanged transcript hits stat-skip without re-invoking observe_models or replaying model records"
    );
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(b"\"progress\"}\n").unwrap();
    }
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(models.clone()),
    )
    .await
    .unwrap();
    {
        let calls = models.0.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(
            calls[1].1.is_empty(),
            "persisted cursor does not replay model records"
        );
        assert!(calls[1].3, "completed trailing record clears partial flag");
    }
    std::fs::remove_file(&path).unwrap();
    forward_once_with_observations(
        store,
        session,
        paths,
        Arc::new(sink),
        None,
        Some(models.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        models.0.lock().unwrap().last().unwrap().2,
        None,
        "source loss reaches the binding observer"
    );
}

#[async_trait]
impl nexus_harness_claude::native::forwarder::ClaudeHookObservationSink for CaptureHooks {
    fn observe_hooks(
        &self,
        records: &[nexus_harness_claude::native::transcript::ClaudeHookRecord],
        _: Option<u64>,
        _: bool,
    ) {
        self.0.lock().unwrap().extend_from_slice(records);
    }
}

#[tokio::test]
async fn native_hook_records_preserve_append_order_absolute_offsets_and_validity() {
    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    let (store, session, paths, sink) = setup("ordered-provenance").await;
    let hooks = Arc::new(CaptureHooks::default());
    let first = r#"{"event":"SessionStart","session_id":"native"}"#;
    let second = r#"{"event":"Stop","payload":{"hook_event_name":"UserPromptSubmit","session_id":"native","prompt_id":"A","prompt":"text"}}"#;
    let third = r#"{"event":"StopFailure","session_id":"native","prompt_id":"B"}"#;
    std::fs::write(
        &paths.hook_log_path,
        format!("{first}\n  {second}\n{third}"),
    )
    .unwrap();
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(hooks.clone()),
    )
    .await
    .unwrap();
    let records = hooks.0.lock().unwrap().clone();
    assert_eq!(
        records.iter().map(|r| r.end_offset).collect::<Vec<_>>(),
        vec![
            first.len() as u64,
            (first.len() + 3 + second.len()) as u64,
            (first.len() + 4 + second.len() + third.len()) as u64
        ]
    );
    assert_eq!(
        records
            .iter()
            .map(|r| r.kind.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("SessionStart"), Some("Stop"), Some("StopFailure")]
    );
    assert!(records[0].valid);
    assert!(
        !records[1].valid,
        "conflicting hook aliases cannot establish authority"
    );
    assert_eq!(records[2].prompt_id.as_deref(), Some("B"));
    forward_once_with_observations(
        store,
        session,
        paths,
        Arc::new(sink),
        None,
        Some(hooks.clone()),
    )
    .await
    .unwrap();
    assert_eq!(hooks.0.lock().unwrap().len(), 3);
}

#[derive(Clone, Default)]
struct CaptureSink {
    events: Arc<Mutex<Vec<WsEvent>>>,
}

#[async_trait]
impl EventSink for CaptureSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[derive(Clone, Default)]
struct CaptureToolSink {
    observations: Arc<Mutex<Vec<(SessionId, ToolCallObservation)>>>,
}

impl ClaudeToolObservationSink for CaptureToolSink {
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation) {
        self.observations
            .lock()
            .unwrap()
            .push((session.clone(), observation));
    }
}

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-claude-forwarder-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn setup(label: &str) -> (Arc<Store>, SessionId, ClaudeNativeBridgePaths, CaptureSink) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId(format!("s_{label}"));
    let paths = ClaudeNativeBridgePaths::new(&temp_dir(label), &session);
    write_launch_settings(&paths, "blake", "nexus", "/usr/bin/nexus").unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: temp_dir(&format!("{label}-cwd")),
            transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    (store, session, paths, CaptureSink::default())
}

async fn seed_identity_session(store: &Store, runtime: &SessionId, name: &str, agent_id: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.to_string(),
            project: "default".to_string(),
            name: Some(name.to_string()),
            default_harness: Some("claude".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: runtime.clone(),
            name: Some(name.to_string()),
            agent: Some("claude".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: Some(format!("ck_{name}")),
            cwd: Some("/work/project".to_string()),
            project: "default".to_string(),
            transport: Some("pty".to_string()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(runtime, agent_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn forwarder_tolerates_missing_files() {
    let (store, session, paths, sink) = setup("missing").await;

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.text_events, 0);
    assert!(sink.events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn forwarder_emits_message_deltas_and_turn_end() {
    let (store, session, paths, sink) = setup("deltas").await;
    std::fs::write(
        &paths.message_delta_log_path,
        [
            r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"Hel"}}"#,
            r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"lo"}}"#,
        ]
        .join("\n"),
    )
    .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"Stop","payload":{"hook_event_name":"Stop","reason":"end_turn"}}"#,
    )
    .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(stats.text_events, 1);
    assert_eq!(stats.turn_end_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "Hello");
    assert!(matches!(
        &events[1],
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    ));

    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert!(state.message_delta_cursor > 0);
    assert!(state.hook_cursor > 0);
}

#[tokio::test]
async fn forwarder_emits_user_prompt_submit_as_user_input() {
    let (store, session, paths, sink) = setup("user-input").await;
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"claude-real","prompt_id":"p_123","prompt":"hello from web"}}"#,
    )
    .unwrap();
    std::fs::write(
        &paths.message_delta_log_path,
        r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"reply"}}"#,
    )
    .unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&paths.hook_log_path)
        .unwrap()
        .write_all(
            br#"
{"event":"Stop","payload":{"hook_event_name":"Stop","reason":"end_turn"}}"#,
        )
        .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.user_input_events, 1);
    assert_eq!(stats.text_events, 1);
    assert_eq!(stats.turn_end_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 3);
    assert_agent_update(&events[0], AgentUpdateKind::UserInput, "hello from web");
    assert_agent_update(&events[1], AgentUpdateKind::Text, "reply");
    assert!(matches!(
        &events[2],
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    ));
}

#[tokio::test]
async fn forwarder_counts_session_start_hook_for_delivery_rearm() {
    let (store, session, paths, sink) = setup("session-start").await;
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"SessionStart","payload":{"hook_event_name":"SessionStart","session_id":"claude-real"}}"#,
    )
    .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.session_start_events, 1);
    assert!(
        sink.events.lock().unwrap().is_empty(),
        "SessionStart re-arms delivery but does not render as an agent update"
    );
}

#[tokio::test]
async fn forwarder_suppresses_duplicate_final_transcript_text() {
    let (store, session, paths, sink) = setup("dedupe").await;
    std::fs::write(
        &paths.message_delta_log_path,
        r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"done"}}"#,
    )
    .unwrap();
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"done"}]}}"#,
    )
    .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.text_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "done");
}

#[tokio::test]
async fn forwarder_correlates_claude_2_1_headed_completion_across_id_namespaces() {
    let (store, session, paths, sink) = setup("claude-2-1-headed-dedupe").await;
    let reply = "Hello! What can I help you with today?";

    // Claude 2.1's MessageDisplay hook uses a hook UUID that does not appear in its transcript.
    std::fs::write(
        &paths.message_delta_log_path,
        format!(
            r#"{{"event":"MessageDisplay","payload":{{"hook_event_name":"MessageDisplay","prompt_id":"00000000-0000-4000-8000-000000000106","turn_id":"00000000-0000-4000-8000-000000000108","message_id":"00000000-0000-4000-8000-000000000109","index":0,"delta":{reply:?},"final":true}}}}"#
        ),
    )
    .unwrap();
    let streamed = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(streamed.text_events, 1);
    assert_agent_update(
        &sink.events.lock().unwrap()[0],
        AgentUpdateKind::Text,
        reply,
    );
    sink.events.lock().unwrap().clear();

    // The durable transcript then writes thinking + text rows under a different model msg_* id.
    // Both rows carry stop_reason=end_turn, while the native Stop hook is the sole real boundary.
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        [
            json!({
                "type": "assistant",
                "uuid": "00000000-0000-4000-8000-000000000107",
                "message": {
                    "id": "msg_synthetic_completion_001",
                    "role": "assistant",
                    "content": [{ "type": "thinking", "thinking": "hidden" }],
                    "stop_reason": "end_turn",
                },
            })
            .to_string(),
            json!({
                "type": "assistant",
                "uuid": "00000000-0000-4000-8000-000000000110",
                "message": {
                    "id": "msg_synthetic_completion_001",
                    "role": "assistant",
                    "content": [{ "type": "text", "text": reply }],
                    "stop_reason": "end_turn",
                },
            })
            .to_string(),
        ]
        .join("\n"),
    )
    .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        format!(
            r#"{{"event":"Stop","payload":{{"hook_event_name":"Stop","prompt_id":"00000000-0000-4000-8000-000000000106","last_assistant_message":{reply:?}}}}}"#
        ),
    )
    .unwrap();

    let finalized = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(finalized.text_events, 0);
    assert_eq!(finalized.turn_end_events, 1);
    {
        let events = sink.events.lock().unwrap();
        assert_eq!(
            events.len(),
            2,
            "the transcript copy names its own id, and the native Stop boundary remains"
        );
        assert!(matches!(
            &events[0],
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data["text"] == "" && data["aliases"].as_array().is_some_and(|ids| ids.len() == 1)
        ));
        assert!(matches!(
            &events[1],
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::TurnEnd,
                ..
            }
        ));
    }
    assert!(
        nexus_store::repos::ProducerIdentities::new(&store)
            .list_for_runtime(&session.0)
            .await
            .unwrap()
            .is_empty(),
        "the displayed occurrence is consumed exactly once"
    );
    sink.events.lock().unwrap().clear();
    let replay = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(replay, Default::default());
    assert!(sink.events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn forwarder_groups_transcript_only_thinking_and_text_into_one_completion() {
    let (store, session, paths, sink) = setup("transcript-group").await;
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        [
            r#"{"type":"assistant","message":{"id":"msg_fallback","role":"assistant","content":[{"type":"thinking","thinking":"hidden"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"assistant","message":{"id":"msg_fallback","role":"assistant","content":[{"type":"text","text":"fallback"}],"stop_reason":"end_turn"}}"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.text_events, 1);
    assert_eq!(stats.turn_end_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "fallback");
    assert!(matches!(
        &events[1],
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    ));
}

#[tokio::test]
async fn forwarder_transcript_fallback_stamps_item_id_when_present_and_omits_when_missing() {
    let (store, session, paths, sink) = setup("transcript-fallback-itemid").await;
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        [
            r#"{"type":"assistant","message":{"id":"msg_fallback_1","role":"assistant","content":[{"type":"text","text":"with id"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"without id"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"assistant","message":{"id":"   ","role":"assistant","content":[{"type":"text","text":"blank id"}],"stop_reason":"end_turn"}}"#,
        ]
        .join("\n"),
    )
    .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.text_events, 3);
    let text_payloads: Vec<serde_json::Value> = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        text_payloads,
        vec![
            json!({ "text": "with id", "itemId": "msg_fallback_1" }),
            json!({ "text": "without id" }),
            json!({ "text": "blank id" }),
        ]
    );
}

#[tokio::test]
async fn forwarder_preserves_two_identical_displayed_completions_as_two_occurrences() {
    let (store, session, paths, sink) = setup("identical-occurrences").await;
    let transcript_path = paths.bridge_dir.join("transcript.jsonl");

    for turn in 1..=2 {
        let display = format!(
            r#"{{"event":"MessageDisplay","payload":{{"hook_event_name":"MessageDisplay","prompt_id":"prompt-{turn}","message_id":"hook-{turn}","index":0,"delta":"same reply","final":true}}}}"#
        );
        if turn == 1 {
            std::fs::write(&paths.message_delta_log_path, display).unwrap();
        } else {
            std::fs::OpenOptions::new()
                .append(true)
                .open(&paths.message_delta_log_path)
                .unwrap()
                .write_all(format!("\n{display}").as_bytes())
                .unwrap();
        }
        forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();

        let model_message_id = format!("model-{turn}");
        let transcript = [
            json!({
                "type": "assistant",
                "message": {
                    "id": model_message_id.clone(),
                    "role": "assistant",
                    "content": [{ "type": "thinking", "thinking": "hidden" }],
                    "stop_reason": "end_turn",
                },
            })
            .to_string(),
            json!({
                "type": "assistant",
                "message": {
                    "id": model_message_id,
                    "role": "assistant",
                    "content": [{ "type": "text", "text": "same reply" }],
                    "stop_reason": "end_turn",
                },
            })
            .to_string(),
        ]
        .join("\n");
        let stop = format!(
            r#"{{"event":"Stop","payload":{{"hook_event_name":"Stop","prompt_id":"prompt-{turn}","last_assistant_message":"same reply"}}}}"#
        );
        for (path, body) in [(&transcript_path, transcript), (&paths.hook_log_path, stop)] {
            let mut options = std::fs::OpenOptions::new();
            options.create(true).append(true);
            let mut file = options.open(path).unwrap();
            if turn > 1 {
                file.write_all(b"\n").unwrap();
            }
            file.write_all(body.as_bytes()).unwrap();
        }
        forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
    }

    let events: Vec<WsEvent> = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| {
            !matches!(event, WsEvent::AgentUpdate { data, .. } if data.get("aliases").is_some())
        })
        .cloned()
        .collect();
    assert_eq!(events.len(), 4);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "same reply");
    assert!(matches!(
        &events[1],
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    ));
    assert_agent_update(&events[2], AgentUpdateKind::Text, "same reply");
    assert!(matches!(
        &events[3],
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    ));
}

#[tokio::test]
async fn forwarder_emits_transcript_tool_use_and_result_updates() {
    let (store, session, paths, sink) = setup("tool-calls").await;
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        [
            r#"{"type":"assistant","sessionId":"claude-real","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_read","name":"Read","input":{"file_path":"README.md"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_read","content":"README contents"}]}}"#,
        ]
        .join("\n"),
    )
    .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.tool_call_events, 2);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_tool_call_update(
        &events[0],
        json!({
            "id": "toolu_read",
            "tool": "Read",
            "title": "Read",
            "status": "in_progress",
            "input": { "file_path": "README.md" },
        }),
    );
    assert_tool_call_update(
        &events[1],
        json!({
            "id": "toolu_read",
            "status": "completed",
            "content": "README contents",
        }),
    );
}

#[tokio::test]
async fn forwarder_publishes_transcript_tool_call_observations() {
    let (store, session, paths, sink) = setup("tool-call-observations").await;
    let tool_sink = CaptureToolSink::default();
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        [
            r#"{"type":"assistant","sessionId":"claude-real","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_read","name":"Read","input":{"file_path":"README.md"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_read","content":"README contents","is_error":false}]}}"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let tool_events: Arc<dyn ClaudeToolObservationSink> = Arc::new(tool_sink.clone());

    let stats = forward_once_with_tool_observations(
        store,
        session.clone(),
        paths,
        Arc::new(sink.clone()),
        Some(tool_events),
    )
    .await
    .unwrap();

    assert_eq!(stats.tool_call_events, 2);
    assert_eq!(
        sink.events.lock().unwrap().len(),
        2,
        "transcript fallback still renders the visible tool-call row"
    );
    let observations = tool_sink.observations.lock().unwrap();
    assert_eq!(observations.len(), 2);
    assert_eq!(observations[0].0, session);
    assert_tool_observation(
        &observations[0].1,
        Some("toolu_read"),
        "Read",
        ToolCallPhase::Pre,
        true,
    );
    assert_tool_observation(
        &observations[1].1,
        Some("toolu_read"),
        "",
        ToolCallPhase::Post,
        true,
    );
}

#[tokio::test]
async fn forwarder_publishes_hook_tool_call_observations_without_visible_rows() {
    let (store, session, paths, sink) = setup("hook-tool-call-observations").await;
    let tool_sink = CaptureToolSink::default();
    std::fs::write(
        &paths.hook_log_path,
        [
            r#"{"event":"PreToolUse","payload":{"hook_event_name":"PreToolUse","session_id":"claude-real","tool_use_id":"toolu_edit","tool_name":"Edit","tool_input":{"file_path":"README.md"}}}"#,
            r#"{"event":"PostToolUse","payload":{"hook_event_name":"PostToolUse","session_id":"claude-real","tool_use_id":"toolu_edit","status":"failed","error":"permission denied"}}"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let tool_events: Arc<dyn ClaudeToolObservationSink> = Arc::new(tool_sink.clone());

    let stats = forward_once_with_tool_observations(
        store,
        session,
        paths,
        Arc::new(sink.clone()),
        Some(tool_events),
    )
    .await
    .unwrap();

    assert_eq!(
        stats.tool_call_events, 0,
        "hook observations are developer events only; they do not render AG-UI tool rows"
    );
    assert!(
        sink.events.lock().unwrap().is_empty(),
        "hook tool observations must not emit WsEvent agent updates"
    );
    let observations = tool_sink.observations.lock().unwrap();
    assert_eq!(observations.len(), 2);
    assert_tool_observation(
        &observations[0].1,
        Some("toolu_edit"),
        "Edit",
        ToolCallPhase::Pre,
        true,
    );
    assert_tool_observation(
        &observations[1].1,
        Some("toolu_edit"),
        "",
        ToolCallPhase::Post,
        false,
    );
}

#[tokio::test]
async fn forwarder_resumes_from_persisted_cursors() {
    let (store, session, paths, sink) = setup("resume").await;
    std::fs::write(
        &paths.message_delta_log_path,
        r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"one"}}"#,
    )
    .unwrap();
    forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    sink.events.lock().unwrap().clear();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&paths.message_delta_log_path)
        .unwrap()
        .write_all(
            br#"
{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"two"}}"#,
        )
        .unwrap();

    forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "two");
}

#[tokio::test]
async fn forwarder_retries_partial_trailing_hook_object() {
    let (store, session, paths, sink) = setup("partial").await;
    std::fs::write(
        &paths.message_delta_log_path,
        r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"one"}}{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"two"#,
    )
    .unwrap();

    forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    {
        let events = sink.events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_agent_update(&events[0], AgentUpdateKind::Text, "one");
    }
    let partial_len = std::fs::metadata(&paths.message_delta_log_path)
        .unwrap()
        .len() as i64;
    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert!(state.message_delta_cursor < partial_len);

    sink.events.lock().unwrap().clear();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&paths.message_delta_log_path)
        .unwrap()
        .write_all(br#""}}"#)
        .unwrap();

    forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "two");
}

#[tokio::test]
async fn forwarder_discovers_real_transcript_path_without_replaying_old_history() {
    let (store, session, paths, sink) = setup("transcript-path").await;
    let real_transcript = paths.bridge_dir.join("real-claude-transcript.jsonl");
    std::fs::write(
        &real_transcript,
        r#"{"type":"assistant","sessionId":"claude-real","message":{"role":"assistant","content":[{"type":"text","text":"old history"}],"stop_reason":"end_turn"}}"#,
    )
    .unwrap();
    let old_len = std::fs::metadata(&real_transcript).unwrap().len() as i64;
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "claude-real",
                "transcript_path": real_transcript,
            },
        })
        .to_string(),
    )
    .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(stats.text_events, 0);
    assert!(sink.events.lock().unwrap().is_empty());
    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.claude_session_id.as_deref(), Some("claude-real"));
    assert_eq!(
        state.transcript_path.as_deref(),
        Some(real_transcript.as_path())
    );
    assert_eq!(state.transcript_cursor, old_len);

    sink.events.lock().unwrap().clear();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&real_transcript)
        .unwrap()
        .write_all(
            br#"
{"type":"assistant","sessionId":"claude-real","message":{"role":"assistant","content":[{"type":"text","text":"fresh reply"}],"stop_reason":"end_turn"}}"#,
        )
        .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.text_events, 1);
    assert_eq!(stats.turn_end_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "fresh reply");
    assert!(matches!(
        &events[1],
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    ));
}

#[tokio::test]
async fn forwarder_repairs_consumed_hook_binding_when_stored_transcript_is_missing() {
    let (store, session, paths, sink) = setup("stale-static-binding").await;
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let stale_transcript = paths.bridge_dir.join("never-created-transcript.jsonl");
    repo.set_claude_session(&session, "claude-static-wrong", Some(stale_transcript))
        .await
        .unwrap();

    let real_transcript = paths.bridge_dir.join("actual-claude-transcript.jsonl");
    std::fs::write(
        &real_transcript,
        r#"{"type":"assistant","sessionId":"claude-hook-truth","message":{"role":"assistant","content":[{"type":"text","text":"old transcript history"}],"stop_reason":"end_turn"}}"#,
    )
    .unwrap();
    let old_len = std::fs::metadata(&real_transcript).unwrap().len() as i64;
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "claude-hook-truth",
                "transcript_path": real_transcript,
            },
        })
        .to_string(),
    )
    .unwrap();
    let consumed_hook_cursor = std::fs::metadata(&paths.hook_log_path).unwrap().len() as i64;
    repo.set_hook_cursor(&session, consumed_hook_cursor)
        .await
        .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(stats.text_events, 0);
    assert!(
        sink.events.lock().unwrap().is_empty(),
        "repair must not replay old transcript history"
    );
    let state = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(
        state.claude_session_id.as_deref(),
        Some("claude-hook-truth")
    );
    assert_eq!(
        state.transcript_path.as_deref(),
        Some(real_transcript.as_path())
    );
    assert_eq!(state.transcript_cursor, old_len);

    std::fs::OpenOptions::new()
        .append(true)
        .open(&real_transcript)
        .unwrap()
        .write_all(
            br#"
{"type":"assistant","sessionId":"claude-hook-truth","message":{"role":"assistant","content":[{"type":"text","text":"fresh visible reply"}],"stop_reason":"end_turn"}}"#,
        )
        .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(stats.text_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "fresh visible reply");
}

#[tokio::test]
async fn forwarder_does_not_rebind_full_hook_path_without_native_session_id() {
    let (store, session, paths, sink) = setup("path-without-native-id").await;
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let stale_transcript = paths.bridge_dir.join("missing-static-transcript.jsonl");
    repo.set_transcript_path(&session, stale_transcript.clone())
        .await
        .unwrap();

    let unowned_transcript = paths.bridge_dir.join("unowned-transcript.jsonl");
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "transcript_path": unowned_transcript,
            },
        })
        .to_string(),
    )
    .unwrap();
    let consumed_hook_cursor = std::fs::metadata(&paths.hook_log_path).unwrap().len() as i64;
    repo.set_hook_cursor(&session, consumed_hook_cursor)
        .await
        .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths,
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(stats.text_events, 0);
    assert!(sink.events.lock().unwrap().is_empty());
    let state = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert!(state.claude_session_id.is_none());
    assert_eq!(state.transcript_path, Some(stale_transcript));
}

#[tokio::test]
async fn forwarder_ignores_legacy_global_binding_and_keeps_claude_hint_runtime_scoped() {
    let (store, session, paths, sink) = setup("capstone-rebind-reject").await;
    seed_identity_session(&store, &session, "attempted", "a_attempted").await;
    let owner = SessionId("s_true_owner".into());
    seed_identity_session(&store, &owner, "owner", "a_owner").await;
    NativeThreadBindings::new(&store)
        .claim(NewNativeThreadBinding {
            provider: "claude".into(),
            kind: "harness".into(),
            native_thread_id: "claude-owned-by-other-agent".into(),
            agent_id: "a_owner".into(),
            project: "default".into(),
            runtime_id: Some(owner.0.clone()),
        })
        .await
        .unwrap();

    let real_transcript = paths.bridge_dir.join("owned-by-other-agent.jsonl");
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "claude-owned-by-other-agent",
                "transcript_path": real_transcript,
            },
        })
        .to_string(),
    )
    .unwrap();
    let consumed_hook_cursor = std::fs::metadata(&paths.hook_log_path).unwrap().len() as i64;
    ClaudeRuntimeStateRepo::new(&store)
        .set_hook_cursor(&session, consumed_hook_cursor)
        .await
        .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths,
        Arc::new(sink.clone()),
    )
    .await
    .expect("a legacy global Claude binding must not decide Nexus runtime identity");

    assert_eq!(stats, Default::default());
    assert!(
        sink.events.lock().unwrap().is_empty(),
        "repairing a consumed hook must not replay visible events"
    );
    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(
        state.claude_session_id.as_deref(),
        Some("claude-owned-by-other-agent"),
        "Claude's id is retained as this runtime's opaque provider correlation key"
    );
}

#[tokio::test]
async fn forwarder_keeps_duplicate_claude_hint_scoped_to_attempting_runtime() {
    let (store, session, paths, sink) = setup("duplicate-native-owner").await;
    let owner = SessionId("s_existing_owner".into());
    let owner_transcript = paths.bridge_dir.join("owner-transcript.jsonl");
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.upsert_launch(ClaudeRuntimeLaunch {
        runtime_id: owner.clone(),
        bridge_dir: paths.bridge_dir.join("owner-bridge"),
        claude_session_id: None,
        launch_cwd: temp_dir("duplicate-native-owner-cwd"),
        transcript_path: Some(owner_transcript),
        bridge_pid: None,
        hook_pids_json: None,
    })
    .await
    .unwrap();
    repo.set_session(
        &owner,
        "claude-real",
        Some(paths.bridge_dir.join("owner-real.jsonl")),
    )
    .await
    .unwrap();
    let attempted_transcript = paths.bridge_dir.join("attempted-real.jsonl");
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "claude-real",
                "transcript_path": attempted_transcript,
                "prompt": "wrong bridge",
            },
        })
        .to_string(),
    )
    .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .expect("duplicate Claude hints must not merge or reject Nexus runtimes");

    assert_eq!(stats.user_input_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    match &events[0] {
        WsEvent::AgentUpdate {
            session_id,
            kind,
            data,
        } => {
            assert_eq!(session_id, &session);
            assert_eq!(*kind, AgentUpdateKind::UserInput);
            assert_eq!(data["text"], "wrong bridge");
        }
        other => panic!("expected runtime-scoped agent.update, got {other:?}"),
    }
    drop(events);
    let attempted = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("attempting runtime state");
    assert_eq!(
        attempted.claude_session_id.as_deref(),
        Some("claude-real"),
        "the provider key is scoped by Nexus runtime rather than globally claimed"
    );
}

#[tokio::test]
async fn forwarder_scopes_duplicate_claude_hint_without_transcript_path() {
    let (store, session, paths, sink) = setup("duplicate-native-owner-no-path").await;
    let owner = SessionId("s_existing_owner_no_path".into());
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.upsert_launch(ClaudeRuntimeLaunch {
        runtime_id: owner.clone(),
        bridge_dir: paths.bridge_dir.join("owner-bridge"),
        claude_session_id: None,
        launch_cwd: temp_dir("duplicate-native-owner-no-path-cwd"),
        transcript_path: None,
        bridge_pid: None,
        hook_pids_json: None,
    })
    .await
    .unwrap();
    repo.set_session(&owner, "claude-real-no-path", None)
        .await
        .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"claude-real-no-path","prompt":"wrong bridge without path"}}"#,
    )
    .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .expect("a duplicate opaque provider hint must remain runtime-scoped");

    assert_eq!(stats.user_input_events, 1);
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    match &events[0] {
        WsEvent::AgentUpdate {
            session_id,
            kind,
            data,
        } => {
            assert_eq!(session_id, &session);
            assert_eq!(*kind, AgentUpdateKind::UserInput);
            assert_eq!(data["text"], "wrong bridge without path");
        }
        other => panic!("expected runtime-scoped agent.update, got {other:?}"),
    }
    drop(events);
    let attempted = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("attempting runtime state");
    assert_eq!(
        attempted.claude_session_id.as_deref(),
        Some("claude-real-no-path"),
        "the provider key remains an opaque correlation hint even without a transcript path"
    );
}

#[tokio::test]
async fn forwarder_rejects_mixed_hook_native_session_ids_before_emitting() {
    let (store, session, paths, sink) = setup("mixed-hook-session-ids").await;
    std::fs::write(
        &paths.hook_log_path,
        [
            r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"foreign-claude-session","prompt":"foreign prompt"}}"#,
            r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"current-claude-session","prompt":"current prompt"}}"#,
        ]
        .join("\n"),
    )
    .unwrap();

    let err = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .expect_err("mixed native Claude ids in one hook batch must fail closed");

    assert!(
        err.to_string().contains("foreign-claude-session")
            && err.to_string().contains("current-claude-session"),
        "unexpected error: {err}"
    );
    assert!(
        sink.events.lock().unwrap().is_empty(),
        "mixed native ids must be rejected before any hook user_input emits"
    );
    let attempted = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("attempting runtime state");
    assert!(
        attempted.claude_session_id.is_none(),
        "mixed-id rejection must not persist the latest id"
    );
}

#[tokio::test]
async fn forwarder_rejects_mixed_message_delta_native_session_ids_before_emitting() {
    let (store, session, paths, sink) = setup("mixed-message-session-ids").await;
    std::fs::write(
        &paths.message_delta_log_path,
        [
            r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","session_id":"foreign-claude-session","delta":"foreign"}}"#,
            r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","session_id":"current-claude-session","delta":"current"}}"#,
        ]
        .join("\n"),
    )
    .unwrap();

    let err = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .expect_err("mixed native Claude ids in one message-delta batch must fail closed");

    assert!(
        err.to_string().contains("foreign-claude-session")
            && err.to_string().contains("current-claude-session"),
        "unexpected error: {err}"
    );
    assert!(
        sink.events.lock().unwrap().is_empty(),
        "mixed native ids must be rejected before message deltas are concatenated"
    );
    let attempted = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("attempting runtime state");
    assert!(
        attempted.claude_session_id.is_none(),
        "mixed-id rejection must not persist the latest id"
    );
}

fn assert_agent_update(event: &WsEvent, kind: AgentUpdateKind, text: &str) {
    match event {
        WsEvent::AgentUpdate { kind: k, data, .. } => {
            assert_eq!(*k, kind);
            assert_eq!(data["text"], text);
        }
        other => panic!("expected agent.update, got {other:?}"),
    }
}

fn assert_tool_call_update(event: &WsEvent, expected: serde_json::Value) {
    match event {
        WsEvent::AgentUpdate { kind, data, .. } => {
            assert_eq!(*kind, AgentUpdateKind::ToolCall);
            assert_eq!(*data, expected);
        }
        other => panic!("expected tool_call agent.update, got {other:?}"),
    }
}

fn assert_tool_observation(
    observation: &ToolCallObservation,
    id: Option<&str>,
    tool: &str,
    phase: ToolCallPhase,
    ok: bool,
) {
    assert_eq!(observation.tool_call_id.as_deref(), id);
    assert_eq!(observation.tool, tool);
    assert_eq!(observation.phase, phase);
    assert_eq!(observation.ok, ok);
}

use std::io::Write;

#[tokio::test]
async fn forwarder_follows_a_forked_claude_session_start() {
    let (store, session, paths, sink) = setup("forked-session").await;
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let old_transcript = paths.bridge_dir.join("old-session.jsonl");
    let new_transcript = paths.bridge_dir.join("forked-session.jsonl");
    let history = r#"{"type":"assistant","sessionId":"old-claude","message":{"role":"assistant","content":[{"type":"text","text":"before fork"}],"stop_reason":"end_turn"}}"#;
    std::fs::write(&old_transcript, history).unwrap();
    // A fork copies the history into the new transcript; it must not replay.
    std::fs::write(
        &new_transcript,
        history.replace("old-claude", "forked-claude"),
    )
    .unwrap();
    let copied_len = std::fs::metadata(&new_transcript).unwrap().len() as i64;
    repo.set_claude_session(&session, "old-claude", Some(old_transcript.clone()))
        .await
        .unwrap();
    repo.set_transcript_path_and_cursor(
        &session,
        old_transcript.clone(),
        std::fs::metadata(&old_transcript).unwrap().len() as i64,
    )
    .await
    .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        [
            json!({"event":"SessionStart","payload":{"hook_event_name":"SessionStart","session_id":"forked-claude","source":"fork","transcript_path":new_transcript}}).to_string(),
            json!({"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"forked-claude","transcript_path":new_transcript,"prompt":"after fork"}}).to_string(),
        ]
        .join("\n"),
    )
    .unwrap();
    std::fs::write(
        &paths.message_delta_log_path,
        json!({"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","session_id":"forked-claude","delta":"forked reply","final":true,"message_id":"m-fork"}}).to_string(),
    )
    .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .expect("a forked session start is a sequence, not a collision");

    assert_eq!(stats.session_start_events, 1);
    assert_eq!(stats.user_input_events, 1);
    assert_eq!(stats.text_events, 1);
    let state = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(state.claude_session_id.as_deref(), Some("forked-claude"));
    assert_eq!(
        state.transcript_path.as_deref(),
        Some(new_transcript.as_path())
    );
    assert_eq!(
        state.transcript_cursor, copied_len,
        "copied history must not replay after the fork"
    );
    {
        let events = sink.events.lock().unwrap();
        assert_eq!(
            events.len(),
            2,
            "user input and the streamed reply: {events:?}"
        );
        assert_agent_update(&events[0], AgentUpdateKind::UserInput, "after fork");
        assert_agent_update(&events[1], AgentUpdateKind::Text, "forked reply");
    }

    sink.events.lock().unwrap().clear();
    // The transcript twin of the streamed "forked reply" is deduplicated as usual; the next
    // reply in the forked session is forwarded.
    std::fs::OpenOptions::new()
        .append(true)
        .open(&new_transcript)
        .unwrap()
        .write_all(
            br#"
{"type":"assistant","sessionId":"forked-claude","message":{"role":"assistant","content":[{"type":"text","text":"forked reply"}],"stop_reason":"end_turn"}}
{"type":"assistant","sessionId":"forked-claude","message":{"role":"assistant","content":[{"type":"text","text":"fresh after fork"}],"stop_reason":"end_turn"}}"#,
        )
        .unwrap();
    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(stats.text_events, 1);
    assert_eq!(stats.turn_end_events, 1);
    let events = sink.events.lock().unwrap();
    assert_agent_update(&events[0], AgentUpdateKind::Text, "fresh after fork");
}

#[tokio::test]
async fn forwarder_drops_stray_records_from_a_superseded_claude_session() {
    let (store, session, paths, sink) = setup("stray-session").await;
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let transcript = paths.bridge_dir.join("live-session.jsonl");
    std::fs::write(&transcript, "").unwrap();
    repo.set_claude_session(&session, "live-claude", Some(transcript.clone()))
        .await
        .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        [
            json!({"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"old-claude","prompt":"stale prompt"}}).to_string(),
            json!({"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"live-claude","transcript_path":transcript,"prompt":"live prompt"}}).to_string(),
        ]
        .join("\n"),
    )
    .unwrap();
    std::fs::write(
        &paths.message_delta_log_path,
        [
            json!({"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","session_id":"old-claude","delta":"stale delta","final":true,"message_id":"m-old"}}).to_string(),
            json!({"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","session_id":"live-claude","delta":"live delta","final":true,"message_id":"m-live"}}).to_string(),
        ]
        .join("\n"),
    )
    .unwrap();

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .expect("stray records from a superseded session never stall the owner");

    assert_eq!(stats.user_input_events, 1);
    assert_eq!(stats.text_events, 1);
    {
        let events = sink.events.lock().unwrap();
        assert_eq!(events.len(), 2, "{events:?}");
        assert_agent_update(&events[0], AgentUpdateKind::UserInput, "live prompt");
        assert_agent_update(&events[1], AgentUpdateKind::Text, "live delta");
    }
    let state = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(state.claude_session_id.as_deref(), Some("live-claude"));
    assert_eq!(state.transcript_path.as_deref(), Some(transcript.as_path()));
}

/// Opt-in replay of a real runtime bridge copy from its persisted cursors, read-only:
/// `NEXUS_BRIDGE_COPY=<dir holding hooks.jsonl + message_display.jsonl>` and
/// `NEXUS_BRIDGE_STATE='{"claude_session_id":..,"transcript_path":..,"hook_cursor":..,"transcript_cursor":..,"message_delta_cursor":..}'`.
/// Proves that a bridge which stalled on a forked Claude session now forwards and advances.
#[tokio::test]
async fn real_bridge_copy_forwards_from_its_persisted_cursors() {
    let Some(bridge_dir) = std::env::var_os("NEXUS_BRIDGE_COPY") else {
        return;
    };
    let state: serde_json::Value =
        serde_json::from_str(&std::env::var("NEXUS_BRIDGE_STATE").expect("NEXUS_BRIDGE_STATE"))
            .expect("NEXUS_BRIDGE_STATE is JSON");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_real_bridge_copy".into());
    let bridge_dir = std::path::PathBuf::from(bridge_dir);
    let paths = ClaudeNativeBridgePaths {
        settings_path: bridge_dir.join("settings.json"),
        hook_log_path: bridge_dir.join("hooks.jsonl"),
        message_delta_log_path: bridge_dir.join("message_display.jsonl"),
        identity_path: bridge_dir.join("identity.env"),
        statusline_path: bridge_dir.join("statusline.json"),
        bridge_dir: bridge_dir.clone(),
    };
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let transcript_path = state["transcript_path"]
        .as_str()
        .map(std::path::PathBuf::from);
    repo.upsert_launch(ClaudeRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: bridge_dir.clone(),
        claude_session_id: state["claude_session_id"].as_str().map(str::to_string),
        launch_cwd: bridge_dir.clone(),
        transcript_path: transcript_path.clone(),
        bridge_pid: None,
        hook_pids_json: None,
    })
    .await
    .unwrap();
    if let (Some(id), Some(path)) = (state["claude_session_id"].as_str(), transcript_path) {
        repo.set_claude_session(&session, id, Some(path))
            .await
            .unwrap();
    }
    repo.set_cursors(
        &session,
        state["hook_cursor"].as_i64(),
        state["transcript_cursor"].as_i64(),
        state["message_delta_cursor"].as_i64(),
    )
    .await
    .unwrap();
    let before = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
    let sink = CaptureSink::default();

    let first = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .expect("the stalled bridge forwards");
    let after = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
    let second = forward_once(
        store.clone(),
        session.clone(),
        paths,
        Arc::new(sink.clone()),
    )
    .await
    .expect("the following pass forwards too");
    let settled = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
    let kinds: Vec<String> = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .map(|event| match event {
            WsEvent::AgentUpdate { kind, .. } => format!("{kind:?}"),
            other => format!("{other:?}").chars().take(24).collect(),
        })
        .collect();
    let mut histogram = std::collections::BTreeMap::new();
    for kind in &kinds {
        *histogram.entry(kind.clone()).or_insert(0usize) += 1;
    }
    eprintln!(
        "real bridge copy: before session={:?} hook_cursor={} delta_cursor={} transcript={:?}@{}",
        before.claude_session_id,
        before.hook_cursor,
        before.message_delta_cursor,
        before.transcript_path,
        before.transcript_cursor
    );
    eprintln!(
        "  first pass: {first:?}\n  after: session={:?} hook_cursor={} delta_cursor={} transcript={:?}@{}",
        after.claude_session_id, after.hook_cursor, after.message_delta_cursor,
        after.transcript_path, after.transcript_cursor
    );
    eprintln!(
        "  second pass: {second:?}\n  settled: session={:?} hook_cursor={} delta_cursor={}\n  events by kind: {histogram:?}",
        settled.claude_session_id, settled.hook_cursor, settled.message_delta_cursor
    );
    assert!(
        after.hook_cursor > before.hook_cursor,
        "hook cursor advanced"
    );
    assert_ne!(
        after.claude_session_id, before.claude_session_id,
        "moved to the forked session"
    );
}

#[tokio::test]
async fn forwarder_deduplicates_duplicate_tool_starts_and_results_within_pass() {
    let (store, session, paths, sink) = setup("dedup-tool-within-pass").await;
    let tool_sink = CaptureToolSink::default();
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    // Mirrors captured-evidence.json events 7555-7562: Bash + SendMessage start/complete,
    // followed by duplicate start/complete rows for the exact same tool_use_ids.
    std::fs::write(
        &transcript,
        [
            r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_01Ez4vaodZeeKj8C56oVE4qE","name":"Bash","input":{"command":"echo hi","description":"say hi"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01Ez4vaodZeeKj8C56oVE4qE","content":"hi"}]}}"#,
            r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_018DYoMcXiKaKJf3PtuufzWV","name":"SendMessage","input":{"to":"a1","summary":"hi","message":"hello","type":"message","recipient":"a1"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_018DYoMcXiKaKJf3PtuufzWV","content":"queued"}]}}"#,
            r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_01Ez4vaodZeeKj8C56oVE4qE","name":"Bash","input":{"command":"echo hi","description":"say hi"}}]}}"#,
            r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_018DYoMcXiKaKJf3PtuufzWV","name":"SendMessage","input":{"to":"a1","summary":"hi","message":"hello"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01Ez4vaodZeeKj8C56oVE4qE","content":"hi"}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_018DYoMcXiKaKJf3PtuufzWV","content":"queued"}]}}"#,
        ]
        .join("\n"),
    )
    .unwrap();

    let stats = forward_once_with_tool_observations(
        store,
        session,
        paths,
        Arc::new(sink.clone()),
        Some(Arc::new(tool_sink.clone())),
    )
    .await
    .unwrap();

    assert_eq!(
        stats.tool_call_events, 4,
        "duplicate (tool_use_id, phase) rows in the same pass must be suppressed"
    );
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_tool_call_update(
        &events[0],
        json!({
            "id": "toolu_01Ez4vaodZeeKj8C56oVE4qE",
            "tool": "Bash",
            "title": "Bash",
            "status": "in_progress",
            "input": { "command": "echo hi", "description": "say hi" },
        }),
    );
    assert_tool_call_update(
        &events[1],
        json!({
            "id": "toolu_01Ez4vaodZeeKj8C56oVE4qE",
            "status": "completed",
            "content": "hi",
        }),
    );
    assert_tool_call_update(
        &events[2],
        json!({
            "id": "toolu_018DYoMcXiKaKJf3PtuufzWV",
            "tool": "SendMessage",
            "title": "SendMessage",
            "status": "in_progress",
            "input": { "to": "a1", "summary": "hi", "message": "hello", "type": "message", "recipient": "a1" },
        }),
    );
    assert_tool_call_update(
        &events[3],
        json!({
            "id": "toolu_018DYoMcXiKaKJf3PtuufzWV",
            "status": "completed",
            "content": "queued",
        }),
    );
    assert_eq!(
        tool_sink.observations.lock().unwrap().len(),
        4,
        "duplicate transcript tool phases must not re-publish observations"
    );
}

#[tokio::test]
async fn forwarder_deduplicates_tool_phases_across_passes_and_preserves_distinct_and_failed() {
    let (store, session, paths, sink) = setup("dedup-tool-across-passes").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(
        &transcript,
        [
            r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_a","name":"Bash","input":{"command":"true"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_a","content":"ok","is_error":false}]}}"#,
            r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_b","name":"Bash","input":{"command":"true"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_b","content":"boom","is_error":true}]}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();

    let pass1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        pass1.tool_call_events, 4,
        "distinct tool_use_ids and Started->Completed/Failed transitions must all emit"
    );

    {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(
            file,
            "{}",
            [
                r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_a","name":"Bash","input":{"command":"true"}}]}}"#,
                r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_a","content":"ok","is_error":false}]}}"#,
                r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_b","name":"Bash","input":{"command":"true"}}]}}"#,
                r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_b","content":"boom","is_error":true}]}}"#,
                r#"{"type":"assistant","sessionId":"claude-real","message":{"id":"msg_2","role":"assistant","content":[{"type":"tool_use","id":"toolu_c","name":"Read","input":{"file_path":"Cargo.toml"}}]}}"#,
                r#"{"type":"user","sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_c","content":"[workspace]"}]}}"#,
            ]
            .join("\n")
        )
        .unwrap();
    }

    let pass2 = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(
        pass2.tool_call_events, 2,
        "cross-pass duplicates for toolu_a/toolu_b must be suppressed while distinct toolu_c emits"
    );

    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 6);
    assert_tool_call_update(
        &events[0],
        json!({
            "id": "toolu_a",
            "tool": "Bash",
            "title": "Bash",
            "status": "in_progress",
            "input": { "command": "true" },
        }),
    );
    assert_tool_call_update(
        &events[1],
        json!({
            "id": "toolu_a",
            "status": "completed",
            "content": "ok",
        }),
    );
    assert_tool_call_update(
        &events[2],
        json!({
            "id": "toolu_b",
            "tool": "Bash",
            "title": "Bash",
            "status": "in_progress",
            "input": { "command": "true" },
        }),
    );
    assert_tool_call_update(
        &events[3],
        json!({
            "id": "toolu_b",
            "status": "failed",
            "content": "boom",
        }),
    );
    assert_tool_call_update(
        &events[4],
        json!({
            "id": "toolu_c",
            "tool": "Read",
            "title": "Read",
            "status": "in_progress",
            "input": { "file_path": "Cargo.toml" },
        }),
    );
    assert_tool_call_update(
        &events[5],
        json!({
            "id": "toolu_c",
            "status": "completed",
            "content": "[workspace]",
        }),
    );
}

#[tokio::test]
async fn forwarder_resets_tool_phase_dedupe_on_transcript_rebound() {
    let (store, session, paths, sink) = setup("dedup-tool-rebound").await;
    let old_transcript = paths.bridge_dir.join("old-dedup.jsonl");
    let new_transcript = paths.bridge_dir.join("new-dedup.jsonl");
    std::fs::write(
        &old_transcript,
        [
            r#"{"type":"assistant","sessionId":"claude-old","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_reused","name":"Read","input":{"file_path":"a.rs"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-old","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_reused","content":"a"}]}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.set_claude_session(&session, "claude-old", Some(old_transcript.clone()))
        .await
        .unwrap();
    repo.set_transcript_path_and_cursor(&session, old_transcript.clone(), 0)
        .await
        .unwrap();

    let first = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(first.tool_call_events, 2);

    // Rebind to a new Claude session and empty transcript file.
    std::fs::write(&new_transcript, "").unwrap();
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "claude-new",
                "transcript_path": new_transcript
            }
        })
        .to_string()
            + "\n",
    )
    .unwrap();
    let rebound_pass = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(rebound_pass.tool_call_events, 0);

    // Append the same tool_use_id on the rebound transcript; it must not be suppressed.
    std::fs::write(
        &new_transcript,
        [
            r#"{"type":"assistant","sessionId":"claude-new","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_reused","name":"Read","input":{"file_path":"b.rs"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-new","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_reused","content":"b"}]}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();
    let after_rebound = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(
        after_rebound.tool_call_events, 2,
        "transcript_rebound must reset tool-phase dedupe state"
    );
}

#[tokio::test]
async fn forwarder_bounds_tool_phase_dedupe_cache() {
    let (store, session, paths, sink) = setup("dedup-tool-bounded").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    let mut lines = Vec::with_capacity(1025);
    for idx in 0..1025 {
        lines.push(format!(
            r#"{{"type":"assistant","sessionId":"claude-real","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"toolu_{idx}","name":"Read","input":{{"i":{idx}}}}}]}}}}"#
        ));
    }
    std::fs::write(&transcript, lines.join("\n") + "\n").unwrap();

    // Forward in bounded passes until all 1025 records are consumed.
    let mut total = 0usize;
    for _ in 0..10 {
        let stats = forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
        total += stats.tool_call_events;
        if stats.tool_call_events == 0 {
            break;
        }
    }
    assert_eq!(total, 1025);

    // Append a duplicate of the most recent id (still retained -> suppressed)
    // and a duplicate of the oldest id (evicted past the 1024 cap -> emitted).
    {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(
            file,
            r#"{{"type":"assistant","sessionId":"claude-real","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"toolu_1024","name":"Read","input":{{"i":1024}}}}]}}}}"#
        )
        .unwrap();
        writeln!(
            file,
            r#"{{"type":"assistant","sessionId":"claude-real","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"toolu_0","name":"Read","input":{{"i":0}}}}]}}}}"#
        )
        .unwrap();
    }

    let check = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(
        check.tool_call_events, 1,
        "most recent tool_use_id must remain deduped while oldest entry beyond cap is evicted"
    );
    let events = sink.events.lock().unwrap();
    assert_tool_call_update(
        events.last().unwrap(),
        json!({
            "id": "toolu_0",
            "tool": "Read",
            "title": "Read",
            "status": "in_progress",
            "input": { "i": 0 },
        }),
    );
}

fn user_input_events(events: &[WsEvent]) -> Vec<serde_json::Value> {
    events
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => Some(data.clone()),
            _ => None,
        })
        .collect()
}

/// T-1174: replaying Triage's exact L24197-L24223 rewind/resubmit AND all 6 other known Triage
/// sibling-user rewind cases must emit ONLY the active branch's user bubble (1 per pair), while
/// preserving distinct consecutive turns with different `parentUuid` (even with identical text)
/// and leaving the Claude JSONL file completely untouched.
#[tokio::test]
async fn replay_captured_rewind_cases_emit_one_active_user_bubble() {
    let cases: &[(&str, &str, &str, &str, &str, &str, &str)] = &[
        // (parent_uuid, uuid_a, pid_a, text_a, uuid_b, pid_b, text_b)
        (
            "1e0ef0e9-32df-4b57-8109-ce80c2a0229f",
            "2aec7abd-b676-4125-8bf8-9cb93fc14e69",
            "6ca24d9c-1070-4aa8-bb9f-7fa8d9f5fa78",
            "was my lens supposed to open? cause it didnt",
            "68e8b915-8b25-4825-8934-b06c59dd6c34",
            "27745644-b266-4d03-b311-2827733aa1f3",
            "was my lens supposed to open? cause it didnt",
        ),
        (
            "6d044191-2cf5-41e8-86da-47cf30c6687e",
            "fae62f56-3caa-46d3-bb6b-b08544fe1e1b",
            "40341784-41ad-4ad2-8b2b-ce2a9802def5",
            "is there a way to hot fix this?",
            "66a0be59-555b-44e8-ac4d-2654ad4ca633",
            "77edbe46-29c3-43a7-a6f1-3cd6a80ead2b",
            "is there a way to hot fix this? without rebuilding binaries?",
        ),
        (
            "5519974b-2312-4dea-99a3-ffafc85ed3b7",
            "543d9531-9341-4537-ae87-71b0ed590f35",
            "3352cf82-7b26-456d-a220-fe5c866f3b16",
            "just now I noticed a redraw of the chat, someone check i tout around 5 mins ago",
            "d2aaedc3-e609-466a-a12c-9f1b687a01d5",
            "efbb1c2b-7426-4fea-8918-579bee4bafaf",
            "to now",
        ),
        (
            "a0001d33-0b73-4966-9e56-c5f118b53151",
            "054f3c66-40ec-4843-b02c-c9d13c930db4",
            "569c424f-5872-43de-ad41-4ac130a45bc4",
            "can you check if the 692 is further compressible?",
            "7539bb4c-4b9b-4179-a1cb-1b5587da80e0",
            "90ecfaa8-596f-459e-82b7-5d8b882b5640",
            "pact should have its own way to compress it",
        ),
        (
            "751546ae-0eaf-4198-927b-ab34ddf8a6b3",
            "720890b8-fd11-4555-95d7-0eadfe874d12",
            "2cdccbe7-816e-453b-91a8-65f2a0ff6120",
            "i needed to reollback but right now gateway is fucked",
            "9cad02f3-a197-4784-b9bd-770a64603274",
            "de8b5884-88d9-4710-99c5-8d89adc7b5b7",
            "I rolled back, this session isnt connected to nexus, we need to fix it",
        ),
        (
            "557a781e-dd8e-45d9-8b87-696df7b4abd1",
            "95280e33-15a0-4c70-8ad7-540607f6331b",
            "de53c71f-4da6-40b5-a1ce-2b523ab36c0b",
            "no i want a cli tool",
            "91ea78f4-7a88-4d17-a244-c46d60ef05d0",
            "aa686b11-9d75-4b8e-be85-bb1a8a2bf851",
            "<nexus-batch>  <nexus id=\"m_11111111111111111111111111111111\">bus dm</nexus></nexus-batch>",
        ),
        (
            "eda1b5db-b290-4327-97e7-999e7d43bab2",
            "321cee31-31cc-4abc-8cf6-f0ea41bdd748",
            "9930b634-0139-4f7d-97e2-d20d415ed71a",
            "that is bullshit",
            "82dc656e-c3fb-44cd-a7a9-189226857af2",
            "de5e0625-059a-4043-ac81-f35a5f2bcf12",
            "that is bullshit, lens should autot rust anything under there",
        ),
    ];

    for (idx, &(parent_uuid, uuid_a, pid_a, text_a, uuid_b, pid_b, text_b)) in
        cases.iter().enumerate()
    {
        let (store, session, paths, sink) = setup(&format!("t1174-case-{idx}")).await;
        let transcript = paths.bridge_dir.join("transcript.jsonl");
        let transcript_body = [
            json!({
                "type": "user",
                "sessionId": "claude-real",
                "parentUuid": parent_uuid,
                "uuid": uuid_a,
                "promptId": pid_a,
                "isSidechain": false,
                "message": { "role": "user", "content": text_a },
            }),
            json!({
                "type": "last-prompt",
                "lastPrompt": text_a,
                "leafUuid": uuid_a,
                "sessionId": "claude-real",
            }),
            json!({
                "type": "user",
                "sessionId": "claude-real",
                "parentUuid": parent_uuid,
                "uuid": uuid_b,
                "promptId": pid_b,
                "isSidechain": false,
                "message": { "role": "user", "content": text_b },
            }),
            json!({
                "type": "last-prompt",
                "leafUuid": "00000000-0000-0000-0000-000000000000",
                "explicit": true,
                "sessionId": "claude-real",
            }),
            json!({
                "type": "assistant",
                "sessionId": "claude-real",
                "parentUuid": uuid_b,
                "uuid": format!("asst-{idx}"),
                "message": {
                    "id": format!("msg-{idx}"),
                    "role": "assistant",
                    "content": [{ "type": "text", "text": "active branch reply" }],
                },
            }),
        ]
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join("\n")
            + "\n";
        std::fs::write(&transcript, &transcript_body).unwrap();

        let hooks_body = [
            json!({
                "event": "UserPromptSubmit",
                "at": 1796795606152_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": pid_a,
                    "prompt": text_a,
                    "transcript_path": transcript,
                },
            }),
            json!({
                "event": "UserPromptSubmit",
                "at": 1796795613686_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": pid_b,
                    "prompt": text_b,
                    "transcript_path": transcript,
                },
            }),
            json!({
                "event": "Stop",
                "at": 1796795620000_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": pid_b,
                    "transcript_path": transcript,
                },
            }),
        ]
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join("\n")
            + "\n";
        std::fs::write(&paths.hook_log_path, &hooks_body).unwrap();

        let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
            .await
            .unwrap();
        let inputs = user_input_events(&sink.events.lock().unwrap());
        assert_eq!(
            stats.user_input_events, 1,
            "case {idx} must emit exactly 1 active-branch user_input (got {inputs:?})"
        );
        assert_eq!(inputs.len(), 1, "case {idx}: {inputs:?}");
        assert_eq!(
            inputs[0]["text"], text_b,
            "case {idx} must keep active sibling B"
        );
        assert_eq!(inputs[0]["promptId"], pid_b, "case {idx} promptId");
        assert_eq!(
            inputs[0]["parentUuid"], parent_uuid,
            "case {idx} parentUuid"
        );
        // Nothing is ever deleted or modified in the JSONL file.
        assert_eq!(
            std::fs::read_to_string(&transcript).unwrap(),
            transcript_body,
            "case {idx} must not modify transcript JSONL"
        );
    }
}

/// T-1174: live split-pass rewind/resubmit (Pass 1 emits orphaned sibling A, Pass 2 sees sibling B
/// with the same `parentUuid`):
/// - Identical text (L24197 -> L24210) suppresses duplicate emission completely.
/// - Edited text (L22254 -> L22267) stamps `parentUuid` + `supersedesClientMessageId` pointing at A
///   so downstream materializer & Gateway history replace A instead of showing two bubbles.
/// - Distinct turn with a different `parentUuid` (even with identical text!) still emits normally.
#[tokio::test]
async fn live_split_pass_identical_rewind_suppresses_and_edited_rewind_stamps_supersedes() {
    let (store, session, paths, sink) = setup("t1174-live-split").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");

    // Pass 1: L24197 arrives live before Claude rewinds it 7.5s later.
    std::fs::write(
        &transcript,
        format!(
            "{}\n",
            json!({
                "type": "user",
                "sessionId": "claude-real",
                "parentUuid": "1e0ef0e9-32df-4b57-8109-ce80c2a0229f",
                "uuid": "2aec7abd-b676-4125-8bf8-9cb93fc14e69",
                "promptId": "6ca24d9c-1070-4aa8-bb9f-7fa8d9f5fa78",
                "isSidechain": false,
                "message": { "role": "user", "content": "was my lens supposed to open? cause it didnt" },
            })
        ),
    )
    .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({
                "event": "UserPromptSubmit",
                "at": 1796795606152_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": "6ca24d9c-1070-4aa8-bb9f-7fa8d9f5fa78",
                    "prompt": "was my lens supposed to open? cause it didnt",
                    "transcript_path": transcript,
                },
            })
        ),
    )
    .unwrap();
    let pass1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass1.user_input_events, 1);

    // Pass 2 (7.5s later): L24210 arrives with identical text & same parentUuid -> MUST suppress.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "type": "user",
                "sessionId": "claude-real",
                "parentUuid": "1e0ef0e9-32df-4b57-8109-ce80c2a0229f",
                "uuid": "68e8b915-8b25-4825-8934-b06c59dd6c34",
                "promptId": "27745644-b266-4d03-b311-2827733aa1f3",
                "isSidechain": false,
                "message": { "role": "user", "content": "was my lens supposed to open? cause it didnt" },
            })
        )
        .unwrap();
        let mut h = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            h,
            "{}",
            json!({
                "event": "UserPromptSubmit",
                "at": 1796795613686_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": "27745644-b266-4d03-b311-2827733aa1f3",
                    "prompt": "was my lens supposed to open? cause it didnt",
                    "transcript_path": transcript,
                },
            })
        )
        .unwrap();
    }
    let pass2 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        pass2.user_input_events, 0,
        "identical-text rewind on same parentUuid must not emit a duplicate user_input"
    );

    // Pass 3: Edited rewind case (L22254 emitted live, then L22267 replaces it in Pass 4).
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "type": "user",
                "sessionId": "claude-real",
                "parentUuid": "eda1b5db-b290-4327-97e7-999e7d43bab2",
                "uuid": "321cee31-31cc-4abc-8cf6-f0ea41bdd748",
                "promptId": "9930b634-0139-4f7d-97e2-d20d415ed71a",
                "isSidechain": false,
                "message": { "role": "user", "content": "that is bullshit" },
            })
        )
        .unwrap();
        let mut h = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            h,
            "{}",
            json!({
                "event": "UserPromptSubmit",
                "at": 1796792575636_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": "9930b634-0139-4f7d-97e2-d20d415ed71a",
                    "prompt": "that is bullshit",
                    "transcript_path": transcript,
                },
            })
        )
        .unwrap();
    }
    let pass3 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass3.user_input_events, 1);
    let pass3_cid = user_input_events(&sink.events.lock().unwrap())
        .last()
        .unwrap()["clientMessageId"]
        .as_str()
        .unwrap()
        .to_string();

    // Pass 4: Edited sibling on the same parentUuid stamps supersedesClientMessageId = pass3_cid.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "type": "user",
                "sessionId": "claude-real",
                "parentUuid": "eda1b5db-b290-4327-97e7-999e7d43bab2",
                "uuid": "82dc656e-c3fb-44cd-a7a9-189226857af2",
                "promptId": "de5e0625-059a-4043-ac81-f35a5f2bcf12",
                "isSidechain": false,
                "message": { "role": "user", "content": "that is bullshit, lens should autot rust anything under there" },
            })
        )
        .unwrap();
        let mut h = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            h,
            "{}",
            json!({
                "event": "UserPromptSubmit",
                "at": 1796792587408_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": "de5e0625-059a-4043-ac81-f35a5f2bcf12",
                    "prompt": "that is bullshit, lens should autot rust anything under there",
                    "transcript_path": transcript,
                },
            })
        )
        .unwrap();
    }
    let pass4 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass4.user_input_events, 1);
    let inputs = user_input_events(&sink.events.lock().unwrap());
    let replacement = inputs.last().unwrap();
    assert_eq!(
        replacement["text"],
        "that is bullshit, lens should autot rust anything under there"
    );
    assert_eq!(
        replacement["parentUuid"],
        "eda1b5db-b290-4327-97e7-999e7d43bab2"
    );
    assert_eq!(replacement["supersedesClientMessageId"], pass3_cid);

    // Pass 5: A genuinely new turn with a DIFFERENT parentUuid (even with identical text!) emits.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "type": "user",
                "sessionId": "claude-real",
                "parentUuid": "different-parent-turn-2",
                "uuid": "turn-2-uuid",
                "promptId": "turn-2-pid",
                "isSidechain": false,
                "message": { "role": "user", "content": "was my lens supposed to open? cause it didnt" },
            })
        )
        .unwrap();
        let mut h = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            h,
            "{}",
            json!({
                "event": "UserPromptSubmit",
                "at": 1796795700000_u64,
                "payload": {
                    "session_id": "claude-real",
                    "prompt_id": "turn-2-pid",
                    "prompt": "was my lens supposed to open? cause it didnt",
                    "transcript_path": transcript,
                },
            })
        )
        .unwrap();
    }
    let pass5 = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(
        pass5.user_input_events, 1,
        "a genuine new turn with a distinct parentUuid must always emit even with identical text"
    );
}

#[tokio::test]
async fn fresh_session_start_captures_first_assistant_reply_written_before_discovery_exactly_once()
{
    let (store, session, paths, sink) = setup("fresh-first-turn-before-discovery").await;
    let real_transcript = paths.bridge_dir.join("claude-fresh-session.jsonl");
    std::fs::write(
        &real_transcript,
        [
            r#"{"type":"user","sessionId":"claude-fresh-1","uuid":"u-1","message":{"role":"user","content":"hello from turn 1"}}"#,
            r#"{"type":"assistant","sessionId":"claude-fresh-1","uuid":"a-1","message":{"id":"msg_1","role":"assistant","content":[{"type":"text","text":"first turn reply before discovery"}],"stop_reason":"end_turn"}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();
    let initial_len = std::fs::metadata(&real_transcript).unwrap().len() as i64;
    std::fs::write(
        &paths.hook_log_path,
        [
            json!({
                "event": "SessionStart",
                "payload": {
                    "hook_event_name": "SessionStart",
                    "session_id": "claude-fresh-1",
                    "source": "startup",
                    "transcript_path": real_transcript,
                },
            })
            .to_string(),
            json!({
                "event": "UserPromptSubmit",
                "payload": {
                    "hook_event_name": "UserPromptSubmit",
                    "session_id": "claude-fresh-1",
                    "prompt": "hello from turn 1",
                    "transcript_path": real_transcript,
                },
            })
            .to_string(),
            json!({
                "event": "Stop",
                "payload": {
                    "hook_event_name": "Stop",
                    "session_id": "claude-fresh-1",
                    "transcript_path": real_transcript,
                },
            })
            .to_string(),
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();

    // Poll 1: discovers real_transcript for the first time on a fresh SessionStart.
    // Must start at byte 0 and emit the first assistant reply without dropping it.
    let pass1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass1.session_start_events, 1);
    assert_eq!(pass1.user_input_events, 1);
    assert_eq!(
        pass1.text_events, 1,
        "fresh SessionStart must capture Turn 1 assistant reply written before first discovery"
    );
    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(state.claude_session_id.as_deref(), Some("claude-fresh-1"));
    assert_eq!(
        state.transcript_path.as_deref(),
        Some(real_transcript.as_path())
    );
    assert_eq!(state.transcript_cursor, initial_len);

    // Poll 2: steady-state repoll must emit nothing (recorded exactly once).
    let pass2 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass2.text_events, 0);
    assert_eq!(pass2.user_input_events, 0);

    let text_updates: Vec<_> = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| {
            matches!(
                e,
                WsEvent::AgentUpdate { kind, data, .. }
                    if *kind == AgentUpdateKind::Text
                        && data["text"] == "first turn reply before discovery"
            )
        })
        .cloned()
        .collect();
    assert_eq!(
        text_updates.len(),
        1,
        "Turn 1 assistant reply must be emitted exactly once"
    );
}

#[tokio::test]
async fn resume_session_start_still_seeds_eof_and_replays_no_history() {
    let (store, session, paths, sink) = setup("resume-session-start-eof").await;
    let existing_transcript = paths.bridge_dir.join("claude-resumed-session.jsonl");
    std::fs::write(
        &existing_transcript,
        r#"{"type":"assistant","sessionId":"claude-resumed-1","uuid":"a-old","message":{"id":"msg_old","role":"assistant","content":[{"type":"text","text":"historical reply before resume"}],"stop_reason":"end_turn"}}"#
            .to_string()
            + "\n",
    )
    .unwrap();
    let old_len = std::fs::metadata(&existing_transcript).unwrap().len() as i64;
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "claude-resumed-1",
                "source": "resume",
                "transcript_path": existing_transcript,
            },
        })
        .to_string()
            + "\n",
    )
    .unwrap();

    let pass1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass1.session_start_events, 1);
    assert_eq!(
        pass1.text_events, 0,
        "resume SessionStart must seed EOF and replay zero historical assistant messages"
    );
    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(state.transcript_cursor, old_len);

    // A new post-resume reply is forwarded normally.
    std::fs::OpenOptions::new()
        .append(true)
        .open(&existing_transcript)
        .unwrap()
        .write_all(
            br#"{"type":"assistant","sessionId":"claude-resumed-1","uuid":"a-new","message":{"id":"msg_new","role":"assistant","content":[{"type":"text","text":"post-resume reply"}],"stop_reason":"end_turn"}}
"#,
        )
        .unwrap();
    let pass2 = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(pass2.text_events, 1);
    let events = sink.events.lock().unwrap();
    assert_agent_update(&events[0], AgentUpdateKind::Text, "post-resume reply");
}

#[tokio::test]
async fn clear_session_start_starts_at_zero_even_after_prior_session() {
    let (store, session, paths, sink) = setup("clear-session-start-zero").await;
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let old_transcript = paths.bridge_dir.join("old-before-clear.jsonl");
    let new_transcript = paths.bridge_dir.join("new-after-clear.jsonl");
    std::fs::write(&old_transcript, "").unwrap();
    std::fs::write(
        &new_transcript,
        r#"{"type":"assistant","sessionId":"claude-after-clear","uuid":"a-clear-1","message":{"id":"msg_c1","role":"assistant","content":[{"type":"text","text":"reply right after clear"}],"stop_reason":"end_turn"}}"#
            .to_string()
            + "\n",
    )
    .unwrap();
    repo.set_claude_session(
        &session,
        "claude-before-clear",
        Some(old_transcript.clone()),
    )
    .await
    .unwrap();
    repo.set_transcript_path_and_cursor(&session, old_transcript, 0)
        .await
        .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "claude-after-clear",
                "source": "clear",
                "transcript_path": new_transcript,
            },
        })
        .to_string()
            + "\n",
    )
    .unwrap();

    let pass1 = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(pass1.session_start_events, 1);
    assert_eq!(
        pass1.text_events, 1,
        "/clear SessionStart starts a brand-new transcript and must capture its first reply"
    );
    let events = sink.events.lock().unwrap();
    assert_agent_update(&events[0], AgentUpdateKind::Text, "reply right after clear");
}

#[tokio::test]
async fn stop_reason_tool_use_does_not_end_turn_or_drop_tool_result() {
    let (store, session, paths, sink) = setup("tool-use-stop-reason").await;
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        [
            r#"{"type":"assistant","isSidechain":false,"sessionId":"claude-real","message":{"id":"msg_tool","role":"assistant","content":[{"type":"text","text":"reading file "},{"type":"tool_use","id":"toolu_read_1","name":"Read","input":{"file_path":"notes.txt"}}],"stop_reason":"tool_use"}}"#,
            r#"{"type":"user","isSidechain":false,"sessionId":"claude-real","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_read_1","content":"file contents","is_error":false}]}}"#,
            r#"{"type":"assistant","isSidechain":false,"sessionId":"claude-real","message":{"id":"msg_final","role":"assistant","content":[{"type":"text","text":"all done"}],"stop_reason":"end_turn"}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();

    assert_eq!(stats.text_events, 2);
    assert_eq!(stats.tool_call_events, 2);
    assert_eq!(
        stats.turn_end_events, 1,
        "only end_turn may emit TurnEnd; stop_reason tool_use must not end the turn"
    );
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 5);
    assert_agent_update(&events[0], AgentUpdateKind::Text, "reading file ");
    assert_tool_call_update(
        &events[1],
        json!({
            "id": "toolu_read_1",
            "tool": "Read",
            "title": "Read",
            "status": "in_progress",
            "input": { "file_path": "notes.txt" },
        }),
    );
    assert_tool_call_update(
        &events[2],
        json!({
            "id": "toolu_read_1",
            "status": "completed",
            "content": "file contents",
        }),
    );
    assert_agent_update(&events[3], AgentUpdateKind::Text, "all done");
    assert!(matches!(
        &events[4],
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    ));
}
