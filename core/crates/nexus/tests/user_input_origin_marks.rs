//! End-to-end tests verifying Claude row origin marks (`turnOrigin`, `isMeta`, `wakeupSource`)
//! flow from Claude hook/transcript records through the forwarder, durable materializer, and
//! `session.history` without altering ordinary human prompt rows.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};

use nexus::daemon::agent_session_materializer::materialize_agent_update;
use nexus::daemon::app::AppState;
use nexus::daemon::session_views::handle_session_history;
use nexus_common::config::Config;
use nexus_contracts::events::{AgentUpdateKind, WsEvent};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{Caller, Locality, Tier};
use nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths;
use nexus_harness_claude::native::forwarder::forward_once;
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::repos::{AgentSessionMessages, StreamEvents};
use nexus_store::Store;

struct CaptureSink {
    events: Mutex<Vec<WsEvent>>,
}

impl CaptureSink {
    fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Vec<WsEvent> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }
}

#[async_trait]
impl EventSink for CaptureSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[tokio::test]
async fn claude_forwarder_propagates_turn_origin_is_meta_and_wakeup_source_from_hook_and_transcript(
) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_origin_marks".to_string());
    let paths = ClaudeNativeBridgePaths::from_bridge_dir(dir.path().to_path_buf());
    let transcript_path = paths.bridge_dir.join("transcript.jsonl");
    if let Some(parent) = paths.hook_log_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: Some(transcript_path.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    // 1. Scheduled reminder where Claude marks the transcript row with isMeta + wakeupSource + turnOrigin.
    // 2. Ordinary human prompt with none of those marks.
    let hook_lines = [
        json!({
            "at": 1_798_280_000_000_u64,
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "native-origin-1",
                "transcript_path": transcript_path.to_string_lossy(),
                "prompt_id": "prompt-sched-1",
                "prompt": "Check the build queue and report back"
            }
        }),
        json!({
            "at": 1_798_280_010_000_u64,
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "native-origin-1",
                "transcript_path": transcript_path.to_string_lossy(),
                "prompt_id": "prompt-human-1",
                "prompt": "What is the status?"
            }
        }),
    ];
    std::fs::write(
        &paths.hook_log_path,
        format!("{}\n{}\n", hook_lines[0], hook_lines[1]),
    )
    .unwrap();

    let transcript_lines = [
        json!({
            "type": "user",
            "isSidechain": false,
            "isMeta": true,
            "turnOrigin": "by_itself",
            "wakeupSource": "scheduled",
            "sessionId": "native-origin-1",
            "uuid": "u-sched-1",
            "parentUuid": "root-0",
            "promptId": "prompt-sched-1",
            "timestamp": "2026-12-26T10:00:00.000Z",
            "message": {
                "role": "user",
                "content": "Check the build queue and report back"
            }
        }),
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native-origin-1",
            "uuid": "u-human-1",
            "parentUuid": "u-sched-1",
            "promptId": "prompt-human-1",
            "timestamp": "2026-12-26T10:00:10.000Z",
            "message": {
                "role": "user",
                "content": "What is the status?"
            }
        }),
    ];
    std::fs::write(
        &transcript_path,
        format!("{}\n{}\n", transcript_lines[0], transcript_lines[1]),
    )
    .unwrap();
    std::fs::write(&paths.message_delta_log_path, "").unwrap();

    let sink = Arc::new(CaptureSink::new());
    let stats = forward_once(
        Arc::clone(&store),
        session.clone(),
        paths,
        Arc::clone(&sink) as Arc<dyn EventSink>,
    )
    .await
    .unwrap();
    assert_eq!(stats.user_input_events, 2);

    let user_inputs: Vec<Value> = sink
        .take()
        .into_iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(user_inputs.len(), 2);

    let sched = user_inputs
        .iter()
        .find(|d| {
            d.get("text").and_then(Value::as_str) == Some("Check the build queue and report back")
        })
        .expect("scheduled reminder UserInput must be emitted");
    assert_eq!(
        sched.get("turnOrigin").and_then(Value::as_str),
        Some("by_itself"),
        "scheduled reminder must preserve turnOrigin: {sched}"
    );
    assert_eq!(
        sched.get("isMeta").and_then(Value::as_bool),
        Some(true),
        "scheduled reminder must preserve isMeta: {sched}"
    );
    assert_eq!(
        sched.get("wakeupSource").and_then(Value::as_str),
        Some("scheduled"),
        "scheduled reminder must preserve wakeupSource: {sched}"
    );

    let human = user_inputs
        .iter()
        .find(|d| d.get("text").and_then(Value::as_str) == Some("What is the status?"))
        .expect("human prompt UserInput must be emitted");
    assert!(
        human.get("turnOrigin").is_none(),
        "human prompt must not fabricate turnOrigin: {human}"
    );
    assert!(
        human.get("isMeta").is_none(),
        "human prompt must not fabricate isMeta: {human}"
    );
    assert!(
        human.get("wakeupSource").is_none(),
        "human prompt must not fabricate wakeupSource: {human}"
    );
}

#[tokio::test]
async fn typed_repeat_of_wakeup_with_different_prompt_id_never_inherits_origin_marks() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_origin_no_inherit".to_string());
    let paths = ClaudeNativeBridgePaths::from_bridge_dir(dir.path().to_path_buf());
    let transcript_path = paths.bridge_dir.join("transcript.jsonl");
    if let Some(parent) = paths.hook_log_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: Some(transcript_path.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    let shared_text = "Check the build queue";
    let hook_lines = [
        // 1. Scheduled wakeup with prompt_id = "prompt-sched-repeat".
        json!({
            "at": 1_798_281_000_000_u64,
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "native-no-inherit",
                "transcript_path": transcript_path.to_string_lossy(),
                "prompt_id": "prompt-sched-repeat",
                "prompt": shared_text
            }
        }),
        // 2. Human types the exact same text with a different prompt_id (transcript row has empty marks).
        json!({
            "at": 1_798_281_010_000_u64,
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "native-no-inherit",
                "transcript_path": transcript_path.to_string_lossy(),
                "prompt_id": "prompt-human-repeat",
                "prompt": shared_text
            }
        }),
    ];
    std::fs::write(
        &paths.hook_log_path,
        format!("{}\n{}\n", hook_lines[0], hook_lines[1]),
    )
    .unwrap();

    let transcript_lines = [
        json!({
            "type": "user",
            "isSidechain": false,
            "isMeta": true,
            "turnOrigin": "by_itself",
            "wakeupSource": "scheduled",
            "sessionId": "native-no-inherit",
            "uuid": "u-sched-rep",
            "parentUuid": "root-0",
            "promptId": "prompt-sched-repeat",
            "timestamp": "2026-12-26T10:10:00.000Z",
            "message": { "role": "user", "content": shared_text }
        }),
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native-no-inherit",
            "uuid": "u-human-rep",
            "parentUuid": "u-sched-rep",
            "promptId": "prompt-human-repeat",
            "timestamp": "2026-12-26T10:10:10.000Z",
            "message": { "role": "user", "content": shared_text }
        }),
    ];
    std::fs::write(
        &transcript_path,
        format!("{}\n{}\n", transcript_lines[0], transcript_lines[1]),
    )
    .unwrap();
    std::fs::write(&paths.message_delta_log_path, "").unwrap();

    let sink = Arc::new(CaptureSink::new());
    let stats = forward_once(
        Arc::clone(&store),
        session.clone(),
        paths,
        Arc::clone(&sink) as Arc<dyn EventSink>,
    )
    .await
    .unwrap();
    assert_eq!(stats.user_input_events, 2);

    let user_inputs: Vec<Value> = sink
        .take()
        .into_iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(user_inputs.len(), 2);

    let find_by_pid = |pid: &str| {
        user_inputs
            .iter()
            .find(|d| {
                d.get("clientMessageId")
                    .and_then(Value::as_str)
                    .is_some_and(|cid| cid.contains(pid))
            })
            .unwrap_or_else(|| panic!("missing UserInput for {pid}: {user_inputs:?}"))
    };

    let sched = find_by_pid("prompt-sched-repeat");
    assert_eq!(sched.get("isMeta").and_then(Value::as_bool), Some(true));
    assert_eq!(
        sched.get("turnOrigin").and_then(Value::as_str),
        Some("by_itself")
    );
    assert_eq!(
        sched.get("wakeupSource").and_then(Value::as_str),
        Some("scheduled")
    );

    let human = find_by_pid("prompt-human-repeat");
    assert!(
        human.get("isMeta").is_none(),
        "typed repeat must NEVER inherit isMeta by text: {human}"
    );
    assert!(
        human.get("turnOrigin").is_none(),
        "typed repeat must NEVER inherit turnOrigin by text: {human}"
    );
    assert!(
        human.get("wakeupSource").is_none(),
        "typed repeat must NEVER inherit wakeupSource by text: {human}"
    );

    // Also verify a prompt_id whose transcript row has not landed yet never falls back by text
    // to an earlier marked prompt with a different prompt_id.
    let dir2 = tempfile::tempdir().unwrap();
    let session2 = SessionId("s_origin_no_fallback".to_string());
    let paths2 = ClaudeNativeBridgePaths::from_bridge_dir(dir2.path().to_path_buf());
    let transcript_path2 = paths2.bridge_dir.join("transcript.jsonl");
    if let Some(parent) = paths2.hook_log_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session2.clone(),
            bridge_dir: paths2.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: dir2.path().to_path_buf(),
            transcript_path: Some(transcript_path2.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    std::fs::write(
        &transcript_path2,
        format!(
            "{}\n",
            json!({
                "type": "user",
                "isSidechain": false,
                "isMeta": true,
                "turnOrigin": "by_itself",
                "wakeupSource": "scheduled",
                "sessionId": "native-no-fallback",
                "uuid": "u-sched-nf",
                "promptId": "prompt-sched-nf",
                "timestamp": "2026-12-26T10:15:00.000Z",
                "message": { "role": "user", "content": shared_text }
            })
        ),
    )
    .unwrap();
    std::fs::write(
        &paths2.hook_log_path,
        format!(
            "{}\n",
            json!({
                "at": 1_798_281_500_000_u64,
                "event": "UserPromptSubmit",
                "payload": {
                    "hook_event_name": "UserPromptSubmit",
                    "session_id": "native-no-fallback",
                    "transcript_path": transcript_path2.to_string_lossy(),
                    "prompt_id": "prompt-human-nf-unseen",
                    "prompt": shared_text
                }
            })
        ),
    )
    .unwrap();
    std::fs::write(&paths2.message_delta_log_path, "").unwrap();
    let sink2 = Arc::new(CaptureSink::new());
    let stats2 = forward_once(
        Arc::clone(&store),
        session2,
        paths2,
        Arc::clone(&sink2) as Arc<dyn EventSink>,
    )
    .await
    .unwrap();
    assert_eq!(stats2.user_input_events, 1);
    let human2 = sink2
        .take()
        .into_iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => Some(data),
            _ => None,
        })
        .expect("unseen prompt_id must emit UserInput");
    assert!(
        human2.get("isMeta").is_none(),
        "unseen prompt_id must NEVER inherit isMeta from another prompt_id by text: {human2}"
    );
    assert!(
        human2.get("turnOrigin").is_none(),
        "unseen prompt_id must NEVER inherit turnOrigin from another prompt_id by text: {human2}"
    );
    assert!(
        human2.get("wakeupSource").is_none(),
        "unseen prompt_id must NEVER inherit wakeupSource from another prompt_id by text: {human2}"
    );
}

#[tokio::test]
async fn materializer_and_session_history_preserve_row_origin_marks() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let sid = SessionId("s_origin_history".to_string());
    let streams = StreamEvents::new(&store);
    let user_payload = json!({
        "text": "Check the build queue and report back",
        "clientMessageId": "claude_user:prompt-sched-1:42",
        "turnOrigin": "by_itself",
        "isMeta": true,
        "wakeupSource": "scheduled",
        "createdAt": 1_798_280_000_000_i64
    });
    streams
        .append(&sid, "user_input", &user_payload.to_string())
        .await
        .unwrap();
    streams
        .append(
            &sid,
            "text",
            &json!({ "text": "Queue is empty.", "createdAt": 1_798_280_001_000_i64 }).to_string(),
        )
        .await
        .unwrap();
    let end_id = streams
        .append(
            &sid,
            "turn_end",
            &json!({ "outcome": "completed" }).to_string(),
        )
        .await
        .unwrap();

    materialize_agent_update(
        &store,
        &sid,
        end_id,
        AgentUpdateKind::TurnEnd,
        &json!({ "outcome": "completed" }),
    )
    .await
    .unwrap();

    let rows = AgentSessionMessages::new(&store)
        .messages_for_session(&sid, 10)
        .await
        .unwrap();
    let user_row = rows
        .iter()
        .find(|r| r.role == "user")
        .expect("materialized user row");
    let parsed: Value = serde_json::from_str(&user_row.content_json).unwrap();
    let block = &parsed["blocks"][0];
    assert_eq!(block["turnOrigin"], json!("by_itself"));
    assert_eq!(block["isMeta"], json!(true));
    assert_eq!(block["wakeupSource"], json!("scheduled"));

    let caller = Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let history = handle_session_history(
        &state,
        &caller,
        Some(&json!({ "sessionId": sid.0, "limitTurns": 10 })),
    )
    .await
    .expect("session.history");
    let user_msg = history["turns"][0]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "user")
        .expect("history user message");
    let hist_block = &user_msg["blocks"][0];
    assert_eq!(hist_block["turnOrigin"], json!("by_itself"));
    assert_eq!(hist_block["isMeta"], json!(true));
    assert_eq!(hist_block["wakeupSource"], json!("scheduled"));
}
