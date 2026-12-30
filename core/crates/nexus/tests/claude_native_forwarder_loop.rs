use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::claude_native_forwarder::{
    spawn_claude_native_forwarder, spawn_claude_native_forwarder_with_tool_events,
    ClaudeTurnCompletion,
};
use nexus::daemon::{AppState, WsSink};
use nexus_common::Config;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{
    AgentTurnExecutionPort, AgentUpdateKind, Kind, Message, NexusBatch, PortResult, ProjectId,
    Provenance, RemoveRequest, RemoveResponse, Scope, SessionId, SpawnRequest, SpawnResponse,
    WsEvent,
};
use nexus_dispatch::Bell;
use nexus_harness_claude::native::bridge::{write_launch_settings, ClaudeNativeBridgePaths};
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_pty::TurnAcceptanceObserver;
use nexus_store::repos::{
    AgentRuntimes, Agents, Inbox, Messages, NewAgent, NewAgentRuntime, NewSession, Sessions,
    StreamEvents, TranscriptArchive,
};
use nexus_store::Store;

#[derive(Clone, Default)]
struct CaptureSink {
    events: Arc<Mutex<Vec<WsEvent>>>,
}

#[async_trait]
impl nexus_contracts::ports::EventSink for CaptureSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

struct EmitAcceptedEvent {
    sink: CaptureSink,
    event: Mutex<Option<WsEvent>>,
}

#[async_trait]
impl TurnAcceptanceObserver for EmitAcceptedEvent {
    async fn accepted(&self) {
        let event = self.event.lock().unwrap().take();
        if let Some(event) = event {
            self.sink.emit(event).await;
        }
    }
}

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-claude-loop-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn unique_session(label: &str) -> SessionId {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    SessionId(format!("s_{label}_{nanos}"))
}

struct ParkDisplay {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

#[async_trait]
impl EventSink for ParkDisplay {
    async fn emit(&self, _: WsEvent) {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
    }
}

#[tokio::test]
async fn native_hook_activity_is_ingested_before_blocked_display() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("ingress");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    std::fs::write(&paths.hook_log_path, concat!(
        "{\"event\":\"SessionStart\",\"session_id\":\"native\"}\n",
        "{\"event\":\"UserPromptSubmit\",\"session_id\":\"native\",\"prompt_id\":\"A\",\"prompt\":\"manual\"}\n",
        "{\"event\":\"Stop\",\"session_id\":\"native\",\"prompt_id\":\"A\"}\n"
    )).unwrap();
    let completion = Arc::new(ClaudeTurnCompletion::default());
    let display = Arc::new(ParkDisplay {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let task = spawn_claude_native_forwarder_with_tool_events(
        store,
        session,
        paths,
        display.clone(),
        Bell::new(),
        10,
        None,
        Some(completion.clone()),
    );
    tokio::time::timeout(Duration::from_secs(2), display.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let facts = (completion.submission_snapshot(), completion.snapshot());
    task.abort();
    assert_eq!(
        facts,
        (1, 1),
        "display must not delay already-read native facts"
    );
}

#[tokio::test]
async fn late_stop_for_a_does_not_complete_the_newer_b_turn() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("late-stop");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    std::fs::write(&paths.hook_log_path, concat!(
        "{\"event\":\"SessionStart\",\"session_id\":\"native\"}\n",
        "{\"event\":\"UserPromptSubmit\",\"session_id\":\"native\",\"prompt_id\":\"A\",\"prompt\":\"A\"}\n",
        "{\"event\":\"UserPromptSubmit\",\"session_id\":\"native\",\"prompt_id\":\"B\",\"prompt\":\"B\"}\n",
        "{\"event\":\"Stop\",\"session_id\":\"native\",\"prompt_id\":\"A\"}\n"
    )).unwrap();
    let completion = Arc::new(ClaudeTurnCompletion::default());
    let sink = CaptureSink::default();
    let task = spawn_claude_native_forwarder_with_tool_events(
        store.clone(),
        session.clone(),
        paths,
        Arc::new(sink.clone()),
        Bell::new(),
        10,
        None,
        Some(completion.clone()),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while sink.events.lock().unwrap().len() < 3 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    // Cursor persistence acknowledges the complete pass, not merely a spawned task.
    while ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap()
        .hook_cursor
        == 0
    {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    task.abort();
    assert_eq!(
        completion.snapshot(),
        0,
        "late A Stop cannot release B's completion wait"
    );
}

#[tokio::test]
async fn claude_turn_completion_waits_for_a_later_terminal_boundary() {
    let completion = Arc::new(ClaudeTurnCompletion::default());
    let observed = completion.snapshot();
    let waiting = {
        let completion = completion.clone();
        tokio::spawn(async move {
            completion
                .wait_after(observed, Duration::from_secs(1))
                .await
        })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    completion.signal();
    waiting
        .await
        .unwrap()
        .expect("terminal boundary should wake waiter");
}

#[tokio::test]
async fn claude_turn_completion_waits_for_a_later_submission_boundary() {
    let completion = Arc::new(ClaudeTurnCompletion::default());
    let observed = completion.submission_snapshot();
    let waiting = {
        let completion = completion.clone();
        tokio::spawn(async move {
            completion
                .wait_for_submission_after(observed, Duration::from_secs(1))
                .await
        })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    completion.signal_submission();
    waiting
        .await
        .unwrap()
        .expect("submitted-input boundary should wake waiter");
}

#[tokio::test]
async fn claude_forwarder_signals_a_structured_user_prompt_submission() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("claude_submit_signal");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-real".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let observed = completion.submission_snapshot();
    let handle = spawn_claude_native_forwarder_with_tool_events(
        store,
        session,
        paths.clone(),
        Arc::new(WsSink::new(16, None)),
        Bell::new(),
        10,
        None,
        Some(completion.clone()),
    );

    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"claude-real","prompt":"queued during a tool loop"}}"#,
    )
    .unwrap();

    completion
        .wait_for_submission_after(observed, Duration::from_secs(1))
        .await
        .expect("Claude UserPromptSubmit should prove input acceptance");
    handle.abort();
}

#[tokio::test]
async fn claude_programmatic_prompt_emits_one_caller_bound_user_input() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("claude_caller_bound_input");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-real".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let sink = CaptureSink::default();
    let accepted = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "typed once",
            "clientMessageId": "cm_lens_once",
            "name": "human",
            "kind": "human",
        }),
    };
    let registration = completion.register_accepted_input(
        "typed once",
        Arc::new(EmitAcceptedEvent {
            sink: sink.clone(),
            event: Mutex::new(Some(accepted.clone())),
        }),
    );
    let handle = spawn_claude_native_forwarder_with_tool_events(
        store,
        session,
        paths.clone(),
        Arc::new(sink.clone()),
        Bell::new(),
        10,
        None,
        Some(completion),
    );

    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"claude-real","prompt_id":"p_once","prompt":"typed once"}}
"#,
    )
    .unwrap();
    let ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "sessionId": "claude-real",
                "timestamp": ts,
                "message": {"role": "user", "content": "typed once"}
            })
        ),
    )
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while sink.events.lock().unwrap().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    handle.abort();

    assert!(registration.was_accepted());
    assert_eq!(sink.events.lock().unwrap().as_slice(), &[accepted]);
}

#[tokio::test]
async fn claude_manual_prompt_does_not_consume_a_different_programmatic_receipt() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("claude_manual_input");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-real".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let sink = CaptureSink::default();
    let accepted = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "programmatic input",
            "clientMessageId": "cm_programmatic",
        }),
    };
    let registration = completion.register_accepted_input(
        "programmatic input",
        Arc::new(EmitAcceptedEvent {
            sink: sink.clone(),
            event: Mutex::new(Some(accepted.clone())),
        }),
    );
    let handle = spawn_claude_native_forwarder_with_tool_events(
        store,
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        Bell::new(),
        10,
        None,
        Some(completion),
    );

    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"claude-real","prompt_id":"p_manual","prompt":"manual input"}}
"#,
    )
    .unwrap();
    let ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "sessionId": "claude-real",
                "timestamp": ts,
                "message": {"role": "user", "content": "manual input"}
            })
        ),
    )
    .unwrap();
    let first_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while sink.events.lock().unwrap().is_empty() && tokio::time::Instant::now() < first_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!registration.was_accepted());
    assert!(matches!(
        sink.events.lock().unwrap().first(),
        Some(WsEvent::AgentUpdate { kind: AgentUpdateKind::UserInput, data, .. })
            if data.get("text").and_then(serde_json::Value::as_str) == Some("manual input")
                && data.get("promptId").and_then(serde_json::Value::as_str) == Some("p_manual")
                && data.get("clientMessageId").and_then(serde_json::Value::as_str)
                    .is_some_and(|id| id.starts_with("claude_user:p_manual:"))
    ));

    use std::io::Write;
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap(),
        r#"{{"event":"UserPromptSubmit","payload":{{"hook_event_name":"UserPromptSubmit","session_id":"claude-real","prompt_id":"p_programmatic","prompt":"programmatic input"}}}}"#,
    )
    .unwrap();
    let ts2 = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(paths.bridge_dir.join("transcript.jsonl"))
            .unwrap(),
        "{}",
        serde_json::json!({
            "type": "user",
            "sessionId": "claude-real",
            "timestamp": ts2,
            "message": {"role": "user", "content": "programmatic input"}
        }),
    )
    .unwrap();
    let second_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while sink.events.lock().unwrap().len() < 2 && tokio::time::Instant::now() < second_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    handle.abort();

    assert!(registration.was_accepted());
    assert_eq!(sink.events.lock().unwrap().get(1), Some(&accepted));
}

#[tokio::test]
async fn boot_adoption_forwards_active_claude_hook_records_to_stream_events() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_claude_loop".into());
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    std::fs::write(
        &paths.message_delta_log_path,
        r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"hello from hook"}}"#,
    )
    .unwrap();

    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.adopt_active_claude_forwarders().await;

    let rows = wait_for_stream_events(store.clone(), &session).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].kind, "text");
    assert!(
        rows[0].data.contains("hello from hook"),
        "unexpected stream event payload: {}",
        rows[0].data
    );
}

#[tokio::test]
async fn boot_adoption_archives_claude_lifecycle_transcript_without_delivery_input() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("claude_archive_loop");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    cleanup_archive(
        default_archive_path_for_test("agent_claude_loop", &session)
            .to_string_lossy()
            .as_ref(),
    );
    let transcript =
        r#"{"type":"assistant","message":{"content":[{"type":"text","text":"archived"}]}}"#;
    std::fs::write(paths.bridge_dir.join("transcript.jsonl"), transcript).unwrap();
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"SessionStart","payload":{"hook_event_name":"SessionStart","session_id":"claude-real"}}"#,
    )
    .unwrap();

    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.adopt_active_claude_forwarders().await;

    let row = wait_for_archive(store.clone(), &session).await;
    assert_eq!(row.bytes_archived, transcript.len() as i64);
    assert_eq!(row.last_event.as_deref(), Some("SessionStart"));
    let archived = std::fs::read_to_string(&row.archive_path).unwrap();
    assert_eq!(archived, transcript);
    cleanup_archive(&row.archive_path);
}

#[cfg(unix)]
#[tokio::test]
async fn blocked_lifecycle_archive_append_does_not_delay_delivery_rearm() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("claude_archive_block");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        r#"{"type":"assistant","text":"still wakes"}"#,
    )
    .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"SessionStart","payload":{"hook_event_name":"SessionStart","session_id":"claude-real"}}"#,
    )
    .unwrap();

    let archive_path = default_archive_path_for_test("agent_claude_loop", &session);
    if let Some(parent) = archive_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    cleanup_archive(archive_path.to_string_lossy().as_ref());
    if let Some(parent) = archive_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let status = std::process::Command::new("mkfifo")
        .arg(&archive_path)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed with {status}");

    let bell = Bell::new();
    let handle = spawn_claude_native_forwarder(
        store,
        session.clone(),
        paths,
        Arc::new(WsSink::new(16, None)),
        bell.clone(),
        10,
    );
    let woke = tokio::time::timeout(Duration::from_millis(500), bell.wait(&session)).await;
    let _unblock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&archive_path);
    handle.abort();
    cleanup_archive(archive_path.to_string_lossy().as_ref());

    assert!(
        woke.is_ok(),
        "Claude lifecycle archive append must not block delivery re-arm"
    );
}

#[tokio::test]
async fn boot_adoption_restarts_drain_loop_for_active_claude_pty_runtime() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_claude_drain".into());
    seed_active_claude_runtime(store.clone(), session.clone()).await;
    let message_id = nexus_contracts::MessageId("m_pending_harbor".into());
    Messages::new(&store)
        .insert(&Message {
            id: message_id.clone(),
            project: ProjectId("default".into()),
            from: "operator".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "wake up".into(),
            summary: None,
            provenance: Provenance {
                from: "operator".into(),
                kind: Kind::Human,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: nexus_common::now(),
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    Inbox::new(&store)
        .enqueue(&message_id, &session)
        .await
        .unwrap();
    let turn_exec = Arc::new(CaptureTurnExec::default());
    let state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), turn_exec.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    state.adopt_active_pty_runtimes().await;

    let batch = wait_for_injected_batch(turn_exec).await;
    assert_eq!(batch.counts.total, 1);
    assert_eq!(batch.message_ids, vec![message_id]);
}

async fn seed_active_claude_runtime(
    store: Arc<Store>,
    session: SessionId,
) -> ClaudeNativeBridgePaths {
    let agent_id = "agent_claude_loop".to_string();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.clone(),
            project: "default".to_string(),
            name: Some("claude-loop".to_string()),
            default_harness: Some("claude".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: agent_id.clone(),
            harness: "claude".to_string(),
            cwd: Some(temp_dir("cwd").to_string_lossy().into_owned()),
            transport: Some("pty".to_string()),
            presence: Some("online".to_string()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("claude-loop".to_string()),
            agent: Some("claude".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: Some(session.0.clone()),
            cwd: Some(temp_dir("session-cwd").to_string_lossy().into_owned()),
            project: "default".to_string(),
            transport: Some("pty".to_string()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&session, &agent_id)
        .await
        .unwrap();
    let heartbeat = nexus_common::now();
    store
        .conn
        .execute(
            "UPDATE sessions SET last_heartbeat = ?2 WHERE session_id = ?1",
            (session.0.clone(), heartbeat),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agent_runtimes SET last_heartbeat = ?2 WHERE runtime_id = ?1",
            (session.0.clone(), heartbeat),
        )
        .await
        .unwrap();

    let state_root = temp_dir("state");
    let paths = ClaudeNativeBridgePaths::new(&state_root, &session);
    write_launch_settings(&paths, "claude-loop", "default", "/usr/bin/nexus").unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session,
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: temp_dir("launch-cwd"),
            transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    paths
}

#[derive(Default)]
struct CaptureTurnExec {
    batches: Mutex<Vec<NexusBatch>>,
}

#[async_trait]
impl AgentTurnExecutionPort for CaptureTurnExec {
    async fn inject_turn(&self, _recipient: &SessionId, batch: &NexusBatch) -> PortResult<()> {
        self.batches.lock().unwrap().push(batch.clone());
        Ok(())
    }

    async fn launch(&self, req: SpawnRequest) -> PortResult<SpawnResponse> {
        Ok(SpawnResponse {
            session_id: req
                .name
                .map(SessionId)
                .unwrap_or_else(|| SessionId("s_capture".into())),
                agent_id: None,
                state: None,
        })
    }

    async fn remove(&self, req: RemoveRequest) -> PortResult<RemoveResponse> {
        Ok(RemoveResponse {
            name: Some(req.name),
            status: "removed".into(),
        })
    }

    fn is_harness_alive(&self, _recipient: &SessionId) -> Option<bool> {
        Some(true)
    }
}

async fn wait_for_injected_batch(turn_exec: Arc<CaptureTurnExec>) -> NexusBatch {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if let Some(batch) = turn_exec.batches.lock().unwrap().first().cloned() {
            return batch;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for active PTY adoption to drain pending inbox"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

async fn wait_for_stream_events(
    store: Arc<Store>,
    session: &SessionId,
) -> Vec<nexus_store::repos::StreamEventRow> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let rows = StreamEvents::new(&store).since(session, 0).await.unwrap();
        if !rows.is_empty() {
            return rows;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Claude native forwarder stream rows"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

async fn wait_for_archive(
    store: Arc<Store>,
    session: &SessionId,
) -> nexus_store::repos::TranscriptArchiveRow {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if let Some(row) = TranscriptArchive::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
        {
            if row.bytes_archived > 0 {
                return row;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Claude transcript archive row"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

fn cleanup_archive(path: &str) {
    let path = std::path::PathBuf::from(path);
    if path.file_name().and_then(|n| n.to_str()) != Some("transcript.jsonl") {
        return;
    }
    let Some(parent) = path.parent() else {
        return;
    };
    if !parent
        .components()
        .any(|c| c.as_os_str() == std::ffi::OsStr::new("archives"))
        || parent.file_name().and_then(|n| n.to_str()) == Some("archives")
    {
        return;
    }
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_dir(parent);
}

fn default_archive_path_for_test(agent_id: &str, session: &SessionId) -> std::path::PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
    std::path::PathBuf::from(home)
        .join(".nexus")
        .join("archives")
        .join(agent_id)
        .join(&session.0)
        .join("transcript.jsonl")
}

#[tokio::test]
async fn a_forked_claude_session_start_adopts_the_new_native_session() {
    use nexus_contracts::TurnState;
    use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
    use nexus_harness_claude::native::transcript::parse_hook_record;

    let completion = ClaudeTurnCompletion::new(None, None);
    let record =
        |offset: u64, raw: &str| parse_hook_record(&serde_json::from_str(raw).unwrap(), offset);
    completion.observe_hooks(
        &[
            record(1, r#"{"event":"SessionStart","session_id":"old"}"#),
            record(2, r#"{"event":"UserPromptSubmit","session_id":"old","prompt_id":"p1","prompt":"one"}"#),
            record(3, r#"{"event":"Stop","session_id":"old","prompt_id":"p1"}"#),
        ],
        Some(3),
        true,
    );
    assert_eq!(completion.observe_turn().state, TurnState::VerifiedIdle);

    completion.observe_hooks(
        &[
            record(4, r#"{"event":"SessionStart","session_id":"forked"}"#),
            record(5, r#"{"event":"UserPromptSubmit","session_id":"forked","prompt_id":"p2","prompt":"two"}"#),
        ],
        Some(5),
        true,
    );
    assert_eq!(
        completion.observe_turn().state,
        TurnState::NativeOpen,
        "a forked session start is followed by the tracker, not marked ambiguous"
    );

    completion.observe_hooks(
        &[record(
            6,
            r#"{"event":"Stop","session_id":"forked","prompt_id":"p2"}"#,
        )],
        Some(6),
        true,
    );
    assert_eq!(completion.observe_turn().state, TurnState::VerifiedIdle);
}

// ---- Text-only receipts for prompts whose image paths Claude extracted ----

use nexus::daemon::pty_transport::PtyTransport;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::{
    parse_hook_record, ClaudeHookRecord, TranscriptUserInput,
};
use nexus_pty::HarnessInput;

const IMAGE_PROMPT: &str = "describe this  \n\nAttachments:\n- shot.png: /tmp/lens/attachments/shot.png\n  thumbnail: /tmp/lens/attachments/shot-thumb.jpg";

fn transcript_input(text: impl Into<String>, end_offset: u64) -> TranscriptUserInput {
    TranscriptUserInput {
        session_id: None,
        text: text.into(),
        at_ms: None,
        end_offset,
    }
}

fn native_hook(kind: &str, prompt: &str, offset: u64) -> ClaudeHookRecord {
    parse_hook_record(
        &serde_json::json!({"event": kind, "session_id": "native", "prompt_id": "A", "prompt": prompt}),
        offset,
    )
}

#[derive(Default)]
struct RecordAcceptance {
    calls: Mutex<Vec<&'static str>>,
}

#[async_trait]
impl TurnAcceptanceObserver for RecordAcceptance {
    async fn accepted(&self) {
        self.calls.lock().unwrap().push("exact");
    }
}

impl RecordAcceptance {
    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn user_prompt_submit_hook_absorbs_echo_but_only_transcript_confirms_and_binds_stop() {
    for (text, observed) in [
        (IMAGE_PROMPT, format!("{IMAGE_PROMPT}\n")),
        ("typed once", "typed once".to_string()),
        ("hello\tworld", "hello    world".to_string()),
        ("line1\r\nline2", "line1\nline2".to_string()),
    ] {
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let observer = Arc::new(RecordAcceptance::default());
        let registration = completion.register_accepted_input(text, observer.clone());
        let submit = native_hook("UserPromptSubmit", &observed, 1);
        completion.observe_hooks(std::slice::from_ref(&submit), Some(1), true);
        assert!(completion.accept_native_user_input(&submit).await);
        assert!(!registration.was_accepted(), "hook alone must not confirm");
        assert!(observer.calls().is_empty());

        completion
            .accept_transcript_inputs(&[transcript_input(observed, 100)])
            .await;
        assert!(registration.was_accepted());
        assert_eq!(observer.calls(), ["exact"]);

        completion.observe_hooks(&[native_hook("Stop", "", 2)], Some(2), true);
        tokio::time::timeout(
            Duration::from_secs(1),
            registration.wait(Duration::from_secs(1)),
        )
        .await
        .expect("watchdog")
        .expect("transcript receipt + Stop settles turn");
        assert!(!completion.has_open_turn());
    }
}

#[tokio::test]
async fn rewritten_images_or_merged_lines_never_confirm_untagged_lens_prompt() {
    for (text, observed) in [
        (
            IMAGE_PROMPT,
            "[Image #1] [Image #2]describe this".to_string(),
        ),
        ("typed once", "[Image #1]typed once".to_string()),
        ("hello\nworld", "hello    world".to_string()),
        ("typed once", "typed once extra".to_string()),
    ] {
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let observer = Arc::new(RecordAcceptance::default());
        let registration = completion.register_accepted_input(text, observer.clone());
        let submit = native_hook("UserPromptSubmit", &observed, 1);
        completion.observe_hooks(std::slice::from_ref(&submit), Some(1), true);
        assert!(!completion.accept_native_user_input(&submit).await);
        completion
            .accept_transcript_inputs(&[transcript_input(observed, 100)])
            .await;
        assert!(!registration.was_accepted());
        assert!(observer.calls().is_empty());
    }
}

/// Operator input whose native receipt is fed through the real binding-owned completion.
struct NativeReceiptInput {
    completion: Arc<ClaudeTurnCompletion>,
    observed: String,
}

#[async_trait]
impl HarnessInput for NativeReceiptInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Err("operator prompts use the native queue".into())
    }

    fn accepts_prompt_while_busy(&self) -> bool {
        true
    }

    async fn submit_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        _interrupt: bool,
    ) -> Result<(), String> {
        let registration = self.completion.register_accepted_input(text, observer);
        let submit = native_hook("UserPromptSubmit", &self.observed, 1);
        self.completion
            .observe_hooks(std::slice::from_ref(&submit), Some(1), true);
        self.completion.accept_native_user_input(&submit).await;
        self.completion
            .accept_transcript_inputs(&[transcript_input(self.observed.clone(), 100)])
            .await;
        if registration.was_accepted() {
            Ok(())
        } else {
            Err("native input receipt timed out; submission outcome is unknown".into())
        }
    }
}

async fn prompt_with_native_receipt(observed: String) -> (PortResult<()>, WsEvent, Vec<WsEvent>) {
    let session = unique_session("receipt_kind");
    let transport = PtyTransport::default();
    transport.bind(
        session.clone(),
        Arc::new(NativeReceiptInput {
            completion: Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None)),
            observed,
        }),
    );
    let accepted = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": IMAGE_PROMPT,
            "clientMessageId": "cm_lens_image",
            "name": "human",
            "kind": "human",
        }),
    };
    let sink = CaptureSink::default();
    let result = transport
        .prompt_observed(
            &session,
            IMAGE_PROMPT.into(),
            Arc::new(sink.clone()),
            accepted.clone(),
        )
        .await;
    let events = sink.events.lock().unwrap().clone();
    (result, accepted, events)
}

#[tokio::test]
async fn exact_receipt_keeps_the_accepted_user_input_unchanged() {
    let (result, accepted, events) = prompt_with_native_receipt(format!("{IMAGE_PROMPT}\n")).await;
    result.expect("an exact transcript receipt settles the prompt");
    assert_eq!(events, [accepted]);
}

#[tokio::test]
async fn unrecognized_image_receipt_still_reports_an_unknown_outcome() {
    let (result, _, events) =
        prompt_with_native_receipt("[Image #1] [Image #2]other".to_string()).await;
    let error = result.expect_err("no exact transcript receipt, no delivery claim");
    assert!(error.message.contains("outcome is unknown"), "{error:?}");
    assert!(events.is_empty());
}

#[tokio::test]
async fn multiline_crlf_and_pasted_content_prompt_accepts_through_transcript() {
    let expected = "Please check this quote:\r\n> \"alpha\tbeta\"\r\n>\tline two\n\nThanks!";
    let lf_body = "Please check this quote:\n> \"alpha\tbeta\"\n>\tline two\n\nThanks!";
    let enveloped =
        format!("\n\n<pasted_content id=\"3fbc\">\n{lf_body}\n</pasted_content id=\"3fbc\">\n");

    for observed in [format!("{lf_body}\n"), enveloped] {
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let observer = Arc::new(RecordAcceptance::default());
        let registration = completion.register_accepted_input(expected, observer.clone());
        let submit = native_hook("UserPromptSubmit", &observed, 1);
        completion.observe_hooks(std::slice::from_ref(&submit), Some(1), true);
        assert!(completion.accept_native_user_input(&submit).await);
        assert!(!registration.was_accepted());

        completion
            .accept_transcript_inputs(&[transcript_input(observed.clone(), 100)])
            .await;
        assert!(registration.was_accepted());
        assert_eq!(observer.calls(), ["exact"]);

        completion.observe_hooks(&[native_hook("Stop", "", 2)], Some(2), true);
        tokio::time::timeout(
            Duration::from_secs(1),
            registration.wait(Duration::from_secs(1)),
        )
        .await
        .expect("watchdog")
        .expect("normalized receipt binds its own terminal Stop");
        assert!(!completion.has_open_turn());
    }
}

#[tokio::test]
async fn multiline_quoted_tabbed_distinct_prompt_does_not_accept() {
    let expected =
        "Please check this quote:\r\n> \"alpha\tbeta\"\r\n>\tline two\twith\ttabs\r\nThanks!";
    let distinct =
        "Please check this quote:\n> \"alpha\tgamma\"\n>\tline two\twith\ttabs\nThanks!\n";
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(RecordAcceptance::default());
    let registration = completion.register_accepted_input(expected, observer.clone());
    let submit = native_hook("UserPromptSubmit", distinct, 1);
    completion.observe_hooks(std::slice::from_ref(&submit), Some(1), true);

    assert!(!completion.accept_native_user_input(&submit).await);
    completion
        .accept_transcript_inputs(&[transcript_input(distinct, 100)])
        .await;
    assert!(!registration.was_accepted());
    assert!(observer.calls().is_empty());
}

#[tokio::test]
async fn reused_tool_use_id_after_transcript_rebind_and_replacement_replays_on_both_surfaces() {
    use nexus::daemon::claude_native_forwarder::GatewayClaudeToolObservationSink;
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus_contracts::DeveloperToolCallPhase;
    use nexus_harness_claude::native::forwarder::{
        forward_once_with_tool_observations, ClaudeToolObservationSink,
    };

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("tool-rebind-parity");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let old_transcript = paths.bridge_dir.join("old-parity.jsonl");
    let new_transcript = paths.bridge_dir.join("new-parity.jsonl");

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

    let chat_sink = CaptureSink::default();
    let publisher = GatewayStreamPublisher::new_with_tool_call_event_caps(32, 32, 32);
    let tool_sink: Arc<dyn ClaudeToolObservationSink> = Arc::new(
        GatewayClaudeToolObservationSink::new(publisher.clone(), "blake".to_string()),
    );

    // Pass 1: initial Pre + Post in old transcript.
    let pass1 = forward_once_with_tool_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(chat_sink.clone()),
        Some(tool_sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass1.tool_call_events, 2);

    // Same-transcript late duplicate Pre after Post must remain deduplicated on BOTH surfaces.
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&old_transcript)
            .unwrap();
        writeln!(
            f,
            r#"{{"type":"assistant","sessionId":"claude-old","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"toolu_reused","name":"Read","input":{{"file_path":"a.rs"}}}}]}}}}"#
        )
        .unwrap();
    }
    let dup_pass = forward_once_with_tool_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(chat_sink.clone()),
        Some(tool_sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(dup_pass.tool_call_events, 0);
    assert_eq!(
        publisher
            .subscribe_tool_calls(&session, 0)
            .replay
            .events
            .len(),
        2,
        "same-transcript late duplicate Pre after Post must remain suppressed in developer replay"
    );

    // Rebind runtime to a new native session + new transcript file, then reuse toolu_reused.
    std::fs::write(&new_transcript, "").unwrap();
    std::fs::write(
        &paths.hook_log_path,
        serde_json::json!({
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
    let _ = forward_once_with_tool_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(chat_sink.clone()),
        Some(tool_sink.clone()),
    )
    .await
    .unwrap();

    std::fs::write(
        &new_transcript,
        [
            r#"{"type":"assistant","sessionId":"claude-new","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_reused","name":"Bash","input":{"command":"false"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-new","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_reused","content":"err","is_error":true}]}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();
    let after_rebind = forward_once_with_tool_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(chat_sink.clone()),
        Some(tool_sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(after_rebind.tool_call_events, 2);

    let replay_after_rebind = publisher.subscribe_tool_calls(&session, 0).replay.events;
    assert_eq!(
        replay_after_rebind.len(),
        4,
        "rebound transcript reusing tool_use_id must replay BOTH Pre and Post in ToolCallEventService"
    );
    assert_eq!(
        replay_after_rebind[2].phase,
        Some(DeveloperToolCallPhase::Pre)
    );
    assert_eq!(replay_after_rebind[2].tool.as_deref(), Some("Bash"));
    assert_eq!(
        replay_after_rebind[3].phase,
        Some(DeveloperToolCallPhase::Post)
    );
    assert_eq!(replay_after_rebind[3].ok, Some(false));

    // File replacement (remove + recreate) on the same transcript path resyncs to the new EOF and
    // resets dedupe on both surfaces so fresh tool calls appended afterwards emit cleanly.
    std::fs::remove_file(&new_transcript).unwrap();
    std::fs::write(&new_transcript, "").unwrap();
    let reset_pass = forward_once_with_tool_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(chat_sink.clone()),
        Some(tool_sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(reset_pass.tool_call_events, 0);

    std::fs::write(
        &new_transcript,
        [
            r#"{"type":"assistant","sessionId":"claude-new","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_reused","name":"Edit","input":{"file_path":"c.rs"}}]}}"#,
            r#"{"type":"user","sessionId":"claude-new","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_reused","content":"ok"}]}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();
    let after_replace = forward_once_with_tool_observations(
        store,
        session.clone(),
        paths,
        Arc::new(chat_sink.clone()),
        Some(tool_sink),
    )
    .await
    .unwrap();
    assert_eq!(after_replace.tool_call_events, 2);

    let replay_after_replace = publisher.subscribe_tool_calls(&session, 0).replay.events;
    assert_eq!(
        replay_after_replace.len(),
        6,
        "replaced transcript file reusing tool_use_id must replay BOTH Pre and Post in ToolCallEventService"
    );
    assert_eq!(
        replay_after_replace[4].phase,
        Some(DeveloperToolCallPhase::Pre)
    );
    assert_eq!(replay_after_replace[4].tool.as_deref(), Some("Edit"));
    assert_eq!(
        replay_after_replace[5].phase,
        Some(DeveloperToolCallPhase::Post)
    );
    assert_eq!(replay_after_replace[5].ok, Some(true));
}

#[tokio::test]
async fn flattened_nonblank_lines_do_not_accept_pending_sender_or_invoke_observer() {
    let expected = "Row A\nRow B";
    let bare = "Row A Row B\n".to_string();
    let wrapped =
        "\n\n<pasted_content id=\"flat9\">\nRow A Row B\n</pasted_content id=\"flat9\">\n"
            .to_string();

    for observed in [bare, wrapped] {
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let observer = Arc::new(RecordAcceptance::default());
        let registration = completion.register_accepted_input(expected, observer.clone());
        let submit = native_hook("UserPromptSubmit", &observed, 1);
        completion.observe_hooks(std::slice::from_ref(&submit), Some(1), true);

        assert!(
            !completion.accept_native_user_input(&submit).await,
            "flattened nonblank lines must not absorb: {observed:?}"
        );
        completion
            .accept_transcript_inputs(&[transcript_input(observed, 100)])
            .await;
        assert!(!registration.was_accepted());
        assert!(observer.calls().is_empty());
    }
}

#[tokio::test]
async fn hook_pre_tool_use_with_delayed_transcript_start_dedupes_without_and_with_file_replacement()
{
    use nexus::daemon::claude_native_forwarder::GatewayClaudeToolObservationSink;
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus_contracts::DeveloperToolCallPhase;
    use nexus_harness_claude::native::forwarder::{
        forward_once_with_tool_observations, ClaudeToolObservationSink,
    };
    use nexus_transcript::{ToolCallObservation, ToolCallPhase};

    for replace_transcript in [false, true] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let label = if replace_transcript {
            "hook-overlap-replace"
        } else {
            "hook-overlap-stable"
        };
        let session = unique_session(label);
        let unrelated_session = unique_session(&format!("{label}-other"));
        let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
        let transcript = paths.bridge_dir.join(format!("{label}.jsonl"));

        std::fs::write(
            &transcript,
            r#"{"type":"assistant","sessionId":"claude-s1","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_old","name":"Read","input":{"file_path":"a.rs"}}]}}"#
                .to_string()
                + "\n",
        )
        .unwrap();
        let repo = ClaudeRuntimeStateRepo::new(&store);
        repo.set_claude_session(&session, "claude-s1", Some(transcript.clone()))
            .await
            .unwrap();
        repo.set_transcript_path_and_cursor(&session, transcript.clone(), 0)
            .await
            .unwrap();

        let chat_sink = CaptureSink::default();
        let publisher = GatewayStreamPublisher::new_with_tool_call_event_caps(32, 32, 32);
        let tool_sink: Arc<dyn ClaudeToolObservationSink> = Arc::new(
            GatewayClaudeToolObservationSink::new(publisher.clone(), "blake".to_string()),
        );

        // Seed an unrelated session topic to confirm per-session reset does not disturb it.
        publisher.publish_tool_call_observation(
            &unrelated_session,
            "other-agent",
            ToolCallObservation {
                tool_call_id: Some("other-1".to_string()),
                tool: "Grep".to_string(),
                phase: ToolCallPhase::Pre,
                ok: true,
            },
        );

        // Pass 1: initial Read/Pre from transcript.
        let pass1 = forward_once_with_tool_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(chat_sink.clone()),
            Some(tool_sink.clone()),
        )
        .await
        .unwrap();
        assert_eq!(pass1.tool_call_events, 1);

        // Pass 2: optionally replace transcript with empty file on the SAME pass as PreToolUse(new, Edit).
        if replace_transcript {
            std::fs::remove_file(&transcript).unwrap();
            std::fs::write(&transcript, "").unwrap();
        }
        std::fs::write(
            &paths.hook_log_path,
            serde_json::json!({
                "event": "PreToolUse",
                "payload": {
                    "hook_event_name": "PreToolUse",
                    "session_id": "claude-s1",
                    "tool_use_id": "toolu_new",
                    "tool_name": "Edit",
                    "tool_input": { "file_path": "b.rs" }
                }
            })
            .to_string()
                + "\n",
        )
        .unwrap();
        let pass2 = forward_once_with_tool_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(chat_sink.clone()),
            Some(tool_sink.clone()),
        )
        .await
        .unwrap();
        assert_eq!(pass2.tool_call_events, 0);

        // Pass 3: delayed transcript start for the same toolu_new/Edit arrives.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&transcript)
                .unwrap();
            writeln!(
                f,
                r#"{{"type":"assistant","sessionId":"claude-s1","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"toolu_new","name":"Edit","input":{{"file_path":"b.rs"}}}}]}}}}"#
            )
            .unwrap();
        }
        let pass3 = forward_once_with_tool_observations(
            store,
            session.clone(),
            paths,
            Arc::new(chat_sink.clone()),
            Some(tool_sink),
        )
        .await
        .unwrap();
        assert_eq!(
            pass3.tool_call_events, 1,
            "visible chat must show exactly one Edit start (replace={replace_transcript})"
        );

        let replay = publisher.subscribe_tool_calls(&session, 0).replay.events;
        let summary: Vec<(&str, Option<DeveloperToolCallPhase>)> = replay
            .iter()
            .map(|e| (e.tool.as_deref().unwrap_or(""), e.phase))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("Read", Some(DeveloperToolCallPhase::Pre)),
                ("Edit", Some(DeveloperToolCallPhase::Pre)),
            ],
            "Gateway replay must emit Edit/Pre exactly once (replace={replace_transcript})"
        );
        assert!(
            replay.windows(2).all(|w| w[0].seq < w[1].seq),
            "Gateway replay seq must stay strictly monotonic"
        );

        let unrelated_replay = publisher
            .subscribe_tool_calls(&unrelated_session, 0)
            .replay
            .events;
        assert_eq!(unrelated_replay.len(), 1);
        assert_eq!(unrelated_replay[0].tool.as_deref(), Some("Grep"));
    }
}

#[test]
fn antigravity_bare_tool_name_fallback_second_pre_survives_post_while_claude_suppresses_late_pre() {
    use nexus::daemon::claude_native_forwarder::GatewayClaudeToolObservationSink;
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus::daemon::services::tool_call_events::ToolCallEventService;
    use nexus_contracts::DeveloperToolCallPhase;
    use nexus_harness_antigravity::native::codec::tool_observation as agy_tool_observation;
    use nexus_harness_antigravity::native::transcript::parse_hook_record as parse_agy_hook_record;
    use nexus_harness_claude::native::forwarder::ClaudeToolObservationSink;
    use nexus_transcript::{ToolCallObservation, ToolCallPhase};

    // 1. Real Antigravity parser inputs without `id` or `stepIdx` fall back to bare tool name "Read".
    let agy_inputs = [
        serde_json::json!({
            "event": "PreToolUse",
            "payload": { "hookEventName": "PreToolUse", "toolCall": { "name": "Read" } }
        }),
        serde_json::json!({
            "event": "PostToolUse",
            "payload": { "hookEventName": "PostToolUse", "toolCall": { "name": "Read" } }
        }),
        serde_json::json!({
            "event": "PreToolUse",
            "payload": { "hookEventName": "PreToolUse", "toolCall": { "name": "Read" } }
        }),
        serde_json::json!({
            "event": "PostToolUse",
            "payload": { "hookEventName": "PostToolUse", "toolCall": { "name": "Read" } }
        }),
    ];

    let service = ToolCallEventService::new(16, 16);
    let agy_session = unique_session("agy-bare-fallback");
    let emitted: Vec<Option<DeveloperToolCallPhase>> = agy_inputs
        .iter()
        .enumerate()
        .map(|(i, raw)| {
            let record = parse_agy_hook_record(raw, (i + 1) as u64);
            let update = record.tool_update.expect("antigravity tool update");
            let obs = agy_tool_observation(&update);
            assert_eq!(obs.tool_call_id.as_deref(), Some("Read"));
            service
                .publish_tool_call(&agy_session, "agy", obs)
                .and_then(|e| e.phase)
        })
        .collect();

    assert_eq!(emitted[0], Some(DeveloperToolCallPhase::Pre));
    assert_eq!(emitted[1], Some(DeveloperToolCallPhase::Post));
    assert_eq!(
        emitted[2],
        Some(DeveloperToolCallPhase::Pre),
        "Antigravity bare-tool-name fallback second Pre must survive Post"
    );

    // 2. Claude's GatewayClaudeToolObservationSink keeps late duplicate Pre after Post suppressed.
    let publisher = GatewayStreamPublisher::new_with_tool_call_event_caps(16, 16, 16);
    let claude_sink =
        GatewayClaudeToolObservationSink::new(publisher.clone(), "claude-agent".to_string());
    let claude_session = unique_session("claude-late-pre-suppressed");
    claude_sink.publish_tool_call(
        &claude_session,
        ToolCallObservation {
            tool_call_id: Some("toolu_unique_1".to_string()),
            tool: "Read".to_string(),
            phase: ToolCallPhase::Pre,
            ok: true,
        },
    );
    claude_sink.publish_tool_call(
        &claude_session,
        ToolCallObservation {
            tool_call_id: Some("toolu_unique_1".to_string()),
            tool: "Read".to_string(),
            phase: ToolCallPhase::Post,
            ok: true,
        },
    );
    claude_sink.publish_tool_call(
        &claude_session,
        ToolCallObservation {
            tool_call_id: Some("toolu_unique_1".to_string()),
            tool: "Read".to_string(),
            phase: ToolCallPhase::Pre,
            ok: true,
        },
    );
    let claude_replay = publisher
        .subscribe_tool_calls(&claude_session, 0)
        .replay
        .events;
    assert_eq!(
        claude_replay.iter().map(|e| e.phase).collect::<Vec<_>>(),
        vec![
            Some(DeveloperToolCallPhase::Pre),
            Some(DeveloperToolCallPhase::Post),
        ],
        "Claude late duplicate Pre after Post must remain suppressed"
    );
}

#[tokio::test]
async fn delayed_old_session_pre_tool_use_on_rebind_poll_cannot_poison_new_generation() {
    use nexus::daemon::claude_native_forwarder::GatewayClaudeToolObservationSink;
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus_contracts::DeveloperToolCallPhase;
    use nexus_harness_claude::native::forwarder::{
        forward_once_with_tool_observations, ClaudeToolObservationSink,
    };

    for old_before_start in [true, false] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let label = if old_before_start {
            "rebind-delayed-old-before"
        } else {
            "rebind-delayed-old-after"
        };
        let session = unique_session(label);
        let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
        let old_transcript = paths.bridge_dir.join(format!("{label}-old.jsonl"));
        let new_transcript = paths.bridge_dir.join(format!("{label}-new.jsonl"));

        // Session A emits Read/Pre for toolu_k.
        std::fs::write(
            &old_transcript,
            r#"{"type":"assistant","sessionId":"claude-A","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_k","name":"Read","input":{"file_path":"a.rs"}}]}}"#
                .to_string()
                + "\n",
        )
        .unwrap();
        let repo = ClaudeRuntimeStateRepo::new(&store);
        repo.set_claude_session(&session, "claude-A", Some(old_transcript.clone()))
            .await
            .unwrap();
        repo.set_transcript_path_and_cursor(&session, old_transcript.clone(), 0)
            .await
            .unwrap();

        let chat_sink = CaptureSink::default();
        let publisher = GatewayStreamPublisher::new_with_tool_call_event_caps(32, 32, 32);
        let tool_sink: Arc<dyn ClaudeToolObservationSink> = Arc::new(
            GatewayClaudeToolObservationSink::new(publisher.clone(), "blake".to_string()),
        );

        let pass1 = forward_once_with_tool_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(chat_sink.clone()),
            Some(tool_sink.clone()),
        )
        .await
        .unwrap();
        assert_eq!(pass1.tool_call_events, 1);

        // Rebind poll: SessionStart(B) arrives in the same poll as a delayed duplicate
        // A/Pre(toolu_k, Read). Old and new generations must not share phase admission.
        std::fs::write(&new_transcript, "").unwrap();
        let old_pre = serde_json::json!({
            "event": "PreToolUse",
            "payload": {
                "hook_event_name": "PreToolUse",
                "session_id": "claude-A",
                "tool_use_id": "toolu_k",
                "tool_name": "Read",
                "tool_input": { "file_path": "a.rs" }
            }
        })
        .to_string();
        let new_start = serde_json::json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "claude-B",
                "transcript_path": new_transcript
            }
        })
        .to_string();
        let hook_lines = if old_before_start {
            format!("{old_pre}\n{new_start}\n")
        } else {
            format!("{new_start}\n{old_pre}\n")
        };
        std::fs::write(&paths.hook_log_path, hook_lines).unwrap();

        let pass2 = forward_once_with_tool_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(chat_sink.clone()),
            Some(tool_sink.clone()),
        )
        .await
        .unwrap();
        assert_eq!(pass2.tool_call_events, 0);

        // Next poll: B's transcript emits Pre(toolu_k, Edit) reusing toolu_k.
        std::fs::write(
            &new_transcript,
            r#"{"type":"assistant","sessionId":"claude-B","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_k","name":"Edit","input":{"file_path":"b.rs"}}]}}"#
                .to_string()
                + "\n",
        )
        .unwrap();
        let pass3 = forward_once_with_tool_observations(
            store,
            session.clone(),
            paths,
            Arc::new(chat_sink.clone()),
            Some(tool_sink),
        )
        .await
        .unwrap();
        assert_eq!(
            pass3.tool_call_events, 1,
            "chat must emit B's Edit/Pre once (old_before_start={old_before_start})"
        );

        let chat_tools: Vec<String> = chat_sink
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::ToolCall,
                    data,
                    ..
                } => data.get("tool").and_then(|v| v.as_str()).map(str::to_owned),
                _ => None,
            })
            .collect();
        assert_eq!(
            chat_tools,
            vec!["Read".to_string(), "Edit".to_string()],
            "chat must show one A/Read then one B/Edit (old_before_start={old_before_start})"
        );

        let replay = publisher.subscribe_tool_calls(&session, 0).replay.events;
        let summary: Vec<(&str, Option<DeveloperToolCallPhase>)> = replay
            .iter()
            .map(|e| (e.tool.as_deref().unwrap_or(""), e.phase))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("Read", Some(DeveloperToolCallPhase::Pre)),
                ("Edit", Some(DeveloperToolCallPhase::Pre)),
            ],
            "Gateway replay must show one A/Read then one B/Edit without old-generation poisoning (old_before_start={old_before_start})"
        );
    }
}

#[tokio::test]
async fn ownerless_delayed_pre_tool_use_on_rebind_poll_cannot_poison_new_generation() {
    use nexus::daemon::claude_native_forwarder::GatewayClaudeToolObservationSink;
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus_contracts::DeveloperToolCallPhase;
    use nexus_harness_claude::native::forwarder::{
        forward_once_with_tool_observations, ClaudeToolObservationSink,
    };

    for old_before_start in [true, false] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let label = if old_before_start {
            "rebind-ownerless-old-before"
        } else {
            "rebind-ownerless-old-after"
        };
        let session = unique_session(label);
        let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
        let old_transcript = paths.bridge_dir.join(format!("{label}-old.jsonl"));
        let new_transcript = paths.bridge_dir.join(format!("{label}-new.jsonl"));

        // Session A emits Read/Pre for toolu_k.
        std::fs::write(
            &old_transcript,
            r#"{"type":"assistant","sessionId":"claude-A","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_k","name":"Read","input":{"file_path":"a.rs"}}]}}"#
                .to_string()
                + "\n",
        )
        .unwrap();
        let repo = ClaudeRuntimeStateRepo::new(&store);
        repo.set_claude_session(&session, "claude-A", Some(old_transcript.clone()))
            .await
            .unwrap();
        repo.set_transcript_path_and_cursor(&session, old_transcript.clone(), 0)
            .await
            .unwrap();

        let chat_sink = CaptureSink::default();
        let publisher = GatewayStreamPublisher::new_with_tool_call_event_caps(32, 32, 32);
        let tool_sink: Arc<dyn ClaudeToolObservationSink> = Arc::new(
            GatewayClaudeToolObservationSink::new(publisher.clone(), "blake".to_string()),
        );

        let pass1 = forward_once_with_tool_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(chat_sink.clone()),
            Some(tool_sink.clone()),
        )
        .await
        .unwrap();
        assert_eq!(pass1.tool_call_events, 1);

        // Rebind poll: SessionStart(B) arrives in the same poll as a delayed ownerless
        // PreToolUse(toolu_k, Read) missing its session_id. It must not claim B's key.
        std::fs::write(&new_transcript, "").unwrap();
        let ownerless_pre = serde_json::json!({
            "event": "PreToolUse",
            "payload": {
                "hook_event_name": "PreToolUse",
                "tool_use_id": "toolu_k",
                "tool_name": "Read",
                "tool_input": { "file_path": "a.rs" }
            }
        })
        .to_string();
        let new_start = serde_json::json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "claude-B",
                "transcript_path": new_transcript
            }
        })
        .to_string();
        let hook_lines = if old_before_start {
            format!("{ownerless_pre}\n{new_start}\n")
        } else {
            format!("{new_start}\n{ownerless_pre}\n")
        };
        std::fs::write(&paths.hook_log_path, hook_lines).unwrap();

        let pass2 = forward_once_with_tool_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(chat_sink.clone()),
            Some(tool_sink.clone()),
        )
        .await
        .unwrap();
        assert_eq!(pass2.tool_call_events, 0);

        // Next poll: B's transcript emits Pre(toolu_k, Edit) reusing toolu_k.
        std::fs::write(
            &new_transcript,
            r#"{"type":"assistant","sessionId":"claude-B","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_k","name":"Edit","input":{"file_path":"b.rs"}}]}}"#
                .to_string()
                + "\n",
        )
        .unwrap();
        let pass3 = forward_once_with_tool_observations(
            store,
            session.clone(),
            paths,
            Arc::new(chat_sink.clone()),
            Some(tool_sink),
        )
        .await
        .unwrap();
        assert_eq!(
            pass3.tool_call_events, 1,
            "chat must emit B's Edit/Pre once (old_before_start={old_before_start})"
        );

        let chat_tools: Vec<String> = chat_sink
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::ToolCall,
                    data,
                    ..
                } => data.get("tool").and_then(|v| v.as_str()).map(str::to_owned),
                _ => None,
            })
            .collect();
        assert_eq!(
            chat_tools,
            vec!["Read".to_string(), "Edit".to_string()],
            "chat must show one A/Read then one B/Edit (old_before_start={old_before_start})"
        );

        let replay = publisher.subscribe_tool_calls(&session, 0).replay.events;
        let summary: Vec<(&str, Option<DeveloperToolCallPhase>)> = replay
            .iter()
            .map(|e| (e.tool.as_deref().unwrap_or(""), e.phase))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("Read", Some(DeveloperToolCallPhase::Pre)),
                ("Edit", Some(DeveloperToolCallPhase::Pre)),
            ],
            "Gateway replay must show one A/Read then one B/Edit without ownerless hook poisoning (old_before_start={old_before_start})"
        );
    }
}

#[tokio::test]
async fn ownerless_delayed_pre_tool_use_after_rebind_poll_cannot_poison_new_generation() {
    use nexus::daemon::claude_native_forwarder::GatewayClaudeToolObservationSink;
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus_contracts::DeveloperToolCallPhase;
    use nexus_harness_claude::native::forwarder::{
        forward_once_with_tool_observations, ClaudeToolObservationSink,
    };
    use std::io::Write;

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let label = "rebind-ownerless-next-poll";
    let session = unique_session(label);
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let old_transcript = paths.bridge_dir.join(format!("{label}-old.jsonl"));
    let new_transcript = paths.bridge_dir.join(format!("{label}-new.jsonl"));

    // Pass 1: Session A emits Read/Pre for toolu_k.
    std::fs::write(
        &old_transcript,
        r#"{"type":"assistant","sessionId":"claude-A","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_k","name":"Read","input":{"file_path":"a.rs"}}]}}"#
            .to_string()
            + "\n",
    )
    .unwrap();
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.set_claude_session(&session, "claude-A", Some(old_transcript.clone()))
        .await
        .unwrap();
    repo.set_transcript_path_and_cursor(&session, old_transcript.clone(), 0)
        .await
        .unwrap();

    let chat_sink = CaptureSink::default();
    let publisher = GatewayStreamPublisher::new_with_tool_call_event_caps(32, 32, 32);
    let tool_sink: Arc<dyn ClaudeToolObservationSink> = Arc::new(
        GatewayClaudeToolObservationSink::new(publisher.clone(), "blake".to_string()),
    );

    let pass1 = forward_once_with_tool_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(chat_sink.clone()),
        Some(tool_sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass1.tool_call_events, 1);

    // Pass 2: ONLY SessionStart(B) arrives; B is now stored as the bound session.
    std::fs::write(&new_transcript, "").unwrap();
    let new_start = serde_json::json!({
        "event": "SessionStart",
        "payload": {
            "hook_event_name": "SessionStart",
            "session_id": "claude-B",
            "transcript_path": new_transcript
        }
    })
    .to_string();
    std::fs::write(&paths.hook_log_path, format!("{new_start}\n")).unwrap();

    let pass2 = forward_once_with_tool_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(chat_sink.clone()),
        Some(tool_sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(pass2.tool_call_events, 0);

    // Pass 3: Append the delayed ownerless Read/Pre(toolu_k) without replacing the hook log,
    // alongside B's identified transcript Edit/Pre(toolu_k). Because B is already bound,
    // rebound is false, yet the ownerless hook must not claim B's (toolu_k, Pre) dedupe key.
    let ownerless_pre = serde_json::json!({
        "event": "PreToolUse",
        "payload": {
            "hook_event_name": "PreToolUse",
            "tool_use_id": "toolu_k",
            "tool_name": "Read",
            "tool_input": { "file_path": "a.rs" }
        }
    })
    .to_string();
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(f, "{ownerless_pre}").unwrap();
    }
    std::fs::write(
        &new_transcript,
        r#"{"type":"assistant","sessionId":"claude-B","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_k","name":"Edit","input":{"file_path":"b.rs"}}]}}"#
            .to_string()
            + "\n",
    )
    .unwrap();

    let pass3 = forward_once_with_tool_observations(
        store,
        session.clone(),
        paths,
        Arc::new(chat_sink.clone()),
        Some(tool_sink),
    )
    .await
    .unwrap();
    assert_eq!(
        pass3.tool_call_events, 1,
        "chat must emit B's Edit/Pre once"
    );

    let chat_tools: Vec<String> = chat_sink
        .events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::ToolCall,
                data,
                ..
            } => data.get("tool").and_then(|v| v.as_str()).map(str::to_owned),
            _ => None,
        })
        .collect();
    assert_eq!(
        chat_tools,
        vec!["Read".to_string(), "Edit".to_string()],
        "chat must show one A/Read then one B/Edit"
    );

    let replay = publisher.subscribe_tool_calls(&session, 0).replay.events;
    let summary: Vec<(&str, Option<DeveloperToolCallPhase>)> = replay
        .iter()
        .map(|e| (e.tool.as_deref().unwrap_or(""), e.phase))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("Read", Some(DeveloperToolCallPhase::Pre)),
            ("Edit", Some(DeveloperToolCallPhase::Pre)),
        ],
        "Gateway replay must show one A/Read then one B/Edit without next-poll ownerless hook poisoning"
    );
}

#[tokio::test]
async fn forwarder_wakes_immediately_from_idle_sleep_and_polls_fast_for_in_flight_receipt() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("fast-receipt-wake");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-fast".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let handle = spawn_claude_native_forwarder_with_tool_events(
        store,
        session,
        paths.clone(),
        Arc::new(WsSink::new(16, None)),
        Bell::new(),
        2_000,
        None,
        Some(completion.clone()),
    );

    // Let the forwarder complete its initial pass and park in the 2s idle sleep.
    tokio::time::sleep(Duration::from_millis(80)).await;

    let observer = Arc::new(RecordAcceptance::default());
    let registration = completion.register_accepted_input("fast wake prompt", observer);
    tokio::time::sleep(Duration::from_millis(40)).await;
    let written_at = std::time::Instant::now();
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"UserPromptSubmit","payload":{"hook_event_name":"UserPromptSubmit","session_id":"claude-fast","prompt_id":"p_fast","prompt":"fast wake prompt"}}
"#,
    )
    .unwrap();
    let ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    std::fs::write(
        paths.bridge_dir.join("transcript.jsonl"),
        format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "sessionId": "claude-fast",
                "timestamp": ts,
                "message": {"role": "user", "content": "fast wake prompt"}
            })
        ),
    )
    .unwrap();

    let accepted = tokio::time::timeout(Duration::from_millis(600), async {
        while !registration.was_accepted() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        accepted.is_ok(),
        "forwarder must wake from 2s idle sleep and confirm in-flight receipt on 25ms fast cadence"
    );
    assert!(
        written_at.elapsed() < Duration::from_millis(600),
        "receipt confirmation took too long: {:?}",
        written_at.elapsed()
    );

    // After acceptance, invalidation also wakes the idle forwarder cleanly without waiting 2s.
    completion.invalidate();
    let exited = tokio::time::timeout(Duration::from_millis(500), handle).await;
    assert!(
        exited.is_ok(),
        "invalidate must wake idle forwarder promptly instead of waiting 2s"
    );
}

fn replace_file_atomically(path: &std::path::Path, contents: &str) {
    let tmp = path.with_extension("jsonl.rot");
    std::fs::write(&tmp, contents).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

#[tokio::test]
async fn claude_transcript_rotation_rejects_copied_old_coarse_same_second_and_replays() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("claude_r1_rotate");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let transcript_path = paths.bridge_dir.join("transcript.jsonl");

    let initial_ts =
        nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() - 10_000_000_000);
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"SessionStart","payload":{"hook_event_name":"SessionStart","session_id":"claude-r1"}}
"#,
    )
    .unwrap();
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "uuid": "u-seed",
                "sessionId": "claude-r1",
                "timestamp": initial_ts,
                "message": {"role": "user", "content": "seed prompt"}
            })
        ),
    )
    .unwrap();

    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-r1".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let handle = spawn_claude_native_forwarder_with_tool_events(
        store,
        session,
        paths.clone(),
        Arc::new(WsSink::new(16, None)),
        Bell::new(),
        10,
        None,
        Some(completion.clone()),
    );

    tokio::time::sleep(Duration::from_millis(80)).await;

    let observer = Arc::new(RecordAcceptance::default());
    let reg1 = completion.register_accepted_input("rotate prompt", observer.clone());
    let reg_ns = nexus_common::time::now_ns();
    let old_ts = nexus_common::time::format_rfc3339_ns(reg_ns - 5_000_000_000);
    let same_sec = reg_ns.div_euclid(1_000_000_000);
    let coarse_same_sec_ts = format!(
        "{}Z",
        nexus_common::time::format_rfc3339_ns(same_sec * 1_000_000_000)
            .split('.')
            .next()
            .unwrap()
    );

    // Rotate transcript.jsonl with copied old, coarse same-second, and timestamp-less rows.
    replace_file_atomically(
        &transcript_path,
        &format!(
            "{}\n{}\n{}\n",
            serde_json::json!({
                "type": "user",
                "uuid": "u-old",
                "sessionId": "claude-r1",
                "timestamp": old_ts,
                "message": {"role": "user", "content": "rotate prompt"}
            }),
            serde_json::json!({
                "type": "user",
                "uuid": "u-coarse",
                "sessionId": "claude-r1",
                "timestamp": coarse_same_sec_ts,
                "message": {"role": "user", "content": "rotate prompt"}
            }),
            serde_json::json!({
                "type": "user",
                "uuid": "u-no-ts",
                "sessionId": "claude-r1",
                "message": {"role": "user", "content": "rotate prompt"}
            }),
        ),
    );
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !reg1.was_accepted(),
        "copied pre-registration, coarse same-second, and timestamp-less rotated rows must not confirm"
    );

    // Appending a plain-text row with even a future timestamp on a rotated file (without
    // embedded IDs or independent structural continuity) MUST still stay unknown — never admit
    // copied/rotated plain text by clock.
    let fresh1_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 1_000_000);
    let fresh1_row = serde_json::json!({
        "type": "user",
        "uuid": "u-fresh-1",
        "sessionId": "claude-r1",
        "timestamp": fresh1_ts,
        "message": {"role": "user", "content": "rotate prompt"}
    })
    .to_string();
    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{fresh1_row}").unwrap();
    }
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !reg1.was_accepted(),
        "plain-text row in rotated file without embedded ID or continuity must stay unknown even with future timestamp"
    );

    // An embedded bus ID appended to the rotated file DOES confirm regardless of timestamp, and a
    // second rotation replaying that exact row is fenced by RowIdentityFence.
    let bus1 = "<nexus-batch>  <nexus id=\"m_11111111111111111111111111111111\" from=\"sender\" kind=\"agent\" scope=\"dm\" target=\"dm:s_peer\" receiver=\"s_peer\">rotate bus</nexus>\n</nexus-batch>\n";
    let reg_bus1 = completion.register_bus_accepted_input(bus1, observer.clone());
    replace_file_atomically(
        &transcript_path,
        &format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "uuid": "u-rot-seed-1",
                "sessionId": "claude-r1",
                "timestamp": "2020-01-01T00:00:00Z",
                "message": {"role": "user", "content": "rotated seed 1"}
            })
        ),
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    let bus1_row = serde_json::json!({
        "type": "user",
        "uuid": "u-bus-rot-1",
        "sessionId": "claude-r1",
        "timestamp": "2020-01-01T00:00:00Z",
        "message": {"role": "user", "content": bus1}
    })
    .to_string();
    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{bus1_row}").unwrap();
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while !reg_bus1.was_accepted() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("embedded bus ID confirms across rotation regardless of clock");

    // Register a second identical bus input and rotate again replaying `bus1_row`: must be fenced.
    let reg_bus2 = completion.register_bus_accepted_input(bus1, observer.clone());
    replace_file_atomically(
        &transcript_path,
        &format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "uuid": "u-rot-seed-2",
                "sessionId": "claude-r1",
                "timestamp": "2020-01-01T00:00:00Z",
                "message": {"role": "user", "content": "rotated seed 2"}
            })
        ),
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{bus1_row}").unwrap();
    }
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !reg_bus2.was_accepted(),
        "persistent row-identity fence must reject replayed bus row across rotation"
    );

    // A genuinely new row appended on the SAME file (different uuid, post-EOF) confirms reg_bus2.
    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": "u-bus-rot-2",
                "sessionId": "claude-r1",
                "timestamp": "2020-01-01T00:00:00Z",
                "message": {"role": "user", "content": bus1}
            })
        )
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while !reg_bus2.was_accepted() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("distinct post-rotation bus row confirms second registration");
    assert_eq!(observer.calls().len(), 2);
    handle.abort();
}

#[tokio::test]
async fn claude_rejects_edited_quoted_body_and_preserves_line_boundaries() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(RecordAcceptance::default());

    let quoted = "<nexus id=\"m_example\">ORIGINAL</nexus>";
    let exact_reg = completion.register_accepted_input(quoted, observer.clone());
    completion
        .accept_transcript_inputs(&[transcript_input(
            "<nexus id=\"m_example\">CHANGED</nexus>",
            100,
        )])
        .await;
    assert!(
        !exact_reg.was_accepted(),
        "non-Bus exact prompt quoting <nexus> must reject edited body"
    );
    completion
        .accept_transcript_inputs(&[transcript_input(quoted, 200)])
        .await;
    assert!(exact_reg.was_accepted());

    let bus_reg = completion
        .register_bus_accepted_input("<nexus id=\"m_bus\">ORIGINAL</nexus>", observer.clone());
    completion
        .accept_transcript_inputs(&[transcript_input("<nexus id=\"m_bus\">CHANGED</nexus>", 300)])
        .await;
    assert!(
        bus_reg.was_accepted(),
        "trusted Bus registration still confirms edited body by ID"
    );

    let padded = "  keep spaces  \n\nline2  ";
    let padded_reg = completion.register_accepted_input(padded, observer.clone());
    completion
        .accept_transcript_inputs(&[transcript_input("keep spaces line2", 400)])
        .await;
    assert!(
        !padded_reg.was_accepted(),
        "normalization must never merge distinct nonblank lines"
    );
    completion
        .accept_transcript_inputs(&[transcript_input("keep spaces\r\nline2\n", 500)])
        .await;
    assert!(padded_reg.was_accepted());
    assert_eq!(observer.calls().len(), 3);
}

#[tokio::test]
async fn claude_same_inode_rejects_stale_copy_and_accepts_fresh_or_timeless_append() {
    use std::io::Write as _;
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("claude_r1_same_inode");
    let paths = seed_active_claude_runtime(store.clone(), session.clone()).await;
    let transcript_path = paths.bridge_dir.join("transcript.jsonl");

    let initial_ts =
        nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() - 10_000_000_000);
    std::fs::write(
        &paths.hook_log_path,
        r#"{"event":"SessionStart","payload":{"hook_event_name":"SessionStart","session_id":"claude-r1-same"}}
"#,
    )
    .unwrap();
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "uuid": "u-same-seed",
                "sessionId": "claude-r1-same",
                "timestamp": initial_ts,
                "message": {"role": "user", "content": "seed prompt"}
            })
        ),
    )
    .unwrap();

    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-r1-same".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let handle = spawn_claude_native_forwarder_with_tool_events(
        store,
        session,
        paths.clone(),
        Arc::new(WsSink::new(16, None)),
        Bell::new(),
        10,
        None,
        Some(completion.clone()),
    );
    tokio::time::sleep(Duration::from_millis(80)).await;

    let observer = Arc::new(RecordAcceptance::default());
    let (reg1, same_sec, reg_ns) = loop {
        let before_ns = nexus_common::time::now_ns();
        let reg = completion.register_accepted_input("same inode prompt", observer.clone());
        let after_ns = nexus_common::time::now_ns();
        let before_sec = before_ns.div_euclid(1_000_000_000);
        if before_sec == after_ns.div_euclid(1_000_000_000) {
            break (reg, before_sec, after_ns);
        }
        drop(reg);
    };
    let old_ts = nexus_common::time::format_rfc3339_ns(reg_ns - 5_000_000_000);
    let prev_sec_coarse_ts = format!(
        "{}Z",
        nexus_common::time::format_rfc3339_ns((same_sec - 1) * 1_000_000_000)
            .split('.')
            .next()
            .unwrap()
    );
    let same_sec_coarse_ts = format!(
        "{}Z",
        nexus_common::time::format_rfc3339_ns(same_sec * 1_000_000_000)
            .split('.')
            .next()
            .unwrap()
    );

    // Same-inode post-EOF append confirms reg1 even with an earlier clock (no clock rejection),
    // while a second identical row does not double-credit reg1.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": "u-same-old",
                "sessionId": "claude-r1-same",
                "timestamp": old_ts,
                "message": {"role": "user", "content": "same inode prompt"}
            }),
        )
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while !reg1.was_accepted() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("same-inode post-EOF append confirms reg1 regardless of earlier clock");

    // Same-inode coarse same-second append past EOF confirms a second registration cleanly.
    let reg_coarse = completion.register_accepted_input("same inode coarse", observer.clone());
    let _ = prev_sec_coarse_ts;
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": "u-same-coarse",
                "sessionId": "claude-r1-same",
                "timestamp": same_sec_coarse_ts,
                "message": {"role": "user", "content": "same inode coarse"}
            })
        )
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while !reg_coarse.was_accepted() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("same-inode coarse same-second append confirms reg_coarse");

    // Same-inode fresh post-registration sub-second append confirms reg_fresh.
    let reg_fresh = completion.register_accepted_input("same inode fresh", observer.clone());
    let fresh_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 1_000_000);
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": "u-same-fresh",
                "sessionId": "claude-r1-same",
                "timestamp": fresh_ts,
                "message": {"role": "user", "content": "same inode fresh"}
            })
        )
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while !reg_fresh.was_accepted() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("same-inode fresh append confirms reg_fresh");

    // Same-inode timestamp-less append strictly past EOF confirms reg2.
    let reg2 = completion.register_accepted_input("same inode timeless", observer.clone());
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": "u-same-timeless",
                "sessionId": "claude-r1-same",
                "message": {"role": "user", "content": "same inode timeless"}
            })
        )
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while !reg2.was_accepted() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("same-inode timestamp-less append past EOF confirms reg2");
    assert_eq!(observer.calls().len(), 4);
    handle.abort();
}

#[tokio::test]
async fn headed_acp_claude_real_forwarder_transcript_fallback_turn_end_follows_real_order() {
    use std::sync::atomic::{AtomicI64, Ordering};

    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus::daemon::headed_acp::{self, HeadedTurnPort, HeadedUpdateSource};
    use nexus_contracts::acp::AcpMessage;
    use nexus_contracts::{AcpSessionTarget, AgentId, OperatorPromptAdmission};
    use nexus_harness_claude::native::forwarder::{
        forward_once_with_observations, ClaudeHookObservationSink,
    };
    use serde_json::json;

    struct PublisherSink {
        publisher: GatewayStreamPublisher,
        next_event_id: AtomicI64,
    }

    #[async_trait]
    impl EventSink for PublisherSink {
        async fn emit(&self, event: WsEvent) {
            if let WsEvent::AgentUpdate {
                session_id,
                kind,
                data,
                ..
            } = event
            {
                let id = self.next_event_id.fetch_add(1, Ordering::SeqCst);
                self.publisher
                    .publish_agent_update(&session_id, id, kind, data);
            }
        }
    }

    struct RealClaudeCompletionPort {
        completion: Arc<ClaudeTurnCompletion>,
        registrations:
            Mutex<Vec<nexus::daemon::claude_native_forwarder::ClaudeAcceptedInputRegistration>>,
    }

    #[async_trait]
    impl HeadedTurnPort for RealClaudeCompletionPort {
        fn is_current(&self) -> bool {
            self.completion.is_current()
        }
        async fn admit_prompt(
            &self,
            text: &str,
            observer: Arc<dyn TurnAcceptanceObserver>,
        ) -> Result<OperatorPromptAdmission, String> {
            let reg = self.completion.register_accepted_input(text, observer);
            self.registrations.lock().unwrap().push(reg);
            Ok(OperatorPromptAdmission::NativeQueued)
        }
        async fn interrupt(&self) -> Result<(), String> {
            Ok(())
        }
        async fn send_queued_now(&self) -> Result<bool, String> {
            Ok(false)
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = unique_session("headed_acp_claude_order");
    let root = temp_dir("headed-acp-claude-order");
    let paths = ClaudeNativeBridgePaths::new(&root, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript_path = root.join("transcript.jsonl");
    std::fs::write(&transcript_path, "").unwrap();
    let native_session = "claude-order-native";

    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some(native_session.to_string()),
            launch_cwd: root.clone(),
            transcript_path: Some(transcript_path.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(64);
    let sink = Arc::new(PublisherSink {
        publisher: publisher.clone(),
        next_event_id: AtomicI64::new(1),
    });
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some(native_session.to_string()),
        Some(paths.hook_log_path.clone()),
    ));
    let port = Arc::new(RealClaudeCompletionPort {
        completion: completion.clone(),
        registrations: Mutex::new(Vec::new()),
    });
    let target = AcpSessionTarget {
        agent_id: AgentId("a_claude_order".into()),
        runtime_id: session.clone(),
        session_id: session.clone(),
        conversation_id: None,
    };
    let mut attachment = headed_acp::attach(
        port,
        &target,
        HeadedUpdateSource::from_publisher(&publisher, &session.0),
    )
    .unwrap();

    let append_line = |path: &std::path::Path, value: serde_json::Value| {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{value}").unwrap();
    };
    let rpc = |raw: &str| AcpMessage::parse(1, raw).unwrap();
    async fn recv_msg(attachment: &mut nexus_contracts::AcpAttachment) -> AcpMessage {
        tokio::time::timeout(Duration::from_secs(2), attachment.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .message()
            .clone()
    }

    // Prompt B is registered on ClaudeTurnCompletion (receipt-only via transcript queued_command).
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"prompt B"}]}}"#,
        ))
        .await
        .unwrap();
    let rec1 = recv_msg(&mut attachment).await;
    assert_eq!(rec1.value()["params"]["stage"], "terminal_received");

    // In ONE transcript batch: prior Turn A's assistant fallback TurnEnd precedes Prompt B's
    // receipt-only queued_command row. Turn A's fallback TurnEnd must be published BEFORE B's
    // acceptance watermark is captured, so it MUST NOT complete Prompt B.
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:00Z",
            "message": {
                "id": "msg_turn_a",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer A"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "attachment",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:01Z",
            "attachment": {
                "type": "queued_command",
                "commandMode": "prompt",
                "prompt": "prompt B"
            }
        }),
    );

    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();

    // Expect Turn A's text update and Prompt B's api_accepted notification (order between pump
    // update and direct reception notification can interleave), and NO completion result for id 1.
    let f1 = recv_msg(&mut attachment).await;
    let f2 = recv_msg(&mut attachment).await;
    let saw_text_a = [f1.value(), f2.value()].iter().any(|v| {
        v["method"] == "session/update" && v["params"]["update"]["content"]["text"] == "answer A"
    });
    let saw_accepted_b = [f1.value(), f2.value()].iter().any(|v| {
        v["method"] == "_nexus/session/reception"
            && v["params"]["stage"] == "api_accepted"
            && v["params"]["requestId"] == 1
    });
    assert!(saw_text_a, "expected Turn A text update: {f1:?}, {f2:?}");
    assert!(
        saw_accepted_b,
        "expected Prompt B api_accepted reception: {f1:?}, {f2:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "prior Turn A transcript fallback TurnEnd must NOT falsely complete Prompt B"
    );

    // Now append Prompt B's own assistant fallback TurnEnd and verify Prompt B completes.
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:02Z",
            "message": {
                "id": "msg_turn_b",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer B"}]
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let b_text = recv_msg(&mut attachment).await;
    assert_eq!(
        b_text.value()["params"]["update"]["content"]["text"],
        "answer B"
    );
    let b_done = recv_msg(&mut attachment).await;
    assert_eq!(b_done.value()["id"], 1);
    assert_eq!(b_done.value()["result"]["stopReason"], "end_turn");

    // Paired positive in one batch: Prompt C's queued_command followed by Prompt C's own
    // assistant fallback TurnEnd in the SAME transcript batch completes Prompt C cleanly.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"prompt C"}]}}"#,
        ))
        .await
        .unwrap();
    let rec2 = recv_msg(&mut attachment).await;
    assert_eq!(rec2.value()["params"]["stage"], "terminal_received");

    append_line(
        &transcript_path,
        json!({
            "type": "attachment",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:03Z",
            "attachment": {
                "type": "queued_command",
                "commandMode": "prompt",
                "prompt": "prompt C"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:04Z",
            "message": {
                "id": "msg_turn_c",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer C"}]
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();

    let mut saw_c_accepted = false;
    let mut saw_c_text = false;
    let mut saw_c_done = false;
    for _ in 0..3 {
        let frame = recv_msg(&mut attachment).await;
        if frame.value()["method"] == "_nexus/session/reception"
            && frame.value()["params"]["stage"] == "api_accepted"
            && frame.value()["params"]["requestId"] == 2
        {
            saw_c_accepted = true;
        } else if frame.value()["method"] == "session/update"
            && frame.value()["params"]["update"]["content"]["text"] == "answer C"
        {
            saw_c_text = true;
        } else if frame.value()["id"] == 2 && frame.value()["result"]["stopReason"] == "end_turn" {
            saw_c_done = true;
        }
    }
    assert!(saw_c_accepted && saw_c_text && saw_c_done);

    // Mixed path: prior Turn A has NO Stop hook, its unmatched assistant fallback TurnEnd + Prompt
    // D's user row are first read in this poll, AND Prompt D's UserPromptSubmit hook arrives in
    // the SAME poll. Turn A's fallback TurnEnd must publish BEFORE Prompt D's hook acceptance
    // watermark is captured, so it MUST NOT complete Prompt D.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"prompt D hook"}]}}"#,
        ))
        .await
        .unwrap();
    let rec3 = recv_msg(&mut attachment).await;
    assert_eq!(rec3.value()["params"]["stage"], "terminal_received");

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_d_hook",
                "prompt": "prompt D hook"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:05Z",
            "message": {
                "id": "msg_turn_prior_d",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer prior D"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:06Z",
            "message": {
                "role": "user",
                "content": "prompt D hook"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();

    let d1 = recv_msg(&mut attachment).await;
    let d2 = recv_msg(&mut attachment).await;
    let saw_prior_d_text = [d1.value(), d2.value()].iter().any(|v| {
        v["method"] == "session/update"
            && v["params"]["update"]["content"]["text"] == "answer prior D"
    });
    let saw_d_accepted = [d1.value(), d2.value()].iter().any(|v| {
        v["method"] == "_nexus/session/reception"
            && v["params"]["stage"] == "api_accepted"
            && v["params"]["requestId"] == 3
    });
    assert!(
        saw_prior_d_text,
        "expected prior turn text before hook D: {d1:?}, {d2:?}"
    );
    assert!(
        saw_d_accepted,
        "expected Prompt D hook acceptance: {d1:?}, {d2:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "prior turn's transcript fallback TurnEnd must NOT falsely complete hook-accepted Prompt D"
    );

    // Prompt D's own Stop hook completes Prompt D cleanly.
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_d_hook"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let d_done = recv_msg(&mut attachment).await;
    assert_eq!(d_done.value()["id"], 3);
    assert_eq!(d_done.value()["result"]["stopReason"], "end_turn");

    // Mixed-path repeated-text / backlogged-user-row variant: unread transcript contains old
    // Turn A `user("continue")` + A's assistant fallback TurnEnd + new Turn E `user("continue")`,
    // while `hooks.jsonl` has Turn E's new `UserPromptSubmit("continue")` with timestamps proving
    // A preceded E. Turn E's hook must align to E's user row (AFTER A's fallback end), never to
    // A's backlogged user row.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"continue"}]}}"#,
        ))
        .await
        .unwrap();
    let rec4 = recv_msg(&mut attachment).await;
    assert_eq!(rec4.value()["params"]["stage"], "terminal_received");

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": 4_070_908_810_000_u64, // 2099-01-01T00:00:10Z
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_e_continue",
                "prompt": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": "2020-01-01T00:00:00Z",
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": "2020-01-01T00:00:01Z",
            "message": {
                "id": "msg_turn_prior_continue",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer prior continue"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:10Z",
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();

    let e1 = recv_msg(&mut attachment).await;
    let e2 = recv_msg(&mut attachment).await;
    let saw_prior_continue_text = [e1.value(), e2.value()].iter().any(|v| {
        v["method"] == "session/update"
            && v["params"]["update"]["content"]["text"] == "answer prior continue"
    });
    let saw_e_accepted = [e1.value(), e2.value()].iter().any(|v| {
        v["method"] == "_nexus/session/reception"
            && v["params"]["stage"] == "api_accepted"
            && v["params"]["requestId"] == 4
    });
    assert!(
        saw_prior_continue_text,
        "expected prior continue answer before hook E: {e1:?}, {e2:?}"
    );
    assert!(
        saw_e_accepted,
        "expected Prompt E hook acceptance: {e1:?}, {e2:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "backlogged identical-text A user row + A fallback TurnEnd must NOT complete hook-accepted Prompt E"
    );

    // Prompt E's own Stop hook completes Prompt E cleanly once.
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_e_continue"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let e_done = recv_msg(&mut attachment).await;
    assert_eq!(e_done.value()["id"], 4);
    assert_eq!(e_done.value()["result"]["stopReason"], "end_turn");

    // Variant 2: backlogged old `user("continue")` + A's fallback TurnEnd in transcript when
    // new Prompt F's own `user("continue")` row has NOT flushed to transcript yet, while F's
    // `UserPromptSubmit("continue", at: T_F)` hook has arrived. Timestamp fence must refuse the
    // older `user("continue")` row so A's fallback TurnEnd publishes before F accepts.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"continue"}]}}"#,
        ))
        .await
        .unwrap();
    let rec5 = recv_msg(&mut attachment).await;
    assert_eq!(rec5.value()["params"]["stage"], "terminal_received");

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": 4_070_908_820_000_u64, // 2099-01-01T00:00:20Z
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_f_continue_unflushed",
                "prompt": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": "2020-01-01T00:00:05Z",
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": "2020-01-01T00:00:06Z",
            "message": {
                "id": "msg_turn_prior_unflushed",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer prior unflushed"}]
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();

    // Under main's T-549 native-only receipt contract, neither stale `user("continue")` nor
    // hook-only `UserPromptSubmit` confirms Prompt F before Prompt F's own fresh `user` row
    // flushes; Turn A's fallback TurnEnd publishes harmlessly ahead of Prompt F.
    let f1 = recv_msg(&mut attachment).await;
    assert_eq!(
        f1.value()["params"]["update"]["content"]["text"],
        "answer prior unflushed"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "stale user row and hook-only UserPromptSubmit must NOT confirm or complete Prompt F before F's fresh user row flushes"
    );

    // Once Prompt F's fresh `user` row + own Stop arrive, Prompt F accepts and completes cleanly.
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": "2099-01-01T00:00:20Z",
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_f_continue_unflushed"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let mut f_acc = false;
    let mut f_done = false;
    for _ in 0..2 {
        let msg = recv_msg(&mut attachment).await;
        if msg.value()["method"] == "_nexus/session/reception"
            && msg.value()["params"]["stage"] == "api_accepted"
            && msg.value()["params"]["requestId"] == 5
        {
            f_acc = true;
        } else if msg.value()["id"] == 5 && msg.value()["result"]["stopReason"] == "end_turn" {
            f_done = true;
        }
    }
    assert!(f_acc && f_done, "Prompt F fresh user row + Stop must accept and complete");

    // Variant 3 (sub-second missing-B-row trace): unread transcript contains A's `user("continue")`
    // at `T - 500 ms` and A's fallback `assistant` TurnEnd at `T - 100 ms` (A's Stop is missing),
    // while `hooks.jsonl` has B's `UserPromptSubmit("continue")` at `T` and B's own `user` row has
    // not flushed yet. Even within 1 second, B's hook must NOT align to A's older `user` row ahead
    // of A's fallback TurnEnd.
    let rfc3339_utc_ms = |ms: u64| -> String {
        let total_secs = ms / 1000;
        let millis = ms % 1000;
        let secs_of_day = total_secs % 86_400;
        let hour = secs_of_day / 3600;
        let min = (secs_of_day % 3600) / 60;
        let sec = secs_of_day % 60;
        let z = (total_secs / 86_400) as i64 + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z.rem_euclid(146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe as i64 + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = y + i64::from(month <= 2);
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{millis:03}Z")
    };
    assert_eq!(rfc3339_utc_ms(0), "1970-01-01T00:00:00.000Z");

    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":6,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"continue"}]}}"#,
        ))
        .await
        .unwrap();
    let rec6 = recv_msg(&mut attachment).await;
    assert_eq!(rec6.value()["params"]["stage"], "terminal_received");

    let t_g_hook = u64::try_from(nexus_common::now()).unwrap();
    let t_a_user = t_g_hook - 500;
    let t_a_assistant = t_g_hook - 100;

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": t_g_hook,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_g_continue_subsecond",
                "prompt": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_a_user),
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_a_assistant),
            "message": {
                "id": "msg_turn_prior_subsecond",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer prior subsecond"}]
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();

    // Under T-549 native-only receipts, neither A's sub-second older `user` row (T-500ms) nor
    // hook-only `UserPromptSubmit` confirms Prompt G before G's fresh `user` row flushes.
    let g1 = recv_msg(&mut attachment).await;
    assert_eq!(
        g1.value()["params"]["update"]["content"]["text"],
        "answer prior subsecond"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "sub-second older user (T-500ms) + fallback TurnEnd (T-100ms) + hook-only submit must NOT accept or complete Prompt G"
    );

    // Prompt G's fresh `user` row + own later Stop hook accept and complete Prompt G cleanly once.
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_g_hook + 100),
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_g_continue_subsecond"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let mut g_acc = false;
    let mut g_done = false;
    for _ in 0..2 {
        let msg = recv_msg(&mut attachment).await;
        if msg.value()["method"] == "_nexus/session/reception"
            && msg.value()["params"]["stage"] == "api_accepted"
            && msg.value()["params"]["requestId"] == 6
        {
            g_acc = true;
        } else if msg.value()["id"] == 6 && msg.value()["result"]["stopReason"] == "end_turn" {
            g_done = true;
        }
    }
    assert!(g_acc && g_done, "Prompt G fresh user row + Stop must accept and complete");

    // Variant 4 (genuine sub-second single-turn positive): Prompt H's user row is stamped 5ms
    // before its UserPromptSubmit hook, and Prompt H's own fallback assistant TurnEnd arrives
    // 80ms after the hook in the same poll (no Stop hook). Prompt H must still complete cleanly
    // on its own fallback TurnEnd.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"continue"}]}}"#,
        ))
        .await
        .unwrap();
    let rec7 = recv_msg(&mut attachment).await;
    assert_eq!(rec7.value()["params"]["stage"], "terminal_received");

    let t_h_hook = u64::try_from(nexus_common::now()).unwrap() + 100;
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": t_h_hook,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_h_own_fallback_subsecond",
                "prompt": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_h_hook - 5),
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_h_hook + 80),
            "message": {
                "id": "msg_turn_h_own_fallback",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer h own fallback"}]
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();

    let mut h_saw_accept = false;
    let mut h_saw_text = false;
    let mut h_saw_done = false;
    for _ in 0..3 {
        let msg = recv_msg(&mut attachment).await;
        if msg.value()["method"] == "_nexus/session/reception"
            && msg.value()["params"]["stage"] == "api_accepted"
            && msg.value()["params"]["requestId"] == 7
        {
            h_saw_accept = true;
        } else if msg.value()["method"] == "session/update"
            && msg.value()["params"]["update"]["content"]["text"] == "answer h own fallback"
        {
            h_saw_text = true;
        } else if msg.value()["id"] == 7 && msg.value()["result"]["stopReason"] == "end_turn" {
            h_saw_done = true;
        }
    }
    assert!(h_saw_accept, "expected Prompt H acceptance");
    assert!(h_saw_text, "expected Prompt H fallback answer text");
    assert!(
        h_saw_done,
        "expected Prompt H to complete cleanly on its own later fallback TurnEnd"
    );

    // Variant 5 (capped-transcript backlog >256 records): transcript has 256 older filler rows
    // followed by old Turn A's fallback `assistant` TurnEnd at record #257 (all stamped `< T`),
    // while `hooks.jsonl` has Prompt I's `UserPromptSubmit("continue", at: T)` and Prompt I's own
    // `user` row has not flushed yet. Pass 1 must drain the 256-record page and defer Prompt I's
    // hook acceptance until Pass 2 drains record #257, so record #257 publishes BEFORE Prompt I's
    // acceptance watermark and cannot falsely complete Prompt I.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":8,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"continue"}]}}"#,
        ))
        .await
        .unwrap();
    let rec8 = recv_msg(&mut attachment).await;
    assert_eq!(rec8.value()["params"]["stage"], "terminal_received");

    let t_i_hook = u64::try_from(nexus_common::now()).unwrap() + 1_000;
    for idx in 0..256_u64 {
        append_line(
            &transcript_path,
            json!({
                "type": "system",
                "subtype": "turn_duration",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(t_i_hook - 600 + idx),
                "durationMs": 1
            }),
        );
    }
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_i_hook - 100),
            "message": {
                "id": "msg_turn_prior_behind_256_cap",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer behind 256 cap"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_i_hook + 1),
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": t_i_hook,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_i_continue_backlog",
                "prompt": "continue"
            }
        }),
    );

    // Pass 1: drains the 256-record page and defers Prompt I's hook acceptance.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "Pass 1 with unread >256-record transcript backlog must defer Prompt I acceptance"
    );

    // Pass 2: drains record #257 (old A fallback TurnEnd) BEFORE Prompt I accepts.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let i1 = recv_msg(&mut attachment).await;
    let i2 = recv_msg(&mut attachment).await;
    let saw_cap_text = [i1.value(), i2.value()].iter().any(|v| {
        v["method"] == "session/update"
            && v["params"]["update"]["content"]["text"] == "answer behind 256 cap"
    });
    let saw_i_accepted = [i1.value(), i2.value()].iter().any(|v| {
        v["method"] == "_nexus/session/reception"
            && v["params"]["stage"] == "api_accepted"
            && v["params"]["requestId"] == 8
    });
    assert!(
        saw_cap_text,
        "expected record #257 answer before deferred hook I: {i1:?}, {i2:?}"
    );
    assert!(
        saw_i_accepted,
        "expected deferred Prompt I acceptance after backlog drain: {i1:?}, {i2:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "record #257 fallback TurnEnd behind 256-record cap must NOT complete deferred Prompt I"
    );

    // Pass 3: Prompt I's own Stop completes Prompt I cleanly once.
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_i_continue_backlog"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let i_done = recv_msg(&mut attachment).await;
    assert_eq!(i_done.value()["id"], 8);
    assert_eq!(i_done.value()["result"]["stopReason"], "end_turn");

    // Variant 6 (byte-cap >256 KiB backlog): 4 large (>64 KiB) filler rows exceed the 256 KiB
    // per-pass transcript byte cap, followed by old Turn A's fallback TurnEnd in the next page.
    // Prompt J's hook must defer across the byte-cap page boundary so old A's fallback publishes
    // before Prompt J accepts, and Prompt J completes only on its own Stop.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"continue"}]}}"#,
        ))
        .await
        .unwrap();
    let rec9 = recv_msg(&mut attachment).await;
    assert_eq!(rec9.value()["params"]["stage"], "terminal_received");

    let t_j_hook = u64::try_from(nexus_common::now()).unwrap() + 1_000;
    let big_pad = "p".repeat(70 * 1024);
    for idx in 0..4_u64 {
        append_line(
            &transcript_path,
            json!({
                "type": "system",
                "subtype": "turn_duration",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(t_j_hook - 400 + idx),
                "durationMs": 1,
                "pad": big_pad
            }),
        );
    }
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_j_hook - 100),
            "message": {
                "id": "msg_turn_prior_behind_256k_cap",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer behind 256k cap"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_j_hook + 1),
            "message": {
                "role": "user",
                "content": "continue"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": t_j_hook,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_j_continue_bytecap",
                "prompt": "continue"
            }
        }),
    );

    // Pass 1 hits the 256 KiB byte cap and persists deferred_hooks.json on disk.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    assert!(
        paths.bridge_dir.join("deferred_hooks.json").exists(),
        "deferred hooks must persist across byte-cap pages for restart safety"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "Pass 1 with unread >256 KiB transcript backlog must defer Prompt J acceptance"
    );

    // Pass 2 drains the remaining large row + old A fallback TurnEnd BEFORE Prompt J accepts.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let j1 = recv_msg(&mut attachment).await;
    let j2 = recv_msg(&mut attachment).await;
    let saw_bytecap_text = [j1.value(), j2.value()].iter().any(|v| {
        v["method"] == "session/update"
            && v["params"]["update"]["content"]["text"] == "answer behind 256k cap"
    });
    let saw_j_accepted = [j1.value(), j2.value()].iter().any(|v| {
        v["method"] == "_nexus/session/reception"
            && v["params"]["stage"] == "api_accepted"
            && v["params"]["requestId"] == 9
    });
    assert!(
        saw_bytecap_text,
        "expected >256 KiB prior answer: {j1:?}, {j2:?}"
    );
    assert!(
        saw_j_accepted,
        "expected deferred Prompt J acceptance: {j1:?}, {j2:?}"
    );
    assert!(
        !paths.bridge_dir.join("deferred_hooks.json").exists(),
        "deferred_hooks.json must clear once backlog drains"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "old A fallback TurnEnd behind 256 KiB cap must NOT complete Prompt J"
    );

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_j_continue_bytecap"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let j_done = recv_msg(&mut attachment).await;
    assert_eq!(j_done.value()["id"], 9);
    assert_eq!(j_done.value()["result"]["stopReason"], "end_turn");

    // Variant 7 (missing / null / malformed hook `at` negative controls + supported no-at positive):
    // When `UserPromptSubmit` lacks a valid numeric `at`, bare text equality must NOT align to an
    // unread old same-text `user("continue")` row ahead of old A's fallback TurnEnd. Each prompt
    // must instead accept AFTER old A's fallback TurnEnd and complete cleanly on its own Stop.
    let no_at_cases: [(u64, &str, Option<serde_json::Value>); 3] = [
        (10, "p_k_missing_at", None),
        (11, "p_l_null_at", Some(serde_json::Value::Null)),
        (12, "p_m_malformed_at", Some(json!("not-a-timestamp"))),
    ];
    for (req_id, prompt_id, at_field) in no_at_cases {
        attachment
            .sender()
            .send(rpc(&format!(
                r#"{{"jsonrpc":"2.0","id":{req_id},"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"continue"}}]}}}}"#
            )))
            .await
            .unwrap();
        let rec = recv_msg(&mut attachment).await;
        assert_eq!(rec.value()["params"]["stage"], "terminal_received");

        let t_old = u64::try_from(nexus_common::now()).unwrap() - 500;
        let mut hook = json!({
            "event": "UserPromptSubmit",
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": prompt_id,
                "prompt": "continue"
            }
        });
        if let Some(at_val) = at_field {
            hook["at"] = at_val;
        }
        append_line(&paths.hook_log_path, hook);
        append_line(
            &transcript_path,
            json!({
                "type": "user",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(t_old),
                "message": {
                    "role": "user",
                    "content": "continue"
                }
            }),
        );
        let prior_text = format!("prior no-at fallback {req_id}");
        append_line(
            &transcript_path,
            json!({
                "type": "assistant",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(t_old + 100),
                "message": {
                    "id": format!("msg_prior_no_at_{req_id}"),
                    "role": "assistant",
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": prior_text}]
                }
            }),
        );

        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            None,
            Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
        .await
        .unwrap();
        // Under T-549 native-only receipts, neither stale `user("continue")` nor no-at
        // `UserPromptSubmit` confirms the prompt before the prompt's own fresh `user` row flushes.
        let m1 = recv_msg(&mut attachment).await;
        assert_eq!(
            m1.value()["params"]["update"]["content"]["text"],
            prior_text,
            "expected prior no-at fallback text for {prompt_id}"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(80), attachment.recv())
                .await
                .is_err(),
            "old same-text user + fallback TurnEnd + no-at hook must NOT accept or complete prompt {prompt_id}"
        );

        // Supported no-at positive: prompt's own fresh `user` row + own Stop accept and complete once.
        append_line(
            &transcript_path,
            json!({
                "type": "user",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(u64::try_from(nexus_common::now()).unwrap() + 1_000),
                "message": {
                    "role": "user",
                    "content": "continue"
                }
            }),
        );
        append_line(
            &paths.hook_log_path,
            json!({
                "event": "Stop",
                "payload": {
                    "hook_event_name": "Stop",
                    "session_id": native_session,
                    "prompt_id": prompt_id
                }
            }),
        );
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            None,
            Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
        .await
        .unwrap();
        let mut no_at_acc = false;
        let mut no_at_done = false;
        for _ in 0..2 {
            let msg = recv_msg(&mut attachment).await;
            if msg.value()["method"] == "_nexus/session/reception"
                && msg.value()["params"]["stage"] == "api_accepted"
                && msg.value()["params"]["requestId"] == req_id
            {
                no_at_acc = true;
            } else if msg.value()["id"] == req_id
                && msg.value()["result"]["stopReason"] == "end_turn"
            {
                no_at_done = true;
            }
        }
        assert!(
            no_at_acc && no_at_done,
            "expected fresh user row + Stop acceptance and completion for {prompt_id}"
        );
    }

    // Supported no-at same-poll positive: fresh `user` row + UserPromptSubmit (at: null) + own Stop.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":13,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"normal no-at turn"}]}}"#,
        ))
        .await
        .unwrap();
    let rec13 = recv_msg(&mut attachment).await;
    assert_eq!(rec13.value()["params"]["stage"], "terminal_received");

    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(u64::try_from(nexus_common::now()).unwrap() + 1_000),
            "message": {
                "role": "user",
                "content": "normal no-at turn"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": null,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_n_no_at_same_poll",
                "prompt": "normal no-at turn"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": null,
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_n_no_at_same_poll"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let mut n_acc = false;
    let mut n_done = false;
    for _ in 0..2 {
        let msg = recv_msg(&mut attachment).await;
        if msg.value()["method"] == "_nexus/session/reception"
            && msg.value()["params"]["stage"] == "api_accepted"
            && msg.value()["params"]["requestId"] == 13
        {
            n_acc = true;
        } else if msg.value()["id"] == 13 && msg.value()["result"]["stopReason"] == "end_turn" {
            n_done = true;
        }
    }
    assert!(
        n_acc && n_done,
        "supported no-at UserPromptSubmit + Stop must complete cleanly"
    );

    // Variant 8 (R1 — oversized legitimate prompt hook >256 KiB, under 4 MiB ceiling):
    // A single ~300 KiB UserPromptSubmit hook record (exceeding the 256 KiB per-pass hook read
    // budget and old deferred-file cap, while under the 4 MiB single-record ceiling) must NOT
    // overflow into early acceptance ahead of an unread capped transcript page.
    // `deferred_hooks.json` stays an O(1) byte-range pointer (<4 KiB), Pass 2 drains record #257
    // (old fallback TurnEnd) before replaying the 300 KiB hook via the single-record fallback
    // reader, and Prompt O completes only on its own Stop.
    let huge_prompt = "oversized hook envelope prompt";
    let huge_hook_padding = "x".repeat(300 * 1024);
    let huge_rpc = json!({
        "jsonrpc": "2.0",
        "id": 14,
        "method": "session/prompt",
        "params": {
            "sessionId": "primary",
            "prompt": [{"type": "text", "text": huge_prompt}]
        }
    })
    .to_string();
    attachment
        .sender()
        .send(AcpMessage::parse(1, &huge_rpc).unwrap())
        .await
        .unwrap();
    let rec14 = recv_msg(&mut attachment).await;
    assert_eq!(rec14.value()["params"]["stage"], "terminal_received");

    let t_o_hook = u64::try_from(nexus_common::now()).unwrap() + 1_000;
    for idx in 0..256_u64 {
        append_line(
            &transcript_path,
            json!({
                "type": "system",
                "subtype": "turn_duration",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(t_o_hook - 600 + idx),
                "durationMs": 1
            }),
        );
    }
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_o_hook - 100),
            "message": {
                "id": "msg_turn_prior_behind_oversized_hook",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer behind oversized hook"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_o_hook + 1),
            "message": {
                "role": "user",
                "content": huge_prompt
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": t_o_hook,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_o_oversized",
                "prompt": huge_prompt,
                "context_padding": huge_hook_padding
            }
        }),
    );

    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let deferred_file = paths.bridge_dir.join("deferred_hooks.json");
    let deferred_meta = std::fs::metadata(&deferred_file)
        .expect("O(1) deferred_hooks.json pointer must exist for >256 KiB prompt hook");
    assert!(
        deferred_meta.len() < 4096,
        "deferred_hooks.json must stay O(1) pointer, got {} bytes",
        deferred_meta.len()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "oversized >256 KiB prompt hook must NOT accept early while transcript backlog is unread"
    );

    // Pass 2: drains record #257 (old fallback TurnEnd) BEFORE replaying the 300 KiB prompt hook.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let o1 = recv_msg(&mut attachment).await;
    let o2 = recv_msg(&mut attachment).await;
    assert!(
        [o1.value(), o2.value()].iter().any(|v| {
            v["method"] == "session/update"
                && v["params"]["update"]["content"]["text"] == "answer behind oversized hook"
        }),
        "expected prior answer before oversized hook acceptance: {o1:?}, {o2:?}"
    );
    assert!(
        [o1.value(), o2.value()].iter().any(|v| {
            v["method"] == "_nexus/session/reception"
                && v["params"]["stage"] == "api_accepted"
                && v["params"]["requestId"] == 14
        }),
        "expected deferred oversized Prompt O acceptance after backlog drain: {o1:?}, {o2:?}"
    );
    assert!(
        !deferred_file.exists(),
        "deferred_hooks.json must clear after oversized hook replays"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "old fallback TurnEnd must NOT falsely complete deferred oversized Prompt O"
    );

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_o_oversized"
            }
        }),
    );
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let o_done = recv_msg(&mut attachment).await;
    assert_eq!(o_done.value()["id"], 14);
    assert_eq!(o_done.value()["result"]["stopReason"], "end_turn");

    // Variant 9 (R1 — cumulative deferred budget >256 hooks / >256 KiB across multi-page backlog):
    // Transcript has 512 filler rows (2 full pages) + old fallback TurnEnd at record #513 (page 3).
    // Meanwhile `hooks.jsonl` accumulates Prompt P + 260 padded PostToolUse hooks (>256 records
    // and >280 KiB total) + Stop(P). No hook may admit early ahead of page 3; once page 3 drains,
    // bounded multi-pass replay accepts Prompt P after record #513, refuses false completion, and
    // completes Prompt P on its own Stop on the next replay pass.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":15,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"cumulative deferred prompt"}]}}"#,
        ))
        .await
        .unwrap();
    let rec15 = recv_msg(&mut attachment).await;
    assert_eq!(rec15.value()["params"]["stage"], "terminal_received");

    let t_p_hook = u64::try_from(nexus_common::now()).unwrap() + 1_000;
    for idx in 0..512_u64 {
        append_line(
            &transcript_path,
            json!({
                "type": "system",
                "subtype": "turn_duration",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(t_p_hook - 900 + idx),
                "durationMs": 1
            }),
        );
    }
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_p_hook - 100),
            "message": {
                "id": "msg_turn_prior_behind_cumulative_hooks",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer behind cumulative deferred hooks"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_p_hook + 1),
            "message": {
                "role": "user",
                "content": "cumulative deferred prompt"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": t_p_hook,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_p_cumulative",
                "prompt": "cumulative deferred prompt"
            }
        }),
    );
    let hook_pad = "h".repeat(1100);
    for idx in 0..260_u64 {
        append_line(
            &paths.hook_log_path,
            json!({
                "event": "Notification",
                "at": t_p_hook + 1 + idx,
                "payload": {
                    "hook_event_name": "Notification",
                    "session_id": native_session,
                    "message": hook_pad
                }
            }),
        );
    }
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": t_p_hook + 300,
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_p_cumulative"
            }
        }),
    );

    // Passes 1 & 2 drain transcript pages 1 and 2 while accumulating >256 hooks (>280 KiB) in the
    // deferred byte range. Prompt P must NOT accept early on either pass.
    for pass_num in 1..=2 {
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            None,
            Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
        .await
        .unwrap();
        let meta = std::fs::metadata(&deferred_file)
            .expect("deferred_hooks.json must persist during cumulative backlog");
        assert!(
            meta.len() < 4096,
            "deferred_hooks.json must remain O(1) on pass {pass_num}, got {} bytes",
            meta.len()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(80), attachment.recv())
                .await
                .is_err(),
            "cumulative deferred hooks must NOT admit Prompt P early on pass {pass_num}"
        );
    }

    // Pass 3 drains transcript page 3 (record #513 old fallback TurnEnd) and replays the first
    // bounded page of the deferred range (Prompt P + leading filler hooks). Record #513 publishes
    // BEFORE Prompt P accepts; Stop(P) sits in the remaining deferred tail so Prompt P stays open.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let p1 = recv_msg(&mut attachment).await;
    let p2 = recv_msg(&mut attachment).await;
    assert!(
        [p1.value(), p2.value()].iter().any(|v| {
            v["method"] == "session/update"
                && v["params"]["update"]["content"]["text"]
                    == "answer behind cumulative deferred hooks"
        }),
        "expected record #513 prior answer before cumulative deferred Prompt P: {p1:?}, {p2:?}"
    );
    assert!(
        [p1.value(), p2.value()].iter().any(|v| {
            v["method"] == "_nexus/session/reception"
                && v["params"]["stage"] == "api_accepted"
                && v["params"]["requestId"] == 15
        }),
        "expected Prompt P acceptance on bounded replay page 1: {p1:?}, {p2:?}"
    );
    assert!(
        deferred_file.exists(),
        "remaining deferred tail (including Stop) must stay persisted after replay page 1"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "record #513 old fallback TurnEnd must NOT falsely complete cumulative Prompt P"
    );

    // Subsequent bounded replay passes drain the remaining deferred tail and emit Stop(P) once.
    let mut p_done = None;
    for _ in 0..4 {
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            None,
            Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
        .await
        .unwrap();
        if let Ok(Ok(Some(env))) =
            tokio::time::timeout(Duration::from_millis(80), attachment.recv()).await
        {
            p_done = Some(env.message().clone());
            break;
        }
    }
    let p_done = p_done.expect("expected cumulative deferred Stop(P) to complete Prompt P");
    assert_eq!(p_done.value()["id"], 15);
    assert_eq!(p_done.value()["result"]["stopReason"], "end_turn");
    assert!(
        !deferred_file.exists(),
        "deferred_hooks.json must clear once cumulative deferred tail drains"
    );

    // Variant 10 (R2 — controlled write/rename failure):
    // Blocking `deferred_hooks.json` persistence (directory at target -> rename EISDIR) must fail
    // the pass and MUST NOT advance `hook_cursor` past unsaved deferred hooks. Restoring
    // persistence must then defer cleanly, drain the old fallback TurnEnd ahead of acceptance,
    // refuse false completion, and complete Prompt Q on its own Stop.
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":16,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"persist failure prompt"}]}}"#,
        ))
        .await
        .unwrap();
    let rec16 = recv_msg(&mut attachment).await;
    assert_eq!(rec16.value()["params"]["stage"], "terminal_received");

    let hook_cursor_before_fail = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state exists")
        .hook_cursor;

    let t_q_hook = u64::try_from(nexus_common::now()).unwrap() + 1_000;
    for idx in 0..256_u64 {
        append_line(
            &transcript_path,
            json!({
                "type": "system",
                "subtype": "turn_duration",
                "sessionId": native_session,
                "timestamp": rfc3339_utc_ms(t_q_hook - 600 + idx),
                "durationMs": 1
            }),
        );
    }
    append_line(
        &transcript_path,
        json!({
            "type": "assistant",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_q_hook - 100),
            "message": {
                "id": "msg_turn_prior_behind_persist_fail",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "answer behind persist fail"}]
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "type": "user",
            "sessionId": native_session,
            "timestamp": rfc3339_utc_ms(t_q_hook + 1),
            "message": {
                "role": "user",
                "content": "persist failure prompt"
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "UserPromptSubmit",
            "at": t_q_hook,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": native_session,
                "prompt_id": "p_q_persist_fail",
                "prompt": "persist failure prompt"
            }
        }),
    );

    // Inject deterministic rename failure: replace deferred_hooks.json path with a directory.
    std::fs::create_dir(&deferred_file).unwrap();
    let fail_res = forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await;
    assert!(
        fail_res.is_err(),
        "deferred_hooks.json rename failure must propagate as Err"
    );
    let hook_cursor_after_fail = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state exists")
        .hook_cursor;
    assert_eq!(
        hook_cursor_after_fail, hook_cursor_before_fail,
        "hook_cursor must NOT advance past unsaved deferred hooks on persistence failure"
    );
    let leftover_tmps: Vec<_> = std::fs::read_dir(&paths.bridge_dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(".deferred-hooks-")
        })
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "failed deferred_hooks.json rename must clean up temp files: {leftover_tmps:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "failed persistence pass must NOT accept Prompt Q early"
    );

    // Restore persistence by removing the obstructing directory, then verify clean deferral,
    // backlog drain, non-false completion, and own-Stop completion.
    std::fs::remove_dir(&deferred_file).unwrap();
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    assert!(
        deferred_file.is_file(),
        "deferred_hooks.json must persist once obstruction is removed"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "restored Pass 1 must still defer Prompt Q behind unread backlog"
    );

    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let q1 = recv_msg(&mut attachment).await;
    let q2 = recv_msg(&mut attachment).await;
    assert!(
        [q1.value(), q2.value()].iter().any(|v| {
            v["method"] == "session/update"
                && v["params"]["update"]["content"]["text"] == "answer behind persist fail"
        }),
        "expected prior answer before recovered Prompt Q: {q1:?}, {q2:?}"
    );
    assert!(
        [q1.value(), q2.value()].iter().any(|v| {
            v["method"] == "_nexus/session/reception"
                && v["params"]["stage"] == "api_accepted"
                && v["params"]["requestId"] == 16
        }),
        "expected recovered Prompt Q acceptance: {q1:?}, {q2:?}"
    );
    assert!(
        !deferred_file.exists(),
        "deferred_hooks.json must clear after recovered Prompt Q replays"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "old fallback TurnEnd must NOT falsely complete recovered Prompt Q"
    );

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": native_session,
                "prompt_id": "p_q_persist_fail"
            }
        }),
    );
    forward_once_with_observations(
        store,
        session,
        paths,
        sink,
        None,
        Some(completion as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let q_done = recv_msg(&mut attachment).await;
    assert_eq!(q_done.value()["id"], 16);
    assert_eq!(q_done.value()["result"]["stopReason"], "end_turn");

    // Variant 11 (R2 — reconstructed-forwarder restart recovery control):
    // Use a file-backed SQLite store, persist deferred hooks on Pass 1 behind a >256-record
    // backlog, drop ALL in-memory store/completion/publisher/attachment state to simulate a
    // daemon restart, reconstruct fresh instances against the same DB + bridge_dir, and prove
    // Pass 2 replays deferred Prompt R after record #257 without false completion and completes
    // cleanly on Prompt R's own Stop.
    let restart_db = root.join("restart_recovery.db");
    let restart_session = unique_session("headed_acp_claude_restart");
    let restart_paths = ClaudeNativeBridgePaths::new(&root, &restart_session);
    std::fs::create_dir_all(&restart_paths.bridge_dir).unwrap();
    let restart_transcript = root.join("restart_transcript.jsonl");
    std::fs::write(&restart_transcript, "").unwrap();
    let restart_native = "claude-restart-native";
    let t_r_hook = u64::try_from(nexus_common::now()).unwrap() + 1_000;
    {
        let store1 = Arc::new(Store::open(&restart_db.to_string_lossy()).await.unwrap());
        store1.migrate().await.unwrap();
        ClaudeRuntimeStateRepo::new(&store1)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: restart_session.clone(),
                bridge_dir: restart_paths.bridge_dir.clone(),
                claude_session_id: Some(restart_native.to_string()),
                launch_cwd: root.clone(),
                transcript_path: Some(restart_transcript.clone()),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();
        for idx in 0..256_u64 {
            append_line(
                &restart_transcript,
                json!({
                    "type": "system",
                    "subtype": "turn_duration",
                    "sessionId": restart_native,
                    "timestamp": rfc3339_utc_ms(t_r_hook - 600 + idx),
                    "durationMs": 1
                }),
            );
        }
        append_line(
            &restart_transcript,
            json!({
                "type": "assistant",
                "sessionId": restart_native,
                "timestamp": rfc3339_utc_ms(t_r_hook - 100),
                "message": {
                    "id": "msg_turn_prior_behind_restart",
                    "role": "assistant",
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": "answer behind restart"}]
                }
            }),
        );
        append_line(
            &restart_transcript,
            json!({
                "type": "user",
                "sessionId": restart_native,
                "timestamp": rfc3339_utc_ms(t_r_hook + 60_000),
                "message": {
                    "role": "user",
                    "content": "restart recovery prompt"
                }
            }),
        );
        append_line(
            &restart_paths.hook_log_path,
            json!({
                "event": "UserPromptSubmit",
                "at": t_r_hook,
                "payload": {
                    "hook_event_name": "UserPromptSubmit",
                    "session_id": restart_native,
                    "prompt_id": "p_r_restart",
                    "prompt": "restart recovery prompt"
                }
            }),
        );
        let pub1 = GatewayStreamPublisher::new(64);
        let sink1 = Arc::new(PublisherSink {
            publisher: pub1,
            next_event_id: AtomicI64::new(1),
        });
        let comp1 = Arc::new(ClaudeTurnCompletion::new(
            Some(restart_native.to_string()),
            Some(restart_paths.hook_log_path.clone()),
        ));
        forward_once_with_observations(
            store1.clone(),
            restart_session.clone(),
            restart_paths.clone(),
            sink1,
            None,
            Some(comp1 as Arc<dyn ClaudeHookObservationSink>),
        )
        .await
        .unwrap();
        let saved_state = ClaudeRuntimeStateRepo::new(&store1)
            .find_by_runtime_id(&restart_session)
            .await
            .unwrap()
            .expect("persisted restart runtime state");
        assert!(
            saved_state.hook_cursor > 0,
            "Pass 1 must commit hook_cursor after saving deferred_hooks.json"
        );
        assert!(
            restart_paths
                .bridge_dir
                .join("deferred_hooks.json")
                .is_file(),
            "deferred_hooks.json must be on disk before simulated restart"
        );
    }

    // Reconstruct ALL state from disk (fresh Store, publisher, completion, ACP attachment).
    let store2 = Arc::new(Store::open(&restart_db.to_string_lossy()).await.unwrap());
    let pub2 = GatewayStreamPublisher::new(64);
    let sink2 = Arc::new(PublisherSink {
        publisher: pub2.clone(),
        next_event_id: AtomicI64::new(100),
    });
    // Pass `hook_log: None` so the freshly reconstructed completion tracker starts at offset 0
    // and can observe pre-restart hooks replayed from `hooks.jsonl` via `deferred_hooks.json`.
    let comp2 = Arc::new(ClaudeTurnCompletion::new(
        Some(restart_native.to_string()),
        None,
    ));
    let port2 = Arc::new(RealClaudeCompletionPort {
        completion: comp2.clone(),
        registrations: Mutex::new(Vec::new()),
    });
    let target2 = AcpSessionTarget {
        agent_id: AgentId("a_claude_restart".into()),
        runtime_id: restart_session.clone(),
        session_id: restart_session.clone(),
        conversation_id: None,
    };
    let mut attachment2 = headed_acp::attach(
        port2,
        &target2,
        HeadedUpdateSource::from_publisher(&pub2, &restart_session.0),
    )
    .unwrap();
    attachment2
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":101,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"restart recovery prompt"}]}}"#,
        ))
        .await
        .unwrap();
    let rec101 = recv_msg(&mut attachment2).await;
    assert_eq!(rec101.value()["params"]["stage"], "terminal_received");

    forward_once_with_observations(
        store2.clone(),
        restart_session.clone(),
        restart_paths.clone(),
        sink2.clone(),
        None,
        Some(comp2.clone() as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let r1 = recv_msg(&mut attachment2).await;
    let r2 = recv_msg(&mut attachment2).await;
    assert!(
        [r1.value(), r2.value()].iter().any(|v| {
            v["method"] == "session/update"
                && v["params"]["update"]["content"]["text"] == "answer behind restart"
        }),
        "reconstructed forwarder must emit record #257 prior answer first: {:?}, {:?}",
        r1.value(),
        r2.value()
    );
    assert!(
        [r1.value(), r2.value()].iter().any(|v| {
            v["method"] == "_nexus/session/reception"
                && v["params"]["stage"] == "api_accepted"
                && v["params"]["requestId"] == 101
        }),
        "reconstructed forwarder must replay deferred Prompt R from hooks.jsonl: {:?}, {:?}",
        r1.value(),
        r2.value()
    );
    assert!(
        !restart_paths
            .bridge_dir
            .join("deferred_hooks.json")
            .exists(),
        "reconstructed forwarder must clear deferred_hooks.json after replay"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment2.recv())
            .await
            .is_err(),
        "record #257 old fallback TurnEnd must NOT falsely complete reconstructed Prompt R"
    );

    append_line(
        &restart_paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hook_event_name": "Stop",
                "session_id": restart_native,
                "prompt_id": "p_r_restart"
            }
        }),
    );
    forward_once_with_observations(
        store2,
        restart_session,
        restart_paths,
        sink2,
        None,
        Some(comp2 as Arc<dyn ClaudeHookObservationSink>),
    )
    .await
    .unwrap();
    let r_done = recv_msg(&mut attachment2).await;
    assert_eq!(r_done.value()["id"], 101);
    assert_eq!(r_done.value()["result"]["stopReason"], "end_turn");

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn mid_turn_prompts_reusing_prompt_id_emit_distinct_client_message_ids() {
    // Live T-141 Gap 3B repro: Claude reuses the active turn's prompt_id on mid-turn queued
    // UserPromptSubmit hooks. Each distinct hook record must receive a distinct clientMessageId
    // while preserving the raw promptId so downstream dedupers do not drop real prompts.
    let root = temp_dir("t141-prompt-id-collision");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_t141_collision".into());
    let paths = ClaudeNativeBridgePaths::new(&root, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript, "").unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("claude-collision".into()),
            launch_cwd: root.clone(),
            transcript_path: Some(transcript),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    use serde_json::json;

    let hooks_body = format!(
        "{}\n{}\n",
        json!({
            "event": "UserPromptSubmit",
            "at": 1_796_715_807_884u64,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "claude-collision",
                "prompt_id": "ec9a48b9-1fce-4b77-902a-e1cf2fbd38a9",
                "prompt": "first prompt in turn"
            }
        }),
        json!({
            "event": "UserPromptSubmit",
            "at": 1_796_715_828_551u64,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "claude-collision",
                "prompt_id": "ec9a48b9-1fce-4b77-902a-e1cf2fbd38a9",
                "prompt": "second distinct prompt sharing prompt_id"
            }
        }),
    );
    std::fs::write(&paths.hook_log_path, hooks_body).unwrap();

    let sink = Arc::new(CaptureSink::default());
    forward_once_with_observations(store, session, paths, sink.clone(), None, None)
        .await
        .unwrap();

    let user_inputs: Vec<(String, String, String)> = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => Some((
                data["text"].as_str().unwrap().to_string(),
                data["promptId"].as_str().unwrap().to_string(),
                data["clientMessageId"].as_str().unwrap().to_string(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(user_inputs.len(), 2, "expected both prompts: {user_inputs:?}");
    assert_eq!(user_inputs[0].1, "ec9a48b9-1fce-4b77-902a-e1cf2fbd38a9");
    assert_eq!(user_inputs[1].1, "ec9a48b9-1fce-4b77-902a-e1cf2fbd38a9");
    assert_ne!(
        user_inputs[0].2, user_inputs[1].2,
        "distinct prompts reusing Claude's prompt_id must not collide on clientMessageId: {user_inputs:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}
