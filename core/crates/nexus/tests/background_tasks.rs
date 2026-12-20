//! T-1698: Per-harness background-task capabilities, `_nexus/session/background_task`,
//! `_nexus/session/background_tasks/list`, and fail-closed foreground/stop controls across
//! Claude Code, Antigravity (`agy`), Codex, OpenCode, Hermes, and Pi.

use std::sync::{Arc, Mutex};

use nexus::daemon::services::acp_session::{CallRequest, StateRequest};
use nexus::daemon::subagents::{HarnessSubagentSink, SubagentSourceSink};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::background_ops::{
    BackgroundTaskCapabilities, NEXUS_SESSION_BACKGROUND_TASK,
    NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND, NEXUS_SESSION_BACKGROUND_TASKS_LIST,
    NEXUS_SESSION_BACKGROUND_TASKS_STOP,
};
use nexus_contracts::{
    codes, AgentTurnExecutionPort, Caller, Locality, NexusBatch, PortResult, RemoveRequest,
    RemoveResponse, RpcError, RuntimeSubagentKind, RuntimeSubagentSummary, SessionId, SpawnRequest,
    SpawnResponse, Tier,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
};
use nexus_store::Store;
use serde_json::{json, Value};

#[derive(Default)]
struct RecordingAgent {
    backend: String,
    calls: Mutex<Vec<(String, String, Value)>>,
    next_response: Mutex<Option<Value>>,
}

impl RecordingAgent {
    fn new(backend: &str) -> Self {
        Self {
            backend: backend.to_string(),
            calls: Mutex::new(Vec::new()),
            next_response: Mutex::new(Some(json!({ "outcome": "sent" }))),
        }
    }

    fn calls(&self) -> Vec<(String, String, Value)> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for RecordingAgent {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("must not launch")
    }

    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("must not remove")
    }

    async fn acp_state(&self, _session: &SessionId) -> PortResult<Value> {
        Ok(json!({
            "backend": self.backend,
            "revision": 1,
            "initialize": null,
            "session": null,
            "methods": [],
        }))
    }

    async fn acp_call(
        &self,
        session: &SessionId,
        method: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        self.calls
            .lock()
            .unwrap()
            .push((session.0.clone(), method.to_string(), params));
        Ok(self
            .next_response
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| json!({ "outcome": "sent" })))
    }
}

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "demo".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

async fn setup_bound_session(
    harness: &str,
    transport: &str,
    acp_backend: &str,
) -> (AppState, Arc<RecordingAgent>, String, String) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::wire(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let agent_id = format!("a_{harness}_{transport}");
    let session_id = format!("s_{harness}_{transport}");
    let recording = Arc::new(RecordingAgent::new(acp_backend));
    state.agent = recording.clone();

    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.clone(),
            project: "demo".into(),
            name: Some(format!("{harness}-{transport}")),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId(session_id.clone()),
            name: Some(format!("{harness}-{transport}")),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(format!("key-{harness}-{transport}")),
            cwd: None,
            project: "demo".into(),
            transport: Some(transport.into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId(session_id.clone()), &agent_id)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session_id.clone(),
            agent_id: agent_id.clone(),
            harness: harness.into(),
            cwd: None,
            transport: Some(transport.into()),
            presence: Some("busy".into()),
            active: true,
        })
        .await
        .unwrap();

    (state, recording, agent_id, session_id)
}

#[tokio::test]
async fn state_advertises_background_capabilities_honestly_per_harness_and_mode() {
    let cases = [
        ("claude", "pty", "headed", true, true),
        ("claude", "acp", "acp", false, true),
        ("agy", "pty", "headed", true, true),
        ("agy", "acp", "acp", false, true),
        ("codex", "codex-appserver", "headed", false, true),
        ("codex", "pty", "headed", false, true),
        ("opencode", "pty", "headed", false, true),
        ("opencode", "acp", "acp", false, true),
        ("hermes", "pty", "headed", false, true),
        ("hermes", "acp", "acp", false, true),
        ("pi", "pty", "headed", false, false),
    ];

    let caller = local_operator();
    for (harness, transport, backend, expect_bg, expect_list) in cases {
        let (state, _, agent_id, session_id) =
            setup_bound_session(harness, transport, backend).await;
        let payload = state
            .acp_session_state(
                &caller,
                StateRequest {
                    agent_id,
                    expected_session_id: session_id,
                },
            )
            .await
            .unwrap();

        let caps: BackgroundTaskCapabilities =
            serde_json::from_value(payload["backgroundCapabilities"].clone()).unwrap();
        assert_eq!(
            caps.can_background, expect_bg,
            "{harness}/{transport} canBackground mismatch"
        );
        assert_eq!(
            caps.can_list, expect_list,
            "{harness}/{transport} canList mismatch"
        );
        assert!(!caps.can_foreground, "{harness}/{transport}");
        assert!(!caps.can_stop, "{harness}/{transport}");

        let methods: Vec<&str> = payload["methods"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(
            methods.contains(&NEXUS_SESSION_BACKGROUND_TASK),
            expect_bg,
            "{harness}/{transport} methods={methods:?}"
        );
        assert_eq!(
            methods.contains(&NEXUS_SESSION_BACKGROUND_TASKS_LIST),
            expect_list,
            "{harness}/{transport} methods={methods:?}"
        );
        assert!(!methods.contains(&NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND));
        assert!(!methods.contains(&NEXUS_SESSION_BACKGROUND_TASKS_STOP));
    }
}

#[tokio::test]
async fn background_task_dispatches_on_headed_claude_and_agy_and_fails_closed_elsewhere() {
    let caller = local_operator();

    // Supported: headed claude + headed agy dispatch to native adapter.
    for harness in ["claude", "agy"] {
        let (state, recording, agent_id, session_id) =
            setup_bound_session(harness, "pty", "headed").await;
        let res = state
            .acp_session_call(
                &caller,
                CallRequest {
                    agent_id,
                    expected_session_id: session_id.clone(),
                    method: NEXUS_SESSION_BACKGROUND_TASK.into(),
                    params: json!({
                        "sessionId": session_id,
                        "toolCallId": "tc_long_cmd"
                    }),
                },
            )
            .await
            .unwrap();
        assert_eq!(res["outcome"], "sent");
        let calls = recording.calls();
        assert_eq!(calls.len(), 1, "{harness} must dispatch once");
        assert_eq!(calls[0].1, NEXUS_SESSION_BACKGROUND_TASK);
    }

    // Unsupported: headless claude/agy + codex/opencode/hermes fail closed without calling adapter.
    for (harness, transport, backend) in [
        ("claude", "acp", "acp"),
        ("agy", "acp", "acp"),
        ("codex", "codex-appserver", "headed"),
        ("opencode", "acp", "acp"),
        ("hermes", "pty", "headed"),
    ] {
        let (state, recording, agent_id, session_id) =
            setup_bound_session(harness, transport, backend).await;
        let err = state
            .acp_session_call(
                &caller,
                CallRequest {
                    agent_id,
                    expected_session_id: session_id.clone(),
                    method: NEXUS_SESSION_BACKGROUND_TASK.into(),
                    params: json!({ "sessionId": session_id }),
                },
            )
            .await
            .expect_err("unsupported harness must fail closed");
        assert_eq!(err.code, codes::METHOD_NOT_FOUND, "{harness}/{transport}");
        assert!(
            recording.calls().is_empty(),
            "{harness}/{transport} must not invoke adapter"
        );
    }
}

#[tokio::test]
async fn background_tasks_list_returns_live_tasks_and_foreground_stop_fail_closed() {
    let caller = local_operator();
    let (state, recording, agent_id, session_id) =
        setup_bound_session("claude", "pty", "headed").await;

    let bg_sink = HarnessSubagentSink::background_process(state.subagents.clone(), "claude_hook");
    bg_sink.upsert_live(
        &session_id,
        Some(&agent_id),
        RuntimeSubagentSummary {
            id: "bg_shell_1".into(),
            who: "Bash".into(),
            kind: RuntimeSubagentKind::BackgroundProcess,
            task: Some("cargo test --workspace".into()),
            started_at: 1_700_000_001_000,
            model: None,
            live: true,
        },
    );

    let list = state
        .acp_session_call(
            &caller,
            CallRequest {
                agent_id: agent_id.clone(),
                expected_session_id: session_id.clone(),
                method: NEXUS_SESSION_BACKGROUND_TASKS_LIST.into(),
                params: json!({ "sessionId": session_id }),
            },
        )
        .await
        .unwrap();
    let tasks = list["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["id"], "bg_shell_1");
    assert_eq!(tasks[0]["kind"], "background_process");
    assert_eq!(tasks[0]["live"], true);
    assert_eq!(list["capabilities"]["canBackground"], true);
    assert_eq!(list["capabilities"]["canForeground"], false);
    assert_eq!(list["capabilities"]["canStop"], false);

    // Foreground and stop fail closed when unsupported; empty taskId fails INVALID_PARAMS.
    for method in [
        NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND,
        NEXUS_SESSION_BACKGROUND_TASKS_STOP,
    ] {
        let bad = state
            .acp_session_call(
                &caller,
                CallRequest {
                    agent_id: agent_id.clone(),
                    expected_session_id: session_id.clone(),
                    method: method.into(),
                    params: json!({ "sessionId": session_id, "taskId": "   " }),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(bad.code, codes::INVALID_PARAMS);

        let unsupported = state
            .acp_session_call(
                &caller,
                CallRequest {
                    agent_id: agent_id.clone(),
                    expected_session_id: session_id.clone(),
                    method: method.into(),
                    params: json!({ "sessionId": session_id, "taskId": "bg_shell_1" }),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(unsupported.code, codes::METHOD_NOT_FOUND);
    }
    assert!(recording.calls().is_empty());
}
