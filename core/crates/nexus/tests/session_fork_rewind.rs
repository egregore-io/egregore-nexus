//! T-529 integration tests: `session/fork`, `_nexus/session/fork`, `_nexus/session/rewind`,
//! per-harness capability flags, fail-closed native fork enforcement, real Codex app-server
//! `thread/fork` wiring through `RoutingTurnExec`, real Claude JSONL truncation, and headed
//! Antigravity rewind driver invocation.

#![cfg(unix)]

use std::sync::{Arc, Mutex};

use futures::{SinkExt, StreamExt};
use nexus::daemon::pty_transport::PtyTransport;
use nexus::daemon::routing_turn_exec::RoutingTurnExec;
use nexus::daemon::{dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::history_ops::{NEXUS_SESSION_FORK, NEXUS_SESSION_REWIND, SESSION_FORK};
use nexus_contracts::{codes, Caller, Request, RequestId, SessionId, Tier};
use nexus_harness_codex::app_server::CodexAppServerClient;
use nexus_harness_codex::CodexAppServerTransport;
use nexus_store::repos::{
    AgentRuntimes, Agents, Metadata, MetadataEntity, NewAgent, NewAgentRuntime, NewSession,
    Sessions,
};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::net::UnixListener;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

struct HistoryTestFixture {
    backend: String,
    native_session_id: Option<String>,
    rewind_result: Mutex<Option<Result<Value, nexus_contracts::RpcError>>>,
    calls: Mutex<Vec<(String, Value)>>,
}

impl HistoryTestFixture {
    fn failing(backend: &str, native_session_id: Option<&str>) -> Self {
        Self {
            backend: backend.to_string(),
            native_session_id: native_session_id.map(str::to_string),
            rewind_result: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn with_rewind_result(
        backend: &str,
        native_session_id: Option<&str>,
        result: Result<Value, nexus_contracts::RpcError>,
    ) -> Self {
        Self {
            backend: backend.to_string(),
            native_session_id: native_session_id.map(str::to_string),
            rewind_result: Mutex::new(Some(result)),
            calls: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait::async_trait]
impl nexus_contracts::AgentTurnExecutionPort for HistoryTestFixture {
    async fn inject_turn(
        &self,
        _: &SessionId,
        _: &nexus_contracts::NexusBatch,
    ) -> nexus_contracts::PortResult<()> {
        panic!("history ops must not inject prompts")
    }
    async fn launch(
        &self,
        _: nexus_contracts::SpawnRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::SpawnResponse> {
        panic!("history ops must not launch")
    }
    async fn remove(
        &self,
        _: nexus_contracts::RemoveRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::RemoveResponse> {
        panic!("history ops must not remove")
    }
    async fn acp_state(&self, _: &SessionId) -> nexus_contracts::PortResult<serde_json::Value> {
        Ok(json!({
            "backend": self.backend,
            "revision": 3,
            "initialize": { "_meta": { "test": true } },
            "session": { "sessionId": "native-orig-1", "configOptions": [] },
            "nativeSessionId": self.native_session_id,
            "methods": ["session/cancel"]
        }))
    }
    async fn acp_call(
        &self,
        _: &SessionId,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        self.calls
            .lock()
            .unwrap()
            .push((method.to_string(), params));
        if method == NEXUS_SESSION_REWIND {
            if let Some(res) = self.rewind_result.lock().unwrap().clone() {
                return res;
            }
        }
        Err(nexus_contracts::ContractError {
            code: codes::METHOD_NOT_FOUND,
            message: format!("stub adapter does not handle {method}"),
        }
        .into())
    }
}

async fn setup_with_port(
    agent_id: &str,
    session_id: &str,
    harness: &str,
    transport: &str,
    native_session_id: Option<&str>,
    port: Arc<dyn nexus_contracts::AgentTurnExecutionPort>,
) -> (AppState, Arc<Store>, Caller) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::wire(store.clone(), &Config::default());
    state.agent = port;
    state.wait_for_runtime_identity_ready().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "demo".into(),
            name: Some(format!("agent-{harness}")),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(format!("agent-{harness}")),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: native_session_id.map(str::to_string),
            client_key: Some(format!("ck-{session_id}")),
            cwd: Some("/tmp/work".into()),
            project: "demo".into(),
            transport: Some(transport.into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId(session_id.into()), agent_id)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: harness.into(),
            cwd: Some("/tmp/work".into()),
            transport: Some(transport.into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    let caller = Caller {
        agent_id: None,
        session: SessionId("operator".into()),
        name: "operator".into(),
        project: "demo".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    (state, store, caller)
}

async fn setup(
    agent_id: &str,
    session_id: &str,
    harness: &str,
    transport: &str,
    backend: &str,
    native_session_id: Option<&str>,
) -> (AppState, Arc<Store>, Caller) {
    setup_with_port(
        agent_id,
        session_id,
        harness,
        transport,
        native_session_id,
        Arc::new(HistoryTestFixture::failing(backend, native_session_id)),
    )
    .await
}

fn rpc(method: &str, params: serde_json::Value) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(params),
    }
}

struct EnvGuard {
    key: &'static str,
    prev: Option<String>,
}

impl EnvGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let prev = std::env::var(key).ok();
        std::env::set_var(key, value);
        Self { key, prev }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        if let Some(prev) = &self.prev {
            std::env::set_var(self.key, prev);
        } else {
            std::env::remove_var(self.key);
        }
    }
}

static CLAUDE_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn claude_fork_and_rewind_truncate_real_jsonl_and_preserve_original() {
    let _env_lock = CLAUDE_ENV_LOCK.lock().await;
    let tmp_root = std::env::temp_dir().join(format!("t529-claude-it-{}", Uuid::new_v4()));
    let proj_dir = tmp_root.join("projects").join("-tmp-work");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let orig_native = format!("claude-orig-{}", Uuid::new_v4());
    let orig_jsonl = proj_dir.join(format!("{orig_native}.jsonl"));
    let orig_content = [
        format!(r#"{{"type":"user","uuid":"u1","sessionId":"{orig_native}","message":{{"role":"user","content":"turn one"}}}}"#),
        format!(r#"{{"type":"assistant","uuid":"a1","sessionId":"{orig_native}","message":{{"role":"assistant","content":"reply one"}}}}"#),
        format!(r#"{{"type":"user","uuid":"u2","sessionId":"{orig_native}","message":{{"role":"user","content":"turn two"}}}}"#),
        format!(r#"{{"type":"assistant","uuid":"a2","sessionId":"{orig_native}","message":{{"role":"assistant","content":"reply two"}}}}"#),
    ]
    .join("\n")
        + "\n";
    std::fs::write(&orig_jsonl, &orig_content).unwrap();
    let _guard = EnvGuard::set("CLAUDE_CONFIG_DIR", tmp_root.to_str().unwrap());

    let (state, store, caller) = setup(
        "a_claude",
        "s_claude",
        "claude",
        "pty",
        "headed",
        Some(&orig_native),
    )
    .await;

    // 1. State advertises historyCapabilities and methods.
    let st = dispatch(
        &state,
        Some(caller.clone()),
        rpc(
            "agent.acp.state",
            json!({"agentId": "a_claude", "expectedSessionId": "s_claude"}),
        ),
    )
    .await;
    let st_res = st.result.expect("acp state ok");
    assert_eq!(st_res["historyCapabilities"]["canFork"], true);
    assert_eq!(st_res["historyCapabilities"]["canRewind"], true);
    let methods: Vec<&str> = st_res["methods"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(methods.contains(&SESSION_FORK));
    assert!(methods.contains(&NEXUS_SESSION_FORK));
    assert!(methods.contains(&NEXUS_SESSION_REWIND));

    // 2. Standard ACP `session/fork` with nativeMessageId truncates JSONL through a1.
    let fork = dispatch(
        &state,
        Some(caller.clone()),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_claude",
                "expectedSessionId": "s_claude",
                "method": SESSION_FORK,
                "params": {
                    "sessionId": "s_claude",
                    "messageId": "a1",
                    "nativeMessageId": "a1",
                    "messageOrdinal": 1
                }
            }),
        ),
    )
    .await;
    let fork_res = fork.result.expect("session/fork ok");
    let forked_sid = fork_res["sessionId"].as_str().unwrap();
    let forked_native = fork_res["nativeSessionId"].as_str().unwrap();
    assert_ne!(forked_sid, "s_claude");
    assert_ne!(forked_native, orig_native);
    assert_eq!(fork_res["parentSessionId"], "s_claude");
    assert_eq!(fork_res["forkKind"], "fork");
    assert_eq!(fork_res["originalPreserved"], true);
    assert_eq!(fork_res["inPlace"], false);

    let forked_jsonl = proj_dir.join(format!("{forked_native}.jsonl"));
    assert!(
        forked_jsonl.is_file(),
        "forked Claude JSONL must exist on disk"
    );
    let forked_lines: Vec<Value> = std::fs::read_to_string(&forked_jsonl)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        forked_lines.len(),
        2,
        "must truncate strictly at a1, not copy all 4 lines"
    );
    assert_eq!(forked_lines[0]["uuid"], "u1");
    assert_eq!(forked_lines[1]["uuid"], "a1");
    assert_eq!(forked_lines[1]["sessionId"], forked_native);

    // 3. `_nexus/session/rewind` ALSO forks cleanly (and truncates by messageOrdinal if nativeMessageId omitted).
    let rewind = dispatch(
        &state,
        Some(caller.clone()),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_claude",
                "expectedSessionId": "s_claude",
                "method": NEXUS_SESSION_REWIND,
                "params": {
                    "sessionId": "s_claude",
                    "messageId": "m_1",
                    "messageOrdinal": 1,
                    "contextOnly": true
                }
            }),
        ),
    )
    .await;
    let rewind_res = rewind.result.expect("rewind ok");
    let rewound_sid = rewind_res["sessionId"].as_str().unwrap();
    let rewound_native = rewind_res["nativeSessionId"].as_str().unwrap();
    assert_ne!(rewound_sid, "s_claude");
    assert_ne!(rewound_sid, forked_sid);
    let rewound_lines: Vec<Value> =
        std::fs::read_to_string(proj_dir.join(format!("{rewound_native}.jsonl")))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
    assert_eq!(rewound_lines.len(), 2);

    // Original JSONL and DB row remain completely untouched.
    assert_eq!(std::fs::read_to_string(&orig_jsonl).unwrap(), orig_content);
    let orig = Sessions::new(&store)
        .find_by_session_id(&SessionId("s_claude".into()))
        .await
        .unwrap()
        .expect("original session still exists");
    assert_eq!(
        orig.harness_session_id.as_deref(),
        Some(orig_native.as_str())
    );
    let forked_row = Sessions::new(&store)
        .find_by_session_id(&SessionId(forked_sid.into()))
        .await
        .unwrap()
        .expect("forked session persisted");
    assert_eq!(
        forked_row.harness_session_id.as_deref(),
        Some(forked_native)
    );

    let _ = std::fs::remove_dir_all(&tmp_root);
}

#[tokio::test]
async fn native_fork_fails_closed_without_fabricating_ids_or_orphan_sessions() {
    let _env_lock = CLAUDE_ENV_LOCK.lock().await;
    let empty_claude_dir = std::env::temp_dir().join(format!("t529-empty-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&empty_claude_dir).unwrap();
    let _guard = EnvGuard::set("CLAUDE_CONFIG_DIR", empty_claude_dir.to_str().unwrap());

    for (harness, transport, backend, native_id) in [
        ("claude", "pty", "headed", "missing-claude-jsonl"),
        ("codex", "codex-appserver", "headed", "thr_orig_missing"),
        ("opencode", "acp", "acp", "ses_orig_missing"),
    ] {
        let aid = format!("a_{harness}_fail");
        let sid = format!("s_{harness}_fail");
        let (state, store, caller) =
            setup(&aid, &sid, harness, transport, backend, Some(native_id)).await;

        let resp = dispatch(
            &state,
            Some(caller.clone()),
            rpc(
                "agent.acp.call",
                json!({
                    "agentId": aid,
                    "expectedSessionId": sid,
                    "method": SESSION_FORK,
                    "params": {
                        "sessionId": sid,
                        "nativeMessageId": "m_1",
                        "nativeTurnId": "turn_1"
                    }
                }),
            ),
        )
        .await;
        assert!(
            resp.error.is_some(),
            "{harness} must fail closed when native fork cannot execute"
        );
        // No orphan agent or session rows were created.
        let all_sessions = Sessions::new(&store).list_all().await.unwrap();
        assert_eq!(
            all_sessions.len(),
            1,
            "{harness} failed fork must not persist an orphan session"
        );
    }

    let _ = std::fs::remove_dir_all(&empty_claude_dir);
}

async fn spawn_fake_codex_app_server() -> (std::path::PathBuf, Arc<Mutex<Vec<Value>>>) {
    let sock_path = std::env::temp_dir().join(format!("t529-codex-{}.sock", Uuid::new_v4()));
    let _ = std::fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path).unwrap();
    let recorded = Arc::new(Mutex::new(Vec::<Value>::new()));
    let recorded_clone = recorded.clone();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            if let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await {
                while let Some(Ok(msg)) = ws.next().await {
                    let text = match msg {
                        Message::Text(t) => t,
                        Message::Close(_) => break,
                        _ => continue,
                    };
                    let Ok(req): Result<Value, _> = serde_json::from_str(&text) else {
                        continue;
                    };
                    recorded_clone.lock().unwrap().push(req.clone());
                    let Some(id) = req.get("id").cloned() else {
                        continue;
                    };
                    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                    let resp = match method {
                        "initialize" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "userAgent": "codex-fake/1.0" }
                        }),
                        "thread/fork" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "thread": {
                                    "id": "thr_real_fork_42",
                                    "turns": []
                                }
                            }
                        }),
                        _ => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32601, "message": format!("unsupported {method}") }
                        }),
                    };
                    if ws
                        .send(Message::Text(serde_json::to_string(&resp).unwrap().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    });
    (sock_path, recorded)
}

#[tokio::test]
async fn codex_fork_wires_through_routing_turn_exec_to_codex_app_server_thread_fork() {
    let (sock_path, calls) = spawn_fake_codex_app_server().await;
    let client = Arc::new(
        CodexAppServerClient::connect(&sock_path, "nexus-t529-test")
            .await
            .expect("connect fake codex app-server"),
    );
    let codex_transport = CodexAppServerTransport::new();
    let sid = SessionId("s_codex_real".into());
    codex_transport.bind(sid.clone(), client, "thr_orig_99".into());

    let fallback = Arc::new(HistoryTestFixture::failing("headed", Some("thr_orig_99")));
    let router = Arc::new(RoutingTurnExec::new(
        codex_transport,
        PtyTransport::default(),
        fallback,
    ));

    let (state, store, caller) = setup_with_port(
        "a_codex_real",
        "s_codex_real",
        "codex",
        "codex-appserver",
        Some("thr_orig_99"),
        router,
    )
    .await;

    let fork = dispatch(
        &state,
        Some(caller),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_codex_real",
                "expectedSessionId": "s_codex_real",
                "method": SESSION_FORK,
                "params": {
                    "sessionId": "s_codex_real",
                    "messageId": "m_1",
                    "messageOrdinal": 1,
                    "nativeTurnId": "turn_alpha_1"
                }
            }),
        ),
    )
    .await;
    let res = fork.result.expect("codex thread/fork ok");
    assert_eq!(res["nativeSessionId"], "thr_real_fork_42");
    assert_eq!(res["previousNativeSessionId"], "thr_orig_99");
    assert_eq!(res["originalPreserved"], true);
    assert_eq!(res["inPlace"], false);

    // Verify wire call reached CodexAppServerClient::thread_fork with exact threadId & lastTurnId.
    let recorded = calls.lock().unwrap().clone();
    assert!(
        recorded.iter().any(|c| {
            c.get("method").and_then(Value::as_str) == Some("thread/fork")
                && c.get("params")
                    == Some(&json!({
                        "threadId": "thr_orig_99",
                        "lastTurnId": "turn_alpha_1"
                    }))
        }),
        "expected thread/fork wire call, got: {recorded:?}"
    );

    // Persisted new session points to the real server-returned thread ID; original untouched.
    let forked_sid = res["sessionId"].as_str().unwrap();
    let forked_row = Sessions::new(&store)
        .find_by_session_id(&SessionId(forked_sid.into()))
        .await
        .unwrap()
        .expect("forked codex session persisted");
    assert_eq!(
        forked_row.harness_session_id.as_deref(),
        Some("thr_real_fork_42")
    );
    let orig_row = Sessions::new(&store)
        .find_by_session_id(&SessionId("s_codex_real".into()))
        .await
        .unwrap()
        .expect("original codex session preserved");
    assert_eq!(orig_row.harness_session_id.as_deref(), Some("thr_orig_99"));

    let _ = std::fs::remove_file(&sock_path);
}

#[tokio::test]
async fn agy_headed_rewind_invokes_driver_and_fails_closed_when_driver_refuses() {
    // 1. Failing driver refuses rewind and writes NO lastRewind metadata.
    let failing_port = Arc::new(HistoryTestFixture::with_rewind_result(
        "headed",
        Some("agy-conv-1"),
        Err(nexus_contracts::ContractError {
            code: codes::INVALID_PARAMS,
            message: "Stop the running turn first (Antigravity prompt is not idle)".into(),
        }
        .into()),
    ));
    let (state_fail, store_fail, caller_fail) = setup_with_port(
        "a_agy_fail",
        "s_agy_fail",
        "agy",
        "pty",
        Some("agy-conv-1"),
        failing_port.clone(),
    )
    .await;

    let err = dispatch(
        &state_fail,
        Some(caller_fail),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_agy_fail",
                "expectedSessionId": "s_agy_fail",
                "method": NEXUS_SESSION_REWIND,
                "params": {
                    "sessionId": "s_agy_fail",
                    "messageId": "m_2",
                    "targetPromptText": "hello world",
                    "stepsFromNewest": 1
                }
            }),
        ),
    )
    .await
    .error
    .expect("headed agy rewind must fail closed when ScreenRewindDriver fails");
    assert!(err.message.contains("Stop the running turn first"));
    assert_eq!(failing_port.calls.lock().unwrap().len(), 1);
    let meta = Metadata::new(&store_fail)
        .get("demo", MetadataEntity::Agent, "a_agy_fail")
        .await
        .unwrap();
    assert!(
        meta.metadata.get("lastRewind").is_none(),
        "failed rewind must not record lastRewind metadata"
    );

    // 2. Succeeding driver invokes _nexus/session/rewind with targetPromptText & stepsFromNewest.
    let ok_port = Arc::new(HistoryTestFixture::with_rewind_result(
        "headed",
        Some("agy-conv-1"),
        Ok(json!({ "inPlace": true, "stepsMoved": 1, "conversationOnly": true })),
    ));
    let (state, store, caller) = setup_with_port(
        "a_agy",
        "s_agy",
        "agy",
        "pty",
        Some("agy-conv-1"),
        ok_port.clone(),
    )
    .await;

    let st = dispatch(
        &state,
        Some(caller.clone()),
        rpc(
            "agent.acp.state",
            json!({"agentId": "a_agy", "expectedSessionId": "s_agy"}),
        ),
    )
    .await
    .result
    .unwrap();
    assert_eq!(st["historyCapabilities"]["canFork"], false);
    assert_eq!(st["historyCapabilities"]["canRewind"], true);
    assert_eq!(st["historyCapabilities"]["rewindInPlace"], true);

    let fork_err = dispatch(
        &state,
        Some(caller.clone()),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_agy",
                "expectedSessionId": "s_agy",
                "method": SESSION_FORK,
                "params": { "sessionId": "s_agy" }
            }),
        ),
    )
    .await
    .error
    .expect("agy fork must be rejected with explicit unsupported reason");
    assert_eq!(fork_err.code, codes::METHOD_NOT_FOUND);
    assert!(fork_err.message.contains("Antigravity"));

    let rewind_ok = dispatch(
        &state,
        Some(caller),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_agy",
                "expectedSessionId": "s_agy",
                "method": NEXUS_SESSION_REWIND,
                "params": {
                    "sessionId": "s_agy",
                    "messageId": "m_2",
                    "targetPromptText": "hello world",
                    "stepsFromNewest": 1
                }
            }),
        ),
    )
    .await
    .result
    .expect("agy headed rewind succeeds when driver succeeds");
    assert_eq!(rewind_ok["inPlace"], true);
    assert_eq!(rewind_ok["originalPreserved"], true);

    let calls = ok_port.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, NEXUS_SESSION_REWIND);
    assert_eq!(calls[0].1["targetPromptText"], "hello world");
    assert_eq!(calls[0].1["stepsFromNewest"], 1);

    let meta = Metadata::new(&store)
        .get("demo", MetadataEntity::Agent, "a_agy")
        .await
        .unwrap();
    assert_eq!(meta.metadata["lastRewind"]["inPlace"], true);
    assert_eq!(meta.metadata["lastRewind"]["stepsMoved"], 1);
}

#[tokio::test]
async fn unsupported_harness_rejects_both_fork_and_rewind_cleanly() {
    let (state, _store, caller) = setup("a_hermes", "s_hermes", "hermes", "acp", "acp", None).await;

    for method in [SESSION_FORK, NEXUS_SESSION_FORK, NEXUS_SESSION_REWIND] {
        let err = dispatch(
            &state,
            Some(caller.clone()),
            rpc(
                "agent.acp.call",
                json!({
                    "agentId": "a_hermes",
                    "expectedSessionId": "s_hermes",
                    "method": method,
                    "params": { "sessionId": "s_hermes" }
                }),
            ),
        )
        .await
        .error
        .expect("unsupported harness must reject history call");
        assert_eq!(err.code, codes::METHOD_NOT_FOUND);
    }
}
