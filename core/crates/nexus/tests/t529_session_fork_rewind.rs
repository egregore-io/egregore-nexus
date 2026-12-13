//! T-529 integration tests: `session/fork`, `_nexus/session/fork`, `_nexus/session/rewind`,
//! per-harness capability flags, and non-destructive original session preservation.

use std::sync::Arc;

use nexus::daemon::{dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::history_ops::{NEXUS_SESSION_FORK, NEXUS_SESSION_REWIND, SESSION_FORK};
use nexus_contracts::{codes, Caller, Request, RequestId, SessionId, Tier};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::json;

struct HistoryTestFixture {
    backend: String,
    native_session_id: Option<String>,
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
        _: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        Err(nexus_contracts::ContractError {
            code: codes::METHOD_NOT_FOUND,
            message: format!("stub adapter does not handle {method}"),
        }
        .into())
    }
}

async fn setup(
    agent_id: &str,
    session_id: &str,
    harness: &str,
    transport: &str,
    backend: &str,
    native_session_id: Option<&str>,
) -> (AppState, Arc<Store>, Caller) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::wire(store.clone(), &Config::default());
    state.agent = Arc::new(HistoryTestFixture {
        backend: backend.to_string(),
        native_session_id: native_session_id.map(str::to_string),
    });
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

fn rpc(method: &str, params: serde_json::Value) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(params),
    }
}

#[tokio::test]
async fn claude_fork_and_rewind_create_new_sessions_and_preserve_original() {
    let (state, store, caller) = setup(
        "a_claude",
        "s_claude",
        "claude",
        "pty",
        "headed",
        Some("claude-native-orig"),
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

    // 2. Standard ACP `session/fork` creates a new session and leaves original untouched.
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
                    "messageId": "m_1",
                    "messageOrdinal": 1
                }
            }),
        ),
    )
    .await;
    let fork_res = fork.result.expect("session/fork ok");
    let forked_sid = fork_res["sessionId"].as_str().unwrap();
    assert_ne!(forked_sid, "s_claude");
    assert_eq!(fork_res["parentSessionId"], "s_claude");
    assert_eq!(fork_res["forkKind"], "fork");
    assert_eq!(fork_res["originalPreserved"], true);
    assert_eq!(fork_res["inPlace"], false);

    // 3. `_nexus/session/rewind` ALSO forks (nothing is deleted; original remains intact).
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
    assert_ne!(rewound_sid, "s_claude");
    assert_ne!(rewound_sid, forked_sid);
    assert_eq!(rewind_res["parentSessionId"], "s_claude");
    assert_eq!(rewind_res["forkKind"], "rewind");
    assert_eq!(rewind_res["originalPreserved"], true);
    assert_eq!(rewind_res["inPlace"], false);

    // Original session row + runtime remain intact and resumable.
    let orig = Sessions::new(&store)
        .find_by_session_id(&SessionId("s_claude".into()))
        .await
        .unwrap()
        .expect("original session still exists");
    assert_eq!(orig.harness_session_id.as_deref(), Some("claude-native-orig"));
    let forked_row = Sessions::new(&store)
        .find_by_session_id(&SessionId(forked_sid.into()))
        .await
        .unwrap()
        .expect("forked session persisted");
    assert_eq!(forked_row.agent.as_deref(), Some("claude"));
    let rewound_row = Sessions::new(&store)
        .find_by_session_id(&SessionId(rewound_sid.into()))
        .await
        .unwrap()
        .expect("rewound fork session persisted");
    assert_eq!(rewound_row.agent.as_deref(), Some("claude"));
}

#[tokio::test]
async fn agy_headed_disables_fork_with_explicit_reason_and_allows_in_place_rewind() {
    let (state, _store, caller) = setup(
        "a_agy",
        "s_agy",
        "agy",
        "pty",
        "headed",
        Some("agy-conv-1"),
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
    assert!(st["historyCapabilities"]["forkReason"]
        .as_str()
        .unwrap()
        .contains("Antigravity"));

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
                "params": { "sessionId": "s_agy", "messageId": "m_2" }
            }),
        ),
    )
    .await
    .result
    .expect("agy headed rewind succeeds");
    assert_eq!(rewind_ok["inPlace"], true);
    assert_eq!(rewind_ok["originalPreserved"], true);
}

#[tokio::test]
async fn unsupported_harness_rejects_both_fork_and_rewind_cleanly() {
    let (state, _store, caller) =
        setup("a_hermes", "s_hermes", "hermes", "acp", "acp", None).await;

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
