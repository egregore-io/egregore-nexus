//! Run the Core configure route against unchanged native bindings and real Store ACLs.
use super::*;
use crate::daemon::{daemon_ipc::handle_request, routing_turn_exec::RoutingTurnExec, AppState};
use crate::local_operator::LOCAL_OPERATOR_SESSION_ID;
use futures::{FutureExt, SinkExt, StreamExt};
use nexus_contracts::{
    AgentId, Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_harness_codex::app_server::CodexAppServerClient;
use nexus_store::repos::{
    AgentAccessGrants, AgentOwner, AgentRuntimes, Agents, NewAgent, NewAgentAccessGrant,
    NewAgentRuntime, NewSession, Sessions,
};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

const TARGET: &str = "a_shutdown";
const SESSION: &str = "s_shutdown";

#[derive(Clone, Copy)]
enum Backend {
    Claude,
    Codex,
}
#[derive(Clone, Copy, PartialEq)]
enum Change {
    Revoke,
    Transfer,
    TransferWithGrant,
    Gone,
    Unavailable,
    Unchanged,
    Replace,
    RevokeReplacement,
    RuntimeSuperseded,
    AfterStage,
    StageCapture,
    SubmitCapture,
    CredentialRevoked,
    KeyRotated,
    KeyIntact,
    Operator,
}

fn fixture_key(session: &SessionId) -> String {
    format!("fixture-key-{}", session.0)
}

async fn register(store: &Store, name: &str, kind: &str) -> Caller {
    let session = SessionId(name.into());
    Sessions::new(store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some(name.into()),
            agent: None,
            kind: kind.into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(fixture_key(&session)),
            cwd: None,
            project: "demo".into(),
            transport: None,
        })
        .await
        .unwrap();
    Caller {
        agent_id: None,
        session,
        name: name.into(),
        project: "demo".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId(LOCAL_OPERATOR_SESSION_ID.into()),
        name: "operator".into(),
        project: "demo".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

async fn register_requesting_agent(store: &Store) -> Caller {
    let mut caller = register(store, "first", "agent").await;
    let id = "a_requester";
    Agents::new(store)
        .create(NewAgent {
            agent_id: id.into(),
            project: caller.project.clone(),
            name: Some(caller.name.clone()),
            default_harness: None,
            role: None,
            tier: None,
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: caller.session.0.clone(),
            agent_id: id.into(),
            harness: "other".into(),
            cwd: None,
            transport: None,
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(&caller.session, id)
        .await
        .unwrap();
    caller.agent_id = Some(AgentId(id.into()));
    caller
}

async fn grant(store: &Store, caller: &Caller) {
    AgentAccessGrants::new(store)
        .grant(NewAgentAccessGrant {
            agent_id: TARGET.into(),
            principal_project: caller.project.clone(),
            principal_name: caller.name.clone(),
            principal_session_id: Some(caller.session.0.clone()),
            principal_agent_id: caller.agent_id.as_ref().map(|id| id.0.clone()),
            role: "co_owner".into(),
            granted_by_name: "owner".into(),
            granted_by_project: "demo".into(),
        })
        .await
        .unwrap();
}
async fn revoke(store: &Store, caller: &Caller) {
    assert!(AgentAccessGrants::new(store)
        .revoke(TARGET, &caller.project, &caller.name)
        .await
        .unwrap());
}
async fn owner(store: &Store, caller: &Caller) {
    Agents::new(store)
        .set_owner(
            TARGET,
            &AgentOwner {
                name: caller.name.clone(),
                project: caller.project.clone(),
                session_id: Some(caller.session.0.clone()),
                agent_id: None,
            },
        )
        .await
        .unwrap();
}
async fn query(
    state: &AppState,
    caller: &Caller,
    method: &str,
    params: Value,
) -> Result<Value, nexus_contracts::RpcError> {
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot".into(),
        request_id: "test".into(),
        caller: Some(DaemonIpcCaller {
            name: Some(caller.name.clone()),
            project: caller.project.clone(),
            session_id: Some(caller.session.0.clone()),
            runtime_id: Some(caller.session.0.clone()),
            agent_id: caller.agent_id.as_ref().map(|id| id.0.clone()),
            client_key: (caller.session.0 != LOCAL_OPERATOR_SESSION_ID)
                .then(|| fixture_key(&caller.session)),
            kind: if caller.agent_id.is_some() {
                Kind::Agent
            } else {
                Kind::Human
            },
            locality: caller.locality,
            tier: caller.tier,
            access: None,
            principal_id: None,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };
    let response = handle_request(state, "boot", request).await;
    match response.error {
        Some(error) => Err(error),
        None => Ok(response.result.unwrap()),
    }
}

async fn queue(
    state: &AppState,
    caller: &Caller,
    model: &str,
) -> Result<Value, nexus_contracts::RpcError> {
    query(
        state,
        caller,
        "agent.acp.call",
        json!({
            "agentId": TARGET, "expectedSessionId": SESSION,
            "method": nexus_contracts::headed_models::QUEUE_MODEL_SWITCH,
            "params": {"sessionId": SESSION, "modelId": model},
        }),
    )
    .await
}

async fn set_fixture_key(store: &Store, session: &SessionId, key: &str) {
    assert_eq!(
        store
            .conn
            .execute(
                "UPDATE sessions SET client_key=?1 WHERE session_id=?2",
                libsql::params![key, session.0.as_str()]
            )
            .await
            .unwrap(),
        1
    );
}

// The peer only records frames and acknowledges them in memory.
async fn codex_peer(
    transport: &CodexAppServerTransport,
    starts: Arc<Mutex<Vec<Value>>>,
) -> Arc<CodexAppServerClient> {
    let (client, peer) = tokio::io::duplex(8192);
    tokio::spawn(async move {
        let mut socket = tokio_tungstenite::accept_async(peer).await.unwrap();
        while let Some(Ok(Message::Text(raw))) = socket.next().await {
            let req: Value = serde_json::from_str(&raw).unwrap();
            let result = match req["method"].as_str().unwrap() {
                "model/list" => {
                    json!({"data":[{"model":"opus","displayName":"opus","supportedReasoningEfforts":[]}],"nextCursor":null})
                }
                "thread/read" => json!({"thread": {"id": "native"}}),
                "turn/start" => {
                    starts.lock().unwrap().push(req["params"].clone());
                    let id = req["id"].to_string();
                    let done = json!({"method":"turn/completed","params":{"threadId":"native","turn":{"id":id,"status":"completed"}}});
                    socket
                        .send(Message::Text(done.to_string().into()))
                        .await
                        .unwrap();
                    json!({"turn":{"id":id}})
                }
                method => panic!("unexpected method {method}"),
            };
            socket
                .send(Message::Text(
                    json!({"id":req["id"], "result":result}).to_string().into(),
                ))
                .await
                .unwrap();
        }
    });
    let client = Arc::new(CodexAppServerClient::from_test_stream(client).await);
    transport.bind(SessionId(SESSION.into()), client.clone(), "native".into());
    client
}

async fn exercise(backend: Backend, change: Change) {
    let mut fixture = ShutdownModelFixture::new(Arc::new(DiscardClaudeDisplay)).await;
    // Fixture inserts synthetic caller sessions directly into `sessions` without session mints.
    fixture
        .state
        .process_identity_policy
        .write()
        .unwrap()
        .enforce_session_mint = false;
    let store = fixture.state.store.clone();
    let session = register(&store, SESSION, "agent").await.session;
    Sessions::new(&store)
        .set_agent_id(&session, TARGET)
        .await
        .unwrap();
    let first = match change {
        Change::CredentialRevoked | Change::KeyRotated | Change::KeyIntact => {
            register_requesting_agent(&store).await
        }
        Change::Operator => operator(),
        _ => register(&store, "first", "human").await,
    };
    let second = register(&store, "second", "human").await;
    let pty = PtyTransport::default();
    let codex = CodexAppServerTransport::new();
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    let starts = Arc::new(Mutex::new(Vec::new()));
    let client = match backend {
        Backend::Codex => Some(codex_peer(&codex, starts.clone()).await),
        Backend::Claude => {
            pty.bind(
                session.clone(),
                Arc::new(ClaudeNativeHarness {
                    completion: completion.clone(),
                    input: terminal.clone(),
                }),
            );
            completion.observe_hooks(&[native_hook("UserPromptSubmit", "busy", 1)], Some(1), true);
            None
        }
    };
    fixture.state.agent = Arc::new(RoutingTurnExec::new(
        codex,
        pty,
        fixture.state.agent.clone(),
    ));
    let state = &fixture.state;
    if matches!(change, Change::Transfer | Change::TransferWithGrant) {
        owner(&store, &first).await;
    } else if change != Change::Operator {
        grant(&store, &first).await;
    }
    queue(state, &first, "opus").await.unwrap();
    assert_eq!(
        queue(state, &second, "opus").await.unwrap_err().code,
        nexus_contracts::codes::UNAUTHORIZED
    );
    if matches!(change, Change::Replace | Change::RevokeReplacement) {
        grant(&store, &second).await;
        queue(state, &second, "opus").await.unwrap();
    }
    let writer = match &client {
        Some(c) => Some(c.hold_writer().await),
        None => None,
    };
    let mut prompt = Box::pin(state.agent.prompt(&session, "next".into()));
    if client.is_some() {
        assert!(futures::poll!(&mut prompt).is_pending());
    }
    let stop = || completion.observe_hooks(&[native_hook("Stop", "busy", 2)], Some(2), true);
    if change == Change::AfterStage {
        stop();
        tokio::time::timeout(Duration::from_secs(2), async {
            while terminal.writes.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(*terminal.writes.lock().unwrap(), ["/model opus"]);
    }
    match change {
        Change::Revoke | Change::Replace | Change::AfterStage => revoke(&store, &first).await,
        Change::RevokeReplacement => revoke(&store, &second).await,
        Change::Transfer => owner(&store, &second).await,
        Change::TransferWithGrant => {
            owner(&store, &second).await;
            grant(&store, &first).await;
        }
        Change::Gone => {
            store
                .conn
                .execute("DELETE FROM sessions WHERE session_id='first'", ())
                .await
                .unwrap();
        }
        Change::RuntimeSuperseded => {
            let sibling = register(&store, "s_sibling_runtime", "agent").await.session;
            Sessions::new(&store)
                .set_agent_id(&sibling, TARGET)
                .await
                .unwrap();
            let runtimes = AgentRuntimes::new(&store);
            runtimes
                .create(NewAgentRuntime {
                    runtime_id: sibling.0.clone(),
                    agent_id: TARGET.into(),
                    harness: "claude".into(),
                    cwd: None,
                    transport: None,
                    presence: Some("online".into()),
                    active: false,
                })
                .await
                .unwrap();
            runtimes.set_active(&sibling.0, true).await.unwrap();
            assert!(
                crate::daemon::services::acp_session::binding(&store, TARGET, &sibling)
                    .await
                    .is_ok()
            );
            assert!(
                completion.is_current(),
                "former PTY must still be locally usable"
            );
        }
        Change::Unavailable => {
            store
                .identity_conn()
                .execute(
                    "ALTER TABLE agent_acl_grants RENAME TO unavailable_grants",
                    (),
                )
                .await
                .unwrap();
        }
        Change::StageCapture | Change::SubmitCapture => {
            let at = if change == Change::StageCapture {
                nexus_pty::SlashCommandStep::Stage
            } else {
                nexus_pty::SlashCommandStep::Submit
            };
            let store = store.clone();
            let first = first.clone();
            *terminal.after_capture.lock().unwrap() = Some((
                at,
                Box::new(move || {
                    revoke(&store, &first)
                        .now_or_never()
                        .expect("embedded Store is synchronous");
                }),
            ));
        }
        Change::CredentialRevoked => {
            let created = query(
                state,
                &operator(),
                "agent.credential.create",
                json!({"agentId": first.agent_id, "scopes": ["runtime:register"]}),
            )
            .await
            .unwrap();
            let revoked = query(
                state,
                &operator(),
                "agent.credential.revoke",
                json!({"credentialId": created["credentialId"]}),
            )
            .await
            .unwrap();
            assert_eq!(revoked["revoked"], true);
        }
        Change::KeyRotated => set_fixture_key(&store, &first.session, "replacement").await,
        Change::Unchanged | Change::KeyIntact | Change::Operator => {}
    }
    let credential_changed = matches!(change, Change::CredentialRevoked | Change::KeyRotated);
    if credential_changed {
        let error = queue(state, &first, "opus").await.unwrap_err();
        assert_eq!(error.code, nexus_contracts::codes::UNAUTHORIZED);
        assert_eq!(
            error.message,
            "daemon IPC caller client key is not registered"
        );
    }
    let allowed = matches!(
        change,
        Change::Unchanged | Change::Replace | Change::KeyIntact | Change::Operator
    );
    if client.is_some() {
        drop(writer);
        prompt.await.unwrap();
        if change == Change::Revoke {
            grant(&store, &first).await;
        }
        if credential_changed {
            set_fixture_key(&store, &first.session, &fixture_key(&first.session)).await;
        }
        state.agent.prompt(&session, "later".into()).await.unwrap();
        let starts = starts.lock().unwrap();
        assert_eq!(starts.len(), 2);
        assert_eq!(starts[0]["model"].as_str(), allowed.then_some("opus"));
        assert!(starts[1].get("model").is_none());
        assert!(starts.iter().all(|p| p.get("effort").is_none()));
    } else {
        if change != Change::AfterStage {
            stop();
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let switch = completion.switch_state().2;
                if !switch["sent"].is_null() || !switch["rejected"].is_null() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let expected = if allowed {
            vec!["/model opus", "\r"]
        } else if matches!(change, Change::AfterStage | Change::SubmitCapture) {
            // Revoked before Enter: the typed command is taken back, never submitted.
            vec!["/model opus", "\x15"]
        } else {
            vec![]
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while terminal.writes.lock().unwrap().len() < expected.len() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(*terminal.writes.lock().unwrap(), expected);
        if change == Change::Revoke {
            grant(&store, &first).await;
        }
        if credential_changed {
            set_fixture_key(&store, &first.session, &fixture_key(&first.session)).await;
        }
        if change == Change::Revoke || credential_changed {
            let _lane = completion.lock_input().await;
            completion
                .before_model_sensitive_input(&*terminal)
                .await
                .unwrap();
            assert!(terminal.writes.lock().unwrap().is_empty());
        }
    }
    let facts = &state.agent.acp_state(&session).await.unwrap()["modelSwitch"];
    if allowed {
        assert!(facts["rejected"].is_null());
        assert_eq!(facts["sent"]["modelId"], "opus");
    } else {
        assert!(facts["sent"].is_null());
        assert_eq!(facts["rejected"]["modelId"], "opus");
        assert_eq!(
            facts["rejected"]["reason"],
            if change == Change::Unavailable {
                "authority_unavailable"
            } else if change == Change::RuntimeSuperseded {
                "native_binding_changed"
            } else if credential_changed {
                "credential_revoked"
            } else {
                "authority_revoked"
            }
        );
    }
    if change == Change::AfterStage {
        let error = state
            .agent
            .prompt(&session, "next action".into())
            .await
            .unwrap_err();
        assert!(
            error.message.contains("fixture received user prompt"),
            "{}",
            error.message
        );
        assert_eq!(
            *terminal.writes.lock().unwrap(),
            ["/model opus", "\x15", "next action"]
        );
    }
}

macro_rules! cases {
    ($backend:ident, $($name:ident => [$($change:ident),+]),+ $(,)?) => { $(
        #[tokio::test]
        async fn $name() { $(exercise(Backend::$backend, Change::$change).await;)+ }
    )+ }
}
cases!(Claude,
    t554_superseded_runtime_cannot_write_to_ready_composer => [RuntimeSuperseded],
    claude_pending_credential_revoked => [KeyIntact, CredentialRevoked],
    claude_pending_credential_rotated => [Operator, KeyRotated],
    claude_pending_grant_revoked => [Revoke],
    claude_pending_owner_transferred => [TransferWithGrant, Transfer],
    claude_pending_principal_removed => [Gone],
    claude_unchanged_authority_sends_once => [Unchanged, Revoke],
    claude_pending_authority_unavailable => [Unavailable],
    claude_replacement_retains_new_caller => [Replace, RevokeReplacement],
    claude_revocation_after_stage_empties_composer => [AfterStage],
    claude_rechecks_after_terminal_capture => [StageCapture, SubmitCapture],
);
cases!(Codex,
    codex_pending_credential_revoked => [KeyIntact, CredentialRevoked],
    codex_pending_credential_rotated => [Operator, KeyRotated],
    codex_writer_parked_grant_revoked => [Revoke],
    codex_pending_owner_transferred => [TransferWithGrant, Transfer],
    codex_pending_principal_removed => [Gone],
    codex_unchanged_authority_sends_once => [Unchanged, Revoke],
    codex_pending_authority_unavailable => [Unavailable],
    codex_replacement_retains_new_caller => [Replace, RevokeReplacement],
);
