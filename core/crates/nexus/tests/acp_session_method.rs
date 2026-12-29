use nexus::daemon::{dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::{codes, Caller, Request, RequestId, SessionId, Tier};
use nexus_store::{
    repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions},
    Store,
};
use serde_json::json;
use std::sync::Arc;

#[derive(Default)]
struct NativeFixture {
    calls: std::sync::atomic::AtomicUsize,
    change_binding: Option<Arc<Store>>,
}

#[async_trait::async_trait]
impl nexus_contracts::AgentTurnExecutionPort for NativeFixture {
    async fn inject_turn(
        &self,
        _: &SessionId,
        _: &nexus_contracts::NexusBatch,
    ) -> nexus_contracts::PortResult<()> {
        panic!("ACP config must not prompt")
    }
    async fn launch(
        &self,
        _: nexus_contracts::SpawnRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::SpawnResponse> {
        panic!("ACP config must not launch")
    }
    async fn remove(
        &self,
        _: nexus_contracts::RemoveRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::RemoveResponse> {
        panic!("ACP config must not remove")
    }
    async fn acp_state(&self, _: &SessionId) -> nexus_contracts::PortResult<serde_json::Value> {
        Ok(
            json!({"backend":"acp","revision":7,"initialize":{"_meta":{"test":true}},"session":{"sessionId":"actual-native","configOptions":[]},"methods":["session/cancel"]}),
        )
    }
    async fn acp_call(
        &self,
        recipient: &SessionId,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        assert_eq!(recipient.0, "runtime-config");
        assert_eq!(params["sessionId"], "runtime-config"); // Native ID substitution belongs to Agent, not Core.
        assert_eq!(method, "session/cancel");
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(store) = &self.change_binding {
            Sessions::new(store)
                .set_agent_id(recipient, "replacement")
                .await
                .unwrap();
        }
        Ok(json!({}))
    }
}

async fn fixture() -> (AppState, Arc<Store>, Caller) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "agent-config".into(),
            project: "demo".into(),
            name: Some("config".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("runtime-config".into()),
            name: Some("config".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("config-key".into()),
            cwd: None,
            project: "demo".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId("runtime-config".into()), "agent-config")
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "runtime-config".into(),
            agent_id: "agent-config".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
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

fn request(method: &str, params: serde_json::Value) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(params),
    }
}

#[tokio::test]
async fn exact_acp_selector_requires_auth_and_active_binding() {
    let (state, _store, caller) = fixture().await;
    let params = json!({"agentId":"agent-config","expectedSessionId":"runtime-config"});
    let unauth = dispatch(&state, None, request("agent.acp.state", params.clone())).await;
    assert_eq!(unauth.error.unwrap().code, codes::UNAUTHORIZED);
    for params in [
        json!({"agentId":"agent-config"}),
        json!({"agentId":"agent-config","expectedSessionId":"old-runtime"}),
        json!({"agentId":"other","expectedSessionId":"runtime-config"}),
    ] {
        assert!(dispatch(
            &state,
            Some(caller.clone()),
            request("agent.acp.state", params)
        )
        .await
        .error
        .is_some());
    }
    let rejected = dispatch(&state,Some(caller),request("agent.acp.call",json!({"agentId":"agent-config","expectedSessionId":"runtime-config","method":"session/prompt","params":{"sessionId":"runtime-config"}}))).await;
    assert_eq!(rejected.error.unwrap().code, codes::METHOD_NOT_FOUND);
}

#[tokio::test]
async fn state_is_read_only_and_calls_reject_stale_public_binding_after_native_response() {
    let (mut state, store, caller) = fixture().await;
    let native = Arc::new(NativeFixture {
        change_binding: Some(store),
        ..Default::default()
    });
    state.agent = native.clone();
    let params = json!({"agentId":"agent-config","expectedSessionId":"runtime-config"});
    let snapshot = dispatch(
        &state,
        Some(caller.clone()),
        request("agent.acp.state", params),
    )
    .await
    .result
    .unwrap();
    assert_eq!(snapshot["version"], 1);
    assert_eq!(
        snapshot["binding"],
        json!({"agentId":"agent-config","runtimeId":"runtime-config","sessionId":"runtime-config"})
    );
    assert_eq!(snapshot["session"]["sessionId"], "actual-native");
    assert_eq!(snapshot["revision"], 7);
    let invalid = dispatch(&state,Some(caller.clone()),request("agent.acp.call",json!({"agentId":"agent-config","expectedSessionId":"runtime-config","method":"session/cancel","params":{"sessionId":"actual-native"}}))).await;
    assert_eq!(invalid.error.unwrap().code, codes::INVALID_PARAMS);
    assert_eq!(native.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    let stale = dispatch(&state,Some(caller),request("agent.acp.call",json!({"agentId":"agent-config","expectedSessionId":"runtime-config","method":"session/cancel","params":{"sessionId":"runtime-config"}}))).await;
    assert_eq!(stale.error.unwrap().code, codes::INVALID_PARAMS);
    assert_eq!(native.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bound_viewer_can_observe_but_only_coowner_can_control() {
    use nexus_store::repos::{AgentAccessGrants, NewAgentAccessGrant};
    let (mut state, store, mut caller) = fixture().await;
    state.agent = Arc::new(NativeFixture::default());
    caller.tier = Tier::Agent;
    caller.session = SessionId("viewer-session".into());
    caller.name = "viewer".into();
    let grant = NewAgentAccessGrant {
        agent_id: "agent-config".into(),
        principal_project: "demo".into(),
        principal_name: "viewer".into(),
        principal_session_id: Some("viewer-session".into()),
        principal_agent_id: None,
        role: "viewer".into(),
        granted_by_name: "operator".into(),
        granted_by_project: "demo".into(),
    };
    AgentAccessGrants::new(&store)
        .grant(grant.clone())
        .await
        .unwrap();
    let state_params = json!({"agentId":"agent-config","expectedSessionId":"runtime-config"});
    assert!(dispatch(
        &state,
        Some(caller.clone()),
        request("agent.acp.state", state_params.clone())
    )
    .await
    .error
    .is_none());
    let call_params = json!({"agentId":"agent-config","expectedSessionId":"runtime-config","method":"session/cancel","params":{"sessionId":"runtime-config"}});
    assert_eq!(
        dispatch(
            &state,
            Some(caller.clone()),
            request("agent.acp.call", call_params.clone())
        )
        .await
        .error
        .unwrap()
        .code,
        codes::UNAUTHORIZED
    );
    caller.session = SessionId("wrong-session".into());
    assert_eq!(
        dispatch(
            &state,
            Some(caller.clone()),
            request("agent.acp.state", state_params)
        )
        .await
        .error
        .unwrap()
        .code,
        codes::UNAUTHORIZED
    );
    caller.session = SessionId("viewer-session".into());
    AgentAccessGrants::new(&store)
        .grant(NewAgentAccessGrant {
            role: "co_owner".into(),
            ..grant
        })
        .await
        .unwrap();
    assert_eq!(
        dispatch(&state, Some(caller), request("agent.acp.call", call_params))
            .await
            .result
            .unwrap(),
        json!({})
    );
}

#[tokio::test]
async fn ipc_requires_boot_token_and_registered_caller() {
    use nexus::daemon::daemon_ipc::handle_request;
    use nexus_contracts::{DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind};
    let (mut state, _store, _caller) = fixture().await;
    state.agent = Arc::new(NativeFixture::default());
    let query = |token: &str, caller| DaemonIpcRequest {
        version: nexus_contracts::DAEMON_IPC_PROTOCOL_VERSION,
        request_id: "config-query".into(),
        token: token.into(),
        caller,
        call: DaemonIpcCall::Query {
            method: "agent.acp.state".into(),
            params: json!({"agentId":"agent-config","expectedSessionId":"runtime-config"}),
        },
    };
    assert!(handle_request(&state, "boot", query("stale", None))
        .await
        .error
        .is_some());
    assert!(handle_request(&state, "boot", query("boot", None))
        .await
        .error
        .is_some());
    let caller = DaemonIpcCaller {
        name: Some("config".into()),
        project: "demo".into(),
        session_id: Some("runtime-config".into()),
        runtime_id: Some("runtime-config".into()),
        agent_id: Some("agent-config".into()),
        client_key: Some("config-key".into()),
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    };
    assert!(handle_request(&state, "boot", query("boot", Some(caller)))
        .await
        .error
        .is_none());
}

#[tokio::test]
async fn headed_adapter_is_explicit_unsupported_without_launching_acp() {
    use nexus::daemon::{pty_transport::PtyTransport, routing_turn_exec::RoutingTurnExec};
    use nexus_contracts::AgentTurnExecutionPort;
    struct NoInput;
    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for NoInput {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            panic!("config must not inject into headed transport")
        }
    }
    let pty = PtyTransport::default();
    let session = SessionId("headed".into());
    pty.bind(session.clone(), Arc::new(NoInput));
    let router = RoutingTurnExec::new(
        nexus_harness_codex::CodexAppServerTransport::new(),
        pty,
        Arc::new(NativeFixture::default()),
    );
    let state = router.acp_state(&session).await.unwrap();
    assert_eq!(
        state,
        json!({"backend":"headed","revision":0,"initialize":null,"session":null,"methods":[]})
    );
    assert_eq!(
        router
            .acp_call(&session, "session/cancel", json!({"sessionId":"headed"}))
            .await
            .unwrap_err()
            .code,
        codes::METHOD_NOT_FOUND
    );
}

/// Disposable real Core IPC endpoint for Gateway/SDK cross-process proof. This opt-in fixture
/// permits only the hermetic fake ACP binary, a /tmp home, and an in-memory Store.
#[tokio::test]
#[ignore = "explicit disposable Gateway/SDK proof fixture"]
async fn disposable_core_endpoint_fixture() {
    use nexus_agent::adapter::{
        engine::{HarnessCommand, LaunchCtx},
        SpawnSpecAdapter,
    };
    use nexus_agent::{Adapter, AdapterRegistry, Agent};
    let home = std::path::PathBuf::from(
        std::env::var("NEXUS_ACP_FIXTURE_HOME").expect("fixture home required"),
    );
    assert!(home.is_absolute() && home.starts_with(std::env::temp_dir()));
    let program = std::path::PathBuf::from(
        std::env::var("NEXUS_ACP_FIXTURE_HARNESS").expect("fake ACP binary required"),
    );
    assert!(program.is_absolute());
    assert_eq!(program.file_name().unwrap(), "fake_acp_agent");
    let (mut state, _store, _caller) = fixture().await;
    let id = nexus_contracts::HarnessId::new("fake-config").unwrap();
    let adapter = Arc::new(SpawnSpecAdapter::new(id.clone(),HarnessCommand {
        program:program.display().to_string(),args:vec![],cwd:None,env:vec![
            ("FAKE_ACP_RAW_NEW".into(),json!({"sessionId":"native-proof","configOptions":[{"id":"flavor","name":"Flavor","type":"select","currentValue":"a","options":[{"group":"g","name":"Group","options":[{"value":"a","name":"A"},{"value":"b","name":"B"}]}],"_meta":{"proof":true}}],"models":{"currentModelId":"legacy-read-only","availableModels":[]}}).to_string()),
            ("FAKE_ACP_RAW_CONFIG_REPLY".into(),json!({"configOptions":[{"id":"flavor","name":"Flavor","type":"select","currentValue":"b","options":[{"value":"b","name":"B"}]}],"_meta":{"nativeResponse":true}}).to_string())
        ]
    },LaunchCtx::default()));
    let mut registry = AdapterRegistry::new();
    let owned = adapter.clone();
    registry.register(&id, Arc::new(move |_| owned.clone()));
    let agent = Arc::new(Agent::new(
        registry,
        state.identity.clone(),
        Arc::new(state.ws.clone()),
    ));
    agent
        .open_session_for(
            SessionId("runtime-config".into()),
            "config",
            "demo",
            id,
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    state.agent = agent;
    let endpoint =
        nexus::daemon::daemon_ipc::spawn_daemon_ipc(state, "disposable-acp-proof".into(), &home)
            .unwrap();
    println!("ACP_FIXTURE_READY {}", home.display());
    let stopped = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while !home.join("stop").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    drop(endpoint);
    adapter.kill().await;
    assert!(
        stopped.is_ok(),
        "fixture proof must signal stop within 60 seconds"
    );
}

/// Exercises both ingress methods through real authorization and binding selection. The only
/// stand-in is the native terminal input itself; submitting a prompt would fail this test.
#[tokio::test]
async fn typed_and_picker_switch_share_bound_control_and_never_submit_a_turn() {
    use nexus::daemon::{pty_transport::PtyTransport, routing_turn_exec::RoutingTurnExec};
    use nexus_contracts::headed_models::QUEUE_MODEL_SWITCH;
    use nexus_harness_codex::CodexAppServerTransport;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Terminal(Mutex<Vec<serde_json::Value>>);

    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for Terminal {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            panic!("a model selection cannot submit a prompt");
        }
        fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
            [QUEUE_MODEL_SWITCH].into()
        }
        async fn acp_call(
            &self,
            method: &str,
            params: serde_json::Value,
        ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
            assert_eq!(method, QUEUE_MODEL_SWITCH);
            self.0.lock().unwrap().push(params.clone());
            Ok(
                json!({"modelSwitch":{"requested":{"modelId":params["modelId"]},"sent":null,"confirmed":null,"rejected":null}}),
            )
        }
    }

    let (mut state, store, admin) = fixture().await;
    let session = SessionId("runtime-config".into());
    Sessions::new(&store)
        .set_transport(&session, "pty")
        .await
        .unwrap();
    let terminal = Arc::new(Terminal::default());
    let pty = PtyTransport::default();
    pty.bind(session, terminal.clone());
    state.agent = Arc::new(RoutingTurnExec::new(
        CodexAppServerTransport::new(),
        pty,
        Arc::new(NativeFixture::default()),
    ));

    let choice = json!({"sessionId":"runtime-config","modelId":"opus"});
    let mut stranger = admin.clone();
    stranger.tier = Tier::Agent;
    for (method, params) in [
        (
            "prompt",
            json!({"agentId":"agent-config","expectedSessionId":"runtime-config","name":"config","text":"/model opus"}),
        ),
        (
            "agent.acp.call",
            json!({"agentId":"agent-config","expectedSessionId":"runtime-config","method":QUEUE_MODEL_SWITCH,"params":choice}),
        ),
    ] {
        let denied = dispatch(
            &state,
            Some(stranger.clone()),
            request(method, params.clone()),
        )
        .await;
        assert_eq!(denied.error.unwrap().code, codes::UNAUTHORIZED);
        let result = dispatch(&state, Some(admin.clone()), request(method, params))
            .await
            .result
            .unwrap();
        assert_eq!(result["modelSwitch"]["requested"]["modelId"], "opus");
        assert!(result["modelSwitch"]["sent"].is_null());
        assert!(result["modelSwitch"]["confirmed"].is_null());
        assert!(result.get("delivered").is_none());
    }
    assert_eq!(*terminal.0.lock().unwrap(), vec![choice.clone(), choice]);
}

/// T-1234 2(b): the daemon applies the one shared agent-access rule, protection included.
/// T-1296: an admin-tier (privileged) agent has operator authority and reaches protected agents
/// too, as the local operator does; a system identity's reach still stops at them.
#[tokio::test]
async fn admin_agent_reaches_protected_agents_and_system_identity_stops_on_the_daemon() {
    let (mut state, store, mut caller) = fixture().await;
    state.agent = Arc::new(NativeFixture::default());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "agent-protected".into(),
            project: "demo".into(),
            name: Some("protected".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("admin".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("runtime-protected".into()),
            name: Some("protected".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("protected-key".into()),
            cwd: None,
            project: "demo".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId("runtime-protected".into()), "agent-protected")
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "runtime-protected".into(),
            agent_id: "agent-protected".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    let protected = json!({"agentId":"agent-protected","expectedSessionId":"runtime-protected"});
    let ordinary = json!({"agentId":"agent-config","expectedSessionId":"runtime-config"});
    // An admin-tier agent (not a human): reaches the ordinary agent and the protected one.
    caller.agent_id = Some(nexus_contracts::AgentId("agent-admin".into()));
    caller.session = SessionId("admin-agent-session".into());
    caller.name = "admin-agent".into();
    assert!(dispatch(
        &state,
        Some(caller.clone()),
        request("agent.acp.state", ordinary.clone())
    )
    .await
    .error
    .is_none());
    assert!(dispatch(
        &state,
        Some(caller.clone()),
        request("agent.acp.state", protected.clone())
    )
    .await
    .error
    .is_none());
    // A system identity reaches the ordinary agent but not the protected one.
    let mut system = caller.clone();
    system.tier = nexus_contracts::Tier::System;
    assert!(dispatch(
        &state,
        Some(system.clone()),
        request("agent.acp.state", ordinary)
    )
    .await
    .error
    .is_none());
    assert_eq!(
        dispatch(
            &state,
            Some(system),
            request("agent.acp.state", protected.clone())
        )
        .await
        .error
        .unwrap()
        .code,
        codes::UNAUTHORIZED
    );
    // The local operator (a human admin) reaches it.
    caller.agent_id = None;
    caller.session = SessionId("local-operator".into());
    caller.name = "operator".into();
    assert!(
        dispatch(&state, Some(caller), request("agent.acp.state", protected))
            .await
            .error
            .is_none()
    );
}
