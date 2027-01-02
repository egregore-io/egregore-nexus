// The composed command worker future exceeds the default test crate layout depth.
#![recursion_limit = "256"]

#[path = "support/safe_cleanup.rs"]
mod safe_cleanup;

use std::sync::Arc;
use std::time::Duration;

use nexus::cli::ambient::with_test_env_vars;
use nexus::cli::read_client::ReadClient;
use nexus::cli::store_client::StoreClient;
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::config::GatewayProjectionDeliveryMode;
use nexus_common::Config;
use nexus_contracts::{
    AgentId, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, HistoryRequest, Kind, Locality,
    MemberListRequest, RegisterRequest, RegisterResponse, SearchMode, SearchRequest, SessionId,
    ThreadId, Tier, Whoami, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    Agents, CommandIntents, DaemonState, NewAgent, NewSession, Sessions, Sources, Threads,
};
use nexus_store::Store;

async fn state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

#[tokio::test]
async fn bus_ipc_separates_publisher_from_consumer_and_preserves_bytes() {
    use serde_json::{json, Value};
    let db = nexus_store::DaemonStore::open(":memory:").await.unwrap();
    let app = AppState::wire(Arc::new(db.compatibility_store()), &Config::default());
    app.wait_for_runtime_identity_ready().await.unwrap();
    let query = |caller, operation: &str, params: Value| {
        daemon_ipc::handle_request(
            &app,
            "boot",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "boot".into(),
                request_id: "consumer".into(),
                caller: Some(caller),
                call: DaemonIpcCall::Query {
                    method: format!("bus.{operation}"),
                    params,
                },
            },
        )
    };
    let mut service = queue_operator();
    service.kind = Kind::App;
    service.session_id = Some("gateway-service".into());
    service.runtime_id = service.session_id.clone();
    assert!(query(service.clone(), "register", json!({"name":"sink"}))
        .await
        .error
        .is_some());
    let status =
        json!({"channel":"sys.agent.status","key":"a_test","payload":"AA==","ttlMs":60000});
    assert!(query(queue_operator(), "send", status.clone())
        .await
        .error
        .is_some());
    assert!(query(service, "publishStatus", status)
        .await
        .error
        .is_none());
    let read = query(
        queue_operator(),
        "receive",
        json!({"channel":"sys.agent.status"}),
    )
    .await;
    assert_eq!(read.result.unwrap()["deliveries"][0]["payload"], "AA==");
    assert!(query(queue_operator(), "register", json!({"name":"sink"}))
        .await
        .error
        .is_none());
    let sent = query(
        queue_operator(),
        "send",
        json!({"to":"sink","payload":"AP+A"}),
    )
    .await
    .result
    .unwrap();
    let page = query(queue_operator(), "receive", json!({"name":"sink"}))
        .await
        .result
        .unwrap();
    let row = &page["deliveries"][0];
    assert_eq!(row["messageId"], sent["id"]);
    assert_eq!(row["payload"], "AP+A");
    let ack = query(
        queue_operator(),
        "ack",
        json!({"name":"sink","ids":[row["id"]]}),
    )
    .await;
    assert_eq!(ack.result.unwrap()["count"], 1);
}

struct ObservedQueueExec {
    session: &'static str,
}

#[async_trait::async_trait]
impl nexus_contracts::AgentTurnExecutionPort for ObservedQueueExec {
    async fn inject_turn(
        &self,
        _: &SessionId,
        _: &nexus_contracts::NexusBatch,
    ) -> nexus_contracts::PortResult<()> {
        unreachable!()
    }
    async fn launch(
        &self,
        _: nexus_contracts::SpawnRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::SpawnResponse> {
        unreachable!()
    }
    async fn remove(
        &self,
        _: nexus_contracts::RemoveRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::RemoveResponse> {
        unreachable!()
    }
    fn observe_turn(&self, session: &SessionId) -> nexus_contracts::TurnObservation {
        if session.0 != self.session {
            return nexus_contracts::TurnObservation::default();
        }
        nexus_contracts::TurnObservation {
            state: nexus_contracts::TurnState::NativeOpen,
            stamp: Some(nexus_contracts::TurnObservationStamp {
                owner: "queue-fixture-owner".into(),
                revision: 1,
            }),
            steer_capability: nexus_contracts::SteerCapability::NativeSteer,
            ..Default::default()
        }
    }
}

fn queue_operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("transport".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

#[tokio::test]
async fn local_shutdown_requires_boot_token_operator_and_exact_process() {
    let state = state().await;
    for (token, caller, pid, succeeds) in [
        ("stale", Some(queue_operator()), std::process::id(), false),
        ("boot-token", None, std::process::id(), false),
        ("boot-token", Some(queue_operator()), 0, false),
        (
            "boot-token",
            Some(queue_operator()),
            std::process::id(),
            true,
        ),
    ] {
        let response = daemon_ipc::handle_request(
            &state,
            "boot-token",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: token.into(),
                request_id: "shutdown-check".into(),
                caller,
                call: DaemonIpcCall::Query {
                    method: "local.daemon.shutdown".into(),
                    params: serde_json::json!({"processId":pid}),
                },
            },
        )
        .await;
        assert_eq!(response.error.is_none(), succeeds, "{response:?}");
        if succeeds {
            assert_eq!(response.result.unwrap()["accepted"], true);
        }
    }
}

#[tokio::test]
async fn local_shutdown_socket_acks_before_waking_and_rejections_do_not_wake() {
    let state = state().await;
    for token in ["stale", "boot-token"] {
        let (mut client, server) = tokio::io::duplex(4096);
        let task = tokio::spawn(daemon_ipc::serve_connection(
            server,
            state.clone(),
            "boot-token".into(),
        ));
        daemon_ipc::write_request_frame(
            &mut client,
            &DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: token.into(),
                request_id: "shutdown-socket".into(),
                caller: Some(queue_operator()),
                call: DaemonIpcCall::Query {
                    method: "local.daemon.shutdown".into(),
                    params: serde_json::json!({"processId":std::process::id()}),
                },
            },
        )
        .await
        .unwrap();
        let response = daemon_ipc::read_response_frame(&mut client).await.unwrap();
        task.await.unwrap().unwrap();
        let wake =
            tokio::time::timeout(Duration::from_millis(50), state.wait_for_shutdown_request())
                .await;
        assert_eq!(response.error.is_none(), token == "boot-token");
        assert_eq!(wake.is_ok(), token == "boot-token");
    }
}

#[tokio::test]
async fn historical_queue_observation_never_substitutes_current_native_owner() {
    let original = state().await;
    let state = AppState::wire_with_turn_exec(
        original.store.clone(),
        &Config::default(),
        Arc::new(ObservedQueueExec { session: "S2" }),
    );
    state.store.identity_conn().execute_batch("INSERT INTO agents (agent_id,project,name,tier,created_at) VALUES ('A','default','osprey','agent',1);
        INSERT INTO agent_runtimes (runtime_id,agent_id,harness,active,started_at) VALUES ('S1','A','codex',0,1), ('S2','A','codex',1,2);").await.unwrap();
    for (session, expected_state, capability) in [
        ("S1", "unknown", "none"),
        ("S2", "nativeOpen", "native_steer"),
    ] {
        let response = daemon_ipc::handle_request(
            &state,
            "boot-token",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "boot-token".into(),
                request_id: session.into(),
                caller: Some(queue_operator()),
                call: DaemonIpcCall::Query {
                    method: "local.sessionQueue.read".into(),
                    params: serde_json::json!({"agentId":"A","expectedSessionId":session}),
                },
            },
        )
        .await;
        assert!(response.error.is_none(), "{:?}", response.error);
        let snapshot = response.result.unwrap();
        assert_eq!(snapshot["observation"]["sessionId"], session);
        assert_eq!(snapshot["observation"]["state"], expected_state);
        assert_eq!(snapshot["steerCapability"], capability);
        assert_eq!(snapshot["turnActive"], session == "S2");
        assert_eq!(snapshot["seq"], 0);
        if session == "S1" {
            assert!(snapshot["observation"].get("owner").is_none());
        }
    }
}

#[tokio::test]
async fn exact_retained_read_follows_real_worker_rejection_after_rebind() {
    let state = state().await;
    state.store.identity_conn().execute_batch("INSERT INTO agents (agent_id,project,name,tier,created_at) VALUES ('a_retained','default','retained','agent',1); INSERT INTO agent_runtimes (runtime_id,agent_id,harness,active,started_at) VALUES ('s_old','a_retained','other',1,1);").await.unwrap();
    state.store.conn.execute_batch("INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,created_at) VALUES ('s_old','a_retained','retained','other','agent','agent','default',1);").await.unwrap();
    let enqueue = daemon_ipc::handle_request(&state, "boot-token", DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION, token: "boot-token".into(), request_id: "enqueue-old".into(), caller: Some(queue_operator()),
        call: DaemonIpcCall::Enqueue { command_id:"cmd_retained".into(), kind:"harness.prompt".into(), params:serde_json::json!({"name":"retained","agentId":"a_retained","expectedSessionId":"s_old","text":"original private command","clientMessageId":"cm_retained"}), idempotency_key:Some("cm_retained".into()), retry_failed: false, },
    }).await;
    assert!(enqueue.error.is_none(), "{:?}", enqueue.error);
    state.store.identity_conn().execute_batch("UPDATE agent_runtimes SET active=0,stopped_at=2; INSERT INTO agent_runtimes (runtime_id,agent_id,harness,active,started_at) VALUES ('s_new','a_retained','other',1,2);").await.unwrap();
    state.store.conn.execute_batch("INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,created_at) VALUES ('s_new','a_retained','retained-new','other','agent','agent','default',2);").await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), command_worker::process_next(&state))
        .await
        .expect("real worker must settle the old exact row")
        .unwrap();
    let terminal = CommandIntents::new(&state.store)
        .get("cmd_retained")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(terminal.status, "error");
    let error: serde_json::Value =
        serde_json::from_str(terminal.error_json.as_deref().unwrap()).unwrap();
    let msg = error["message"].as_str().unwrap();
    assert!(
        msg.contains("session") || msg.contains("runtime stopped"),
        "{error}"
    );
    let snapshot = daemon_ipc::handle_request(&state, "boot-token", DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION, token:"boot-token".into(), request_id:"read-old".into(), caller:Some(queue_operator()),
        call:DaemonIpcCall::Query { method:"local.sessionQueue.read".into(), params:serde_json::json!({"project":"default","agentId":"a_retained","expectedSessionId":"s_old","requester":queue_operator()}) },
    }).await;
    assert!(snapshot.error.is_none(), "{:?}", snapshot.error);
    let snapshot = snapshot.result.unwrap();
    assert_eq!(snapshot["sessionId"], "s_old");
    assert_eq!(snapshot["commands"][0]["state"], "failed");
    assert_eq!(snapshot["commands"][0]["errorCode"], error["code"]);
    assert_eq!(snapshot["commands"][0]["correlationOwned"], true);
    assert_eq!(snapshot["commands"][0]["text"], "original private command");
}

#[tokio::test]
async fn queue_read_resolves_cookie_requester_without_boot_rebind_or_writes() {
    let state = state().await;
    state.store.conn.execute_batch("INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,created_at,client_key) VALUES ('s_target','a_target','target','other','agent','agent','default',1,NULL), ('s_human_new',NULL,'human-renamed','other','human','admin','default',2,'ck_human');").await.unwrap();
    CommandIntents::new(&state.store).insert_pending(nexus_store::repos::NewCommandIntent {
        command_id:"cmd_human".into(),kind:"harness.prompt".into(),project:"default".into(),caller_name:"old-human-name".into(),caller_session_id:Some("s_human_old".into()),caller_agent_id:None,caller_runtime_id:Some("s_human_old".into()),caller_client_key:Some("ck_human".into()),caller_principal_id:Some("h_owner".into()),caller_kind:Some("human".into()),caller_tier:Some("admin".into()),idempotency_key:Some("same-client-id".into()),request_json:serde_json::json!({"agentId":"a_target","text":"owned text","clientMessageId":"same-client-id"}).to_string(),created_at:1,
    }).await.unwrap();
    for (key, principal, project, owned) in [
        ("ck_human", "h_owner", "default", true),
        ("ck_human", "h_other", "default", false),
        ("unregistered", "h_owner", "default", false),
        ("ck_human", "h_owner", "other", false),
    ] {
        let requester = DaemonIpcCaller {
            client_key: Some(key.into()),
            principal_id: Some(principal.into()),
            project: project.into(),
            session_id: None,
            runtime_id: None,
            ..queue_operator()
        };
        let before = state
            .store
            .conn
            .query("SELECT total_changes()", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>(0)
            .unwrap();
        let response = daemon_ipc::handle_request(&state,"boot-token",DaemonIpcRequest {
            version:DAEMON_IPC_PROTOCOL_VERSION,token:"boot-token".into(),request_id:"read-human".into(),caller:Some(queue_operator()),call:DaemonIpcCall::Query {method:"local.sessionQueue.read".into(),params:serde_json::json!({"project":"default","agentId":"a_target","requester":requester,"correlationOwned":true})},
        }).await;
        assert!(response.error.is_none(), "{:?}", response.error);
        assert_eq!(
            response.result.unwrap()["commands"][0]["correlationOwned"],
            owned,
            "{key}/{principal}/{project}"
        );
        let after = state
            .store
            .conn
            .query("SELECT total_changes()", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>(0)
            .unwrap();
        assert_eq!(before, after, "read must not register or rebind a human");
    }
}

#[tokio::test]
async fn unsupported_prompt_options_are_rejected_before_durable_enqueue() {
    let state = state().await;
    for (index, options) in [
        serde_json::json!({"delivery": "auto"}),
        serde_json::json!({"modelSelection": {"modelId": "target-model"}}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut params =
            serde_json::json!({"agentId": "a_target", "name": "target", "text": "preserve intent"});
        params
            .as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        let command_id = format!("cmd-unsupported-options-{index}");
        let response = daemon_ipc::handle_request(
            &state,
            "boot-token",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "boot-token".into(),
                request_id: format!("rpc-options-{index}"),
                caller: None,
                call: DaemonIpcCall::Enqueue {
                    command_id: command_id.clone(),
                    kind: nexus_store::command_kinds::harness::PROMPT.into(),
                    params,
                    idempotency_key: None,
                    retry_failed: false,
                },
            },
        )
        .await;
        assert!(
            response.error.is_some(),
            "unsupported options must not silently become ordinary delivery"
        );
        assert_eq!(
            response.error.unwrap().code,
            nexus_contracts::codes::INVALID_PARAMS
        );
        assert!(CommandIntents::new(&state.store)
            .get(&command_id)
            .await
            .unwrap()
            .is_none());
    }
}

fn register_request() -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some("ipc-agent".into()),
        harness: hid("other"),
        harness_session_id: "harness-ipc-agent".into(),
        project: "metadata-only".into(),
        client_key: "client-ipc-agent".into(),
        runtime_credential: None,
        tier: Tier::Agent,
        kind: Some(Kind::Agent),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

#[tokio::test]
async fn malformed_exact_selector_is_rejected_before_any_durable_enqueue() {
    let state = state().await;
    for kind in [
        nexus_store::command_kinds::harness::PROMPT,
        nexus_store::command_kinds::harness::STEER,
        nexus_store::command_kinds::harness::INTERRUPT,
        nexus_store::command_kinds::harness::COMPACT,
    ] {
        for (index, options) in [
            serde_json::json!({"agentId":"a_target", "expectedSessionId":null}),
            serde_json::json!({"agentId":"a_target", "expectedSessionId":""}),
            serde_json::json!({"agentId":"a_target", "expectedSessionId":"  "}),
            serde_json::json!({"agentId":"a_target", "expectedSessionId":{}}),
            serde_json::json!({"expectedSessionId":"s_target"}),
            serde_json::json!({"agentId":null, "expectedSessionId":"s_target"}),
            serde_json::json!({"agentId":" ", "expectedSessionId":"s_target"}),
        ]
        .into_iter()
        .enumerate()
        {
            let mut params = serde_json::json!({"name":"target", "text":"no side effects"});
            params
                .as_object_mut()
                .unwrap()
                .extend(options.as_object().unwrap().clone());
            let command_id = format!("malformed-{kind}-{index}");
            let response = daemon_ipc::handle_request(
                &state,
                "test-token",
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: "test-token".into(),
                    request_id: command_id.clone(),
                    caller: None,
                    call: DaemonIpcCall::Enqueue {
                        command_id: command_id.clone(),
                        kind: kind.into(),
                        params,
                        idempotency_key: None,
                        retry_failed: false,
                    },
                },
            )
            .await;
            assert_eq!(
                response.error.as_ref().map(|error| error.code),
                Some(nexus_contracts::codes::INVALID_PARAMS),
                "{kind} / {options}: {response:?}"
            );
            assert!(CommandIntents::new(&state.store)
                .get(&command_id)
                .await
                .unwrap()
                .is_none());
        }
    }
}

#[tokio::test]
async fn malformed_exact_queue_selector_is_rejected_before_mutation_journal() {
    let state = state().await;
    for options in [
        serde_json::json!({"agentId":"a_target", "expectedSessionId":null}),
        serde_json::json!({"agentId":"a_target", "expectedSessionId":""}),
        serde_json::json!({"expectedSessionId":"s_target"}),
    ] {
        let mut request = serde_json::json!({"name":"target", "action":"cancel", "clientMutationId":"malformed-mutation", "commandId":"never-created", "expectedRevision":1});
        request
            .as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        let response = daemon_ipc::handle_request(
            &state,
            "test-token",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "test-token".into(),
                request_id: "malformed-query".into(),
                caller: Some(DaemonIpcCaller {
                    name: Some("operator".into()),
                    project: "metadata".into(),
                    session_id: Some("local-operator".into()),
                    agent_id: None,
                    runtime_id: Some("local-operator".into()),
                    client_key: None,
                    kind: Kind::Human,
                    locality: Default::default(),
                    access: None,
                    principal_id: None,
                    tier: Tier::Admin,
                    device_authority: None,
                }),
                call: DaemonIpcCall::Query {
                    method: "local.sessionQueue.mutate".into(),
                    params: serde_json::json!({"project":"metadata", "now":1, "request":request}),
                },
            },
        )
        .await;
        assert_eq!(
            response.error.as_ref().map(|error| error.code),
            Some(nexus_contracts::codes::INVALID_PARAMS),
            "{response:?}"
        );
    }
    let mut rows = state
        .store
        .identity_conn()
        .query("SELECT COUNT(*) FROM command_queue_mutations", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}

#[tokio::test]
async fn command_call_is_durable_and_held_until_worker_completion_without_polling() {
    let state = state().await;
    let worker = command_worker::spawn(state.clone());
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-register".into(),
        caller: None,
        call: DaemonIpcCall::Command {
            command_id: "cmd-register".into(),
            kind: nexus_store::command_kinds::identity::REGISTER.into(),
            params: serde_json::to_value(register_request()).unwrap(),
            idempotency_key: None,
        },
    };

    let response = tokio::time::timeout(
        Duration::from_secs(2),
        daemon_ipc::handle_request(&state, "boot-token", request),
    )
    .await
    .expect("held daemon IPC response timed out");

    assert!(response.error.is_none(), "{:?}", response.error);
    let registered: RegisterResponse =
        serde_json::from_value(response.result.expect("register result")).unwrap();
    assert!(!registered.session_id.0.is_empty());
    let row = CommandIntents::new(&state.store)
        .get("cmd-register")
        .await
        .unwrap()
        .expect("durable command row");
    assert_eq!(row.status, "done");
    worker.abort();
}

#[tokio::test]
async fn reconnecting_command_with_the_same_id_resumes_the_durable_result() {
    let state = state().await;
    let worker = command_worker::spawn(state.clone());
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-register-first".into(),
        caller: None,
        call: DaemonIpcCall::Command {
            command_id: "cmd-register-reconnect".into(),
            kind: nexus_store::command_kinds::identity::REGISTER.into(),
            params: serde_json::to_value(register_request()).unwrap(),
            idempotency_key: None,
        },
    };

    let first = tokio::time::timeout(
        Duration::from_secs(2),
        daemon_ipc::handle_request(&state, "boot-token", request.clone()),
    )
    .await
    .expect("first daemon IPC command timed out");
    assert!(first.error.is_none(), "{:?}", first.error);

    let mut retried = request;
    retried.request_id = "rpc-register-reconnected".into();
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        daemon_ipc::handle_request(&state, "boot-token", retried),
    )
    .await
    .expect("reconnected daemon IPC command timed out");
    assert!(second.error.is_none(), "{:?}", second.error);
    assert_eq!(first.result, second.result);

    let mut rows = state
        .store
        .conn
        .query(
            "SELECT COUNT(*) FROM command_intents WHERE command_id = ?1",
            libsql::params!["cmd-register-reconnect"],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        1
    );
    worker.abort();
}

#[tokio::test]
async fn reconnecting_command_cannot_reuse_an_id_for_a_different_payload() {
    let state = state().await;
    let worker = command_worker::spawn(state.clone());
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-register-original".into(),
        caller: None,
        call: DaemonIpcCall::Command {
            command_id: "cmd-register-conflict".into(),
            kind: nexus_store::command_kinds::identity::REGISTER.into(),
            params: serde_json::to_value(register_request()).unwrap(),
            idempotency_key: None,
        },
    };
    let first = tokio::time::timeout(
        Duration::from_secs(2),
        daemon_ipc::handle_request(&state, "boot-token", request.clone()),
    )
    .await
    .expect("first daemon IPC command timed out");
    assert!(first.error.is_none(), "{:?}", first.error);

    let mut changed = request;
    changed.request_id = "rpc-register-conflict".into();
    if let DaemonIpcCall::Command { params, .. } = &mut changed.call {
        params["name"] = serde_json::json!("different-agent");
    }
    let response = daemon_ipc::handle_request(&state, "boot-token", changed).await;
    assert_eq!(
        response
            .error
            .expect("conflicting command id must fail")
            .code,
        nexus_contracts::codes::INVALID_PARAMS
    );
    worker.abort();
}

#[tokio::test]
async fn gateway_transport_enqueue_returns_a_principal_bound_durable_receipt() {
    let state = state().await;
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-external-enqueue".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("outside".into()),
            project: "default".into(),
            session_id: Some("transport:telegram".into()),
            agent_id: None,
            runtime_id: Some("transport:telegram".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Locality::External,
            access: Some("guest".into()),
            principal_id: Some("x_external_abc".into()),
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: DaemonIpcCall::Enqueue {
            command_id: "cmd-external-enqueue".into(),
            kind: nexus_store::command_kinds::message_post::SEND.into(),
            params: serde_json::json!({
                "to": {"verb": "dm", "name": "ipc-agent"},
                "body": "queued while active"
            }),
            idempotency_key: Some("client-prompt-1".into()),
            retry_failed: false,
        },
    };

    let response = tokio::time::timeout(
        Duration::from_millis(100),
        daemon_ipc::handle_request(&state, "boot-token", request),
    )
    .await
    .expect("durable enqueue receipt must not wait for command execution");
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(
        response.result.as_ref().unwrap()["commandId"],
        "cmd-external-enqueue"
    );
    assert_eq!(response.result.as_ref().unwrap()["status"], "pending");
    assert_eq!(response.result.as_ref().unwrap()["revision"], 1);
    assert_eq!(response.result.as_ref().unwrap()["seq"], 0);
    assert_eq!(
        response.result.as_ref().unwrap()["sessionId"],
        serde_json::Value::Null
    );
    let row = CommandIntents::new(&state.store)
        .get("cmd-external-enqueue")
        .await
        .unwrap()
        .expect("durable queued row");
    assert_eq!(row.status, "pending");
    assert_eq!(row.caller_principal_id.as_deref(), Some("x_external_abc"));
    assert_eq!(row.caller_kind.as_deref(), Some("external.human"));
}

#[tokio::test]
async fn gateway_transport_principal_bypass_rejects_every_near_miss() {
    let state = state().await;
    let caller = DaemonIpcCaller {
        name: Some("outside".into()),
        project: "default".into(),
        session_id: Some("transport:telegram".into()),
        agent_id: None,
        runtime_id: Some("transport:telegram".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::External,
        access: Some("guest".into()),
        principal_id: Some("x_external_abc".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let mut cases = Vec::new();
    let mut changed = caller.clone();
    changed.access = Some("admin".into());
    cases.push((
        "wrong access",
        changed,
        nexus_store::command_kinds::message_post::SEND,
    ));
    let mut changed = caller.clone();
    changed.principal_id = Some("h_local".into());
    cases.push((
        "wrong principal",
        changed,
        nexus_store::command_kinds::message_post::SEND,
    ));
    let mut changed = caller.clone();
    changed.runtime_id = Some("transport:other".into());
    cases.push((
        "wrong runtime",
        changed,
        nexus_store::command_kinds::message_post::SEND,
    ));
    let mut changed = caller.clone();
    changed.agent_id = Some("a_intruder".into());
    cases.push((
        "agent shaped",
        changed,
        nexus_store::command_kinds::message_post::SEND,
    ));
    let mut changed = caller.clone();
    changed.client_key = Some("unregistered".into());
    cases.push((
        "client keyed",
        changed,
        nexus_store::command_kinds::message_post::SEND,
    ));
    cases.push((
        "wrong command",
        caller,
        nexus_store::command_kinds::thread::CREATE,
    ));

    for (index, (label, caller, kind)) in cases.into_iter().enumerate() {
        let command_id = format!("cmd-external-rejected-{index}");
        let response = daemon_ipc::handle_request(
            &state,
            "boot-token",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "boot-token".into(),
                request_id: format!("rpc-external-rejected-{index}"),
                caller: Some(caller),
                call: DaemonIpcCall::Enqueue {
                    command_id: command_id.clone(),
                    kind: kind.into(),
                    params: serde_json::json!({
                        "to": {"verb": "dm", "name": "ipc-agent"},
                        "body": "must not enqueue"
                    }),
                    idempotency_key: None,
                    retry_failed: false,
                },
            },
        )
        .await;
        assert_eq!(
            response.error.expect(label).code,
            nexus_contracts::codes::UNAUTHORIZED,
            "{label}"
        );
        assert!(
            CommandIntents::new(&state.store)
                .get(&command_id)
                .await
                .unwrap()
                .is_none(),
            "{label}"
        );
    }
}

#[tokio::test]
async fn session_prompt_enqueue_is_atomically_bounded_and_retry_safe() {
    let state = state().await;
    CommandIntents::new(&state.store)
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "cmd-capacity-foreign-metadata".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "foreign-metadata".into(),
            caller_name: "foreign-caller".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cm-capacity-foreign-metadata".into()),
            request_json: serde_json::json!({
                "name": "bounded",
                "agentId": "a_bounded",
                "text": "project metadata cannot partition capacity",
                "clientMessageId": "cm-capacity-foreign-metadata"
            })
            .to_string(),
            created_at: 1,
        })
        .await
        .unwrap();
    let request = |index: usize, target: &str| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: format!("rpc-capacity-{target}-{index}"),
        caller: None,
        call: DaemonIpcCall::Enqueue {
            command_id: format!("cmd-capacity-{target}-{index}"),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            params: serde_json::json!({
                "name": target,
                "agentId": format!("a_{target}"),
                "text": format!("queued input {index}"),
                "clientMessageId": format!("cm-capacity-{target}-{index}")
            }),
            idempotency_key: Some(format!("cm-capacity-{target}-{index}")),
            retry_failed: false,
        },
    };

    let responses =
        futures::future::join_all((0..128).map(|index| {
            daemon_ipc::handle_request(&state, "boot-token", request(index, "bounded"))
        }))
        .await;
    let accepted = responses
        .iter()
        .filter(|response| response.error.is_none())
        .count();
    let full = responses
        .iter()
        .filter(|response| {
            response.error.as_ref().map(|error| error.code)
                == Some(nexus_contracts::codes::COMMAND_QUEUE_FULL)
        })
        .count();
    assert_eq!(accepted, 99);
    assert_eq!(full, 29);

    let accepted_index = responses
        .iter()
        .position(|response| response.error.is_none())
        .expect("one capacity probe must be accepted");
    let mut retry = request(accepted_index, "bounded");
    retry.request_id = "rpc-capacity-retry".into();
    let retry = daemon_ipc::handle_request(&state, "boot-token", retry).await;
    assert!(
        retry.error.is_none(),
        "an accepted command retry must remain accepted"
    );
    assert_eq!(
        retry.result.unwrap()["commandId"],
        format!("cmd-capacity-bounded-{accepted_index}")
    );

    let other = daemon_ipc::handle_request(&state, "boot-token", request(0, "independent")).await;
    assert!(
        other.error.is_none(),
        "capacity must be isolated by stable target"
    );

    let mut rows = state
        .store
        .conn
        .query(
            "SELECT COUNT(*) FROM command_intents WHERE kind = 'harness.prompt' \
             AND status = 'pending' AND json_extract(request_json, '$.agentId') = 'a_bounded'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        100
    );
}

#[tokio::test]
async fn shutdown_fence_rejects_new_enqueue_before_durable_acceptance() {
    let state = state().await;
    command_worker::begin_shutdown(&state).await;
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-after-shutdown-fence".into(),
        caller: None,
        call: DaemonIpcCall::Enqueue {
            command_id: "cmd-after-shutdown-fence".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            params: serde_json::json!({
                "name": "ipc-agent",
                "text": "must retry against the next daemon",
                "clientMessageId": "client-after-shutdown-fence"
            }),
            idempotency_key: Some("client-after-shutdown-fence".into()),
            retry_failed: false,
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    let error = response
        .error
        .expect("post-fence ingress must fail before durable acceptance");
    assert_eq!(error.code, nexus_contracts::codes::INTERNAL_ERROR);
    assert!(error.message.contains("shutting down"));
    assert!(
        CommandIntents::new(&state.store)
            .get("cmd-after-shutdown-fence")
            .await
            .unwrap()
            .is_none(),
        "a rejected post-fence command must leave no durable row"
    );
}

#[tokio::test]
async fn wrong_boot_token_is_rejected_before_command_insert() {
    let state = state().await;
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "stale-token".into(),
        request_id: "rpc-stale".into(),
        caller: None,
        call: DaemonIpcCall::Command {
            command_id: "cmd-must-not-exist".into(),
            kind: nexus_store::command_kinds::identity::REGISTER.into(),
            params: serde_json::to_value(register_request()).unwrap(),
            idempotency_key: None,
        },
    };

    let response = daemon_ipc::handle_request(&state, "current-token", request).await;
    assert_eq!(
        response.error.unwrap().code,
        nexus_contracts::codes::UNAUTHORIZED
    );
    assert!(CommandIntents::new(&state.store)
        .get("cmd-must-not-exist")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn query_call_routes_inside_daemon_without_creating_command_row() {
    let state = state().await;
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-whoami".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "metadata-only".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::Value::Null,
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let whoami: Whoami = serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(whoami.session_id.0, "local-operator");
    assert_eq!(whoami.tier, Tier::Admin);

    let mut rows = state
        .store
        .conn
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}

#[tokio::test]
async fn pact_recorder_requires_operator_session_and_preserves_event_target() {
    let state = state().await;
    let request: DaemonIpcRequest = serde_json::from_value(serde_json::json!({
        "version": DAEMON_IPC_PROTOCOL_VERSION, "token": "boot-token", "requestId": "pact-test",
        "caller": {
            "name": "pact-recorder", "project": "default", "kind": "human", "locality": "local",
            "access": "local-operator", "tier": "admin", "sessionId": "local-operator"
        },
        "call": {"mode": "query", "method": "proxy.event", "params": {
            "kind": "pact_recorded", "tier": "pact", "agentId": "a_1",
            "sessionId": "s_1", "clientMessageId": "cm-wire-1", "ts": 9999
        }}
    }))
    .unwrap();
    let mut legacy = request.clone();
    legacy.caller.as_mut().unwrap().session_id = None;
    legacy.request_id = "pact-missing-session".into();
    let denied = daemon_ipc::handle_request(&state, "boot-token", legacy).await;
    assert_eq!(denied.error.unwrap().code, nexus_contracts::codes::UNAUTHORIZED);

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let ack = response.result.unwrap();
    assert_eq!(ack["accepted"], true);
    assert_eq!(ack["sessionId"], "s_1");
    assert_eq!(ack["state"], "in_context");
    assert_eq!(ack["confirmedBy"], "pact");
}

#[tokio::test]
async fn local_daemon_status_query_reads_store_inside_owner_process() {
    let state = state().await;
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-daemon-status".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.daemon.storeStatus".into(),
            params: serde_json::Value::Null,
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let result = response.result.unwrap();
    assert_eq!(result["wedgedIntents"], 0);
    assert_eq!(result["deadLetterCount"], 0);
    assert_eq!(result["laneDepths"], serde_json::json!([]));
    assert_eq!(result["transportPairs"], serde_json::json!([]));
}

#[tokio::test]
async fn local_operator_can_show_and_hot_apply_gateway_delivery_mode() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.gateway_projection.delivery_mode = GatewayProjectionDeliveryMode::BestEffort;
    let publisher = GatewayStreamPublisher::new_with_projection_config(
        16,
        config.gateway_projection,
        "epoch-before",
    );
    let state = AppState::wire_pty_with_gateway_stream(store, &config, Some(publisher));
    let caller = DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    };
    let query = |request_id: &str, method: &str, params: serde_json::Value| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: request_id.into(),
        caller: Some(caller.clone()),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };

    let show = daemon_ipc::handle_request(
        &state,
        "boot-token",
        query(
            "gateway-mode-show",
            "local.gateway.deliveryMode.show",
            serde_json::Value::Null,
        ),
    )
    .await;
    assert!(show.error.is_none(), "{:?}", show.error);
    let show = show.result.unwrap();
    assert_eq!(show["effective"], "best_effort");
    assert_eq!(show["daemonEpoch"], "epoch-before");

    let set = daemon_ipc::handle_request(
        &state,
        "boot-token",
        query(
            "gateway-mode-set",
            "local.gateway.deliveryMode.set",
            serde_json::json!({ "deliveryMode": "buffered" }),
        ),
    )
    .await;
    assert!(set.error.is_none(), "{:?}", set.error);
    let set = set.result.unwrap();
    assert_eq!(set["effective"], "buffered");
    assert_ne!(set["daemonEpoch"], "epoch-before");
    assert_eq!(set["resyncRequired"], true);

    let invalid = daemon_ipc::handle_request(
        &state,
        "boot-token",
        query(
            "gateway-mode-invalid",
            "local.gateway.deliveryMode.set",
            serde_json::json!({ "deliveryMode": "lossy-maybe" }),
        ),
    )
    .await;
    assert_eq!(
        invalid.error.expect("unsupported mode must fail").code,
        nexus_contracts::codes::INVALID_PARAMS
    );
}

#[tokio::test]
async fn local_gateway_read_executes_select_inside_the_daemon_and_rejects_writes() {
    let state = state().await;
    let caller = DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    };
    let query = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-local-read".into(),
        caller: Some(caller.clone()),
        call: DaemonIpcCall::Query {
            method: "local.store.read".into(),
            params: serde_json::json!({
                "sql": "SELECT 41 + ?1 AS answer, ?2 AS label",
                "args": [1, "daemon-owned"]
            }),
        },
    };
    let response = daemon_ipc::handle_request(&state, "boot-token", query).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(
        response.result.unwrap(),
        serde_json::json!({
            "columns": ["answer", "label"],
            "rows": [[42, "daemon-owned"]],
            "rowsAffected": 0
        })
    );

    let write = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-local-write-rejected".into(),
        caller: Some(caller),
        call: DaemonIpcCall::Query {
            method: "local.store.read".into(),
            params: serde_json::json!({
                "sql": "UPDATE sessions SET presence = 'offline'",
                "args": []
            }),
        },
    };
    let response = daemon_ipc::handle_request(&state, "boot-token", write).await;
    assert_eq!(
        response.error.expect("write-shaped read must fail").code,
        nexus_contracts::codes::INVALID_PARAMS
    );
}

#[tokio::test]
async fn legacy_gateway_export_is_bounded_typed_and_cursor_paginated() {
    let state = state().await;
    state
        .store
        .conn
        .execute(
            "INSERT INTO messages (message_id, from_name, kind, body, provenance, project, created_at) \
             VALUES ('m-export-1', 'alpha', 'dm', 'one', '{}', 'metadata-only', 1), \
                    ('m-export-2', 'alpha', 'dm', 'two', '{}', 'metadata-only', 2)",
            (),
        )
        .await
        .unwrap();
    let request = |request_id: &str, cursor: Option<&str>| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: request_id.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "metadata-only".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.store.export".into(),
            params: serde_json::json!({
                "kind": "messages",
                "cursor": cursor,
                "limit": 1,
            }),
        },
    };

    let first = daemon_ipc::handle_request(&state, "boot-token", request("export-1", None)).await;
    assert!(first.error.is_none(), "{:?}", first.error);
    let first = first.result.unwrap();
    assert_eq!(first["kind"], "messages");
    assert_eq!(first["authority"], "transport");
    assert_eq!(first["rows"].as_array().unwrap().len(), 1);
    assert_eq!(first["rows"][0]["message_id"], "m-export-1");
    assert!(first["rows"][0].get("_cursor").is_none());
    let cursor = first["nextCursor"].as_str().expect("next cursor");

    let second =
        daemon_ipc::handle_request(&state, "boot-token", request("export-2", Some(cursor))).await;
    assert!(second.error.is_none(), "{:?}", second.error);
    let second = second.result.unwrap();
    assert_eq!(second["authority"], "transport");
    assert_eq!(second["rows"][0]["message_id"], "m-export-2");

    let invalid = DaemonIpcRequest {
        call: DaemonIpcCall::Query {
            method: "local.store.export".into(),
            params: serde_json::json!({ "kind": "command_intents", "limit": 10 }),
        },
        ..request("export-invalid", None)
    };
    let invalid = daemon_ipc::handle_request(&state, "boot-token", invalid).await;
    assert_eq!(
        invalid.error.unwrap().code,
        nexus_contracts::codes::INVALID_PARAMS
    );
}

#[tokio::test]
async fn local_store_export_identities_reads_identity_authority_across_projects() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_online_default".into(),
            project: "default".into(),
            name: Some("alpha".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: None,
            owner: None,
        })
        .await
        .unwrap();
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_offline_other".into(),
            project: "ops".into(),
            name: Some("beta".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: None,
            owner: None,
        })
        .await
        .unwrap();
    Agents::new(&state.store)
        .disable("a_offline_other")
        .await
        .unwrap();

    let request = |request_id: &str, cursor: Option<&str>| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: request_id.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.store.export".into(),
            params: serde_json::json!({
                "kind": "identities",
                "cursor": cursor,
                "limit": 1,
            }),
        },
    };

    let first =
        daemon_ipc::handle_request(&state, "boot-token", request("id-export-1", None)).await;
    assert!(first.error.is_none(), "{:?}", first.error);
    let first = first.result.unwrap();
    assert_eq!(first["kind"], "identities");
    assert_eq!(first["authority"], "identity");
    assert_eq!(first["rows"].as_array().unwrap().len(), 1);
    let cursor = first["nextCursor"].as_str().expect("next cursor");

    let second =
        daemon_ipc::handle_request(&state, "boot-token", request("id-export-2", Some(cursor)))
            .await;
    assert!(second.error.is_none(), "{:?}", second.error);
    let second = second.result.unwrap();
    assert_eq!(second["kind"], "identities");
    assert_eq!(second["authority"], "identity");
    assert!(second["nextCursor"].is_null());

    let mut exported_ids = vec![
        first["rows"][0]["agent_id"].as_str().unwrap().to_string(),
        second["rows"][0]["agent_id"].as_str().unwrap().to_string(),
    ];
    exported_ids.sort();
    assert_eq!(
        exported_ids,
        vec![
            "a_offline_other".to_string(),
            "a_online_default".to_string()
        ]
    );
}

#[tokio::test]
async fn local_store_export_empty_identities_still_declares_identity_authority() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "id-export-empty".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.store.export".into(),
            params: serde_json::json!({
                "kind": "identities",
                "cursor": null,
                "limit": 100,
            }),
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let result = response.result.unwrap();
    assert_eq!(result["kind"], "identities");
    assert_eq!(result["authority"], "identity");
    assert_eq!(result["rows"], serde_json::json!([]));
    assert!(result["nextCursor"].is_null());
}

#[tokio::test]
async fn local_queue_mutation_executes_atomically_inside_the_daemon_owner() {
    let original = state().await;
    let state = AppState::wire_with_turn_exec(
        original.store.clone(),
        &Config::default(),
        Arc::new(ObservedQueueExec { session: "s_queue" }),
    );
    state
        .store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, created_at) \
             VALUES ('s_queue', 'a_queue', 'queue-agent', 'codex', 'agent', 'codex-appserver', 'runtime-label', 1)",
            (),
        )
        .await
        .unwrap();
    state
        .store
        .conn
        .execute(
            "INSERT INTO agent_session_turns VALUES \
             ('turn_queue', 's_queue', 'streaming', 1, 1, 1, 1, NULL)",
            (),
        )
        .await
        .unwrap();
    CommandIntents::new(&state.store)
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "cmd_queue_redirect".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "accepted-label".into(),
            caller_name: "Alex".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cm_queue_redirect".into()),
            request_json: serde_json::json!({
                "name": "queue-agent",
                "agentId": "a_queue",
                "text": "redirect me",
                "clientMessageId": "cm_queue_redirect"
            })
            .to_string(),
            created_at: 1,
        })
        .await
        .unwrap();
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-queue-mutate".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Nexus Gateway".into()),
            project: "caller-label".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.sessionQueue.mutate".into(),
            params: serde_json::json!({
                "project": "target-label",
                "now": 9_000,
                "request": {
                    "name": "queue-agent",
                    "agentId": "a_queue",
                    "action": "redirect_now",
                    "clientMutationId": "mut_queue_redirect",
                    "commandId": "cmd_queue_redirect",
                    "expectedRevision": 1,
                    "commandIds": [],
                    "expectedRevisions": []
                }
            }),
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(response.result.as_ref().unwrap()["status"], 200);
    assert_eq!(response.result.as_ref().unwrap()["body"]["state"], "queued");
    assert_eq!(
        response.result.as_ref().unwrap()["body"]["steerCapability"],
        "native_steer"
    );
    let row = CommandIntents::new(&state.store)
        .get("cmd_queue_redirect")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.kind, nexus_store::command_kinds::harness::STEER);
    assert_eq!(row.revision, 2);
}

#[tokio::test]
async fn authenticated_daemon_query_treats_the_registered_session_agent_id_as_exclusive() {
    let state = state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_alias_owner".into(),
            project: "alias-project".into(),
            name: Some("a_missing_registered_owner".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    for (session_id, name, project, client_key, agent_id) in [
        (
            "s_alias_owner",
            "a_missing_registered_owner",
            "alias-project",
            "ck_alias_owner",
            "a_alias_owner",
        ),
        (
            "s_registered_missing_owner",
            "registered-caller",
            "actual-project",
            "ck_registered_missing_owner",
            "a_missing_registered_owner",
        ),
    ] {
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId(session_id.into()),
                name: Some(name.into()),
                agent: Some("other".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("hs_{session_id}")),
                client_key: Some(client_key.into()),
                cwd: None,
                project: project.into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .set_agent_id(&SessionId(session_id.into()), agent_id)
            .await
            .unwrap();
    }

    let response = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "rpc-exclusive-stored-agent".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("stale-display".into()),
                project: "stale-project-metadata".into(),
                session_id: None,
                agent_id: None,
                runtime_id: None,
                client_key: Some("ck_registered_missing_owner".into()),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                principal_id: None,
                tier: Tier::Agent,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::json!({}),
            },
        },
    )
    .await;

    let error = response
        .error
        .expect("missing stored agent id must fail closed");
    assert!(matches!(
        error.code,
        nexus_contracts::codes::NOT_FOUND | nexus_contracts::codes::UNAUTHORIZED
    ));
    assert_ne!(
        response.result,
        Some(serde_json::json!({ "agentId": "a_alias_owner" }))
    );
}

#[tokio::test]
async fn local_queue_read_returns_typed_snapshot_and_transitions_without_raw_store_access() {
    let state = state().await;
    state
        .store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, created_at) \
             VALUES ('s_queue_read', 'a_queue_read', 'queue-reader', 'codex', 'agent', \
             'codex-appserver', 'default', 1)",
            (),
        )
        .await
        .unwrap();
    CommandIntents::new(&state.store)
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "cmd_queue_read".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Alex".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cm_queue_read".into()),
            request_json: serde_json::json!({
                "name": "queue-reader",
                "agentId": "a_queue_read",
                "text": "read me",
                "clientMessageId": "cm_queue_read"
            })
            .to_string(),
            created_at: 1,
        })
        .await
        .unwrap();
    let caller = DaemonIpcCaller {
        name: Some("Nexus Gateway".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    };
    let read = |request_id: &str, params: serde_json::Value| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: request_id.into(),
        caller: Some(caller.clone()),
        call: DaemonIpcCall::Query {
            method: "local.sessionQueue.read".into(),
            params,
        },
    };

    let snapshot = daemon_ipc::handle_request(
        &state,
        "boot-token",
        read(
            "rpc-queue-snapshot",
            serde_json::json!({
                "project": "other-metadata",
                "agentId": "a_queue_read"
            }),
        ),
    )
    .await;
    assert!(snapshot.error.is_none(), "{:?}", snapshot.error);
    let snapshot = snapshot.result.unwrap();
    assert_eq!(snapshot["target"], "queue-reader");
    assert_eq!(snapshot["sessionId"], "s_queue_read");
    assert_eq!(
        snapshot["observation"],
        serde_json::json!({
            "sessionId":"s_queue_read", "state":"unavailable", "steerCapability":"none"
        })
    );
    assert_eq!(snapshot["steerCapability"], "none");
    assert_eq!(snapshot["commands"][0]["commandId"], "cmd_queue_read");
    assert_eq!(snapshot["commands"][0]["state"], "queued");
    state.store.identity_conn().execute_batch(
        "INSERT INTO agents (agent_id, project, name, tier, created_at) VALUES ('a_queue_read', 'default', 'queue-reader', 'agent', 1);
         INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES ('s_queue_read', 'a_queue_read', 'codex', 1, 1);"
    ).await.unwrap();
    for (client_id, expected_len) in [("cm_queue_read", 1), ("absent", 0)] {
        let lookup = daemon_ipc::handle_request(&state, "boot-token", read("submission-lookup", serde_json::json!({
            "project":"default", "requester":caller,
            "agentId":"a_queue_read", "expectedSessionId":"s_queue_read", "clientMessageId":client_id
        }))).await;
        assert!(lookup.error.is_none(), "{:?}", lookup.error);
        let body = lookup.result.unwrap();
        assert_eq!(body["commands"].as_array().unwrap().len(), expected_len);
        if expected_len == 1 {
            assert_eq!(body["commands"][0]["correlationOwned"], true);
            assert_eq!(body["commands"][0]["commandId"], "cmd_queue_read");
        }
    }
    for params in [
        serde_json::json!({"agentId":"a_queue_read", "clientMessageId":"cm_queue_read"}),
        serde_json::json!({"agentId":"a_queue_read", "expectedSessionId":"s_queue_read", "clientMessageId":""}),
        serde_json::json!({"agentId":"a_queue_read", "expectedSessionId":"s_queue_read", "clientMessageId":null}),
    ] {
        let invalid_lookup = daemon_ipc::handle_request(
            &state,
            "boot-token",
            read("invalid-submission-lookup", params),
        )
        .await;
        assert!(
            invalid_lookup.error.is_some(),
            "original-ID lookup requires exact scope and valid ID"
        );
    }
    assert_eq!(
        snapshot["commands"][0]["correlationOwned"], false,
        "the Gateway transport marker is not the requesting human"
    );
    for selector in [
        serde_json::json!(""),
        serde_json::json!(null),
        serde_json::json!(123),
    ] {
        let malformed = daemon_ipc::handle_request(
            &state,
            "boot-token",
            read(
                "bad-exact",
                serde_json::json!({"agentId":"a_queue_read", "expectedSessionId": selector}),
            ),
        )
        .await;
        assert_eq!(
            malformed.error.unwrap().code,
            nexus_contracts::codes::INVALID_PARAMS
        );
    }

    let stale_name = daemon_ipc::handle_request(
        &state,
        "boot-token",
        read(
            "rpc-queue-stale-name",
            serde_json::json!({
                "project": "stale-project-metadata",
                "name": "stale-display-name",
                "agentId": "a_queue_read"
            }),
        ),
    )
    .await;
    assert!(stale_name.error.is_none(), "{:?}", stale_name.error);
    let stale_name = stale_name.result.unwrap();
    assert_eq!(stale_name["target"], "queue-reader");
    assert_eq!(stale_name["sessionId"], "s_queue_read");
    assert_eq!(stale_name["commands"][0]["commandId"], "cmd_queue_read");

    let events = daemon_ipc::handle_request(
        &state,
        "boot-token",
        read(
            "rpc-queue-events",
            serde_json::json!({ "project": "other-metadata", "eventsAfter": 0 }),
        ),
    )
    .await;
    assert!(events.error.is_none(), "{:?}", events.error);
    assert_eq!(
        events.result.unwrap()["events"][0]["commandId"],
        "cmd_queue_read"
    );

    let name_fallback = daemon_ipc::handle_request(
        &state,
        "boot-token",
        read(
            "rpc-queue-name-fallback",
            serde_json::json!({
                "project": "other-metadata",
                "name": "queue-reader"
            }),
        ),
    )
    .await;
    assert!(name_fallback.error.is_none(), "{:?}", name_fallback.error);
    assert_eq!(name_fallback.result.unwrap()["sessionId"], "s_queue_read");

    let unauthorized = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "rpc-queue-unauthorized".into(),
            caller: None,
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "name": "queue-reader"
                }),
            },
        },
    )
    .await;
    assert_eq!(
        unauthorized.error.unwrap().code,
        nexus_contracts::codes::UNAUTHORIZED
    );
}

#[tokio::test]
async fn local_human_read_settlement_updates_only_the_authenticated_session_rows() {
    let state = state().await;
    state
        .store
        .conn
        .execute_batch(
            "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, state) VALUES
             ('f_human_1', 'm_human_1', 'human-session', 'pending'),
             ('f_human_2', 'm_human_2', 'human-session', 'notified'),
             ('f_other', 'm_human_1', 'other-session', 'pending');",
        )
        .await
        .unwrap();
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-human-read".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Nexus Gateway".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.humanRead.markDelivered".into(),
            params: serde_json::json!({
                "sessionId": "human-session",
                "messageIds": ["m_human_1", "m_human_2"],
                "now": 9_000
            }),
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(response.result.unwrap()["changed"], 2);
    let mut rows = state
        .store
        .conn
        .query(
            "SELECT state FROM in_flight WHERE in_flight_id = 'f_other'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        "pending"
    );
}

#[tokio::test]
async fn legacy_mcp_identity_resolution_runs_inside_daemon_store_owner() {
    let state = state().await;
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-mcp-identity".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.mcp.resolveIdentity".into(),
            params: serde_json::json!({
                "name": "legacy-mcp",
                "project": "metadata-only",
                "agent": "claude",
                "claudeSessionId": null
            }),
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let identity: RegisterRequest = serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(identity.name.as_deref(), Some("legacy-mcp"));
    assert_eq!(identity.client_key, "mcp:legacy-mcp");
    assert_eq!(identity.harness, hid("claude"));
}

#[tokio::test]
async fn registered_query_caller_is_canonicalized_by_client_key_after_rename() {
    let state = state().await;
    let registered = state.identity.register(register_request()).await.unwrap();
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-agent-whoami".into(),
        caller: Some(DaemonIpcCaller {
            // A running harness keeps its launch-time environment after an operator renames it.
            // The stable client key must resolve the current name instead of rejecting this stale
            // display label as authentication evidence.
            name: Some("stale-before-rename".into()),
            project: "metadata-only".into(),
            session_id: Some(registered.session_id.0.clone()),
            agent_id: registered.agent_id.as_ref().map(|id| id.0.clone()),
            runtime_id: Some(registered.session_id.0.clone()),
            client_key: Some("client-ipc-agent".into()),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::Value::Null,
        },
    };

    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let whoami: Whoami = serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(whoami.name.as_deref(), Some("ipc-agent"));
    assert_eq!(whoami.session_id, registered.session_id);
}

#[tokio::test]
async fn registered_human_command_caller_does_not_resolve_through_same_name_agent() {
    let state = state().await;
    DaemonState::new(&state.store)
        .set_boot_epoch("boot_same_name_human", 1)
        .await
        .unwrap();
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_same_name_agent".into(),
            project: "default".into(),
            name: Some("Operator".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("admin".into()),
            owner: None,
        })
        .await
        .unwrap();
    let registered = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("Operator".into()),
            harness: hid("other"),
            harness_session_id: "hs_gateway_human".into(),
            project: "default".into(),
            client_key: "gateway-human-client".into(),
            runtime_credential: None,
            tier: Tier::Admin,
            kind: Some(Kind::Human),
            locality: Locality::Local,
            access: Some("admin".into()),
            role: None,
            cwd: None,
        })
        .await
        .unwrap();

    let response = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "rpc-same-name-human".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("Operator".into()),
                project: "default".into(),
                session_id: Some(registered.session_id.0.clone()),
                agent_id: None,
                runtime_id: Some(registered.session_id.0.clone()),
                client_key: Some("gateway-human-client".into()),
                kind: Kind::Human,
                locality: Locality::Local,
                access: Some("admin".into()),
                principal_id: Some("h_gateway_human".into()),
                tier: Tier::Admin,
                device_authority: None,
            }),
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd-same-name-human".into(),
                kind: nexus_store::command_kinds::message_post::SEND.into(),
                params: serde_json::json!({
                    "to": {"verb": "dm", "name": "ipc-agent"},
                    "body": "human caller remains bound to its exact client-key session"
                }),
                idempotency_key: None,
                retry_failed: false,
            },
        },
    )
    .await;

    assert!(response.error.is_none(), "{:?}", response.error);
    let row = CommandIntents::new(&state.store)
        .get("cmd-same-name-human")
        .await
        .unwrap()
        .expect("durable human command row");
    assert_eq!(row.caller_name, "Operator");
    assert_eq!(
        row.caller_session_id.as_deref(),
        Some(registered.session_id.0.as_str())
    );
    assert_eq!(row.caller_agent_id, None);
    assert_eq!(
        row.caller_client_key,
        Some(nexus_store::client_key::hash("gateway-human-client"))
    );
    assert_eq!(row.caller_principal_id.as_deref(), Some("h_gateway_human"));
    assert_eq!(row.caller_kind.as_deref(), Some("local.human"));
}

#[tokio::test]
async fn registered_query_caller_prefers_the_authenticated_session_agent_id_over_a_reused_name() {
    let state = state().await;
    state
        .store
        .conn
        .execute("DROP INDEX idx_sessions_name", ())
        .await
        .unwrap();
    for (agent_id, name) in [
        ("a_stable_ipc", "current-name"),
        ("a_wrong_ipc", "reused-name"),
    ] {
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: agent_id.into(),
                project: "identity-metadata".into(),
                name: Some(name.into()),
                default_harness: Some("opencode".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
    }
    for (session_id, agent_id, client_key) in [
        ("s_stable_ipc", "a_stable_ipc", "ck_stable_ipc"),
        ("s_wrong_ipc", "a_wrong_ipc", "ck_wrong_ipc"),
    ] {
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId(session_id.into()),
                name: Some("reused-name".into()),
                agent: Some("opencode".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some(client_key.into()),
                cwd: None,
                project: "transport-metadata".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .set_agent_id(&SessionId(session_id.into()), agent_id)
            .await
            .unwrap();
    }

    let response = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "rpc-stable-ipc-whoami".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("reused-name".into()),
                project: "stale-caller-metadata".into(),
                session_id: Some("s_stable_ipc".into()),
                agent_id: None,
                runtime_id: Some("s_stable_ipc".into()),
                client_key: Some("ck_stable_ipc".into()),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                principal_id: None,
                tier: Tier::Agent,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::Value::Null,
            },
        },
    )
    .await;

    assert!(response.error.is_none(), "{:?}", response.error);
    let whoami: Whoami = serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(whoami.agent_id, Some(AgentId("a_stable_ipc".into())));
    assert_eq!(whoami.name.as_deref(), Some("current-name"));
}

#[tokio::test]
async fn wsl_ambient_whoami_resolves_renamed_agent_by_stable_identity() {
    let state = state().await;
    let session_id = SessionId("s_wsl-agent".into());
    let agent_id = "a_s_wsl-agent";
    let client_key = "client-wsl-agent";
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some("after-rename".into()),
            default_harness: Some("opencode".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("after-rename".into()),
            agent: Some("opencode".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(client_key.into()),
            cwd: Some("/mnt/c/Users/tester/project".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&session_id, agent_id)
        .await
        .unwrap();

    let ambient = with_test_env_vars(
        &[
            ("WSL_DISTRO_NAME", Some("Ubuntu")),
            ("WSL_INTEROP", Some("/run/WSL/1_interop")),
            ("NEXUS_NAME", Some("before-rename")),
            ("NEXUS_AGENT_ID", Some(agent_id)),
            ("NEXUS_CLIENT_KEY", Some(client_key)),
            ("NEXUS_SESSION_ID", Some("s_wsl-agent")),
            ("NEXUS_PROJECT", Some("default")),
            ("NEXUS_AGENT", Some("opencode")),
        ],
        || {
            nexus::cli::ambient::identity_from_env_result()
                .unwrap()
                .unwrap()
        },
    );
    let fallback_name = ambient
        .name
        .clone()
        .or_else(|| ambient.agent_id.as_ref().map(|id| id.0.clone()))
        .unwrap_or_else(|| ambient.client_key.clone());
    let response = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "rpc-wsl-whoami".into(),
            caller: Some(DaemonIpcCaller {
                name: Some(fallback_name),
                project: ambient.project,
                session_id: None,
                agent_id: None,
                runtime_id: None,
                client_key: Some(ambient.client_key),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                principal_id: None,
                tier: Tier::Agent,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::Value::Null,
            },
        },
    )
    .await;

    assert!(response.error.is_none(), "{:?}", response.error);
    let whoami: Whoami = serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(whoami.name.as_deref(), Some("after-rename"));
    assert_eq!(whoami.session_id, session_id);
    assert_eq!(
        whoami.agent_id.as_ref().map(|id| id.0.as_str()),
        Some(agent_id)
    );
}

#[tokio::test]
async fn unnamed_registered_query_caller_resolves_whoami_by_stable_agent_id() {
    let state = state().await;
    let session_id = SessionId("s_unnamed-ipc-agent".into());
    let agent_id = "a_s_unnamed-ipc-agent";
    let client_key = "client-unnamed-ipc-agent";
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "metadata-only".into(),
            name: None,
            default_harness: Some("opencode".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: None,
            agent: Some("opencode".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(client_key.into()),
            cwd: None,
            project: "metadata-only".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&session_id, agent_id)
        .await
        .unwrap();

    let response = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "rpc-unnamed-agent-whoami".into(),
            caller: Some(DaemonIpcCaller {
                // This is the fallback emitted by an unnamed launch's ambient CLI identity.
                name: Some(agent_id.into()),
                project: "metadata-only".into(),
                session_id: None,
                agent_id: None,
                runtime_id: None,
                client_key: Some(client_key.into()),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                principal_id: None,
                tier: Tier::Agent,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::Value::Null,
            },
        },
    )
    .await;

    assert!(response.error.is_none(), "{:?}", response.error);
    let whoami: Whoami = serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(
        whoami.agent_id.as_ref().map(|id| id.0.as_str()),
        Some(agent_id)
    );
    assert_eq!(whoami.name, None);
    assert_eq!(whoami.session_id, session_id);
}

#[tokio::test]
async fn bounded_binary_frame_roundtrips_over_one_local_connection() {
    let state = state().await;
    let (mut client, server) = tokio::io::duplex(16 * 1024);
    let task = tokio::spawn(async move {
        daemon_ipc::serve_connection(server, state, "boot-token".into()).await
    });
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-framed".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "metadata-only".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::Value::Null,
        },
    };

    daemon_ipc::write_request_frame(&mut client, &request)
        .await
        .unwrap();
    let response = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert_eq!(response.request_id, "rpc-framed");
    assert!(response.error.is_none());
    task.await.unwrap().unwrap();
}

// Poll the real router on a Tokio worker's default stack, rather than the test
// harness thread. Even a rejected method must not overflow the daemon stack.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn routed_ipc_request_fits_default_worker_stack() {
    let state = state().await;
    let (mut client, server) = tokio::io::duplex(16 * 1024);
    let task = tokio::spawn(async move {
        daemon_ipc::serve_connection(server, state, "boot-token".into()).await
    });
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "stack-regression".into(),
        caller: Some(queue_operator()),
        call: DaemonIpcCall::Query {
            method: "stack-regression.unknown".into(),
            params: serde_json::Value::Null,
        },
    };
    daemon_ipc::write_request_frame(&mut client, &request)
        .await
        .unwrap();
    let response = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert_eq!(response.request_id, "stack-regression");
    assert_eq!(
        response.error.unwrap().code,
        nexus_contracts::codes::METHOD_NOT_FOUND
    );
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn request_router_does_not_embed_launch_state_in_every_caller() {
    let state = state().await;
    let future = nexus::daemon::routing::route_request(
        &state,
        None,
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "stack-regression.unknown".into(),
            params: None,
        },
    );
    let bytes = std::mem::size_of_val(&future);
    assert!(
        bytes <= 16 * 1024,
        "router future embeds {bytes} bytes in every IPC/worker caller"
    );
    assert_eq!(
        future.await.error.unwrap().code,
        nexus_contracts::codes::METHOD_NOT_FOUND
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn attach_command_fits_default_worker_stack() {
    command_fits_default_worker_stack(
        nexus_store::command_kinds::identity::ATTACH,
        serde_json::json!({"sessionId":"missing-disposable-session"}),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn launch_command_fits_default_worker_stack() {
    command_fits_default_worker_stack(
        nexus_store::command_kinds::harness::LAUNCH,
        serde_json::json!({"kind":"claude", "name":"stack-disabled", "headless":false}),
    )
    .await;
}

async fn command_fits_default_worker_stack(kind: &str, params: serde_json::Value) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    // Reach headed launch dispatch, but reject identity before any process can start.
    store.identity_conn().execute_batch("INSERT INTO agents (agent_id, project, name, tier, created_at, disabled_at) VALUES ('a_stack_disabled','default','stack-disabled','agent',1,1)").await.unwrap();
    let state = AppState::wire_pty(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    CommandIntents::new(&state.store)
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "stack-attach".into(),
            kind: kind.into(),
            project: "default".into(),
            caller_name: "Local Operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("local.human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: None,
            request_json: params.to_string(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    let worker = command_worker::spawn(state.clone());
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let row = CommandIntents::new(&state.store)
                .get("stack-attach")
                .await
                .unwrap()
                .unwrap();
            if row.status == "error" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    command_worker::begin_shutdown(&state).await;
    tokio::time::timeout(Duration::from_secs(3), worker)
        .await
        .unwrap()
        .unwrap();
    let row = CommandIntents::new(&state.store)
        .get("stack-attach")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "error");
}

#[cfg(unix)]
#[test]
fn headed_rebind_through_worker_fits_default_stack() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let nexus_home = temp.path().join("nexus-home");
    let work_dir = temp.path().join("workspace");
    std::fs::create_dir(&nexus_home).unwrap();
    std::fs::create_dir(&work_dir).unwrap();
    let bin = temp.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let fake = bin.join("claude");
    // Inert PTY peer: no provider, hooks, prompt, or operator session.
    std::fs::write(&fake, "#!/bin/sh\nexec /bin/cat\n").unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = format!("{}:/usr/bin:/bin", bin.display());
    with_test_env_vars(
        &[("PATH", Some(&path)), ("NEXUS_HOME", nexus_home.to_str())],
        || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_stack_size(2 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
            let store = Arc::new(Store::open(":memory:").await.unwrap());
            store.migrate().await.unwrap();
            let state = AppState::wire_pty(store.clone(), &Config::default());
            state.wait_for_runtime_identity_ready().await.unwrap();
            store.conn.execute_batch("INSERT INTO sessions (session_id,name,agent,kind,tier,project,created_at,presence) VALUES ('s_stack_old','stack-rebind','claude','local.agent','agent','default',1,'offline')").await.unwrap();
            CommandIntents::new(&store).insert_pending(nexus_store::repos::NewCommandIntent {
                command_id:"stack-rebind".into(), kind:nexus_store::command_kinds::harness::LAUNCH.into(),
                project:"default".into(), caller_name:"Local Operator".into(),
                caller_session_id:Some("local-operator".into()), caller_runtime_id:Some("local-operator".into()),
                caller_agent_id:None, caller_client_key:None, caller_principal_id:None,
                caller_kind:Some("local.human".into()), caller_tier:Some("admin".into()),
                idempotency_key:None, created_at:nexus_common::now(),
                request_json:serde_json::json!({"kind":"claude","name":"stack-rebind","headless":false,"backend":"pty","cwd":work_dir}).to_string(),
            }).await.unwrap();
            let worker = command_worker::spawn(state.clone());
            let row = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let row = CommandIntents::new(&store).get("stack-rebind").await.unwrap().unwrap();
                    if row.status == "done" || row.status == "error" { break row; }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap();
            state.teardown_harness("stack-rebind", "default").await;
            command_worker::begin_shutdown(&state).await;
            tokio::time::timeout(Duration::from_secs(3), worker).await.unwrap().unwrap();
            assert_eq!(row.status, "done", "{:?}", row.error_json);
            let session = Sessions::new(&store).find_by_name("default", "stack-rebind").await.unwrap().unwrap();
            assert_ne!(session.session_id.0, "s_stack_old");
        });
        },
    );
}

#[cfg(unix)]
fn short_ipc_temp_dir() -> std::path::PathBuf {
    std::path::PathBuf::from("/tmp")
}

#[cfg(unix)]
#[tokio::test]
async fn unix_listener_publishes_boot_manifest_and_serves_real_client() {
    let state = state().await;
    let home = short_ipc_temp_dir().join(format!(
        "nexus-daemon-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state, "boot-test".into(), &home).unwrap();
    let endpoint = daemon_ipc::read_daemon_ipc_endpoint(&home).expect("endpoint manifest");
    assert_eq!(endpoint.daemon_boot_id, "boot-test");
    assert_eq!(endpoint.path, handle.endpoint().path);

    let mut stream = tokio::net::UnixStream::connect(&endpoint.path)
        .await
        .unwrap();
    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: endpoint.token,
        request_id: "rpc-real-socket".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "metadata-only".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::Value::Null,
        },
    };
    daemon_ipc::write_request_frame(&mut stream, &request)
        .await
        .unwrap();
    let response = daemon_ipc::read_response_frame(&mut stream).await.unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);

    let response = daemon_ipc::call_daemon_ipc(
        &home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "rpc-client-helper".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("Local Operator".into()),
                project: "metadata-only".into(),
                session_id: Some("local-operator".into()),
                agent_id: None,
                runtime_id: Some("local-operator".into()),
                client_key: None,
                kind: Kind::Human,
                locality: Default::default(),
                access: None,
                principal_id: None,
                tier: Tier::Admin,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::Value::Null,
            },
        },
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    assert_eq!(response.request_id, "rpc-client-helper");
    assert!(response.error.is_none());

    let socket_path = handle.endpoint().path.clone();
    drop(handle);
    assert!(!socket_path.exists());
    assert!(daemon_ipc::read_daemon_ipc_endpoint(&home).is_none());
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn store_client_command_uses_daemon_ipc_without_opening_store() {
    let state = state().await;
    let worker = command_worker::spawn(state.clone());
    let home = short_ipc_temp_dir().join(format!(
        "nexus-store-client-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-client".into(), &home).unwrap();
    let client = StoreClient::from_daemon_for_tests(home.clone());

    let response: RegisterResponse = client
        .command(
            nexus_store::command_kinds::identity::REGISTER,
            &register_request(),
        )
        .await
        .unwrap();
    assert!(!response.session_id.0.is_empty());
    let mut rows = state
        .store
        .conn
        .query(
            "SELECT COUNT(*) FROM command_intents WHERE kind = ?1",
            libsql::params![nexus_store::command_kinds::identity::REGISTER],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        1
    );

    drop(handle);
    worker.abort();
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn read_client_query_uses_daemon_ipc_without_opening_store() {
    let state = state().await;
    let home = short_ipc_temp_dir().join(format!(
        "nexus-read-client-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-read-client".into(), &home).unwrap();
    let client = ReadClient::from_daemon_for_tests(home.clone());

    let whoami = client.whoami().await.unwrap();
    assert_eq!(whoami.session_id.0, "local-operator");
    assert_eq!(whoami.tier, Tier::Admin);

    let mut rows = state
        .store
        .conn
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );

    drop(handle);
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn read_client_members_query_uses_daemon_ipc() {
    let state = state().await;
    let mut registration = register_request();
    registration.project = "default".into();
    let registered = state.identity.register(registration).await.unwrap();
    let home = short_ipc_temp_dir().join(format!(
        "nexus-read-members-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state, "boot-read-members".into(), &home).unwrap();
    let client = ReadClient::from_daemon_for_tests(home.clone());

    let response = client
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: Some(true),
        })
        .await
        .unwrap();
    assert!(response
        .members
        .iter()
        .any(|member| member.session_id == registered.session_id));

    drop(handle);
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn read_client_collection_queries_use_daemon_ipc() {
    let state = state().await;
    let home = short_ipc_temp_dir().join(format!(
        "nexus-read-collections-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle =
        daemon_ipc::spawn_daemon_ipc(state, "boot-read-collections".into(), &home).unwrap();
    let client = ReadClient::from_daemon_for_tests(home.clone());

    assert!(client.threads().await.unwrap().threads.is_empty());
    assert!(client.topics().await.unwrap().topics.is_empty());
    assert!(client.sources().await.unwrap().sources.is_empty());

    drop(handle);
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn read_client_target_queries_use_daemon_while_recall_requires_gateway() {
    let state = state().await;
    let mut registration = register_request();
    registration.project = "default".into();
    state.identity.register(registration).await.unwrap();
    let thread_id = ThreadId("thread-ipc-read".into());
    Threads::new(&state.store)
        .create(&thread_id, "ipc-read-thread", "metadata-only", "ipc-agent")
        .await
        .unwrap();
    Threads::new(&state.store)
        .add_member(&thread_id, "ipc-agent")
        .await
        .unwrap();
    Sources::new(&state.store)
        .create("ipc-source", "test-token", "ipc-topic", nexus_common::now())
        .await
        .unwrap();
    let home = short_ipc_temp_dir().join(format!(
        "nexus-read-targets-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state, "boot-read-targets".into(), &home).unwrap();
    let client = ReadClient::from_daemon_for_tests(home.clone());

    assert_eq!(
        client
            .thread_members("ipc-read-thread")
            .await
            .unwrap()
            .members,
        vec!["ipc-agent"]
    );
    assert_eq!(
        client.source("ipc-source").await.unwrap().name,
        "ipc-source"
    );
    assert_eq!(
        client
            .agent_show("ipc-agent")
            .await
            .unwrap()
            .agent
            .name
            .as_deref(),
        Some("ipc-agent")
    );
    assert_eq!(
        client
            .agent_runtimes("ipc-agent", true)
            .await
            .unwrap()
            .runtimes
            .len(),
        1
    );
    let search_error = client
        .search(SearchRequest {
            query: "nothing".into(),
            mode: SearchMode::Fts,
            limit: Some(5),
            thread: None,
            with: None,
            since: None,
        })
        .await
        .unwrap_err();
    assert!(search_error.message.contains("Gateway unavailable"));
    let history_error = client
        .history(HistoryRequest {
            thread: None,
            with: None,
            topic: None,
            limit: Some(5),
            before: None,
        })
        .await
        .unwrap_err();
    assert!(history_error.message.contains("Gateway unavailable"));
    let read_error = client.message("missing-message").await.unwrap_err();
    assert!(read_error.message.contains("Gateway unavailable"));

    drop(handle);
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn read_client_terminal_queries_execute_inside_daemon() {
    let state = state().await;
    let mut registration = register_request();
    registration.project = "default".into();
    registration.harness = hid("claude");
    registration.harness_session_id = "claude-native-ipc".into();
    let registered = state.identity.register(registration).await.unwrap();
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET transport = 'pty', cwd = '/tmp' WHERE session_id = ?1",
            libsql::params![registered.session_id.0.clone()],
        )
        .await
        .unwrap();
    let home = short_ipc_temp_dir().join(format!(
        "nexus-read-terminal-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state, "boot-read-terminal".into(), &home).unwrap();
    let client = ReadClient::from_daemon_for_tests(home.clone());

    let by_target = client
        .pty_attach_descriptor(&registered.session_id.0)
        .await
        .unwrap();
    assert_eq!(by_target.session_id, registered.session_id);
    let by_session = client
        .pty_attach_descriptor_for_session(&registered.session_id)
        .await
        .unwrap();
    assert_eq!(by_session, by_target);
    let revive = client
        .attach_revive_plan(&registered.session_id.0)
        .await
        .unwrap();
    assert_eq!(revive.session_id, registered.session_id);
    assert_eq!(revive.spawn.kind, hid("claude"));

    drop(handle);
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn read_client_resolve_switch_session_uses_daemon_ipc_without_panicking() {
    let state = state().await;
    let mut registration = register_request();
    registration.project = "default".into();
    registration.harness = hid("claude");
    registration.harness_session_id = "claude-native-switch-ipc".into();
    let registered = state.identity.register(registration.clone()).await.unwrap();
    let agent_id = registered
        .agent_id
        .clone()
        .expect("registered agent carries stable agent_id");

    // Seed a non-agent human session to confirm switch target resolution rejects non-agents.
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_human_switch_target".into()),
            kind: "human".into(),
            name: Some("human-switch-target".into()),
            project: "default".into(),
            client_key: None,
            agent: None,
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            cwd: None,
            transport: None,
        })
        .await
        .unwrap();

    let home = short_ipc_temp_dir().join(format!(
        "nexus-read-switch-ipc-test-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-read-switch".into(), &home).unwrap();
    let client = ReadClient::from_daemon_for_tests(home.clone());

    // 1. Existing agent resolves by name, stable a_* agent id, and canonical s_* session id.
    assert_eq!(
        client.resolve_switch_session("ipc-agent").await.unwrap(),
        registered.session_id
    );
    assert_eq!(
        client.resolve_switch_session(&agent_id.0).await.unwrap(),
        registered.session_id
    );
    assert_eq!(
        client
            .resolve_switch_session(&registered.session_id.0)
            .await
            .unwrap(),
        registered.session_id
    );

    // 2. Missing target fails cleanly with NOT_FOUND instead of panicking.
    let missing = client
        .resolve_switch_session("no-such-agent-xyz")
        .await
        .unwrap_err();
    assert_eq!(missing.code, nexus_contracts::codes::NOT_FOUND);
    assert!(
        missing.message.contains("no-such-agent-xyz"),
        "unexpected missing target error: {}",
        missing.message
    );

    // 3. Empty target fails cleanly with INVALID_PARAMS.
    let empty = client.resolve_switch_session("").await.unwrap_err();
    assert_eq!(empty.code, nexus_contracts::codes::INVALID_PARAMS);

    // 4. Non-agent target fails cleanly with INVALID_PARAMS.
    let non_agent = client
        .resolve_switch_session("human-switch-target")
        .await
        .unwrap_err();
    assert_eq!(non_agent.code, nexus_contracts::codes::INVALID_PARAMS);
    assert!(
        non_agent.message.contains("not an agent runtime"),
        "unexpected non-agent error: {}",
        non_agent.message
    );

    // 5. Non-operator (agent) caller fails closed with UNAUTHORIZED.
    let agent_client = ReadClient::from_daemon_with_identity_for_tests(home.clone(), registration);
    let unauthorized = agent_client
        .resolve_switch_session("ipc-agent")
        .await
        .unwrap_err();
    assert_eq!(unauthorized.code, nexus_contracts::codes::UNAUTHORIZED);

    // 6. Read-only resolution must not enqueue any durable command_intents.
    let mut rows = state
        .store
        .conn
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );

    // 7. Real `nexus switch no-such-agent-xyz --headless` CLI binary crosses daemon IPC cleanly
    //    without panicking in ReadClient::store().
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(["switch", "no-such-agent-xyz", "--headless"])
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", &home)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_NO_AUTOSTART", "1")
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "missing target must exit non-zero"
    );
    assert_ne!(
        output.status.code(),
        Some(101),
        "nexus switch must not panic (exit 101); stderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("panicked") && !stderr.contains("unreachable"),
        "nexus switch must not panic; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("no-such-agent-xyz"),
        "expected clean not-found error mentioning target; stderr:\n{stderr}"
    );

    // 8. `nexus resume <target> --headless` delegates to `switch_target` and must also cross
    //    daemon IPC cleanly without panicking.
    let resume_output = tokio::process::Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(["resume", "no-such-agent-xyz", "--headless"])
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", &home)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_NO_AUTOSTART", "1")
        .output()
        .await
        .unwrap();
    let resume_stderr = String::from_utf8_lossy(&resume_output.stderr);
    assert!(!resume_output.status.success());
    assert_ne!(
        resume_output.status.code(),
        Some(101),
        "nexus resume --headless must not panic; stderr:\n{resume_stderr}"
    );
    assert!(
        !resume_stderr.contains("panicked") && !resume_stderr.contains("unreachable"),
        "nexus resume --headless must not panic; stderr:\n{resume_stderr}"
    );
    assert!(
        resume_stderr.contains("no-such-agent-xyz"),
        "expected clean not-found error mentioning target; stderr:\n{resume_stderr}"
    );

    drop(handle);
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test]
async fn local_session_queue_read_reports_structured_session_not_retained_error() {
    let state = state().await;
    state
        .store
        .identity_conn()
        .execute_batch(
            "INSERT INTO agents (agent_id, project, name, tier, created_at) VALUES ('a_other', 'default', 'other', 'agent', 1);
             INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES ('s_other', 'a_other', 'codex', 1, 1);",
        )
        .await
        .unwrap();

    for (request_id, params) in [
        (
            "ghost-agent",
            serde_json::json!({"project":"default","agentId":"a_ghost","expectedSessionId":"s_ghost"}),
        ),
        (
            "foreign-session",
            serde_json::json!({"project":"default","agentId":"a_ghost","expectedSessionId":"s_other"}),
        ),
        (
            "submission-lookup-ghost",
            serde_json::json!({"project":"default","agentId":"a_ghost","expectedSessionId":"s_ghost","clientMessageId":"cm_1","requester":queue_operator()}),
        ),
    ] {
        let response = daemon_ipc::handle_request(
            &state,
            "boot-token",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "boot-token".into(),
                request_id: request_id.into(),
                caller: Some(queue_operator()),
                call: DaemonIpcCall::Query {
                    method: "local.sessionQueue.read".into(),
                    params,
                },
            },
        )
        .await;
        let error = response.error.expect("unretained exact session must fail");
        assert_eq!(
            error.code,
            nexus_contracts::codes::INVALID_PARAMS,
            "{request_id}"
        );
        assert!(
            error
                .message
                .contains("exact session is not retained by this agent"),
            "{request_id}: {}",
            error.message
        );
        assert_eq!(
            error.data,
            Some(serde_json::json!({ "code": "session_not_retained" })),
            "{request_id}"
        );
    }
}

#[tokio::test]
async fn tier_change_applies_immediately_with_stale_client_tier_env() {
    let state = state().await;
    DaemonState::new(&state.store)
        .set_boot_epoch("boot_t1261", 1)
        .await
        .unwrap();

    // Register an agent at default `agent` tier with a stable client key.
    let registered = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("triage-ipc".into()),
            harness: hid("claude"),
            harness_session_id: "hs_triage_ipc".into(),
            project: "default".into(),
            client_key: "ck_triage_ipc".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();

    let coordinator_caller = |env_tier: Tier| DaemonIpcCaller {
        name: Some("triage-ipc".into()),
        project: "default".into(),
        session_id: Some(registered.session_id.0.clone()),
        agent_id: registered.agent_id.as_ref().map(|id| id.0.clone()),
        runtime_id: Some(registered.session_id.0.clone()),
        client_key: Some("ck_triage_ipc".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: env_tier,
        device_authority: None,
    };

    // 1. Operator grants `admin` tier to triage-ipc.
    let grant_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1261-grant-admin".into(),
            caller: Some(queue_operator()),
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd_t1261_grant_admin".into(),
                kind: nexus_store::command_kinds::admin::GRANT_TIER.into(),
                params: serde_json::json!({
                    "name": "triage-ipc",
                    "tier": "admin",
                }),
                idempotency_key: None,
                retry_failed: false,
            },
        },
    )
    .await;
    assert!(
        grant_resp.error.is_none(),
        "grant-tier admin must be accepted: {:?}",
        grant_resp.error
    );
    assert!(command_worker::process_next(&state).await.unwrap());
    let grant_row = CommandIntents::new(&state.store)
        .get("cmd_t1261_grant_admin")
        .await
        .unwrap()
        .expect("grant-tier command row");
    assert_eq!(
        grant_row.status, "done",
        "grant-tier admin must succeed: {:?}",
        grant_row.error_json
    );

    // 2. With stale `NEXUS_TIER=""` (parsed as Tier::Agent), triage's next query must succeed
    //    and report her new `admin` tier without restart or manual export.
    let whoami_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1261-whoami-stale-env".into(),
            caller: Some(coordinator_caller(Tier::Agent)),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::Value::Null,
            },
        },
    )
    .await;
    assert!(
        whoami_resp.error.is_none(),
        "T-1261: stale env tier must not break query after grant-tier: {:?}",
        whoami_resp.error
    );
    let whoami: Whoami = serde_json::from_value(whoami_resp.result.unwrap()).unwrap();
    assert_eq!(
        whoami.tier,
        Tier::Admin,
        "whoami must project the registered session's new admin tier"
    );

    // 3. With the same stale Tier::Agent env, triage's next admin-guarded command must be
    //    accepted and execute under her new `admin` tier.
    let create_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1261-admin-cmd-stale-env".into(),
            caller: Some(coordinator_caller(Tier::Agent)),
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd_t1261_admin_create".into(),
                kind: nexus_store::command_kinds::agent::CREATE.into(),
                params: serde_json::json!({
                    "name": "t1261-created-by-admin",
                }),
                idempotency_key: None,
                retry_failed: false,
            },
        },
    )
    .await;
    assert!(
        create_resp.error.is_none(),
        "T-1261: stale env tier must not reject command acceptance after grant-tier: {:?}",
        create_resp.error
    );
    assert!(command_worker::process_next(&state).await.unwrap());
    let create_row = CommandIntents::new(&state.store)
        .get("cmd_t1261_admin_create")
        .await
        .unwrap()
        .expect("agent.create command row");
    assert_eq!(
        create_row.status, "done",
        "T-1261: admin command with stale env tier must execute under registered admin tier: {:?}",
        create_row.error_json
    );

    // 4. Negative control: operator revokes back to `agent` tier; a client still claiming stale
    //    `Tier::Admin` must NOT gain admin privileges (whoami reports Agent; admin command fails).
    let revoke_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1261-revoke-admin".into(),
            caller: Some(queue_operator()),
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd_t1261_revoke_admin".into(),
                kind: nexus_store::command_kinds::admin::GRANT_TIER.into(),
                params: serde_json::json!({
                    "name": "triage-ipc",
                    "tier": "agent",
                }),
                idempotency_key: None,
                retry_failed: false,
            },
        },
    )
    .await;
    assert!(revoke_resp.error.is_none(), "{:?}", revoke_resp.error);
    assert!(command_worker::process_next(&state).await.unwrap());

    let revoked_whoami_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1261-whoami-overclaim".into(),
            caller: Some(coordinator_caller(Tier::Admin)),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::Value::Null,
            },
        },
    )
    .await;
    assert!(
        revoked_whoami_resp.error.is_none(),
        "stale admin env after revoke must still resolve cleanly as agent: {:?}",
        revoked_whoami_resp.error
    );
    let revoked_whoami: Whoami =
        serde_json::from_value(revoked_whoami_resp.result.unwrap()).unwrap();
    assert_eq!(
        revoked_whoami.tier,
        Tier::Agent,
        "over-claiming Tier::Admin must never escalate above registered session tier"
    );

    let revoked_create_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1261-admin-cmd-overclaim".into(),
            caller: Some(coordinator_caller(Tier::Admin)),
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd_t1261_revoked_create".into(),
                kind: nexus_store::command_kinds::agent::CREATE.into(),
                params: serde_json::json!({
                    "name": "t1261-must-not-create",
                }),
                idempotency_key: None,
                retry_failed: false,
            },
        },
    )
    .await;
    assert!(
        revoked_create_resp.error.is_none(),
        "command acceptance projects session tier: {:?}",
        revoked_create_resp.error
    );
    assert!(command_worker::process_next(&state).await.unwrap());
    let revoked_create_row = CommandIntents::new(&state.store)
        .get("cmd_t1261_revoked_create")
        .await
        .unwrap()
        .expect("revoked agent.create command row");
    assert_eq!(
        revoked_create_row.status, "error",
        "revoked agent over-claiming Tier::Admin must be rejected by tier_guard"
    );
}

#[tokio::test]
async fn owner_peer_prompt_lookup_and_reconnect_recovery_correlation() {
    let state = state().await;
    DaemonState::new(&state.store)
        .set_boot_epoch("boot_t1084_r3", 1)
        .await
        .unwrap();

    // Register an active target agent in the real Store.
    let registered = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("vertex-ipc".into()),
            harness: hid("claude"),
            harness_session_id: "hs_vertex_ipc".into(),
            project: "default".into(),
            client_key: "ck_vertex_ipc".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();
    let agent_id = registered.agent_id.as_ref().unwrap().0.clone();
    let session_id = registered.session_id.0.clone();
    state
        .store
        .identity_conn()
        .execute(
            "INSERT OR IGNORE INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES (?1, ?2, 'claude', 1, 1)",
            libsql::params![session_id.as_str(), agent_id.as_str()],
        )
        .await
        .unwrap();

    let owner_peer_caller = DaemonIpcCaller {
        name: Some("operator@workstation".into()),
        project: "default".into(),
        session_id: Some("peer:link1:local-operator".into()),
        agent_id: None,
        runtime_id: Some("peer:link1:local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Trusted,
        access: Some("peer:owner".into()),
        principal_id: Some("peer:link1:operator".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let other_peer_caller = DaemonIpcCaller {
        name: Some("other@peer2".into()),
        project: "default".into(),
        session_id: Some("peer:link2:local-operator".into()),
        agent_id: None,
        runtime_id: Some("peer:link2:local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Trusted,
        access: Some("peer:owner".into()),
        principal_id: Some("peer:link2:other".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let talk_peer_caller = DaemonIpcCaller {
        access: Some("peer".into()),
        ..owner_peer_caller.clone()
    };

    // 1. Enqueue a real harness.prompt under the verified delegated peer:owner caller.
    let enqueue_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-peer-prompt".into(),
            caller: Some(owner_peer_caller.clone()),
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd_t1084_peer_1".into(),
                kind: nexus_store::command_kinds::harness::PROMPT.into(),
                params: serde_json::json!({
                    "name": "vertex-ipc",
                    "agentId": agent_id,
                    "expectedSessionId": session_id,
                    "text": "helloo from workstation",
                    "clientMessageId": "cm_t1084_peer_1",
                }),
                idempotency_key: Some("cm_t1084_peer_1".into()),
                retry_failed: false,
            },
        },
    )
    .await;
    assert!(
        enqueue_resp.error.is_none(),
        "peer:owner harness.prompt enqueue must succeed: {:?}",
        enqueue_resp.error
    );

    // 2. Same-client clientMessageId lookup via verified Gateway envelope + nested peer:owner
    //    requester succeeds and marks correlationOwned=true.
    let lookup_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-peer-lookup".into(),
            caller: Some(queue_operator()),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "agentId": agent_id,
                    "expectedSessionId": session_id,
                    "clientMessageId": "cm_t1084_peer_1",
                    "requester": owner_peer_caller,
                }),
            },
        },
    )
    .await;
    assert!(
        lookup_resp.error.is_none(),
        "peer:owner clientMessageId lookup must succeed: {:?}",
        lookup_resp.error
    );
    let lookup_val = lookup_resp.result.expect("lookup result");
    let lookup_cmds = lookup_val["commands"].as_array().expect("lookup commands");
    assert_eq!(lookup_cmds.len(), 1);
    assert_eq!(lookup_cmds[0]["commandId"], "cmd_t1084_peer_1");
    assert_eq!(lookup_cmds[0]["correlationOwned"], serde_json::json!(true));

    // 3. Reconnect/read recovery: fresh snapshot + eventsAfter via Gateway envelope with nested
    //    peer:owner requester report correlationOwned=true for the peer's own intent.
    let snapshot_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-peer-snapshot".into(),
            caller: Some(queue_operator()),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "agentId": agent_id,
                    "expectedSessionId": session_id,
                    "requester": owner_peer_caller,
                }),
            },
        },
    )
    .await;
    assert!(snapshot_resp.error.is_none(), "{:?}", snapshot_resp.error);
    let snap_val = snapshot_resp.result.expect("snapshot result");
    let snap_cmds = snap_val["commands"].as_array().expect("snapshot commands");
    assert_eq!(snap_cmds.len(), 1);
    assert_eq!(snap_cmds[0]["correlationOwned"], serde_json::json!(true));

    let events_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-peer-events".into(),
            caller: Some(queue_operator()),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "eventsAfter": 0,
                    "requester": owner_peer_caller,
                }),
            },
        },
    )
    .await;
    assert!(events_resp.error.is_none(), "{:?}", events_resp.error);
    let ev_val = events_resp.result.expect("events result");
    let events = ev_val["events"].as_array().expect("events array");
    let peer_ev = events
        .iter()
        .find(|e| e["commandId"] == "cmd_t1084_peer_1")
        .expect("peer command transition event");
    assert_eq!(peer_ev["correlationOwned"], serde_json::json!(true));

    // 4. Negative controls:
    //    (a) Different peer:owner nested under Gateway envelope does NOT own correlation and gets
    //        empty clientMessageId lookup.
    let foreign_lookup = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-foreign-lookup".into(),
            caller: Some(queue_operator()),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "agentId": agent_id,
                    "expectedSessionId": session_id,
                    "clientMessageId": "cm_t1084_peer_1",
                    "requester": other_peer_caller,
                }),
            },
        },
    )
    .await;
    assert!(foreign_lookup.error.is_none(), "{:?}", foreign_lookup.error);
    assert_eq!(
        foreign_lookup.result.unwrap()["commands"]
            .as_array()
            .unwrap()
            .len(),
        0,
        "different peer:owner must not recover another peer's clientMessageId"
    );

    //    (b) Talk peer (access="peer", not "peer:owner") nested under Gateway envelope does not
    //        resolve as a queue requester, so clientMessageId lookup is denied UNAUTHORIZED.
    let talk_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-talk-read".into(),
            caller: Some(queue_operator()),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "agentId": agent_id,
                    "expectedSessionId": session_id,
                    "clientMessageId": "cm_t1084_peer_1",
                    "requester": talk_peer_caller,
                }),
            },
        },
    )
    .await;
    assert_eq!(
        talk_resp.error.expect("talk peer must be denied").code,
        nexus_contracts::codes::UNAUTHORIZED
    );

    //    (c) Direct unverified outer peer:owner caller on local.sessionQueue.read (both exact-lane
    //        and global eventsAfter) MUST be denied UNAUTHORIZED — peer:owner is nested requester
    //        evidence only under the verified Gateway outer envelope.
    let direct_read_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-direct-peer-read".into(),
            caller: Some(owner_peer_caller.clone()),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "agentId": agent_id,
                    "expectedSessionId": session_id,
                }),
            },
        },
    )
    .await;
    assert_eq!(
        direct_read_resp
            .error
            .expect("direct outer peer:owner must be denied exact queue read")
            .code,
        nexus_contracts::codes::UNAUTHORIZED
    );

    let direct_events_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-direct-peer-events".into(),
            caller: Some(owner_peer_caller.clone()),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: serde_json::json!({
                    "project": "default",
                    "eventsAfter": 0,
                }),
            },
        },
    )
    .await;
    assert_eq!(
        direct_events_resp
            .error
            .expect("direct outer peer:owner must be denied global eventsAfter")
            .code,
        nexus_contracts::codes::UNAUTHORIZED
    );

    //    (d) peer:owner is still denied local.sessionQueue.mutate (no local-admin escalation).
    let mutate_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1084-peer-mutate".into(),
            caller: Some(owner_peer_caller),
            call: DaemonIpcCall::Query {
                method: "local.sessionQueue.mutate".into(),
                params: serde_json::json!({
                    "project": "default",
                    "request": {
                        "action": "cancel",
                        "commandId": "cmd_t1084_peer_1",
                        "expectedRevision": 1,
                        "clientMutationId": "mut_1",
                        "agentId": agent_id,
                        "expectedSessionId": session_id,
                    }
                }),
            },
        },
    )
    .await;
    assert_eq!(
        mutate_resp
            .error
            .expect("peer:owner must not gain local.sessionQueue.mutate")
            .code,
        nexus_contracts::codes::UNAUTHORIZED
    );
}

/// A validated [`nexus_contracts::HarnessId`] from a literal (panics on invalid — test-only).
fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}

// --- T-1234 session handles: bound to the process tree Nexus launched -----------------------

struct HandleTreeProbe {
    parents: std::collections::HashMap<u32, u32>,
}

impl nexus::operator_provenance::ProcessProvenanceProbe for HandleTreeProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(1000)
    }
    fn inspect_process(
        &self,
        pid: u32,
    ) -> Result<nexus::operator_provenance::ProcessSnapshot, String> {
        let ppid = *self
            .parents
            .get(&pid)
            .ok_or_else(|| format!("no such process {pid}"))?;
        Ok(nexus::operator_provenance::ProcessSnapshot {
            pid,
            ppid: Some(ppid),
            comm: Some("bash".into()),
            cmdline: Vec::new(),
            cgroup_text: None,
        })
    }
}

fn handle_whoami_request(session: &SessionId, agent_id: Option<&AgentId>) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-handle-binding".into(),
        caller: Some(DaemonIpcCaller {
            name: None,
            project: "metadata-only".into(),
            session_id: Some(session.0.clone()),
            agent_id: agent_id.map(|id| id.0.clone()),
            runtime_id: Some(session.0.clone()),
            client_key: Some("client-ipc-agent".into()),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::Value::Null,
        },
    }
}

#[tokio::test]
async fn a_bound_handle_is_refused_from_a_process_outside_the_launched_tree() {
    use nexus::operator_provenance::PeerProvenance;
    let state = state().await;
    let registered = state.identity.register(register_request()).await.unwrap();
    // The daemon recorded the root it spawned for this runtime (the existing process ledger).
    nexus_store::repos::AgentRuntimes::new(&state.store)
        .set_process_ids(
            &registered.session_id.0,
            nexus_common::RuntimeProcessIds {
                os_pid: 4000,
                os_pgid: 4000,
            },
        )
        .await
        .unwrap();
    let probe = HandleTreeProbe {
        parents: [(1, 0), (4000, 1), (4050, 4000), (4100, 4050), (9000, 1)].into(),
    };
    let peer = |pid: u32| PeerProvenance::UnixSocket {
        pid: Some(pid),
        uid: Some(1000),
    };
    let call = |pid: u32| {
        let state = &state;
        let registered = &registered;
        let probe = &probe;
        async move {
            daemon_ipc::handle_request_with_provenance(
                state,
                "boot-token",
                handle_whoami_request(&registered.session_id, registered.agent_id.as_ref()),
                &peer(pid),
                probe,
            )
            .await
        }
    };

    let inside = call(4100).await;
    assert!(
        inside.error.is_none(),
        "descendant refused: {:?}",
        inside.error
    );
    let root = call(4000).await;
    assert!(root.error.is_none(), "root refused: {:?}", root.error);

    let outside = call(9000).await;
    let error = outside
        .error
        .expect("a handle replayed from an unrelated process must be refused");
    assert!(
        error.message.contains("session handle refused"),
        "{}",
        error.message
    );
}

#[tokio::test]
async fn a_handle_with_no_bound_root_keeps_todays_checks() {
    use nexus::operator_provenance::PeerProvenance;
    let state = state().await;
    let registered = state.identity.register(register_request()).await.unwrap();
    let probe = HandleTreeProbe {
        parents: [(1, 0), (9000, 1)].into(),
    };
    let response = daemon_ipc::handle_request_with_provenance(
        &state,
        "boot-token",
        handle_whoami_request(&registered.session_id, registered.agent_id.as_ref()),
        &PeerProvenance::UnixSocket {
            pid: Some(9000),
            uid: Some(1000),
        },
        &probe,
    )
    .await;
    assert!(response.error.is_none(), "{:?}", response.error);
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_ipc_rejects_nested_raw_value_frames_and_stays_alive() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn nested_raw_value_payload(layers: usize) -> String {
        let mut nested = "1".to_string();
        let open = "[".repeat(120);
        let close = "]".repeat(120);
        for _ in 0..layers {
            let text = format!("{open}{nested}{close}")
                .replace('\\', "\\u005c")
                .replace('"', "\\u0022");
            nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
        }
        nested
    }

    let state = state().await;
    let home = short_ipc_temp_dir().join(format!(
        "nexus-daemon-ipc-nested-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&home).unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state, "boot-nested".into(), &home).unwrap();
    let endpoint = daemon_ipc::read_daemon_ipc_endpoint(&home).expect("endpoint manifest");

    for layers in [2_usize, 400_usize] {
        let nested = nested_raw_value_payload(layers);
        assert!(
            serde_json::from_str::<serde_json::Value>(&nested).is_err(),
            "expected serde_json Value parse refusal for layers={layers}"
        );
        let raw_request = format!(
            r#"{{"version":{},"token":{},"requestId":"rpc-nested-{layers}","caller":{{"name":"Local Operator","project":"metadata-only","sessionId":"local-operator","runtimeId":"local-operator","kind":"human","tier":"admin"}},"call":{{"mode":"query","method":"whoami","params":{nested}}}}}"#,
            DAEMON_IPC_PROTOCOL_VERSION,
            serde_json::to_string(&endpoint.token).unwrap(),
        );
        let bytes = raw_request.as_bytes();
        assert!(bytes.len() < 16 * 1024 * 1024);

        let mut bad_stream = tokio::net::UnixStream::connect(&endpoint.path)
            .await
            .unwrap();
        bad_stream
            .write_u32(u32::try_from(bytes.len()).unwrap())
            .await
            .unwrap();
        bad_stream.write_all(bytes).await.unwrap();
        bad_stream.flush().await.unwrap();

        let mut reply_len_buf = [0_u8; 4];
        let read_res = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            bad_stream.read_exact(&mut reply_len_buf),
        )
        .await
        .expect("timed out waiting for daemon refusal");
        match read_res {
            Err(err) => assert_eq!(
                err.kind(),
                std::io::ErrorKind::UnexpectedEof,
                "expected clean refusal for layers={layers}"
            ),
            Ok(_) => {
                let reply_len = u32::from_be_bytes(reply_len_buf) as usize;
                let mut reply_buf = vec![0_u8; reply_len];
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    bad_stream.read_exact(&mut reply_buf),
                )
                .await
                .expect("timed out reading daemon refusal payload")
                .unwrap();
                let resp: nexus_contracts::DaemonIpcResponse =
                    serde_json::from_slice(&reply_buf).unwrap();
                assert!(
                    resp.error.is_some(),
                    "expected refusal response for layers={layers}"
                );
            }
        }
    }

    let mut ok_stream = tokio::net::UnixStream::connect(&endpoint.path)
        .await
        .unwrap();
    let ok_req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: endpoint.token,
        request_id: "rpc-after-nested".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "metadata-only".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::Value::Null,
        },
    };
    daemon_ipc::write_request_frame(&mut ok_stream, &ok_req)
        .await
        .unwrap();
    let ok_resp = daemon_ipc::read_response_frame(&mut ok_stream).await.unwrap();
    assert!(ok_resp.error.is_none(), "{:?}", ok_resp.error);

    let _ = handle.endpoint();
    let _ = safe_cleanup::remove_dir_all_within(&short_ipc_temp_dir(), &home);
}
