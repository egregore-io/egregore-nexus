//! Disposable native peer through real daemon launch/wiring; never a provider invocation.
use nexus::daemon::{services::acp_channel, AppState};
use nexus_agent::{
    adapter::{HarnessCommand, OpenCodeAdapter},
    Adapter, AdapterRegistry,
};
use nexus_contracts::*;
use nexus_store::{
    repos::{AgentRuntimes, Sessions},
    DaemonStore,
};
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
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

struct Fixture {
    state: AppState,
    store: Arc<nexus_store::Store>,
    creates: Arc<AtomicUsize>,
    dir: tempfile::TempDir,
}
async fn fixture(policy: Option<&str>) -> Fixture {
    fixture_process_evidence(policy, false).await
}
// A real native auth-required peer behind an adapter that supplies no process evidence.
// Core must reject retention instead of inferring a tuple from its process tree.
struct NoProcessEvidence(OpenCodeAdapter);
#[async_trait::async_trait]
impl Adapter for NoProcessEvidence {
    async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
        self.0.open_session().await
    }
    async fn resume(&self, key: &str) -> Result<(), nexus_common::NexusError> {
        self.0.resume(key).await
    }
    async fn inject(&self, text: String) -> Result<(), nexus_agent::adapter::AdapterInjectError> {
        self.0.inject(text).await
    }
    async fn stream_updates(
        &self,
    ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_common::NexusError> {
        self.0.stream_updates().await
    }
    async fn native_bootstrap_state(&self) -> nexus_agent::adapter::engine::NativeBootstrapState {
        self.0.native_bootstrap_state().await
    }
    async fn kill(&self) {
        self.0.kill().await
    }
}
async fn fixture_process_evidence(policy: Option<&str>, omit_process: bool) -> Fixture {
    fixture_launch(policy, omit_process, true).await
}
async fn fixture_launch(
    policy: Option<&str>,
    omit_process: bool,
    authentication_required: bool,
) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let creates = Arc::new(AtomicUsize::new(0));
    let captured = creates.clone();
    let witness = dir
        .path()
        .join("native-bootstrap.ndjson")
        .to_string_lossy()
        .into_owned();
    let mut registry = AdapterRegistry::new();
    let builtin = AdapterRegistry::with_builtins();
    let profile = builtin
        .select(&HarnessId::new("opencode").unwrap())
        .unwrap()
        .profile()
        .unwrap()
        .clone();
    registry.register_observed(&HarnessId::new("opencode").unwrap(), Arc::new(move |ctx| {
        captured.fetch_add(1,Ordering::SeqCst);
        let adapter=OpenCodeAdapter::with_command_and_context(HarnessCommand {
            program:env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
            env:vec![("FAKE_ACP_SESSION_PROTOCOL".into(),"1".into()),
                ("FAKE_ACP_PROTOCOL_BOOTSTRAP_WITNESS".into(),witness.clone()),
                ("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT".into(),r#"{"protocolVersion":1,"authMethods":[{"id":"ok","name":"OK"}]}"#.into()),
                ("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR".into(),r#"{"code":-32000,"message":"authentication required"}"#.into()),
                ("FAKE_ACP_PROTOCOL_CREATION_RESULT".into(),r#"{"sessionId":"created-root","configOptions":[{"id":"model","name":"Model","category":"model","type":"select","currentValue":"before","options":[{"value":"before","name":"Before"}]}]}"#.into()),
                ("FAKE_ACP_PROTOCOL_CREATION_UPDATES".into(),r#"[{"sessionId":"created-root","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"model","name":"Model","category":"model","type":"select","currentValue":"after","options":[{"value":"after","name":"After"}]}]}}]"#.into())].into_iter().filter(|(key,_)| authentication_required || key!="FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR").collect(), ..Default::default()
        },ctx);
        if omit_process {Arc::new(NoProcessEvidence(adapter)) as Arc<dyn Adapter>} else {Arc::new(adapter) as Arc<dyn Adapter>}
    }),profile);
    let state = {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _lock = LOCK.lock().unwrap();
        let previous = std::env::var_os("NEXUS_ACP_AUTHENTICATION");
        if let Some(value) = policy {
            std::env::set_var("NEXUS_ACP_AUTHENTICATION", value);
        } else {
            std::env::remove_var("NEXUS_ACP_AUTHENTICATION");
        }
        let state = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            AppState::wire_with_registry(store.clone(), &nexus_common::Config::default(), registry)
        }));
        if let Some(value) = previous {
            std::env::set_var("NEXUS_ACP_AUTHENTICATION", value);
        } else {
            std::env::remove_var("NEXUS_ACP_AUTHENTICATION");
        }
        drop(_lock);
        match state {
            Ok(state) => state,
            Err(error) => std::panic::resume_unwind(error),
        }
    };
    state.wait_for_runtime_identity_ready().await.unwrap();
    Fixture {
        state,
        store,
        creates,
        dir,
    }
}

#[tokio::test]
async fn missing_original_spawn_tuple_is_not_guessed_or_certified() {
    let f = fixture_process_evidence(Some("agent-methods"), true).await;
    let result = launch(&f, false).await;
    f.state.teardown_owned_transports_for_shutdown().await;
    let error = result.expect_err("no captured tuple must refuse retained success");
    assert!(error.message.contains("no captured process tuple"));
    assert_eq!(f.creates.load(Ordering::SeqCst), 1);
}
async fn launch(f: &Fixture, initial_prompt: bool) -> Result<SpawnResponse, ContractError> {
    f.state.launch_agent(serde_json::from_value(json!({"kind":"opencode","name":"pending","headless":true,"cwd":f.dir.path(),"initialPrompt":if initial_prompt {Some("do not replay")} else {None}})).unwrap(),"default",None).await
}
async fn parameters(f: &Fixture, session: &SessionId) -> serde_json::Value {
    let runtime = AgentRuntimes::new(&f.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    json!({"protocolVersion":1,"agentId":runtime.agent_id,"runtimeId":session,"sessionId":session,"access":"control","intent":"initial-launch-authentication"})
}
async fn send(client: &mut tokio::io::DuplexStream, id: &str, method: &str, params: &str) {
    use tokio::io::AsyncWriteExt;
    let raw = format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":{params}}}"#);
    client.write_u32(raw.len() as u32).await.unwrap();
    client.write_all(raw.as_bytes()).await.unwrap();
}
async fn read(client: &mut tokio::io::DuplexStream) -> String {
    use tokio::io::AsyncReadExt;
    let n = tokio::time::timeout(std::time::Duration::from_secs(3), client.read_u32())
        .await
        .unwrap()
        .unwrap();
    let mut raw = vec![0; n as usize];
    client.read_exact(&mut raw).await.unwrap();
    String::from_utf8(raw).unwrap()
}

#[tokio::test]
async fn actual_pending_launch_is_ledgered_nonrespawnable_and_explicitly_promoted() {
    let f = fixture(Some("agent-methods")).await;
    let Fixture {
        state,
        store,
        creates,
        dir,
    } = &f;
    let launch = state
        .launch_agent(
            serde_json::from_value(
                json!({"kind":"opencode","name":"pending","headless":true,"cwd":dir.path()}),
            )
            .unwrap(),
            "default",
            None,
        )
        .await;
    if launch.is_err() {
        state.teardown_owned_transports_for_shutdown().await;
    }
    let launched = launch.expect("trusted pending authentication must retain the original launch");
    let row = Sessions::new(&store)
        .find_by_session_id(&launched.session_id)
        .await
        .unwrap()
        .unwrap();
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&launched.session_id.0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        runtime.runtime_process_ids().is_some(),
        "retained live child requires strict durable tuple"
    );
    let original_process = runtime.runtime_process_ids();
    assert_eq!(row.harness_session_id, None);
    let params = json!({"protocolVersion":1,"agentId":runtime.agent_id,"runtimeId":launched.session_id,"sessionId":launched.session_id,"access":"control","intent":"initial-launch-authentication"});
    let opened = acp_channel::open(&state, Some(operator()), params).await;
    assert!(
        opened.is_ok(),
        "explicit bootstrap must reach the original pending adapter"
    );
    let (authority, attachment, ack) = opened.unwrap();
    assert!(ack["sendMethods"]
        .as_array()
        .unwrap()
        .contains(&json!("authenticate")));
    assert!(state.ensure_alive("pending", "default").await.is_err());
    let (mut client, server) = tokio::io::duplex(1024);
    let bridge = tokio::spawn(nexus::daemon::acp_channel_socket::run(
        server, authority, attachment,
    ));
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (id, method, params) in [
        (
            "1",
            "initialize",
            r#"{"protocolVersion":1,"clientCapabilities":{}}"#,
        ),
        ("2", "authenticate", r#"{"methodId":"ok"}"#),
        ("-0", "_nexus/resume_initial_launch", "{}"),
    ] {
        let raw = format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":{params}}}"#);
        client.write_u32(raw.len() as u32).await.unwrap();
        client.write_all(raw.as_bytes()).await.unwrap();
        let n = tokio::time::timeout(std::time::Duration::from_secs(3), client.read_u32())
            .await
            .unwrap()
            .unwrap();
        let mut raw = vec![0; n as usize];
        client.read_exact(&mut raw).await.unwrap();
        let raw = String::from_utf8(raw).unwrap();
        let response: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert!(response.get("error").is_none(), "{raw}");
        if method == "authenticate" {
            assert!(
                raw.contains("9007199254740993") && raw.contains("1e0"),
                "native payload: {raw}"
            );
            let witness =
                std::fs::read_to_string(dir.path().join("native-bootstrap.ndjson")).unwrap();
            assert_eq!(
                witness
                    .lines()
                    .filter(
                        |line| serde_json::from_str::<serde_json::Value>(line).unwrap()["method"]
                            == "session/new"
                    )
                    .count(),
                1,
                "authentication never creates a session implicitly"
            );
        }
        if method == "_nexus/resume_initial_launch" {
            assert_eq!(
                response["result"],
                json!({"nativeSessionCreated":true,"agentPromoted":true})
            );
            assert!(raw.contains("\"id\":-0"), "original numeric token: {raw}");
            assert!(!raw.contains("promotionRequired"));
        }
    }
    drop(client);
    bridge.await.unwrap().unwrap();
    let row = Sessions::new(&store)
        .find_by_session_id(&launched.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.harness_session_id.as_deref(), Some("created-root"));
    let runtime=tokio::time::timeout(std::time::Duration::from_secs(3),async {
        loop {
            let row=AgentRuntimes::new(store).find_by_runtime_id(&launched.session_id.0).await.unwrap().unwrap();
            if row.model_report.as_ref().is_some_and(|report| report.observer_active && matches!(&report.configured,ModelEvidenceSlot::Observed {observation,..} if observation.model_id=="after")) {break row;}
            tokio::task::yield_now().await;
        }
    }).await.expect("original observer must accept immediate following native update");
    assert_eq!(runtime.runtime_process_ids(), original_process);
    let raw = std::fs::read_to_string(dir.path().join("native-bootstrap.ndjson")).unwrap();
    let messages: Vec<serde_json::Value> = raw
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        messages
            .iter()
            .filter(|v| v["method"] == "initialize")
            .count(),
        1
    );
    assert_eq!(
        messages
            .iter()
            .filter(|v| v["method"] == "authenticate")
            .count(),
        1
    );
    let creations: Vec<_> = messages
        .iter()
        .filter(|v| v["method"] == "session/new")
        .collect();
    assert_eq!(creations.len(), 2);
    assert_eq!(creations[0]["params"], creations[1]["params"]);
    let mut primary = parameters(&f, &launched.session_id).await;
    primary.as_object_mut().unwrap().remove("intent");
    let (_, primary, primary_ack) = acp_channel::open(state, Some(operator()), primary)
        .await
        .unwrap();
    assert_eq!(primary_ack["target"]["conversationId"], "primary");
    assert!(!primary_ack["sendMethods"]
        .as_array()
        .unwrap()
        .contains(&json!("authenticate")));
    primary.close().await.unwrap();
    assert_eq!(creates.load(Ordering::SeqCst), 1);
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn ready_channel_ack_and_daemon_acp_state_report_the_same_native_connection() {
    let f = fixture_launch(None, false, false).await;
    let launched = launch(&f, false).await;
    if launched.is_err() {
        f.state.teardown_owned_transports_for_shutdown().await;
    }
    let launched = launched.expect("a ready launch retains its managed connection");
    let mut legacy = parameters(&f, &launched.session_id).await;
    legacy.as_object_mut().unwrap().remove("intent");
    let mut negotiated = legacy.clone();
    negotiated["acceptsContextDescriptor"] = json!(true);
    let (_, attachment, ack) = acp_channel::open(&f.state, Some(operator()), negotiated)
        .await
        .unwrap();
    attachment.close().await.unwrap();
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
    let read = nexus::daemon::dispatch(
        &f.state,
        Some(caller),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: Some(RequestId::Num(1)),
            method: "agent.acp.state".into(),
            params: Some(
                json!({"agentId":legacy["agentId"],"expectedSessionId":launched.session_id}),
            ),
        },
    )
    .await;
    let (_, attachment, legacy_ack) = acp_channel::open(&f.state, Some(operator()), legacy)
        .await
        .unwrap();
    attachment.close().await.unwrap();
    f.state.teardown_owned_transports_for_shutdown().await;
    let read = read.result.unwrap_or_else(|| panic!("{:?}", read.error));
    assert_eq!(ack["descriptorSeam"], 1);
    assert!(ack["nativeConnection"].is_string(), "{ack}");
    assert_eq!(
        read["nativeConnection"], ack["nativeConnection"],
        "the daemon state producer reads the same captured Bridge as the ACK"
    );
    assert_eq!(
        ack["backendId"], "opencode",
        "the managed launch's harness id is the certified backend"
    );
    assert!(legacy_ack.get("nativeConnection").is_none());
    assert!(legacy_ack.get("descriptorSeam").is_none());
    assert!(legacy_ack.get("backendId").is_none());
    assert_eq!(f.creates.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bootstrap_attachment_does_not_negotiate_the_descriptor_seam() {
    // One bootstrap attachment per pending launch, so compare two equivalent launches.
    let mut acks = Vec::new();
    for negotiate in [false, true] {
        let f = fixture(Some("agent-methods")).await;
        let launched = launch(&f, false).await.unwrap();
        let mut params = parameters(&f, &launched.session_id).await;
        if negotiate {
            params["acceptsContextDescriptor"] = json!(true);
        }
        let (_, attachment, mut ack) = acp_channel::open(&f.state, Some(operator()), params)
            .await
            .unwrap();
        attachment.close().await.unwrap();
        f.state.teardown_owned_transports_for_shutdown().await;
        assert_eq!(ack["target"]["sessionId"], json!(launched.session_id));
        ack.as_object_mut().unwrap().remove("target");
        acks.push(ack);
    }
    assert_eq!(
        acks[0], acks[1],
        "an unsupported driver leaves the bootstrap ACK unchanged"
    );
    assert!(acks[1].get("nativeConnection").is_none());
    assert!(acks[1].get("descriptorSeam").is_none());
    assert!(acks[1].get("backendId").is_none());
}

#[tokio::test]
async fn bootstrap_is_not_missing_conversation_or_copied_admin_and_refusals_have_zero_native_effect(
) {
    let f = fixture(Some("agent-methods")).await;
    let launched = launch(&f, false).await.unwrap();
    let valid = parameters(&f, &launched.session_id).await;
    let mut ordinary = valid.clone();
    ordinary.as_object_mut().unwrap().remove("intent");
    assert!(acp_channel::open(&f.state, Some(operator()), ordinary)
        .await
        .is_err());
    assert!(acp_channel::open(&f.state, None, valid.clone())
        .await
        .is_err());
    for (field, value) in [
        ("intent", json!("other")),
        ("intent", json!(null)),
        ("conversationId", json!("primary")),
        ("agentId", json!("another-agent")),
        ("sessionId", json!("another-runtime")),
    ] {
        let mut invalid = valid.clone();
        invalid[field] = value;
        assert!(
            acp_channel::open(&f.state, Some(operator()), invalid)
                .await
                .is_err(),
            "{field}"
        );
    }
    let row = Sessions::new(&f.store)
        .find_by_session_id(&launched.session_id)
        .await
        .unwrap()
        .unwrap();
    let caller = DaemonIpcCaller {
        name: row.name.clone(),
        project: row.project.clone(),
        session_id: Some(row.session_id.0.clone()),
        runtime_id: Some(row.session_id.0.clone()),
        agent_id: row.agent_id.clone(),
        client_key: row.client_key.clone(),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: Some("forged-admin".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    assert!(
        acp_channel::open(&f.state, Some(caller.clone()), valid.clone())
            .await
            .is_err()
    );
    assert!(acp_channel::open(
        &f.state,
        Some(DaemonIpcCaller {
            tier: Tier::Admin,
            ..caller
        }),
        valid.clone()
    )
    .await
    .is_err());
    AgentRuntimes::new(&f.store)
        .set_active(&launched.session_id.0, false)
        .await
        .unwrap();
    assert!(acp_channel::open(&f.state, Some(operator()), valid)
        .await
        .is_err());
    f.state.teardown_owned_transports_for_shutdown().await;
    let raw = std::fs::read_to_string(f.dir.path().join("native-bootstrap.ndjson")).unwrap();
    let messages: Vec<serde_json::Value> = raw
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        messages
            .iter()
            .filter(|v| v["method"] == "session/new")
            .count(),
        1
    );
    assert_eq!(
        messages
            .iter()
            .filter(|v| v["method"] == "authenticate")
            .count(),
        0
    );
    assert_eq!(f.creates.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn default_deny_and_initial_prompt_never_retain_authentication_launch() {
    for (policy, prompt) in [(None, false), (Some("agent-methods"), true)] {
        let f = fixture(policy).await;
        let result = launch(&f, prompt).await;
        f.state.teardown_owned_transports_for_shutdown().await;
        assert!(result.is_err());
        assert_eq!(f.creates.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn invalid_trusted_setting_is_startup_failure_before_native_constructor() {
    use futures::FutureExt;
    assert!(
        std::panic::AssertUnwindSafe(fixture(Some("public-autoapprove")))
            .catch_unwind()
            .await
            .is_err()
    );
}

#[tokio::test]
async fn strict_pending_ledger_write_failure_cannot_return_retained_success() {
    let f = fixture(Some("agent-methods")).await;
    f.store.identity_conn().execute("CREATE TRIGGER fail_pending BEFORE UPDATE OF os_pid ON agent_runtimes BEGIN SELECT RAISE(FAIL,'fixture ledger failure'); END",()).await.unwrap();
    let result = launch(&f, false).await;
    let row = Sessions::new(&f.store)
        .find_unique_by_name_any_project("pending")
        .await
        .unwrap()
        .unwrap();
    assert!(f.state.ensure_alive("pending", "default").await.is_err());
    let opened = acp_channel::open(
        &f.state,
        Some(operator()),
        parameters(&f, &row.session_id).await,
    )
    .await;
    let refused = opened.is_err();
    if let Ok((_, attachment, _)) = opened {
        attachment.close().await.unwrap();
    }
    f.state.teardown_owned_transports_for_shutdown().await;
    assert!(result.is_err());
    assert!(refused,"a directory-visible address without its process ledger is not certified retained bootstrap");
    assert_eq!(row.harness_session_id, None);
    assert_eq!(f.creates.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn partial_native_identity_write_never_returns_helper_success_or_ready() {
    let f = fixture(Some("agent-methods")).await;
    let launched = launch(&f, false).await.unwrap();
    f.store.identity_conn().execute("CREATE TRIGGER fail_resume BEFORE UPDATE OF native_resume_key ON identity_sessions BEGIN SELECT RAISE(FAIL,'fixture resume failure'); END",()).await.unwrap();
    let (authority, attachment, _) = acp_channel::open(
        &f.state,
        Some(operator()),
        parameters(&f, &launched.session_id).await,
    )
    .await
    .unwrap();
    let (mut client, server) = tokio::io::duplex(1024);
    let bridge = tokio::spawn(nexus::daemon::acp_channel_socket::run(
        server, authority, attachment,
    ));
    for (id, method, params) in [
        ("1", "initialize", r#"{"protocolVersion":1}"#),
        ("2", "authenticate", r#"{"methodId":"ok"}"#),
    ] {
        send(&mut client, id, method, params).await;
        assert!(
            serde_json::from_str::<serde_json::Value>(&read(&mut client).await)
                .unwrap()
                .get("error")
                .is_none()
        );
    }
    send(
        &mut client,
        "9007199254740993",
        "_nexus/resume_initial_launch",
        "{}",
    )
    .await;
    let result = read(&mut client).await;
    drop(client);
    bridge.await.unwrap().unwrap();
    let mut primary = parameters(&f, &launched.session_id).await;
    primary.as_object_mut().unwrap().remove("intent");
    let ready = acp_channel::open(&f.state, Some(operator()), primary).await;
    assert!(ready.is_err());
    assert!(f.state.ensure_alive("pending", "default").await.is_err());
    f.state.teardown_owned_transports_for_shutdown().await;
    assert!(!result.contains("promotionRequired"));
    assert!(!result.contains("fixture resume failure"));
    assert!(result.contains("\"error\""), "{result}");
    assert!(result.contains("9007199254740993"));
    assert_eq!(f.creates.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn partial_pending_ledger_failure_cannot_allow_bootstrap_attach() {
    let f = fixture(Some("agent-methods")).await;
    f.store.identity_conn().execute("CREATE TRIGGER fail_pending_after AFTER UPDATE OF os_pid ON agent_runtimes BEGIN SELECT RAISE(FAIL,'fixture postwrite ledger failure'); END",()).await.unwrap();
    let launched = launch(&f, false).await;
    let row = Sessions::new(&f.store)
        .find_unique_by_name_any_project("pending")
        .await
        .unwrap()
        .unwrap();
    let runtime = AgentRuntimes::new(&f.store)
        .find_by_runtime_id(&row.session_id.0)
        .await
        .unwrap()
        .unwrap();
    let retained_tuple = runtime.runtime_process_ids();
    let opened = acp_channel::open(
        &f.state,
        Some(operator()),
        parameters(&f, &row.session_id).await,
    )
    .await;
    let attached = opened.is_ok();
    if let Ok((_, attachment, _)) = opened {
        attachment.close().await.unwrap();
    }
    f.state.teardown_owned_transports_for_shutdown().await;
    assert!(launched.is_err(), "fixture must fail launch");
    assert!(
        retained_tuple.is_some(),
        "AFTER failure must witness a partially retained tuple"
    );
    assert!(
        !attached,
        "launch failed its strict ledger step but bootstrap attachment still succeeded"
    );
}

#[tokio::test]
async fn pending_ledger_readback_mismatch_cannot_certify_a_present_tuple() {
    let f = fixture(Some("agent-methods")).await;
    f.store.identity_conn().execute("CREATE TRIGGER alter_pending_after AFTER UPDATE OF os_pid ON agent_runtimes BEGIN UPDATE agent_runtimes SET os_pid = NEW.os_pid + 1 WHERE runtime_id = NEW.runtime_id; END",()).await.unwrap();
    let launched = launch(&f, false).await;
    let row = Sessions::new(&f.store)
        .find_unique_by_name_any_project("pending")
        .await
        .unwrap()
        .unwrap();
    let runtime = AgentRuntimes::new(&f.store)
        .find_by_runtime_id(&row.session_id.0)
        .await
        .unwrap()
        .unwrap();
    let retained_tuple = runtime.runtime_process_ids();
    let opened = acp_channel::open(
        &f.state,
        Some(operator()),
        parameters(&f, &row.session_id).await,
    )
    .await;
    let attached = opened.is_ok();
    if let Ok((_, attachment, _)) = opened {
        attachment.close().await.unwrap();
    }
    f.state.teardown_owned_transports_for_shutdown().await;
    assert!(launched
        .unwrap_err()
        .message
        .contains("process ledger did not retain captured spawn"));
    assert!(
        retained_tuple.is_some(),
        "a nonempty tuple still does not certify readback"
    );
    assert!(!attached);
    assert_eq!(f.creates.load(Ordering::SeqCst), 1);
}
