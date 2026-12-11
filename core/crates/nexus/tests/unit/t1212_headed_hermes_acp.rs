//! T-1212: test the actual headed Hermes mux input and existing ACP routing.

use crate::daemon::headed_acp::HeadedAcpPolicy;
use crate::daemon::routed_acp_sessions::RoutedAcpSessionPort;
use nexus_contracts::{
    acp::AcpMessage, AcpAttachment, AcpPortError, AcpPortResult, AcpSessionBackend, AcpSessionPort,
    AcpSessionTarget, AgentId, Caller, Tier, WsEvent,
};
use serde_json::{json, Value};
use std::sync::atomic::AtomicI64;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use super::*;

struct NoFallback;

#[async_trait]
impl AcpSessionPort for NoFallback {
    async fn attach_acp(&self, _: &Caller, _: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        panic!("headless must not take over a bound headed Hermes session");
    }
}

struct ProjectUpdates(GatewayStreamPublisher, AtomicI64);

#[async_trait]
impl EventSink for ProjectUpdates {
    async fn emit(&self, event: WsEvent) {
        if let WsEvent::AgentUpdate {
            session_id,
            kind,
            data,
        } = event
        {
            let id = self.1.fetch_add(1, Ordering::Relaxed);
            self.0.publish_agent_update(&session_id, id, kind, data);
        }
    }
}

async fn bind_hermes() -> (
    tempfile::TempDir,
    Arc<MuxHarness>,
    PtyTransport,
    GatewayStreamPublisher,
) {
    let root = tempfile::tempdir().unwrap();
    let session = SessionId("s_t1212_hermes".into());
    let mut config = nexus_mux::MuxHostConfig::new(
        &session.0,
        root.path(),
        nexus_mux::mux_socket_path(root.path(), &session.0),
        uuid::Uuid::new_v4().to_string(),
        "/bin/sleep",
    );
    config.args = vec!["30".into()];
    let mux = Arc::new(MuxHarness::spawn_in_process(config).await.unwrap());
    let publisher = GatewayStreamPublisher::new(32);
    let bridge = HermesGatewayBridge::start(
        session.clone(),
        root.path().join("hermes.sock"),
        "test-only".into(),
        Arc::new(ProjectUpdates(publisher.clone(), AtomicI64::new(1))),
        Bell::new(),
    )
    .unwrap();
    let pty = PtyTransport::default();
    pty.bind(
        session.clone(),
        Arc::new(HermesMuxHarness {
            mux: mux.clone(),
            bridge,
        }),
    );
    (root, mux, pty, publisher)
}

fn target() -> AcpSessionTarget {
    let session = SessionId("s_t1212_hermes".into());
    AcpSessionTarget {
        agent_id: AgentId("a_t1212_hermes".into()),
        runtime_id: session.clone(),
        session_id: session,
        conversation_id: Some("primary".into()),
    }
}

fn operator() -> Caller {
    Caller {
        agent_id: None,
        session: "operator".into(),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

#[tokio::test]
async fn t1212_headed_hermes_opens_existing_acp_under_explicit_grant() {
    let (_root, mux, pty, publisher) = bind_hermes().await;
    let target = target();
    let caller = operator();
    let denied = RoutedAcpSessionPort::new(pty.clone(), Arc::new(NoFallback), |_| false)
        .with_headed_terminal(HeadedAcpPolicy::Deny, Some(publisher.clone()));
    let denied = denied.attach_acp(&caller, &target).await;
    let allowed = RoutedAcpSessionPort::new(pty, Arc::new(NoFallback), |_| false)
        .with_headed_terminal(HeadedAcpPolicy::ExistingNativePolicy, Some(publisher));
    let allowed = allowed.attach_acp(&caller, &target).await;
    mux.kill_and_wait(Duration::from_secs(3)).await.unwrap();

    assert!(matches!(denied, Err(AcpPortError::Unsupported)));
    assert_eq!(
        allowed
            .expect("explicit grant should open existing headed Hermes ACP")
            .profile()
            .backend,
        AcpSessionBackend::StructuredBridge
    );
}

async fn send_plugin(stream: &mut BufReader<UnixStream>, mut frame: Value) {
    frame["token"] = json!("test-only");
    stream
        .get_mut()
        .write_all(format!("{frame}\n").as_bytes())
        .await
        .unwrap();
}

async fn next_acp(attachment: &mut AcpAttachment) -> Value {
    let frame = tokio::time::timeout(Duration::from_secs(4), attachment.recv())
        .await
        .expect("bounded ACP frame")
        .expect("live ACP attachment")
        .expect("not EOF");
    frame.into_parts().0.value().clone()
}

#[tokio::test]
async fn t1212_headed_hermes_settles_only_its_own_native_outcome() {
    let (root, mux, pty, publisher) = bind_hermes().await;
    let routed = RoutedAcpSessionPort::new(pty, Arc::new(NoFallback), |_| false)
        .with_headed_terminal(HeadedAcpPolicy::ExistingNativePolicy, Some(publisher));
    let mut attachment = routed.attach_acp(&operator(), &target()).await.unwrap();
    assert!(!attachment.profile().send_methods.contains("session/cancel"));
    assert!(!attachment
        .profile()
        .send_methods
        .contains(crate::daemon::headed_acp::SEND_QUEUED_NOW));
    let mut plugin = BufReader::new(
        UnixStream::connect(root.path().join("hermes.sock"))
            .await
            .unwrap(),
    );
    send_plugin(&mut plugin, json!({"t":"subscribe"})).await;
    for (index, (outcome, expected)) in [
        (json!("success"), Some("end_turn")),
        (json!("cancelled"), Some("cancelled")),
        (json!("failure"), None),
        (Value::Null, None),
    ]
    .into_iter()
    .enumerate()
    {
        let prompt = json!({"jsonrpc":"2.0","id":index,"method":"session/prompt",
            "params":{"sessionId":"primary","prompt":[{"type":"text","text":"fixture prompt"}]}});
        attachment
            .sender()
            .send(AcpMessage::parse(1, &prompt.to_string()).unwrap())
            .await
            .unwrap();
        let mut raw = String::new();
        tokio::time::timeout(Duration::from_secs(4), plugin.read_line(&mut raw))
            .await
            .unwrap()
            .unwrap();
        let incoming: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(incoming["text"], "fixture prompt");
        let id = &incoming["id"];
        send_plugin(
            &mut plugin,
            json!({"t":"processing_started","id":id,"text":incoming["text"]}),
        )
        .await;
        send_plugin(
            &mut plugin,
            json!({"t":"delivered","id":"different-turn","outcome":"success"}),
        )
        .await;
        send_plugin(&mut plugin, json!({"t":"agent_update","kind":"turn_end"})).await;
        send_plugin(
            &mut plugin,
            json!({"t":"agent_update","kind":"text","data":{"text":"ordering fence"}}),
        )
        .await;
        let mut accepted = false;
        loop {
            let frame = next_acp(&mut attachment).await;
            assert!(
                frame.get("id").is_none(),
                "foreign receipt or display TurnEnd settled the prompt: {frame}"
            );
            accepted |= frame["params"]["stage"] == "api_accepted";
            if frame["params"]["update"]["content"]["text"] == "ordering fence" {
                break;
            }
        }
        assert!(
            accepted,
            "native acceptance must precede projection after its receipt"
        );
        send_plugin(
            &mut plugin,
            json!({"t":"delivered","id":id,"outcome":outcome}),
        )
        .await;
        let terminal = next_acp(&mut attachment).await;
        assert_eq!(terminal["id"], index);
        if let Some(reason) = expected {
            assert_eq!(terminal["result"]["stopReason"], reason);
        } else {
            assert!(
                terminal["error"].is_object(),
                "not positive completion: {terminal}"
            );
        }
    }
    attachment.close().await.unwrap();
    mux.kill_and_wait(Duration::from_secs(3)).await.unwrap();
}
