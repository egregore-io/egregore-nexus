//! T-1212: test the actual headed Hermes mux input and existing ACP routing.

use crate::daemon::headed_acp::HeadedAcpPolicy;
use crate::daemon::routed_acp_sessions::RoutedAcpSessionPort;
use nexus_contracts::{
    AcpAttachment, AcpPortError, AcpPortResult, AcpSessionBackend, AcpSessionPort,
    AcpSessionTarget, AgentId, Caller, Tier, WsEvent,
};

use super::*;

struct NoFallback;

#[async_trait]
impl AcpSessionPort for NoFallback {
    async fn attach_acp(&self, _: &Caller, _: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        panic!("headless must not take over a bound headed Hermes session");
    }
}

struct DiscardUpdates;

#[async_trait]
impl EventSink for DiscardUpdates {
    async fn emit(&self, _: WsEvent) {}
}

#[tokio::test]
async fn t1212_headed_hermes_opens_existing_acp_under_explicit_grant() {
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
    let bridge = HermesGatewayBridge::start(
        session.clone(),
        root.path().join("hermes.sock"),
        "test-only".into(),
        Arc::new(DiscardUpdates),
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
    let publisher = GatewayStreamPublisher::new(16);
    let target = AcpSessionTarget {
        agent_id: AgentId("a_t1212_hermes".into()),
        runtime_id: session.clone(),
        session_id: session,
        conversation_id: Some("primary".into()),
    };
    let caller = Caller {
        agent_id: None,
        session: "operator".into(),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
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
