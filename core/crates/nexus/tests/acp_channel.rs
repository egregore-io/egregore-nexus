//! Service admission witnesses use a real migrated Store; no runtime discovery or providers.
use nexus::daemon::{services::acp_channel, AppState};
use nexus_common::Config;
use nexus_contracts::*;
use nexus_store::Store;
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
struct NoNativeEffects(AtomicUsize);
#[async_trait::async_trait]
impl AcpSessionPort for NoNativeEffects {
    async fn attach_acp(&self, _: &Caller, _: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(AcpPortError::Unsupported)
    }
}
async fn fixture() -> (AppState, Arc<NoNativeEffects>) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::wire(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let native = Arc::new(NoNativeEffects::default());
    state.acp_sessions = native.clone();
    (state, native)
}
fn params() -> serde_json::Value {
    json!({"protocolVersion":1,"agentId":"agent","runtimeId":"runtime","sessionId":"runtime","access":"control"})
}
#[tokio::test]
async fn open_shape_is_strict_before_native_admission() {
    let (state, native) = fixture().await;
    for (field, value) in [
        ("protocolVersion", json!(2)),
        ("runtimeId", json!("old")),
        ("agentId", json!("")),
        ("conversationId", json!("private\ncontext")),
        ("conversationId", json!(null)),
        ("access", json!("admin")),
        ("owner", json!("forged")),
        ("acceptsContextDescriptor", json!(null)),
        ("acceptsContextDescriptor", json!("true")),
        ("acceptsContextDescriptor", json!(1)),
    ] {
        let mut p = params();
        p[field] = value;
        let failure = acp_channel::open(&state, None, p)
            .await
            .err()
            .expect("strict refusal");
        assert_eq!(failure.code, codes::INVALID_PARAMS, "{field}: {failure:?}");
    }
    assert_eq!(native.0.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn principal_id_admin_claim_and_remote_operator_shape_are_not_authentication() {
    let (state, native) = fixture().await;
    let proof = DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::External,
        access: None,
        principal_id: Some("claimed-admin-principal".into()),
        tier: Tier::Admin,
        device_authority: None,
    };
    for evidence in [
        None,
        Some(proof.clone()),
        Some(DaemonIpcCaller {
            session_id: Some("unknown".into()),
            runtime_id: Some("unknown".into()),
            locality: Locality::Local,
            ..proof.clone()
        }),
        Some(DaemonIpcCaller {
            client_key: Some("unknown".into()),
            ..proof
        }),
    ] {
        assert_eq!(
            acp_channel::open(&state, evidence, params())
                .await
                .err()
                .unwrap()
                .code,
            codes::UNAUTHORIZED
        );
    }
    assert_eq!(native.0.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn non_owning_observation_is_truthfully_unsupported_without_attaching() {
    let (state, native) = fixture().await;
    let mut p = params();
    p["access"] = json!("observe");
    assert_eq!(
        acp_channel::open(&state, None, p).await.err().unwrap().code,
        codes::METHOD_NOT_FOUND
    );
    assert_eq!(native.0.load(Ordering::SeqCst), 0);
}
