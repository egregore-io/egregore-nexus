use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::{command_worker, daemon_ipc, dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::{
    codes, AgentAccessGrantRequest, AgentAccessRole, AgentCreateRequest, AgentCreateResponse,
    Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, GatewayProjectionKind, HarnessId,
    Kind, Locality, MetadataEntityKind, MetadataGetRequest, MetadataResponse, MetadataSetRequest,
    RegisterRequest, Request, RequestId, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::{DaemonStore, Store};

fn admin_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "demo".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn ipc_operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "demo".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
    }
}

fn rpc_req<T: serde::Serialize>(method: &str, params: &T) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(serde_json::to_value(params).unwrap()),
    }
}

#[tokio::test]
async fn runtimeless_agent_metadata_merge_emits_projection_and_enforces_revision() {
    let dir = tempfile::tempdir().unwrap();
    let daemon_store = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let publisher = GatewayStreamPublisher::new(64);
    let mut receiver = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(store, &Config::default(), Some(publisher));
    state.wait_for_runtime_identity_ready().await.unwrap();

    let created_resp = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "agent.create",
            &AgentCreateRequest {
                name: "meta-agent".into(),
                default_harness: Some(HarnessId::new("codex").unwrap()),
                project: Some("demo".into()),
                role: None,
            },
        ),
    )
    .await;
    assert!(created_resp.error.is_none(), "{:?}", created_resp.error);
    let created: AgentCreateResponse =
        serde_json::from_value(created_resp.result.unwrap()).unwrap();
    let agent_id = created.agent.agent_id.0;

    while receiver.try_recv().is_ok() {}

    // Direct RPC replacement follows the same object contract as HTTP and merge patches.
    for invalid in [
        serde_json::json!(null),
        serde_json::json!([]),
        serde_json::json!("scalar"),
    ] {
        let rejected = dispatch(
            &state,
            Some(admin_caller()),
            rpc_req(
                "metadata.set",
                &MetadataSetRequest {
                    entity: MetadataEntityKind::Agent,
                    id: agent_id.clone(),
                    metadata: invalid,
                    expected_revision: Some(0),
                    replace: Some(true),
                },
            ),
        )
        .await;
        assert_eq!(rejected.error.unwrap().code, codes::INVALID_PARAMS);
    }

    let set_one = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "metadata.set",
            &MetadataSetRequest {
                entity: MetadataEntityKind::Agent,
                id: agent_id.clone(),
                metadata: serde_json::json!({
                    "lens": { "project": "nexus", "jobRole": "worker" }
                }),
                expected_revision: Some(0),
                replace: None,
            },
        ),
    )
    .await;
    assert!(set_one.error.is_none(), "{:?}", set_one.error);
    let out_one: MetadataResponse = serde_json::from_value(set_one.result.unwrap()).unwrap();
    assert_eq!(out_one.agent_id.as_deref(), Some(agent_id.as_str()));
    assert_eq!(out_one.revision, 1);
    assert_eq!(out_one.etag.as_deref(), Some("\"1\""));
    assert_eq!(
        out_one.metadata,
        serde_json::json!({ "lens": { "project": "nexus", "jobRole": "worker" } })
    );

    let projected = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = receiver.recv().await.unwrap() {
                if event.kind == GatewayProjectionKind::IdentityMetadataUpdated {
                    return event;
                }
            }
        }
    })
    .await
    .expect("runtime-less agent must still emit identity.metadata.updated");
    assert_eq!(projected.payload["agentId"], agent_id);
    assert_eq!(projected.payload["name"], "meta-agent");
    assert_eq!(projected.payload["revision"], 1);
    assert_eq!(
        projected.payload["metadata"],
        serde_json::json!({ "lens": { "project": "nexus", "jobRole": "worker" } })
    );

    let set_two = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "metadata.set",
            &MetadataSetRequest {
                entity: MetadataEntityKind::Agent,
                id: "meta-agent".into(),
                metadata: serde_json::json!({
                    "lens": { "jobRole": "lead" },
                    "custom": true
                }),
                expected_revision: None,
                replace: None,
            },
        ),
    )
    .await;
    assert!(set_two.error.is_none(), "{:?}", set_two.error);
    let out_two: MetadataResponse = serde_json::from_value(set_two.result.unwrap()).unwrap();
    assert_eq!(out_two.revision, 2);
    assert_eq!(out_two.etag.as_deref(), Some("\"2\""));
    assert_eq!(
        out_two.metadata,
        serde_json::json!({
            "lens": { "project": "nexus", "jobRole": "lead" },
            "custom": true
        })
    );

    let got = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "metadata.get",
            &MetadataGetRequest {
                entity: MetadataEntityKind::Agent,
                id: agent_id.clone(),
            },
        ),
    )
    .await;
    assert!(got.error.is_none(), "{:?}", got.error);
    let got_out: MetadataResponse = serde_json::from_value(got.result.unwrap()).unwrap();
    assert_eq!(got_out.agent_id.as_deref(), Some(agent_id.as_str()));
    assert_eq!(got_out.revision, 2);
    assert_eq!(got_out.etag.as_deref(), Some("\"2\""));
    assert_eq!(got_out.metadata, out_two.metadata);

    // Command worker + daemon IPC preserves -32014 PRECONDITION_FAILED and structured data.
    let worker_state = state.clone();
    let worker = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if command_worker::process_next(&worker_state)
                    .await
                    .expect("metadata command worker succeeds")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("metadata command reaches the worker after IPC admission");
    });
    let ipc_resp = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "req_stale_meta".into(),
            caller: Some(ipc_operator()),
            call: DaemonIpcCall::Command {
                command_id: "cmd_stale_meta".into(),
                kind: nexus_store::command_kinds::metadata::SET.into(),
                params: serde_json::to_value(MetadataSetRequest {
                    entity: MetadataEntityKind::Agent,
                    id: agent_id.clone(),
                    metadata: serde_json::json!({ "lens": { "jobRole": "stale" } }),
                    expected_revision: Some(1),
                    replace: None,
                })
                .unwrap(),
                idempotency_key: None,
            },
        },
    )
    .await;
    worker.await.expect("metadata command worker completes");
    let err = ipc_resp
        .error
        .expect("stale revision must fail with -32014");
    assert_eq!(err.code, codes::PRECONDITION_FAILED);
    assert_eq!(
        err.data,
        Some(serde_json::json!({
            "code": "precondition_failed",
            "currentRevision": 2,
            "etag": "\"2\""
        }))
    );
}

#[tokio::test]
async fn acl_audit_uses_merge_patch_and_identity_upserted_carries_agent_metadata() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(64);
    let mut receiver = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(store, &Config::default(), Some(publisher));
    state.wait_for_runtime_identity_ready().await.unwrap();

    let reg = dispatch(
        &state,
        None,
        rpc_req(
            "register",
            &RegisterRequest {
                name: Some("audited-agent".into()),
                agent_id: None,
                harness: HarnessId::new("codex").unwrap(),
                harness_session_id: "hs-audited".into(),
                project: "demo".into(),
                client_key: "ck-audited".into(),
                runtime_credential: None,
                tier: Tier::Agent,
                kind: Some(Kind::Agent),
                locality: Default::default(),
                access: None,
                role: None,
                cwd: None,
            },
        ),
    )
    .await;
    assert!(reg.error.is_none(), "{:?}", reg.error);
    let reg_out: nexus_contracts::RegisterResponse =
        serde_json::from_value(reg.result.unwrap()).unwrap();
    let agent_id = reg_out.agent_id.unwrap().0;

    let set = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "metadata.set",
            &MetadataSetRequest {
                entity: MetadataEntityKind::Agent,
                id: agent_id.clone(),
                metadata: serde_json::json!({ "lens": { "jobRole": "reviewer" } }),
                expected_revision: Some(0),
                replace: None,
            },
        ),
    )
    .await;
    assert!(set.error.is_none(), "{:?}", set.error);
    while receiver.try_recv().is_ok() {}

    let grant = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "agent.grantAccess",
            &AgentAccessGrantRequest {
                name: "audited-agent".into(),
                agent_id: Some(nexus_contracts::AgentId(agent_id.clone())),
                principal: "viewer-user".into(),
                project: Some("demo".into()),
                principal_agent_id: None,
                role: AgentAccessRole::Viewer,
            },
        ),
    )
    .await;
    assert!(grant.error.is_none(), "{:?}", grant.error);

    let got = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "metadata.get",
            &MetadataGetRequest {
                entity: MetadataEntityKind::Agent,
                id: agent_id.clone(),
            },
        ),
    )
    .await;
    let got_out: MetadataResponse = serde_json::from_value(got.result.unwrap()).unwrap();
    assert_eq!(got_out.revision, 2);
    assert_eq!(
        got_out.metadata["lens"]["jobRole"],
        serde_json::json!("reviewer")
    );
    assert_eq!(
        got_out.metadata["nexusAclAudit"]["last"]["op"],
        serde_json::json!("grant")
    );

    let mut saw_metadata_updated = false;
    let mut saw_identity_upserted_with_meta = false;
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while !(saw_metadata_updated && saw_identity_upserted_with_meta) {
            if let GatewayStreamFrame::Projection { event } = receiver.recv().await.unwrap() {
                if event.kind == GatewayProjectionKind::IdentityMetadataUpdated
                    && event.payload["agentId"] == agent_id
                    && event.payload["revision"] == 2
                {
                    saw_metadata_updated = true;
                }
                if event.kind == GatewayProjectionKind::IdentityUpserted
                    && event.payload["agentId"] == agent_id
                    && event.payload["metadataRevision"] == 2
                    && event.payload["agentMetadata"]["lens"]["jobRole"] == "reviewer"
                {
                    saw_identity_upserted_with_meta = true;
                }
            }
        }
    })
    .await;
    assert!(saw_metadata_updated, "expected identity.metadata.updated");
    assert!(
        saw_identity_upserted_with_meta,
        "expected identity.upserted with agentMetadata & metadataRevision"
    );
}
