// Computing the composed command worker future's layout exceeds the default test crate limit.
#![recursion_limit = "256"]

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
        device_authority: None,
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
                auto_reply: None,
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
                    id_kind: None,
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
                id_kind: None,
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
                id_kind: None,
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
                id_kind: None,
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
                    id_kind: None,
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
                id_kind: None,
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
                id_kind: None,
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

// ---- Operator-only `metadata.role` and daemon-owned `nexusAclAudit` ----

fn agent_caller(agent_id: &str, session_id: &str, name: &str, tier: Tier) -> Caller {
    Caller {
        agent_id: Some(nexus_contracts::AgentId(agent_id.into())),
        session: SessionId(session_id.into()),
        name: name.into(),
        project: "demo".into(),
        tier,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn remote_admin_caller() -> Caller {
    Caller {
        locality: Locality::External,
        ..admin_caller()
    }
}

async fn register_agent(state: &AppState, name: &str) -> (String, String) {
    let reg = dispatch(
        state,
        None,
        rpc_req(
            "register",
            &RegisterRequest {
                name: Some(name.into()),
                agent_id: None,
                harness: HarnessId::new("codex").unwrap(),
                harness_session_id: format!("hs-{name}"),
                project: "demo".into(),
                client_key: format!("ck-{name}"),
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
    let out: nexus_contracts::RegisterResponse =
        serde_json::from_value(reg.result.unwrap()).unwrap();
    (out.agent_id.unwrap().0, out.session_id.0)
}

async fn set_agent_metadata(
    state: &AppState,
    caller: Caller,
    id: &str,
    metadata: serde_json::Value,
    replace: bool,
) -> Result<MetadataResponse, nexus_contracts::RpcError> {
    let resp = dispatch(
        state,
        Some(caller),
        rpc_req(
            "metadata.set",
            &MetadataSetRequest {
                entity: MetadataEntityKind::Agent,
                id: id.into(),
                id_kind: None,
                metadata,
                expected_revision: None,
                replace: replace.then_some(true),
            },
        ),
    )
    .await;
    match resp.error {
        Some(error) => Err(error),
        None => Ok(serde_json::from_value(resp.result.unwrap()).unwrap()),
    }
}

async fn agent_metadata_now(state: &AppState, id: &str) -> MetadataResponse {
    let got = dispatch(
        state,
        Some(admin_caller()),
        rpc_req(
            "metadata.get",
            &MetadataGetRequest {
                entity: MetadataEntityKind::Agent,
                id: id.into(),
                id_kind: None,
            },
        ),
    )
    .await;
    assert!(got.error.is_none(), "{:?}", got.error);
    serde_json::from_value(got.result.unwrap()).unwrap()
}

#[track_caller]
fn assert_forbidden(result: Result<MetadataResponse, nexus_contracts::RpcError>) {
    let error = result.expect_err("write must be refused");
    assert_eq!(error.code, codes::FORBIDDEN, "{error:?}");
    assert_eq!(error.data, Some(serde_json::json!({ "code": "forbidden" })));
}

#[tokio::test]
async fn agent_role_metadata_is_operator_only_and_every_change_is_audited() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty_with_gateway_stream(store, &Config::default(), None);
    state.wait_for_runtime_identity_ready().await.unwrap();
    let (one_id, one_session) = register_agent(&state, "role-one").await;
    let (two_id, two_session) = register_agent(&state, "role-two").await;
    let one = agent_caller(&one_id, &one_session, "role-one", Tier::Agent);
    let two = agent_caller(&two_id, &two_session, "role-two", Tier::Agent);

    // An agent can never give itself or another agent a role.
    assert_forbidden(
        set_agent_metadata(
            &state,
            one.clone(),
            &one_id,
            serde_json::json!({ "role": "lead" }),
            false,
        )
        .await,
    );
    assert_forbidden(
        set_agent_metadata(
            &state,
            one.clone(),
            &two_id,
            serde_json::json!({ "role": "lead" }),
            false,
        )
        .await,
    );
    // A remote Admin Principal has no operator authority over roles (T-1296 privileged agents
    // do: see the end of this test).
    assert_forbidden(
        set_agent_metadata(
            &state,
            remote_admin_caller(),
            &two_id,
            serde_json::json!({ "role": "lead" }),
            false,
        )
        .await,
    );
    assert_eq!(agent_metadata_now(&state, &two_id).await.revision, 0);

    // The local operator sets the role; the change is audited in the same revision.
    let set = set_agent_metadata(
        &state,
        admin_caller(),
        &two_id,
        serde_json::json!({ "role": "reviewer" }),
        false,
    )
    .await
    .unwrap();
    assert_eq!(set.revision, 1);
    assert_eq!(set.metadata["role"], "reviewer");
    let last = &set.metadata["nexusAclAudit"]["last"];
    assert_eq!(last["kind"], "role");
    assert_eq!(last["from"], serde_json::Value::Null);
    assert_eq!(last["to"], "reviewer");
    assert_eq!(last["actor"], "operator");
    assert_eq!(last["actorId"], "session:local-operator");
    assert_eq!(last["revision"], 1);
    assert!(last["at"].as_i64().is_some_and(|at| at > 0));
    let audit = set.metadata["nexusAclAudit"].clone();

    // The agent cannot clear it, replace it away, or touch the audit.
    assert_forbidden(
        set_agent_metadata(
            &state,
            two.clone(),
            &two_id,
            serde_json::json!({ "role": null }),
            false,
        )
        .await,
    );
    assert_forbidden(
        set_agent_metadata(
            &state,
            two.clone(),
            &two_id,
            serde_json::json!({ "nexusAclAudit": audit.clone(), "custom": 1 }),
            true,
        )
        .await,
    );
    assert_forbidden(
        set_agent_metadata(
            &state,
            two.clone(),
            &two_id,
            serde_json::json!({ "nexusAclAudit": null }),
            false,
        )
        .await,
    );
    // The operator cannot erase or forge the audit either.
    assert_forbidden(
        set_agent_metadata(
            &state,
            admin_caller(),
            &two_id,
            serde_json::json!({ "nexusAclAudit": null }),
            false,
        )
        .await,
    );
    assert_forbidden(
        set_agent_metadata(
            &state,
            admin_caller(),
            &two_id,
            serde_json::json!({ "nexusAclAudit": { "events": [] } }),
            false,
        )
        .await,
    );
    assert_eq!(agent_metadata_now(&state, &two_id).await.revision, 1);

    // Ordinary keys and a replace that keeps role and audit stay open to the agent.
    let merged = set_agent_metadata(
        &state,
        two.clone(),
        &two_id,
        serde_json::json!({ "lens": { "jobRole": "worker" } }),
        false,
    )
    .await
    .unwrap();
    assert_eq!(merged.revision, 2);
    assert_eq!(merged.metadata["role"], "reviewer");
    let replaced = set_agent_metadata(
        &state,
        two.clone(),
        &two_id,
        serde_json::json!({ "role": "reviewer", "nexusAclAudit": audit.clone(), "custom": 1 }),
        true,
    )
    .await
    .unwrap();
    assert_eq!(replaced.revision, 3);
    assert_eq!(
        replaced.metadata,
        serde_json::json!({ "role": "reviewer", "nexusAclAudit": audit, "custom": 1 })
    );

    // Operator change and clear are both audited, oldest first.
    let changed = set_agent_metadata(
        &state,
        admin_caller(),
        &two_id,
        serde_json::json!({ "role": "lead" }),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        changed.metadata["nexusAclAudit"]["last"]["from"],
        "reviewer"
    );
    assert_eq!(changed.metadata["nexusAclAudit"]["last"]["to"], "lead");
    let cleared = set_agent_metadata(
        &state,
        admin_caller(),
        &two_id,
        serde_json::json!({ "role": null }),
        false,
    )
    .await
    .unwrap();
    assert!(cleared.metadata.get("role").is_none());
    let events = cleared.metadata["nexusAclAudit"]["events"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(events.len(), 3);
    assert_eq!(events[2]["from"], "lead");
    assert_eq!(events[2]["to"], serde_json::Value::Null);

    // The internal ACL audit writer still appends to the protected key.
    let grant = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "agent.grantAccess",
            &AgentAccessGrantRequest {
                name: "role-two".into(),
                agent_id: Some(nexus_contracts::AgentId(two_id.clone())),
                principal: "viewer-user".into(),
                project: Some("demo".into()),
                principal_agent_id: None,
                role: AgentAccessRole::Viewer,
            },
        ),
    )
    .await;
    assert!(grant.error.is_none(), "{:?}", grant.error);
    let after_grant = agent_metadata_now(&state, &two_id).await;
    assert_eq!(after_grant.metadata["nexusAclAudit"]["last"]["op"], "grant");
    assert_eq!(
        after_grant.metadata["nexusAclAudit"]["events"]
            .as_array()
            .unwrap()
            .len(),
        4
    );

    // T-1296: an Admin-tier (privileged) agent has operator authority over roles. A remote Admin
    // Principal still has none.
    let admin_agent = agent_caller(&one_id, &one_session, "role-one", Tier::Admin);
    let granted = set_agent_metadata(
        &state,
        admin_agent.clone(),
        &two_id,
        serde_json::json!({ "role": "lead" }),
        false,
    )
    .await
    .expect("a privileged agent may set another agent's role");
    assert_eq!(granted.metadata["role"], "lead");
    let reset = set_agent_metadata(
        &state,
        admin_agent,
        &two_id,
        serde_json::json!({ "role": null }),
        false,
    )
    .await
    .expect("a privileged agent may clear the role again");
    assert!(reset.metadata.get("role").is_none_or(|role| role.is_null()));
}

#[tokio::test]
async fn protected_agent_metadata_refusal_survives_command_worker_and_ipc_as_forbidden() {
    let dir = tempfile::tempdir().unwrap();
    let daemon_store = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire_pty_with_gateway_stream(store, &Config::default(), None);
    state.wait_for_runtime_identity_ready().await.unwrap();
    let (agent_id, _) = register_agent(&state, "role-ipc").await;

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
            request_id: "req_forged_audit".into(),
            caller: Some(ipc_operator()),
            call: DaemonIpcCall::Command {
                command_id: "cmd_forged_audit".into(),
                kind: nexus_store::command_kinds::metadata::SET.into(),
                params: serde_json::to_value(MetadataSetRequest {
                    entity: MetadataEntityKind::Agent,
                    id: agent_id.clone(),
                    id_kind: None,
                    metadata: serde_json::json!({ "nexusAclAudit": { "events": [] } }),
                    expected_revision: None,
                    replace: None,
                })
                .unwrap(),
                idempotency_key: None,
            },
        },
    )
    .await;
    worker.await.expect("metadata command worker completes");
    let err = ipc_resp.error.expect("audit write must be refused");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert_eq!(err.data, Some(serde_json::json!({ "code": "forbidden" })));
    assert_eq!(agent_metadata_now(&state, &agent_id).await.revision, 0);
}

#[tokio::test]
async fn default_mode_is_operator_only_validated_and_audited() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty_with_gateway_stream(store, &Config::default(), None);
    state.wait_for_runtime_identity_ready().await.unwrap();
    let (id, session) = register_agent(&state, "mode-one").await;
    let me = agent_caller(&id, &session, "mode-one", Tier::Agent);
    let admin_agent = agent_caller(&id, &session, "mode-one", Tier::Admin);

    // skip-all is an escalation: no agent may set its own approval mode, at any tier.
    for caller in [me.clone(), admin_agent, remote_admin_caller()] {
        assert_forbidden(
            set_agent_metadata(
                &state,
                caller,
                &id,
                serde_json::json!({ "default_mode": "skip-all" }),
                false,
            )
            .await,
        );
    }
    assert_eq!(agent_metadata_now(&state, &id).await.revision, 0);

    // Unknown modes are rejected even for the operator; aliases normalize to the canonical token.
    let bad = set_agent_metadata(
        &state,
        admin_caller(),
        &id,
        serde_json::json!({ "default_mode": "yolo" }),
        false,
    )
    .await
    .expect_err("unknown mode must be rejected");
    assert_eq!(bad.code, codes::INVALID_PARAMS, "{bad:?}");
    let set = set_agent_metadata(
        &state,
        admin_caller(),
        &id,
        serde_json::json!({ "defaultMode": "Accept_Edits" }),
        false,
    )
    .await
    .unwrap();
    assert_eq!(set.metadata["default_mode"], "accept-edits");
    assert!(set.metadata.get("defaultMode").is_none());
    let last = &set.metadata["nexusAclAudit"]["last"];
    assert_eq!(last["kind"], "default_mode");
    assert_eq!(last["from"], serde_json::Value::Null);
    assert_eq!(last["to"], "accept-edits");
    assert_eq!(last["actor"], "operator");

    // The agent cannot clear it either, but unrelated keys stay writable by the agent.
    assert_forbidden(
        set_agent_metadata(
            &state,
            me.clone(),
            &id,
            serde_json::json!({ "default_mode": null }),
            false,
        )
        .await,
    );
    let other = set_agent_metadata(&state, me, &id, serde_json::json!({ "custom": 1 }), false)
        .await
        .unwrap();
    assert_eq!(other.metadata["default_mode"], "accept-edits");
}
