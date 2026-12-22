#![recursion_limit = "256"]

use std::sync::Arc;

use libsql::params;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::agents::AgentListRequest;
use nexus_contracts::enums::{Kind, Locality, Tier};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::Caller;
use nexus_contracts::register::{MemberListRequest, RegisterRequest, RenameRequest};
use nexus_contracts::send::{SendRequest, SendTarget};
use nexus_contracts::HarnessId;
use nexus_store::Store;

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn local_operator_caller(name: &str) -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: name.into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn owner_passkey_caller(name: &str, session_id: &str) -> Caller {
    Caller {
        agent_id: None,
        session: SessionId(session_id.into()),
        name: name.into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::External,
        access: Some("owner".into()),
        principal_id: Some("owner:dev_phone_1".into()),
    }
}

fn non_owner_device_caller(name: &str, session_id: &str) -> Caller {
    Caller {
        agent_id: None,
        session: SessionId(session_id.into()),
        name: name.into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::External,
        access: Some("device".into()),
        principal_id: Some("device:dev_tablet_1".into()),
    }
}

async fn message_agent_ids(store: &Store, message_id: &str) -> (Option<String>, Option<String>) {
    let mut rows = store
        .conn
        .query(
            "SELECT from_agent_id, to_agent_id FROM messages WHERE message_id = ?1",
            params![message_id.to_string()],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().expect("message row must exist");
    let from_agent_id: Option<String> = row.get(0).unwrap();
    let to_agent_id: Option<String> = row.get(1).unwrap();
    (from_agent_id, to_agent_id)
}

#[tokio::test]
async fn existing_agent_with_operator_display_name_does_not_block_owner_send() {
    let state = test_state().await;
    for (name, harness_id, client_key) in [
        ("buildoperator", "h_buildoperator", "ck_buildoperator"),
        ("reviewer", "h_reviewer", "ck_reviewer"),
    ] {
        state
            .identity
            .register(RegisterRequest {
                name: Some(name.into()),
                agent_id: None,
                harness: HarnessId::new("claude").unwrap(),
                harness_session_id: harness_id.into(),
                project: "default".into(),
                client_key: client_key.into(),
                runtime_credential: None,
                tier: Tier::Agent,
                kind: Some(Kind::Agent),
                locality: Locality::Local,
                access: None,
                role: None,
                cwd: None,
            })
            .await
            .expect("register an ordinary existing agent");
    }

    let result = state
        .bus
        .send(
            &local_operator_caller("buildoperator"),
            SendRequest {
                to: SendTarget::dm_name("reviewer"),
                summary: None,
                body: "review requested".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("an existing agent of the same display name must not block the owner's DM");
    assert_eq!(result.fanout, Some(1));
}

#[tokio::test]
async fn existing_app_session_display_name_does_not_block_owner_send() {
    let state = test_state().await;
    for (name, key, kind) in [
        ("buildoperator", "ck_build_app", Kind::App),
        ("reviewer", "ck_review_agent", Kind::Agent),
    ] {
        let registered = state
            .identity
            .register(RegisterRequest {
                name: Some(name.into()),
                agent_id: None,
                harness: HarnessId::new("claude").unwrap(),
                harness_session_id: format!("fixture_{name}"),
                project: "default".into(),
                client_key: key.into(),
                runtime_credential: None,
                tier: Tier::Agent,
                kind: Some(kind),
                locality: Locality::Local,
                access: None,
                role: None,
                cwd: None,
            })
            .await
            .expect("ordinary app/agent registration");
        if kind == Kind::App {
            assert!(
                registered.agent_id.is_none(),
                "app reserves only the session label"
            );
        }
    }
    let result = state
        .bus
        .send(
            &local_operator_caller("buildoperator"),
            SendRequest {
                to: SendTarget::dm_name("reviewer"),
                summary: None,
                body: "review requested".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("an existing app with the same display name must not block the owner's DM");
    assert_eq!(result.fanout, Some(1));
    assert!(message_agent_ids(&state.store, &result.message_id.0)
        .await
        .0
        .is_some_and(|id| id.starts_with("h_")));
}

#[tokio::test]
async fn owner_uses_durable_nexus_identity_for_dms_replies_and_renames() {
    let state = test_state().await;

    // Register agent `triage` via the standard nexus-identity path.
    let reg = state
        .identity
        .register(RegisterRequest {
            name: Some("triage".into()),
            agent_id: None,
            harness: HarnessId::new("claude").unwrap(),
            harness_session_id: "h_triage_1".into(),
            project: "default".into(),
            client_key: "ck_triage_1".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .expect("register triage");
    let coordinator_agent_id = reg.agent_id.clone().expect("triage agent_id");
    let coordinator_caller = Caller {
        agent_id: Some(coordinator_agent_id.clone()),
        session: reg.session_id.clone(),
        name: "triage".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    // 1. Phone owner passkey caller sends a DM to triage.
    let owner_phone = owner_passkey_caller("Local Owner", "dvs_phone_1");
    let out_ack = state
        .bus
        .send(
            &owner_phone,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("triage".into()),
                    agent_id: None,
                },
                summary: None,
                body: "hello from phone".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("owner phone DM to triage");
    let (out_from_id, out_to_id) = message_agent_ids(&state.store, &out_ack.message_id.0).await;
    let owner_id = out_from_id
        .clone()
        .expect("owner DM must stamp durable human from_agent_id");
    assert!(
        owner_id.starts_with("h_"),
        "expected durable human identity id (h_*), got {owner_id:?}"
    );
    assert_eq!(out_to_id.as_deref(), Some(coordinator_agent_id.0.as_str()));

    // 2. Local operator DM also carries the EXACT SAME durable human identity id.
    let local_op = local_operator_caller("Local Owner");
    let local_ack = state
        .bus
        .send(
            &local_op,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("triage".into()),
                    agent_id: None,
                },
                summary: None,
                body: "hello from desktop".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("local operator DM to triage");
    let (local_from_id, _) = message_agent_ids(&state.store, &local_ack.message_id.0).await;
    assert_eq!(local_from_id.as_deref(), Some(owner_id.as_str()));

    // 3. Agent reply via `nexus dm operator` resolves to the owner's durable id with 0 fanout.
    let reply_op_ack = state
        .bus
        .send(
            &coordinator_caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("operator".into()),
                    agent_id: None,
                },
                summary: None,
                body: "reply via operator".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("triage dm operator");
    assert_eq!(
        reply_op_ack.fanout,
        Some(0),
        "human DM must not enqueue runtime delivery"
    );
    let (reply_op_from, reply_op_to) =
        message_agent_ids(&state.store, &reply_op_ack.message_id.0).await;
    assert_eq!(reply_op_from.as_deref(), Some(coordinator_agent_id.0.as_str()));
    assert_eq!(reply_op_to.as_deref(), Some(owner_id.as_str()));

    // 4. Agent reply via `nexus dm "Local Owner"` resolves to the same durable id with 0 fanout.
    let reply_name_ack = state
        .bus
        .send(
            &coordinator_caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("Local Owner".into()),
                    agent_id: None,
                },
                summary: None,
                body: "reply via display name".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("triage dm Local Owner");
    assert_eq!(reply_name_ack.fanout, Some(0));
    let (_, reply_name_to) = message_agent_ids(&state.store, &reply_name_ack.message_id.0).await;
    assert_eq!(reply_name_to.as_deref(), Some(owner_id.as_str()));

    // 5. Agent `nexus reply` to owner's DM resolves by durable id with 0 fanout.
    let reply_ctx_ack = state
        .bus
        .send(
            &coordinator_caller,
            SendRequest {
                to: SendTarget::Reply,
                summary: None,
                body: "reply in context".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("triage nexus reply");
    assert_eq!(reply_ctx_ack.fanout, Some(0));
    let (_, reply_ctx_to) = message_agent_ids(&state.store, &reply_ctx_ack.message_id.0).await;
    assert_eq!(reply_ctx_to.as_deref(), Some(owner_id.as_str()));

    // 6. Owner renames themselves via nexus-identity; durable id stays unchanged and new name routes.
    state
        .identity
        .rename(
            &local_op,
            RenameRequest {
                name: "Owner".into(),
            },
        )
        .await
        .expect("rename human owner identity");

    let post_rename_reply = state
        .bus
        .send(
            &coordinator_caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("Owner".into()),
                    agent_id: None,
                },
                summary: None,
                body: "reply after rename".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("triage dm renamed Owner");
    assert_eq!(post_rename_reply.fanout, Some(0));
    let (_, post_rename_to) =
        message_agent_ids(&state.store, &post_rename_reply.message_id.0).await;
    assert_eq!(post_rename_to.as_deref(), Some(owner_id.as_str()));

    // 7. Human owner identity must NOT leak into agent rosters (members or agent list).
    let members = state
        .identity
        .members(
            &local_op,
            MemberListRequest {
                include_offline: Some(true),
                include_dead: Some(true),
                project: None,
            },
        )
        .await
        .expect("members list");
    assert!(
        !members
            .members
            .iter()
            .any(|m| m.agent_id.as_ref().map(|id| id.0.as_str()) == Some(owner_id.as_str())),
        "human owner must not appear in IdentityService::members: {:?}",
        members.members
    );
    let agent_list = state
        .list_agent_identities(
            &local_op,
            AgentListRequest {
                project: Some("default".into()),
                include_disabled: Some(true),
            },
        )
        .await
        .expect("list_agent_identities");
    assert!(
        !agent_list
            .agents
            .iter()
            .any(|a| a.agent_id.0 == owner_id),
        "human owner must not appear in list_agent_identities: {:?}",
        agent_list.agents
    );

    // 8. Negative security control: non-owner paired device must NOT inherit the owner's durable id.
    let device_caller = non_owner_device_caller("Tablet Guest", "dvs_tablet_1");
    let dev_ack = state
        .bus
        .send(
            &device_caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("triage".into()),
                    agent_id: None,
                },
                summary: None,
                body: "from non-owner tablet".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("device dm to triage");
    let (dev_from_id, _) = message_agent_ids(&state.store, &dev_ack.message_id.0).await;
    assert_ne!(
        dev_from_id.as_deref(),
        Some(owner_id.as_str()),
        "non-owner device must never be stamped with owner durable identity"
    );
}
