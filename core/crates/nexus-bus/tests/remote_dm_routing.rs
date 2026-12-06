use std::sync::Arc;

use async_trait::async_trait;
use nexus_bus::Bus;
use nexus_contracts::ack::{AckRequest, AckResponse, AckThreadsRequest};
use nexus_contracts::batch::{ConsumeRequest, NexusBatch};
use nexus_contracts::codes;
use nexus_contracts::enums::Tier;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::{MessageId, SessionId};
use nexus_contracts::ports::{
    BusPort, Caller, ContractError, DispatchPort, EventSink, IdentityPort, PortResult,
};
use nexus_contracts::register::{
    HeartbeatResponse, MemberListRequest, MemberListResponse, RegisterRequest, RegisterResponse,
    StatusRequest, StatusResponse, Whoami,
};
use nexus_contracts::send::{SendRequest, SendTarget};
use nexus_contracts::threads::{CreateThreadRequest, DeleteThreadRequest, ThreadMemberRequest};
use nexus_store::repos::Threads;
use nexus_store::Store;

const PROJECT: &str = "default";

struct MockRealtime;

#[async_trait]
impl DispatchPort for MockRealtime {
    async fn enqueue(&self, _recipient: &SessionId, _message: &MessageId) -> PortResult<()> {
        Ok(())
    }

    async fn consume(&self, _caller: &Caller, _req: ConsumeRequest) -> PortResult<NexusBatch> {
        unimplemented!()
    }

    async fn ack(&self, _caller: &Caller, _req: AckRequest) -> PortResult<AckResponse> {
        unimplemented!()
    }

    async fn ack_threads(
        &self,
        _caller: &Caller,
        _req: AckThreadsRequest,
    ) -> PortResult<AckResponse> {
        unimplemented!()
    }
}

struct NoopSink;

#[async_trait]
impl EventSink for NoopSink {
    async fn emit(&self, _event: WsEvent) {}
}

struct EmptyIdentity;

#[async_trait]
impl IdentityPort for EmptyIdentity {
    async fn register(&self, _req: RegisterRequest) -> PortResult<RegisterResponse> {
        unimplemented!()
    }

    async fn whoami(&self, _caller: &Caller) -> PortResult<Whoami> {
        unimplemented!()
    }

    async fn resolve(&self, _project: &str, name: &str) -> PortResult<Caller> {
        Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("unknown member: {name}"),
        })
    }

    async fn members(
        &self,
        _caller: &Caller,
        _req: MemberListRequest,
    ) -> PortResult<MemberListResponse> {
        unimplemented!()
    }

    async fn status(&self, _caller: &Caller, _req: StatusRequest) -> PortResult<StatusResponse> {
        unimplemented!()
    }

    async fn heartbeat(&self, _caller: &Caller) -> PortResult<HeartbeatResponse> {
        unimplemented!()
    }

    async fn assign_project(
        &self,
        _name: &str,
        _to_project: &str,
    ) -> PortResult<nexus_contracts::AssignProjectResponse> {
        unimplemented!()
    }
}

fn caller(name: &str, session: &str) -> Caller {
    Caller {
        agent_id: None,
        session: SessionId(session.into()),
        name: name.into(),
        project: PROJECT.into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn admin_caller(name: &str, session: &str) -> Caller {
    Caller {
        tier: Tier::Admin,
        ..caller(name, session)
    }
}

#[tokio::test]
async fn qualified_remote_dm_is_explicitly_refused_on_local_daemon_mcp_path_without_local_ack() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let bus = Bus::new(
        store.clone(),
        Arc::new(MockRealtime),
        Arc::new(EmptyIdentity),
        Arc::new(NoopSink),
    );

    // Native daemon/MCP sends to `name@node` MUST be explicitly refused rather than returning a
    // local-only ACK that silently drops if the peer link is disconnected.
    let err = bus
        .send(
            &caller("claude", "s_claude"),
            SendRequest {
                to: SendTarget::dm_name("owner@desk-01.local"),
                summary: None,
                body: "hello remote human".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect_err("qualified cross-node DM must be refused on the local daemon/MCP route");
    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(
        err.message
            .contains("not supported on the local daemon/MCP route"),
        "expected explicit refusal message, got: {}",
        err.message
    );

    let mut msg_rows = store
        .conn
        .query("SELECT COUNT(*) FROM messages", ())
        .await
        .unwrap();
    let msg_count: i64 = msg_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        msg_count, 0,
        "refused cross-node DM must write zero local messages"
    );

    let mut inflight = store
        .conn
        .query("SELECT COUNT(*) FROM in_flight", ())
        .await
        .unwrap();
    let count: i64 = inflight.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(count, 0);

    for invalid in [
        "unknown",
        "@desk",
        "owner@",
        "owner@DESK",
        "owner@-desk",
        "a@b@desk",
        "owner @desk",
    ] {
        let err = bus
            .send(
                &caller("claude", "s_claude"),
                SendRequest {
                    to: SendTarget::dm_name(invalid),
                    summary: None,
                    body: "should fail".into(),
                    mention: vec![],
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.code,
            codes::NOT_FOUND,
            "expected NOT_FOUND for invalid remote address {invalid:?}, got {err:?}"
        );
    }
}

#[tokio::test]
async fn expected_thread_id_is_enforced_into_native_send_and_membership_writes() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let bus = Bus::new(
        store.clone(),
        Arc::new(MockRealtime),
        Arc::new(EmptyIdentity),
        Arc::new(NoopSink),
    );
    let admin = admin_caller("owner", "s_owner");

    bus.create_thread(
        &admin,
        CreateThreadRequest {
            name: "shared-alpha".into(),
            members: vec!["owner".into()],
        },
    )
    .await
    .unwrap();

    let original = Threads::new(&store)
        .find_active_any_by_name("shared-alpha")
        .await
        .unwrap()
        .expect("original thread exists");
    let original_id = original.thread_id.0.clone();

    // Matching immutable expected_thread_id succeeds for both send and membership writes.
    bus.add_thread_member_checked(
        &admin,
        ThreadMemberRequest {
            name: "shared-alpha".into(),
            member: "claude".into(),
        },
        Some(original_id.clone()),
    )
    .await
    .unwrap();

    bus.send_with_expected_thread_id(
        &admin,
        SendRequest {
            to: SendTarget::Post {
                thread: "shared-alpha".into(),
            },
            summary: None,
            body: "approved post".into(),
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        },
        Some(original_id.clone()),
    )
    .await
    .unwrap();

    // Delete and recreate under the same display name -> new immutable thread_id.
    bus.delete_thread(
        &admin,
        DeleteThreadRequest {
            name: "shared-alpha".into(),
            expected_thread_id: Some(original_id.clone()),
        },
    )
    .await
    .unwrap();
    bus.create_thread(
        &admin,
        CreateThreadRequest {
            name: "shared-alpha".into(),
            members: vec!["owner".into()],
        },
    )
    .await
    .unwrap();
    let replacement = Threads::new(&store)
        .find_active_any_by_name("shared-alpha")
        .await
        .unwrap()
        .expect("replacement thread exists");
    assert_ne!(replacement.thread_id.0, original_id);

    // Stale expected_thread_id MUST be rejected with CONFLICT on send, add_member, and remove_member.
    let send_err = bus
        .send_with_expected_thread_id(
            &admin,
            SendRequest {
                to: SendTarget::Post {
                    thread: "shared-alpha".into(),
                },
                summary: None,
                body: "must not land in replacement".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
            Some(original_id.clone()),
        )
        .await
        .expect_err("stale expectedThreadId send must fail with CONFLICT");
    assert_eq!(send_err.code, codes::CONFLICT);

    let add_err = bus
        .add_thread_member_checked(
            &admin,
            ThreadMemberRequest {
                name: "shared-alpha".into(),
                member: "intruder".into(),
            },
            Some(original_id.clone()),
        )
        .await
        .expect_err("stale expectedThreadId add_member must fail with CONFLICT");
    assert_eq!(add_err.code, codes::CONFLICT);

    let remove_err = bus
        .remove_thread_member_checked(
            &admin,
            ThreadMemberRequest {
                name: "shared-alpha".into(),
                member: "owner".into(),
            },
            Some(original_id),
        )
        .await
        .expect_err("stale expectedThreadId remove_member must fail with CONFLICT");
    assert_eq!(remove_err.code, codes::CONFLICT);

    // Replacement thread must have zero messages and retain its exact original membership.
    let mut rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM messages WHERE thread_id = ?1",
            [replacement.thread_id.0.as_str()],
        )
        .await
        .unwrap();
    let replacement_msgs: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(replacement_msgs, 0);
    let members = Threads::new(&store)
        .members(&replacement.thread_id)
        .await
        .unwrap();
    assert_eq!(members, vec!["owner".to_string()]);
}
