// The composed command worker future exceeds the default test crate layout depth.
#![recursion_limit = "256"]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::{now, Config};
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, HarnessId, Kind, Locality,
    RegisterRequest, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::repos::{CommandIntents, DaemonState, Threads};
use nexus_store::Store;
use serde_json::{json, Value};

async fn app_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

async fn spawn_daemon_ipc_with_boot_epoch(
    state: AppState,
    boot_epoch: &str,
    home: &Path,
) -> daemon_ipc::DaemonIpcHandle {
    DaemonState::new(&state.store)
        .set_boot_epoch(boot_epoch, now())
        .await
        .expect("seed daemon boot epoch");
    daemon_ipc::spawn_daemon_ipc(state, boot_epoch.to_string(), home).expect("spawn daemon ipc")
}

fn delegated_peer_caller(link_namespace: &str, link_label: &str, sender: &str) -> DaemonIpcCaller {
    let identity = format!("peer:{link_namespace}:{sender}");
    DaemonIpcCaller {
        name: Some(format!("{sender}@{link_label}")),
        project: "default".into(),
        session_id: Some(identity.clone()),
        runtime_id: Some(identity.clone()),
        principal_id: Some(identity),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Trusted,
        access: Some("peer".into()),
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn peer_dm_params(
    agent_id: &str,
    agent_name: &str,
    link_namespace: &str,
    link_label: &str,
    sender: &str,
    delivery_id: &str,
    body: &str,
    idempotency_key: &str,
) -> Value {
    json!({
        "to": { "verb": "dm", "agentId": agent_id, "name": agent_name },
        "body": body,
        "metadata": {
            "peer": {
                "originNode": link_label,
                "originLinkId": link_namespace,
                "via": [link_label],
                "deliveryId": delivery_id,
                "fromName": sender,
                "fromQualified": format!("{sender}@{link_label}"),
            }
        },
        "idempotencyKey": idempotency_key,
    })
}

fn peer_thread_params(
    thread_name: &str,
    expected_thread_id: &str,
    link_namespace: &str,
    link_label: &str,
    sender: &str,
    delivery_id: &str,
    body: &str,
    idempotency_key: &str,
) -> Value {
    json!({
        "to": { "verb": "post", "thread": thread_name },
        "expectedThreadId": expected_thread_id,
        "body": body,
        "metadata": {
            "peer": {
                "originNode": link_label,
                "originLinkId": link_namespace,
                "via": [link_label],
                "deliveryId": delivery_id,
                "fromName": sender,
                "fromQualified": format!("{sender}@{link_label}"),
            }
        },
        "idempotencyKey": idempotency_key,
    })
}

async fn count_messages_with_body(state: &AppState, body: &str) -> i64 {
    let mut rows = state
        .store
        .conn
        .query(
            "SELECT COUNT(*) FROM messages WHERE body = ?1",
            libsql::params![body],
        )
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
}

fn run_on_16mib_stack<F>(name: &str, make_future: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
{
    std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime")
                .block_on(Box::pin(make_future()));
        })
        .expect("spawn test thread")
        .join()
        .expect("test thread panicked");
}

#[cfg(unix)]
#[test]
fn spawn_daemon_ipc_admits_uuid_and_renamed_legacy_peer_deliveries_and_resumes_retries() {
    run_on_16mib_stack("peer_delegated_ingress_main", || async {
        let state = app_state().await;
        let sender_agent = state
            .identity
            .register(RegisterRequest {
                agent_id: None,
                name: Some("alpha".into()),
                harness: HarnessId::new("claude").unwrap(),
                harness_session_id: "h_alpha_peer_ingress".into(),
                project: "default".into(),
                client_key: "ck_alpha_registered".into(),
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
        let sender_agent_agent_id = sender_agent.agent_id.expect("registered agent_id").0;

        let worker = command_worker::spawn(state.clone());
        let home = tempfile::tempdir().unwrap();
        let handle = spawn_daemon_ipc_with_boot_epoch(
            state.clone(),
            "boot_peer_delegated_ingress",
            home.path(),
        )
        .await;

        let uuid_ns = "lnk_550e8400-e29b-41d4-a716-446655440000";
        let legacy_ns = "milan";

        // 1. Fresh `lnk_<uuid>` peer creates a mirrored thread, adds member, posts, and sends agent DM.
        let create_thread = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-thread-create".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_thread_create".into(),
                    kind: command_kinds::thread::CREATE.into(),
                    params: json!({ "name": "ops", "members": ["alpha"] }),
                    idempotency_key: None,
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(create_thread.error.is_none(), "{:?}", create_thread.error);

        let ops_thread = Threads::new(&state.store)
            .find_by_name("default", "ops")
            .await
            .unwrap()
            .expect("mirrored thread created");

        let dm_idem = format!("peer:dm:{uuid_ns}:agent:{}:d_dm_1", sender_agent_agent_id);
        let dm_first = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-dm-1".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_dm_1".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_dm_params(
                        &sender_agent_agent_id,
                        "alpha",
                        uuid_ns,
                        "milan",
                        "operator",
                        "d_dm_1",
                        "uuid-dm-before-rename",
                        &dm_idem,
                    ),
                    idempotency_key: Some(dm_idem.clone()),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(dm_first.error.is_none(), "{:?}", dm_first.error);
        let dm_message_id = dm_first.result.unwrap()["messageId"]
            .as_str()
            .unwrap()
            .to_string();

        let th_idem = format!("peer:thread:{uuid_ns}:{}:d_th_1", ops_thread.thread_id.0);
        let th_first = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-th-1".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_th_1".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_thread_params(
                        "ops",
                        &ops_thread.thread_id.0,
                        uuid_ns,
                        "milan",
                        "operator",
                        "d_th_1",
                        "uuid-thread-before-rename",
                        &th_idem,
                    ),
                    idempotency_key: Some(th_idem.clone()),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(th_first.error.is_none(), "{:?}", th_first.error);
        let th_message_id = th_first.result.unwrap()["messageId"]
            .as_str()
            .unwrap()
            .to_string();

        // 2. Post-rename pending-ingress retries (same command_id AND fresh command_id + idempotency_key)
        //    resume the original committed row and return the exact same messageId without replay.
        for (req_id, cmd_id) in [
            ("req-peer-dm-retry-same-cmd", "cmd_peer_dm_1"),
            ("req-peer-dm-retry-idem", "cmd_peer_dm_2"),
        ] {
            let retry = daemon_ipc::call_daemon_ipc(
                home.path(),
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: req_id.into(),
                    caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                    call: DaemonIpcCall::Command {
                        command_id: cmd_id.into(),
                        kind: command_kinds::message_post::SEND.into(),
                        params: peer_dm_params(
                            &sender_agent_agent_id,
                            "alpha",
                            uuid_ns,
                            "milan-laptop",
                            "operator",
                            "d_dm_1",
                            "uuid-dm-before-rename",
                            &dm_idem,
                        ),
                        idempotency_key: Some(dm_idem.clone()),
                    },
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert!(retry.error.is_none(), "{req_id}: {:?}", retry.error);
            assert_eq!(retry.result.unwrap()["messageId"], dm_message_id);
        }
        assert_eq!(
            count_messages_with_body(&state, "uuid-dm-before-rename").await,
            1
        );

        for (req_id, cmd_id) in [
            ("req-peer-th-retry-same-cmd", "cmd_peer_th_1"),
            ("req-peer-th-retry-idem", "cmd_peer_th_2"),
        ] {
            let retry = daemon_ipc::call_daemon_ipc(
                home.path(),
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: req_id.into(),
                    caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                    call: DaemonIpcCall::Command {
                        command_id: cmd_id.into(),
                        kind: command_kinds::message_post::SEND.into(),
                        params: peer_thread_params(
                            "ops",
                            &ops_thread.thread_id.0,
                            uuid_ns,
                            "milan-laptop",
                            "operator",
                            "d_th_1",
                            "uuid-thread-before-rename",
                            &th_idem,
                        ),
                        idempotency_key: Some(th_idem.clone()),
                    },
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert!(retry.error.is_none(), "{req_id}: {:?}", retry.error);
            assert_eq!(retry.result.unwrap()["messageId"], th_message_id);
        }
        assert_eq!(
            count_messages_with_body(&state, "uuid-thread-before-rename").await,
            1
        );

        // 3. Conflicting retry after rename (mutated body) MUST fail closed without replaying!
        let conflicting_retry = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-dm-conflict".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_dm_1".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_dm_params(
                        &sender_agent_agent_id,
                        "alpha",
                        uuid_ns,
                        "milan-laptop",
                        "operator",
                        "d_dm_1",
                        "mutated-body-spoof",
                        &dm_idem,
                    ),
                    idempotency_key: Some(dm_idem.clone()),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(
            conflicting_retry.error.as_ref().map(|e| e.code),
            Some(codes::INVALID_PARAMS),
            "{conflicting_retry:?}"
        );
        assert_eq!(
            count_messages_with_body(&state, "mutated-body-spoof").await,
            0
        );

        // 3b. Post-rename NEW inbound operations on `lnk_<uuid>` (`operator@milan-laptop`):
        //     fresh DM, fresh shared-thread post, thread member add/remove, and wrong-witness add_member negative.
        let agent_two = state
            .identity
            .register(RegisterRequest {
                agent_id: None,
                name: Some("bravo".into()),
                harness: HarnessId::new("claude").unwrap(),
                harness_session_id: "h_bravo_peer_ingress".into(),
                project: "default".into(),
                client_key: "ck_bravo_registered".into(),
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
        assert!(agent_two.agent_id.is_some());

        let post_rename_add_member = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-post-rename-add-member".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_post_rename_add_member".into(),
                    kind: command_kinds::thread::ADD_MEMBER.into(),
                    params: json!({
                        "name": "ops",
                        "member": "bravo",
                        "expectedThreadId": ops_thread.thread_id.0,
                    }),
                    idempotency_key: None,
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(
            post_rename_add_member.error.is_none(),
            "{:?}",
            post_rename_add_member.error
        );

        let post_rename_remove_member = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-post-rename-remove-member".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_post_rename_remove_member".into(),
                    kind: command_kinds::thread::REMOVE_MEMBER.into(),
                    params: json!({
                        "name": "ops",
                        "member": "bravo",
                        "expectedThreadId": ops_thread.thread_id.0,
                    }),
                    idempotency_key: None,
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(
            post_rename_remove_member.error.is_none(),
            "{:?}",
            post_rename_remove_member.error
        );

        let post_rename_dm_idem = format!(
            "peer:dm:{uuid_ns}:agent:{}:d_dm_post_1",
            sender_agent_agent_id
        );
        let post_rename_dm = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-post-rename-dm".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_post_rename_dm".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_dm_params(
                        &sender_agent_agent_id,
                        "alpha",
                        uuid_ns,
                        "milan-laptop",
                        "operator",
                        "d_dm_post_1",
                        "uuid-dm-after-rename",
                        &post_rename_dm_idem,
                    ),
                    idempotency_key: Some(post_rename_dm_idem),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(post_rename_dm.error.is_none(), "{:?}", post_rename_dm.error);

        let post_rename_th_idem = format!(
            "peer:thread:{uuid_ns}:{}:d_th_post_1",
            ops_thread.thread_id.0
        );
        let post_rename_th = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-post-rename-th".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_post_rename_th".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_thread_params(
                        "ops",
                        &ops_thread.thread_id.0,
                        uuid_ns,
                        "milan-laptop",
                        "operator",
                        "d_th_post_1",
                        "uuid-thread-after-rename",
                        &post_rename_th_idem,
                    ),
                    idempotency_key: Some(post_rename_th_idem),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(post_rename_th.error.is_none(), "{:?}", post_rename_th.error);

        // 4. Legacy backfilled link (`peer:milan:...`) after rename (`operator@milan-laptop`) also passes!
        let legacy_dm_idem = format!(
            "peer:dm:{legacy_ns}:agent:{}:d_legacy_1",
            sender_agent_agent_id
        );
        let legacy_dm = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-legacy-dm".into(),
                caller: Some(delegated_peer_caller(legacy_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_legacy_dm".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_dm_params(
                        &sender_agent_agent_id,
                        "alpha",
                        legacy_ns,
                        "milan-laptop",
                        "operator",
                        "d_legacy_1",
                        "legacy-renamed-dm",
                        &legacy_dm_idem,
                    ),
                    idempotency_key: Some(legacy_dm_idem),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(legacy_dm.error.is_none(), "{:?}", legacy_dm.error);

        let legacy_th_idem = format!(
            "peer:thread:{legacy_ns}:{}:d_legacy_th_1",
            ops_thread.thread_id.0
        );
        let legacy_th = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-legacy-th".into(),
                caller: Some(delegated_peer_caller(legacy_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_legacy_th".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_thread_params(
                        "ops",
                        &ops_thread.thread_id.0,
                        legacy_ns,
                        "milan-laptop",
                        "operator",
                        "d_legacy_th_1",
                        "legacy-renamed-thread",
                        &legacy_th_idem,
                    ),
                    idempotency_key: Some(legacy_th_idem),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(legacy_th.error.is_none(), "{:?}", legacy_th.error);

        // 5. Wrong thread witness (`expectedThreadId` mismatch) MUST fail closed!
        let wrong_witness_th = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-wrong-witness".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_wrong_witness".into(),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_thread_params(
                        "ops",
                        "t_wrong_witness",
                        uuid_ns,
                        "milan-laptop",
                        "operator",
                        "d_wrong_witness",
                        "wrong-witness-body",
                        "peer:thread:wrong-witness",
                    ),
                    idempotency_key: Some("peer:thread:wrong-witness".into()),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(wrong_witness_th.error.is_some());
        assert_eq!(
            count_messages_with_body(&state, "wrong-witness-body").await,
            0
        );

        let wrong_witness_member = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req-peer-wrong-witness-member".into(),
                caller: Some(delegated_peer_caller(uuid_ns, "milan-laptop", "operator")),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_peer_wrong_witness_member".into(),
                    kind: command_kinds::thread::ADD_MEMBER.into(),
                    params: json!({
                        "name": "ops",
                        "member": "bravo",
                        "expectedThreadId": "t_wrong_witness",
                    }),
                    idempotency_key: None,
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(wrong_witness_member.error.is_some());

        // 6. Spoof negatives over the real spawn_daemon_ipc socket MUST all fail closed!
        let base_caller = delegated_peer_caller(uuid_ns, "milan-laptop", "operator");
        let spoof_cases: Vec<(&str, &str, DaemonIpcCaller)> = vec![
            (
                "mismatched-principal-session-ns",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    principal_id: Some("peer:lnk_other:operator".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "missing-session-id",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    session_id: None,
                    runtime_id: None,
                    ..base_caller.clone()
                },
            ),
            (
                "non-peer-session-id",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    session_id: Some("local-session".into()),
                    runtime_id: Some("local-session".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "missing-principal-id",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    principal_id: None,
                    ..base_caller.clone()
                },
            ),
            (
                "non-peer-principal-id",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    principal_id: Some("x_ext".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "missing-namespace",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    session_id: Some("peer::operator".into()),
                    runtime_id: Some("peer::operator".into()),
                    principal_id: Some("peer::operator".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "leading-dot-namespace",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    session_id: Some("peer:.bad:operator".into()),
                    runtime_id: Some("peer:.bad:operator".into()),
                    principal_id: Some("peer:.bad:operator".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "invalid-namespace-whitespace",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    session_id: Some("peer:bad ns:operator".into()),
                    runtime_id: Some("peer:bad ns:operator".into()),
                    principal_id: Some("peer:bad ns:operator".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "invalid-name-no-at",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    name: Some("operator".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-runtime-id",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    runtime_id: Some("local-runtime".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "missing-runtime-id",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    runtime_id: None,
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-locality-local",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    locality: Locality::Local,
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-locality-external",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    locality: Locality::External,
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-tier-admin",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    tier: Tier::Admin,
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-kind-notification",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    kind: Kind::Notification,
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-access-none",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    access: None,
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-access-guest",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    access: Some("guest".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "wrong-project",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    project: "other".into(),
                    ..base_caller.clone()
                },
            ),
            (
                "non-empty-agent-id",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    agent_id: Some(sender_agent_agent_id.clone()),
                    ..base_caller.clone()
                },
            ),
            (
                "client-key-spoof",
                command_kinds::message_post::SEND,
                DaemonIpcCaller {
                    client_key: Some("ck_alpha_registered".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "owner-peer-wrong-kind-agent",
                command_kinds::harness::SWITCH_MODE,
                DaemonIpcCaller {
                    access: Some("peer:owner".into()),
                    kind: Kind::Agent,
                    ..base_caller.clone()
                },
            ),
            (
                "owner-peer-unknown-access-tier",
                command_kinds::harness::SWITCH_MODE,
                DaemonIpcCaller {
                    access: Some("peer:admin".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "owner-peer-mismatched-ns",
                command_kinds::harness::SWITCH_MODE,
                DaemonIpcCaller {
                    access: Some("peer:owner".into()),
                    principal_id: Some("peer:lnk_other:operator".into()),
                    ..base_caller.clone()
                },
            ),
            (
                "owner-peer-wrong-tier-admin",
                command_kinds::harness::SWITCH_MODE,
                DaemonIpcCaller {
                    access: Some("peer:owner".into()),
                    tier: Tier::Admin,
                    ..base_caller.clone()
                },
            ),
        ];

        for (label, kind, spoof_caller) in spoof_cases {
            let cmd_id = format!("cmd_spoof_{label}");
            let res = daemon_ipc::call_daemon_ipc(
                home.path(),
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: format!("req-spoof-{label}"),
                    caller: Some(spoof_caller),
                    call: DaemonIpcCall::Command {
                        command_id: cmd_id.clone(),
                        kind: kind.into(),
                        params: peer_dm_params(
                            &sender_agent_agent_id,
                            "alpha",
                            uuid_ns,
                            "milan-laptop",
                            "operator",
                            &format!("d_spoof_{label}"),
                            &format!("spoof-body-{label}"),
                            &format!("peer:spoof:{label}"),
                        ),
                        idempotency_key: Some(format!("peer:spoof:{label}")),
                    },
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert_eq!(
                res.error.as_ref().map(|e| e.code),
                Some(codes::UNAUTHORIZED),
                "spoof case {label} must fail unauthorized: {res:?}"
            );
            assert!(
                CommandIntents::new(&state.store)
                    .get(&cmd_id)
                    .await
                    .unwrap()
                    .is_none(),
                "spoof case {label} must not persist a command_intents row"
            );
        }

        // 7. Wrong/missing boot token on raw socket MUST fail closed!
        for (label, bad_token) in [("missing-token", ""), ("wrong-token", "stale-boot-token")] {
            let mut stream = tokio::net::UnixStream::connect(&handle.endpoint().path)
                .await
                .unwrap();
            let req = DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: bad_token.into(),
                request_id: format!("req-{label}"),
                caller: Some(base_caller.clone()),
                call: DaemonIpcCall::Command {
                    command_id: format!("cmd_{label}"),
                    kind: command_kinds::message_post::SEND.into(),
                    params: peer_dm_params(
                        &sender_agent_agent_id,
                        "alpha",
                        uuid_ns,
                        "milan-laptop",
                        "operator",
                        &format!("d_{label}"),
                        &format!("body-{label}"),
                        &format!("peer:tok:{label}"),
                    ),
                    idempotency_key: Some(format!("peer:tok:{label}")),
                },
            };
            daemon_ipc::write_request_frame(&mut stream, &req)
                .await
                .unwrap();
            let res = daemon_ipc::read_response_frame(&mut stream).await.unwrap();
            assert_eq!(
                res.error.as_ref().map(|e| e.code),
                Some(codes::UNAUTHORIZED),
                "{label}: {res:?}"
            );
        }

        command_worker::begin_shutdown(&state).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), worker).await;
        handle.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn spawn_daemon_ipc_preserves_prompt_uncertainty_and_receipt_recovery_across_rename() {
    run_on_16mib_stack("peer_delegated_ingress_prompt_recovery", || async {
        use nexus_store::repos::daemon_state::PendingPromptReceipt;
        use nexus_store::repos::NewCommandIntent;

        let state = app_state().await;
        let repo = CommandIntents::new(&state.store);
        let uuid_ns = "lnk_550e8400-e29b-41d4-a716-446655440000";
        let pre_caller = delegated_peer_caller(uuid_ns, "milan", "operator");

        let make_prompt_row = |cmd_id: &str, text: &str, client_msg_id: &str| NewCommandIntent {
            command_id: cmd_id.into(),
            kind: command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: pre_caller.name.clone().unwrap(),
            caller_session_id: pre_caller.session_id.clone(),
            caller_agent_id: None,
            caller_runtime_id: pre_caller.runtime_id.clone(),
            caller_client_key: None,
            caller_principal_id: pre_caller.principal_id.clone(),
            caller_kind: Some("trusted.human".into()),
            caller_tier: Some("agent".into()),
            idempotency_key: Some(client_msg_id.into()),
            request_json: json!({
                "name": "alpha",
                "agentId": "a_alpha_1",
                "expectedSessionId": "h_alpha_1",
                "expectedRuntimeId": "h_alpha_1",
                "text": text,
                "clientMessageId": client_msg_id,
            })
            .to_string(),
            created_at: now(),
        };

        // 1. Armed prompt without native receipt reaps to DELIVERY_UNCERTAIN (-32011) on shutdown.
        repo.insert_pending_or_resume_bounded_session_prompt(
            make_prompt_row("cmd_prompt_uncertain_ipc", "check status", "cm_ipc_unc_1"),
            8,
        )
        .await
        .unwrap();
        let c1 = repo.claim_next(100, 30).await.unwrap().unwrap();
        assert!(repo.mark_prompt_started_for_claim(&c1, 101).await.unwrap());

        // 2. Armed prompt with PendingPromptReceipt settles to `transport_written` receipt on shutdown.
        repo.insert_pending_or_resume_bounded_session_prompt(
            make_prompt_row("cmd_prompt_receipt_ipc", "deploy build", "cm_ipc_rec_1"),
            8,
        )
        .await
        .unwrap();
        let c2 = repo.claim_next(200, 30).await.unwrap().unwrap();
        assert!(repo.mark_prompt_started_for_claim(&c2, 201).await.unwrap());
        PendingPromptReceipt {
            command_id: c2.command_id.clone(),
            attempt: c2.attempts,
            message_id: "cm_ipc_rec_1".into(),
            session: "h_alpha_1".into(),
            harness: "claude".into(),
        }
        .arm(&state.store)
        .await
        .unwrap();

        repo.reap_claimed_for_shutdown(300).await.unwrap();

        // Restart daemon IPC on a new boot epoch after link rename ("milan" -> "milan-laptop").
        let worker = command_worker::spawn(state.clone());
        let home = tempfile::tempdir().unwrap();
        let handle = spawn_daemon_ipc_with_boot_epoch(
            state.clone(),
            "boot_peer_prompt_restart",
            home.path(),
        )
        .await;

        let post_caller = delegated_peer_caller(uuid_ns, "milan-laptop", "operator");

        // Retrying uncertain prompt over real socket (both same command_id and fresh command_id)
        // MUST return DELIVERY_UNCERTAIN (-32011) fail-closed without replaying!
        for (req_id, cmd_id) in [
            ("req-unc-same-cmd", "cmd_prompt_uncertain_ipc"),
            ("req-unc-idem", "cmd_prompt_uncertain_ipc_2"),
        ] {
            let res = daemon_ipc::call_daemon_ipc(
                home.path(),
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: req_id.into(),
                    caller: Some(post_caller.clone()),
                    call: DaemonIpcCall::Command {
                        command_id: cmd_id.into(),
                        kind: command_kinds::harness::PROMPT.into(),
                        params: json!({
                            "name": "alpha",
                            "agentId": "a_alpha_1",
                            "expectedSessionId": "h_alpha_1",
                            "expectedRuntimeId": "h_alpha_1",
                            "text": "check status",
                            "clientMessageId": "cm_ipc_unc_1",
                        }),
                        idempotency_key: Some("cm_ipc_unc_1".into()),
                    },
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert_eq!(
                res.error.as_ref().map(|e| e.code),
                Some(codes::DELIVERY_UNCERTAIN),
                "{req_id}: {res:?}"
            );
        }

        // Retrying receipt-recovered prompt over real socket resumes `transport_written` without replay.
        for (req_id, cmd_id) in [
            ("req-rec-same-cmd", "cmd_prompt_receipt_ipc"),
            ("req-rec-idem", "cmd_prompt_receipt_ipc_2"),
        ] {
            let res = daemon_ipc::call_daemon_ipc(
                home.path(),
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: req_id.into(),
                    caller: Some(post_caller.clone()),
                    call: DaemonIpcCall::Command {
                        command_id: cmd_id.into(),
                        kind: command_kinds::harness::PROMPT.into(),
                        params: json!({
                            "name": "alpha",
                            "agentId": "a_alpha_1",
                            "expectedSessionId": "h_alpha_1",
                            "expectedRuntimeId": "h_alpha_1",
                            "text": "deploy build",
                            "clientMessageId": "cm_ipc_rec_1",
                        }),
                        idempotency_key: Some("cm_ipc_rec_1".into()),
                    },
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert!(res.error.is_none(), "{req_id}: {:?}", res.error);
            assert_eq!(res.result.unwrap()["receipt"], "transport_written");
        }

        assert_eq!(
            repo.get("cmd_prompt_uncertain_ipc")
                .await
                .unwrap()
                .unwrap()
                .attempts,
            1
        );
        assert_eq!(
            repo.get("cmd_prompt_receipt_ipc")
                .await
                .unwrap()
                .unwrap()
                .attempts,
            1
        );

        command_worker::begin_shutdown(&state).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), worker).await;
        handle.shutdown().await;
    });
}
