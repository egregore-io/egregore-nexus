//! Integration tests for local daemon IPC gaps replacing Gateway-only endpoints:
//! - `permissions.autoApprove.get` / `permissions.autoApprove.set` (and agent refusal on `metadata.set`)
//! - `agent.activity` (5m / 1h / 4h buckets across thread and DM messages)
//! - `notification.feed` / `notification.mark_read`
//! - delegated `system:full_operator` authority on `owner.profile.get`/`update` and `mcp_hub.*`

#![cfg(unix)]

use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as B64_STD;
use base64::Engine;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::daemon_ipc;
use nexus::daemon::operator_proof::{
    canonical_target_digest, OperatorKeyAttestation, SignedOperatorProof,
};
use nexus::daemon::session_mint::{MintSessionInput, SessionMintService};
use nexus::daemon::AppState;
use nexus::operator_provenance::{
    compute_file_sha256, OsProcessProvenanceProbe, PeerProvenance, ProcessProvenanceProbe,
    ProcessSnapshot,
};
use nexus_common::{now, Config};
use nexus_contracts::enums::Scope;
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::{
    AgentId, Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, MessageId,
    ProjectId, SessionId, ThreadId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    Agents, Messages, MintContinuityKind, MintReason, NewAgent, NewSession, Sessions, Threads,
};
use nexus_store::Store;
use serde_json::{json, Value};

const TEST_TOKEN: &str = "tok-local-gaps";
const TEST_BOOT_ID: &str = "boot-local-gaps";

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

async fn mint_registration(
    state: &AppState,
    registered: &nexus_contracts::RegisterResponse,
    harness: &str,
    name: &str,
) {
    state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: registered.session_id.0.clone(),
                agent_id: registered.agent_id.as_ref().unwrap().0.clone(),
                harness: harness.into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some(format!("client-{name}")),
                minted_at_ms: None,
            },
            true,
        )
        .await
        .expect("mint registered session");
}

async fn register_manual_program(
    state: &AppState,
    name: &str,
    path: &str,
    sha: &str,
    clear_delegation: bool,
) -> DaemonIpcCaller {
    let ensured = call_query(
        state,
        Some(local_operator_caller()),
        "local.system.ensure",
        json!({
            "name": name,
            "fingerprint": { "path": path, "sha256": sha },
        }),
    )
    .await;
    assert!(
        ensured.error.is_none(),
        "ensure {name}: {:?}",
        ensured.error
    );
    let val = ensured.result.expect("ensure result");
    let agent_id = val["agentId"].as_str().expect("agentId").to_string();
    let credential = val
        .get("credential")
        .and_then(Value::as_str)
        .map(str::to_string);
    if clear_delegation {
        let refreshed = call_query(
            state,
            Some(local_operator_caller()),
            "local.system.refresh",
            json!({
                "name": name,
                "fingerprint": { "path": path, "sha256": sha },
                "clearDelegation": true,
            }),
        )
        .await;
        assert!(
            refreshed.error.is_none(),
            "refresh {name}: {:?}",
            refreshed.error
        );
    }
    let registered = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: Some(AgentId(agent_id.clone())),
            name: Some(name.into()),
            harness: nexus_contracts::HarnessId::new("other").expect("valid harness id"),
            harness_session_id: format!("harness-{name}"),
            project: "default".into(),
            client_key: format!("client-{name}"),
            runtime_credential: credential,
            tier: Tier::Agent,
            kind: Some(Kind::App),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .expect("register system program session");
    mint_registration(state, &registered, "other", name).await;
    DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some(registered.session_id.0.clone()),
        agent_id: Some(agent_id),
        runtime_id: Some(registered.session_id.0),
        client_key: Some(format!("client-{name}")),
        kind: Kind::App,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn agent_ipc_caller(agent_id: &str, name: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some(format!("s_{agent_id}")),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(format!("s_{agent_id}")),
        client_key: None,
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

struct ProgramProbe {
    euid: u32,
    pid: u32,
    exe: std::path::PathBuf,
}

impl ProcessProvenanceProbe for ProgramProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(self.euid)
    }

    fn process_start_ticks(&self, pid: u32) -> Option<u64> {
        (pid == self.pid).then_some(u64::from(pid))
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        if pid == self.pid {
            let mut cmdline = vec![self.exe.to_string_lossy().into_owned()];
            if self.exe.ends_with("electron") {
                cmdline.push(self.exe.with_file_name("main.cjs").to_string_lossy().into_owned());
            }
            Ok(ProcessSnapshot {
                pid,
                ppid: Some(1),
                comm: Some("program".into()),
                cmdline,
                cgroup_text: Some("0::/".into()),
            })
        } else {
            Err(format!("unknown pid {pid}"))
        }
    }

    fn process_exe(&self, pid: u32) -> Option<std::path::PathBuf> {
        (pid == self.pid).then(|| self.exe.clone())
    }
}

fn write_program_file(
    dir: &std::path::Path,
    file_name: &str,
    body: &[u8],
) -> (std::path::PathBuf, String) {
    use std::os::unix::fs::PermissionsExt as _;
    let path = dir.join(file_name);
    std::fs::write(&path, body).expect("write program file");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
        .expect("chmod program file");
    let canonical = std::fs::canonicalize(&path).expect("canonicalize program file");
    let sha = compute_file_sha256(&canonical).expect("sha256 program file");
    (canonical, sha)
}

async fn call_query_as_verified_program(
    state: &AppState,
    caller: DaemonIpcCaller,
    exe: &std::path::Path,
    pid: u32,
    method: &str,
    params: Value,
) -> nexus_contracts::DaemonIpcResponse {
    let euid = unsafe { libc::geteuid() };
    let probe = ProgramProbe {
        euid,
        pid,
        exe: exe.to_path_buf(),
    };
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_TOKEN.into(),
        request_id: format!("req-{method}"),
        caller: Some(caller),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };
    daemon_ipc::handle_request_with_key_proof(
        state,
        TEST_TOKEN,
        req,
        &PeerProvenance::UnixSocket {
            pid: Some(pid),
            uid: Some(euid),
        },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await
}

async fn call_query(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> nexus_contracts::DaemonIpcResponse {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_TOKEN.into(),
        request_id: format!("req-{method}"),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };
    daemon_ipc::handle_request_with_key_proof(
        state,
        TEST_TOKEN,
        req,
        &PeerProvenance::InProcessTest,
        &OsProcessProvenanceProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
}

struct Desktop {
    key: SigningKey,
    attestation: OperatorKeyAttestation,
    probe: Arc<ProgramProbe>,
}

async fn register_operator_proof_key(state: &AppState, root: &std::path::Path) -> Desktop {
    let mut seed = [0_u8; 32];
    seed[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let key = SigningKey::from_bytes(&seed);
    let pub_b64 = B64_STD.encode(key.verifying_key().to_bytes());
    let electron = root.join("electron");
    std::fs::create_dir(&electron).unwrap();
    std::fs::write(electron.join("main.cjs"), b"").unwrap();
    let desktop = ProgramProbe {
        euid: unsafe { libc::geteuid() },
        pid: std::process::id(),
        exe: electron.join("electron"),
    };
    let reg = daemon_ipc::handle_request_with_key_proof(
        state,
        TEST_TOKEN,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: TEST_TOKEN.into(),
            request_id: "req-proof-register".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.operator.proof.register".into(),
                params: json!({ "pubkey": pub_b64 }),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(std::process::id()),
            uid: Some(unsafe { libc::geteuid() }),
        },
        &desktop,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(reg.error.is_none(), "proof register: {:?}", reg.error);
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.result.expect("proof result")["attestation"].clone())
            .expect("attestation");
    Desktop { key, attestation: att, probe: Arc::new(desktop) }
}

async fn call_signed_live_command(
    state: &AppState,
    desktop: &Desktop,
    method: &str,
    params: Value,
) -> Value {
    let call_id = format!("call-{}", uuid::Uuid::new_v4().simple());
    let target = json!({
        "callId": call_id,
        "method": method,
        "params": params,
    });
    use tokio::io::AsyncWriteExt;
    let sign = |action: &str, value: &Value| {
        let mut proof = SignedOperatorProof {
            daemon_boot_id: desktop.attestation.daemon_boot_id.clone(),
            action: action.into(),
            target_digest: canonical_target_digest(value),
            nonce: uuid::Uuid::new_v4().to_string(),
            issued_at_ms: now(),
            attestation: desktop.attestation.clone(),
            sig: String::new(),
        };
        proof.sig = B64_STD.encode(desktop.key.sign(&proof.signing_bytes()).to_bytes());
        json!(proof)
    };
    let mut params = target;
    params["operatorProof"] = sign("live.command", &params);
    let call = json!({"mode": "query", "method": "live.command", "params": params});
    let mut wire = json!({
        "version": DAEMON_IPC_PROTOCOL_VERSION, "token": TEST_TOKEN,
        "requestId": call_id, "call": call,
    });
    #[cfg(target_os = "linux")]
    {
        wire["operatorProof"] = sign("daemon.ipc", &call);
    }
    let bytes = serde_json::to_vec(&wire).unwrap();
    let (mut client, server) = tokio::io::duplex(65536);
    let task = tokio::spawn(daemon_ipc::serve_connection_with_provenance(
        server,
        state.clone(),
        TEST_TOKEN.into(),
        PeerProvenance::UnixSocket {
            pid: Some(desktop.probe.pid),
            uid: Some(desktop.probe.euid),
        },
        desktop.probe.clone(),
    ));
    client.write_u32(bytes.len() as u32).await.unwrap();
    client.write_all(&bytes).await.unwrap();
    let resp = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    task.await.unwrap().unwrap();
    assert!(
        resp.error.is_none(),
        "live.command {method} failed: {:?}",
        resp.error
    );
    let outer = resp.result.expect("live.command result");
    assert_eq!(outer["ok"], true, "live.command {method}: {outer}");
    outer["result"].clone()
}

async fn setup_state() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let mut state = AppState::wire(store, &cfg).with_nexus_home(dir.path().to_string_lossy());
    // A temporary database has no login keyring or daemon startup to unlock it.
    state.session_mints = Arc::new(SessionMintService::in_memory());
    (dir, state)
}

async fn seed_agent(store: &Store, agent_id: &str, name: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(format!("s_{agent_id}")),
            name: Some(name.into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn auto_approve_get_and_set_enforce_operator_authority() {
    let (dir, state) = setup_state().await;
    seed_agent(&state.store, "a_worker", "worker").await;

    // Default is true with explicit=null.
    let get_default = call_query(
        &state,
        Some(local_operator_caller()),
        "permissions.autoApprove.get",
        json!({ "agentId": "a_worker" }),
    )
    .await;
    assert!(get_default.error.is_none(), "{:?}", get_default.error);
    let val = get_default.result.unwrap();
    assert_eq!(val["autoApprove"], true);
    assert_eq!(val["enabled"], true);
    assert!(val["explicit"].is_null());
    assert_eq!(val["defaultValue"], true);

    // Agent caller is refused on permissions.autoApprove.get.
    let denied_get = call_query(
        &state,
        Some(agent_ipc_caller("a_worker", "worker")),
        "permissions.autoApprove.get",
        json!({ "agentId": "a_worker" }),
    )
    .await;
    assert!(denied_get.error.is_some());

    // Agent caller cannot self-toggle autoApprovePermissions via metadata.set.
    let agent_core = Caller {
        agent_id: Some(AgentId("a_worker".into())),
        session: SessionId("s_a_worker".into()),
        name: "worker".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let denied_meta = nexus::daemon::routing::route_request(
        &state,
        Some(agent_core),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "metadata.set".into(),
            params: Some(json!({
                "entity": "agent",
                "id": "a_worker",
                "metadata": { "autoApprovePermissions": false },
                "replace": false,
            })),
        },
    )
    .await;
    assert!(
        denied_meta.error.is_some(),
        "agent must not modify autoApprovePermissions via metadata.set: {denied_meta:?}"
    );

    // Operator can toggle it via signed live.command.
    let desktop = register_operator_proof_key(&state, dir.path()).await;
    let updated = call_signed_live_command(
        &state,
        &desktop,
        "permissions.autoApprove.set",
        json!({ "agentId": "a_worker", "autoApprove": false }),
    )
    .await;
    assert_eq!(updated["ok"], true);
    assert_eq!(updated["autoApprove"], false);

    // Subsequent read reflects false with explicit=false via real OS-verified delegated program.
    let (lens_full_path, lens_full_sha) =
        write_program_file(dir.path(), "lens-full-bin", b"#!/bin/sh\necho full\n");
    let lens_full = register_manual_program(
        &state,
        "lens-full",
        &lens_full_path.to_string_lossy(),
        &lens_full_sha,
        false,
    )
    .await;
    let get_after = call_query_as_verified_program(
        &state,
        lens_full,
        &lens_full_path,
        4201,
        "permissions.autoApprove.get",
        json!({ "agentId": "worker" }),
    )
    .await;
    assert!(get_after.error.is_none(), "{:?}", get_after.error);
    let val_after = get_after.result.unwrap();
    assert_eq!(val_after["agentId"], "a_worker");
    assert_eq!(val_after["autoApprove"], false);
    assert_eq!(val_after["explicit"], false);

    // Unknown agent returns NOT_FOUND.
    let missing = call_query(
        &state,
        Some(local_operator_caller()),
        "permissions.autoApprove.get",
        json!({ "agentId": "a_missing" }),
    )
    .await;
    assert_eq!(
        missing.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::NOT_FOUND)
    );
}

#[tokio::test]
async fn agent_activity_buckets_sent_thread_and_dm_messages_only() {
    let (_dir, state) = setup_state().await;
    seed_agent(&state.store, "a_alpha", "alpha").await;
    seed_agent(&state.store, "a_beta", "beta").await;
    let thread_id = ThreadId("t_work".into());
    Threads::new(&state.store)
        .create(&thread_id, "work", "default", "alpha")
        .await
        .unwrap();

    let end_ms = 1_700_000_000_000i64;
    let hour = 3_600_000i64;
    let msgs = Messages::new(&state.store);
    // 1 thread message from alpha in the latest bucket
    msgs.insert_with_agents(
        &Message {
            id: MessageId("m_act_thread".into()),
            from: "alpha".into(),
            scope: Scope::Thread,
            thread: Some(thread_id),
            topic: None,
            summary: None,
            body: "thread update".into(),
            provenance: Provenance {
                from: "alpha".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: Some("work".into()),
                topic: None,
                stamp: None,
            },
            project: ProjectId("default".into()),
            created_at: end_ms - 1_000,
            auto_reply: false,
            relay: None,
        },
        Some("a_alpha"),
        None,
    )
    .await
    .unwrap();
    // 1 DM from alpha in an earlier bucket
    msgs.insert_with_agents(
        &Message {
            id: MessageId("m_act_dm".into()),
            from: "alpha".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            summary: None,
            body: "dm hello".into(),
            provenance: Provenance {
                from: "alpha".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            project: ProjectId("default".into()),
            created_at: end_ms - hour - 1_000,
            auto_reply: false,
            relay: None,
        },
        Some("a_alpha"),
        Some("a_beta"),
    )
    .await
    .unwrap();
    // 1 DM RECEIVED by alpha (from beta) — must NOT count for alpha.
    msgs.insert_with_agents(
        &Message {
            id: MessageId("m_act_recv".into()),
            from: "beta".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            summary: None,
            body: "incoming".into(),
            provenance: Provenance {
                from: "beta".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            project: ProjectId("default".into()),
            created_at: end_ms - 2_000,
            auto_reply: false,
            relay: None,
        },
        Some("a_beta"),
        Some("a_alpha"),
    )
    .await
    .unwrap();

    // Unauthenticated call is rejected.
    let unauth = call_query(
        &state,
        None,
        "agent.activity",
        json!({ "agentId": "a_alpha" }),
    )
    .await;
    assert!(unauth.error.is_some());

    // Ordinary agent caller is refused on agent.activity (counts cross-agent DMs).
    let denied_agent = call_query(
        &state,
        Some(agent_ipc_caller("a_alpha", "alpha")),
        "agent.activity",
        json!({ "agentId": "a_beta" }),
    )
    .await;
    assert_eq!(
        denied_agent.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::FORBIDDEN),
        "ordinary agent must be refused on agent.activity: {:?}",
        denied_agent.error
    );

    // Invalid bucket rejected.
    let bad = call_query(
        &state,
        Some(local_operator_caller()),
        "agent.activity",
        json!({ "agentId": "a_alpha", "bucket": "7m" }),
    )
    .await;
    assert_eq!(
        bad.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::INVALID_PARAMS)
    );

    let ok = call_query(
        &state,
        Some(local_operator_caller()),
        "agent.activity",
        json!({ "agentId": "alpha", "bucket": "1h", "buckets": 4, "nowMs": end_ms }),
    )
    .await;
    assert!(ok.error.is_none(), "{:?}", ok.error);
    let body = ok.result.unwrap();
    assert_eq!(body["agentId"], "a_alpha");
    assert_eq!(body["bucket"], "1h");
    let points = body["points"].as_array().unwrap();
    assert_eq!(points.len(), 4);
    assert_eq!(points[0]["count"], 0);
    assert_eq!(points[1]["count"], 0);
    assert_eq!(points[2]["count"], 1);
    assert_eq!(points[3]["count"], 1);
}

#[tokio::test]
async fn notification_feed_and_mark_read_match_shape_and_preserve_earliest_read_at() {
    let (dir, state) = setup_state().await;
    seed_agent(&state.store, "a_target", "target").await;

    // Missing gateway_notifications table returns empty feed cleanly.
    let empty = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({}),
    )
    .await;
    assert!(empty.error.is_none(), "{:?}", empty.error);
    let empty_val = empty.result.unwrap();
    assert_eq!(empty_val["items"], json!([]));
    assert_eq!(empty_val["counts"]["unread"], 0);

    // Seed gateway_notifications and one failed delivery obligation on nexus.db (identity_conn).
    state
        .store
        .identity_conn()
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS gateway_notifications (
                notification_id TEXT PRIMARY KEY,
                message_id TEXT,
                source TEXT,
                target_json TEXT,
                summary TEXT,
                body TEXT,
                created_at INTEGER
            );",
        )
        .await
        .unwrap();
    let t0 = now();
    state
        .store
        .identity_conn()
        .execute(
            "INSERT INTO gateway_notifications \
             (notification_id, message_id, source, target_json, summary, body, created_at) \
             VALUES ('n_1', 'm_n1', 'build', '{\"agentId\":\"a_target\"}', 'Build done', 'ok', ?1)",
            libsql::params![t0],
        )
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute(
            "INSERT INTO delivery_obligations \
             (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at) \
             VALUES ('m_fail_1', 'a_target', 's_a_target', '{}', 'dk_1', 'error', 1, ?1, ?2)",
            libsql::params![t0 - 500, t0 + 500],
        )
        .await
        .unwrap();

    // Agent caller is refused.
    let denied = call_query(
        &state,
        Some(agent_ipc_caller("a_target", "target")),
        "notification.feed",
        json!({}),
    )
    .await;
    assert!(denied.error.is_some());

    // Unfiltered feed has both items, counts unread=2, needsAttention=2 via real OS-verified program.
    let (lens_notif_path, lens_notif_sha) =
        write_program_file(dir.path(), "lens-notif-bin", b"#!/bin/sh\necho notif\n");
    let lens_notif = register_manual_program(
        &state,
        "lens-notif",
        &lens_notif_path.to_string_lossy(),
        &lens_notif_sha,
        false,
    )
    .await;
    let feed = call_query_as_verified_program(
        &state,
        lens_notif,
        &lens_notif_path,
        4401,
        "notification.feed",
        json!({ "kind": "notification" }),
    )
    .await;
    assert!(feed.error.is_none(), "{:?}", feed.error);
    let feed_val = feed.result.unwrap();
    assert_eq!(feed_val["items"].as_array().unwrap().len(), 1);
    assert_eq!(feed_val["items"][0]["id"], "n_1");
    assert_eq!(feed_val["items"][0]["agentName"], "target");
    assert_eq!(feed_val["counts"]["unread"], 2);
    assert_eq!(feed_val["counts"]["needsAttention"], 2);
    assert_eq!(feed_val["counts"]["byKind"]["notification"], 1);
    assert_eq!(feed_val["counts"]["byKind"]["delivery_failure"], 1);

    // Mark n_1 read twice via signed live.command; earliest read_at must stay stable.
    let desktop = register_operator_proof_key(&state, dir.path()).await;
    let m1 = call_signed_live_command(
        &state,
        &desktop,
        "notification.mark_read",
        json!({ "ids": ["n_1", "n_1", "  "] }),
    )
    .await;
    assert_eq!(m1["ok"], true);
    assert_eq!(m1["markedIds"], json!(["n_1"]));
    let first_read_at = m1["readAt"].as_i64().unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let _m2 = call_signed_live_command(
        &state,
        &desktop,
        "notification.mark_read",
        json!({ "ids": ["n_1"] }),
    )
    .await;

    let after = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "kind": "notification" }),
    )
    .await;
    assert!(after.error.is_none(), "{:?}", after.error);
    let after_val = after.result.unwrap();
    assert_eq!(after_val["items"][0]["seen"], true);
    assert_eq!(after_val["items"][0]["readAt"], first_read_at);
    // Remaining delivery failure stays unread & needsAttention.
    assert_eq!(after_val["counts"]["unread"], 1);
    assert_eq!(after_val["counts"]["needsAttention"], 1);
}

#[tokio::test]
async fn notification_feed_pages_past_scan_cap_with_before() {
    let (_dir, state) = setup_state().await;
    state
        .store
        .identity_conn()
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS gateway_notifications (
                notification_id TEXT PRIMARY KEY,
                message_id TEXT,
                source TEXT,
                target_json TEXT,
                summary TEXT,
                body TEXT,
                created_at INTEGER
            );",
        )
        .await
        .unwrap();

    // Seed 1,005 notifications so the oldest 5 lie beyond MAX_SOURCE_SCAN_ROWS (1,000).
    let base_ts = 1_700_000_000_000i64;
    let mut sql = String::from("BEGIN;");
    for i in 0..1_005i64 {
        let ts = base_ts + i;
        sql.push_str(&format!(
            "INSERT INTO gateway_notifications \
             (notification_id, message_id, source, target_json, summary, body, created_at) \
             VALUES ('n_{i}', NULL, 'cron', '{{}}', 'job {i}', 'ok', {ts});"
        ));
    }
    sql.push_str("COMMIT;");
    state
        .store
        .identity_conn()
        .execute_batch(&sql)
        .await
        .unwrap();

    let oldest = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "kind": "notification", "limit": 200, "before": base_ts + 5 }),
    )
    .await;
    assert!(oldest.error.is_none(), "{:?}", oldest.error);
    let items = oldest.result.unwrap()["items"].as_array().cloned().unwrap();
    assert_eq!(
        items.len(),
        5,
        "before cursor must reach rows past scan cap"
    );
    assert_eq!(items[0]["id"], "n_4");
    assert_eq!(items[4]["id"], "n_0");
}

#[tokio::test]
async fn notification_feed_tie_safe_cursor_and_filtered_older_match() {
    let (_dir, state) = setup_state().await;
    state
        .store
        .identity_conn()
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS gateway_notifications (
                notification_id TEXT PRIMARY KEY,
                message_id TEXT,
                source TEXT,
                target_json TEXT,
                summary TEXT,
                body TEXT,
                created_at INTEGER
            );",
        )
        .await
        .unwrap();

    // 1. Two rows with the exact same timestamp + one older row matching a filter behind 1,005 noise rows.
    let tie_ts = 1_700_000_500_000i64;
    let mut sql = String::from("BEGIN;");
    sql.push_str(&format!(
        "INSERT INTO gateway_notifications \
         (notification_id, message_id, source, target_json, summary, body, created_at) \
         VALUES ('n_old_match', NULL, 'target-job', '{{}}', 'found', 'ok', {});",
        tie_ts - 5_000
    ));
    for i in 0..1_005i64 {
        sql.push_str(&format!(
            "INSERT INTO gateway_notifications \
             (notification_id, message_id, source, target_json, summary, body, created_at) \
             VALUES ('n_noise_{i}', NULL, 'noise', '{{}}', 'skip', 'ok', {});",
            tie_ts - 1_000 + i
        ));
    }
    sql.push_str(&format!(
        "INSERT INTO gateway_notifications \
         (notification_id, message_id, source, target_json, summary, body, created_at) \
         VALUES ('n_tie_a', NULL, 'tie', '{{}}', 'a', 'ok', {tie_ts});\
         INSERT INTO gateway_notifications \
         (notification_id, message_id, source, target_json, summary, body, created_at) \
         VALUES ('n_tie_b', NULL, 'tie', '{{}}', 'b', 'ok', {tie_ts});\
         COMMIT;"
    ));
    state
        .store
        .identity_conn()
        .execute_batch(&sql)
        .await
        .unwrap();

    // limit=1 timestamp tie: page 1 returns n_tie_b, page 2 with (nextBefore, nextBeforeId) returns n_tie_a.
    let p1 = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "kind": "notification", "source": "tie", "limit": 1 }),
    )
    .await;
    assert!(p1.error.is_none(), "{:?}", p1.error);
    let p1v = p1.result.unwrap();
    assert_eq!(p1v["items"][0]["id"], "n_tie_b");
    assert_eq!(p1v["hasMore"], true);
    assert_eq!(p1v["nextBefore"], tie_ts);
    assert_eq!(p1v["nextBeforeId"], "n_tie_b");

    let p2 = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({
            "kind": "notification",
            "source": "tie",
            "limit": 1,
            "before": p1v["nextBefore"],
            "beforeId": p1v["nextBeforeId"],
        }),
    )
    .await;
    assert!(p2.error.is_none(), "{:?}", p2.error);
    let p2v = p2.result.unwrap();
    assert_eq!(p2v["items"][0]["id"], "n_tie_a");

    // Older filtered match hidden behind 1,005 newer noise rows is still found.
    let older = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "kind": "notification", "source": "target-job", "limit": 1 }),
    )
    .await;
    assert!(older.error.is_none(), "{:?}", older.error);
    let older_items = older.result.unwrap()["items"].as_array().cloned().unwrap();
    assert_eq!(older_items.len(), 1);
    assert_eq!(older_items[0]["id"], "n_old_match");
}

#[tokio::test]
async fn delegated_system_caller_allowed_on_owner_profile_and_agents_refused() {
    let (_dir, state) = setup_state().await;
    let owner_id = state
        .ensure_owner_identity()
        .await
        .expect("ensure owner identity")
        .expect("owner id");

    let delegated_core = Caller {
        agent_id: Some(AgentId("a_lens_sys".into())),
        session: SessionId("s_lens_sys".into()),
        name: "lens-system".into(),
        project: "default".into(),
        tier: Tier::System,
        locality: Locality::Local,
        access: Some("system:full_operator".into()),
        principal_id: None,
    };
    let agent_core = Caller {
        agent_id: Some(AgentId("a_worker".into())),
        session: SessionId("s_a_worker".into()),
        name: "worker".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    let ok_get = nexus::daemon::routing::route_request(
        &state,
        Some(delegated_core.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "owner.profile.get".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert!(
        ok_get.error.is_none(),
        "delegated system caller must read owner profile: {:?}",
        ok_get.error
    );
    assert_eq!(ok_get.result.unwrap()["ownerId"], owner_id.0);

    let denied_get = nexus::daemon::routing::route_request(
        &state,
        Some(agent_core),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "owner.profile.get".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert!(
        denied_get.error.is_some(),
        "agent must not read owner profile"
    );

    let ok_upd = nexus::daemon::routing::route_request(
        &state,
        Some(delegated_core.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "owner.profile.update".into(),
            params: Some(json!({ "email": "owner@example.test", "shareEmailWithPeers": false })),
        },
    )
    .await;
    assert!(
        ok_upd.error.is_none(),
        "delegated system caller must update owner profile: {:?}",
        ok_upd.error
    );

    // Delegated system caller passes mcp_hub.list operator check (reaches plugin dispatch rather than FORBIDDEN);
    // regular agents are rejected with FORBIDDEN.
    let del_mcp = nexus::daemon::routing::route_request(
        &state,
        Some(delegated_core),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "mcp_hub.list".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert_ne!(
        del_mcp.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::FORBIDDEN),
        "delegated system caller must pass mcp_hub.list operator check: {:?}",
        del_mcp.error
    );
    let regular_agent = Caller {
        agent_id: Some(AgentId("a_worker".into())),
        session: SessionId("s_a_worker".into()),
        name: "worker".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let denied_mcp = nexus::daemon::routing::route_request(
        &state,
        Some(regular_agent),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "mcp_hub.list".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert_eq!(
        denied_mcp.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::FORBIDDEN),
        "regular agent must be refused on mcp_hub.list: {:?}",
        denied_mcp.error
    );
    let _ = TEST_BOOT_ID;
}

#[tokio::test]
async fn registered_local_program_reads_roster_and_system_list_only() {
    let (dir, state) = setup_state().await;
    seed_agent(&state.store, "a_worker", "worker").await;

    let (lens_read_path, lens_read_sha) =
        write_program_file(dir.path(), "lens-read-bin", b"#!/bin/sh\necho read\n");
    let (lens_full_path, lens_full_sha) = write_program_file(
        dir.path(),
        "lens-full-roster-bin",
        b"#!/bin/sh\necho full\n",
    );

    let lens_read = register_manual_program(
        &state,
        "lens-read",
        &lens_read_path.to_string_lossy(),
        &lens_read_sha,
        true,
    )
    .await;
    let lens_full = register_manual_program(
        &state,
        "lens-full-roster",
        &lens_full_path.to_string_lossy(),
        &lens_full_sha,
        false,
    )
    .await;

    // Confirm refresh(clearDelegation: true) actually cleared delegationScope in persistent metadata.
    let show_read = call_query(
        &state,
        Some(local_operator_caller()),
        "local.system.show",
        json!({ "name": "lens-read" }),
    )
    .await;
    assert!(show_read.error.is_none(), "{:?}", show_read.error);
    assert!(
        show_read.result.unwrap()["delegationScope"].is_null(),
        "clearDelegation must delete delegation_scope from merge-patched metadata"
    );

    // Both delegated and non-delegated manually registered local programs can read agents.roster
    // and local.system.list when verified by OS peer fingerprint.
    for (label, caller, exe, pid) in [
        ("read-only", lens_read.clone(), &lens_read_path, 4301),
        ("full", lens_full, &lens_full_path, 4302),
    ] {
        let roster = call_query_as_verified_program(
            &state,
            caller.clone(),
            exe,
            pid,
            "agents.roster",
            json!({}),
        )
        .await;
        assert!(
            roster.error.is_none(),
            "{label} registered program must read agents.roster: {:?}",
            roster.error
        );
        let list = call_query_as_verified_program(
            &state,
            caller,
            exe,
            pid,
            "local.system.list",
            Value::Null,
        )
        .await;
        assert!(
            list.error.is_none(),
            "{label} registered program must read local.system.list: {:?}",
            list.error
        );
    }

    // Without OS peer verification (InProcessTest), read-only local program marker is NOT stamped.
    let unverified = call_query(&state, Some(lens_read.clone()), "agents.roster", json!({})).await;
    assert_eq!(
        unverified.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::FORBIDDEN),
        "unverified InProcessTest caller must not receive system:local_program_read: {:?}",
        unverified.error
    );

    // Non-delegated registered program MUST remain refused on everything else.
    for (method, params) in [
        ("local.system.show", json!({ "name": "lens-read" })),
        ("local.system.revoke", json!({ "name": "lens-full-roster" })),
        (
            "permissions.autoApprove.get",
            json!({ "agentId": "a_worker" }),
        ),
        ("local.daemon.shutdown", Value::Null),
    ] {
        let refused = call_query_as_verified_program(
            &state,
            lens_read.clone(),
            &lens_read_path,
            4301,
            method,
            params,
        )
        .await;
        assert!(
            matches!(
                refused.error.as_ref().map(|e| e.code),
                Some(nexus_contracts::codes::FORBIDDEN | nexus_contracts::codes::UNAUTHORIZED)
            ),
            "read-only registered program must remain refused on {method}: {:?}",
            refused.error
        );
    }

    // A real authenticated agent spoofing system:local_program_read on the wire is stripped and refused.
    let worker_reg = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: None,
            name: Some("worker-spoof".into()),
            harness: nexus_contracts::HarnessId::new("claude").expect("valid harness id"),
            harness_session_id: "harness-worker-spoof".into(),
            project: "default".into(),
            client_key: "client-worker-spoof".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .expect("register ordinary agent session");
    mint_registration(&state, &worker_reg, "claude", "worker-spoof").await;
    let spoofed_agent = DaemonIpcCaller {
        name: Some("worker-spoof".into()),
        project: "default".into(),
        session_id: Some(worker_reg.session_id.0.clone()),
        agent_id: worker_reg.agent_id.as_ref().map(|id| id.0.clone()),
        runtime_id: Some(worker_reg.session_id.0),
        client_key: Some("client-worker-spoof".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("system:local_program_read".into()),
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    };
    for (method, params) in [
        ("agents.roster", json!({})),
        ("local.system.list", Value::Null),
    ] {
        let refused = call_query(&state, Some(spoofed_agent.clone()), method, params).await;
        assert_eq!(
            refused.error.as_ref().map(|e| e.code),
            Some(nexus_contracts::codes::FORBIDDEN),
            "spoofed agent must be refused on {method}: {:?}",
            refused.error
        );
    }
}

#[tokio::test]
async fn notification_feed_tied_failures_mixed_kinds_older_agent_and_cap_exhaustion() {
    let (_dir, state) = setup_state().await;
    state
        .store
        .identity_conn()
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS gateway_notifications (
                notification_id TEXT PRIMARY KEY,
                message_id TEXT,
                source TEXT,
                target_json TEXT,
                summary TEXT,
                body TEXT,
                created_at INTEGER
            );",
        )
        .await
        .unwrap();

    // 1. Tied delivery failures (same message_id, different recipients, same timestamp)
    //    AND a notification at that exact same timestamp (mixed kinds).
    let tie_ts = 1_700_100_000_000i64;
    let mut sql = String::from("BEGIN;");
    sql.push_str(&format!(
        "INSERT INTO delivery_obligations \
         (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at) \
         VALUES ('m_same', 'a_rec_a', 's_a', '{{}}', 'dk_tie_a', 'error', 1, {tie_ts}, {tie_ts});"
    ));
    sql.push_str(&format!(
        "INSERT INTO delivery_obligations \
         (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at) \
         VALUES ('m_same', 'a_rec_b', 's_b', '{{}}', 'dk_tie_b', 'error', 1, {tie_ts}, {tie_ts});"
    ));
    sql.push_str(&format!(
        "INSERT INTO gateway_notifications \
         (notification_id, message_id, source, target_json, summary, body, created_at) \
         VALUES ('n_mixed', 'm_notif_mix', 'cron', '{{}}', 'mix', 'ok', {tie_ts});"
    ));
    // 2. Older agent match behind 1,005 newer unrelated delivery failures.
    sql.push_str(&format!(
        "INSERT INTO delivery_obligations \
         (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at) \
         VALUES ('m_old_target', 'a_target', 's_target', '{{}}', 'dk_old_t', 'error', 1, {}, {});",
        tie_ts - 5_000,
        tie_ts - 5_000
    ));
    for i in 0..1_005i64 {
        let ts = tie_ts - 2_000 + i;
        sql.push_str(&format!(
            "INSERT INTO delivery_obligations \
             (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at) \
             VALUES ('m_noise_{i}', 'a_noise', 's_noise', '{{}}', 'dk_noise_{i}', 'error', 1, {ts}, {ts});"
        ));
    }
    sql.push_str("COMMIT;");
    state
        .store
        .identity_conn()
        .execute_batch(&sql)
        .await
        .unwrap();

    // Mixed kinds at tie_ts paged with limit=1: n_mixed > df:m_same:a_rec_b > df:m_same:a_rec_a.
    let mut seen_ids = Vec::new();
    let mut before: Option<i64> = None;
    let mut before_id: Option<String> = None;
    for _ in 0..3 {
        let mut params = json!({ "limit": 1 });
        if let Some(b) = before {
            params["before"] = json!(b);
        }
        if let Some(ref bid) = before_id {
            params["beforeId"] = json!(bid);
        }
        let resp = call_query(
            &state,
            Some(local_operator_caller()),
            "notification.feed",
            params,
        )
        .await;
        assert!(resp.error.is_none(), "{:?}", resp.error);
        let body = resp.result.unwrap();
        let item_id = body["items"][0]["id"].as_str().unwrap().to_string();
        seen_ids.push(item_id);
        assert_eq!(body["hasMore"], true);
        before = body["nextBefore"].as_i64();
        before_id = body["nextBeforeId"].as_str().map(str::to_string);
    }
    assert_eq!(
        seen_ids,
        vec!["n_mixed", "df:m_same:a_rec_b", "df:m_same:a_rec_a"],
        "tied failures and mixed kinds must paginate without skipping any row"
    );

    // Older a_target failure hidden behind 1,005 newer a_noise failures is still found.
    let target_resp = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "agentId": "a_target", "limit": 1 }),
    )
    .await;
    assert!(target_resp.error.is_none(), "{:?}", target_resp.error);
    let target_items = target_resp.result.unwrap()["items"]
        .as_array()
        .cloned()
        .unwrap();
    assert_eq!(target_items.len(), 1);
    assert_eq!(target_items[0]["id"], "df:m_old_target:a_target");

    // 3. Cap exhaustion with reduced budget (max_scan_rows=2, max_scan_pages=1) across 5 rows:
    //    must report incomplete=true, hasMore=true, and paginate cleanly without skips/duplicates.
    let (_cap_dir, cap_state) = setup_state().await;
    let mut cap_sql = String::from(
        "CREATE TABLE IF NOT EXISTS gateway_notifications (
            notification_id TEXT PRIMARY KEY,
            message_id TEXT,
            source TEXT,
            target_json TEXT,
            summary TEXT,
            body TEXT,
            created_at INTEGER
        ); BEGIN;",
    );
    for i in 1..=5i64 {
        cap_sql.push_str(&format!(
            "INSERT INTO gateway_notifications \
             (notification_id, message_id, source, target_json, summary, body, created_at) \
             VALUES ('nc_{i}', NULL, 'cap', '{{}}', 'cap {i}', 'ok', {});",
            1_700_200_000_000i64 + i
        ));
    }
    cap_sql.push_str("COMMIT;");
    cap_state
        .store
        .identity_conn()
        .execute_batch(&cap_sql)
        .await
        .unwrap();

    let op = Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "Local Operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let mut cap_ids = Vec::new();
    let mut saw_incomplete = false;
    let mut cb: Option<i64> = None;
    let mut cbid: Option<String> = None;
    for _ in 0..10 {
        let mut params = json!({ "limit": 10 });
        if let Some(b) = cb {
            params["before"] = json!(b);
        }
        if let Some(ref bid) = cbid {
            params["beforeId"] = json!(bid);
        }
        let body = nexus::daemon::local_gaps::handle_notification_feed_with_scan_limit(
            &cap_state, &op, &params, 2, 1,
        )
        .await
        .expect("capped feed query");
        if body["incomplete"] == true {
            saw_incomplete = true;
            assert_eq!(body["hasMore"], true);
        }
        for item in body["items"].as_array().unwrap() {
            cap_ids.push(item["id"].as_str().unwrap().to_string());
        }
        if body["hasMore"] != true {
            break;
        }
        cb = body["nextBefore"].as_i64();
        cbid = body["nextBeforeId"].as_str().map(str::to_string);
    }
    assert!(saw_incomplete, "reduced budget must report incomplete=true");
    assert_eq!(cap_ids, vec!["nc_5", "nc_4", "nc_3", "nc_2", "nc_1"]);

    // 4. Strict SQL progress on tied delivery_obligations (scan 2x1, limit 10, one message m
    //    at T=11 with recipients c, b, a) + dedup across pages (notification n_m + matching
    //    failure at T plus older notification n_old at T-1, limit=1).
    let (_tie_dir, tie_state) = setup_state().await;
    tie_state
        .store
        .identity_conn()
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS gateway_notifications (
                notification_id TEXT PRIMARY KEY,
                message_id TEXT,
                source TEXT,
                target_json TEXT,
                summary TEXT,
                body TEXT,
                created_at INTEGER
            );
            INSERT INTO delivery_obligations
              (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at)
            VALUES
              ('m', 'a', 's_a', '{}', 'dk_m_a', 'error', 1, 11, 11),
              ('m', 'b', 's_b', '{}', 'dk_m_b', 'error', 1, 11, 11),
              ('m', 'c', 's_c', '{}', 'dk_m_c', 'error', 1, 11, 11);",
        )
        .await
        .unwrap();
    let p1 = nexus::daemon::local_gaps::handle_notification_feed_with_scan_limit(
        &tie_state,
        &op,
        &json!({ "limit": 10 }),
        2,
        1,
    )
    .await
    .expect("tied page 1");
    assert_eq!(p1["incomplete"], true);
    assert_eq!(p1["hasMore"], true);
    assert_eq!(
        p1["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["df:m:c", "df:m:b"]
    );
    let p2 = nexus::daemon::local_gaps::handle_notification_feed_with_scan_limit(
        &tie_state,
        &op,
        &json!({
            "limit": 10,
            "before": p1["nextBefore"],
            "beforeId": p1["nextBeforeId"],
        }),
        2,
        1,
    )
    .await
    .expect("tied page 2");
    assert_eq!(
        p2["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["df:m:a"],
        "strict SQL cursor must advance past df:m:b without looping empty forever"
    );
    assert_eq!(p2["incomplete"], false);
    assert_eq!(p2["hasMore"], false);

    // Cross-page dedup: notification n_m and matching failure share message_id 'm_dup' at T=20.
    tie_state
        .store
        .identity_conn()
        .execute_batch(
            "INSERT INTO gateway_notifications
              (notification_id, message_id, source, target_json, summary, body, created_at)
            VALUES
              ('n_m', 'm_dup', 'cron', '{}', 'dup', 'ok', 20),
              ('n_old', 'm_old', 'cron', '{}', 'old', 'ok', 19);
            INSERT INTO delivery_obligations
              (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at)
            VALUES
              ('m_dup', 'a', 's_a', '{}', 'dk_m_dup', 'error', 1, 20, 20);",
        )
        .await
        .unwrap();
    let d1 = call_query(
        &tie_state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "limit": 1 }),
    )
    .await;
    assert!(d1.error.is_none(), "{:?}", d1.error);
    let d1v = d1.result.unwrap();
    assert_eq!(d1v["items"][0]["id"], "n_m");
    let d2 = call_query(
        &tie_state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({
            "limit": 1,
            "before": d1v["nextBefore"],
            "beforeId": d1v["nextBeforeId"],
        }),
    )
    .await;
    assert!(d2.error.is_none(), "{:?}", d2.error);
    let d2v = d2.result.unwrap();
    assert_eq!(
        d2v["items"][0]["id"], "n_old",
        "failure for message_id with existing notification must remain deduped on page 2"
    );
}

#[tokio::test]
async fn notification_feed_projects_per_recipient_bounded_delivery_errors_and_durable_dm_body() {
    let (_dir, state) = setup_state().await;
    seed_agent(&state.store, "a_first", "first").await;
    seed_agent(&state.store, "a_second", "second").await;
    let long_reason = format!("transport\n\tclosed\x00unexpectedly {}", "q".repeat(400));
    let long_err_json = serde_json::json!({ "code": "target_unreachable", "reason": long_reason })
        .to_string();
    let short_err_json = serde_json::json!({ "code": "provider_limit", "reason": "quota exhausted" })
        .to_string();
    let dm_err_json = serde_json::json!({ "code": "target_dead", "reason": "session exited\r\nbefore delivery" })
        .to_string();

    state
        .store
        .identity_conn()
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS gateway_notifications (
                notification_id TEXT PRIMARY KEY,
                message_id TEXT,
                source TEXT,
                target_json TEXT,
                summary TEXT,
                body TEXT,
                created_at INTEGER
            );
            INSERT INTO gateway_notifications
              (notification_id, message_id, source, target_json, summary, body, created_at)
            VALUES
              ('n_first', 'm_shared', 'dispatch', '{\"kind\":\"agent\",\"agentId\":\"a_first\"}', 'Shared', 'Body', 100),
              ('n_second', 'm_shared', 'dispatch', '{\"kind\":\"agent\",\"name\":\"second\"}', 'Shared', 'Body', 100);
            INSERT INTO core_non_thread_messages
              (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, body, provenance_json, created_at)
            VALUES
              ('m_dm_durable', 'dm', 'operator', 'a_operator', 'first', 'a_first', 'Durable DM original body', '{}', 200);",
        )
        .await
        .unwrap();

    for (mid, aid, rid, st, err, ts) in [
        ("m_shared", "a_first", "s_first", "error", Some(long_err_json.as_str()), 101i64),
        ("m_shared", "a_second", "s_second", "error", Some(short_err_json.as_str()), 102i64),
        ("m_dm_durable", "a_first", "s_first", "error", Some(dm_err_json.as_str()), 201i64),
        ("m_dm_durable", "a_second", "s_second", "unknown", None, 202i64),
    ] {
        state
            .store
            .identity_conn()
            .execute(
                "INSERT INTO delivery_obligations
                  (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, error_json, attempt, created_at, updated_at)
                 VALUES (?1, ?2, ?3, '{}', ?4, ?5, ?6, 1, ?7, ?7)",
                libsql::params![mid, aid, rid, format!("dk_{mid}_{aid}"), st, err, ts],
            )
            .await
            .unwrap();
    }

    let resp = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "limit": 20 }),
    )
    .await;
    assert!(resp.error.is_none(), "{:?}", resp.error);
    let body = resp.result.unwrap();
    let items = body["items"].as_array().unwrap();

    let n_first = items.iter().find(|i| i["id"] == "n_first").unwrap();
    let first_err = n_first["deliveryError"].as_str().unwrap();
    assert!(first_err.starts_with("transport closed unexpectedly "));
    assert!(first_err.chars().count() <= 300);
    assert!(!first_err.chars().any(|c| c.is_control()));

    let n_second = items.iter().find(|i| i["id"] == "n_second").unwrap();
    assert_eq!(n_second["deliveryError"], "quota exhausted");

    let dm_first = items
        .iter()
        .find(|i| i["id"] == "df:m_dm_durable:a_first")
        .unwrap();
    assert_eq!(dm_first["body"], "Durable DM original body");
    assert_eq!(dm_first["deliveryState"], "error");
    assert_eq!(dm_first["deliveryError"], "session exited before delivery");

    let dm_second = items
        .iter()
        .find(|i| i["id"] == "df:m_dm_durable:a_second")
        .unwrap();
    assert_eq!(dm_second["body"], "Durable DM original body");
    assert_eq!(dm_second["deliveryState"], "unknown");
    assert!(dm_second["deliveryError"].is_null());
}
