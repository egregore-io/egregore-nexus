//! T-1333 Neutral Core Seams 2, 3, and 4 integration tests on isolated temp stores & IPC.
//! Zero touch to `~/.nexus`, port 4100, or live data.

use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::{daemon_ipc, AppState};
use nexus::operator_provenance::{OsProcessProvenanceProbe, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo};
use nexus_common::{now, Config};
use nexus_contracts::{
    codes, AgentId, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind,
    Locality, SendRequest, SendTarget, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    canonical_tier_message, operator_key_fingerprint, Agents, DeliveryObligations, DeveloperEvents,
    Inbox, NewAgent, NewSession, Sessions, SignedTierPayload,
};
use nexus_store::DaemonStore;
use serde_json::{json, Value};

fn local_operator_caller() -> DaemonIpcCaller {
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

fn agent_ipc_caller(
    agent_id: &str,
    session_id: &str,
    client_key: &str,
    tier: Tier,
    principal_id: Option<&str>,
) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("agent".into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        runtime_id: Some(session_id.into()),
        agent_id: Some(agent_id.into()),
        client_key: Some(client_key.into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: principal_id.map(str::to_string),
        tier,
        device_authority: None,
    }
}

async fn ipc_query(
    home: &std::path::Path,
    caller: DaemonIpcCaller,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("req_{}", uuid::Uuid::new_v4().simple()),
            caller: Some(caller),
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
        Duration::from_secs(5),
    )
    .await
    .expect("daemon IPC roundtrip")
}

fn write_operator_pub(home: &std::path::Path, sk: &SigningKey) {
    let dir = home.join("identities");
    std::fs::create_dir_all(&dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let pub_path = dir.join("operator.pub");
    let encoded = format!(
        "{}\n",
        URL_SAFE_NO_PAD.encode(sk.verifying_key().to_bytes())
    );
    std::fs::write(&pub_path, encoded).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&pub_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn make_signed_tier(
    sk: &SigningKey,
    agent_id: &str,
    level: &str,
    version: i64,
    updated_at: &str,
) -> Value {
    let fp = operator_key_fingerprint(&sk.verifying_key().to_bytes());
    let payload = SignedTierPayload {
        level: level.into(),
        version,
        updated_at: updated_at.into(),
        signed_by: fp.clone(),
        signature: String::new(),
    };
    let msg = canonical_tier_message(agent_id, &payload);
    let sig = URL_SAFE_NO_PAD.encode(sk.sign(msg.as_bytes()).to_bytes());
    json!({
        "level": level,
        "version": version,
        "updatedAt": updated_at,
        "signedBy": fp,
        "signature": sig,
    })
}

struct CleanOperatorProbe {
    peer_pid: u32,
    euid: u32,
}

impl ProcessProvenanceProbe for CleanOperatorProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(self.euid)
    }

    fn process_start_ticks(&self, pid: u32) -> Option<u64> {
        OsProcessProvenanceProbe.process_start_ticks(pid)
    }

    fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
        (pid == self.peer_pid).then_some(ProcessTtyInfo {
            tty_nr: 34817,
            pgrp: pid as i32,
            tpgid: pid as i32,
        })
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        let shell_pid = u32::MAX;
        if pid == shell_pid {
            return Ok(ProcessSnapshot {
                pid,
                ppid: Some(1),
                comm: Some("bash".into()),
                cmdline: vec!["-bash".into()],
                cgroup_text: Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
            });
        }
        if pid == self.peer_pid {
            return Ok(ProcessSnapshot {
                pid,
                ppid: Some(shell_pid),
                comm: Some("nexus-identities".into()),
                cmdline: vec!["nexus-identities".into()],
                cgroup_text: Some(
                    "0::/user.slice/user-1000.slice/session-1.scope\n".into(),
                ),
            });
        }
        if pid != 1 { return OsProcessProvenanceProbe.inspect_process(pid); }
        Ok(ProcessSnapshot {
            pid,
            ppid: None,
            comm: Some("systemd".into()),
            cmdline: vec!["/sbin/init".into()],
            cgroup_text: Some("0::/init.scope\n".into()),
        })
    }
}

async fn setup_isolated_daemon() -> (tempfile::TempDir, DaemonStore, AppState, daemon_ipc::DaemonIpcHandle) {
    let temp = tempfile::tempdir().unwrap();
    let id_db = temp.path().join("nexus.db");
    let daemon_store = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let mut registry = nexus_agent::AdapterRegistry::new();
    registry.register(
        &nexus_contracts::HarnessId::new("claude").unwrap(),
        Arc::new(|_| Arc::new(nexus_agent::MockAdapter::new())),
    );
    let mut state = AppState::wire_with_registry(store, &Config::default(), registry)
        .with_nexus_home(temp.path().to_string_lossy().to_string());
    state.wait_for_runtime_identity_ready().await.unwrap();
    // The isolated daemon owns its own signing keys, independent of the desktop keyring.
    state.session_mints = Arc::new(nexus::daemon::session_mint::SessionMintService::in_memory());
    #[cfg(unix)]
    let euid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let euid = 1000;
    let probe = Arc::new(CleanOperatorProbe {
        peer_pid: std::process::id(),
        euid,
    });
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state.clone(),
        "boot-t1333".into(),
        temp.path(),
        probe,
    )
    .unwrap();
    (temp, daemon_store, state, ipc)
}

async fn seed_agent_session(
    state: &AppState,
    agent_id: &str,
    name: &str,
    session_id: &str,
    client_key: &str,
    tier: &str,
) {
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("claude".into()),
            role: Some("agent".into()),
            tier: Some(tier.into()),
            owner: None,
        })
        .await
        .unwrap();
    let row = NewSession {
        session_id: SessionId(session_id.into()),
        name: Some(name.into()),
        agent: Some("claude".into()),
        kind: "agent".into(),
        role: Some("agent".into()),
        tier: tier.into(),
        harness_session_id: None,
        client_key: Some(client_key.into()),
        cwd: None,
        project: "default".into(),
        transport: Some("acp".into()),
    };
    Sessions::new(&state.store).create(row).await.unwrap();
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id.to_string(), session_id.to_string()],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn seam2_ipc_auth_strictly_blocks_privileged_agents_and_handles_delivery_lifecycle() {
    let (temp, _ds, state, _ipc) = setup_isolated_daemon().await;
    let op_sk = SigningKey::from_bytes(&[42u8; 32]);
    let agent_pk = URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[7u8; 32]).verifying_key().to_bytes());
    write_operator_pub(temp.path(), &op_sk);

    let agent_id = "agt_01JFX9K2M4N6P8Q0R2S4T6V8W0";
    let sender_id = "agt_01JFX9K2M4N6P8Q0R2S4T6V8W9";
    seed_agent_session(&state, agent_id, "alpha", "s_a1", "ck_alpha", "admin").await;
    seed_agent_session(&state, sender_id, "sender", "s_sender", "ck_sender", "agent").await;

    // 1. Privileged (Tier::Admin) agent MUST NOT call any mutating session_binding.* verb
    let (mut peer, _) = start_session_peer(&state, temp.path(), agent_id, "s_a1", "ck_alpha").await;
    let priv_caller = agent_ipc_caller(agent_id, "s_a1", "ck_alpha", Tier::Admin, None);
    for (method, params) in [
        ("session_binding.set", json!({ "agentId": agent_id, "sessionId": "s_hijack" })),
        ("session_binding.detach", json!({ "agentId": agent_id, "sessionId": "s_a1" })),
        ("session_binding.archive", json!({ "agentId": agent_id })),
        (
            "session_binding.update_auth",
            json!({
                "agentId": agent_id,
                "keyId": "key_1",
                "publicKey": agent_pk,
                "revokedKeyIds": [],
                "signedTier": make_signed_tier(&op_sk, agent_id, "privileged", 1, "2026-12-14T10:00:00Z"),
            }),
        ),
    ] {
        let resp = peer.query(priv_caller.clone(), method, params).await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "privileged agent must be refused on {method}"
        );
    }

    // Cross-agent session_binding.get is also refused
    let cross_get = peer.query(
        priv_caller.clone(),
        "session_binding.get",
        json!({ "agentId": sender_id }),
    )
    .await;
    assert_eq!(cross_get.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // 2. Local operator binds s_a1 then detaches (offline)
    let set1 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.set",
        json!({ "agentId": agent_id, "sessionId": "s_a1" }),
    )
    .await;
    assert!(set1.error.is_none(), "{:?}", set1.error);
    assert_eq!(set1.result.as_ref().unwrap()["binding"]["status"], "active");

    let det = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.detach",
        json!({ "agentId": agent_id, "sessionId": "s_a1" }),
    )
    .await;
    assert!(det.error.is_none(), "{:?}", det.error);
    assert_eq!(det.result.as_ref().unwrap()["binding"]["status"], "offline");

    // 3. Send a DM while agent is offline -> delivery_obligations admits with recipient_runtime_id = NULL
    let sender_caller = nexus_contracts::Caller {
        agent_id: Some(nexus_contracts::AgentId(sender_id.into())),
        session: SessionId("s_sender".into()),
        name: "sender".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let ack = state
        .bus
        .send(
            &sender_caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("alpha".into()),
                    agent_id: Some(AgentId(agent_id.into())),
                },
                summary: None,
                body: "queued while offline".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("DM accepted while offline");
    let pending = DeliveryObligations::new(&state.store)
        .pending_for_agent(agent_id)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].message_id, ack.message_id.0);
    assert_eq!(
        pending[0].recipient_runtime_id, None,
        "durable agent delivery obligation must not freeze runtime_id at send time"
    );

    // 4. Attach replacement session s_a2 via session_binding.set -> immediately rebinds & wakes
    let set2 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.set",
        json!({ "agentId": agent_id, "sessionId": "s_a2" }),
    )
    .await;
    assert!(set2.error.is_none(), "{:?}", set2.error);
    assert!(
        set2.result.as_ref().unwrap()["wokenCount"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );
    let mut rows = state
        .store
        .conn
        .query(
            "SELECT recipient_session FROM in_flight WHERE message_id = ?1 AND recipient_agent_id = ?2",
            libsql::params![ack.message_id.0.clone(), agent_id.to_string()],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().expect("in_flight row exists");
    let bound_session: String = row.get(0).unwrap();
    assert_eq!(bound_session, "s_a2");

    // 5. Archive identity -> immediately dead-letters pending obligations with reason='recipient_archived'
    let arch = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.archive",
        json!({ "agentId": agent_id }),
    )
    .await;
    assert!(arch.error.is_none(), "{:?}", arch.error);
    assert_eq!(arch.result.as_ref().unwrap()["binding"]["status"], "archived");
    assert!(
        DeliveryObligations::new(&state.store)
            .pending_for_agent(agent_id)
            .await
            .unwrap()
            .is_empty()
    );
    let mut dead_rows = state
        .store
        .identity_conn()
        .query(
            "SELECT reason FROM bus_dead WHERE message_id = ?1 AND consumer = ?2",
            libsql::params![ack.message_id.0.clone(), agent_id.to_string()],
        )
        .await
        .unwrap();
    let dead_row = dead_rows.next().await.unwrap().expect("bus_dead row exists");
    let reason: String = dead_row.get(0).unwrap();
    assert_eq!(reason, "recipient_archived");

    // 6. Sending a new DM to an already-archived agent dead-letters durably and inserts ZERO
    //    pending volatile `in_flight` rows (Finding 3 regression).
    let ack2 = state
        .bus
        .send(
            &sender_caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("alpha".into()),
                    agent_id: Some(AgentId(agent_id.into())),
                },
                summary: None,
                body: "sent after archive".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .expect("send to archived agent settles cleanly");
    let mut pending_rows = state
        .store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE message_id = ?1 AND recipient_agent_id = ?2 AND state = 'pending'",
            libsql::params![ack2.message_id.0.clone(), agent_id.to_string()],
        )
        .await
        .unwrap();
    let pending_count: i64 = pending_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        pending_count, 0,
        "archived recipient must never get a pending volatile in_flight row"
    );
    let mut dead2_rows = state
        .store
        .identity_conn()
        .query(
            "SELECT reason FROM bus_dead WHERE message_id = ?1 AND consumer = ?2",
            libsql::params![ack2.message_id.0.clone(), agent_id.to_string()],
        )
        .await
        .unwrap();
    let dead2_reason: String = dead2_rows.next().await.unwrap().expect("bus_dead row for archived send").get(0).unwrap();
    assert_eq!(dead2_reason, "recipient_archived");
    let _ = Inbox::new(&state.store);
}

#[tokio::test]
async fn seam3_live_tier_downgrade_key_revocation_and_seam4_lifecycle_cursor() {
    let (temp, _ds, state, _ipc) = setup_isolated_daemon().await;
    let op_sk = SigningKey::from_bytes(&[55u8; 32]);
    let pk1 = URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[1u8; 32]).verifying_key().to_bytes());
    let pk2 = URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[2u8; 32]).verifying_key().to_bytes());
    write_operator_pub(temp.path(), &op_sk);

    let agent_id = "agt_01JFX9K2M4N6P8Q0R2S4T6V8W1";
    seed_agent_session(&state, agent_id, "beta", "s_b1", "ck_beta", "agent").await;

    // 1. Operator signs privileged v1 -> local.caller.resolve returns Admin tier + scopes
    let up1 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.update_auth",
        json!({
            "agentId": agent_id,
            "keyId": "key_1",
            "publicKey": pk1,
            "revokedKeyIds": [],
            "signedTier": make_signed_tier(&op_sk, agent_id, "privileged", 1, "2026-12-14T10:00:00Z"),
        }),
    )
    .await;
    assert!(up1.error.is_none(), "{:?}", up1.error);

    let resolved1 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "local.caller.resolve",
        json!({ "clientKey": "ck_beta" }),
    )
    .await;
    assert!(resolved1.error.is_none(), "{:?}", resolved1.error);
    let r1 = resolved1.result.unwrap();
    assert_eq!(r1["tier"], "admin");
    assert_eq!(r1["identityTier"], "privileged");
    assert_eq!(r1["tierVersion"], 1);
    assert_eq!(r1["keyId"], "key_1");
    assert_eq!(r1["senderKind"], "agent");
    let r1_scopes = r1["scopes"].as_array().unwrap();
    assert!(
        !r1_scopes.iter().any(|s| s == "mcp:policy" || s == "admin:*"),
        "privileged agent scopes must never include mcp:policy or admin:*"
    );

    // 2. Operator downgrades to restricted v2 + revokes key_1 -> applies on next request
    let up2 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.update_auth",
        json!({
            "agentId": agent_id,
            "keyId": "key_2",
            "publicKey": pk2,
            "revokedKeyIds": ["key_1"],
            "signedTier": make_signed_tier(&op_sk, agent_id, "restricted", 2, "2026-12-14T10:05:00Z"),
        }),
    )
    .await;
    assert!(up2.error.is_none(), "{:?}", up2.error);
    assert_eq!(up2.result.as_ref().unwrap()["tierDowngraded"], true);

    let resolved2 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "local.caller.resolve",
        json!({ "clientKey": "ck_beta" }),
    )
    .await;
    let r2 = resolved2.result.unwrap();
    assert_eq!(r2["tier"], "agent");
    assert_eq!(r2["identityTier"], "restricted");
    assert_eq!(r2["tierVersion"], 2);
    assert_eq!(r2["keyId"], "key_2");
    assert_eq!(
        r2["scopes"],
        json!(["agent:read", "message:read", "search:read"])
    );

    // 3. Presenting revoked key_1 fails closed immediately
    let (mut peer, _) = start_session_peer(&state, temp.path(), agent_id, "s_b1", "ck_beta").await;
    let revoked_caller = agent_ipc_caller(agent_id, "s_b1", "ck_beta", Tier::Agent, Some("key_1"));
    let denied = peer.query(
        revoked_caller,
        "session_binding.get",
        json!({ "agentId": agent_id }),
    )
    .await;
    assert_eq!(denied.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // Upgrade back restricted (v2) -> agent (v3) via daemon IPC update_auth
    let up3 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.update_auth",
        json!({
            "agentId": agent_id,
            "keyId": "key_2",
            "publicKey": pk2,
            "revokedKeyIds": ["key_1"],
            "signedTier": make_signed_tier(&op_sk, agent_id, "agent", 3, "2026-12-14T10:10:00Z"),
        }),
    )
    .await;
    assert!(up3.error.is_none(), "{:?}", up3.error);
    assert_eq!(up3.result.as_ref().unwrap()["tierDowngraded"], false);
    assert_eq!(up3.result.as_ref().unwrap()["binding"]["tier"], "agent");
    assert_eq!(up3.result.as_ref().unwrap()["binding"]["tierVersion"], 3);

    // 5. Seam 4: events.lifecycle.since returns structured cursor events
    let ts = now();
    let data = json!({
        "agentId": agent_id,
        "sessionId": "s_b1",
        "harness": "claude",
        "mode": "headless",
        "phase": "started",
        "ts": ts,
    })
    .to_string();
    DeveloperEvents::new(&state.store)
        .append_agent_lifecycle_with_data("beta", &SessionId("s_b1".into()), "started", None, Some(&data), ts)
        .await
        .unwrap();
    DeveloperEvents::new(&state.store)
        .append_agent_lifecycle("beta", &SessionId("s_b1".into()), "stopped", None, ts + 10)
        .await
        .unwrap();

    let cursor = ipc_query(
        temp.path(),
        local_operator_caller(),
        "events.lifecycle.since",
        json!({ "afterSeq": 0, "limit": 50 }),
    )
    .await;
    assert!(cursor.error.is_none(), "{:?}", cursor.error);
    let events = cursor.result.unwrap()["events"].as_array().unwrap().clone();
    assert!(events.len() >= 2);
    let started = events.iter().find(|e| e["phase"] == "started").expect("started event");
    assert_eq!(started["agentId"], agent_id);
    assert_eq!(started["sessionId"], "s_b1");
    assert_eq!(started["harness"], "claude");
    assert_eq!(started["mode"], "headless");
    let ended = events.iter().find(|e| e["phase"] == "ended").expect("normalized ended event");
    assert_eq!(ended["agentId"], agent_id);
    assert_eq!(ended["sessionId"], "s_b1");
}

// Run the managed caller in a separate process so its key and PID are never
// shared by the operator, and the daemon verifies real IPC peer credentials.
struct SessionPeer {
    child: tokio::process::Child,
    output: tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
}

async fn start_session_peer(
    state: &AppState, home: &std::path::Path, core: &str, sid: &str, client: &str,
) -> (SessionPeer, std::path::PathBuf) {
    let key_path = state
        .session_key_proofs
        .mint_session_key(home, sid, client)
        .expect("mint ephemeral key");
    let peer = SessionPeer::start(home, &key_path);
    let pid = peer.child.id().unwrap();
    let ticks = OsProcessProvenanceProbe.process_start_ticks(pid);
    let runtimes = nexus_store::repos::AgentRuntimes::new(&state.store);
    runtimes.create(nexus_store::repos::NewAgentRuntime {
        runtime_id: sid.into(),
        agent_id: core.into(),
        harness: "claude".into(),
        cwd: None,
        transport: Some("acp".into()),
        presence: Some("online".into()),
        active: true,
    }).await.unwrap();
    runtimes.set_process_ids(sid, nexus_common::RuntimeProcessIds {
        os_pid: pid, os_pgid: pid,
    }).await.unwrap();
    state.session_key_proofs.record_root_process(sid, pid, ticks);
    state.session_mints.mint_session(&state.store, nexus::daemon::session_mint::MintSessionInput {
        session_id: sid.into(),
        agent_id: core.into(),
        harness: "claude".into(),
        reason: nexus_store::repos::MintReason::Launch,
        continuity_kind: nexus_store::repos::MintContinuityKind::NativeThread,
        continuity_point: Some("thread_live".into()),
        prev_mint_hash: None,
        forked_from_agent_id: None,
        forked_from_session_id: None,
        forked_at_point: None,
        client_key: Some(client.into()),
        minted_at_ms: None,
    }, true).await.unwrap();

    (peer, key_path)
}

impl SessionPeer {
    fn start(home: &std::path::Path, key: &std::path::Path) -> Self {
        use std::process::Stdio;
        let mut cmd = tokio::process::Command::new(std::env::current_exe().unwrap());
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd.args(["--exact", "live_session_enforces_archive_unarchive_rank_and_key_rotation", "--nocapture"])
            .env("SESSION_FIXTURE_HOME", home)
            .env(nexus::daemon::session_key_proof::NEXUS_SESSION_KEY_FILE_ENV, key)
            .stdin(Stdio::piped()).stdout(Stdio::piped()).kill_on_drop(true)
            .spawn().unwrap();
        use tokio::io::AsyncBufReadExt;
        let output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
        Self { child, output }
    }

    async fn query(&mut self, caller: DaemonIpcCaller, method: &str, params: Value) -> DaemonIpcResponse {
        use tokio::io::AsyncWriteExt;
        eprintln!("managed peer {:?} calling {method}", self.child.id());
        let mut line = serde_json::to_vec(&(caller, method, params)).unwrap();
        line.push(b'\n');
        self.child.stdin.as_mut().unwrap().write_all(&line).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(line) = self.output.next_line().await.unwrap() {
                if let Some((_, response)) = line.split_once("fixture-response=") {
                    return serde_json::from_str(response).unwrap();
                }
            }
            panic!("session process exited before the IPC response");
        }).await.unwrap()
    }
}

// Keep the test driver and daemon tasks on separate, default-sized stacks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_session_enforces_archive_unarchive_rank_and_key_rotation() {
    if let Some(home) = std::env::var_os("SESSION_FIXTURE_HOME") {
        use std::io::{BufRead, Write};
        for line in std::io::stdin().lock().lines() {
            let (caller, method, params): (DaemonIpcCaller, String, Value) =
                serde_json::from_str(&line.unwrap()).unwrap();
            let response = ipc_query(std::path::Path::new(&home), caller, &method, params).await;
            println!("fixture-response={}", serde_json::to_string(&response).unwrap());
            std::io::stdout().flush().unwrap();
        }
        return;
    }
    let (temp, _ds, state, _ipc) = setup_isolated_daemon().await;
    let op_sk = SigningKey::from_bytes(&[77u8; 32]);
    let pk1 = URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[11u8; 32]).verifying_key().to_bytes());
    let pk2 = URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[22u8; 32]).verifying_key().to_bytes());
    write_operator_pub(temp.path(), &op_sk);

    let core = "a_s_live_1";
    let sender_id = "agt_01JFX9K2M4N6P8Q0R2S4T6V8Z1";
    let peer_id = "agt_01JFX9K2M4N6P8Q0R2S4T6V8Z2";
    seed_agent_session(&state, core, "sender_live", "s_live_1", "ck_live_1", "agent").await;
    seed_agent_session(&state, peer_id, "peer_live", "s_peer_1", "ck_peer_1", "agent").await;

    // Bind live session + mint real ephemeral Ed25519 key proof + record root PID.
    let set_res = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.set",
        json!({ "agentId": sender_id, "sessionId": "s_live_1" }),
    )
    .await;
    assert!(set_res.error.is_none(), "{:?}", set_res.error);
    let (mut peer, key_path) = start_session_peer(&state, temp.path(), core, "s_live_1", "ck_live_1").await;
    let old_seed_bytes = std::fs::read(&key_path).unwrap();
    let pid = peer.child.id().unwrap();
    let ticks = OsProcessProvenanceProbe.process_start_ticks(pid);

    // Set initial privileged rank with key_1.
    let up1 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.update_auth",
        json!({
            "agentId": sender_id,
            "coreAgentId": core,
            "keyId": "key_1",
            "publicKey": pk1,
            "revokedKeyIds": [],
            "signedTier": make_signed_tier(&op_sk, sender_id, "privileged", 1, "2026-12-14T10:00:00Z"),
        }),
    )
    .await;
    assert!(up1.error.is_none(), "{:?}", up1.error);

    let send_params = json!({
        "to": { "verb": "dm", "name": "peer_live", "agentId": peer_id },
        "body": "hello before restrictions",
    });

    // 1. Live agent with active key_1 can send while privileged.
    let live_k1 = agent_ipc_caller(core, "s_live_1", "ck_live_1", Tier::Admin, Some("key_1"));
    let ok_send = peer.query(live_k1.clone(), "send", send_params.clone()).await;
    assert!(ok_send.error.is_none(), "expected send ok while privileged: {:?}", ok_send.error);

    // 2. Downgrade live session to `restricted` -> reads allowed, sends/writes refused immediately.
    let up2 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.update_auth",
        json!({
            "agentId": sender_id,
            "keyId": "key_1",
            "publicKey": pk1,
            "revokedKeyIds": [],
            "signedTier": make_signed_tier(&op_sk, sender_id, "restricted", 2, "2026-12-14T10:01:00Z"),
        }),
    )
    .await;
    assert!(up2.error.is_none(), "{:?}", up2.error);

    let restricted_whoami = peer.query(live_k1.clone(), "whoami", json!({})).await;
    assert!(restricted_whoami.error.is_none(), "restricted must keep agent:read: {:?}", restricted_whoami.error);
    let restricted_members = peer.query(live_k1.clone(), "members", json!({})).await;
    assert!(restricted_members.error.is_none(), "restricted must keep members read: {:?}", restricted_members.error);

    for denied_method in ["send", "thread.new", "rename", "status"] {
        let denied = peer.query(
            live_k1.clone(),
            denied_method,
            if denied_method == "send" { send_params.clone() } else { json!({ "name": "x", "state": "idle" }) },
        )
        .await;
        assert_eq!(
            denied.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "restricted must be refused for '{denied_method}': {denied:?}"
        );
    }

    // 3. Upgrade back to `agent` + rotate key_1 -> key_2:
    //    - old key_1 principal_id refused immediately
    //    - old ephemeral key seed bytes rotated out immediately (root_processes preserved)
    //    - new key_2 sends immediately without restart
    let ts = now();
    let proof = || nexus::daemon::session_key_proof::sign_from_key_file(
        &key_path, "next", "boot", "", ts,
    ).expect("sign with current session key");
    let old_proof = proof();
    let up3 = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.update_auth",
        json!({
            "agentId": sender_id,
            "keyId": "key_2",
            "publicKey": pk2,
            "revokedKeyIds": ["key_1"],
            "signedTier": make_signed_tier(&op_sk, sender_id, "agent", 3, "2026-12-14T10:02:00Z"),
        }),
    )
    .await;
    assert!(up3.error.is_none(), "{:?}", up3.error);
    assert_eq!(up3.result.as_ref().unwrap()["rotatedSessionProofs"], 1);
    assert!(state.session_key_proofs.verify_proof_by_session(
        "s_live_1", "next", "boot", Some(&old_proof), ts,
    ).is_err());
    state.session_key_proofs.verify_proof_by_session(
        "s_live_1", "next", "boot", Some(&proof()), ts,
    ).expect("new proof must work from the same session");
    let new_seed_bytes = std::fs::read(&key_path).expect("read rotated key seed");
    assert_ne!(old_seed_bytes, new_seed_bytes, "ephemeral session key must rotate immediately");
    assert_eq!(
        state.session_key_proofs.root_process("s_live_1"),
        Some((pid, ticks)),
        "root process ancestry must remain intact across in-place key rotation"
    );

    let revoked_send = peer.query(live_k1.clone(), "send", send_params.clone()).await;
    assert_eq!(
        revoked_send.error.as_ref().map(|e| e.code),
        Some(codes::UNAUTHORIZED),
        "revoked key_1 must be refused immediately: {revoked_send:?}"
    );

    let live_k2 = agent_ipc_caller(core, "s_live_1", "ck_live_1", Tier::Agent, Some("key_2"));
    let restored_send = peer.query(live_k2.clone(), "send", send_params.clone()).await;
    assert!(restored_send.error.is_none(), "upgraded agent with key_2 must send: {:?}", restored_send.error);

    let other = "a_s_independent";
    seed_agent_session(&state, other, "independent", "s_independent", "ck_independent", "agent").await;
    let (mut independent, _) = start_session_peer(
        &state, temp.path(), other, "s_independent", "ck_independent",
    ).await;
    let other_caller = agent_ipc_caller(other, "s_independent", "ck_independent", Tier::Agent, None);
    let before = independent.query(other_caller.clone(), "send", send_params.clone()).await;
    assert!(before.error.is_none(), "independent sender before archive: {:?}", before.error);

    // 4. Archive live session -> ephemeral proof revoked immediately; ALL calls refused (even whoami);
    //    waiting delivery stays dead-lettered (not delivered); unarchive allows re-binding again.
    let arch = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.archive",
        json!({ "agentId": sender_id }),
    )
    .await;
    assert!(arch.error.is_none(), "{:?}", arch.error);
    assert!(
        !state.session_key_proofs.has_registered_key("s_live_1"),
        "archive must immediately revoke the live session proof"
    );
    assert!(!key_path.exists(), "archive must unlink the ephemeral session key file");

    // A harness managed by the daemon may already have exited. If it is still
    // alive, only a request from that same child can demonstrate revocation.
    match peer.child.try_wait().unwrap() {
        Some(_) => assert!(peer.child.id().is_none()),
        None => {
            for method in ["whoami", "members", "send"] {
                let denied = peer.query(
                    live_k2.clone(),
                    method,
                    if method == "send" { send_params.clone() } else { json!({}) },
                )
                .await;
                assert_eq!(
                    denied.error.as_ref().map(|e| e.code),
                    Some(codes::UNAUTHORIZED),
                    "archived identity must be refused on '{method}': {denied:?}"
                );
            }

        }
    }
    let after = independent.query(other_caller, "send", json!({
        "to": { "verb": "dm", "name": "peer_live", "agentId": peer_id },
        "body": "independent sender after archive",
    })).await;
    assert!(after.error.is_none(), "independent sender after archive: {:?}", after.error);

    // Re-bind while still archived must fail; unarchive restores offline state so re-bind works.
    let rebind_while_archived = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.set",
        json!({ "agentId": sender_id, "sessionId": "s_live_2" }),
    )
    .await;
    assert!(rebind_while_archived.error.is_some());

    // A stored ACP runtime cannot resume without its name. Failed restart must leave
    // both aliases archived until the operator repairs the session and retries.
    nexus_store::repos::IdentitySessions::new(&state.store)
        .upsert(nexus_store::repos::NewIdentitySession {
            runtime_id: "s_live_1".into(),
            agent_id: core.into(),
            project: "default".into(),
            harness: "claude".into(),
            mode: "headless".into(),
            backend: None,
            cwd: None,
            native_resume_key: None,
            client_key: Some("ck_live_1".into()),
        }).await.unwrap();
    let missing = ipc_query(
        temp.path(), local_operator_caller(), "session_binding.unarchive",
        json!({ "agentId": sender_id, "coreAgentId": core }),
    ).await;
    assert_eq!(missing.error.unwrap().code, codes::INVALID_PARAMS);
    assert_eq!(nexus_store::repos::SessionBindings::new(&state.store).get(core).await.unwrap().unwrap().status,
        nexus_store::repos::SessionBindingStatus::Archived);
    nexus_store::repos::IdentitySessions::new(&state.store)
        .set_native_resume_key("s_live_1", "thread_live").await.unwrap();
    Sessions::new(&state.store)
        .set_harness_session_id(&SessionId("s_live_1".into()), "thread_live").await.unwrap();
    state.store.conn.execute("UPDATE sessions SET name = NULL WHERE session_id = 's_live_1'", ()).await.unwrap();
    let failed = ipc_query(
        temp.path(), local_operator_caller(), "session_binding.unarchive",
        json!({ "agentId": sender_id, "coreAgentId": core }),
    ).await;
    assert!(failed.error.is_some(), "unnamed session cannot restart");
    for id in [sender_id, core] {
        let binding = nexus_store::repos::SessionBindings::new(&state.store)
            .get(id).await.unwrap().unwrap();
        assert_eq!(binding.status, nexus_store::repos::SessionBindingStatus::Archived);
    }
    state.store.conn.execute("UPDATE sessions SET name = 'sender_live' WHERE session_id = 's_live_1'", ()).await.unwrap();

    let unarch = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.unarchive",
        json!({ "agentId": sender_id }),
    )
    .await;
    assert!(unarch.error.is_none(), "{:?}", unarch.error);
    assert_eq!(unarch.result.as_ref().unwrap()["binding"]["status"], "offline");

    let rebind_after = ipc_query(
        temp.path(),
        local_operator_caller(),
        "session_binding.set",
        json!({ "agentId": sender_id, "sessionId": "s_live_2" }),
    )
    .await;
    assert!(rebind_after.error.is_none(), "{:?}", rebind_after.error);
    assert_eq!(rebind_after.result.as_ref().unwrap()["binding"]["status"], "active");
}
