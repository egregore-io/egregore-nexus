//! Managed-session proof & attribution test for MCP grant IPC calls (under
//! `enforce_session_key_proof = true`).

#![cfg(unix)]

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use nexus::daemon::command_worker;
use nexus::daemon::daemon_ipc;
use nexus::daemon::session_key_proof::{sign_from_key_file, sign_with_seed};
use nexus::daemon::AppState;
use nexus::operator_provenance::{
    PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo,
};
use nexus_common::time::now;
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, HarnessId, Kind, Locality,
    RegisterRequest, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

const TEST_IPC_TOKEN: &str = "tok-mcp-grant-proof";
const TEST_BOOT_ID: &str = "boot-mcp-grant-proof";

struct FakeProbe;

impl ProcessProvenanceProbe for FakeProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(1000)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        let ppid = if pid == 502 { Some(501) } else { Some(1) };
        Ok(ProcessSnapshot {
            pid,
            ppid,
            comm: Some("nexus-mcp-hub".into()),
            cmdline: vec!["nexus-mcp-hub".into()],
            cgroup_text: None,
        })
    }

    fn process_exe(&self, _pid: u32) -> Option<PathBuf> {
        Some(PathBuf::from("/usr/bin/nexus-mcp-hub"))
    }

    fn process_start_ticks(&self, _pid: u32) -> Option<u64> {
        Some(100)
    }

    fn process_tty(&self, _pid: u32) -> Option<ProcessTtyInfo> {
        None
    }
}

#[tokio::test]
async fn managed_admin_agent_mcp_grant_requires_proof_and_attributes_agent() {
    let tmp = tempfile::Builder::new()
        .prefix("nx-mcp-auth-")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = tmp.path().join("home");
    let state_dir = nexus_home.join("mcp-hub");
    std::fs::create_dir_all(&state_dir).unwrap();

    // Register a mock enabled `mcp.hub` plugin so `plugin.mcp.grants` resolves it in `nexus_home`.
    let install_dir = nexus_home.join("plugins").join("mcp-hub");
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let bin_path = bin_dir.join("nexus-mcp-hub");
    std::fs::write(&bin_path, b"#!/bin/sh\nexit 0\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&bin_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let digest = nexus::operator_provenance::compute_file_sha256(&bin_path).expect("sha256");
    let registry = json!({
        "schemaVersion": 1,
        "plugins": {
            "mcp-hub": {
                "id": "mcp-hub",
                "state": "enabled",
                "installDir": install_dir.display().to_string(),
                "stateDir": "mcp-hub",
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "mcp-hub",
                    "package": "@egregore/nexus-mcp-hub",
                    "version": "0.3.0",
                    "binary": "bin/nexus-mcp-hub",
                    "stateDir": "mcp-hub",
                    "capabilities": ["mcp.hub"],
                    "files": {
                        "bin/nexus-mcp-hub": digest
                    }
                }
            }
        }
    });
    std::fs::write(
        nexus_home.join("plugins").join("registry.json"),
        serde_json::to_string_pretty(&registry).unwrap(),
    )
    .unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    nexus_store::repos::DaemonState::new(&state.store)
        .set_boot_epoch(TEST_BOOT_ID, now())
        .await
        .expect("set boot epoch");
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    // Register a local admin-tier agent and a target agent.
    let admin = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("alpha-admin".into()),
            harness: HarnessId::new("claude").expect("valid harness id"),
            harness_session_id: "hs_admin".into(),
            project: "default".into(),
            client_key: "ck_admin_managed".into(),
            runtime_credential: None,
            tier: Tier::Admin,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: Some("/work/admin".into()),
        })
        .await
        .unwrap();
    let admin_agent_id = admin.agent_id.clone().expect("agent_id");
    let target = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("beta-worker".into()),
            harness: HarnessId::new("claude").expect("valid harness id"),
            harness_session_id: "hs_target".into(),
            project: "default".into(),
            client_key: "ck_target_managed".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: Some("/work/target".into()),
        })
        .await
        .unwrap();

    // Mint a real ephemeral mode-0600 Ed25519 session key file and enable enforcement.
    let key_file = state
        .session_key_proofs
        .mint_session_key(&nexus_home, &admin.session_id.0, "ck_admin_managed")
        .expect("mint session key");
    state
        .session_key_proofs
        .record_root_process(&admin.session_id.0, 501, Some(100));
    state
        .process_identity_policy
        .write()
        .unwrap()
        .enforce_session_key_proof = true;

    // Spin up a minimal mock `hub.sock` persisting grants written by `grants.set`, capturing
    // `actor`, and returning stored entries from `grants.list`.
    let hub_sock = state_dir.join("hub.sock");
    let listener = UnixListener::bind(&hub_sock).expect("bind hub.sock");
    let recorded_actors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let stored_grants: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let actors_clone = Arc::clone(&recorded_actors);
    let grants_clone = Arc::clone(&stored_grants);
    let hub_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let actors_inner = Arc::clone(&actors_clone);
            let grants_inner = Arc::clone(&grants_clone);
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut reader = BufReader::new(r);
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    let req: Value = serde_json::from_str(line.trim()).unwrap();
                    let id = req["id"].as_str().unwrap().to_string();
                    let op = req["method"].as_str().unwrap_or("");
                    let params = req["params"].clone();
                    let result = match op {
                        "grants.list" => {
                            let entries = grants_inner.lock().unwrap().clone();
                            json!({
                                "revision": 1 + entries.len(),
                                "defaultPolicy": "allow_local",
                                "updatedAt": 2,
                                "grants": entries
                            })
                        }
                        "grants.set" => {
                            if let Some(actor) = params["actor"].as_str() {
                                actors_inner.lock().unwrap().push(actor.to_string());
                            }
                            let entry = json!({
                                "agentId": params["agentId"],
                                "target": params["target"],
                                "effect": params["effect"],
                                "updatedAt": 2,
                                "updatedBy": params["actor"],
                                "note": params["note"]
                            });
                            grants_inner.lock().unwrap().push(entry.clone());
                            json!({
                                "revision": 2,
                                "changed": true,
                                "entry": entry
                            })
                        }
                        other => panic!("unexpected hub IPC method {other}"),
                    };
                    let resp = json!({ "id": id, "ok": true, "result": result });
                    w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                    w.flush().await.unwrap();
                    line.clear();
                }
            });
        }
    });

    let worker = command_worker::spawn(state.clone());

    let probe = FakeProbe;
    let ipc_caller = Some(DaemonIpcCaller {
        name: Some("alpha-admin".into()),
        project: "default".into(),
        session_id: Some(admin.session_id.0.clone()),
        agent_id: Some(admin_agent_id.0.clone()),
        runtime_id: Some(admin.session_id.0.clone()),
        client_key: Some("ck_admin_managed".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    });
    let target_agent_id = target.agent_id.clone().expect("target agent_id").0;
    let make_grant_req = |id: &str| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: id.into(),
        token: TEST_IPC_TOKEN.into(),
        caller: ipc_caller.clone(),
        call: DaemonIpcCall::Command {
            command_id: id.into(),
            kind: "mcp_hub.grant".into(),
            params: json!({
                "agent": target_agent_id,
                "target": "demo",
            }),
            idempotency_key: None,
        },
    };
    let make_list_req = |id: &str| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: id.into(),
        token: TEST_IPC_TOKEN.into(),
        caller: ipc_caller.clone(),
        call: DaemonIpcCall::Command {
            command_id: id.into(),
            kind: "mcp_hub.list".into(),
            params: json!({}),
            idempotency_key: None,
        },
    };

    // 1. Bare clientKey WITHOUT Ed25519 keyProof MUST be refused under enforcement.
    let denied = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        make_grant_req("cmd-no-proof"),
        &PeerProvenance::UnixSocket {
            pid: Some(502),
            uid: Some(1000),
        },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        denied.error.as_ref().map(|e| e.code),
        Some(codes::UNAUTHORIZED),
        "bare clientKey without proof must be refused: {denied:?}"
    );

    // 2. Wrong signing key MUST be refused under enforcement.
    let bad_proof = sign_with_seed(
        &[0x99u8; 32],
        "cmd-bad-proof",
        TEST_BOOT_ID,
        "ck_admin_managed",
        now(),
    );
    let denied_bad = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        make_grant_req("cmd-bad-proof"),
        &PeerProvenance::UnixSocket {
            pid: Some(502),
            uid: Some(1000),
        },
        &probe,
        TEST_BOOT_ID,
        Some(&bad_proof),
    )
    .await;
    assert_eq!(
        denied_bad.error.as_ref().map(|e| e.code),
        Some(codes::UNAUTHORIZED),
        "wrong-key proof must be refused: {denied_bad:?}"
    );

    // 3. Valid detached Ed25519 proof on `mcp_hub.grant` executes through command_worker ->
    //    routing -> hub.sock `grants.set` and attributes the real admin agent (never "operator:...").
    let grant_proof = sign_from_key_file(
        &key_file,
        "cmd-grant-with-proof",
        TEST_BOOT_ID,
        "ck_admin_managed",
        now(),
    )
    .expect("sign grant proof from minted session key");
    let grant_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        make_grant_req("cmd-grant-with-proof"),
        &PeerProvenance::UnixSocket {
            pid: Some(502),
            uid: Some(1000),
        },
        &probe,
        TEST_BOOT_ID,
        Some(&grant_proof),
    )
    .await;
    assert!(
        grant_resp.error.is_none(),
        "valid signed mcp_hub.grant must succeed: {grant_resp:?}"
    );
    let grant_result = grant_resp.result.expect("grant result");
    assert_eq!(grant_result["changed"], json!(true));
    let expected_actor = format!("agent:default:alpha-admin:{}", admin_agent_id.0);
    assert_eq!(grant_result["entry"]["updatedBy"], json!(expected_actor));
    assert_eq!(
        recorded_actors.lock().unwrap().clone(),
        vec![expected_actor.clone()],
        "MCP grant audit actor must identify the admin agent, never operator"
    );

    // 4. Valid detached Ed25519 proof on `mcp_hub.list` executes through command_worker ->
    //    routing -> hub.sock `grants.list` and returns the grant just written.
    let list_proof = sign_from_key_file(
        &key_file,
        "cmd-list-with-proof",
        TEST_BOOT_ID,
        "ck_admin_managed",
        now(),
    )
    .expect("sign list proof from minted session key");
    let list_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        make_list_req("cmd-list-with-proof"),
        &PeerProvenance::UnixSocket {
            pid: Some(502),
            uid: Some(1000),
        },
        &probe,
        TEST_BOOT_ID,
        Some(&list_proof),
    )
    .await;
    assert!(
        list_resp.error.is_none(),
        "valid signed mcp_hub.list must succeed: {list_resp:?}"
    );
    let list_result = list_resp.result.expect("list result");
    let grants = list_result["grants"].as_array().expect("grants array");
    assert_eq!(grants.len(), 1, "expected persisted grant: {list_result}");
    assert_eq!(grants[0]["agentId"], json!(target_agent_id));
    assert_eq!(grants[0]["target"], json!("demo"));
    assert_eq!(grants[0]["updatedBy"], json!(expected_actor));

    worker.abort();
    hub_task.abort();
}
