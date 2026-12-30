//! Deep end-to-end dispatch test exercising EVERY signed `live.command` method listed by
//! `daemon_ipc::all_live_command_methods()` once with real valid parameters over a real daemon
//! Unix IPC socket, asserting `error.is_none()`, `ok == true`, real side effects, and exact
//! exhaustiveness against `all_live_command_methods()`.

#![cfg(unix)]

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as B64_STD;
use base64::Engine;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::hook_decisions::HookDecisionBroker;
use nexus::daemon::operator_proof::{
    canonical_target_digest, OperatorKeyAttestation, SignedOperatorProof,
};
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, MockAdapter, StreamEvent};
use nexus_common::config::Config;
use nexus_common::{now, NexusError};
use nexus_contracts::{
    ContractError, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, HarnessId,
    Kind, Locality, RpcError, SessionId, SteerCapability, Tier, TurnObservation,
    TurnState, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::scheduled_jobs::ScheduledJobs;
use nexus_store::repos::{Sessions, Threads};
use nexus_store::Store;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

fn generate_signing_key() -> SigningKey {
    let mut seed = [0_u8; 32];
    seed[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    SigningKey::from_bytes(&seed)
}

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

async fn send_ipc_query(
    sock_path: &Path,
    ipc_token: &str,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    let mut stream = UnixStream::connect(sock_path)
        .await
        .expect("connect to daemon IPC socket");
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: ipc_token.to_string(),
        request_id: format!("req-{}", uuid::Uuid::new_v4().simple()),
        caller,
        call: DaemonIpcCall::Query {
            method: method.to_string(),
            params,
        },
    };
    let bytes = serde_json::to_vec(&req).expect("serialize request");
    stream
        .write_u32(bytes.len() as u32)
        .await
        .expect("write len");
    stream.write_all(&bytes).await.expect("write body");
    stream.flush().await.expect("flush");

    let len = tokio::time::timeout(Duration::from_secs(15), stream.read_u32())
        .await
        .expect("read len timeout")
        .expect("read len") as usize;
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(15), stream.read_exact(&mut buf))
        .await
        .expect("read body timeout")
        .expect("read body");
    serde_json::from_slice(&buf).expect("parse DaemonIpcResponse")
}

async fn call_signed_live_command(
    sock: &Path,
    token: &str,
    key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    boot_id: &str,
    covered: &mut BTreeSet<String>,
    method: &str,
    params: Value,
) -> Value {
    let call_id = format!("call-deep-{}-{}", covered.len() + 1, method.replace('.', "-"));
    eprintln!("[deep-dispatch] #{}: {}", covered.len() + 1, method);
    let target = json!({
        "callId": call_id,
        "method": method,
        "params": params,
    });
    let mut proof = SignedOperatorProof {
        daemon_boot_id: boot_id.to_string(),
        action: "live.command".to_string(),
        target_digest: canonical_target_digest(&target),
        nonce: format!("nonce-{}", uuid::Uuid::new_v4().simple()),
        issued_at_ms: now(),
        attestation: attestation.clone(),
        sig: String::new(),
    };
    let sig = key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());

    let resp = send_ipc_query(
        sock,
        token,
        Some(local_operator_caller()),
        "live.command",
        json!({
            "callId": call_id,
            "method": method,
            "params": params,
            "operatorProof": serde_json::to_value(proof).unwrap(),
        }),
    )
    .await;
    assert!(
        resp.error.is_none(),
        "live.command '{method}' failed with error: {:?}",
        resp.error
    );
    let result = resp.result.expect("live.command result");
    assert_eq!(
        result["ok"], true,
        "live.command '{method}' returned non-ok outcome: {result}"
    );
    covered.insert(method.to_string());
    result
}

#[derive(Default)]
struct AdapterRecordings {
    acp_calls: Vec<(String, Value)>,
    interrupts: usize,
    compacts: usize,
}

struct DeepDispatchAdapter {
    inner: MockAdapter,
    recordings: Arc<Mutex<AdapterRecordings>>,
    native_id: Mutex<Option<String>>,
    turn_lock: Arc<tokio::sync::Mutex<()>>,
}

impl DeepDispatchAdapter {
    fn new(recordings: Arc<Mutex<AdapterRecordings>>) -> Self {
        Self {
            inner: MockAdapter::new(),
            recordings,
            native_id: Mutex::new(None),
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

#[async_trait]
impl Adapter for DeepDispatchAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        *self.native_id.lock().unwrap() = Some("native-deep-session".into());
        self.inner.open_session().await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        *self.native_id.lock().unwrap() = Some(resume_key.to_string());
        self.inner.resume(resume_key).await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        let _guard = self.turn_lock.clone().lock_owned().await;
        self.inner.inject(prompt).await
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        self.inner.stream_updates().await
    }

    async fn kill(&self) {
        self.inner.kill().await;
    }

    async fn acp_session_id(&self) -> Option<String> {
        self.native_id.lock().unwrap().clone()
    }

    fn steer_capability(&self) -> SteerCapability {
        SteerCapability::InterruptAndSend
    }

    fn observe_turn(&self) -> TurnObservation {
        TurnObservation {
            state: TurnState::VerifiedIdle,
            steer_capability: SteerCapability::InterruptAndSend,
            ..Default::default()
        }
    }

    fn is_turn_busy(&self) -> bool {
        self.turn_lock.try_lock().is_err()
    }

    fn try_lock_turn_for_teardown(&self) -> Option<Box<dyn std::any::Any + Send + Sync>> {
        self.turn_lock
            .clone()
            .try_lock_owned()
            .ok()
            .map(|guard| Box::new(guard) as Box<dyn std::any::Any + Send + Sync>)
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.recordings.lock().unwrap().interrupts += 1;
        Ok(())
    }

    async fn compact(&self) -> Result<(), AdapterInjectError> {
        self.recordings.lock().unwrap().compacts += 1;
        Ok(())
    }

    async fn acp_state(&self) -> Result<Value, ContractError> {
        Ok(json!({
            "backend": "acp",
            "revision": 1,
            "initialize": { "protocolVersion": 1 },
            "session": {
                "sessionId": "native-deep-session",
                "configOptions": [
                    { "id": "model", "name": "Model", "currentValue": "sonnet" },
                    { "id": "reasoning_effort", "name": "Effort", "currentValue": "medium" }
                ]
            },
            "methods": ["session/set_config_option", "session/cancel"]
        }))
    }

    async fn acp_call(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        self.recordings
            .lock()
            .unwrap()
            .acp_calls
            .push((method.to_string(), params.clone()));
        Ok(json!({ "ok": true, "method": method }))
    }
}

fn sha256_hex(path: &Path) -> String {
    let bytes = fs::read(path).expect("read file for sha256");
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    hex::encode(hasher.finalize())
}

fn write_executable(path: &Path, content: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dirs");
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).ok();
    }
    fs::write(path, content).expect("write executable");
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).expect("chmod executable");
}

fn install_standin_account_plugins(nexus_home: &Path) -> PathBuf {
    let plugins_dir = nexus_home.join("plugins");
    fs::create_dir_all(&plugins_dir).expect("create plugins dir");
    fs::set_permissions(&plugins_dir, fs::Permissions::from_mode(0o700)).expect("chmod plugins");

    let state_file = nexus_home.join("standin-accounts-state.json");
    let initial_state = json!({
        "accounts": {
            "acc_primary": {
                "id": "acc_primary",
                "harness": "claude",
                "label": "Primary Claude",
                "profileMode": "isolated",
                "expectedHandle": "operator@example.test",
                "proxyUrl": null,
                "status": "active",
                "signinHint": null,
                "configVersion": 1,
                "configDrifted": false,
                "authRevision": 1,
                "lastVerifiedAt": "2026-12-26T10:00:00.000Z",
                "sameLoginAs": [],
                "attachedIdentities": [],
                "usage": {
                    "windows": [{ "label": "5h", "weekly": false, "percentLeft": 85.0, "resetsAt": null }],
                    "observedAt": "2026-12-26T10:00:00.000Z",
                    "stale": false
                }
            },
            "acc_removable": {
                "id": "acc_removable",
                "harness": "codex",
                "label": "Spare Codex",
                "profileMode": "isolated",
                "expectedHandle": "spare@example.test",
                "proxyUrl": null,
                "status": "active",
                "signinHint": null,
                "configVersion": 1,
                "configDrifted": false,
                "authRevision": 1,
                "lastVerifiedAt": "2026-12-26T10:00:00.000Z",
                "sameLoginAs": [],
                "attachedIdentities": [],
                "usage": { "windows": [], "observedAt": null, "stale": false }
            }
        },
        "attachments": {},
        "aborted": []
    });
    fs::write(
        &state_file,
        serde_json::to_string_pretty(&initial_state).unwrap(),
    )
    .expect("write state file");

    let accounts_dir = plugins_dir.join("accounts");
    fs::create_dir_all(&accounts_dir).unwrap();
    fs::set_permissions(&accounts_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let accounts_bin = accounts_dir.join("bin").join("accounts-provider");
    let accounts_script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys

STATE_PATH = {state_path:?}

def load_state():
    with open(STATE_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def save_state(st):
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(st, f)

def fail(code, msg):
    sys.stdout.write(json.dumps({{"error": {{"code": code, "message": msg}}}}))
    sys.exit(1)

req = json.loads(sys.stdin.read())
method = req.get("method", "")
params = req.get("params") or {{}}
st = load_state()

if method == "accounts.rename":
    acc = st["accounts"].get(params["id"])
    acc["label"] = params["label"]
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.pause":
    acc = st["accounts"].get(params["id"])
    acc["status"] = "disabled"
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.resume":
    acc = st["accounts"].get(params["id"])
    acc["status"] = "active"
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.refreshUsage":
    acc = st["accounts"].get(params["id"])
    acc["usage"] = {{"windows": [{{"label": "5h", "weekly": False, "percentLeft": 70.0, "resetsAt": None}}], "observedAt": "2026-12-26T12:00:00.000Z", "stale": False}}
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.setProxy":
    acc = st["accounts"].get(params["id"])
    acc["proxyUrl"] = params.get("proxyUrl")
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.setOwnLogin":
    sys.stdout.write(json.dumps({{"result": {{"ok": True, "agentId": params["agentId"], "harness": params["harness"], "own": bool(params.get("own"))}}}}))
elif method == "accounts.remove":
    acc_id = params["id"]
    del st["accounts"][acc_id]
    save_state(st)
    sys.stdout.write(json.dumps({{"result": {{"removed": True, "folderRemoved": True, "keptAt": None}}}}))
elif method == "accounts.prepareLogin":
    harness = params["harness"]
    acc_id = params.get("accountId") or f"acc_login_{{harness}}"
    created = acc_id not in st["accounts"]
    if created:
        st["accounts"][acc_id] = {{
            "id": acc_id,
            "harness": harness,
            "label": params.get("label") or f"New {{harness}}",
            "profileMode": "isolated",
            "expectedHandle": None,
            "proxyUrl": params.get("proxyUrl"),
            "status": "pending_signin",
            "signinHint": None,
            "configVersion": 0,
            "configDrifted": False,
            "authRevision": 0,
            "lastVerifiedAt": None,
            "sameLoginAs": [],
            "attachedIdentities": [],
            "usage": {{"windows": [], "observedAt": None, "stale": False}}
        }}
        save_state(st)
    sys.stdout.write(json.dumps({{"result": {{
        "account": st["accounts"][acc_id],
        "created": created,
        "profileMode": "isolated",
        "envOverrides": {{}},
        "envUnset": [],
        "hostHome": os.environ.get("HOME", "/tmp")
    }}}}))
elif method == "accounts.abortPendingLogin":
    acc_id = params["id"]
    purged = acc_id in st["accounts"]
    if purged:
        del st["accounts"][acc_id]
    st["aborted"].append(acc_id)
    save_state(st)
    sys.stdout.write(json.dumps({{"result": {{"purged": purged}}}}))
else:
    fail(400, f"unsupported method {{method}}")
"#,
        state_path = state_file.to_string_lossy()
    );
    write_executable(&accounts_bin, &accounts_script);
    let accounts_sha = sha256_hex(&accounts_bin);

    let ident_dir = plugins_dir.join("identities");
    fs::create_dir_all(&ident_dir).unwrap();
    fs::set_permissions(&ident_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let ident_bin = ident_dir.join("bin").join("identities-carrier");
    let ident_script = format!(
        r#"#!/usr/bin/env python3
import json, sys

STATE_PATH = {state_path:?}

def load_state():
    with open(STATE_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def save_state(st):
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(st, f)

args = sys.argv[1:]
st = load_state()
cmd = args[0] if args else ""

if cmd == "attach-account":
    sep = args.index("--")
    agent_id, account_id = args[sep + 1], args[sep + 2]
    acc = st["accounts"][account_id]
    by_h = st["attachments"].setdefault(agent_id, {{}})
    by_h[acc["harness"]] = account_id
    save_state(st)
    sys.stdout.write(json.dumps({{"agentId": agent_id, "byHarness": by_h, "version": 2}}))
elif cmd == "detach-account":
    h_idx = args.index("--harness")
    harness = args[h_idx + 1]
    sep = args.index("--")
    agent_id = args[sep + 1]
    by_h = st["attachments"].setdefault(agent_id, {{}})
    by_h.pop(harness, None)
    save_state(st)
    sys.stdout.write(json.dumps({{"agentId": agent_id, "byHarness": by_h, "version": 3}}))
else:
    sys.stdout.write(json.dumps({{"error": {{"code": 400, "message": f"unknown cmd {{cmd}}"}}}}))
    sys.exit(1)
"#,
        state_path = state_file.to_string_lossy()
    );
    write_executable(&ident_bin, &ident_script);
    let ident_sha = sha256_hex(&ident_bin);

    let registry = json!({
        "schemaVersion": 1,
        "plugins": {
            "accounts": {
                "id": "accounts",
                "state": "enabled",
                "stateDir": nexus_home.join("accounts").to_string_lossy(),
                "installDir": accounts_dir.to_string_lossy(),
                "installedAt": 1700000000000_i64,
                "updatedAt": 1700000000000_i64,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "accounts",
                    "package": "standin-accounts",
                    "version": "0.1.0",
                    "cliSubcommand": "accounts",
                    "binary": "bin/accounts-provider",
                    "capabilities": ["accounts.provider"],
                    "files": { "bin/accounts-provider": accounts_sha },
                    "providerProtocol": { "accountsV1": { "command": ["provider-rpc"] } }
                }
            },
            "identities": {
                "id": "identities",
                "state": "enabled",
                "stateDir": nexus_home.join("identities").to_string_lossy(),
                "installDir": ident_dir.to_string_lossy(),
                "installedAt": 1700000000000_i64,
                "updatedAt": 1700000000000_i64,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "identities",
                    "package": "standin-identities",
                    "version": "0.1.0",
                    "cliSubcommand": "identities",
                    "binary": "bin/identities-carrier",
                    "capabilities": ["identities.carrier"],
                    "files": { "bin/identities-carrier": ident_sha }
                }
            }
        }
    });
    let registry_file = plugins_dir.join("registry.json");
    fs::write(
        &registry_file,
        serde_json::to_string_pretty(&registry).unwrap(),
    )
    .unwrap();
    fs::set_permissions(&registry_file, fs::Permissions::from_mode(0o600)).unwrap();

    // Fake vendor login CLI for accounts.login.start + accounts.login.cancel.
    let bin_dir = nexus_home.join("vendor-bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let fake_claude = bin_dir.join("claude");
    write_executable(
        &fake_claude,
        r#"#!/bin/sh
open -g "https://claude.ai/oauth/authorize?state=deep_ok&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback"
sleep 30
"#,
    );
    fake_claude
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_live_command_executes_with_real_parameters_through_real_dispatcher() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let cwd = dir.path().join("cwd");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&cwd).unwrap();

    let db_path = home.join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();

    let recordings = Arc::new(Mutex::new(AdapterRecordings::default()));
    let mut registry = AdapterRegistry::new();
    let rec_factory = recordings.clone();
    registry.register(
        &HarnessId::new("claude").unwrap(),
        Arc::new(move |_| Arc::new(DeepDispatchAdapter::new(rec_factory.clone()))),
    );

    let broker = HookDecisionBroker::open(&home).unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_pty_with_registry(store.clone(), &cfg, registry)
        .with_nexus_home(home.to_string_lossy().into_owned())
        .with_hook_decisions(broker.clone());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let boot_id = "boot-deep-dispatch-1";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), &home)
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    let key = generate_signing_key();
    let pub_b64 = B64_STD.encode(key.verifying_key().to_bytes());
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": pub_b64 }),
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {:?}", reg.error);
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    let mut covered: BTreeSet<String> = BTreeSet::new();

    // 1. agent.spawn (headless claude backed by DeepDispatchAdapter)
    let spawn_res = call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.spawn",
        json!({
            "kind": "claude",
            "name": "deep-worker",
            "cwd": cwd.to_string_lossy(),
            "headless": true
        }),
    )
    .await;
    let worker_sid = spawn_res["result"]["sessionId"]
        .as_str()
        .expect("spawn sessionId")
        .to_string();
    let worker_row = Sessions::new(&store)
        .find_by_session_id(&SessionId(worker_sid.clone()))
        .await
        .unwrap()
        .expect("spawned session row");
    let worker_aid = worker_row.agent_id.expect("spawned agent_id");

    // 2-6. Chat commands: chat.prompt, chat.send, chat.steer, chat.compact, chat.stop
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "chat.prompt",
        json!({
            "agentId": worker_aid,
            "expectedSessionId": worker_sid,
            "text": "hello deep prompt"
        }),
    )
    .await;

    let send_res = call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "chat.send",
        json!({
            "agentId": worker_aid,
            "expectedSessionId": worker_sid,
            "text": "hello deep send"
        }),
    )
    .await;
    assert_eq!(send_res["status"], "checking");

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "chat.steer",
        json!({
            "agentId": worker_aid,
            "expectedSessionId": worker_sid,
            "name": "deep-worker",
            "text": "redirect active turn"
        }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "chat.compact",
        json!({
            "agentId": worker_aid,
            "expectedSessionId": worker_sid
        }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "chat.stop",
        json!({
            "agentId": worker_aid,
            "expectedSessionId": worker_sid
        }),
    )
    .await;
    assert!(recordings.lock().unwrap().interrupts >= 1);

    // 7-8. agent.model and agent.effort
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.model",
        json!({
            "agentId": worker_aid,
            "expectedSessionId": worker_sid,
            "modelId": "opus"
        }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.effort",
        json!({
            "agentId": worker_aid,
            "expectedSessionId": worker_sid,
            "effort": "high"
        }),
    )
    .await;
    assert_eq!(recordings.lock().unwrap().acp_calls.len(), 2);

    // 9. question.answer against a real pending permission in HookDecisionBroker
    {
        let req_id = "perm-deep-1".to_string();
        let broker_bg = broker.clone();
        let aid_bg = worker_aid.clone();
        let sid_bg = worker_sid.clone();
        let req_id_bg = req_id.clone();
        let perm_task = tokio::spawn(async move {
            broker_bg
                .request_permission_for_agent(
                    &aid_bg,
                    nexus_harness_core::PermissionRequestRecord {
                        request_id: req_id_bg,
                        session_id: sid_bg.clone(),
                        runtime_id: sid_bg,
                        harness: "claude".into(),
                        mode: nexus_harness_core::HarnessMode::Headed,
                        tool_call_id: "interaction_deep_1".into(),
                        tool_title: Some("Run cargo test".into()),
                        raw_input: Some(json!({ "command": "cargo test" })),
                        options: vec![
                            nexus_harness_core::PermissionOptionSpec {
                                option_id: "allow_once".into(),
                                name: "Allow once".into(),
                                kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
                            },
                            nexus_harness_core::PermissionOptionSpec {
                                option_id: "reject_once".into(),
                                name: "Deny".into(),
                                kind: nexus_harness_core::PermissionOptionKindSpec::RejectOnce,
                            },
                        ],
                        deadline_ms: Some(15_000),
                    },
                    None,
                )
                .await
        });
        let mut saw_pending = false;
        for _ in 0..40 {
            let pending = send_ipc_query(
                &sock,
                &token,
                Some(local_operator_caller()),
                "questions.pending",
                json!({ "sessionId": worker_sid }),
            )
            .await;
            if pending
                .result
                .as_ref()
                .and_then(|v| v["items"].as_array())
                .is_some_and(|items| items.iter().any(|i| i["requestId"] == req_id))
            {
                saw_pending = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(saw_pending, "pending permission must appear in questions.pending");
        call_signed_live_command(
            &sock,
            &token,
            &key,
            &att,
            boot_id,
            &mut covered,
            "question.answer",
            json!({
                "sessionId": worker_sid,
                "requestId": req_id,
                "payload": {
                    "method": "session/request_permission",
                    "runtimeId": worker_sid,
                    "outcome": { "outcome": "selected", "optionId": "allow_once" }
                }
            }),
        )
        .await;
        perm_task.await.unwrap().expect("permission settled");
    }

    // 10-15. Threads + messaging + unread: thread.new, thread.metadata.set, thread.addMember,
    //        message.post, message.dm, unread.seen
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.new",
        json!({ "name": "deep-channel" }),
    )
    .await;
    assert!(Threads::new(&store)
        .find_any_by_name("deep-channel")
        .await
        .unwrap()
        .is_some());

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.metadata.set",
        json!({ "name": "deep-channel", "metadata": { "topic": "deep dispatch" } }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.addMember",
        json!({ "name": "deep-channel", "member": "deep-worker" }),
    )
    .await;

    let post_res = call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "message.post",
        json!({ "thread": "deep-channel", "body": "deep post body" }),
    )
    .await;
    let post_msg_id = post_res["result"]["messageId"]
        .as_str()
        .expect("message.post messageId")
        .to_string();

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "message.dm",
        json!({
            "agentId": worker_aid,
            "name": "deep-worker",
            "body": "deep dm body"
        }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "unread.seen",
        json!({
            "scope": "thread",
            "target": "deep-channel",
            "lastMessageId": post_msg_id
        }),
    )
    .await;

    // 16-21. Scheduled jobs: jobs.create, jobs.update, jobs.pause, jobs.resume, jobs.runNow, jobs.delete
    let job_res = call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "jobs.create",
        json!({
            "name": "Deep reminder",
            "target": "#deep-channel",
            "delivery": "quiet",
            "message": "deep ping",
            "scheduleKind": "interval",
            "intervalSecs": 3600
        }),
    )
    .await;
    let job_id = job_res["result"]["job"]["id"]
        .as_str()
        .expect("job id")
        .to_string();
    assert_eq!(ScheduledJobs::new(&store).list().await.unwrap().len(), 1);

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "jobs.update",
        json!({ "id": job_id, "message": "deep updated ping" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "jobs.pause",
        json!({ "id": job_id }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "jobs.resume",
        json!({ "id": job_id }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "jobs.runNow",
        json!({ "id": job_id }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "jobs.set_muted",
        json!({ "source": "ext-deep", "agentId": worker_aid, "enabled": false }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "jobs.delete",
        json!({ "id": job_id }),
    )
    .await;
    assert!(ScheduledJobs::new(&store).list().await.unwrap().is_empty());

    // 22-25. Remaining thread ops: removeMember, rename, archive, delete
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.removeMember",
        json!({ "name": "deep-channel", "member": "deep-worker" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.rename",
        json!({ "name": "deep-channel", "newName": "deep-channel-renamed" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.archive",
        json!({ "name": "deep-channel-renamed" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.new",
        json!({ "name": "deep-disposable" }),
    )
    .await;
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "thread.delete",
        json!({ "name": "deep-disposable" }),
    )
    .await;

    // 26-27. Topics: topic.subscribe, topic.unsubscribe
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "topic.subscribe",
        json!({ "topic": "deep.events" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "topic.unsubscribe",
        json!({ "topic": "deep.events" }),
    )
    .await;

    // 28-30. Agent memory settings: set, setAgent, deleteAgent
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "settings.agentMemory.set",
        json!({ "global": { "memoryHigh": "3G", "memoryMax": "4G" } }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "settings.agentMemory.setAgent",
        json!({
            "agentId": worker_aid,
            "mode": "custom",
            "memoryHigh": "1G",
            "memoryMax": "2G"
        }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "settings.agentMemory.deleteAgent",
        json!({ "agentId": worker_aid }),
    )
    .await;

    // 31-33. Agent lifecycle before installing accounts plugin: agent.stop, agent.resume, agent.restart
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.stop",
        json!({ "sessionId": worker_sid }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.resume",
        json!({ "sessionId": worker_sid }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.restart",
        json!({ "sessionId": worker_sid }),
    )
    .await;

    // 34-45. Install stand-in accounts & identities plugins and exercise all 12 accounts commands
    let fake_claude = install_standin_account_plugins(&home);
    // SAFETY: single-test integration binary; no sibling tests mutate env concurrently.
    unsafe {
        std::env::set_var("NEXUS_ACCOUNTS_CLAUDE_BIN", &fake_claude);
    }

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.rename",
        json!({ "id": "acc_primary", "label": "Primary Renamed" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.pause",
        json!({ "id": "acc_primary" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.resume",
        json!({ "id": "acc_primary" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.usage.refresh",
        json!({ "id": "acc_primary" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.refreshUsage",
        json!({ "id": "acc_primary" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.proxy.set",
        json!({ "id": "acc_primary", "proxyUrl": "http://127.0.0.1:8080" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.setProxy",
        json!({ "id": "acc_primary", "proxyUrl": null }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.attach",
        json!({ "agentId": worker_aid, "accountId": "acc_primary", "harness": "claude" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.detach",
        json!({ "agentId": worker_aid, "harness": "claude" }),
    )
    .await;

    let login_res = call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.login.start",
        json!({ "harness": "claude", "label": "Deep Login" }),
    )
    .await;
    let login_id = login_res["result"]["loginId"]
        .as_str()
        .expect("loginId")
        .to_string();

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.login.cancel",
        json!({ "loginId": login_id }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "accounts.remove",
        json!({ "id": "acc_removable", "revision": "rev-1" }),
    )
    .await;

    // 46-55. Newly exposed live commands: permissions.autoApprove.set, notification.mark_read,
    // metadata.set, owner.profile.update, admin.dlq.requeue, admin.dlq.purge, mcp_hub.*.
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "permissions.autoApprove.set",
        json!({ "agentId": worker_aid, "autoApprove": false }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "notification.mark_read",
        json!({ "ids": ["n_deep_1"] }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "metadata.set",
        json!({
            "entity": "agent",
            "id": worker_aid,
            "metadata": { "deepDispatchTag": "ok" },
        }),
    )
    .await;

    nexus_store::repos::Agents::new(&store)
        .create(nexus_store::repos::NewAgent {
            agent_id: "h_deep_owner".into(),
            project: "default".into(),
            name: Some("Deep Owner".into()),
            default_harness: None,
            role: Some("human".into()),
            tier: Some("admin".into()),
            owner: None,
        })
        .await
        .unwrap();
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "owner.profile.update",
        json!({ "email": "deep@example.test", "shareEmailWithPeers": false }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "admin.dlq.requeue",
        json!({ "for": "deep-worker" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "admin.dlq.purge",
        json!({ "for": "deep-worker", "yes": true }),
    )
    .await;

    // Seed a fake mcp.hub plugin + hub.sock so mcp_hub.{grant,revoke,reset,set_global} run end-to-end.
    let hub_install = home.join("plugins").join("mcp-hub-deep");
    let hub_bin_dir = hub_install.join("bin");
    std::fs::create_dir_all(&hub_bin_dir).unwrap();
    let hub_bin = hub_bin_dir.join("nexus-mcp-hub");
    let hub_bin_bytes = b"#!/bin/sh\nexit 0\n";
    std::fs::write(&hub_bin, hub_bin_bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&hub_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let hub_digest = format!("{:x}", Sha256::digest(hub_bin_bytes));
    let hub_state_dir = home.join("mcp-hub-deep-state");
    std::fs::create_dir_all(&hub_state_dir).unwrap();
    let hub_registry = json!({
        "schemaVersion": 1,
        "plugins": {
            "mcp-hub-deep": {
                "id": "mcp-hub-deep",
                "state": "enabled",
                "installDir": hub_install.display().to_string(),
                "stateDir": "mcp-hub-deep-state",
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "mcp-hub-deep",
                    "package": "@egregore/nexus-mcp-hub",
                    "version": "0.3.0",
                    "binary": "bin/nexus-mcp-hub",
                    "stateDir": "mcp-hub-deep-state",
                    "capabilities": ["mcp.hub"],
                    "files": { "bin/nexus-mcp-hub": hub_digest }
                }
            }
        }
    });
    std::fs::write(
        home.join("plugins").join("registry.json"),
        serde_json::to_string_pretty(&hub_registry).unwrap(),
    )
    .unwrap();
    let hub_sock = hub_state_dir.join("hub.sock");
    let hub_listener = tokio::net::UnixListener::bind(&hub_sock).unwrap();
    let _hub_srv = tokio::spawn(async move {
        use tokio::io::AsyncBufReadExt;
        while let Ok((stream, _)) = hub_listener.accept().await {
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = tokio::io::BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let req: Value = serde_json::from_str(&line).unwrap();
                    let id = req["id"].as_str().unwrap_or("1").to_string();
                    let method = req["method"].as_str().unwrap_or("");
                    let params = req["params"].clone();
                    let result = match method {
                        "grants.set" => json!({
                            "revision": 2,
                            "changed": true,
                            "entry": {
                                "agentId": params["agentId"],
                                "target": params["target"],
                                "effect": params["effect"],
                                "updatedAt": 1234,
                                "updatedBy": params["actor"],
                            }
                        }),
                        "grants.reset" => json!({ "revision": 3, "removedCount": 1 }),
                        "grants.set_global" => json!({
                            "revision": 4,
                            "changed": true,
                            "target": params["target"],
                            "effect": params["effect"],
                            "updatedAt": 1235,
                            "updatedBy": params["actor"],
                        }),
                        _ => json!({ "revision": 1 }),
                    };
                    let reply = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                    let _ = w.write_all(format!("{reply}\n").as_bytes()).await;
                    let _ = w.flush().await;
                }
            });
        }
    });

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "mcp_hub.grant",
        json!({ "agentId": worker_aid, "target": "demo_provider" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "mcp_hub.revoke",
        json!({ "agentId": worker_aid, "target": "demo_provider" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "mcp_hub.reset",
        json!({ "agentId": worker_aid }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "mcp_hub.set_global",
        json!({ "target": "demo_provider", "effect": "allow" }),
    )
    .await;

    // 56-57. Remaining agent teardown: agent.evict, agent.delete
    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.evict",
        json!({ "agentId": worker_aid, "name": "deep-worker" }),
    )
    .await;

    call_signed_live_command(
        &sock,
        &token,
        &key,
        &att,
        boot_id,
        &mut covered,
        "agent.delete",
        json!({
            "agentId": worker_aid,
            "name": "deep-worker",
            "confirm": true,
            "confirmName": "deep-worker"
        }),
    )
    .await;

    let expected: BTreeSet<String> = daemon_ipc::all_live_command_methods()
        .into_iter()
        .map(str::to_string)
        .collect();
    assert_eq!(
        covered, expected,
        "every live.command method must be exercised with real parameters"
    );

    ipc.shutdown().await;
}
