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
                                "note": params["note"],
                            }
                        }),
                        "grants.reset" => json!({ "revision": 3, "removedCount": 1 }),
                        "grants.set_global" => json!({
                            "revision": 4,
                            "changed": true,
                            "target": params["target"],
                            "enabled": params["enabled"],
                            "notifiedSessions": 0,
                        }),
                        _ => json!({ "revision": 1 }),
                    };
                    let reply = json!({ "id": id, "ok": true, "result": result });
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
        json!({ "agent": worker_aid, "target": "demo_provider" }),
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
        json!({ "agent": worker_aid, "target": "demo_provider" }),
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
        json!({ "agent": worker_aid }),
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
        json!({ "target": "demo_provider", "enabled": true }),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guarded_rename_survives_restart_before_worker_and_refuses_reused_name() {
    use nexus::daemon::command_worker;
    use nexus_contracts::ids::ThreadId;
    use nexus_store::repos::CommandIntents;

    async fn status(endpoint: &daemon_ipc::DaemonIpcEndpoint, call: &str) -> Value {
        let key = generate_signing_key();
        let register = send_ipc_query(
            &endpoint.path, &endpoint.token, Some(local_operator_caller()),
            "local.operator.proof.register",
            json!({"pubkey": B64_STD.encode(key.verifying_key().to_bytes())}),
        ).await;
        let mut proof = SignedOperatorProof {
            daemon_boot_id: endpoint.daemon_boot_id.clone(),
            action: "live.command.status".into(),
            target_digest: canonical_target_digest(&json!({"callId":call})),
            nonce: uuid::Uuid::new_v4().to_string(),
            issued_at_ms: now(),
            attestation: serde_json::from_value(register.result.unwrap()["attestation"].clone()).unwrap(),
            sig: String::new(),
        };
        proof.sig = B64_STD.encode(key.sign(&proof.signing_bytes()).to_bytes());
        let response = send_ipc_query(
            &endpoint.path, &endpoint.token, Some(local_operator_caller()),
            "live.command.status", json!({"callId":call, "operatorProof":proof}),
        ).await;
        assert!(response.error.is_none(), "{:?}", response.error);
        let result = response.result.unwrap();
        assert_eq!(result["found"], true, "{result}");
        let outcome = &result["outcome"];
        assert_eq!(outcome["callId"], call);
        assert_eq!(outcome["target"], "original");
        assert_eq!(outcome["generation"], "first");
        outcome.clone()
    }

    async fn frame(socket: &mut UnixStream) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut buf = vec![0; socket.read_u32().await.unwrap() as usize];
            socket.read_exact(&mut buf).await.unwrap();
            serde_json::from_slice(&buf).unwrap()
        }).await.unwrap()
    }

    let home = tempfile::tempdir().unwrap();
    let db = home.path().join("nexus.db").to_string_lossy().into_owned();
    let mut config = Config::default();
    config.db_path = db.clone();
    let store = Arc::new(nexus_store::daemon_store::DaemonStore::open(&db).await.unwrap().compatibility_store());
    let state = AppState::wire(store.clone(), &config)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let id = ThreadId("original".into());
    Threads::new(&store).create(&id, "before", "default", "operator").await.unwrap();
    let sibling = ThreadId("after".into());
    Threads::new(&store).create(&sibling, "different", "default", "operator").await.unwrap();
    Threads::new(&store).add_member(&sibling, "sibling-only").await.unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "first".into(), home.path()).unwrap();
    let node = std::process::Command::new("node")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../sdk/javascript"))
        .env("NEXUS_HOME", home.path())
        .args(["--input-type=module", "-e", r#"
            import { Thread } from './src/thread.mts';
            import { Nexus } from './src/connection.mjs';
            const binding = { ...await Nexus.connect(), observe: () => () => {}, current: () => true,
                signal: new AbortController().signal };
            const ids = [];
            for (const [threadId, name, next] of [['original','before','after'], ['original','before','wrong']]) {
                const thread = new Thread(binding, { threadId, name });
                const answer = await thread.rename(next);
                if (answer.state !== 'accepted') throw Error(JSON.stringify(answer));
                ids.push(answer.callId);
            }
            process.stdout.write(JSON.stringify(ids), () => process.exit(0));
        "#]).output().unwrap();
    assert!(node.status.success(), "{}", String::from_utf8_lossy(&node.stderr));
    let calls: Vec<String> = serde_json::from_slice(&node.stdout).unwrap();
    assert_eq!(calls.len(), 2);
    ipc.shutdown().await;
    drop(state);
    drop(store);

    let store = Arc::new(nexus_store::daemon_store::DaemonStore::open(&db).await.unwrap().compatibility_store());
    let state = AppState::wire(store.clone(), &config)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "second".into(), home.path()).unwrap();
    let mut socket = UnixStream::connect(&ipc.endpoint().path).await.unwrap();
    daemon_ipc::write_request_frame(&mut socket, &DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: ipc.endpoint().token.clone(),
        request_id: "subscribe".into(),
        caller: Some(local_operator_caller()),
        call: DaemonIpcCall::Query {
            method: "live.subscribe".into(),
            params: json!({"events":["live.thread", "command.done", "command.refused"]}),
        },
    }).await.unwrap();
    let ack = frame(&mut socket).await;
    assert!(ack["error"].is_null(), "{ack}");
    assert_eq!(frame(&mut socket).await["event"], "live.snapshot");
    let replacement = ThreadId("replacement".into());
    let threads = Threads::new(&store);
    for (call, event) in [(&calls[0], "command.done"), (&calls[1], "command.refused")] {
        // Both commands were valid at admission. Reuse the released name
        // after the first commit, before the worker claims the second.
        if event == "command.refused" {
            threads.create(&replacement, "before", "default", "operator").await.unwrap();
        }
        let row = CommandIntents::new(&store).get(&format!("object:{call}")).await.unwrap().unwrap();
        assert_eq!(status(ipc.endpoint(), call).await["status"], "running");
        assert_eq!(row.status, "pending");
        assert!(command_worker::process_next(&state).await.unwrap());
        if event == "command.done" {
            let lifecycle = frame(&mut socket).await;
            assert_eq!(lifecycle["event"], "live.thread", "{lifecycle}");
            assert_eq!(lifecycle["data"]["threadId"], "original");
            assert_eq!(lifecycle["data"]["name"], "after");
            assert_eq!(lifecycle["data"]["members"], json!([]));
        }
        let result = frame(&mut socket).await;
        assert_eq!(result["event"], event, "{result}");
        assert_eq!(result["data"]["callId"], call.as_str());
        assert_eq!(result["data"]["generation"], "first");
        assert_eq!(result["data"]["target"], id.0);
    }
    assert_eq!(threads.find_any_by_name("after").await.unwrap().unwrap().thread_id, id);
    assert_eq!(threads.find_any_by_name("before").await.unwrap().unwrap().thread_id, replacement);
    assert!(threads.find_any_by_name("wrong").await.unwrap().is_none());
    let routes = nexus_store::repos::RoutingThreads::new(&store);
    assert_eq!(routes.find_by_name("before").await.unwrap().unwrap().thread_id, replacement);
    assert!(routes.find_by_name("wrong").await.unwrap().is_none());
    drop(socket);
    ipc.shutdown().await;
    drop(state);
    drop(store);

    // A fresh client missed both terminal events. Resolve only by the original
    // call IDs after restarting, without submitting a second write.
    let store = Arc::new(nexus_store::daemon_store::DaemonStore::open(&db).await.unwrap().compatibility_store());
    let state = AppState::wire(store.clone(), &config)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "third".into(), home.path()).unwrap();
    let done = status(ipc.endpoint(), &calls[0]).await;
    assert_eq!(done["status"], "done");
    assert_eq!(done["ok"], true);
    assert_eq!(done.get("result"), Some(&Value::Null));
    let refused = status(ipc.endpoint(), &calls[1]).await;
    assert_eq!(refused["status"], "refused");
    assert_eq!(refused["ok"], false);
    assert!(refused["message"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(!command_worker::process_next(&state).await.unwrap());
    assert_eq!(Threads::new(&store).find_any_by_name("before").await.unwrap().unwrap().thread_id, replacement);
    ipc.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_socket_eof_drains_started_split_store_writes() {
    use nexus_store::repos::{scheduled_jobs::LiveCommandOutcomes, RoutingThreads};

    let home = tempfile::tempdir().unwrap();
    let mut config = Config::default();
    config.db_path = home.path().join("nexus.db").to_string_lossy().into_owned();
    let store = Arc::new(nexus_store::daemon_store::DaemonStore::open(&config.db_path)
        .await.unwrap().compatibility_store());
    let state = AppState::wire(store.clone(), &config)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc(state, "boot".into(), home.path()).unwrap();
    let endpoint = ipc.endpoint();
    let key = generate_signing_key();
    let registration = send_ipc_query(&endpoint.path, &endpoint.token, Some(local_operator_caller()),
        "local.operator.proof.register", json!({"pubkey": B64_STD.encode(key.verifying_key().to_bytes())})).await;
    let attestation = serde_json::from_value(registration.result.unwrap()["attestation"].clone()).unwrap();
    let mut target = json!({"callId":"create", "method":"thread.new", "params":{"name":"channel"}});
    let mut proof = SignedOperatorProof {
        daemon_boot_id: "boot".into(), action: "live.command".into(),
        target_digest: canonical_target_digest(&target), nonce: uuid::Uuid::new_v4().to_string(),
        issued_at_ms: now(), attestation, sig: String::new(),
    };
    proof.sig = B64_STD.encode(key.sign(&proof.signing_bytes()).to_bytes());
    target["operatorProof"] = json!(proof);
    let bytes = serde_json::to_vec(&json!({
        "version":DAEMON_IPC_PROTOCOL_VERSION, "token":endpoint.token, "requestId":"one",
        "persistent":true, "call":{"mode":"query","method":"live.command","params":target}
    })).unwrap();
    let fence = store.write_lock().lock_owned().await;
    let mut stream = UnixStream::connect(&endpoint.path).await.unwrap();
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    // EOF follows a complete frame. No client remains to acknowledge or replay the order.
    drop(stream);
    drop(fence);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(row) = LiveCommandOutcomes::new(&store).get("create").await.unwrap() {
                let outcome: Value = serde_json::from_str(&row.outcome_json).unwrap();
                if outcome["status"] == "done" { break; }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("command did not finish after disconnect");
    let thread = Threads::new(&store).find_any_by_name("channel").await.unwrap().unwrap();
    let route = RoutingThreads::new(&store).find_by_name("channel").await.unwrap().unwrap();
    assert_eq!(thread.thread_id, route.thread_id);
    ipc.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_socket_rechecks_managed_scope_between_groups() {
    use nexus::operator_provenance::{OsProcessProvenanceProbe, ProcessProvenanceProbe, ProcessSnapshot};
    use nexus_store::repos::CommandIntents;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Peer(AtomicBool, AtomicBool);
    impl ProcessProvenanceProbe for Peer {
        fn current_euid(&self) -> Option<u32> { OsProcessProvenanceProbe.current_euid() }
        fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
            let managed = self.0.load(Ordering::SeqCst);
            if self.1.swap(false, Ordering::SeqCst) {
                self.0.store(true, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(12));
            }
            Ok(ProcessSnapshot {
                pid, ppid: None, comm: Some("node".into()), cmdline: vec!["node".into()],
                cgroup_text: managed.then(|| "0::/user.slice/nexus-pty-worker.scope\n".into()),
            })
        }
    }
    let home = tempfile::tempdir().unwrap();
    let mut config = Config::default();
    config.db_path = home.path().join("nexus.db").to_string_lossy().into_owned();
    let store = Arc::new(nexus_store::daemon_store::DaemonStore::open(&config.db_path)
        .await.unwrap().compatibility_store());
    let state = AppState::wire(store.clone(), &config)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let peer = Arc::new(Peer(AtomicBool::new(false), AtomicBool::new(false)));
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(state, "boot".into(), home.path(), peer.clone()).unwrap();
    let endpoint = ipc.endpoint();
    let key = generate_signing_key();
    let reg = send_ipc_query(&endpoint.path, &endpoint.token, None, "local.operator.proof.register",
        json!({"pubkey": B64_STD.encode(key.verifying_key().to_bytes())})).await;
    let att: OperatorKeyAttestation = serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();
    let mut stream = UnixStream::connect(&endpoint.path).await.unwrap();
    let frame = |id: &str| {
        let call = if id == "duplicate" { "first" } else { id };
        let mut target = json!({"callId":call, "method":"thread.rename",
            "params":{"expectedThreadId":"channel", "name":"before", "newName":"after"}});
        let mut proof = SignedOperatorProof {
            daemon_boot_id: "boot".into(), action: "live.command".into(),
            target_digest: canonical_target_digest(&target), nonce: uuid::Uuid::new_v4().to_string(),
            issued_at_ms: now(), attestation: att.clone(), sig: String::new(),
        };
        proof.sig = B64_STD.encode(key.sign(&proof.signing_bytes()).to_bytes());
        target["operatorProof"] = json!(proof);
        if id == "invalid" { target["params"]["name"] = json!("changed"); }
        let bytes = serde_json::to_vec(&json!({
            "version":DAEMON_IPC_PROTOCOL_VERSION, "token":endpoint.token, "requestId":id,
            "persistent":true, "call":{"mode":"query","method":"live.command","params":target}
        })).unwrap();
        [(bytes.len() as u32).to_be_bytes().as_slice(), &bytes].concat()
    };
    for (id, tail) in [("malformed", vec![0, 0, 0, 1, b'{']), ("envelope", {
        let mut invalid = frame("wrong");
        let mut body: Value = serde_json::from_slice(&invalid[4..]).unwrap();
        body["persistent"] = json!(false);
        let bytes = serde_json::to_vec(&body).unwrap();
        invalid.clear();
        invalid.extend((bytes.len() as u32).to_be_bytes());
        invalid.extend(bytes);
        invalid
    })] {
        stream.write_all(&frame(&format!("warm-{id}"))).await.unwrap();
        assert!(daemon_ipc::read_response_frame(&mut stream).await.unwrap().error.is_none());
        stream.write_all(&[frame(id), tail].concat()).await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(5), daemon_ipc::read_response_frame(&mut stream))
            .await.unwrap().unwrap();
        assert_eq!(reply.request_id, id);
        assert_eq!(reply.result.unwrap()["accepted"], true);
        assert!(CommandIntents::new(&store).get(&format!("object:{id}")).await.unwrap().is_some());
        assert!(daemon_ipc::read_response_frame(&mut stream).await.is_err());
        stream = UnixStream::connect(&endpoint.path).await.unwrap();
    }
    // Warm the framed reader, then deliver a mixed group in a single socket write.
    stream.write_all(&frame("warm")).await.unwrap();
    assert_eq!(daemon_ipc::read_response_frame(&mut stream).await.unwrap().result.unwrap()["accepted"], true);
    let mixed = ["first", "duplicate", "invalid", "last"];
    stream.write_all(&mixed.map(frame).concat()).await.unwrap();
    let mut seen = std::collections::HashSet::new();
    for _ in mixed {
        let reply = tokio::time::timeout(Duration::from_secs(5), daemon_ipc::read_response_frame(&mut stream))
            .await.unwrap().unwrap();
        let id = reply.request_id.as_str();
        assert!(mixed.contains(&id) && seen.insert(id.to_owned()));
        match id {
            "duplicate" => assert_eq!(reply.error.unwrap().code, nexus_contracts::codes::CONFLICT),
            "invalid" => assert!(reply.error.is_some()),
            _ => assert_eq!(reply.result.unwrap()["accepted"], true),
        }
        assert_eq!(CommandIntents::new(&store).get(&format!("object:{id}")).await.unwrap().is_some(),
            matches!(id, "first" | "last"));
    }
    store.identity_conn().execute_batch("CREATE TRIGGER refuse_order BEFORE INSERT ON command_intents
        WHEN new.command_id = 'object:blocked' BEGIN SELECT RAISE(ABORT, 'offline'); END;").await.unwrap();
    stream.write_all(&frame("blocked")).await.unwrap();
    let refused = daemon_ipc::read_response_frame(&mut stream).await.unwrap();
    assert_eq!(refused.error.unwrap().code, nexus_contracts::codes::INTERNAL_ERROR);
    assert!(CommandIntents::new(&store).get("object:blocked").await.unwrap().is_none());
    for id in ["allowed", "revoked", "slow", "buffered", "unavailable"] {
        match id {
            "slow" => {
                peer.0.store(false, Ordering::SeqCst);
                peer.1.store(true, Ordering::SeqCst);
                stream.write_all(&[frame(id), frame("buffered")].concat()).await.unwrap();
            }
            "buffered" => {} // Already queued when the preceding OS snapshot expired.
            _ => {
                peer.0.store(id == "revoked", Ordering::SeqCst);
                if id == "unavailable" {
                    store.identity_conn().execute("ALTER TABLE agent_runtimes RENAME TO unavailable", ()).await.unwrap();
                }
                stream.write_all(&frame(id)).await.unwrap();
            }
        }
        let reply = tokio::time::timeout(Duration::from_secs(5), daemon_ipc::read_response_frame(&mut stream))
            .await.unwrap().unwrap();
        assert_eq!(reply.request_id, id);
        let allowed = matches!(id, "allowed" | "slow");
        if id == "unavailable" {
            assert_eq!(reply.error.unwrap().code, nexus_contracts::codes::FORBIDDEN);
        } else if !allowed {
            assert_eq!(reply.error.unwrap().code, nexus_contracts::codes::UNAUTHORIZED);
        } else {
            assert_eq!(reply.result.unwrap()["accepted"], true);
        }
        assert_eq!(CommandIntents::new(&store).get(&format!("object:{id}")).await.unwrap().is_some(), allowed);
    }
    drop(stream);
    ipc.shutdown().await;
}
