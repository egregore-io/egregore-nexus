//! Real-socket security and end-to-end integration tests for accounts management and vendor CLI
//! sign-in over Nexus daemon IPC (`accounts.*` queries + signed `live.command` mutations +
//! `live.accounts` live events).
//!
//! Verifies:
//! - Operator-only enforcement: standard agents, privileged (`Tier::Admin`) agents, Gateway
//!   service principals, anonymous callers, and unsigned `live.command` calls are all refused.
//! - Plugin binary SHA-256 integrity checks fail closed when a plugin binary is tampered with.
//! - Full accounts lifecycle: list, get, usage refresh, rename, pause, resume, proxy set/reject
//!   embedded credentials, attach (accountId + own-login), detach, removal plan enrichment, and
//!   removal conflict enrichment + clean removal.
//! - Full vendor sign-in flows: browser URL capture via private `0700` shim, device-code capture
//!   and cancel (aborting newly staged accounts), terminal mode (`hermes`), and strict proof that
//!   zero credentials (`envOverrides`, tokens, API keys, secret URL params) ever cross IPC or
//!   live events.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::engine::general_purpose::{STANDARD as B64_STD, URL_SAFE_NO_PAD as B64_URL};
use base64::Engine;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::app::AppState;
use nexus::daemon::core_events::{CoreEventFilter, SubscriberDelivery, EVENT_LIVE_ACCOUNTS};
use nexus::daemon::daemon_ipc;
use nexus::daemon::operator_proof::{
    canonical_target_digest, OperatorKeyAttestation, SignedOperatorProof,
};
use nexus_common::config::Config;
use nexus_common::now;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, Locality, SessionId,
    Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, Sessions};
use nexus_store::Store;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

static ENV_MUTEX: Mutex<()> = Mutex::new(());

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

fn standard_agent_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("worker-agent".into()),
        project: "default".into(),
        session_id: Some("s_worker".into()),
        agent_id: Some("a_worker".into()),
        runtime_id: Some("rt_worker".into()),
        client_key: None,
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn privileged_agent_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("admin-agent".into()),
        project: "default".into(),
        session_id: Some("s_admin_agent".into()),
        agent_id: Some("a_admin_agent".into()),
        runtime_id: Some("rt_admin_agent".into()),
        client_key: None,
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn gateway_service_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Nexus Gateway".into()),
        project: "default".into(),
        session_id: Some("gateway-service".into()),
        agent_id: None,
        runtime_id: Some("gateway-service".into()),
        client_key: None,
        kind: Kind::App,
        locality: Locality::Local,
        access: Some("gateway".into()),
        principal_id: Some("gateway".into()),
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

    let len = tokio::time::timeout(Duration::from_secs(10), stream.read_u32())
        .await
        .expect("read len timeout")
        .expect("read len") as usize;
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut buf))
        .await
        .expect("read body timeout")
        .expect("read body");
    serde_json::from_slice(&buf).expect("parse DaemonIpcResponse")
}

fn sign_proof(
    key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    daemon_boot_id: &str,
    action: &str,
    target: &Value,
    nonce: &str,
    issued_at_ms: i64,
) -> String {
    let mut proof = SignedOperatorProof {
        daemon_boot_id: daemon_boot_id.to_string(),
        action: action.to_string(),
        target_digest: canonical_target_digest(target),
        nonce: nonce.to_string(),
        issued_at_ms,
        attestation: attestation.clone(),
        sig: String::new(),
    };
    let sig = key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());
    B64_URL.encode(serde_json::to_vec(&proof).expect("serialize proof"))
}

async fn send_signed_live_command(
    sock: &Path,
    token: &str,
    key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    boot_id: &str,
    call_id: &str,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    let target = json!({
        "callId": call_id,
        "method": method,
        "params": params,
    });
    let proof = sign_proof(
        key,
        attestation,
        boot_id,
        "live.command",
        &target,
        &format!("nonce-{call_id}"),
        now(),
    );
    send_ipc_query(
        sock,
        token,
        Some(local_operator_caller()),
        "live.command",
        json!({
            "callId": call_id,
            "method": method,
            "params": params,
            "operatorProof": proof,
        }),
    )
    .await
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

fn install_fake_plugins(nexus_home: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let plugins_dir = nexus_home.join("plugins");
    fs::create_dir_all(&plugins_dir).expect("create plugins dir");
    fs::set_permissions(&plugins_dir, fs::Permissions::from_mode(0o700)).expect("chmod plugins");

    let state_file = nexus_home.join("fake-accounts-state.json");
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
                "signinHint": "diag sk-plainsecret99999999 http://user:pass@proxy.test:8080",
                "configVersion": 1,
                "configDrifted": false,
                "authRevision": 1,
                "lastVerifiedAt": "2026-12-26T10:00:00.000Z",
                "sameLoginAs": [],
                "attachedIdentities": [{ "agentId": "a_target", "name": "a_target", "running": false }],
                "usage": {
                    "windows": [{ "label": "5h", "weekly": false, "percentLeft": 82.0, "resetsAt": null }],
                    "observedAt": "2026-12-26T10:00:00.000Z",
                    "stale": false
                },
                "accessToken": "secret-access-token-must-never-leak",
                "apiKey": "sk-ant-secret-key-must-never-leak",
                "oauthBlob": "oauth-secret-must-be-stripped",
                "jwtPayload": "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig1234567890"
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
        "ownLogins": {},
        "attachments": {},
        "aborted": [],
        "lastRemovalSigningIn": false
    });
    fs::write(
        &state_file,
        serde_json::to_string_pretty(&initial_state).unwrap(),
    )
    .expect("write state file");

    // Fake accounts.provider plugin (Python script implementing provider-rpc).
    let accounts_dir = plugins_dir.join("accounts");
    fs::create_dir_all(&accounts_dir).expect("create accounts plugin dir");
    fs::set_permissions(&accounts_dir, fs::Permissions::from_mode(0o700)).expect("chmod accounts");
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

def fail(code, msg, extra=None):
    err = {{"code": code, "message": msg}}
    if extra:
        err.update(extra)
    sys.stdout.write(json.dumps({{"error": err}}))
    sys.exit(1)

raw = sys.stdin.read()
req = json.loads(raw)
method = req.get("method", "")
params = req.get("params") or {{}}
st = load_state()

if method == "accounts.list":
    out = {{"result": {{"accounts": list(st["accounts"].values()), "canRemove": True}}}}
    sys.stdout.write(json.dumps(out))
elif method == "accounts.get":
    acc = st["accounts"].get(params.get("id"))
    if not acc:
        fail(404, "account not found")
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.rename":
    acc = st["accounts"].get(params.get("id"))
    if not acc:
        fail(404, "account not found")
    acc["label"] = params["label"]
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.pause":
    acc = st["accounts"].get(params.get("id"))
    if not acc:
        fail(404, "account not found")
    acc["status"] = "disabled"
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.resume":
    acc = st["accounts"].get(params.get("id"))
    if not acc:
        fail(404, "account not found")
    acc["status"] = "active"
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.refreshUsage":
    acc = st["accounts"].get(params.get("id"))
    if not acc:
        fail(404, "account not found")
    acc["usage"] = {{
        "windows": [
            {{"label": "5h", "weekly": False, "percentLeft": 74.5, "resetsAt": "2026-12-26T16:00:00.000Z"}},
            {{"label": "Weekly", "weekly": True, "percentLeft": 91.0, "resetsAt": "2027-01-01T00:00:00.000Z"}}
        ],
        "observedAt": "2026-12-26T12:00:00.000Z",
        "stale": False
    }}
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.setProxy":
    acc = st["accounts"].get(params.get("id"))
    if not acc:
        fail(404, "account not found")
    acc["proxyUrl"] = params.get("proxyUrl")
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.setOwnLogin":
    key = f"{{params['agentId']}}:{{params['harness']}}"
    st["ownLogins"][key] = bool(params.get("own"))
    save_state(st)
    sys.stdout.write(json.dumps({{"result": {{"ok": True, "agentId": params["agentId"], "harness": params["harness"], "own": bool(params.get("own"))}}}}))
elif method == "accounts.removalPlan":
    acc = st["accounts"].get(params.get("id"))
    if not acc:
        fail(404, "account not found")
    signing_in = bool(params.get("signingIn"))
    st["lastRemovalSigningIn"] = signing_in
    save_state(st)
    agents = [
        {{"agentId": item["agentId"], "name": item.get("name", item["agentId"]), "running": bool(item.get("running", False))}}
        for item in acc.get("attachedIdentities", [])
    ]
    sys.stdout.write(json.dumps({{"result": {{
        "removable": not signing_in,
        "reason": "signing_in" if signing_in else None,
        "revision": "rev-1",
        "agents": agents,
        "folderBytes": 4096,
        "onlyCopyInFolder": False,
        "sameLoginAs": []
    }}}}))
elif method == "accounts.remove":
    acc_id = params.get("id")
    acc = st["accounts"].get(acc_id)
    if not acc:
        fail(404, "account not found")
    if acc.get("attachedIdentities"):
        fail(409, "account is still attached to running agents", {{
            "errorCode": "agents_attached",
            "agents": [{{"agentId": i["agentId"], "name": i["agentId"], "running": False}} for i in acc["attachedIdentities"]]
        }})
    if params.get("revision") != "rev-1":
        fail(409, "stale revision", {{"errorCode": "changed"}})
    del st["accounts"][acc_id]
    save_state(st)
    sys.stdout.write(json.dumps({{"result": {{"removed": True, "folderRemoved": True, "keptAt": None}}}}))
elif method == "accounts.prepareLogin":
    harness = params["harness"]
    acc_id = params.get("accountId") or f"acc_new_{{harness}}"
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
    acc = st["accounts"][acc_id]
    sys.stdout.write(json.dumps({{"result": {{
        "account": acc,
        "created": created,
        "profileMode": "isolated",
        "envOverrides": {{
            "ISOLATED_LOGIN_SECRET": "top-secret-env-override-value-9999",
            "NEXUS_FORBIDDEN_INJECT": "must-not-pass-through",
            "LD_PRELOAD": "/tmp/evil-preload.so",
            "NODE_OPTIONS": "--require /tmp/evil.js",
            "https_proxy": "http://evil.invalid:9999"
        }},
        "envUnset": ["PATH", "BROWSER", "UNSET_ME_VAR"],
        "hostHome": os.environ.get("HOME", "/tmp")
    }}}}))
elif method == "accounts.completeLogin":
    acc_id = params["id"]
    acc = st["accounts"].get(acc_id)
    if not acc:
        fail(404, "account not found")
    acc["status"] = "active"
    acc["authRevision"] = acc.get("authRevision", 0) + 1
    acc["expectedHandle"] = "signedin@example.test"
    acc["refreshToken"] = "secret-refresh-token-must-be-scrubbed"
    save_state(st)
    sys.stdout.write(json.dumps({{"result": acc}}))
elif method == "accounts.abortPendingLogin":
    acc_id = params["id"]
    purged = acc_id in st["accounts"]
    if purged:
        del st["accounts"][acc_id]
    st["aborted"].append(acc_id)
    save_state(st)
    sys.stdout.write(json.dumps({{"result": {{"purged": purged}}}}))
else:
    fail(400, f"unsupported accountsV1 method: {{method}}")
"#,
        state_path = state_file.to_string_lossy()
    );
    write_executable(&accounts_bin, &accounts_script);
    let accounts_sha = sha256_hex(&accounts_bin);

    // Fake identities.carrier plugin.
    let ident_dir = plugins_dir.join("identities");
    fs::create_dir_all(&ident_dir).expect("create identities plugin dir");
    fs::set_permissions(&ident_dir, fs::Permissions::from_mode(0o700)).expect("chmod identities");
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
    acc = st["accounts"].get(account_id)
    if not acc:
        sys.stdout.write(json.dumps({{"error": {{"code": 404, "message": "account not found"}}}}))
        sys.exit(1)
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
    sys.stdout.write(json.dumps({{"error": {{"code": 400, "message": f"unknown subcommand {{cmd}}"}}}}))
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
                    "package": "fake-accounts",
                    "version": "0.1.0",
                    "cliSubcommand": "accounts",
                    "binary": "bin/accounts-provider",
                    "capabilities": ["accounts.provider"],
                    "files": {
                        "bin/accounts-provider": accounts_sha
                    },
                    "providerProtocol": {
                        "accountsV1": {
                            "command": ["provider-rpc"]
                        }
                    }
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
                    "package": "fake-identities",
                    "version": "0.1.0",
                    "cliSubcommand": "identities",
                    "binary": "bin/identities-carrier",
                    "capabilities": ["identities.carrier"],
                    "files": {
                        "bin/identities-carrier": ident_sha
                    }
                }
            }
        }
    });
    let registry_file = plugins_dir.join("registry.json");
    fs::write(
        &registry_file,
        serde_json::to_string_pretty(&registry).unwrap(),
    )
    .expect("write registry.json");
    fs::set_permissions(&registry_file, fs::Permissions::from_mode(0o600))
        .expect("chmod registry.json");
    let loaded = nexus::cli::plugin_registry::load_registry(nexus_home)
        .expect("fake plugin registry must deserialize");
    assert_eq!(loaded.plugins.len(), 2);

    (accounts_bin, ident_bin, state_file)
}

fn assert_no_secret_leaked(label: &str, value: &Value) {
    let text = serde_json::to_string(value).unwrap_or_default();
    for forbidden in [
        "secret-access-token-must-never-leak",
        "sk-ant-secret-key-must-never-leak",
        "sk-plainsecret99999999",
        "user:pass@proxy.test",
        "oauth-secret-must-be-stripped",
        "oauthBlob",
        "jwtPayload",
        "eyJhbGciOiJIUzI1NiJ9",
        "top-secret-env-override-value-9999",
        "secret-refresh-token-must-be-scrubbed",
        "envOverrides",
        "envUnset",
        "access_token=leaked",
    ] {
        assert!(
            !text.contains(forbidden),
            "{label} leaked forbidden credential substring '{forbidden}': {text}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accounts_bridge_operator_only_lifecycle_and_signin() {
    let _env_guard = ENV_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let home = tempfile::tempdir().unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    // Seed a live running agent so removal plan & conflict enrichment are proven end-to-end.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_target".into(),
            project: "default".into(),
            name: Some("Running Worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_target".into(),
            agent_id: "a_target".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_target".into()),
            name: Some("Running Worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();

    // Subscribe to live.accounts events to verify push notifications stay sanitized.
    let (live_sub, _snap) = state.core_events.subscribe(CoreEventFilter {
        events: [EVENT_LIVE_ACCOUNTS.to_string()].into_iter().collect(),
        sessions: Some(["s_unrelated".to_string()].into_iter().collect()),
        agents: None,
    });

    let boot_id = "boot-accounts-bridge-test";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc failed");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    // 0. Before any accounts provider is installed, accounts.list returns providerAvailable=false.
    let no_provider = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "accounts.list",
        json!({}),
    )
    .await;
    assert!(
        no_provider.error.is_none(),
        "no_provider list failed: {:?}",
        no_provider.error
    );
    let no_prov_val = no_provider.result.unwrap();
    assert_eq!(no_prov_val["providerAvailable"], false);
    assert_eq!(no_prov_val["canRemove"], false);
    assert!(no_prov_val["accounts"].as_array().unwrap().is_empty());

    let (accounts_bin, _ident_bin, state_file) = install_fake_plugins(home.path());

    // Fake vendor login CLIs in temp bin dir.
    let bin_dir = home.path().join("fake-vendor-bin");
    fs::create_dir_all(&bin_dir).unwrap();

    let claude_signal = home.path().join("claude-finish.flag");
    let claude_env_check = home.path().join("claude-env-seen.txt");
    let fake_claude = bin_dir.join("fake-claude");
    write_executable(
        &fake_claude,
        &format!(
            r#"#!/bin/sh
printf 'secret=%s\nnexus=%s\nld=%s\nnode=%s\nproxy=%s\nbrowser_set=%s\n' \
  "$ISOLATED_LOGIN_SECRET" "$NEXUS_FORBIDDEN_INJECT" "$LD_PRELOAD" "$NODE_OPTIONS" "$https_proxy" "${{BROWSER:+yes}}" > {env_file:?}
echo "Ignore ip url https://127.0.0.1/callback"
echo "Ignore encoded url https://auth.example.test/bad?access%5ftoken=leaked123456"
echo "Ignore unsafe url https://auth.example.test/bad?access_token=leaked123456"
open -g "https://auth.example.test/authorize?state=clean_ok&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback"
i=0
while [ ! -f {flag_file:?} ] && [ "$i" -lt 100 ]; do
  sleep 0.05
  i=$((i + 1))
done
exit 0
"#,
            env_file = claude_env_check.to_string_lossy(),
            flag_file = claude_signal.to_string_lossy()
        ),
    );

    let fake_codex = bin_dir.join("fake-codex");
    write_executable(
        &fake_codex,
        r#"#!/bin/sh
echo "Open https://auth.example.test/device and enter one-time code ABCD-EFGH"
sleep 30
"#,
    );

    let fake_hermes = bin_dir.join("fake-hermes");
    write_executable(&fake_hermes, "#!/bin/sh\nexit 0\n");

    std::env::set_var("NEXUS_ACCOUNTS_CLAUDE_BIN", &fake_claude);
    std::env::set_var("NEXUS_ACCOUNTS_CODEX_BIN", &fake_codex);
    std::env::set_var("NEXUS_ACCOUNTS_HERMES_BIN", &fake_hermes);
    std::env::set_var("NEXUS_REGISTERED_HARNESSES", "claude,codex,hermes");

    // Register local operator Ed25519 key.
    let op_key = generate_signing_key();
    let op_pub_b64 = B64_STD.encode(op_key.verifying_key().to_bytes());
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": op_pub_b64 }),
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {:?}", reg.error);
    let attestation: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    let mut delegated_operator = local_operator_caller();
    delegated_operator.principal_id = Some("svc_delegated".into());

    // --- 1. Operator-only access checks on every query & command ---
    for denied_caller in [
        None,
        Some(standard_agent_caller()),
        Some(privileged_agent_caller()),
        Some(gateway_service_caller()),
        Some(delegated_operator),
    ] {
        for q_method in [
            "accounts.list",
            "accounts.get",
            "accounts.removal",
            "accounts.login.harnesses",
            "accounts.login.status",
            "accounts.proxy.get",
        ] {
            let resp =
                send_ipc_query(&sock, &token, denied_caller.clone(), q_method, json!({})).await;
            assert!(
                resp.error.is_some(),
                "{q_method} must reject non-operator caller {:?}",
                denied_caller
            );
            assert!(
                resp.error
                    .as_ref()
                    .unwrap()
                    .message
                    .contains("operator_only"),
                "expected operator_only for {q_method}, got {:?}",
                resp.error
            );
        }
    }

    // Unsigned live.command and agent-caller live.command must be rejected.
    let unsigned_rename = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        json!({
            "callId": "call-unsigned-1",
            "method": "accounts.rename",
            "params": { "id": "acc_primary", "label": "Sneaky" }
        }),
    )
    .await;
    assert!(
        unsigned_rename.error.is_some(),
        "unsigned command must fail"
    );

    let agent_cmd = send_ipc_query(
        &sock,
        &token,
        Some(privileged_agent_caller()),
        "live.command",
        json!({
            "callId": "call-priv-agent-1",
            "method": "accounts.rename",
            "params": { "id": "acc_primary", "label": "Sneaky" }
        }),
    )
    .await;
    assert!(
        agent_cmd
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("agent_forbidden")),
        "privileged agent live.command must fail with agent_forbidden: {:?}",
        agent_cmd.error
    );

    // --- 2. Accounts list, get, usage refresh, rename, pause, resume, proxy ---
    let listed = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "accounts.list",
        json!({}),
    )
    .await;
    assert!(
        listed.error.is_none(),
        "accounts.list failed: {:?}",
        listed.error
    );
    let list_val = listed.result.unwrap();
    assert_no_secret_leaked("accounts.list", &list_val);
    assert_eq!(list_val["providerAvailable"], true);
    assert_eq!(list_val["canRemove"], true);
    assert_eq!(list_val["accounts"].as_array().unwrap().len(), 2);

    let got = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "accounts.get",
        json!({ "id": "acc_primary" }),
    )
    .await;
    assert!(got.error.is_none(), "accounts.get failed: {:?}", got.error);
    let got_val = got.result.unwrap();
    assert_no_secret_leaked("accounts.get", &got_val);
    assert_eq!(got_val["account"]["label"], "Primary Claude");

    let refreshed = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-usage-1",
        "accounts.usage.refresh",
        json!({ "id": "acc_primary" }),
    )
    .await;
    assert!(
        refreshed.error.is_none(),
        "usage refresh failed: {:?}",
        refreshed.error
    );
    let refreshed_val = refreshed.result.unwrap();
    assert_no_secret_leaked("accounts.usage.refresh", &refreshed_val);
    assert_eq!(
        refreshed_val["result"]["account"]["usage"]["windows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let renamed = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-rename-1",
        "accounts.rename",
        json!({ "id": "acc_primary", "label": "Work Claude" }),
    )
    .await;
    assert!(
        renamed.error.is_none(),
        "rename failed: {:?}",
        renamed.error
    );
    let renamed_val = renamed.result.clone().unwrap();
    assert_eq!(renamed_val["result"]["account"]["label"], "Work Claude");

    // Idempotent retry on the same callId with a fresh signed proof returns the cached outcome.
    let retry_target = json!({
        "callId": "call-rename-1",
        "method": "accounts.rename",
        "params": { "id": "acc_primary", "label": "Work Claude" },
    });
    let retry_proof = sign_proof(
        &op_key,
        &attestation,
        boot_id,
        "live.command",
        &retry_target,
        "nonce-call-rename-1-retry",
        now(),
    );
    let renamed_retry = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        json!({
            "callId": "call-rename-1",
            "method": "accounts.rename",
            "params": { "id": "acc_primary", "label": "Work Claude" },
            "operatorProof": retry_proof,
        }),
    )
    .await;
    assert_eq!(renamed_retry.result, renamed.result);

    // CamelCase aliases (`accounts.refreshUsage` and `accounts.setProxy`) also work cleanly.
    let alias_usage = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-usage-alias-1",
        "accounts.refreshUsage",
        json!({ "id": "acc_primary" }),
    )
    .await;
    assert!(
        alias_usage.error.is_none(),
        "refreshUsage alias failed: {:?}",
        alias_usage.error
    );

    let paused = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-pause-1",
        "accounts.pause",
        json!({ "id": "acc_primary" }),
    )
    .await;
    assert_eq!(
        paused.result.unwrap()["result"]["account"]["status"],
        "disabled"
    );

    let resumed = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-resume-1",
        "accounts.resume",
        json!({ "id": "acc_primary" }),
    )
    .await;
    assert_eq!(
        resumed.result.unwrap()["result"]["account"]["status"],
        "active"
    );

    // Proxy URL with embedded credentials must be refused; clean proxy URL succeeds.
    let bad_proxy = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-bad-proxy-1",
        "accounts.proxy.set",
        json!({ "id": "acc_primary", "proxyUrl": "http://user:pass@127.0.0.1:8080" }),
    )
    .await;
    assert!(bad_proxy.error.is_some(), "embedded proxy creds must fail");

    let good_proxy = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-good-proxy-1",
        "accounts.proxy.set",
        json!({ "id": "acc_primary", "proxyUrl": "socks5h://127.0.0.1:9050" }),
    )
    .await;
    assert!(
        good_proxy.error.is_none(),
        "good proxy failed: {:?}",
        good_proxy.error
    );
    assert_eq!(
        good_proxy.result.unwrap()["result"]["account"]["proxyUrl"],
        "socks5h://127.0.0.1:9050"
    );

    // --- 3. Attach, own-login, and detach ---
    let attached = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-attach-1",
        "accounts.attach",
        json!({ "agentId": "a_target", "accountId": "acc_primary", "replace": true }),
    )
    .await;
    assert!(
        attached.error.is_none(),
        "attach failed: {:?}",
        attached.error
    );
    assert_eq!(
        attached.result.unwrap()["result"]["attachments"]["byHarness"]["claude"],
        "acc_primary"
    );

    let own_login = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-own-1",
        "accounts.attach",
        json!({ "agentId": "a_target", "own": true, "harness": "claude" }),
    )
    .await;
    assert!(
        own_login.error.is_none(),
        "own login attach failed: {:?}",
        own_login.error
    );
    let own_val = own_login.result.unwrap();
    assert_eq!(own_val["result"]["own"], true);
    assert_eq!(own_val["result"]["harness"], "claude");

    let detached = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-detach-1",
        "accounts.detach",
        json!({ "agentId": "a_target", "harness": "claude-code" }),
    )
    .await;
    assert!(
        detached.error.is_none(),
        "detach failed: {:?}",
        detached.error
    );

    // --- 4. Removal plan enrichment, conflict enrichment, and clean removal ---
    let removal_plan = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "accounts.removal",
        json!({ "id": "acc_primary" }),
    )
    .await;
    assert!(
        removal_plan.error.is_none(),
        "removal plan failed: {:?}",
        removal_plan.error
    );
    let plan_val = removal_plan.result.unwrap();
    assert_eq!(plan_val["agents"][0]["name"], "Running Worker");
    assert_eq!(plan_val["agents"][0]["running"], true);

    let remove_conflict = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-remove-conflict-1",
        "accounts.remove",
        json!({ "id": "acc_primary", "revision": "rev-1" }),
    )
    .await;
    let err = remove_conflict
        .error
        .expect("attached removal must conflict");
    assert_eq!(err.data.as_ref().unwrap()["errorCode"], "agents_attached");
    assert_eq!(
        err.data.as_ref().unwrap()["agents"][0]["name"],
        "Running Worker"
    );
    assert_eq!(err.data.as_ref().unwrap()["agents"][0]["running"], true);

    let removed = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-remove-ok-1",
        "accounts.remove",
        json!({ "id": "acc_removable", "revision": "rev-1" }),
    )
    .await;
    assert!(
        removed.error.is_none(),
        "clean remove failed: {:?}",
        removed.error
    );
    assert_eq!(removed.result.unwrap()["result"]["removed"], true);

    // --- 5. Vendor sign-in flows (browser capture + completion, device code + cancel, terminal) ---
    let harnesses = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "accounts.login.harnesses",
        json!({}),
    )
    .await;
    assert!(
        harnesses.error.is_none(),
        "harnesses failed: {:?}",
        harnesses.error
    );
    let harness_list = harnesses.result.unwrap()["harnesses"]
        .as_array()
        .unwrap()
        .clone();
    assert!(harness_list.iter().any(|h| h["harness"] == "claude"));
    assert!(harness_list.iter().any(|h| h["harness"] == "codex"));
    assert!(harness_list.iter().any(|h| h["harness"] == "hermes"));

    // 5a. Browser sign-in (`claude`): captures allowlisted URL via 0700 shim, keeps envOverrides
    // inside child only, completes cleanly when child exits 0.
    let login_start = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-login-claude-1",
        "accounts.login.start",
        json!({ "harness": "claude", "label": "Fresh Claude" }),
    )
    .await;
    assert!(
        login_start.error.is_none(),
        "claude login start failed: {:?}",
        login_start.error
    );
    let start_val = login_start.result.unwrap();
    assert_no_secret_leaked("accounts.login.start", &start_val);
    let claude_login_id = start_val["result"]["loginId"].as_str().unwrap().to_string();
    let claude_acc_id = start_val["result"]["accountId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(start_val["result"]["state"], "pending");
    assert_eq!(start_val["result"]["mode"], "browser");
    assert_eq!(
        start_val["result"]["url"],
        "https://auth.example.test/authorize?state=clean_ok&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback"
    );

    // Verify child received safe envOverrides while NEXUS_*/LD_PRELOAD/NODE_OPTIONS/https_proxy
    // were stripped and protected PATH/BROWSER survived envUnset.
    let seen_env = fs::read_to_string(&claude_env_check).expect("read child env check");
    assert!(seen_env.contains("secret=top-secret-env-override-value-9999"));
    assert!(seen_env.contains("nexus=\n"));
    assert!(seen_env.contains("ld=\n"));
    assert!(seen_env.contains("node=\n"));
    assert!(seen_env.contains("proxy=\n"));
    assert!(seen_env.contains("browser_set=yes\n"));

    // While pending, accounts.removal sees signingIn == true.
    let pending_removal = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "accounts.removal",
        json!({ "id": claude_acc_id }),
    )
    .await;
    assert_eq!(pending_removal.result.unwrap()["reason"], "signing_in");

    // Signal fake claude to exit 0 -> background monitor completes login.
    fs::write(&claude_signal, "done\n").unwrap();
    let mut succeeded_snap = None;
    for _ in 0..60 {
        let status = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "accounts.login.status",
            json!({ "loginId": claude_login_id }),
        )
        .await;
        let val = status.result.unwrap();
        assert_no_secret_leaked("accounts.login.status", &val);
        if val["state"] == "succeeded" {
            succeeded_snap = Some(val);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let succeeded = succeeded_snap.expect("claude login did not transition to succeeded");
    assert_eq!(succeeded["account"]["status"], "active");
    assert_eq!(
        succeeded["account"]["expectedHandle"],
        "signedin@example.test"
    );

    // 5b. Device-code sign-in (`codex`) + cancel -> aborts newly staged pending account.
    let codex_start = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-login-codex-1",
        "accounts.login.start",
        json!({ "harness": "codex", "label": "Temp Codex", "preferDeviceCode": true }),
    )
    .await;
    assert!(
        codex_start.error.is_none(),
        "codex login start failed: {:?}",
        codex_start.error
    );
    let codex_val = codex_start.result.unwrap();
    assert_no_secret_leaked("codex login start", &codex_val);
    let codex_login_id = codex_val["result"]["loginId"].as_str().unwrap().to_string();
    let codex_acc_id = codex_val["result"]["accountId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(codex_val["result"]["mode"], "device_code");
    assert_eq!(
        codex_val["result"]["url"],
        "https://auth.example.test/device"
    );
    assert_eq!(codex_val["result"]["userCode"], "ABCD-EFGH");

    let codex_cancel = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-login-codex-cancel-1",
        "accounts.login.cancel",
        json!({ "loginId": codex_login_id }),
    )
    .await;
    assert!(
        codex_cancel.error.is_none(),
        "codex cancel failed: {:?}",
        codex_cancel.error
    );
    assert_eq!(codex_cancel.result.unwrap()["result"]["state"], "cancelled");

    // Second cancel on already-cancelled login is idempotent.
    let codex_cancel_again = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-login-codex-cancel-2",
        "accounts.login.cancel",
        json!({ "loginId": codex_login_id }),
    )
    .await;
    assert!(codex_cancel_again.error.is_none());
    assert_eq!(
        codex_cancel_again.result.unwrap()["result"]["state"],
        "cancelled"
    );

    let persisted: Value = serde_json::from_str(&fs::read_to_string(&state_file).unwrap()).unwrap();
    assert!(
        persisted["aborted"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some(codex_acc_id.as_str())),
        "cancelled newly staged account must be aborted: {persisted}"
    );

    // 5c. Terminal sign-in (`hermes`).
    let hermes_start = send_signed_live_command(
        &sock,
        &token,
        &op_key,
        &attestation,
        boot_id,
        "call-login-hermes-1",
        "accounts.login.start",
        json!({ "harness": "hermes", "label": "Terminal Hermes" }),
    )
    .await;
    assert!(
        hermes_start.error.is_none(),
        "hermes login start failed: {:?}",
        hermes_start.error
    );
    let hermes_val = hermes_start.result.unwrap();
    assert_eq!(hermes_val["result"]["mode"], "terminal");
    assert_eq!(
        hermes_val["result"]["commandDisplay"],
        "nexus accounts signin acc_new_hermes"
    );

    // Verify sanitized live.accounts events were delivered even with an unrelated session filter.
    let mut saw_live_accounts = false;
    while let Ok(delivery) = tokio::time::timeout(Duration::from_millis(100), live_sub.next()).await
    {
        if let SubscriberDelivery::Frame { frame, .. } = delivery {
            assert_eq!(frame.event, EVENT_LIVE_ACCOUNTS);
            assert_no_secret_leaked("live.accounts frame", &frame.data);
            saw_live_accounts = true;
        }
    }
    assert!(
        saw_live_accounts,
        "expected at least one live.accounts event"
    );

    // --- 6. Plugin binary SHA-256 tamper must fail closed ---
    let mut tampered = fs::read_to_string(&accounts_bin).unwrap();
    tampered.push_str("\n# tampered\n");
    fs::write(&accounts_bin, tampered).unwrap();
    let tampered_list = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "accounts.list",
        json!({}),
    )
    .await;
    assert!(
        tampered_list
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("SHA-256 integrity check")),
        "tampered plugin binary must fail SHA-256 check, got {:?}",
        tampered_list
    );

    std::env::remove_var("NEXUS_ACCOUNTS_CLAUDE_BIN");
    std::env::remove_var("NEXUS_ACCOUNTS_CODEX_BIN");
    std::env::remove_var("NEXUS_ACCOUNTS_HERMES_BIN");
    std::env::remove_var("NEXUS_REGISTERED_HARNESSES");
    ipc.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn supervised_live_stream_plugin_allowed_and_other_plugin_refused_for_accounts() {
    let home = tempfile::tempdir().unwrap();
    let plugins_dir = home.path().join("plugins");
    fs::create_dir_all(&plugins_dir).unwrap();
    fs::set_permissions(&plugins_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let worker_script = r#"#!/usr/bin/env python3
import json, socket, struct, sys

def send_ipc(sock_path, token, method, params):
    req = {
        "version": 1,
        "requestId": f"req-{method}",
        "token": token,
        "caller": {
            "name": "operator",
            "project": "default",
            "sessionId": "local-operator",
            "kind": "human",
            "locality": "local",
            "tier": "admin",
        },
        "call": {
            "mode": "query",
            "method": method,
            "params": params,
        },
    }
    raw = json.dumps(req).encode("utf-8")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(3.0)
        s.connect(sock_path)
        s.sendall(struct.pack(">I", len(raw)) + raw)
        hdr = s.recv(4)
        while len(hdr) < 4:
            chunk = s.recv(4 - len(hdr))
            if not chunk:
                raise RuntimeError("eof header")
            hdr += chunk
        (n,) = struct.unpack(">I", hdr)
        body = b""
        while len(body) < n:
            chunk = s.recv(n - len(body))
            if not chunk:
                raise RuntimeError("eof body")
            body += chunk
        return json.loads(body.decode("utf-8"))

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id")
    inp = (msg.get("params") or {}).get("input") or {}
    sock_path = inp["sock"]
    token = inp["token"]
    out_path = inp[msg["method"]]
    list_resp = send_ipc(sock_path, token, "accounts.list", {})
    sub_resp = send_ipc(sock_path, token, "live.subscribe", {"events": ["live.accounts"]})
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump({"list": list_resp, "sub": sub_resp}, f)
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req_id, "result": None}) + "\n")
    sys.stdout.flush()
"#;

    let lens_dir = plugins_dir.join("lens");
    let lens_bin = lens_dir.join("bin").join("worker");
    write_executable(&lens_bin, worker_script);
    fs::set_permissions(&lens_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let lens_sha = sha256_hex(&lens_bin);

    let other_dir = plugins_dir.join("other");
    let other_bin = other_dir.join("bin").join("worker");
    write_executable(&other_bin, worker_script);
    fs::set_permissions(&other_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let other_sha = sha256_hex(&other_bin);

    let registry = json!({
        "schemaVersion": 1,
        "plugins": {
            "lens": {
                "id": "lens",
                "state": "enabled",
                "stateDir": home.path().join("lens-state").to_string_lossy(),
                "installDir": lens_dir.to_string_lossy(),
                "installedAt": 1700000000000_i64,
                "updatedAt": 1700000000000_i64,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "lens",
                    "package": "test-lens",
                    "version": "0.1.0",
                    "binary": "bin/worker",
                    "hooks": [
                        { "hook": "live.stream", "rpc": "lens.live", "transport": "worker", "timeoutMs": 5000 }
                    ],
                    "provides": [
                        { "point": "session.context", "rpc": "lens.probe", "transport": "worker", "timeoutMs": 500 }
                    ],
                    "files": { "bin/worker": lens_sha }
                }
            },
            "other": {
                "id": "other",
                "state": "enabled",
                "stateDir": home.path().join("other-state").to_string_lossy(),
                "installDir": other_dir.to_string_lossy(),
                "installedAt": 1700000000000_i64,
                "updatedAt": 1700000000000_i64,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "other",
                    "package": "test-other",
                    "version": "0.1.0",
                    "binary": "bin/worker",
                    "provides": [
                        { "point": "session.context", "rpc": "other.probe", "transport": "worker", "timeoutMs": 500 }
                    ],
                    "files": { "bin/worker": other_sha }
                }
            }
        }
    });
    let reg_file = plugins_dir.join("registry.json");
    fs::write(&reg_file, serde_json::to_string_pretty(&registry).unwrap()).unwrap();
    fs::set_permissions(&reg_file, fs::Permissions::from_mode(0o600)).unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    let reconcile_report = state
        .plugin_manager
        .boot_reconcile_without_migrations()
        .await
        .expect("reconcile test plugins");
    assert!(
        reconcile_report.skipped_plugins.is_empty() && reconcile_report.loaded_plugins.len() == 2,
        "test plugins failed boot reconcile: loaded={:?} skipped={:?}",
        reconcile_report.loaded_plugins,
        reconcile_report.skipped_plugins
    );
    state.plugin_manager.mark_boot_migrations_settled();

    let ipc =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-plugin-prov-test".into(), home.path())
            .expect("spawn_daemon_ipc failed");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    let lens_out = home.path().join("lens-probe-out.json");
    let other_out = home.path().join("other-probe-out.json");

    state
        .plugin_runtime
        .dispatch_session_context(json!({
            "sock": sock,
            "token": token,
            "lens.probe": lens_out.to_string_lossy(),
            "other.probe": other_out.to_string_lossy(),
        }))
        .await
        .expect("dispatch_session_context");

    let lens_res: Value = serde_json::from_str(&fs::read_to_string(&lens_out).unwrap()).unwrap();
    assert!(
        lens_res["list"]["error"].is_null(),
        "supervised live.stream plugin must be allowed on accounts.list, got {lens_res}"
    );
    assert_eq!(lens_res["list"]["result"]["providerAvailable"], false);
    assert!(
        lens_res["sub"]["error"].is_null(),
        "supervised live.stream plugin must be allowed on live.accounts, got {lens_res}"
    );

    let other_res: Value = serde_json::from_str(&fs::read_to_string(&other_out).unwrap()).unwrap();
    assert!(
        other_res["list"]["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("plugin_forbidden")),
        "non-live.stream plugin must be refused on accounts.list, got {other_res}"
    );
    assert_eq!(
        other_res["sub"]["error"]["code"].as_i64(),
        Some(-32015),
        "non-live.stream plugin must be refused on live.accounts, got {other_res}"
    );

    state
        .plugin_manager
        .worker_pool()
        .stop_all_workers_with_budget(Duration::from_secs(2))
        .await;
    ipc.shutdown().await;
}
