//! Gateway-off provenance and signed-mutation tests for scoped Lens operator reads
//! (`local.settings.agentMemory.get`, `owner.profile.get`) and signed `owner.profile.update`.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as B64_STD;
use base64::Engine;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::operator_proof::{
    canonical_target_digest, OperatorKeyAttestation, SignedOperatorProof,
};
use nexus_common::config::Config;
use nexus_common::now;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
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

fn sha256_hex(path: &Path) -> String {
    let bytes = fs::read(path).expect("read binary");
    hex::encode(Sha256::digest(&bytes))
}

fn write_executable(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dir");
    }
    fs::write(path, body).expect("write script");
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod 755");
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
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn agent_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("worker".into()),
        project: "default".into(),
        session_id: Some("s_worker".into()),
        agent_id: Some("a_worker".into()),
        runtime_id: Some("s_worker".into()),
        client_key: None,
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn system_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("svc".into()),
        project: "default".into(),
        session_id: Some("sys:svc".into()),
        agent_id: None,
        runtime_id: Some("sys:svc".into()),
        client_key: None,
        kind: Kind::System,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::System,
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
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    stream.flush().await.unwrap();

    let len = tokio::time::timeout(Duration::from_secs(5), stream.read_u32())
        .await
        .expect("read len timeout")
        .expect("read len") as usize;
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
        .await
        .expect("read body timeout")
        .expect("read body");
    serde_json::from_slice(&buf).expect("parse DaemonIpcResponse")
}

fn sign_live_command(
    signing_key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    boot_id: &str,
    call_id: &str,
    method: &str,
    params: &Value,
) -> Value {
    let signed_payload = json!({
        "callId": call_id,
        "method": method,
        "params": params,
    });
    let mut proof = SignedOperatorProof {
        daemon_boot_id: boot_id.to_string(),
        action: "live.command".to_string(),
        target_digest: canonical_target_digest(&signed_payload),
        nonce: uuid::Uuid::new_v4().simple().to_string(),
        issued_at_ms: now(),
        attestation: attestation.clone(),
        sig: String::new(),
    };
    let sig = signing_key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());
    json!({
        "callId": call_id,
        "method": method,
        "params": params,
        "operatorProof": proof,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lens_bridge_reads_allow_only_lens_and_profile_update_requires_operator_proof() {
    let home = tempfile::tempdir().unwrap();
    let plugins_dir = home.path().join("plugins");
    fs::create_dir_all(&plugins_dir).unwrap();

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
    try:
        res = {
            "memGet": send_ipc(sock_path, token, "local.settings.agentMemory.get", {}),
            "memSet": send_ipc(sock_path, token, "local.settings.agentMemory.set", {"global": {"memoryHigh": "2G", "memoryMax": "3G"}}),
            "profileGet": send_ipc(sock_path, token, "owner.profile.get", {}),
            "profileUpdate": send_ipc(sock_path, token, "owner.profile.update", {"email": "spoof@example.com"}),
        }
    except Exception as exc:
        res = {"_workerError": repr(exc)}
    tmp_path = out_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(res, f)
        f.flush()
    import os
    os.replace(tmp_path, out_path)
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req_id, "result": None}) + "\n")
    sys.stdout.flush()
"#;

    let lens_dir = plugins_dir.join("lens");
    let lens_bin = lens_dir.join("bin").join("worker");
    write_executable(&lens_bin, worker_script);
    fs::set_permissions(&lens_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let lens_sha = sha256_hex(&lens_bin);

    // A second plugin that ALSO binds `live.stream` MUST still be denied.
    let other_dir = plugins_dir.join("other-live");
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
                        { "point": "session.context", "rpc": "lens.probe", "transport": "worker", "timeoutMs": 5000 }
                    ],
                    "files": { "bin/worker": lens_sha }
                }
            },
            "other-live": {
                "id": "other-live",
                "state": "enabled",
                "stateDir": home.path().join("other-state").to_string_lossy(),
                "installDir": other_dir.to_string_lossy(),
                "installedAt": 1700000000000_i64,
                "updatedAt": 1700000000000_i64,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "other-live",
                    "package": "test-other-live",
                    "version": "0.1.0",
                    "binary": "bin/worker",
                    "hooks": [
                        { "hook": "live.stream", "rpc": "other.live", "transport": "worker", "timeoutMs": 5000 }
                    ],
                    "provides": [
                        { "point": "session.context", "rpc": "other.probe", "transport": "worker", "timeoutMs": 5000 }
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
    store
        .identity_conn()
        .execute(
            "INSERT INTO agents(agent_id, project, name, created_at, role, metadata_json) \
             VALUES ('h_owner1', 'default', 'operator', 100, 'owner', '{}')",
            (),
        )
        .await
        .unwrap();
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    let report = state
        .plugin_manager
        .boot_reconcile_without_migrations()
        .await
        .expect("reconcile test plugins");
    assert!(
        report.skipped_plugins.is_empty() && report.loaded_plugins.len() == 2,
        "test plugins failed boot reconcile: loaded={:?} skipped={:?}",
        report.loaded_plugins,
        report.skipped_plugins
    );
    state.plugin_manager.mark_boot_migrations_settled();

    let boot_id = "boot-lens-reads-1";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    // 1. Supervised `lens` allowed on reads, denied on mutations; `other-live` (also live.stream) denied on ALL.
    let lens_out = home.path().join("lens-out.json");
    let other_out = home.path().join("other-out.json");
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

    async fn wait_json_file(path: &Path) -> Value {
        for _ in 0..150 {
            if let Ok(raw) = fs::read_to_string(path) {
                if !raw.trim().is_empty() {
                    if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                        return v;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let tmp = format!("{}.tmp", path.display());
        let tmp_contents = fs::read_to_string(&tmp).unwrap_or_else(|e| format!("<missing: {e}>"));
        panic!(
            "timed out waiting for valid JSON in {} (tmp={tmp_contents:?})",
            path.display()
        );
    }

    let lens_res: Value = wait_json_file(&lens_out).await;
    assert!(
        lens_res["memGet"]["error"].is_null(),
        "supervised lens must read agentMemory.get: {lens_res}"
    );
    assert!(
        lens_res["profileGet"]["error"].is_null(),
        "supervised lens must read owner.profile.get: {lens_res}"
    );
    assert_eq!(lens_res["profileGet"]["result"]["ownerId"], json!("h_owner1"));
    assert!(
        lens_res["memSet"]["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("plugin_forbidden")),
        "lens must NOT mutate agentMemory without signed operator proof: {lens_res}"
    );
    assert!(
        lens_res["profileUpdate"]["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("plugin_forbidden")),
        "lens must NOT call owner.profile.update directly without signed operator proof: {lens_res}"
    );

    let other_res: Value = wait_json_file(&other_out).await;
    for k in ["memGet", "memSet", "profileGet", "profileUpdate"] {
        assert!(
            other_res[k]["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("plugin_forbidden")),
            "non-lens live.stream plugin must be refused on {k}: {other_res}"
        );
    }

    // 2. Agents and Tier::System callers are denied on both reads.
    for caller in [agent_caller(), system_caller()] {
        for method in ["local.settings.agentMemory.get", "owner.profile.get"] {
            let resp = send_ipc_query(&sock, &token, Some(caller.clone()), method, json!({})).await;
            assert_eq!(
                resp.error.as_ref().map(|e| e.code),
                Some(codes::UNAUTHORIZED),
                "{method} must refuse caller {caller:?}: {resp:?}"
            );
        }
    }

    // 3. Direct operator `live.command` `owner.profile.update`: register key, test set/omit/null,
    //    mismatched target proof rejection, and duplicate callId replay.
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
    assert!(reg.error.is_none(), "register operator proof key: {reg:?}");
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    // 3a. Set displayName, avatar, email + shareEmailWithPeers with expectedRevision = 0.
    let initial_rev = lens_res["profileGet"]["result"]["revision"]
        .as_i64()
        .expect("revision on owner.profile.get");
    let set_params = json!({
        "displayName": "Owner Display",
        "avatar": { "kind": "identicon", "seed": "owner-seed" },
        "email": "op@example.com",
        "shareEmailWithPeers": true,
        "expectedRevision": initial_rev,
    });
    let set_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, "op-prof-1", "owner.profile.update", &set_params),
    )
    .await;
    assert!(set_resp.error.is_none(), "signed set failed: {set_resp:?}");
    let set_res = set_resp.result.unwrap();
    assert_eq!(set_res["result"]["displayName"], json!("Owner Display"));
    assert_eq!(set_res["result"]["avatar"]["kind"], json!("identicon"));
    assert_eq!(set_res["result"]["email"], json!("op@example.com"));
    assert_eq!(set_res["result"]["shareEmailWithPeers"], json!(true));
    let next_rev = set_res["result"]["revision"].as_i64().expect("next revision");
    assert!(next_rev > initial_rev, "revision must advance on metadata update");

    // 3a-bis. Stale expectedRevision MUST fail with CONFLICT without modifying profile.
    let stale_params = json!({
        "displayName": "Stale Name",
        "expectedRevision": initial_rev,
    });
    let stale_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, "op-prof-stale", "owner.profile.update", &stale_params),
    )
    .await;
    assert_eq!(
        stale_resp.error.as_ref().map(|e| e.code),
        Some(codes::CONFLICT),
        "stale expectedRevision must fail with CONFLICT: {stale_resp:?}"
    );

    // 3b. Replay same callId returns same result idempotently.
    let replay_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, "op-prof-1", "owner.profile.update", &set_params),
    )
    .await;
    assert!(replay_resp.error.is_none(), "replay failed: {replay_resp:?}");
    assert_eq!(replay_resp.result.unwrap()["result"]["email"], json!("op@example.com"));

    // 3c. Omit displayName, avatar, email preserves all three AND advances revision for shareEmailWithPeers.
    let omit_params = json!({ "shareEmailWithPeers": false, "expectedRevision": next_rev });
    let omit_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, "op-prof-2", "owner.profile.update", &omit_params),
    )
    .await;
    assert!(omit_resp.error.is_none(), "omit update failed: {omit_resp:?}");
    let omit_res = omit_resp.result.unwrap();
    assert_eq!(omit_res["result"]["displayName"], json!("Owner Display"));
    assert_eq!(omit_res["result"]["avatar"]["kind"], json!("identicon"));
    assert_eq!(omit_res["result"]["email"], json!("op@example.com"));
    let rev_after_share = omit_res["result"]["revision"]
        .as_i64()
        .expect("revision after share change");
    assert!(
        rev_after_share > next_rev,
        "shareEmailWithPeers change must advance revision (before={next_rev}, after={rev_after_share})"
    );

    // 3c-bis. Stale expectedRevision after shareEmailWithPeers MUST fail with CONFLICT (competing writer).
    let stale_after_share = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "op-prof-stale-share",
            "owner.profile.update",
            &json!({ "email": "loser@example.com", "expectedRevision": next_rev }),
        ),
    )
    .await;
    assert_eq!(
        stale_after_share.error.as_ref().map(|e| e.code),
        Some(codes::CONFLICT),
        "stale expectedRevision after share change must fail with CONFLICT: {stale_after_share:?}"
    );

    // 3c-ter. Concurrent competing writers with the same expectedRevision: exactly 1 succeeds, 1 conflicts.
    let (w1, w2) = tokio::join!(
        send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(
                &key,
                &att,
                boot_id,
                "op-prof-race-1",
                "owner.profile.update",
                &json!({ "email": "race1@example.com", "expectedRevision": rev_after_share }),
            ),
        ),
        send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(
                &key,
                &att,
                boot_id,
                "op-prof-race-2",
                "owner.profile.update",
                &json!({ "email": "race2@example.com", "expectedRevision": rev_after_share }),
            ),
        ),
    );
    let ok_count = usize::from(w1.error.is_none()) + usize::from(w2.error.is_none());
    let conflict_count = usize::from(w1.error.as_ref().map(|e| e.code) == Some(codes::CONFLICT))
        + usize::from(w2.error.as_ref().map(|e| e.code) == Some(codes::CONFLICT));
    assert_eq!((ok_count, conflict_count), (1, 1), "w1={w1:?} w2={w2:?}");
    let rev_after_race = w1
        .result
        .or(w2.result)
        .unwrap()["result"]["revision"]
        .as_i64()
        .expect("revision after race");

    // 3d. Mismatched proof/target MUST be rejected.
    let mut tampered = sign_live_command(
        &key,
        &att,
        boot_id,
        "op-prof-tampered",
        "owner.profile.update",
        &json!({ "email": "good@example.com" }),
    );
    tampered["params"] = json!({ "email": "evil@example.com" });
    let tampered_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        tampered,
    )
    .await;
    assert_eq!(
        tampered_resp.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "tampered params must be refused: {tampered_resp:?}"
    );

    // 3e. Explicit null clears displayName, avatar, and email using the latest revision.
    let clear_params = json!({
        "displayName": null,
        "avatar": null,
        "email": null,
        "expectedRevision": rev_after_race,
    });
    let clear_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, "op-prof-3", "owner.profile.update", &clear_params),
    )
    .await;
    assert!(clear_resp.error.is_none(), "null clear failed: {clear_resp:?}");
    let clear_res = clear_resp.result.unwrap();
    assert!(clear_res["result"]["displayName"].is_null());
    assert!(clear_res["result"]["avatar"].is_null());
    assert!(clear_res["result"]["email"].is_null());
    let rev_before_fail = clear_res["result"]["revision"]
        .as_i64()
        .expect("revision before write_name failure");

    // 3f. Real write_display_name failure MUST roll back ALL DB writes atomically.
    struct RestoreEnv(Option<std::ffi::OsString>);
    impl Drop for RestoreEnv {
        fn drop(&mut self) {
            match self.0.take() {
                Some(prev) => std::env::set_var("NEXUS_HOME", prev),
                None => std::env::remove_var("NEXUS_HOME"),
            }
        }
    }
    let _restore_home = RestoreEnv(std::env::var_os("NEXUS_HOME"));
    std::env::set_var("NEXUS_HOME", home.path());
    // Turning operator.json into a directory forces `rename(tmp, operator.json)` to fail.
    let operator_json_dir = home.path().join("operator.json");
    fs::create_dir_all(&operator_json_dir).unwrap();

    let fail_params = json!({
        "name": "Should Roll Back",
        "displayName": "Rolled Back Display",
        "avatar": { "kind": "identicon", "seed": "rb-seed" },
        "email": "rolledback@example.com",
        "shareEmailWithPeers": true,
        "expectedRevision": rev_before_fail,
    });
    let fail_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, "op-prof-fail-write", "owner.profile.update", &fail_params),
    )
    .await;
    assert!(
        fail_resp.error.is_some(),
        "write_display_name failure must fail owner.profile.update: {fail_resp:?}"
    );
    let _ = fs::remove_dir_all(&operator_json_dir);

    let after_fail_get = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "owner.profile.get",
        json!({}),
    )
    .await;
    assert!(after_fail_get.error.is_none(), "owner.profile.get failed: {after_fail_get:?}");
    let after_fail = after_fail_get.result.unwrap();
    assert_eq!(after_fail["name"], clear_res["result"]["name"]);
    assert!(after_fail["displayName"].is_null());
    assert!(after_fail["avatar"].is_null());
    assert!(after_fail["email"].is_null());
    assert_eq!(after_fail["shareEmailWithPeers"], json!(false));
    assert_eq!(after_fail["revision"], json!(rev_before_fail));

    // 3g. Malformed metadata_json MUST be rejected by BOTH owner.profile.get and owner.profile.update
    //     (never silently treated as `{}` and overwritten).
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE agents SET metadata_json = '{not-valid-json' WHERE role = 'owner'",
            (),
        )
        .await
        .unwrap();
    let bad_get = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "owner.profile.get",
        json!({}),
    )
    .await;
    assert!(
        bad_get.error.is_some(),
        "owner.profile.get must reject malformed metadata_json: {bad_get:?}"
    );
    let bad_update = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "op-prof-malformed",
            "owner.profile.update",
            &json!({ "displayName": "Should Not Overwrite", "expectedRevision": rev_before_fail }),
        ),
    )
    .await;
    assert!(
        bad_update.error.is_some(),
        "owner.profile.update must reject malformed metadata_json: {bad_update:?}"
    );
    let mut raw_rows = state
        .store
        .identity_conn()
        .query("SELECT metadata_json FROM agents WHERE role = 'owner'", ())
        .await
        .unwrap();
    let raw_row = raw_rows.next().await.unwrap().unwrap();
    assert_eq!(
        raw_row.get::<String>(0).unwrap(),
        "{not-valid-json",
        "malformed metadata_json must not be overwritten"
    );

    state
        .plugin_manager
        .worker_pool()
        .stop_all_workers_with_budget(Duration::from_secs(2))
        .await;
    ipc.shutdown().await;
}
