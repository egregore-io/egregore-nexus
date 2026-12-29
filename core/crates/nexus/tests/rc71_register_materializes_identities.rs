//! Regression test for `.71` standalone packaged Gateway history 404:
//!
//! Verifies Owner's identities plugin-presence contract and immediate `register` materialization:
//! 1. Before `identities` is enabled, `plugin.db.capability_token` reports
//!    `identitiesPluginActive: false`.
//! 2. Enabling `identities` broadcasts `GatewayStreamFrame::PluginStateChanged { plugin: "identities", active: true }`
//!    and `plugin.db.capability_token` reports `identitiesPluginActive: true`.
//! 3. Immediately after RPC `"register"` returns for a fresh agent, `identities_directory_v1`
//!    ALREADY contains the materialized `(agent_id, name, active_session_id)` row (0ms wait —
//!    no async gap, matching `@Timber`'s packaged rehearsal check).
//! 4. A non-agent `Kind::Human` registration (`agent_id: None`) does NOT create a spurious row in
//!    `identities_directory_v1`.
//! 5. Disabling `identities` broadcasts `GatewayStreamFrame::PluginStateChanged { plugin: "identities", active: false }`
//!    and `plugin.db.capability_token` flips back to `identitiesPluginActive: false`.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus::cli::plugin_registry::{
    add_plugin, ExtensionPointKind, PluginExtensionPointBinding, PluginFailMode,
    PluginLifecycleHooks, PluginManifest, PluginRequires, PluginStorageAccess, PluginStorageExport,
    PluginStorageObjectKind, PluginStorageSpec, PluginTier, PluginTransportMode,
    IDENTITIES_CARRIER_CAPABILITY, PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::routing::route_request;
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, HarnessId, Kind, Locality, RegisterRequest,
    RegisterResponse, Request, RequestId, Tier, DAEMON_IPC_PROTOCOL_VERSION, JSONRPC_VERSION,
};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    hex::encode(h.finalize())
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn ipc_query(method: &str, params: Value, caller: Option<DaemonIpcCaller>) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: "test-rc71-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn package_mock_gateway_plugin(root: &Path) -> PathBuf {
    let pkg = root.join("pkg-gateway");
    let bin = pkg.join("bin/mock-gw");
    fs::create_dir_all(bin.parent().unwrap()).unwrap();
    let script = "#!/bin/sh\nexit 0\n";
    fs::write(&bin, script).unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    let mut files = BTreeMap::new();
    files.insert("bin/mock-gw".into(), sha256_hex(script.as_bytes()));
    let manifest = PluginManifest {
        schema_version: 2,
        id: "gateway".into(),
        package: "@test/gateway".into(),
        version: "0.1.0".into(),
        display_name: Some("Mock Gateway".into()),
        summary: None,
        tier: PluginTier::Privileged,
        cli_subcommand: None,
        commands: vec![],
        binary: "bin/mock-gw".into(),
        state_dir: Some("mock-gateway".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "gateway_".into(),
            volatile: false,
            tables: BTreeMap::new(),
            owned_files: vec![],
            exports: vec![],
            consumes: vec![],
        }),
        provides: vec![],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec!["gateway.remote".into()],
        files,
        provider_protocol: None,
    };
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

fn package_mock_identities_plugin(root: &Path) -> PathBuf {
    let pkg = root.join("pkg-identities");
    let bin = pkg.join("bin/mock-identities");
    fs::create_dir_all(bin.parent().unwrap()).unwrap();
    let script = r#"#!/usr/bin/env python3
import json, os, socket, struct, sys, uuid

def ipc_batch(statements, migration=False):
    home = os.environ["NEXUS_HOME"]
    tok = os.environ["NEXUS_PLUGIN_DB_TOKEN"]
    with open(os.path.join(home, "daemon-ipc-endpoint.json"), "r") as fh:
        ep = json.load(fh)
    req = {
        "version": ep["version"],
        "token": ep["token"],
        "requestId": "mockid_" + uuid.uuid4().hex[:12],
        "caller": None,
        "call": {
            "mode": "query",
            "method": "plugin.db.batch",
            "params": {
                "pluginToken": tok,
                "statements": statements,
                "mode": "migration" if migration else "normal",
            },
        },
    }
    payload = json.dumps(req).encode("utf-8")
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(5.0)
    sock.connect(ep["path"])
    try:
        sock.sendall(struct.pack(">I", len(payload)) + payload)
        hdr = b""
        while len(hdr) < 4:
            chunk = sock.recv(4 - len(hdr))
            if not chunk:
                raise RuntimeError("EOF reading header")
            hdr += chunk
        (n,) = struct.unpack(">I", hdr)
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise RuntimeError("EOF reading body")
            buf += chunk
        resp = json.loads(buf.decode("utf-8"))
        if resp.get("error"):
            raise RuntimeError(f"ipc error: {resp['error']}")
        return resp.get("result")
    finally:
        sock.close()

if len(sys.argv) >= 2 and sys.argv[1] == "on-enable":
    ipc_batch([
        {"sql": """CREATE TABLE IF NOT EXISTS identities_agents (
            agent_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            tier TEXT NOT NULL DEFAULT 'agent',
            status TEXT NOT NULL DEFAULT 'active',
            updated_at TEXT NOT NULL
        )"""},
        {"sql": """CREATE TABLE IF NOT EXISTS identities_sessions (
            session_id TEXT PRIMARY KEY,
            agent_id TEXT NOT NULL,
            state TEXT NOT NULL,
            last_seen_at TEXT NOT NULL
        )"""},
        {"sql": """CREATE VIEW IF NOT EXISTS identities_directory_v1 AS
            SELECT
              a.agent_id AS agent_id,
              a.name AS name,
              a.tier AS tier,
              a.status AS status,
              (SELECT s.session_id
               FROM identities_sessions s
               WHERE s.agent_id = a.agent_id AND s.state = 'active'
               ORDER BY s.last_seen_at DESC
               LIMIT 1) AS active_session_id,
              a.updated_at AS updated_at
            FROM identities_agents a"""},
    ], migration=True)
    sys.exit(0)

if "--plugin-worker" in sys.argv:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        req = json.loads(line)
        rid = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}
        if method == "identities.lifecycle_transition":
            sid = (params.get("sessionId") or "").strip()
            aid = (params.get("agentId") or sid).strip()
            name = (params.get("name") or aid).strip()
            state = (params.get("to") or params.get("state") or "active").strip()
            ts = "2026-12-21T00:00:00Z"
            ipc_batch([
                {
                    "sql": "INSERT OR IGNORE INTO identities_agents (agent_id, name, tier, status, updated_at) VALUES (?, ?, 'agent', 'active', ?)",
                    "params": [aid, name, ts],
                },
                {
                    "sql": "INSERT INTO identities_sessions (session_id, agent_id, state, last_seen_at) VALUES (?, ?, ?, ?) ON CONFLICT(session_id) DO UPDATE SET state = excluded.state, last_seen_at = excluded.last_seen_at",
                    "params": [sid, aid, state, ts],
                },
            ])
            out = {"recorded": True, "agentId": aid, "sessionId": sid, "state": state}
        else:
            out = {}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": rid, "result": out}) + "\n")
        sys.stdout.flush()
"#;
    fs::write(&bin, script).unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    let mut files = BTreeMap::new();
    files.insert("bin/mock-identities".into(), sha256_hex(script.as_bytes()));
    let manifest = PluginManifest {
        schema_version: 2,
        id: "identities".into(),
        package: "@test/identities".into(),
        version: "0.3.1".into(),
        display_name: Some("Mock Identities".into()),
        summary: None,
        tier: PluginTier::Privileged,
        cli_subcommand: None,
        commands: vec![],
        binary: "bin/mock-identities".into(),
        state_dir: Some("identities".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "identities_".into(),
            volatile: false,
            tables: BTreeMap::new(),
            owned_files: vec![],
            exports: vec![PluginStorageExport {
                name: "identities_directory_v1".into(),
                kind: PluginStorageObjectKind::View,
                access: PluginStorageAccess::Read,
                schema_version: 1,
                shape: json!({}),
            }],
            consumes: vec![],
        }),
        provides: vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::LifecycleTransition,
            rpc: "identities.lifecycle_transition".into(),
            transport: PluginTransportMode::Worker,
            order: 100,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Open,
            tool_prefix: None,
        }],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks {
            on_enable: vec!["on-enable".into()],
            ..Default::default()
        },
        capabilities: vec![IDENTITIES_CARRIER_CAPABILITY.into()],
        files,
        provider_protocol: None,
    };
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

async fn recv_plugin_changed(
    rx: &mut tokio::sync::broadcast::Receiver<GatewayStreamFrame>,
    expected_plugin: &str,
    expected_active: bool,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let frame = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("timed out waiting for PluginStateChanged frame")
            .expect("gateway stream channel closed");
        if let GatewayStreamFrame::PluginStateChanged { plugin, active } = frame {
            assert_eq!(plugin, expected_plugin);
            assert_eq!(active, expected_active);
            return;
        }
    }
}

#[tokio::test]
async fn rc71_register_materializes_identities_directory_immediately_and_tracks_plugin_presence() {
    let dir = tempfile::Builder::new()
        .prefix("rc71-reg-id-")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = dir.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();
    let db_path = nexus_home.join("nexus.db");
    let daemon_store = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let gw_stream = GatewayStreamPublisher::new(64);
    let mut gw_rx = gw_stream.subscribe();
    let state = AppState::wire_with_registry_and_gateway_stream(
        store.clone(),
        &cfg,
        nexus_agent::AdapterRegistry::new(),
        Some(gw_stream),
    )
    .with_nexus_home(nexus_home.to_string_lossy());
    let _ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-rc71".into(), &nexus_home)
        .expect("spawn daemon IPC");

    // Stage and enable the gateway capability plugin so `plugin.db.capability_token` can be queried.
    let nexus_bin = PathBuf::from("nexus");
    let gw_pkg = package_mock_gateway_plugin(dir.path());
    add_plugin(
        &nexus_home,
        gw_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .expect("stage mock gateway plugin");
    let en_gw = daemon_ipc::handle_request(
        &state,
        "test-rc71-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "gateway", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        en_gw.error.is_none(),
        "enable gateway failed: {:?}",
        en_gw.error
    );

    // 1. Before `identities` is enabled, `plugin.db.capability_token` reports false.
    let cap_before = daemon_ipc::handle_request(
        &state,
        "test-rc71-tok",
        ipc_query(
            "plugin.db.capability_token",
            json!({ "capability": "gateway.remote" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(cap_before.error.is_none(), "{:?}", cap_before.error);
    assert_eq!(
        cap_before.result.as_ref().unwrap()["identitiesPluginActive"],
        json!(false),
        "identitiesPluginActive must be false before identities is enabled"
    );

    // 2. Stage and enable `identities` plugin -> live `plugin.changed(active=true)` frame + token flag true.
    let id_pkg = package_mock_identities_plugin(dir.path());
    add_plugin(
        &nexus_home,
        id_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .expect("stage mock identities plugin");
    let en_id = daemon_ipc::handle_request(
        &state,
        "test-rc71-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "identities", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        en_id.error.is_none(),
        "enable identities failed: {:?}",
        en_id.error
    );
    recv_plugin_changed(&mut gw_rx, "identities", true).await;

    let cap_active = daemon_ipc::handle_request(
        &state,
        "test-rc71-tok",
        ipc_query(
            "plugin.db.capability_token",
            json!({ "capability": "gateway.remote" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(cap_active.error.is_none(), "{:?}", cap_active.error);
    assert_eq!(
        cap_active.result.as_ref().unwrap()["identitiesPluginActive"],
        json!(true),
        "identitiesPluginActive must be true after identities is enabled"
    );

    // 3. Call RPC `"register"` for a fresh agent and verify `identities_directory_v1` is
    //    materialized IMMEDIATELY on return (zero sleep / zero polling).
    let reg_req = RegisterRequest {
        client_key: "ck_fresh_rc71_agent".into(),
        project: "default".into(),
        name: Some("fresh-rc71-agent".into()),
        harness: HarnessId::new("codex").unwrap(),
        cwd: Some("/tmp".into()),
        tier: Tier::Agent,
        kind: Some(Kind::Agent),
        locality: Locality::Local,
        agent_id: None,
        runtime_credential: None,
        harness_session_id: String::new(),
        access: None,
        role: None,
    };
    let resp = route_request(
        &state,
        None,
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: Some(RequestId::Num(1)),
            method: "register".into(),
            params: Some(serde_json::to_value(&reg_req).unwrap()),
        },
    )
    .await;
    assert!(resp.error.is_none(), "register failed: {:?}", resp.error);
    let reg_out: RegisterResponse =
        serde_json::from_value(resp.result.expect("register result")).unwrap();
    let agent_id = reg_out
        .agent_id
        .as_ref()
        .expect("fresh agent registration must return agent_id")
        .0
        .clone();
    let session_id = reg_out.session_id.0.clone();

    // Immediate zero-delay query on `identities_directory_v1`:
    let conn = store.identity_conn();
    let mut rows = conn
        .query(
            "SELECT agent_id, name, active_session_id FROM identities_directory_v1 WHERE agent_id = ?",
            [agent_id.as_str()],
        )
        .await
        .expect("query identities_directory_v1");
    let row = rows
        .next()
        .await
        .unwrap()
        .expect("identities_directory_v1 row must exist immediately after register returns");
    assert_eq!(row.get::<String>(0).unwrap(), agent_id);
    assert_eq!(row.get::<String>(1).unwrap(), "fresh-rc71-agent");
    assert_eq!(row.get::<String>(2).unwrap(), session_id);

    // 4. Register a non-agent `Kind::Human` session -> must NOT insert a spurious agent row.
    let human_req = RegisterRequest {
        client_key: "ck_human_rc71".into(),
        project: "default".into(),
        name: Some("owner-browser".into()),
        harness: HarnessId::new("codex").unwrap(),
        cwd: None,
        tier: Tier::Agent,
        kind: Some(Kind::Human),
        locality: Locality::Local,
        agent_id: None,
        runtime_credential: None,
        harness_session_id: String::new(),
        access: None,
        role: None,
    };
    let human_resp = route_request(
        &state,
        None,
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: Some(RequestId::Num(2)),
            method: "register".into(),
            params: Some(serde_json::to_value(&human_req).unwrap()),
        },
    )
    .await;
    assert!(
        human_resp.error.is_none(),
        "human register failed: {:?}",
        human_resp.error
    );
    let mut count_rows = conn
        .query("SELECT COUNT(*) FROM identities_directory_v1", ())
        .await
        .unwrap();
    let count: i64 = count_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        count, 1,
        "human registration without agent_id must not create an agent directory row"
    );

    // 5. Disable `identities` -> live `plugin.changed(active=false)` frame + token flag false.
    let dis_id = daemon_ipc::handle_request(
        &state,
        "test-rc71-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "identities" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        dis_id.error.is_none(),
        "disable identities failed: {:?}",
        dis_id.error
    );
    recv_plugin_changed(&mut gw_rx, "identities", false).await;

    let cap_after = daemon_ipc::handle_request(
        &state,
        "test-rc71-tok",
        ipc_query(
            "plugin.db.capability_token",
            json!({ "capability": "gateway.remote" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(cap_after.error.is_none(), "{:?}", cap_after.error);
    assert_eq!(
        cap_after.result.as_ref().unwrap()["identitiesPluginActive"],
        json!(false),
        "identitiesPluginActive must flip back to false after disable"
    );
}
