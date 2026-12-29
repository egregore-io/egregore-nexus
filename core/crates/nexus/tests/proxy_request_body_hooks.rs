//! Integration tests for opt-in `proxy.request` body hooks in Nexus core:
//! 1. Manifest validation for `includeBody` / `maxBodyBytes` and auth-plugin prohibition.
//! 2. Ordered chaining: non-opting hooks never see `bodyBase64`, opting hooks chain
//!    `replaceBodyBase64` in `(order, plugin_id)` order, `accounts.provider` runs strictly
//!    last without body access/mutation, and `hookChanges` audits non-auth mutations/stops.
//! 3. Concurrent body worker pool: a slow worker body hook holds up only its own exchange.
//! 4. Pre-send idempotent `StepStamp` allocation on `plugin.proxy.evaluate_request` matches
//!    `RawStreamHub::ingest` identically across retries.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use nexus::cli::plugin_registry::{
    add_plugin, validate_manifest, ExtensionPointKind, PluginExtensionPointBinding, PluginFailMode,
    PluginLifecycleHooks, PluginManifest, PluginRequires, PluginTier, PluginTransportMode,
    ACCOUNTS_PROVIDER_CAPABILITY, HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES, PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::plugin_runtime::ProxyHookChange;
use nexus::daemon::proxy_control::raw_stream::{RawStreamHub, RawStreamRecord};
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::ConversationSteps;
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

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
        token: "body-hook-test-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn make_manifest(
    plugin_id: &str,
    capabilities: Vec<String>,
    provides: Vec<PluginExtensionPointBinding>,
) -> PluginManifest {
    let binary = format!("bin/{plugin_id}");
    let mut files = BTreeMap::new();
    files.insert(binary.clone(), "a".repeat(64));
    PluginManifest {
        schema_version: 2,
        id: plugin_id.to_string(),
        package: format!("test-{plugin_id}"),
        version: "0.1.0".to_string(),
        display_name: Some(plugin_id.to_string()),
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands: Vec::new(),
        binary,
        state_dir: Some(plugin_id.to_string()),
        requires: PluginRequires::default(),
        dependencies: Vec::new(),
        storage: None,
        provides,
        hooks: Vec::new(),
        lifecycle_states: Vec::new(),
        lifecycle: PluginLifecycleHooks::default(),
        capabilities,
        files,
        provider_protocol: None,
    }
}

async fn install_and_enable_plugin(
    staging_root: &Path,
    nexus_home: &Path,
    nexus_bin: &Path,
    state: &AppState,
    mut manifest: PluginManifest,
    script: &str,
) {
    let pkg = staging_root.join(format!("pkg-{}", manifest.id));
    let bin_path = pkg.join(&manifest.binary);
    fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
    fs::write(&bin_path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(script.as_bytes()));
    manifest.files.insert(manifest.binary.clone(), digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let plugin_id = manifest.id.clone();
    add_plugin(nexus_home, pkg.to_str().unwrap(), None, true, true, nexus_bin)
        .await
        .unwrap();
    state
        .plugin_manager
        .enable_plugin(&plugin_id, true, nexus_bin)
        .await
        .unwrap();
}

async fn make_test_state(root: &Path) -> (PathBuf, PathBuf, AppState) {
    let nexus_home = root.join("home");
    fs::create_dir_all(&nexus_home).unwrap();
    let db_path = nexus_home.join("nexus.db");
    let nexus_bin = root.join("nexus-bin");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());
    ConversationSteps::new(&compat)
        .ensure_schema()
        .await
        .unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(compat, &cfg)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    (nexus_home, nexus_bin, state)
}

#[test]
fn manifest_validation_enforces_body_hook_boundaries() {
    let valid = make_manifest(
        "body-check",
        vec![],
        vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyRequest,
            rpc: "hook.inspect".into(),
            transport: PluginTransportMode::Worker,
            order: 10,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Closed,
            tool_prefix: None,
            include_body: true,
            max_body_bytes: Some(1024 * 1024),
        }],
    );
    validate_manifest(&valid).expect("valid opt-in body hook manifest");

    let wrong_point = make_manifest(
        "body-wrong-point",
        vec![],
        vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyResponse,
            rpc: "hook.resp".into(),
            transport: PluginTransportMode::Worker,
            order: 10,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Open,
            tool_prefix: None,
            include_body: true,
            max_body_bytes: None,
        }],
    );
    let err = validate_manifest(&wrong_point).unwrap_err();
    assert!(err.message.contains("proxy.request"), "unexpected err: {}", err.message);

    let auth_with_body = make_manifest(
        "auth-body-forbidden",
        vec![ACCOUNTS_PROVIDER_CAPABILITY.to_string()],
        vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyRequest,
            rpc: "auth.inject".into(),
            transport: PluginTransportMode::Worker,
            order: 100,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Closed,
            tool_prefix: None,
            include_body: true,
            max_body_bytes: None,
        }],
    );
    let err = validate_manifest(&auth_with_body).unwrap_err();
    assert!(err.message.contains("accounts.provider"), "unexpected err: {}", err.message);

    let zero_limit = make_manifest(
        "body-zero-limit",
        vec![],
        vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyRequest,
            rpc: "hook.zero".into(),
            transport: PluginTransportMode::Worker,
            order: 10,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Open,
            tool_prefix: None,
            include_body: true,
            max_body_bytes: Some(0),
        }],
    );
    let err = validate_manifest(&zero_limit).unwrap_err();
    assert!(err.message.contains("maxBodyBytes"), "unexpected err: {}", err.message);

    let over_cap = make_manifest(
        "body-over-cap",
        vec![],
        vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyRequest,
            rpc: "hook.over".into(),
            transport: PluginTransportMode::Worker,
            order: 10,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Open,
            tool_prefix: None,
            include_body: true,
            max_body_bytes: Some(HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES + 1),
        }],
    );
    let err = validate_manifest(&over_cap).unwrap_err();
    assert!(err.message.contains("maxBodyBytes"), "unexpected err: {}", err.message);
}

#[tokio::test]
async fn ordered_body_chain_auth_last_and_audit_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let (nexus_home, nexus_bin, state) = make_test_state(tmp.path()).await;

    // Plugin 1 (order 10, includeBody: false): must NOT receive bodyBase64.
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "header-observer",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "observe".into(),
                transport: PluginTransportMode::Worker,
                order: 10,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            }],
        ),
        r#"#!/usr/bin/env python3
import json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    params = req.get("params") or {}
    if "bodyBase64" in params:
        res = {"allow": False, "reason": "body leaked to non-opting hook"}
    else:
        res = {"allow": True, "headersSet": {"x-stage-one": "ok"}}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // Plugin 2 (order 20, includeBody: true): appends "|mutA".
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "body-mutator-a",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "mut_a".into(),
                transport: PluginTransportMode::Worker,
                order: 20,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: true,
                max_body_bytes: Some(1024 * 1024),
            }],
        ),
        r#"#!/usr/bin/env python3
import base64, json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    params = req.get("params") or {}
    prev = base64.b64decode(params.get("bodyBase64", ""))
    nxt = base64.b64encode(prev + b"|mutA").decode("ascii")
    res = {"allow": True, "reason": "append A", "replaceBodyBase64": nxt}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // Plugin 3 (order 30, includeBody: true): observes mutA output and appends "|mutB".
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "body-mutator-b",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "mut_b".into(),
                transport: PluginTransportMode::Worker,
                order: 30,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: true,
                max_body_bytes: Some(2 * 1024 * 1024),
            }],
        ),
        r#"#!/usr/bin/env python3
import base64, json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    params = req.get("params") or {}
    prev = base64.b64decode(params.get("bodyBase64", ""))
    nxt = base64.b64encode(prev + b"|mutB").decode("ascii")
    res = {"allow": True, "reason": "append B", "replaceBodyBase64": nxt}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // Auth plugin (order 1, accounts.provider): must run LAST, must NOT see bodyBase64.
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "auth-injector",
            vec![ACCOUNTS_PROVIDER_CAPABILITY.to_string()],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "auth".into(),
                transport: PluginTransportMode::Worker,
                order: 1,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            }],
        ),
        r#"#!/usr/bin/env python3
import json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    params = req.get("params") or {}
    headers = params.get("headers") or []
    has_stage_one = any(k.lower() == "x-stage-one" and v == "ok" for k, v in headers)
    if "bodyBase64" in params:
        res = {"allow": False, "reason": "body leaked to auth hook"}
    elif not has_stage_one:
        res = {"allow": False, "reason": "auth ran before non-auth hook"}
    else:
        res = {"allow": True, "headersSet": {"authorization": "Bearer auth-secret"}}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // 1. Call without body -> core returns needBody: true with max limit (2 MiB).
    let bounce = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "exchangeId": "ex_chain",
            "method": "POST",
            "path": "/v1/messages",
            "headers": [],
            "bodyIncluded": false
        }))
        .await
        .expect("needBody bounce");
    assert!(bounce.need_body);
    assert!(bounce.request_include_body);
    assert_eq!(bounce.request_max_body_bytes, Some(2 * 1024 * 1024));

    // 2. Call with body -> ordered chain mutates body and runs auth strictly last.
    let initial_b64 = base64::engine::general_purpose::STANDARD.encode(b"start");
    let decision = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "exchangeId": "ex_chain",
            "method": "POST",
            "path": "/v1/messages",
            "headers": [],
            "bodyIncluded": true,
            "bodyBase64": initial_b64,
            "contentEncoding": "gzip"
        }))
        .await
        .expect("full body chain");
    assert!(decision.allow, "reason: {:?}", decision.reason);
    assert!(!decision.need_body);
    assert!(decision.clear_content_encoding);
    let final_body = base64::engine::general_purpose::STANDARD
        .decode(decision.replace_body_base64.as_deref().unwrap())
        .unwrap();
    assert_eq!(final_body, b"start|mutA|mutB");
    assert_eq!(
        decision.headers_set.get("authorization").map(String::as_str),
        Some("Bearer auth-secret")
    );
    assert!(decision.redact_headers.contains(&"authorization".to_string()));

    let audit_ids: Vec<&str> = decision
        .hook_changes
        .iter()
        .map(|c| c.plugin_id.as_str())
        .collect();
    assert_eq!(
        audit_ids,
        vec!["header-observer", "body-mutator-a", "body-mutator-b"]
    );
    assert!(!decision.hook_changes[0].body_changed);
    assert!(decision.hook_changes[1].body_changed);
    assert!(decision.hook_changes[2].body_changed);

    state
        .plugin_runtime
        .workers()
        .stop_all_workers_with_budget(Duration::from_secs(2))
        .await;
}

#[tokio::test]
async fn slow_worker_body_hook_isolates_to_its_own_exchange() {
    let tmp = tempfile::tempdir().unwrap();
    let (nexus_home, nexus_bin, state) = make_test_state(tmp.path()).await;

    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "slow-body-worker",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "inspect".into(),
                transport: PluginTransportMode::Worker,
                order: 10,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: true,
                max_body_bytes: Some(65536),
            }],
        ),
        r#"#!/usr/bin/env python3
import base64, json, sys, time
for raw in sys.stdin:
    req = json.loads(raw)
    body = base64.b64decode((req.get("params") or {}).get("bodyBase64", ""))
    if body == b"slow":
        time.sleep(0.6)
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"allow": True}}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    let rt_slow = Arc::clone(&state.plugin_runtime);
    let slow_task = tokio::spawn(async move {
        rt_slow
            .dispatch_proxy_request(json!({
                "exchangeId": "ex_slow",
                "method": "POST",
                "path": "/v1/messages",
                "headers": [],
                "bodyIncluded": true,
                "bodyBase64": base64::engine::general_purpose::STANDARD.encode(b"slow"),
            }))
            .await
            .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(60)).await;
    let fast_start = Instant::now();
    let fast_decision = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "exchangeId": "ex_fast",
            "method": "POST",
            "path": "/v1/messages",
            "headers": [],
            "bodyIncluded": true,
            "bodyBase64": base64::engine::general_purpose::STANDARD.encode(b"fast"),
        }))
        .await
        .unwrap();
    let fast_elapsed = fast_start.elapsed();
    assert!(fast_decision.allow);
    assert!(
        fast_elapsed < Duration::from_millis(350),
        "fast exchange took {fast_elapsed:?} behind slow worker body hook"
    );

    assert!(slow_task.await.unwrap().allow);
    state
        .plugin_runtime
        .workers()
        .stop_all_workers_with_budget(Duration::from_secs(2))
        .await;
}

#[tokio::test]
async fn evaluate_request_allocates_idempotent_step_matching_raw_stream_hub() {
    let tmp = tempfile::tempdir().unwrap();
    let (_nexus_home, _nexus_bin, state) = make_test_state(tmp.path()).await;

    let initial_reply = daemon_ipc::handle_request(
        &state,
        "body-hook-test-tok",
        ipc_query(
            "plugin.proxy.evaluate_request",
            json!({
                "exchangeId": "ex_step_sync",
                "bindingId": "bind_1",
                "sessionId": "s_step_test",
                "agentId": "a_s_step_test",
                "method": "POST",
                "path": "/v1/messages",
                "headers": [],
                "retryAttempt": 0,
                "binding": { "labels": { "turnId": "turn_sync_1" } }
            }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        initial_reply.error.is_none(),
        "unexpected error: {:?}",
        initial_reply.error
    );
    let initial_step = initial_reply.result.unwrap()["step"].clone();
    let step_num = initial_step["stepNumber"]
        .as_u64()
        .expect("stepNumber allocated");
    assert!(step_num >= 1_000_000_000);
    assert_eq!(initial_step["turnId"], json!("turn_sync_1"));

    // Retry attempt 1 for the same exchangeId gets the exact same StepStamp.
    let retry_reply = daemon_ipc::handle_request(
        &state,
        "body-hook-test-tok",
        ipc_query(
            "plugin.proxy.evaluate_request",
            json!({
                "exchangeId": "ex_step_sync",
                "bindingId": "bind_1",
                "sessionId": "s_step_test",
                "agentId": "a_s_step_test",
                "method": "POST",
                "path": "/v1/messages",
                "headers": [],
                "retryAttempt": 1,
                "binding": { "labels": { "turnId": "turn_sync_1" } }
            }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        retry_reply.error.is_none(),
        "unexpected error: {:?}",
        retry_reply.error
    );
    assert_eq!(retry_reply.result.unwrap()["step"], initial_step);

    // RawStreamHub::ingest preserves the pre-allocated StepStamp identically.
    let stamped_rec = state
        .proxy_raw_stream
        .ingest(
            &state,
            RawStreamRecord::Start {
                number: 1,
                exchange_id: "ex_step_sync".to_string(),
                binding_id: "bind_1".to_string(),
                ts: 1700000000000,
                method: "POST".to_string(),
                path: "/v1/messages".to_string(),
                query: String::new(),
                headers: vec![],
                caller: None,
                step: Some(serde_json::from_value(initial_step.clone()).unwrap()),
                hook_changes: Vec::new(),
                before_headers: None,
                before_body_base64: None,
                before_body_omitted: false,
                before_body_bytes: None,
                before_body_sha256: None,
            },
        )
        .await;
    match stamped_rec {
        RawStreamRecord::Start { step, .. } => {
            assert_eq!(step.unwrap().step_number, step_num);
        }
        other => panic!("expected Start, got {other:?}"),
    }

    let stored = ConversationSteps::new(&state.store)
        .list_steps("s_step_test", None, 0, 10)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].step_number, step_num);
}

#[tokio::test]
async fn retry_attempt_skips_fail_closed_body_hook_and_runs_auth_with_append_redaction() {
    let tmp = tempfile::tempdir().unwrap();
    let (nexus_home, nexus_bin, state) = make_test_state(tmp.path()).await;

    // Fail-closed body hook that unconditionally returns replaceBodyBase64 when called.
    // On retryAttempt > 0 it MUST be skipped so it neither fails closed nor errors out.
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "closed-body-hook",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "inspect".into(),
                transport: PluginTransportMode::Worker,
                order: 10,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: true,
                max_body_bytes: Some(1024),
            }],
        ),
        r#"#!/usr/bin/env python3
import base64, json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    params = req.get("params") or {}
    if params.get("retryAttempt", 0) > 0:
        res = {"allow": False, "reason": "body hook must not run on retry"}
    else:
        nxt = base64.b64encode(b"mutated").decode("ascii")
        res = {"allow": True, "replaceBodyBase64": nxt}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // Auth hook that appends a custom secret header via headersAppend.
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "auth-append",
            vec![ACCOUNTS_PROVIDER_CAPABILITY.to_string()],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "auth".into(),
                transport: PluginTransportMode::Worker,
                order: 50,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            }],
        ),
        r#"#!/usr/bin/env python3
import json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    res = {"allow": True, "headersAppend": {"X-Auth-Append": "secret-val"}}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // 1. JSON null for bodyBase64 must NOT count as bodyIncluded; core must still request needBody.
    let null_bounce = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "exchangeId": "ex_null_body",
            "method": "POST",
            "path": "/v1/messages",
            "headers": [],
            "bodyBase64": null
        }))
        .await
        .expect("null body bounce");
    assert!(null_bounce.need_body, "bodyBase64: null must trigger needBody");

    // 2. retryAttempt: 1 skips the fail-closed body hook and succeeds with auth header redaction.
    let retry_decision = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "exchangeId": "ex_retry",
            "method": "POST",
            "path": "/v1/messages",
            "headers": [],
            "retryAttempt": 1
        }))
        .await
        .expect("retryAttempt > 0 must succeed with fail-closed body hook installed");
    assert!(retry_decision.allow, "reason: {:?}", retry_decision.reason);
    assert!(!retry_decision.need_body);
    assert!(
        retry_decision
            .redact_headers
            .contains(&"x-auth-append".to_string()),
        "headersAppend key from accounts.provider must be auto-redacted: {:?}",
        retry_decision.redact_headers
    );

    state
        .plugin_runtime
        .workers()
        .stop_all_workers_with_budget(Duration::from_secs(2))
        .await;
}

#[tokio::test]
async fn per_binding_max_body_bytes_enforced_across_heterogeneous_hooks() {
    let tmp = tempfile::tempdir().unwrap();
    let (nexus_home, nexus_bin, state) = make_test_state(tmp.path()).await;

    // Hook A: fail-open with small 16-byte cap.
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "small-open-hook",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "inspect".into(),
                transport: PluginTransportMode::Worker,
                order: 10,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Open,
                tool_prefix: None,
                include_body: true,
                max_body_bytes: Some(16),
            }],
        ),
        r#"#!/usr/bin/env python3
import json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    res = {"allow": False, "reason": "small-open-hook should have been skipped for >16B body"}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // Hook B: fail-closed with large 1024-byte cap.
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "large-closed-hook",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "inspect".into(),
                transport: PluginTransportMode::Worker,
                order: 20,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: true,
                max_body_bytes: Some(1024),
            }],
        ),
        r#"#!/usr/bin/env python3
import json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    res = {"allow": True, "headersSet": {"x-large-saw-it": "yes"}}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // 64-byte payload exceeds small-open-hook (16B) so it is skipped, while large-closed-hook runs.
    let body_64 = base64::engine::general_purpose::STANDARD.encode([b'x'; 64]);
    let decision = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "exchangeId": "ex_hetero",
            "method": "POST",
            "path": "/v1/messages",
            "headers": [],
            "bodyIncluded": true,
            "bodyBase64": body_64
        }))
        .await
        .expect("heterogeneous maxBodyBytes");
    assert!(decision.allow, "reason: {:?}", decision.reason);
    assert_eq!(
        decision.headers_set.get("x-large-saw-it").map(String::as_str),
        Some("yes")
    );

    // Now install Hook C: fail-closed with 32-byte cap -> 64-byte body must be refused 413!
    install_and_enable_plugin(
        tmp.path(),
        &nexus_home,
        &nexus_bin,
        &state,
        make_manifest(
            "small-closed-hook",
            vec![],
            vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "inspect".into(),
                transport: PluginTransportMode::Worker,
                order: 30,
                timeout_ms: 5_000,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: true,
                max_body_bytes: Some(32),
            }],
        ),
        r#"#!/usr/bin/env python3
import json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": {"allow": True}}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    let refused = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "exchangeId": "ex_hetero_closed",
            "method": "POST",
            "path": "/v1/messages",
            "headers": [],
            "bodyIncluded": true,
            "bodyBase64": body_64
        }))
        .await
        .expect("heterogeneous closed maxBodyBytes");
    assert!(!refused.allow);
    assert_eq!(refused.status, Some(413));
    assert_eq!(refused.actor.as_deref(), Some("small-closed-hook"));

    state
        .plugin_runtime
        .workers()
        .stop_all_workers_with_budget(Duration::from_secs(2))
        .await;
}

#[tokio::test]
async fn raw_stream_ring_evicts_large_before_body_start_records_under_byte_cap() {
    let tmp = tempfile::tempdir().unwrap();
    let (_nexus_home, _nexus_bin, state) = make_test_state(tmp.path()).await;

    // Small 512 KiB byte cap with generous record count cap (64).
    // If approx_bytes ignored beforeBodyBase64 / beforeHeaders / hookChanges, all 6
    // 200 KiB records would be retained; accounting for them must evict down to <= 2.
    let hub = RawStreamHub::with_limits(64, 512 * 1024);
    let big_body = "A".repeat(200 * 1024);
    for i in 0..6u64 {
        hub.ingest(
            &state,
            RawStreamRecord::Start {
                number: 0,
                exchange_id: format!("ex_ring_{i}"),
                binding_id: "bind_ring".to_string(),
                ts: 1_700_000_000_000 + i as i64,
                method: "POST".to_string(),
                path: "/v1/messages".to_string(),
                query: String::new(),
                headers: vec![("content-type".into(), "application/json".into())],
                caller: None,
                step: None,
                hook_changes: vec![ProxyHookChange {
                    plugin_id: "audit-hook".into(),
                    action: "modified".into(),
                    reason: Some("rewrote payload".into()),
                    body_changed: true,
                    headers_changed: false,
                    upstream_changed: false,
                }],
                before_headers: Some(vec![("x-orig".into(), "v".repeat(2048))]),
                before_body_base64: Some(big_body.clone()),
                before_body_omitted: false,
                before_body_bytes: None,
                before_body_sha256: None,
            },
        )
        .await;
    }

    let (records, last) = hub.read_after(0, 64);
    assert_eq!(last, 6);
    assert!(
        records.len() <= 2,
        "ring must evict old large Start records under 512 KiB cap (retained {})",
        records.len()
    );
    assert_eq!(
        records.last().and_then(RawStreamRecord::exchange_id),
        Some("ex_ring_5"),
        "newest large Start record must remain readable"
    );
}

#[tokio::test]
async fn raw_stream_start_roundtrips_bounded_pre_hook_omission_metadata() {
    let tmp = tempfile::tempdir().unwrap();
    let (_nexus_home, _nexus_bin, state) = make_test_state(tmp.path()).await;

    let digest = "b".repeat(64);
    let wire = json!({
        "kind": "start",
        "number": 0,
        "exchangeId": "ex_large_omitted",
        "bindingId": "bind_large",
        "ts": 1_700_000_000_123i64,
        "method": "POST",
        "path": "/v1/messages",
        "query": "",
        "headers": [["content-type", "application/json"]],
        "hookChanges": [{
            "pluginId": "body-hook",
            "action": "modified",
            "reason": "trimmed",
            "bodyChanged": true,
            "headersChanged": false,
            "upstreamChanged": false
        }],
        "beforeBodyOmitted": true,
        "beforeBodyBytes": 13_631_488usize,
        "beforeBodySha256": digest
    });
    let parsed: RawStreamRecord =
        serde_json::from_value(wire).expect("parse bounded pre-hook start record");
    let hub = RawStreamHub::with_limits(16, 1024 * 1024);
    let stored = hub.ingest(&state, parsed).await;
    let (records, last) = hub.read_after(0, 16);
    assert_eq!(last, 1);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0], stored);

    let reencoded = serde_json::to_value(&records[0]).expect("serialize stored Start");
    assert_eq!(reencoded["beforeBodyOmitted"], json!(true));
    assert_eq!(reencoded["beforeBodyBytes"], json!(13_631_488));
    assert_eq!(reencoded["beforeBodySha256"], json!(digest));
    assert!(
        reencoded.get("beforeBodyBase64").is_none(),
        "omitted Start record must not carry beforeBodyBase64"
    );
}
