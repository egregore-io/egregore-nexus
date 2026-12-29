//! Tests for headed OpenCode direct-provider routing when unattached and
//! native plugin-bridge 429 / rate-limit forwarding to Lens.

use std::process::Command;
use std::sync::Arc;

use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
use nexus::daemon::proxy_control::opencode_route::{
    providers_env_for_account, OPENCODE_PROXY_PROVIDERS_ALL, OPENCODE_PROXY_PROVIDERS_UNATTACHED,
};
use nexus::daemon::services::ws_sink::WsSink;
use nexus_contracts::{AgentUpdateKind, SessionId, WsEvent};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[test]
fn unattached_opencode_keeps_other_providers_on_proxy_and_leaves_opencode_direct() {
    let unattached = providers_env_for_account(false);
    assert_eq!(unattached, OPENCODE_PROXY_PROVIDERS_UNATTACHED);
    assert!(
        !unattached.split(',').any(|p| p == "opencode"),
        "unattached OpenCode must not proxy provider 'opencode': {unattached}"
    );
    for other in ["openai", "opencode-go", "zai-coding-plan", "zai"] {
        assert!(
            unattached.split(',').any(|p| p == other),
            "other provider '{other}' must remain on proxy when unattached"
        );
    }

    let attached = providers_env_for_account(true);
    assert_eq!(attached, OPENCODE_PROXY_PROVIDERS_ALL);
    assert!(
        attached.split(',').any(|p| p == "opencode"),
        "attached OpenCode must route provider 'opencode' through proxy"
    );

    // Exercise real serve.mjs with NEXUS_PROXY_OPENCODE_PROVIDERS = unattached vs attached.
    let serve_mjs =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../harness/opencode/src/serve.mjs");
    let run_probe = |providers_env: &str| -> serde_json::Value {
        let script = format!(
            r#"
            import {{ readFileSync }} from 'node:fs';
            import {{ mkdtempSync, rmSync }} from 'node:fs';
            import {{ tmpdir }} from 'node:os';
            import {{ join }} from 'node:path';
            const dir = mkdtempSync(join(tmpdir(), 'oc-direct-probe-'));
            Object.assign(process.env, {{
              NEXUS_OPENCODE_BRIDGE_URL: 'http://127.0.0.1:9',
              NEXUS_OPENCODE_BRIDGE_TOKEN: 'tok',
              NEXUS_OPENCODE_PLUGIN_PATH: join(dir, 'plugin.js'),
              NEXUS_OPENCODE_HOME: dir,
              NEXUS_OPENCODE_BIN: '/bin/true',
              NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL: '1',
              NEXUS_PROXY_OPENCODE_BASE_URL: 'http://127.0.0.1:41234/a/deadbeef/opencode/v1',
              NEXUS_PROXY_OPENCODE_PROVIDERS: {providers_json},
            }});
            globalThis.capture = (_bin, _args, options) => {{
              process.stdout.write(options.env.OPENCODE_CONFIG_CONTENT);
              rmSync(dir, {{ recursive: true, force: true }});
              process.exit(0);
            }};
            const src = readFileSync(process.argv[1], 'utf8')
              .replace('import {{ spawn }} from "node:child_process";', 'const spawn = globalThis.capture;');
            const modUrl = 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
            import(modUrl);
            "#,
            providers_json = serde_json::to_string(providers_env).unwrap(),
        );
        let output = Command::new("node")
            .arg("--input-type=module")
            .arg("-e")
            .arg(&script)
            .arg(&serve_mjs)
            .output()
            .expect("node must run serve.mjs probe");
        assert!(
            output.status.success(),
            "serve.mjs probe failed: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("parse OPENCODE_CONFIG_CONTENT")
    };

    let unattached_cfg = run_probe(unattached);
    assert!(
        unattached_cfg["provider"].get("opencode").is_none(),
        "unattached OpenCode must NOT rewrite provider.opencode.options.baseURL: {unattached_cfg}"
    );
    assert_eq!(
        unattached_cfg["provider"]["openai"]["options"]["baseURL"].as_str(),
        Some("http://127.0.0.1:41234/a/deadbeef/opencode/v1/openai")
    );
    assert_eq!(
        unattached_cfg["provider"]["opencode-go"]["options"]["baseURL"].as_str(),
        Some("http://127.0.0.1:41234/a/deadbeef/opencode/v1/opencode-go")
    );

    let attached_cfg = run_probe(attached);
    assert_eq!(
        attached_cfg["provider"]["opencode"]["options"]["baseURL"].as_str(),
        Some("http://127.0.0.1:41234/a/deadbeef/opencode/v1/opencode")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_plugin_bridge_forwards_429_rate_limit_as_quota_exhausted_update() {
    let ws = WsSink::new(64, None);
    let mut rx = ws.subscribe();
    let session_id = SessionId("s_opencode_direct_429".into());
    let bridge = OpenCodePluginBridge::start(
        session_id.clone(),
        Arc::new(ws),
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .expect("start opencode plugin bridge");

    // Register a live turn and report a 429 rate-limit provider error via the bridge HTTP endpoint.
    let endpoint = bridge.endpoint().clone();
    let (turn_id, _completion_rx) = bridge.register_turn_for_test();
    let body = serde_json::to_string(&json!({
        "error": "Free usage limit reached",
        "providerError": {
            "reason": "rate_limit",
            "status": 429,
            "retryAfterMs": 3600000,
            "provider": "opencode",
            "model": "big-pickle"
        }
    }))
    .unwrap();
    let addr = endpoint
        .base_url()
        .strip_prefix("http://")
        .expect("loopback http url");
    let mut stream = TcpStream::connect(addr).await.expect("connect bridge");
    let raw_req = format!(
        "POST /turn/{turn_id}/error HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        endpoint.token(),
        body.len(),
        body
    );
    stream.write_all(raw_req.as_bytes()).await.unwrap();
    let mut resp_buf = String::new();
    stream.read_to_string(&mut resp_buf).await.unwrap();
    assert!(
        resp_buf.starts_with("HTTP/1.1 204"),
        "expected 204 from /turn/:id/error, got: {resp_buf}"
    );

    let quota_event = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while let Ok(notif) = rx.recv().await {
            if let Some(Ok(WsEvent::AgentUpdate { kind, data, .. })) =
                notif.params.map(serde_json::from_value::<WsEvent>)
            {
                if kind == AgentUpdateKind::DeliveryStatus
                    && data.get("kind").and_then(|v| v.as_str()) == Some("proxy_error")
                {
                    return Some(data);
                }
            }
        }
        None
    })
    .await
    .expect("proxy_error quota update must arrive within 2s")
    .expect("expected proxy_error DeliveryStatus event");

    assert_eq!(quota_event["kind"].as_str(), Some("proxy_error"));
    assert_eq!(quota_event["state"].as_str(), Some("failed"));
    assert_eq!(quota_event["tier"].as_str(), Some("proxy"));
    assert_eq!(quota_event["errorKind"].as_str(), Some("rate_limit"));
    assert_eq!(quota_event["status"].as_u64(), Some(429));
    assert_eq!(quota_event["quotaExhausted"].as_bool(), Some(true));
    assert!(quota_event["ts"].as_i64().unwrap_or(0) > 0);
    assert_eq!(quota_event["harness"].as_str(), Some("opencode"));
    assert_eq!(quota_event["provider"].as_str(), Some("opencode"));
    assert_eq!(quota_event["model"].as_str(), Some("big-pickle"));
    assert_eq!(
        quota_event["source"].as_str(),
        Some("opencode_plugin_bridge")
    );
}
