//! Consolidated Nexus permissions lane tests covering all four pillars:
//! 1. `HookDecisionBroker` publishes normalized `open` / `settled` / `expired` events onto the
//!    consolidated bus `sys.permissions` channel while preserving the single broker answer path.
//! 2. Central operator auto-approve policy evaluated inside `HookDecisionBroker` for ALL brokered
//!    paths (headed + headless), including the missing `rawInput` case (`codex-acp` MCP
//!    elicitations) and operator `ApprovalMode::SkipAll`.
//! 3. Headless ACP `elicitation/create` wired in `AcpEngine` (and advertised as `Native`).
//! 4. Headed `opencode` (`permission.asked` -> `/permission` -> broker), headed `hermes`
//!    (respecting operator `ApprovalMode` instead of hardcoding `off`, plus `approval_request`
//!    brokering), and headed `pi` honestly reporting `"approval not observable"`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use nexus::daemon::hook_decisions::{
    DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker,
};
use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
use nexus::harness_registry::pi_hook_capabilities;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::ApprovalMode;
use nexus_harness_core::{
    CapabilitySupport, HarnessMode, HookDecisionPort, PermissionDecisionOutcome,
    PermissionOptionKindSpec, PermissionOptionSpec, PermissionRequestRecord,
};
use nexus_harness_hermes::gateway_profile::{
    render_hermes_gateway_config_with_approval_mode,
};
use nexus_harness_hermes::hooks::hermes_hook_capabilities;
use nexus_harness_opencode::hooks::opencode_hook_capabilities;
use nexus_harness_telemetry::OPENCODE_PLUGIN_SOURCE;
use nexus_store::repos::consumer_bus::{ConsumerBus, Principal};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Default)]
struct NoopSink;

#[async_trait]
impl EventSink for NoopSink {
    async fn emit(&self, _event: WsEvent) {}
}

fn sample_permission_request(
    request_id: &str,
    harness: &str,
    mode: HarnessMode,
    tool_title: Option<&str>,
    raw_input: Option<Value>,
    deadline_ms: Option<u64>,
) -> PermissionRequestRecord {
    PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: "s_perm_test".to_string(),
        runtime_id: "s_perm_test".to_string(),
        harness: harness.to_string(),
        mode,
        tool_call_id: format!("tc_{request_id}"),
        tool_title: tool_title.map(str::to_string),
        options: vec![
            PermissionOptionSpec {
                option_id: "allow_once".to_string(),
                name: "Allow once".to_string(),
                kind: PermissionOptionKindSpec::AllowOnce,
            },
            PermissionOptionSpec {
                option_id: "reject_once".to_string(),
                name: "Reject".to_string(),
                kind: PermissionOptionKindSpec::RejectOnce,
            },
        ],
        deadline_ms,
        raw_input,
    }
}

async fn read_sys_permissions(store: &DaemonStore) -> Vec<Value> {
    let mut who = Principal::consumer("local-operator", "operator");
    who.operator = true;
    let now_ms = nexus_common::now();
    let res = ConsumerBus::new(store)
        .request(
            who,
            "receive",
            json!({ "channel": "sys.permissions", "cursor": 0 }),
            now_ms,
        )
        .await
        .expect("receive from sys.permissions must succeed");
    let deliveries = res["deliveries"].as_array().cloned().unwrap_or_default();
    deliveries
        .into_iter()
        .filter_map(|d| {
            let b64 = d.get("payload").and_then(Value::as_str)?;
            let bytes = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
            serde_json::from_slice::<Value>(&bytes).ok()
        })
        .collect()
}

#[tokio::test]
async fn broker_publishes_open_settled_and_expired_to_sys_permissions_channel() {
    let dir = tempdir().unwrap();
    let store = DaemonStore::open_in_dir(dir.path()).await.unwrap();
    let broker = Arc::new(HookDecisionBroker::open(dir.path().join("hook-decisions")).unwrap());
    broker.attach_consumer_bus_store(store.clone());

    // 1. Open -> published as "open" on sys.permissions
    let req1 = sample_permission_request(
        "req_lane_1",
        "codex",
        HarnessMode::HeadlessAcp,
        Some("Run shell command"),
        Some(json!({ "command": "ls" })),
        Some(30_000),
    );
    let broker_for_wait = broker.clone();
    let waiter = tokio::spawn(async move {
        broker_for_wait
            .request_permission_for_agent("a_bob", req1, None)
            .await
    });

    // Give async bus publish a moment to flush.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let open_events = read_sys_permissions(&store).await;
    assert!(
        open_events.iter().any(|ev| {
            ev["schemaVersion"] == 1
                && ev["event"] == "open"
                && ev["requestId"] == "req_lane_1"
                && ev["agentId"] == "a_bob"
                && ev["harness"] == "codex"
        }),
        "expected open event on sys.permissions, got: {open_events:?}"
    );

    // 2. Answer via single broker path -> published as "settled" on sys.permissions
    let reply = broker
        .respond_from_lens(
            "req_lane_1",
            "s_perm_test",
            "s_perm_test",
            DecisionReplyPayload::Permission {
                option_id: Some("allow_once".into()),
                cancelled: false,
            },
            "operator",
        )
        .await;
    assert!(matches!(reply, DecisionReplyResult::Admitted { .. }));
    let outcome = waiter.await.unwrap().unwrap();
    assert!(matches!(outcome, PermissionDecisionOutcome::Selected { .. }));

    tokio::time::sleep(Duration::from_millis(120)).await;
    let settled_events = read_sys_permissions(&store).await;
    assert!(
        settled_events.iter().any(|ev| {
            ev["event"] == "settled"
                && ev["requestId"] == "req_lane_1"
                && ev["settlement"]["status"] == "answered"
                && ev["settlement"]["optionId"] == "allow_once"
        }),
        "expected settled event on sys.permissions, got: {settled_events:?}"
    );

    // 3. Expire -> published as "expired" on sys.permissions
    let req2 = sample_permission_request(
        "req_lane_2",
        "claude",
        HarnessMode::Headed,
        Some("Bash"),
        Some(json!({ "command": "pwd" })),
        Some(40),
    );
    let res2 = broker.request_permission_for_agent("a_trisha", req2, None).await;
    assert!(res2.is_err());
    tokio::time::sleep(Duration::from_millis(120)).await;
    let expired_events = read_sys_permissions(&store).await;
    assert!(
        expired_events.iter().any(|ev| {
            ev["event"] == "expired"
                && ev["requestId"] == "req_lane_2"
                && ev["settlement"]["status"] == "expired"
        }),
        "expected expired event on sys.permissions, got: {expired_events:?}"
    );
}

#[tokio::test]
async fn broker_central_auto_approve_covers_headed_missing_raw_input_and_operator_skip_all() {
    let dir = tempdir().unwrap();
    let broker = Arc::new(HookDecisionBroker::open(dir.path().join("hook-decisions")).unwrap());

    // A. Headed nexus-bus MCP tool is auto-approved centrally (not just HeadlessAcp)
    let headed_bus = sample_permission_request(
        "req_headed_bus",
        "codex",
        HarnessMode::Headed,
        Some("mcp__nexus_bus__dm"),
        Some(json!({ "serverName": "nexus-bus", "toolName": "dm" })),
        Some(5_000),
    );
    let out = broker
        .request_permission_for_agent("a_bob", headed_bus, None)
        .await
        .expect("headed nexus-bus MCP must auto-approve centrally");
    assert!(matches!(
        out,
        PermissionDecisionOutcome::Selected { ref option_id, .. } if option_id == "allow_once"
    ));

    // B. Missing rawInput case (codex-acp MCP elicitation) with unambiguous nexus-bus tool title
    let missing_raw_input_bus = sample_permission_request(
        "req_codex_missing_raw",
        "codex",
        HarnessMode::HeadlessAcp,
        Some("mcp__nexus_bus__dm"),
        None,
        Some(5_000),
    );
    let out = broker
        .request_permission_for_agent("a_bob", missing_raw_input_bus, None)
        .await
        .expect("missing rawInput nexus-bus MCP tool must auto-approve centrally");
    assert!(matches!(
        out,
        PermissionDecisionOutcome::Selected { ref option_id, .. } if option_id == "allow_once"
    ));

    // C. Non-nexus-bus MCP tool with missing rawInput MUST NOT auto-approve (times out)
    let other_mcp = sample_permission_request(
        "req_other_mcp",
        "codex",
        HarnessMode::HeadlessAcp,
        Some("mcp__playwright__browser_click"),
        None,
        Some(60),
    );
    assert!(
        broker
            .request_permission_for_agent("a_bob", other_mcp, None)
            .await
            .is_err(),
        "non-nexus-bus MCP tool must NEVER auto-approve"
    );

    // D. Central operator ApprovalMode::SkipAll auto-approves ANY non-question permission request
    broker.attach_agent_approval_mode_lookup(Arc::new(|agent_id| {
        (agent_id == "a_skip_all").then_some(ApprovalMode::SkipAll)
    }));
    let shell_req = sample_permission_request(
        "req_skip_all_shell",
        "claude",
        HarnessMode::Headed,
        Some("Bash: git status"),
        Some(json!({ "command": "git status" })),
        Some(5_000),
    );
    let out = broker
        .request_permission_for_agent("a_skip_all", shell_req, None)
        .await
        .expect("operator SkipAll must auto-approve centrally for headed requests too");
    assert!(matches!(
        out,
        PermissionDecisionOutcome::Selected { ref answered_by, .. } if answered_by == "policy:operator-skip-all"
    ));
}

#[tokio::test]
async fn headed_opencode_hermes_and_pi_approval_surfaces_and_acp_elicitation_capabilities() {
    // 1. ACP elicitation/create advertised as Native on HeadlessAcp for opencode + hermes
    for caps in [
        opencode_hook_capabilities(HarnessMode::HeadlessAcp),
        hermes_hook_capabilities(HarnessMode::HeadlessAcp),
    ] {
        let entry = caps
            .entries
            .iter()
            .find(|e| e.event == "elicitation/create")
            .expect("elicitation/create capability entry");
        assert_eq!(entry.support, CapabilitySupport::Native);
    }

    // 2. Headed opencode: capability is Native, plugin intercepts permission.ask, bridge has /permission
    let oc_headed = opencode_hook_capabilities(HarnessMode::Headed);
    let oc_perm = oc_headed
        .entries
        .iter()
        .find(|e| e.event == "permission.asked")
        .expect("permission.asked entry");
    assert_eq!(oc_perm.support, CapabilitySupport::Native);
    assert!(
        OPENCODE_PLUGIN_SOURCE.contains("\"permission.ask\""),
        "opencode_plugin.mjs must wire permission.ask hook"
    );

    // Bridge /permission end-to-end with HookDecisionBroker
    let dir = tempdir().unwrap();
    let broker = Arc::new(HookDecisionBroker::open(dir.path().join("hook-decisions")).unwrap());
    broker.attach_agent_approval_mode_lookup(Arc::new(|_| Some(ApprovalMode::SkipAll)));
    let bridge = OpenCodePluginBridge::start(
        SessionId("s_oc_perm".into()),
        Arc::new(NoopSink),
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .unwrap();
    bridge.attach_decision_port(Arc::new(
        nexus::daemon::hook_decisions::AgentDecisionPort::new(broker.clone(), "a_oc"),
    ));
    let body = json!({
        "id": "perm_oc_1",
        "sessionID": "ses_native_1",
        "title": "Run bash",
        "type": "bash",
        "metadata": { "command": "ls" }
    })
    .to_string();
    let req_http = format!(
        "POST /permission HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        bridge.token(),
        body.len(),
        body
    );
    let mut stream = TcpStream::connect(bridge.listen_addr()).await.unwrap();
    stream.write_all(req_http.as_bytes()).await.unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.unwrap();
    assert!(resp.contains("200 OK"), "expected 200 OK from /permission: {resp}");
    assert!(resp.contains("\"allow\""), "expected allow response: {resp}");

    // 3. Headed hermes: gateway config respects operator ApprovalMode instead of hardcoding off
    let cfg_ask = render_hermes_gateway_config_with_approval_mode(
        "",
        serde_yaml::Mapping::new(),
        None,
        Some(ApprovalMode::Ask),
    )
    .unwrap();
    assert!(cfg_ask.contains("mode: manual"), "Ask must map to manual: {cfg_ask}");
    let cfg_auto = render_hermes_gateway_config_with_approval_mode(
        "",
        serde_yaml::Mapping::new(),
        None,
        Some(ApprovalMode::Auto),
    )
    .unwrap();
    assert!(cfg_auto.contains("mode: smart"), "Auto must map to smart: {cfg_auto}");
    let cfg_skip = render_hermes_gateway_config_with_approval_mode(
        "",
        serde_yaml::Mapping::new(),
        None,
        Some(ApprovalMode::SkipAll),
    )
    .unwrap();
    assert!(cfg_skip.contains("mode: off"), "SkipAll must map to off: {cfg_skip}");

    // 4. Headed pi: honestly reports Impossible / "approval not observable"
    let pi_caps = pi_hook_capabilities(HarnessMode::Headed);
    let pi_perm = pi_caps
        .entries
        .iter()
        .find(|e| e.event == "approval")
        .expect("pi headed approval capability entry");
    match &pi_perm.support {
        CapabilitySupport::Impossible => {}
        CapabilitySupport::Unavailable { reason } => {
            assert!(
                reason.to_ascii_lowercase().contains("approval not observable"),
                "pi must surface 'approval not observable': {reason}"
            );
        }
        other => panic!("pi headed approval must not claim support: {other:?}"),
    }
    assert!(
        pi_caps
            .entries
            .iter()
            .any(|e| format!("{:?}", e.support).to_ascii_lowercase().contains("approval not observable")),
        "pi headed capabilities must surface 'approval not observable': {pi_caps:?}"
    );
}
