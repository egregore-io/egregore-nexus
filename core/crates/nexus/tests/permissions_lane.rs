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

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::hook_decisions::{
    DecisionReplyPayload, DecisionReplyResult, HeadedScreenSurface, HookDecisionBroker,
    ScreenApprovalTracker,
};
use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
use nexus::harness_registry::pi_hook_capabilities;
use nexus_agent::adapter::opencode::native::PLUGIN_SOURCE as OPENCODE_PLUGIN_SOURCE;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::ApprovalMode;
use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
use nexus_harness_core::{
    CapabilitySupport, HarnessMode, PermissionDecisionOutcome, PermissionOptionKindSpec,
    PermissionOptionSpec, PermissionRequestRecord,
};
use nexus_harness_hermes::gateway_profile::render_hermes_gateway_config_with_approval_mode;
use nexus_harness_hermes::hooks::hermes_hook_capabilities;
use nexus_harness_opencode::hooks::opencode_hook_capabilities;
use nexus_store::repos::consumer_bus::{ConsumerBus, Principal};
use nexus_store::{DaemonStore, Store};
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

fn decode_base64_standard(input: &str) -> Option<Vec<u8>> {
    let val = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let bytes: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks_exact(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2])?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3])?;
                out.push((c << 6) | d);
            }
        }
    }
    Some(out)
}

async fn read_sys_permissions(store: &Store) -> Vec<Value> {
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
            let bytes = decode_base64_standard(b64)?;
            serde_json::from_slice::<Value>(&bytes).ok()
        })
        .collect()
}

#[tokio::test]
async fn broker_publishes_open_settled_and_expired_to_sys_permissions_channel() {
    let dir = tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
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
            .request_permission_for_agent("a_bravo", req1, None)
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
                && ev["agentId"] == "a_bravo"
                && ev["harness"] == "codex"
        }),
        "expected open event on sys.permissions, got: {open_events:?}"
    );

    // 2. Answer via single broker path -> published as "settled" on sys.permissions
    let reply = broker
        .respond_from_lens(
            "s_perm_test",
            "req_lane_1",
            DecisionReplyPayload::Permission {
                runtime_id: "s_perm_test".into(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(reply, DecisionReplyResult::Settled(_)));
    let outcome = waiter.await.unwrap().unwrap();
    assert!(matches!(
        outcome,
        PermissionDecisionOutcome::Selected { .. }
    ));

    tokio::time::sleep(Duration::from_millis(120)).await;
    let settled_events = read_sys_permissions(&store).await;
    assert!(
        settled_events.iter().any(|ev| {
            ev["event"] == "settled"
                && ev["requestId"] == "req_lane_1"
                && (ev["settlement"]["status"] == "settled"
                    || ev["settlement"]["status"] == "answered")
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
    let res2 = broker
        .request_permission_for_agent("a_triage", req2, None)
        .await;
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
    let broker = HookDecisionBroker::open(dir.path()).unwrap();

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
        .request_permission_for_agent("a_bravo", headed_bus, None)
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
        .request_permission_for_agent("a_bravo", missing_raw_input_bus, None)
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
            .request_permission_for_agent("a_bravo", other_mcp, None)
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

    // E. Central auto-accept default ON with live per-agent toggle + explicit Codex allow_session
    broker.set_auto_approve_default_on(true);
    let mut codex_req = sample_permission_request(
        "req_codex_allow_session",
        "codex",
        HarnessMode::HeadlessAcp,
        Some("Run cargo test"),
        Some(json!({ "command": "cargo test" })),
        Some(5_000),
    );
    codex_req.options.insert(
        1,
        PermissionOptionSpec {
            option_id: "allow_session".to_string(),
            name: "Allow for This Session".to_string(),
            kind: PermissionOptionKindSpec::AllowAlways,
        },
    );
    let out = broker
        .request_permission_for_agent("a_default_on", codex_req, None)
        .await
        .expect("default-ON auto-approve must approve Codex requests");
    assert!(
        matches!(
            out,
            PermissionDecisionOutcome::Selected { ref option_id, ref answered_by }
                if option_id == "allow_session" && answered_by == "policy:auto-approve"
        ),
        "Codex auto-approve must prefer explicit allow_session when offered, got: {out:?}"
    );

    // Live per-agent toggle OFF -> request no longer auto-approves (times out if unanswered)
    broker.attach_agent_auto_approve_lookup(Arc::new(|agent_id| {
        (agent_id == "a_toggled_off").then_some(false)
    }));
    let toggled_off_req = sample_permission_request(
        "req_toggled_off",
        "codex",
        HarnessMode::HeadlessAcp,
        Some("Run rm"),
        Some(json!({ "command": "rm foo" })),
        Some(60),
    );
    assert!(
        broker
            .request_permission_for_agent("a_toggled_off", toggled_off_req, None)
            .await
            .is_err(),
        "agent with autoApprovePermissions toggled OFF must require operator approval"
    );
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
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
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
    let addr = bridge.endpoint().base_url().trim_start_matches("http://");
    let req_http = format!(
        "POST /permission HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        bridge.endpoint().token(),
        body.len(),
        body
    );
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(req_http.as_bytes()).await.unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.unwrap();
    assert!(
        resp.contains("200 OK"),
        "expected 200 OK from /permission: {resp}"
    );
    assert!(
        resp.contains("\"allow\""),
        "expected allow response: {resp}"
    );

    // 3. Headed hermes: gateway config respects operator ApprovalMode instead of hardcoding off
    let cfg_ask = render_hermes_gateway_config_with_approval_mode(
        "",
        serde_yaml::Mapping::new(),
        None,
        Some(ApprovalMode::Ask),
    )
    .unwrap();
    assert!(
        cfg_ask.contains("mode: manual"),
        "Ask must map to manual: {cfg_ask}"
    );
    let cfg_auto = render_hermes_gateway_config_with_approval_mode(
        "",
        serde_yaml::Mapping::new(),
        None,
        Some(ApprovalMode::Auto),
    )
    .unwrap();
    assert!(
        cfg_auto.contains("mode: smart"),
        "Auto must map to smart: {cfg_auto}"
    );
    let cfg_skip = render_hermes_gateway_config_with_approval_mode(
        "",
        serde_yaml::Mapping::new(),
        None,
        Some(ApprovalMode::SkipAll),
    )
    .unwrap();
    assert!(
        cfg_skip.contains("mode: off"),
        "SkipAll must map to off: {cfg_skip}"
    );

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
                reason
                    .to_ascii_lowercase()
                    .contains("approval not observable"),
                "pi must surface 'approval not observable': {reason}"
            );
        }
        other => panic!("pi headed approval must not claim support: {other:?}"),
    }
    assert!(
        pi_caps.entries.iter().any(|e| format!("{:?}", e.support)
            .to_ascii_lowercase()
            .contains("approval not observable")),
        "pi headed capabilities must surface 'approval not observable': {pi_caps:?}"
    );
}

/// Permanent E2E regression guard (isolated stack, never `~/.nexus` or `:4100`):
/// For every harness (`codex`, `agy`, `claude`, `opencode`), a permission request raised with
/// ZERO per-session chat subscriber MUST publish onto the global `sys.permissions` lane and
/// settle cleanly when answered via the single broker path.
#[tokio::test]
async fn e2e_guard_all_harnesses_publish_globally_without_open_chat_and_settle_on_allow() {
    let dir = tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    broker.attach_consumer_bus_store(store.clone());
    // Toggled OFF so every harness must surface globally for operator Allow.
    broker.set_auto_approve_default_on(false);

    for (harness, mode) in [
        ("codex", HarnessMode::HeadlessAcp),
        ("agy", HarnessMode::HeadlessAcp),
        ("claude", HarnessMode::Headed),
        ("opencode", HarnessMode::Headed),
    ] {
        let req_id = format!("guard_{harness}_1");
        let session_id = format!("s_guard_{harness}");
        let agent_id = format!("a_guard_{harness}");
        let mut req = sample_permission_request(
            &req_id,
            harness,
            mode,
            Some(&format!("Run {harness} tool")),
            Some(json!({ "command": "echo guard" })),
            Some(30_000),
        );
        req.session_id = session_id.clone();
        req.runtime_id = session_id.clone();

        let broker_wait = broker.clone();
        let aid = agent_id.clone();
        let waiter = tokio::spawn(async move {
            broker_wait
                .request_permission_for_agent(&aid, req, None)
                .await
        });

        tokio::time::sleep(Duration::from_millis(80)).await;
        let open_events = read_sys_permissions(&store).await;
        assert!(
            open_events.iter().any(|ev| {
                ev["schemaVersion"] == 1
                    && ev["event"] == "open"
                    && ev["requestId"] == req_id
                    && ev["agentId"] == agent_id
                    && ev["harness"] == harness
            }),
            "harness={harness}: expected open event on global sys.permissions lane without any open chat subscriber"
        );

        let reply = broker
            .respond_from_lens(
                &session_id,
                &req_id,
                DecisionReplyPayload::Permission {
                    runtime_id: session_id.clone(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await;
        assert!(
            matches!(reply, DecisionReplyResult::Settled(_)),
            "harness={harness}: Allow must settle broker offer, got {reply:?}"
        );
        let outcome = waiter.await.unwrap().unwrap();
        assert!(
            matches!(
                outcome,
                PermissionDecisionOutcome::Selected { ref option_id, .. } if option_id == "allow_once"
            ),
            "harness={harness}: waiter must receive allow_once"
        );
    }

    // Store-level guard: self-toggle / non-human-operator mutation of autoApprovePermissions is refused.
    let agent_writer = nexus_store::repos::AgentMetadataWriter {
        operator: true,
        human_operator: false,
        actor: "bravo".into(),
        actor_id: "agent:a_bravo".into(),
        actor_project: "default".into(),
        at: nexus_common::now(),
    };
    let meta_repo = nexus_store::repos::Metadata::new(&store);
    let err = meta_repo
        .write_agent_metadata_as(
            "a_bravo",
            &json!({ "autoApprovePermissions": true }),
            None,
            false,
            &agent_writer,
        )
        .await;
    assert!(
        err.is_err(),
        "non-human-operator / agent self-toggle of autoApprovePermissions must be refused at store layer"
    );
}

struct MockHeadedAgySurface {
    screen: Mutex<String>,
    writes: Mutex<Vec<Vec<u8>>>,
}

impl MockHeadedAgySurface {
    fn new(initial: &str) -> Arc<Self> {
        Arc::new(Self {
            screen: Mutex::new(initial.to_string()),
            writes: Mutex::new(Vec::new()),
        })
    }

    fn take_writes(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.writes.lock().unwrap())
    }
}

impl HeadedScreenSurface for MockHeadedAgySurface {
    fn screen_contents(&self) -> String {
        self.screen.lock().unwrap().clone()
    }

    fn write_terminal_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

/// Permanent E2E regression guard for headed screen-detected approvals (`agy`):
/// - With central auto-approve ON, `open_headed_screen_approval_with_cwd` delivers the
///   keystroke directly through `HeadedScreenSurface`, publishes a `settled` (`resolvedBy: "policy"`)
///   event on `sys.permissions` for audit, and emits NO `open` card to Lens / Needs You.
/// - With auto-approve toggled OFF for the agent, no keystroke is sent and an `open` card
///   reaches `sys.permissions` / Needs You until answered via the single broker path.
#[tokio::test]
async fn e2e_guard_headed_agy_screen_approval_respects_central_auto_approve_policy() {
    const AGY_BASH_PROMPT: &str = "\n  • Bash(cargo test --offline)\n    Command requires approval\n\n  self needs approval for Bash\n  ctrl+k approve · alt+j manage\n";

    let dir = tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    broker.attach_consumer_bus_store(store.clone());
    broker.set_auto_approve_default_on(true);
    broker.attach_agent_auto_approve_lookup(Arc::new(|agent_id| {
        (agent_id == "a_agy_headed_off").then_some(false)
    }));

    // 1. Auto-approve ON: headed agy settles via keystroke with NO open card.
    let surface_on = MockHeadedAgySurface::new(AGY_BASH_PROMPT);
    let mut tracker_on = ScreenApprovalTracker::new(
        broker.clone(),
        "a_agy_headed_on".to_string(),
        "s_agy_headed_on".to_string(),
        "s_agy_headed_on".to_string(),
        surface_on.clone(),
        agy_screen_approval_detector(),
    );
    tracker_on.poll_once().await;
    // Polling again on the same unchanged screen frame must NOT send duplicate keystrokes.
    tracker_on.poll_once().await;

    assert_eq!(
        surface_on.take_writes(),
        vec![vec![0x0b]],
        "headed agy with auto-approve ON must deliver Ctrl+K exactly once"
    );
    assert!(
        broker.open_pending_all().is_empty(),
        "headed agy with auto-approve ON must not leave an open approval card"
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    let events_on = read_sys_permissions(&store).await;
    assert!(
        !events_on
            .iter()
            .any(|ev| ev["agentId"] == "a_agy_headed_on" && ev["event"] == "open"),
        "headed agy with auto-approve ON must NOT emit an open card on sys.permissions: {events_on:?}"
    );
    assert!(
        events_on.iter().any(|ev| {
            ev["agentId"] == "a_agy_headed_on"
                && ev["event"] == "settled"
                && ev["settlement"]["resolvedBy"] == "policy"
                && ev["settlement"]["optionId"] == "allow_once"
        }),
        "headed agy with auto-approve ON must publish a settled(policy) audit event on sys.permissions: {events_on:?}"
    );
    let audit_log =
        std::fs::read_to_string(dir.path().join("hook-decisions/decision_audit.jsonl")).unwrap();
    assert!(
        audit_log.contains("\"answeredBy\":\"policy:auto-approve\"")
            && audit_log.contains("\"state\":\"response_written_locally\""),
        "decision_audit.jsonl must record policy:auto-approve local write: {audit_log}"
    );

    // 2. Auto-approve OFF: headed agy reaches Needs You (open card on sys.permissions) with no auto keystroke.
    let surface_off = MockHeadedAgySurface::new(AGY_BASH_PROMPT);
    let mut tracker_off = ScreenApprovalTracker::new(
        broker.clone(),
        "a_agy_headed_off".to_string(),
        "s_agy_headed_off".to_string(),
        "s_agy_headed_off".to_string(),
        surface_off.clone(),
        agy_screen_approval_detector(),
    );
    tracker_off.poll_once().await;

    assert!(
        surface_off.take_writes().is_empty(),
        "headed agy with auto-approve OFF must NOT auto-write keystrokes"
    );
    let open = broker.open_pending_for_session("s_agy_headed_off");
    assert_eq!(
        open.len(),
        1,
        "headed agy with auto-approve OFF must open one pending card"
    );
    let req_id = open[0].request_id.clone();

    tokio::time::sleep(Duration::from_millis(80)).await;
    let events_off = read_sys_permissions(&store).await;
    assert!(
        events_off.iter().any(|ev| {
            ev["agentId"] == "a_agy_headed_off"
                && ev["event"] == "open"
                && ev["requestId"] == req_id
                && ev["harness"] == "agy"
        }),
        "headed agy with auto-approve OFF must emit an open card on sys.permissions: {events_off:?}"
    );

    // Operator Allow settles the card and writes Ctrl+K to the surface.
    let reply = broker
        .respond_from_lens(
            "s_agy_headed_off",
            &req_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_agy_headed_off".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(
        matches!(reply, DecisionReplyResult::Settled(_)),
        "operator Allow must settle headed agy card, got {reply:?}"
    );
    assert_eq!(
        surface_off.take_writes(),
        vec![vec![0x0b]],
        "operator Allow must deliver Ctrl+K to headed agy surface"
    );
}
