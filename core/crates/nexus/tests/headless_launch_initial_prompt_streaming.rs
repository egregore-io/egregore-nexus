//! Integration tests for non-blocking headless ACP initial-prompt handover, live Turn 1
//! streaming, bounded pre-handover bus-delivery hold, and post-handover error / death handling
//! across OpenCode, Codex, Claude headless, and Antigravity.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::AppState;
use nexus_agent::adapter::engine::HarnessCommand;
use nexus_agent::adapter::{Adapter, OpenCodeAdapter};
use nexus_agent::AdapterRegistry;
use nexus_common::Config;
use nexus_contracts::{
    HarnessId, Kind, RegisterRequest, SendRequest, SendTarget, SessionId, SpawnIdentityPolicy,
    SpawnRequest, Tier,
};
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_harness_claude::ClaudeAdapter;
use nexus_harness_codex::CodexAdapter;
use nexus_store::repos::{Agents, InitialPromptDeliveries, Sessions};
use nexus_store::DaemonStore;

const PROJECT: &str = "default";

const FAKE_ACP_LAUNCH_PY: &str = r#"
import json, os, sys, time

log_path = os.environ["TEST_ACP_LOG"]
gate_dir = os.environ["TEST_ACP_GATE_DIR"]
mode = os.environ.get("TEST_ACP_MODE", "ok")
prompt_count = 0

def log_frame(msg):
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(msg) + "\n")

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def touch(name):
    with open(os.path.join(gate_dir, name), "w", encoding="utf-8") as f:
        f.write("1")

def wait_for(name):
    path = os.path.join(gate_dir, name)
    while not os.path.exists(path):
        time.sleep(0.005)

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    log_frame(msg)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": 1,
                "agentCapabilities": {"loadSession": True},
                "agentInfo": {"name": "fake-acp-launch", "version": "1.0"}
            }
        })
    elif method == "session/new":
        if mode == "refuse_new_auth":
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32000, "message": "authentication required"}
            })
        else:
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"sessionId": "native-session-1"}
            })
    elif method == "session/prompt":
        prompt_count += 1
        sid = params.get("sessionId", "native-session-1")
        if prompt_count == 1:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "thinking-live-1"}
                    }
                }
            })
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-1",
                        "title": "inspect",
                        "status": "in_progress"
                    }
                }
            })
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "hello-live-1"}
                    }
                }
            })
            touch("turn1.streamed")
            if mode == "die_mid_turn":
                wait_for("turn1.release")
                sys.exit(1)
            wait_for("turn1.release")
            if mode == "fail_turn1":
                send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": "upstream provider failed after start"}
                })
            else:
                send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"stopReason": "end_turn"}
                })
        else:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"reply-turn-{prompt_count}"}
                    }
                }
            })
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"stopReason": "end_turn"}
            })
            touch(f"turn{prompt_count}.done")
"#;

fn write_fake_script(dir: &Path) -> PathBuf {
    let script = dir.join("fake_acp_launch.py");
    std::fs::write(&script, FAKE_ACP_LAUNCH_PY).unwrap();
    script
}

fn logged_prompts(log_path: &Path) -> Vec<String> {
    let Ok(content) = std::fs::read_to_string(log_path) else {
        return Vec::new();
    };
    content
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|v| v.get("method").and_then(|m| m.as_str()) == Some("session/prompt"))
        .filter_map(|v| {
            v.pointer("/params/prompt/0/text")
                .and_then(|t| t.as_str())
                .map(str::to_string)
        })
        .collect()
}

async fn wait_for_file(path: &Path, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    while !path.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn build_state_for_harness(
    dir: &Path,
    harness: &str,
    log_path: PathBuf,
    gate_dir: PathBuf,
    mode: &str,
) -> (AppState, Arc<nexus_store::Store>) {
    let script = write_fake_script(dir);
    let daemon_store = DaemonStore::open(dir.join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let mut registry = AdapterRegistry::new();
    let kind = HarnessId::new(harness).unwrap();
    let kind_for_factory = kind.clone();
    let mode_owned = mode.to_string();
    registry.register(
        &kind,
        Arc::new(move |ctx| {
            let cmd = HarnessCommand {
                program: "python3".into(),
                args: vec!["-u".into(), script.to_string_lossy().into_owned()],
                cwd: ctx.cwd.clone(),
                env: vec![
                    (
                        "TEST_ACP_LOG".into(),
                        log_path.to_string_lossy().into_owned(),
                    ),
                    (
                        "TEST_ACP_GATE_DIR".into(),
                        gate_dir.to_string_lossy().into_owned(),
                    ),
                    ("TEST_ACP_MODE".into(), mode_owned.clone()),
                ],
                ..Default::default()
            };
            match kind_for_factory.as_str() {
                "opencode" => Arc::new(OpenCodeAdapter::with_command_and_context(cmd, ctx))
                    as Arc<dyn Adapter>,
                "codex" => Arc::new(CodexAdapter::with_command(cmd)) as Arc<dyn Adapter>,
                "claude" => Arc::new(ClaudeAdapter::with_command(cmd)) as Arc<dyn Adapter>,
                "agy" => Arc::new(AntigravityAdapter::with_command(cmd)) as Arc<dyn Adapter>,
                other => panic!("unexpected harness {other}"),
            }
        }),
    );

    let config = Config {
        db_path: dir.join("nexus.db").to_string_lossy().into_owned(),
        ..Config::default()
    };
    let state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.plugin_manager.mark_boot_migrations_settled();
    state.wait_for_runtime_identity_ready().await.unwrap();
    (state, store)
}

fn spawn_req(harness: &str, name: &str, cwd: &Path, initial_prompt: &str) -> SpawnRequest {
    SpawnRequest {
        kind: HarnessId::new(harness).unwrap(),
        name: Some(name.into()),
        identity_policy: Some(SpawnIdentityPolicy::FreshName),
        cwd: Some(cwd.to_string_lossy().into_owned()),
        project: Some(PROJECT.into()),
        role: None,
        initial_prompt: Some(initial_prompt.into()),
        resume: None,
        harness_args: Vec::new(),
        headless: true,
        backend: Some("acp".into()),
        auto_reply: None,
        launch_config: None,
        model: None,
        effort: None,
    }
}

fn human(name: &str, client_key: &str) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: HarnessId::new("other").unwrap(),
        harness_session_id: format!("hs_{client_key}"),
        project: PROJECT.into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier: Tier::Admin,
        kind: Some(Kind::Human),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

fn parse_agent_update(
    notif: &nexus_contracts::Notification,
    expected_session: &SessionId,
) -> Option<(String, serde_json::Value)> {
    if notif.method != "agent.update" {
        return None;
    }
    let params = notif.params.as_ref()?;
    if params.get("sessionId").and_then(|v| v.as_str()) != Some(expected_session.0.as_str()) {
        return None;
    }
    let kind = params.get("kind").and_then(|v| v.as_str())?.to_string();
    let data = params
        .get("data")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    Some((kind, data))
}

#[tokio::test]
async fn headless_launch_returns_before_first_turn_finishes_and_streams_live_across_all_harnesses()
{
    for harness in ["opencode", "codex", "claude", "agy"] {
        let dir = tempfile::Builder::new()
            .prefix(&format!("fast-launch-{harness}-"))
            .tempdir_in("/tmp")
            .unwrap();
        let log_path = dir.path().join("frames.jsonl");
        let gate_dir = dir.path().join("gates");
        std::fs::create_dir_all(&gate_dir).unwrap();
        let (state, store) = build_state_for_harness(
            dir.path(),
            harness,
            log_path.clone(),
            gate_dir.clone(),
            "ok",
        )
        .await;

        let mut ws_rx = state.ws.subscribe();
        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            state.launch_agent(
                spawn_req(harness, &format!("live-{harness}"), dir.path(), "Hello!"),
                PROJECT,
                None,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{harness}: launch_agent blocked waiting for Turn 1 completion"))
        .unwrap_or_else(|e| panic!("{harness}: launch_agent failed: {e:?}"));

        // Turn 1 is STILL gated (turn1.release does not exist yet)!
        assert!(
            !gate_dir.join("turn1.release").exists(),
            "{harness}: launch must return before Turn 1 finishes"
        );
        assert!(
            state
                .agent
                .active_turn_sessions()
                .iter()
                .any(|s| s == &resp.session_id),
            "{harness}: session must report active/busy immediately after launch returns"
        );
        let delivery = InitialPromptDeliveries::new(&store)
            .get(&resp.session_id.0)
            .await
            .unwrap()
            .expect("initial prompt delivery row");
        assert_eq!(delivery.status, "accepted");

        wait_for_file(&gate_dir.join("turn1.streamed"), Duration::from_secs(5)).await;

        // Collect live events BEFORE releasing Turn 1!
        let mut saw_user_input = false;
        let mut saw_thinking = false;
        let mut saw_tool_call = false;
        let mut saw_text = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(saw_user_input && saw_thinking && saw_tool_call && saw_text) {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "{harness}: timed out waiting for live Turn 1 events before release (ui={saw_user_input}, think={saw_thinking}, tool={saw_tool_call}, text={saw_text})"
            );
            match tokio::time::timeout(remaining, ws_rx.recv()).await {
                Ok(Ok(notif)) => {
                    if let Some((kind, data)) = parse_agent_update(&notif, &resp.session_id) {
                        match kind.as_str() {
                            "user_input" => {
                                assert_eq!(data["source"], "initial_prompt");
                                assert_eq!(data["text"], "Hello!");
                                saw_user_input = true;
                            }
                            "thinking" => saw_thinking = true,
                            "tool_call" => saw_tool_call = true,
                            "text" => saw_text = true,
                            "turn_end" => {
                                panic!("{harness}: TurnEnd must not arrive before turn1.release");
                            }
                            _ => {}
                        }
                    }
                }
                Ok(Err(err)) => panic!("{harness}: ws recv error: {err}"),
                Err(_) => break,
            }
        }
        assert!(saw_user_input && saw_thinking && saw_tool_call && saw_text);

        // Now release Turn 1 and verify TurnEnd arrives cleanly.
        std::fs::write(gate_dir.join("turn1.release"), "go").unwrap();
        let mut saw_turn_end = false;
        let end_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !saw_turn_end {
            let remaining = end_deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "{harness}: timed out waiting for TurnEnd"
            );
            if let Ok(Ok(notif)) = tokio::time::timeout(remaining, ws_rx.recv()).await {
                if let Some((kind, data)) = parse_agent_update(&notif, &resp.session_id) {
                    if kind == "turn_end" {
                        assert!(
                            data.get("outcome").is_none(),
                            "{harness}: expected clean TurnEnd, got {data}"
                        );
                        saw_turn_end = true;
                    }
                }
            }
        }

        // Verify the initial prompt was sent exactly once.
        let prompts = logged_prompts(&log_path);
        assert_eq!(prompts, vec!["Hello!".to_string()], "{harness}");

        state.teardown_owned_transports_for_shutdown().await;
    }
}

#[tokio::test]
async fn headless_launch_post_handover_error_keeps_agent_shows_error_and_delivers_bus_mail_once() {
    let dir = tempfile::Builder::new()
        .prefix("fast-launch-post-err-")
        .tempdir_in("/tmp")
        .unwrap();
    let log_path = dir.path().join("frames.jsonl");
    let gate_dir = dir.path().join("gates");
    std::fs::create_dir_all(&gate_dir).unwrap();
    let (state, store) = build_state_for_harness(
        dir.path(),
        "opencode",
        log_path.clone(),
        gate_dir.clone(),
        "fail_turn1",
    )
    .await;

    state
        .identity
        .register(human("operator", "ck_op_err"))
        .await
        .unwrap();
    let caller = state.identity.resolve(PROJECT, "operator").await.unwrap();

    let mut ws_rx = state.ws.subscribe();
    let resp = state
        .launch_agent(
            spawn_req("opencode", "err-agent", dir.path(), "Hello first"),
            PROJECT,
            None,
        )
        .await
        .expect("launch must succeed once Turn 1 is handed over");

    wait_for_file(&gate_dir.join("turn1.streamed"), Duration::from_secs(5)).await;

    // Queue a bus DM while Turn 1 is still active: must wait behind Turn 1 and be delivered once
    // even when Turn 1 fails after handover.
    state
        .bus
        .send(
            &caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("err-agent".into()),
                    agent_id: None,
                },
                summary: None,
                body: "follow-up bus dm".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        logged_prompts(&log_path).len(),
        1,
        "bus DM must wait behind active Turn 1"
    );

    // Release Turn 1 so it returns a post-handover JSON-RPC error.
    std::fs::write(gate_dir.join("turn1.release"), "fail").unwrap();

    let mut saw_error_turn_end = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !saw_error_turn_end {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for error TurnEnd");
        if let Ok(Ok(notif)) = tokio::time::timeout(remaining, ws_rx.recv()).await {
            if let Some((kind, data)) = parse_agent_update(&notif, &resp.session_id) {
                if kind == "turn_end"
                    && data.get("outcome").and_then(|v| v.as_str()) == Some("error")
                {
                    let msg = data.get("message").and_then(|v| v.as_str()).unwrap_or("");
                    assert!(
                        msg.contains("upstream provider failed after start"),
                        "unexpected error message: {data}"
                    );
                    saw_error_turn_end = true;
                }
            }
        }
    }

    // The agent MUST stay registered and alive after a post-handover Turn 1 failure.
    assert!(
        Agents::new(&store)
            .find_by_name("err-agent")
            .await
            .unwrap()
            .is_some(),
        "agent must stay after post-handover Turn 1 failure"
    );
    assert!(
        Sessions::new(&store)
            .find_by_session_id(&resp.session_id)
            .await
            .unwrap()
            .is_some(),
        "session must stay after post-handover Turn 1 failure"
    );

    // The queued bus DM must be delivered cleanly ONCE as Turn 2, and Turn 1 never sent twice.
    wait_for_file(&gate_dir.join("turn2.done"), Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let prompts = logged_prompts(&log_path);
    assert_eq!(
        prompts.len(),
        2,
        "expected exactly Turn 1 + Turn 2 (no lost or doubled messages); got {prompts:?}"
    );
    assert_eq!(prompts[0], "Hello first");
    assert!(
        prompts[1].contains("follow-up bus dm"),
        "Turn 2 must carry the queued bus DM; got {:?}",
        prompts[1]
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn headless_launch_agent_death_mid_turn_releases_hold_and_emits_error() {
    let dir = tempfile::Builder::new()
        .prefix("fast-launch-die-")
        .tempdir_in("/tmp")
        .unwrap();
    let log_path = dir.path().join("frames.jsonl");
    let gate_dir = dir.path().join("gates");
    std::fs::create_dir_all(&gate_dir).unwrap();
    let (state, store) = build_state_for_harness(
        dir.path(),
        "opencode",
        log_path.clone(),
        gate_dir.clone(),
        "die_mid_turn",
    )
    .await;

    let mut ws_rx = state.ws.subscribe();
    let resp = state
        .launch_agent(
            spawn_req("opencode", "crash-agent", dir.path(), "Hello crash"),
            PROJECT,
            None,
        )
        .await
        .expect("launch returns once prompt is handed over");

    assert!(
        !state.agent.bus_delivery_held(&resp.session_id),
        "pre-handover bus hold must be released once handover succeeds"
    );
    wait_for_file(&gate_dir.join("turn1.streamed"), Duration::from_secs(5)).await;
    std::fs::write(gate_dir.join("turn1.release"), "die").unwrap();

    let mut saw_error_turn_end = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !saw_error_turn_end {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for crash error TurnEnd"
        );
        if let Ok(Ok(notif)) = tokio::time::timeout(remaining, ws_rx.recv()).await {
            if let Some((kind, data)) = parse_agent_update(&notif, &resp.session_id) {
                if kind == "turn_end"
                    && data.get("outcome").and_then(|v| v.as_str()) == Some("error")
                {
                    saw_error_turn_end = true;
                }
            }
        }
    }

    assert!(!state.agent.bus_delivery_held(&resp.session_id));
    let delivery = InitialPromptDeliveries::new(&store)
        .get(&resp.session_id.0)
        .await
        .unwrap()
        .expect("delivery row");
    assert_eq!(delivery.status, "accepted");
    assert_eq!(logged_prompts(&log_path), vec!["Hello crash".to_string()]);

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn headless_launch_refused_before_session_preserves_rollback() {
    let dir = tempfile::Builder::new()
        .prefix("fast-launch-refused-")
        .tempdir_in("/tmp")
        .unwrap();
    let log_path = dir.path().join("frames.jsonl");
    let gate_dir = dir.path().join("gates");
    std::fs::create_dir_all(&gate_dir).unwrap();
    let (state, store) = build_state_for_harness(
        dir.path(),
        "opencode",
        log_path,
        gate_dir,
        "refuse_new_auth",
    )
    .await;

    let err = state
        .launch_agent(
            spawn_req("opencode", "refused-agent", dir.path(), "Hello"),
            PROJECT,
            None,
        )
        .await
        .expect_err("auth refusal on session/new must fail launch");
    assert!(
        err.message
            .to_ascii_lowercase()
            .contains("authentication required"),
        "unexpected error: {err:?}"
    );
    assert!(
        Agents::new(&store)
            .find_by_name("refused-agent")
            .await
            .unwrap()
            .is_none(),
        "newly reserved agent name must be rolled back when session/new is refused"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn initial_prompt_bus_hold_expires_at_upper_limit_and_releases_on_drop() {
    let registry = nexus_agent::service::InitialPromptBusHoldRegistry::default();
    let sid_timeout = SessionId("s_hold_timeout".into());
    let wakes = Arc::new(AtomicUsize::new(0));
    let wakes_cb = Arc::clone(&wakes);
    let _guard = registry.arm(
        sid_timeout.clone(),
        Duration::from_millis(60),
        Some(Arc::new(move || {
            wakes_cb.fetch_add(1, Ordering::SeqCst);
        })),
    );
    assert!(registry.is_held(&sid_timeout));
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !registry.is_held(&sid_timeout),
        "bus hold must expire automatically at its upper limit"
    );
    assert_eq!(
        wakes.load(Ordering::SeqCst),
        1,
        "watchdog expiry must wake the event loop exactly once"
    );

    // Dropping a guard early (e.g. cancellation/panic) must release and wake immediately.
    let sid_drop = SessionId("s_hold_drop".into());
    let drop_wakes = Arc::new(AtomicUsize::new(0));
    let drop_cb = Arc::clone(&drop_wakes);
    {
        let _drop_guard = registry.arm(
            sid_drop.clone(),
            Duration::from_secs(30),
            Some(Arc::new(move || {
                drop_cb.fetch_add(1, Ordering::SeqCst);
            })),
        );
        assert!(registry.is_held(&sid_drop));
    }
    assert!(
        !registry.is_held(&sid_drop),
        "dropping guard must immediately clear bus hold"
    );
    assert_eq!(drop_wakes.load(Ordering::SeqCst), 1);
}
