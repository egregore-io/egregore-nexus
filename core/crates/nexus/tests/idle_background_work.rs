//! T-1184: Shared idleness rule ("idle means no active turn AND no background work")
//! verified across every harness (Claude, Antigravity, Codex, OpenCode, Headless ACP),
//! WsSink presence reconciliation, and shared daemon idle guards.

use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::antigravity_native_forwarder::AntigravityTurnCompletion;
use nexus::daemon::claude_native_forwarder::ClaudeTurnCompletion;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::idle::{
    background_tasks_wire_count, effective_presence_for_activity, has_live_background_work,
    is_fully_idle, split_live_background_work,
};
use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
use nexus::daemon::services::ws_sink::WsSink;
use nexus::daemon::subagents::{HarnessSubagentSink, RuntimeSubagentRegistry, SubagentSourceSink};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{
    AgentUpdateKind, GatewayProjectionKind, Presence, RuntimeSubagentKind, RuntimeSubagentSummary,
};
use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_antigravity::native::transcript::parse_hook_record as parse_agy_hook;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::parse_hook_record as parse_claude_hook;
use nexus_harness_codex::{CodexChildEvent, CodexChildObserver};
use nexus_store::repos::{
    AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
};
use nexus_store::Store;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct NoopEventSink;

#[async_trait::async_trait]
impl EventSink for NoopEventSink {
    async fn emit(&self, _event: WsEvent) {}
}

async fn post_json(base_url: &str, path: &str, token: &str, body: &serde_json::Value) -> u16 {
    let addr = base_url.strip_prefix("http://").unwrap_or(base_url);
    let payload = body.to_string();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let mut stream = TcpStream::connect(addr).await.expect("connect bridge");
    stream.write_all(req.as_bytes()).await.expect("write req");
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read resp");
    let head = String::from_utf8_lossy(&resp);
    head.lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0)
}

#[test]
fn shared_idleness_rule_and_wire_counts() {
    assert_eq!(effective_presence_for_activity(false, false), Presence::Online);
    assert_eq!(effective_presence_for_activity(true, false), Presence::Busy);
    assert_eq!(effective_presence_for_activity(false, true), Presence::Busy);
    assert_eq!(effective_presence_for_activity(true, true), Presence::Busy);

    assert!(is_fully_idle(true, false));
    assert!(!is_fully_idle(false, false));
    assert!(!is_fully_idle(true, true));
    assert!(!is_fully_idle(false, true));

    let entries = vec![
        RuntimeSubagentSummary {
            id: "sub-1".into(),
            who: "Explore".into(),
            kind: RuntimeSubagentKind::ClaudeSubagent,
            task: Some("scan".into()),
            started_at: 1,
            model: None,
            live: true,
        },
        RuntimeSubagentSummary {
            id: "bg-1".into(),
            who: "shell".into(),
            kind: RuntimeSubagentKind::BackgroundProcess,
            task: Some("cargo test".into()),
            started_at: 2,
            model: None,
            live: true,
        },
        RuntimeSubagentSummary {
            id: "bg-done".into(),
            who: "shell".into(),
            kind: RuntimeSubagentKind::BackgroundProcess,
            task: Some("finished".into()),
            started_at: 3,
            model: None,
            live: false,
        },
    ];
    assert_eq!(split_live_background_work(&entries), (1, 1));
    assert_eq!(background_tasks_wire_count(&entries), Some(1));
    assert_eq!(background_tasks_wire_count(&entries[..1]), None);
}

#[test]
fn claude_background_shells_and_monitors_keep_runtime_non_idle_until_finished() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let completion = ClaudeTurnCompletion::new(Some("sess-claude-t1184".into()), None);
    completion.attach_subagent_registry("rt-claude", Some("a_claude".into()), registry.clone());

    let stop_running = parse_claude_hook(
        &json!({
            "event": "Stop",
            "at": 1_797_000_000_000_u64,
            "payload": {
                "session_id": "sess-claude-t1184",
                "stop_hook_active": false,
                "background_tasks": [
                    {
                        "id": "bg_shell_1",
                        "type": "shell",
                        "status": "running",
                        "description": "cargo test --workspace"
                    },
                    {
                        "id": "bg_monitor_1",
                        "type": "monitor",
                        "status": "running",
                        "description": "watch deploy logs"
                    }
                ]
            }
        }),
        100,
    );
    completion.observe_hooks(&[stop_running], Some(100), true);

    assert!(has_live_background_work(&registry, "rt-claude", None));
    let snap = registry.snapshot_for_runtime("rt-claude", &[]);
    assert_eq!(split_live_background_work(&snap), (0, 2));
    assert_eq!(background_tasks_wire_count(&snap), Some(2));

    let stop_clear = parse_claude_hook(
        &json!({
            "event": "Stop",
            "at": 1_797_000_010_000_u64,
            "payload": {
                "session_id": "sess-claude-t1184",
                "stop_hook_active": false,
                "background_tasks": []
            }
        }),
        200,
    );
    completion.observe_hooks(&[stop_clear], Some(200), true);
    assert!(!has_live_background_work(&registry, "rt-claude", None));
}

#[test]
fn antigravity_stop_fully_idle_false_tracks_background_work_until_fully_idle_true() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let completion = AntigravityTurnCompletion::new(Some("conv-agy-t1184".into()), None);
    completion.attach_subagent_registry("rt-agy", Some("a_agy".into()), registry.clone());

    let stop_bg = parse_agy_hook(
        &json!({
            "event": "Stop",
            "at": 1_797_000_001_000_u64,
            "payload": {
                "conversationId": "conv-agy-t1184",
                "fullyIdle": false,
                "activeBackgroundTasks": 1
            }
        }),
        100,
    );
    completion.observe_hooks(&[stop_bg], Some(100), true);
    assert!(has_live_background_work(&registry, "rt-agy", None));
    let snap = registry.snapshot_for_runtime("rt-agy", &[]);
    assert_eq!(split_live_background_work(&snap), (0, 1));
    assert_eq!(snap[0].kind, RuntimeSubagentKind::BackgroundProcess);

    let stop_idle = parse_agy_hook(
        &json!({
            "event": "Stop",
            "at": 1_797_000_015_000_u64,
            "payload": {
                "conversationId": "conv-agy-t1184",
                "fullyIdle": true
            }
        }),
        200,
    );
    completion.observe_hooks(&[stop_idle], Some(200), true);
    assert!(!has_live_background_work(&registry, "rt-agy", None));
}

#[test]
fn codex_background_command_item_keeps_runtime_non_idle_until_completed() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let bg_sink = HarnessSubagentSink::background_process(registry.clone(), "codex_bg");
    let thread_sink = HarnessSubagentSink::codex(registry.clone());

    struct Observer {
        threads: HarnessSubagentSink,
        bg: HarnessSubagentSink,
    }
    impl CodexChildObserver for Observer {
        fn observe_child(&self, session: &SessionId, event: CodexChildEvent) {
            match event {
                CodexChildEvent::Started { thread_id, .. } => {
                    self.threads.upsert_live(
                        &session.0,
                        None,
                        RuntimeSubagentSummary {
                            id: format!("codex-thread-{thread_id}"),
                            who: "codex thread".into(),
                            kind: RuntimeSubagentKind::CodexThread,
                            task: None,
                            started_at: 1,
                            model: None,
                            live: true,
                        },
                    );
                }
                CodexChildEvent::Ended { thread_id } => {
                    self.threads
                        .remove_live(&session.0, &format!("codex-thread-{thread_id}"));
                }
                CodexChildEvent::BackgroundTaskStarted {
                    item_id,
                    title,
                    started_at_ms,
                } => {
                    self.bg.upsert_live(
                        &session.0,
                        None,
                        RuntimeSubagentSummary {
                            id: format!("codex-bg-{item_id}"),
                            who: "codex command".into(),
                            kind: RuntimeSubagentKind::BackgroundProcess,
                            task: title,
                            started_at: started_at_ms.unwrap_or(1),
                            model: None,
                            live: true,
                        },
                    );
                }
                CodexChildEvent::BackgroundTaskEnded { item_id } => {
                    self.bg
                        .remove_live(&session.0, &format!("codex-bg-{item_id}"));
                }
            }
        }
        fn clear_children(&self, session: &SessionId) {
            self.threads.clear_all(&session.0);
            self.bg.clear_all(&session.0);
        }
    }

    let obs = Observer {
        threads: thread_sink,
        bg: bg_sink,
    };
    let sid = SessionId("rt-codex".into());
    obs.observe_child(
        &sid,
        CodexChildEvent::BackgroundTaskStarted {
            item_id: "cmd-42".into(),
            title: Some("cargo test".into()),
            started_at_ms: Some(1_797_000_000_000),
        },
    );
    assert!(has_live_background_work(&registry, "rt-codex", None));
    assert_eq!(
        background_tasks_wire_count(&registry.snapshot_for_runtime("rt-codex", &[])),
        Some(1)
    );

    obs.observe_child(
        &sid,
        CodexChildEvent::BackgroundTaskEnded {
            item_id: "cmd-42".into(),
        },
    );
    assert!(!has_live_background_work(&registry, "rt-codex", None));
}

#[tokio::test]
async fn opencode_child_session_keeps_parent_non_idle_until_child_finishes() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let bridge = OpenCodePluginBridge::start(
        SessionId("rt-opencode".into()),
        Arc::new(NoopEventSink),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(2),
        },
    )
    .await
    .expect("start opencode bridge");
    bridge.attach_subagent_registry(Some("a_opencode".into()), registry.clone());
    assert!(bridge.bind_child_root("oc-parent-1"));

    let url = bridge.endpoint().base_url();
    let tok = bridge.endpoint().token();

    let child_active = json!({
        "child": {
            "harness": "opencode",
            "root": "oc-parent-1",
            "id": "oc-child-1",
            "locator": "opencode:session/oc-child-1",
            "resolution": "lineage_verified",
            "parent": "oc-parent-1",
            "depth": 1
        },
        "kind": "tool_call",
        "sourceRef": "opencode:oc-child-1/m1/p1@1#1",
        "data": { "tool": "bash", "title": "cargo test" }
    });
    assert_eq!(post_json(url, "/child", tok, &child_active).await, 204);
    assert!(has_live_background_work(&registry, "rt-opencode", None));

    let child_done = json!({
        "child": {
            "harness": "opencode",
            "root": "oc-parent-1",
            "id": "oc-child-1",
            "locator": "opencode:session/oc-child-1",
            "resolution": "lineage_verified",
            "parent": "oc-parent-1",
            "depth": 1
        },
        "kind": "turn_end",
        "sourceRef": "opencode:oc-child-1/m1/p1@1#2",
        "data": {}
    });
    assert_eq!(post_json(url, "/child", tok, &child_done).await, 204);
    assert!(!has_live_background_work(&registry, "rt-opencode", None));
}

#[tokio::test]
async fn ws_sink_keeps_busy_after_turn_end_while_background_work_runs_then_transitions_online() {
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate");
    let sid = SessionId("rt-ws-bg".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_ws_bg".into(),
            project: "default".into(),
            name: Some("bg-worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .expect("create agent");
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("bg-worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("bg-worker-key".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .expect("create session");
    Sessions::new(&store)
        .set_agent_id(&sid, "a_ws_bg")
        .await
        .expect("set agent id");
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: "a_ws_bg".into(),
            harness: "claude".into(),
            cwd: None,
            transport: None,
            presence: Some("online".into()),
            active: true,
        })
        .await
        .expect("create runtime");

    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let ws = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher);
    ws.attach_subagents(registry.clone());
    let ws_for_hook = ws.clone();
    registry.set_live_change_hook(move |runtime_id, has_live| {
        ws_for_hook.spawn_sync_background_work_presence(runtime_id, has_live);
    });

    let next_presence_projection = |rx: &mut tokio::sync::broadcast::Receiver<GatewayStreamFrame>| {
        let mut collected = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            if let GatewayStreamFrame::Projection { event } = frame {
                if event.kind == GatewayProjectionKind::PresenceChanged {
                    collected.push(event.payload);
                }
            }
        }
        collected
    };

    // 1. Foreground turn starts -> Busy, turn_active == Some(true), projects PresenceChanged(busy, turnActive=true).
    ws.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "launching background build" }),
    })
    .await;
    assert_eq!(ws.is_foreground_turn_active(&sid.0), Some(true));
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("busy")
    );
    let p1 = next_presence_projection(&mut rx);
    assert_eq!(p1.len(), 1, "turn start must project PresenceChanged");
    assert_eq!(p1[0]["presence"], "busy");
    assert_eq!(p1[0]["turnActive"], true);

    // 2. Background process starts while foreground turn is active.
    let bg_sink = HarnessSubagentSink::background_process(registry.clone(), "claude_bg");
    bg_sink.upsert_live(
        &sid.0,
        Some("a_ws_bg"),
        RuntimeSubagentSummary {
            id: "claude-bg-1".into(),
            who: "shell".into(),
            kind: RuntimeSubagentKind::BackgroundProcess,
            task: Some("cargo test".into()),
            started_at: 1_797_000_000_000,
            model: None,
            live: true,
        },
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = next_presence_projection(&mut rx);

    // 3. Foreground turn ends -> turn_active becomes Some(false), presence stays Busy,
    //    AND PresenceChanged(busy, turnActive=false) MUST be projected so Gateway/Lens transition live!
    ws.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({}),
    })
    .await;
    assert_eq!(ws.is_foreground_turn_active(&sid.0), Some(false));
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("busy"),
        "TurnEnd must keep Presence::Busy while background work is still running (T-1184)"
    );
    let p2 = next_presence_projection(&mut rx);
    assert_eq!(
        p2.len(),
        1,
        "TurnEnd while Busy with background work must still project PresenceChanged with turnActive=false"
    );
    assert_eq!(p2[0]["presence"], "busy");
    assert_eq!(p2[0]["turnActive"], false);

    // 3b. Starting a new foreground turn while background work is still Busy must project turnActive=true,
    //     and ending it again must project turnActive=false without duplicate spam on repeated TurnEnd.
    ws.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "checking status while bg runs" }),
    })
    .await;
    let p3 = next_presence_projection(&mut rx);
    assert_eq!(
        p3.len(),
        1,
        "new foreground turn while Busy must project PresenceChanged with turnActive=true"
    );
    assert_eq!(p3[0]["presence"], "busy");
    assert_eq!(p3[0]["turnActive"], true);

    ws.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({}),
    })
    .await;
    let p4 = next_presence_projection(&mut rx);
    assert_eq!(p4.len(), 1);
    assert_eq!(p4[0]["presence"], "busy");
    assert_eq!(p4[0]["turnActive"], false);

    // Repeated TurnEnd when turnActive is already false must not emit duplicate PresenceChanged frames.
    ws.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({}),
    })
    .await;
    assert!(next_presence_projection(&mut rx).is_empty());

    // 4. Background process finishes -> hook transitions Presence::Busy -> Presence::Online!
    bg_sink.remove_live(&sid.0, "claude-bg-1");
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online"),
        "clearing the last background process with no foreground turn must restore Presence::Online"
    );
    let p5 = next_presence_projection(&mut rx);
    assert_eq!(p5.len(), 1, "finishing background work must project PresenceChanged(online)");
    assert_eq!(p5[0]["presence"], "online");
    assert_eq!(p5[0]["turnActive"], false);
}

#[test]
fn queued_completion_retires_only_the_finished_shell_before_submit_and_on_rebind() {
    use nexus_harness_claude::native::transcript::transcript_queue_operation;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.jsonl");
    let notification = json!({
        "type": "queue-operation", "operation": "enqueue", "sessionId": "native",
        "content": "<task-notification>\n<task-id>build</task-id>\n<status>completed</status>\n</task-notification>"
    });
    std::fs::write(&path, format!("{notification}\n")).unwrap();
    for adopted in [false, true] {
        let registry = Arc::new(RuntimeSubagentRegistry::new());
        let completion = ClaudeTurnCompletion::new(Some("native".into()), None);
        completion.attach_subagent_registry("runtime", None, registry.clone());
        let stop = parse_claude_hook(
            &json!({
                "event":"Stop", "payload":{"session_id":"native", "background_tasks":[
                    {"type":"shell", "id":"build", "status":"running"},
                    {"type":"shell", "id":"watch", "status":"running"},
                    {"type":"subagent", "id":"helper", "status":"running"}
                ]}
            }),
            100,
        );
        if adopted {
            completion.observe_transcript_source(
                &path,
                Some("source"),
                path.metadata().unwrap().len(),
            );
        }
        completion.observe_hooks(&[stop], Some(100), true);
        let counts = || split_live_background_work(&registry.snapshot_for_runtime("runtime", &[]));
        let expected = if adopted { (1, 1) } else { (1, 2) };
        assert_eq!(counts(), expected);
        let mut op = transcript_queue_operation(&notification).unwrap();
        op.session_id = Some("other".into());
        completion.observe_queue_operations(&[op]);
        assert_eq!(counts(), expected);
        if !adopted {
            completion
                .observe_queue_operations(&[transcript_queue_operation(&notification).unwrap()]);
        }
        assert_eq!(counts(), (1, 1), "adopted={adopted}");
        assert!(registry
            .snapshot_for_runtime("runtime", &[])
            .iter()
            .any(|s| s.id == "claude-bg-watch"));
    }
}
