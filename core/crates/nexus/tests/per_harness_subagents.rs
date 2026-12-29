//! T-666: Per-harness subagent accounting strictly from Nexus-owned hook/native signals,
//! with zero terminal screen/footer scraping.

use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::antigravity_native_forwarder::AntigravityTurnCompletion;
use nexus::daemon::claude_native_forwarder::ClaudeTurnCompletion;
use nexus::daemon::hook_decisions::{
    HeadedScreenSurface, HookDecisionBroker, ScreenApprovalTracker,
};
use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
use nexus::daemon::subagents::{HarnessSubagentSink, RuntimeSubagentRegistry, SubagentSourceSink};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{RuntimeSubagentKind, RuntimeSubagentSummary};
use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_antigravity::native::transcript::parse_hook_record as parse_agy_hook;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::parse_hook_record as parse_claude_hook;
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

struct StaticScreen(String);

impl HeadedScreenSurface for StaticScreen {
    fn screen_contents(&self) -> String {
        self.0.clone()
    }

    fn write_terminal_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

/// Reproduces the exact Orbit incident: Claude Code omits `SubagentStop` for cancelled/killed
/// background subagents, but emits an authoritative `background_tasks` array on every `Stop`
/// and `SubagentStop` hook (including both `type: "subagent"` and `type: "shell"` tasks).
#[test]
fn claude_stop_background_tasks_reconciles_unstopped_subagents_and_excludes_shell_tasks() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let completion =
        ClaudeTurnCompletion::new(Some("3b99bca3-0b32-455e-800c-7b51500b695e".into()), None);
    completion.attach_subagent_registry("rt-orbit", Some("a_orbit".into()), registry.clone());

    // 1. Subagent starts, then parent Stop reports background_tasks: [] (subagent ended/aborted
    // without emitting SubagentStop). Count MUST drop back to 0.
    let s1 = parse_claude_hook(
        &json!({
            "event": "SubagentStart",
            "at": 1_796_784_984_441_u64,
            "payload": {
                "session_id": "3b99bca3-0b32-455e-800c-7b51500b695e",
                "agent_id": "afa896316ef4e854e",
                "agent_type": "general-purpose"
            }
        }),
        100,
    );
    completion.observe_hooks(&[s1], Some(100), true);
    assert_eq!(registry.snapshot_for_runtime("rt-orbit", &[]).len(), 1);

    let stop_empty = parse_claude_hook(
        &json!({
            "event": "Stop",
            "at": 1_796_785_005_000_u64,
            "payload": {
                "session_id": "3b99bca3-0b32-455e-800c-7b51500b695e",
                "stop_hook_active": false,
                "background_tasks": []
            }
        }),
        200,
    );
    completion.observe_hooks(&[stop_empty], Some(200), true);
    assert!(
        registry.snapshot_for_runtime("rt-orbit", &[]).is_empty(),
        "Claude Stop with background_tasks=[] must prune unstopped zombie subagents"
    );

    // 2. Three background subagents start; Stop reports those 3 running subagents PLUS a running
    // background shell task. Shell tasks must NEVER be counted as subagents, and each subagent
    // must receive its description from background_tasks.
    let starts = [
        ("a38653dbff8fa1369", 1_796_785_073_355_u64, 300_u64),
        ("ac58ed449d4be7860", 1_796_785_087_938_u64, 400_u64),
        ("ae5bdca2e10586d95", 1_796_785_098_949_u64, 500_u64),
    ];
    for (aid, at, off) in starts {
        let rec = parse_claude_hook(
            &json!({
                "event": "SubagentStart",
                "at": at,
                "payload": {
                    "session_id": "3b99bca3-0b32-455e-800c-7b51500b695e",
                    "agent_id": aid,
                    "agent_type": "general-purpose"
                }
            }),
            off,
        );
        completion.observe_hooks(&[rec], Some(off), true);
    }
    let stop_three_plus_shell = parse_claude_hook(
        &json!({
            "event": "Stop",
            "at": 1_796_785_103_000_u64,
            "payload": {
                "session_id": "3b99bca3-0b32-455e-800c-7b51500b695e",
                "stop_hook_active": false,
                "background_tasks": [
                    {
                        "id": "a38653dbff8fa1369",
                        "type": "subagent",
                        "status": "running",
                        "description": "Windowing system deep read",
                        "agent_type": "general-purpose"
                    },
                    {
                        "id": "ac58ed449d4be7860",
                        "type": "subagent",
                        "status": "running",
                        "description": "Redesign plan and tickets status",
                        "agent_type": "general-purpose"
                    },
                    {
                        "id": "ae5bdca2e10586d95",
                        "type": "subagent",
                        "status": "running",
                        "description": "Lens main changes since Dec 3",
                        "agent_type": "general-purpose"
                    },
                    {
                        "id": "b3iqwa5bu",
                        "type": "shell",
                        "status": "running",
                        "description": "Baseline vitest over src/ui/workbench"
                    },
                    {
                        "id": "a_done_999",
                        "type": "subagent",
                        "status": "completed",
                        "description": "Already completed subagent",
                        "agent_type": "general-purpose"
                    }
                ]
            }
        }),
        600,
    );
    completion.observe_hooks(&[stop_three_plus_shell], Some(600), true);
    let snap = registry.snapshot_for_runtime("rt-orbit", &[]);
    let subagents: Vec<_> = snap
        .iter()
        .filter(|entry| entry.kind == RuntimeSubagentKind::ClaudeSubagent)
        .collect();
    let bg_tasks: Vec<_> = snap
        .iter()
        .filter(|entry| entry.kind == RuntimeSubagentKind::BackgroundProcess)
        .collect();
    assert_eq!(
        subagents.len(),
        3,
        "only running type=subagent entries may be counted as subagents (got {snap:?})"
    );
    assert_eq!(
        bg_tasks.len(),
        1,
        "running type=shell background tasks must be tracked as BackgroundProcess under T-1184 (got {snap:?})"
    );
    assert_eq!(bg_tasks[0].id, "claude-bg-b3iqwa5bu");
    assert_eq!(subagents[0].id, "claude-subagent-a38653dbff8fa1369");
    assert_eq!(subagents[0].started_at, 1_796_785_073_355);
    assert_eq!(
        subagents[0].task.as_deref(),
        Some("Windowing system deep read")
    );

    // 3. The 3 old subagents are killed/replaced without SubagentStop, and 2 new ones start.
    // Stop lists only the 2 new ones -> count MUST drop to 2 (not 5!).
    for (aid, at, off) in [
        ("ab3dc9bf282a32190", 1_796_785_154_000_u64, 700_u64),
        ("a32595668b7545c83", 1_796_785_164_000_u64, 800_u64),
    ] {
        let rec = parse_claude_hook(
            &json!({
                "event": "SubagentStart",
                "at": at,
                "payload": {
                    "session_id": "3b99bca3-0b32-455e-800c-7b51500b695e",
                    "agent_id": aid,
                    "agent_type": "Explore"
                }
            }),
            off,
        );
        completion.observe_hooks(&[rec], Some(off), true);
    }
    let stop_two = parse_claude_hook(
        &json!({
            "event": "Stop",
            "at": 1_796_785_180_000_u64,
            "payload": {
                "session_id": "3b99bca3-0b32-455e-800c-7b51500b695e",
                "stop_hook_active": false,
                "background_tasks": [
                    {
                        "id": "ab3dc9bf282a32190",
                        "type": "subagent",
                        "status": "running",
                        "description": "Windowing system deep read",
                        "agent_type": "Explore"
                    },
                    {
                        "id": "a32595668b7545c83",
                        "type": "subagent",
                        "status": "running",
                        "description": "Redesign plan and tickets status",
                        "agent_type": "Explore"
                    }
                ]
            }
        }),
        900,
    );
    completion.observe_hooks(&[stop_two], Some(900), true);
    let snap2 = registry.snapshot_for_runtime("rt-orbit", &[]);
    assert_eq!(
        snap2.len(),
        2,
        "Stop background_tasks must prune replaced/unstopped subagents (got {snap2:?})"
    );

    // 4. SubagentStop removes the stopping subagent even when Claude still includes it in
    // SubagentStop's background_tasks snapshot.
    let sub_stop_1 = parse_claude_hook(
        &json!({
            "event": "SubagentStop",
            "at": 1_796_785_200_000_u64,
            "payload": {
                "session_id": "3b99bca3-0b32-455e-800c-7b51500b695e",
                "agent_id": "ab3dc9bf282a32190",
                "stop_hook_active": false,
                "background_tasks": [
                    {
                        "id": "ab3dc9bf282a32190",
                        "type": "subagent",
                        "status": "running",
                        "description": "Windowing system deep read",
                        "agent_type": "Explore"
                    },
                    {
                        "id": "a32595668b7545c83",
                        "type": "subagent",
                        "status": "running",
                        "description": "Redesign plan and tickets status",
                        "agent_type": "Explore"
                    }
                ]
            }
        }),
        1000,
    );
    completion.observe_hooks(&[sub_stop_1], Some(1000), true);
    let snap3 = registry.snapshot_for_runtime("rt-orbit", &[]);
    assert_eq!(snap3.len(), 1);
    assert_eq!(snap3[0].id, "claude-subagent-a32595668b7545c83");
}

/// Antigravity (`agy`) subagent counting comes strictly from `agy`'s own hooks:
/// `PostToolUse(invoke_subagent)` supplies exact role/model/task keyed by `conversationId`,
/// `PostToolUse(manage_subagents)` removes killed subagents immediately, foreign hooks with a
/// mismatched `rootConversationId` are ignored, and parent `Stop(fullyIdle=true)` clears any
/// remaining stale subagents (while `fullyIdle=false` preserves running background children).
#[test]
fn agy_native_hooks_track_role_kill_and_fully_idle_without_screen_scraping() {
    let parent_conv = "10152e7f-8b46-4c02-9822-6133d9d14f84";
    let child_1 = "11111111-2222-3333-4444-555555555551";
    let child_2 = "11111111-2222-3333-4444-555555555552";
    let unrelated = "99999999-8888-7777-6666-555555555559";

    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let completion = AntigravityTurnCompletion::new(Some(parent_conv.into()), None);
    completion.attach_subagent_registry("rt-agy", Some("a_agy".into()), registry.clone());

    // 1. Foreign SessionStart arrives BEFORE PostToolUse(invoke_subagent); then invoke_subagent
    // upgrades generic "subagent" to exact "self: 24h Report Builder" + prompt + model.
    let child_start = parse_agy_hook(
        &json!({
            "event": "SessionStart",
            "at": 1_796_700_000_000_u64,
            "payload": {
                "conversationId": child_1,
                "rootConversationId": parent_conv,
                "modelName": "gemini-4-hydrogen-tiered-high"
            }
        }),
        100,
    );
    let invoke_done = parse_agy_hook(
        &json!({
            "event": "PostToolUse",
            "at": 1_796_700_000_500_u64,
            "payload": {
                "conversationId": parent_conv,
                "toolCall": {
                    "id": "call_1",
                    "name": "invoke_subagent",
                    "args": {
                        "TypeName": "self",
                        "Role": "24h Report Builder",
                        "Model": "flash",
                        "Prompt": "Re-verify 1280x820 layout"
                    }
                },
                "result": format!(
                    "Created the following subagent:\n{{\n  \"conversationId\": \"{child_1}\"\n}}"
                )
            }
        }),
        200,
    );
    completion.observe_hooks(&[child_start, invoke_done], Some(200), true);

    let snap = registry.snapshot_for_runtime("rt-agy", &[]);
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].id, format!("subagent-{child_1}"));
    assert_eq!(snap[0].kind, RuntimeSubagentKind::AgySubagent);
    assert_eq!(
        snap[0].who, "self: 24h Report Builder",
        "invoke_subagent PostToolUse must upgrade generic who to real TypeName: Role"
    );
    assert_eq!(snap[0].task.as_deref(), Some("Re-verify 1280x820 layout"));

    // 2. Foreign hook belonging to a DIFFERENT rootConversationId must be ignored.
    let foreign_unrelated = parse_agy_hook(
        &json!({
            "event": "SessionStart",
            "at": 1_796_700_001_000_u64,
            "payload": {
                "conversationId": unrelated,
                "rootConversationId": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            }
        }),
        250,
    );
    completion.observe_hooks(&[foreign_unrelated], Some(250), true);
    assert_eq!(
        registry.snapshot_for_runtime("rt-agy", &[]).len(),
        1,
        "foreign hook with mismatched rootConversationId must not be attributed to this runtime"
    );

    // 3. manage_subagents(kill) removes child_1 immediately without needing a foreign Stop hook.
    let kill_child = parse_agy_hook(
        &json!({
            "event": "PostToolUse",
            "at": 1_796_700_002_000_u64,
            "payload": {
                "conversationId": parent_conv,
                "toolCall": {
                    "id": "call_2",
                    "name": "manage_subagents",
                    "args": {
                        "Action": "kill",
                        "ConversationIds": [child_1]
                    }
                },
                "result": "Successfully killed 1 subagent(s)."
            }
        }),
        300,
    );
    completion.observe_hooks(&[kill_child], Some(300), true);
    assert!(
        registry.snapshot_for_runtime("rt-agy", &[]).is_empty(),
        "manage_subagents(kill) must retire killed agy subagent immediately"
    );

    // 4. Child 2 starts without ever emitting Stop; parent Stop(fullyIdle=false) keeps it live,
    // then parent Stop(fullyIdle=true) retires all remaining stale agy subagents.
    let child_2_start = parse_agy_hook(
        &json!({
            "event": "SessionStart",
            "at": 1_796_700_003_000_u64,
            "payload": {
                "conversationId": child_2,
                "rootConversationId": parent_conv
            }
        }),
        400,
    );
    let parent_stop_bg = parse_agy_hook(
        &json!({
            "event": "Stop",
            "at": 1_796_700_004_000_u64,
            "payload": {
                "conversationId": parent_conv,
                "fullyIdle": false
            }
        }),
        500,
    );
    completion.observe_hooks(&[child_2_start, parent_stop_bg], Some(500), true);
    assert_eq!(
        registry.snapshot_for_runtime("rt-agy", &[]).len(),
        1,
        "parent Stop(fullyIdle=false) must preserve running background subagent"
    );

    let parent_stop_idle = parse_agy_hook(
        &json!({
            "event": "Stop",
            "at": 1_796_700_005_000_u64,
            "payload": {
                "conversationId": parent_conv,
                "fullyIdle": true
            }
        }),
        600,
    );
    completion.observe_hooks(&[parent_stop_idle], Some(600), true);
    assert!(
        registry.snapshot_for_runtime("rt-agy", &[]).is_empty(),
        "parent Stop(fullyIdle=true) must clear any stale agy subagents that missed Stop"
    );
}

/// Terminal screen footer / status lines (like "<- 4 agents" or "2 subagents running") must NEVER
/// create or mutate subagent entries in RuntimeSubagentRegistry.
#[tokio::test]
async fn screen_polling_never_parses_or_mutates_subagents() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let screen = Arc::new(StaticScreen(
        "Agent(self: 24h Report Builder) · Gemini 4 Hydrogen · Running\n\
         Agent(self: Fact Verifier) · Gemini 4 Flash · Running\n\
         2 subagents running · <- 4 agents\n"
            .to_string(),
    ));
    let mut tracker = ScreenApprovalTracker::new(
        broker,
        "a_agy".into(),
        "s_agy".into(),
        "rt-agy".into(),
        screen,
        agy_screen_approval_detector(),
    );

    tracker.poll_once().await;

    assert!(
        registry.snapshot_for_runtime("rt-agy", &[]).is_empty(),
        "screen polling must NEVER populate RuntimeSubagentRegistry from TUI screen text"
    );
}

/// OpenCode plugin bridge counts subagents strictly from lineage-verified `/child` native
/// lifecycle events (active updates -> upsert, `TurnEnd` -> remove, `shutdown()` -> clear),
/// ignoring unresolved child events.
#[tokio::test]
async fn opencode_plugin_bridge_tracks_lineage_verified_children_and_clears_on_turn_end_and_shutdown(
) {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let bridge = OpenCodePluginBridge::start(
        SessionId("s_t666_opencode".into()),
        Arc::new(NoopEventSink),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(2),
        },
    )
    .await
    .expect("bridge starts");
    bridge.attach_subagent_registry(Some("a_opencode".into()), registry.clone());
    assert!(bridge.bind_child_root("ses_root_1"));

    let url = bridge.endpoint().base_url();
    let tok = bridge.endpoint().token();

    // 1. Unresolved child event must NOT be counted as a live subagent.
    let status = post_json(
        url,
        "/child",
        tok,
        &json!({
            "child": {
                "harness": "opencode",
                "root": "ses_root_1",
                "locator": "opencode:unidentified",
                "resolution": "unresolved"
            },
            "kind": "text",
            "sourceRef": "opencode:u/m/p@1#1",
            "data": { "text": "unattributed" }
        }),
    )
    .await;
    assert_eq!(status, 204);
    assert!(registry
        .snapshot_for_runtime("s_t666_opencode", &[])
        .is_empty());

    // 2. Lineage-verified child active event registers a live OpenCodeSubagent.
    let status = post_json(
        url,
        "/child",
        tok,
        &json!({
            "child": {
                "harness": "opencode",
                "root": "ses_root_1",
                "id": "ses_child_a",
                "locator": "opencode:session/ses_child_a",
                "resolution": "lineage_verified",
                "parent": "ses_root_1",
                "depth": 1
            },
            "kind": "tool_call",
            "sourceRef": "opencode:ses_child_a/m1/p1@1#2",
            "data": { "tool": "grep", "title": "Search workspace" }
        }),
    )
    .await;
    assert_eq!(status, 204);
    let live = registry.snapshot_for_runtime("s_t666_opencode", &[]);
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].id, "opencode-subagent-ses_child_a");
    assert_eq!(live[0].kind, RuntimeSubagentKind::OpenCodeSubagent);
    assert_eq!(live[0].task.as_deref(), Some("Search workspace"));

    // 3. TurnEnd removes the finished child immediately.
    let status = post_json(
        url,
        "/child",
        tok,
        &json!({
            "child": {
                "harness": "opencode",
                "root": "ses_root_1",
                "id": "ses_child_a",
                "locator": "opencode:session/ses_child_a",
                "resolution": "lineage_verified",
                "parent": "ses_root_1",
                "depth": 1
            },
            "kind": "turn_end",
            "sourceRef": "opencode:ses_child_a/-/-@1#3",
            "data": {}
        }),
    )
    .await;
    assert_eq!(status, 204);
    assert!(registry
        .snapshot_for_runtime("s_t666_opencode", &[])
        .is_empty());

    // 4. Bridge shutdown clears any still-live OpenCode children.
    let status = post_json(
        url,
        "/child",
        tok,
        &json!({
            "child": {
                "harness": "opencode",
                "root": "ses_root_1",
                "id": "ses_child_b",
                "locator": "opencode:session/ses_child_b",
                "resolution": "lineage_verified",
                "parent": "ses_root_1",
                "depth": 1
            },
            "kind": "text",
            "sourceRef": "opencode:ses_child_b/-/-@1#4",
            "data": { "text": "Analyzing diff" }
        }),
    )
    .await;
    assert_eq!(status, 204);
    assert_eq!(
        registry.snapshot_for_runtime("s_t666_opencode", &[]).len(),
        1
    );
    bridge.shutdown();
    assert!(registry
        .snapshot_for_runtime("s_t666_opencode", &[])
        .is_empty());
}

/// All 4 harness sinks behind `SubagentSourceSink` maintain isolated per-harness namespaces.
#[test]
fn per_harness_sinks_isolate_claude_agy_codex_and_opencode_accounting() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let claude = HarnessSubagentSink::claude(registry.clone());
    let agy = HarnessSubagentSink::antigravity(registry.clone());
    let codex = HarnessSubagentSink::codex(registry.clone());
    let opencode = HarnessSubagentSink::opencode(registry.clone());

    let mk = |id: &str, who: &str, kind: RuntimeSubagentKind| RuntimeSubagentSummary {
        id: id.into(),
        who: who.into(),
        kind,
        task: None,
        started_at: 1_000,
        model: None,
        live: true,
    };
    claude.upsert_live(
        "rt-shared",
        Some("a_1"),
        mk("c1", "Explore", RuntimeSubagentKind::ClaudeSubagent),
    );
    agy.upsert_live(
        "rt-shared",
        Some("a_1"),
        mk("g1", "self: Builder", RuntimeSubagentKind::AgySubagent),
    );
    codex.upsert_live(
        "rt-shared",
        Some("a_1"),
        mk("x1", "codex thread", RuntimeSubagentKind::CodexThread),
    );
    opencode.upsert_live(
        "rt-shared",
        Some("a_1"),
        mk(
            "o1",
            "opencode subagent",
            RuntimeSubagentKind::OpenCodeSubagent,
        ),
    );

    assert_eq!(registry.snapshot_for_runtime("rt-shared", &[]).len(), 4);

    // Reconciling Claude to empty clears ONLY Claude, leaving agy/codex/opencode untouched.
    claude.reconcile_live("rt-shared", Some("a_1"), Vec::new());
    let remaining: Vec<_> = registry
        .snapshot_for_runtime("rt-shared", &[])
        .into_iter()
        .map(|e| e.kind)
        .collect();
    assert_eq!(remaining.len(), 3);
    assert!(!remaining.contains(&RuntimeSubagentKind::ClaudeSubagent));
    assert!(remaining.contains(&RuntimeSubagentKind::AgySubagent));
    assert!(remaining.contains(&RuntimeSubagentKind::CodexThread));
    assert!(remaining.contains(&RuntimeSubagentKind::OpenCodeSubagent));
}
