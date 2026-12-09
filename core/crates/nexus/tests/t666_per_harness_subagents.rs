//! T-666: Per-harness subagent accounting strictly from Nexus-owned hook/native signals,
//! with zero terminal screen/footer scraping.

use std::sync::Arc;

use nexus::daemon::antigravity_native_forwarder::AntigravityTurnCompletion;
use nexus::daemon::claude_native_forwarder::ClaudeTurnCompletion;
use nexus::daemon::hook_decisions::{
    HeadedScreenSurface, HookDecisionBroker, ScreenApprovalTracker,
};
use nexus::daemon::subagents::RuntimeSubagentRegistry;
use nexus_contracts::RuntimeSubagentKind;
use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_antigravity::native::transcript::parse_hook_record as parse_agy_hook;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::parse_hook_record as parse_claude_hook;
use serde_json::json;

struct StaticScreen(String);

impl HeadedScreenSurface for StaticScreen {
    fn screen_contents(&self) -> String {
        self.0.clone()
    }

    fn write_terminal_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

/// Reproduces the exact Orin incident: Claude Code omits `SubagentStop` for cancelled/killed
/// background subagents, but emits an authoritative `background_tasks` array on every `Stop`
/// and `SubagentStop` hook (including both `type: "subagent"` and `type: "shell"` tasks).
#[test]
fn t666_claude_stop_background_tasks_reconciles_unstopped_subagents_and_excludes_shell_tasks() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let completion = ClaudeTurnCompletion::new(Some("3b99bca3-0b32-455e-800c-7b51500b695e".into()), None);
    completion.attach_subagent_registry("rt-orin", Some("a_orin".into()), registry.clone());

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
    assert_eq!(registry.snapshot_for_runtime("rt-orin", &[]).len(), 1);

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
        registry.snapshot_for_runtime("rt-orin", &[]).is_empty(),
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
    let snap = registry.snapshot_for_runtime("rt-orin", &[]);
    assert_eq!(
        snap.len(),
        3,
        "only running type=subagent entries may be counted (got {snap:?})"
    );
    assert_eq!(snap[0].id, "claude-subagent-a38653dbff8fa1369");
    assert_eq!(snap[0].started_at, 1_796_785_073_355);
    assert_eq!(snap[0].task.as_deref(), Some("Windowing system deep read"));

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
    let snap2 = registry.snapshot_for_runtime("rt-orin", &[]);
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
    let snap3 = registry.snapshot_for_runtime("rt-orin", &[]);
    assert_eq!(snap3.len(), 1);
    assert_eq!(snap3[0].id, "claude-subagent-a32595668b7545c83");
}

/// Antigravity (`agy`) subagent counting comes strictly from `agy`'s own hooks:
/// `PostToolUse(invoke_subagent)` supplies exact role/model/task keyed by `conversationId`,
/// `PostToolUse(manage_subagents)` removes killed subagents immediately, foreign hooks with a
/// mismatched `rootConversationId` are ignored, and parent `Stop(fullyIdle=true)` clears any
/// remaining stale subagents (while `fullyIdle=false` preserves running background children).
#[test]
fn t666_agy_native_hooks_track_role_kill_and_fully_idle_without_screen_scraping() {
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
async fn t666_screen_polling_never_parses_or_mutates_subagents() {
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
    )
    .with_subagents(registry.clone());

    tracker.poll_once().await;

    assert!(
        registry.snapshot_for_runtime("rt-agy", &[]).is_empty(),
        "screen polling must NEVER populate RuntimeSubagentRegistry from TUI screen text"
    );
}
