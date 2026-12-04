use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus::daemon::antigravity_native_forwarder::AntigravityTurnCompletion;
use nexus::daemon::claude_native_forwarder::ClaudeTurnCompletion;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::proc_workers::{
    scan_proc_snapshot_for_runtimes, ProcSnapshot, ProcSnapshotEntry,
};
use nexus::daemon::subagents::{spawn_proc_worker_watcher_with, RuntimeSubagentRegistry};
use nexus_contracts::{GatewayProjectionKind, RuntimeSubagentKind, RuntimeSubagentSummary};
use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_antigravity::native::transcript::parse_hook_record as parse_agy_hook;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::parse_hook_record as parse_claude_hook;
use nexus_harness_core::{LiveScreenSubagentRow, LiveScreenSubagentSnapshot};
use serde_json::json;

fn entry(id: &str, who: &str, kind: RuntimeSubagentKind, started_at: i64) -> RuntimeSubagentSummary {
    RuntimeSubagentSummary {
        id: id.to_string(),
        who: who.to_string(),
        kind,
        task: None,
        started_at,
        model: None,
        live: true,
    }
}

#[test]
fn registry_upsert_merge_dedupe_sort_and_clear() {
    let registry = RuntimeSubagentRegistry::new();

    registry.upsert("rt-1", Some("a_1"), entry("b", "Plan", RuntimeSubagentKind::ClaudeSubagent, 200));
    registry.upsert("rt-1", Some("a_1"), entry("a", "Explore", RuntimeSubagentKind::ClaudeSubagent, 100));

    // Upserting the same id preserves earlier started_at and merges task/model.
    let mut enriched = entry("a", "Explore", RuntimeSubagentKind::ClaudeSubagent, 500);
    enriched.task = Some("scan routes".into());
    enriched.model = Some("claude-sonnet".into());
    registry.upsert("rt-1", Some("a_1"), enriched);

    let snap = registry.snapshot_for_runtime("rt-1", &[]);
    assert_eq!(snap.len(), 2);
    assert_eq!(snap[0].id, "a");
    assert_eq!(snap[0].started_at, 100);
    assert_eq!(snap[0].task.as_deref(), Some("scan routes"));
    assert_eq!(snap[0].model.as_deref(), Some("claude-sonnet"));
    assert_eq!(snap[1].id, "b");

    // Replacing a source preserves other sources and earlier timestamps.
    registry.upsert_with_source(
        "rt-1",
        Some("a_1"),
        "hook",
        entry("h-1", "subagent", RuntimeSubagentKind::AgySubagent, 150),
    );
    registry.replace_source(
        "rt-1",
        Some("a_1"),
        "screen",
        vec![entry("scr-0", "Shell Runner", RuntimeSubagentKind::AgySubagent, 300)],
    );
    assert_eq!(registry.snapshot_for_runtime("rt-1", &[]).len(), 4);

    registry.clear_kind("rt-1", RuntimeSubagentKind::ClaudeSubagent);
    let after_kind_clear = registry.snapshot_for_runtime("rt-1", &[]);
    assert_eq!(after_kind_clear.len(), 2);
    assert!(after_kind_clear.iter().all(|e| e.kind == RuntimeSubagentKind::AgySubagent));

    assert!(registry.remove("rt-1", "h-1"));
    assert!(!registry.remove("rt-1", "missing"));

    registry.clear_runtime("rt-1");
    assert!(registry.snapshot_for_runtime("rt-1", &[]).is_empty());
}

#[test]
fn claude_subagent_hooks_upsert_remove_rotate_and_clear_on_invalidate() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let completion = ClaudeTurnCompletion::new(Some("root-1".into()), None);
    completion.attach_subagent_registry("rt-claude", Some("a_claude".into()), registry.clone());

    let start = parse_claude_hook(
        &json!({
            "event": "SubagentStart",
            "at": 1_795_947_816_000_u64,
            "payload": {
                "session_id": "root-1",
                "agent_id": "sub-1",
                "agent_type": "Explore",
                "model": "claude-haiku-4-5",
                "prompt": "Find all gateway endpoints"
            }
        }),
        100,
    );
    completion.observe_hooks(&[start], Some(100), true);

    let live = registry.snapshot_for_runtime("rt-claude", &[]);
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].id, "claude-subagent-sub-1");
    assert_eq!(live[0].who, "Explore");
    assert_eq!(live[0].kind, RuntimeSubagentKind::ClaudeSubagent);
    assert_eq!(live[0].started_at, 1_795_947_816_000);
    assert_eq!(live[0].model.as_deref(), Some("claude-haiku-4-5"));
    assert_eq!(live[0].task.as_deref(), Some("Find all gateway endpoints"));

    let stop = parse_claude_hook(
        &json!({
            "event": "SubagentStop",
            "at": 1_795_947_820_000_u64,
            "payload": {
                "session_id": "root-1",
                "agent_id": "sub-1"
            }
        }),
        200,
    );
    completion.observe_hooks(&[stop], Some(200), true);
    assert!(registry.snapshot_for_runtime("rt-claude", &[]).is_empty());

    // Start a second subagent, then rotate session via SessionStart -> cleared.
    let start2 = parse_claude_hook(
        &json!({
            "event": "SubagentStart",
            "at": 1_795_947_825_000_u64,
            "payload": {
                "session_id": "root-1",
                "agent_id": "sub-2",
                "agent_type": "Plan"
            }
        }),
        300,
    );
    completion.observe_hooks(&[start2], Some(300), true);
    assert_eq!(registry.snapshot_for_runtime("rt-claude", &[]).len(), 1);

    let rotate = parse_claude_hook(
        &json!({
            "event": "SessionStart",
            "payload": {
                "session_id": "root-2"
            }
        }),
        400,
    );
    completion.observe_hooks(&[rotate], Some(400), true);
    assert!(registry.snapshot_for_runtime("rt-claude", &[]).is_empty());

    // Start under root-2, then invalidate -> cleared.
    let start3 = parse_claude_hook(
        &json!({
            "event": "SubagentStart",
            "payload": {
                "session_id": "root-2",
                "agent_id": "sub-3",
                "agent_type": "Explore"
            }
        }),
        500,
    );
    completion.observe_hooks(&[start3], Some(500), true);
    assert_eq!(registry.snapshot_for_runtime("rt-claude", &[]).len(), 1);
    completion.invalidate();
    assert!(registry.snapshot_for_runtime("rt-claude", &[]).is_empty());
}

#[test]
fn antigravity_foreign_hooks_and_screen_reconciliation() {
    let registry = Arc::new(RuntimeSubagentRegistry::new());
    let completion = AntigravityTurnCompletion::new(Some("conv-root".into()), None);
    completion.attach_subagent_registry("rt-agy", Some("a_agy".into()), registry.clone());

    let foreign_start = parse_agy_hook(
        &json!({
            "event": "PreInvocation",
            "at": 1_795_947_900_000_u64,
            "payload": {
                "conversationId": "conv-child-1",
                "invocationNum": 0,
                "modelName": "gemini-4-neon",
                "lastUserInput": "Run cargo clippy check"
            }
        }),
        100,
    );
    completion.observe_hooks(&[foreign_start], Some(100), true);

    let live = registry.snapshot_for_runtime("rt-agy", &[]);
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].id, "subagent-conv-child-1");
    assert_eq!(live[0].who, "subagent");
    assert_eq!(live[0].kind, RuntimeSubagentKind::AgySubagent);
    assert_eq!(live[0].task.as_deref(), Some("Run cargo clippy check"));
    assert_eq!(live[0].model.as_deref(), Some("gemini-4-neon"));

    // Screen reconciliation enriches generic `who` on the hook-tracked subagent and surfaces any
    // additional screen-only row up to active_count.
    registry.reconcile_screen_subagents(
        "rt-agy",
        Some("a_agy"),
        &LiveScreenSubagentSnapshot {
            kind: RuntimeSubagentKind::AgySubagent,
            active_count: Some(2),
            rows: vec![
                LiveScreenSubagentRow {
                    who: "self: Shell Runner".into(),
                    model: Some("Gemini 4 Neon".into()),
                },
                LiveScreenSubagentRow {
                    who: "self: File Reader".into(),
                    model: None,
                },
            ],
        },
        1_795_947_901_000,
    );
    let reconciled = registry.snapshot_for_runtime("rt-agy", &[]);
    assert_eq!(reconciled.len(), 2);
    assert_eq!(reconciled[0].who, "self: Shell Runner");
    assert_eq!(reconciled[1].who, "self: File Reader");

    // When active_count drops to 0, screen-only row disappears while hook row awaits terminal Stop.
    registry.reconcile_screen_subagents(
        "rt-agy",
        Some("a_agy"),
        &LiveScreenSubagentSnapshot {
            kind: RuntimeSubagentKind::AgySubagent,
            active_count: Some(0),
            rows: Vec::new(),
        },
        1_795_947_905_000,
    );
    let after_zero = registry.snapshot_for_runtime("rt-agy", &[]);
    assert_eq!(after_zero.len(), 1);
    assert_eq!(after_zero[0].id, "subagent-conv-child-1");

    // Non-terminal Stop (fullyIdle=false) keeps foreign subagent live; terminal Stop removes it.
    let non_terminal = parse_agy_hook(
        &json!({
            "event": "Stop",
            "payload": {
                "conversationId": "conv-child-1",
                "fullyIdle": false
            }
        }),
        200,
    );
    completion.observe_hooks(&[non_terminal], Some(200), true);
    assert_eq!(registry.snapshot_for_runtime("rt-agy", &[]).len(), 1);

    let terminal_stop = parse_agy_hook(
        &json!({
            "event": "Stop",
            "payload": {
                "conversationId": "conv-child-1",
                "fullyIdle": true
            }
        }),
        300,
    );
    completion.observe_hooks(&[terminal_stop], Some(300), true);
    assert!(registry.snapshot_for_runtime("rt-agy", &[]).is_empty());
}

fn projection_wakes(
    rx: &mut tokio::sync::broadcast::Receiver<GatewayStreamFrame>,
) -> Vec<(String, String)> {
    let mut wakes = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event } = frame {
            if event.kind == GatewayProjectionKind::RuntimeSubagentsChanged {
                let rt = event
                    .payload
                    .get("runtimeId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let aid = event
                    .payload
                    .get("agentId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                wakes.push((rt, aid));
            }
        }
    }
    wakes
}

#[tokio::test]
async fn proc_worker_watcher_wakes_on_appearance_disappearance_and_runtime_stop_excluding_siblings() {
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let registry = Arc::new(RuntimeSubagentRegistry::with_gateway_stream(Some(publisher)));

    // Three active runtimes: rt-a (root pid 100), independent sibling rt-b (root pid 200),
    // and nested sibling rt-c (root pid 300 with ppid 100) to verify BFS sibling fencing.
    let owners: Arc<Mutex<Vec<(String, String, u32)>>> = Arc::new(Mutex::new(vec![
        ("rt-a".into(), "a_alpha".into(), 100),
        ("rt-b".into(), "a_beta".into(), 200),
        ("rt-c".into(), "a_gamma".into(), 300),
    ]));

    // Start with no workers at all.
    let snapshot: Arc<Mutex<ProcSnapshot>> = Arc::new(Mutex::new(ProcSnapshot {
        btime_secs: 1_700_000_000,
        clk_tck: 100,
        entries: vec![
            ProcSnapshotEntry {
                pid: 100,
                ppid: 1,
                state: 'S',
                starttime: 100,
                argv: vec!["codex".into()],
            },
            ProcSnapshotEntry {
                pid: 200,
                ppid: 1,
                state: 'S',
                starttime: 200,
                argv: vec!["codex".into()],
            },
            ProcSnapshotEntry {
                pid: 300,
                ppid: 100, // nested sibling runtime root must remain fenced from rt-a
                state: 'S',
                starttime: 300,
                argv: vec!["codex".into()],
            },
        ],
    }));

    let scan_count = Arc::new(AtomicUsize::new(0));
    let owners_for_load = owners.clone();
    let snap_for_scan = snapshot.clone();
    let scans_for_closure = scan_count.clone();

    let handle = spawn_proc_worker_watcher_with(
        registry.clone(),
        Duration::from_millis(15),
        move || {
            let owners = owners_for_load.lock().unwrap().clone();
            async move { owners }
        },
        move |roots| {
            scans_for_closure.fetch_add(1, Ordering::SeqCst);
            let snap = snap_for_scan.lock().unwrap().clone();
            scan_proc_snapshot_for_runtimes(&snap, &roots)
        },
    );

    // Let initial quiet polls settle: no workers -> zero wakes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        projection_wakes(&mut rx).is_empty(),
        "quiet runtimes with no workers must emit no wakeups"
    );

    // 1. Workers appear under rt-a (pid 101), rt-b (pid 201), and nested sibling rt-c (pid 301).
    // Even though pid 300 has ppid 100, BFS stops at sibling root 300 so rt-a sees only pid 101.
    {
        let mut s = snapshot.lock().unwrap();
        s.entries.push(ProcSnapshotEntry {
            pid: 101,
            ppid: 100,
            state: 'S',
            starttime: 500,
            argv: vec!["codex".into(), "exec".into(), "audit".into()],
        });
        s.entries.push(ProcSnapshotEntry {
            pid: 201,
            ppid: 200,
            state: 'S',
            starttime: 600,
            argv: vec!["codex".into(), "exec".into(), "sibling-task".into()],
        });
        s.entries.push(ProcSnapshotEntry {
            pid: 301,
            ppid: 300,
            state: 'S',
            starttime: 700,
            argv: vec!["codex".into(), "exec".into(), "nested-sibling".into()],
        });
    }

    let mut seen_appear = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline && seen_appear.len() < 3 {
        seen_appear.extend(projection_wakes(&mut rx));
        if seen_appear.len() < 3 {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
    seen_appear.sort();
    assert_eq!(
        seen_appear,
        vec![
            ("rt-a".to_string(), "a_alpha".to_string()),
            ("rt-b".to_string(), "a_beta".to_string()),
            ("rt-c".to_string(), "a_gamma".to_string()),
        ],
        "worker appearance during quiet runtime must wake each owning runtime"
    );

    // Verify scanned attribution kept nested sibling rt-c fenced from rt-a.
    let current_snap = snapshot.lock().unwrap().clone();
    let attributed = scan_proc_snapshot_for_runtimes(
        &current_snap,
        &[("rt-a".into(), 100), ("rt-b".into(), 200), ("rt-c".into(), 300)],
    );
    assert_eq!(attributed["rt-a"].len(), 1);
    assert_eq!(attributed["rt-a"][0].task.as_deref(), Some("audit"));
    assert_eq!(attributed["rt-b"].len(), 1);
    assert_eq!(attributed["rt-b"][0].task.as_deref(), Some("sibling-task"));
    assert_eq!(attributed["rt-c"].len(), 1);
    assert_eq!(attributed["rt-c"][0].task.as_deref(), Some("nested-sibling"));

    // Steady state produces zero duplicate wakes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        projection_wakes(&mut rx).is_empty(),
        "steady-state polls must not emit duplicate wakeups"
    );

    // 2. Worker under rt-a exits during a quiet runtime -> wakes rt-a only and converges.
    {
        let mut s = snapshot.lock().unwrap();
        s.entries.retain(|e| e.pid != 101);
    }
    let mut seen_exit = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline && seen_exit.is_empty() {
        seen_exit.extend(projection_wakes(&mut rx));
        if seen_exit.is_empty() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
    assert_eq!(
        seen_exit,
        vec![("rt-a".to_string(), "a_alpha".to_string())],
        "worker disappearance must wake rt-a automatically"
    );

    // 3. Sibling rt-b stops (dropped from active owners) while pid 201 still exists in /proc:
    // stopped runtime must wake cleanup and remain excluded afterward.
    {
        let mut o = owners.lock().unwrap();
        o.retain(|(rt, _, _)| rt != "rt-b");
    }
    let mut seen_stop = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline && seen_stop.is_empty() {
        seen_stop.extend(projection_wakes(&mut rx));
        if seen_stop.is_empty() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
    assert_eq!(
        seen_stop,
        vec![("rt-b".to_string(), "a_beta".to_string())],
        "stopping a runtime with scanned workers must emit a cleanup wakeup"
    );

    // 4. Clean lifecycle shutdown halts background polling.
    handle.shutdown().await;
    let count_after_shutdown = scan_count.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        scan_count.load(Ordering::SeqCst),
        count_after_shutdown,
        "watcher must stop polling after shutdown"
    );

    // 5. Explicit defensive check: stopped runtime keys passed into reconcile_scanned_workers are
    // excluded and never re-admitted.
    let fresh_registry = RuntimeSubagentRegistry::new();
    let mut forged = HashMap::new();
    forged.insert(
        "rt-stopped".to_string(),
        vec![entry("w-stopped", "codex exec", RuntimeSubagentKind::CodexExec, 10)],
    );
    assert!(
        fresh_registry
            .reconcile_scanned_workers(&[("rt-a".into(), "a_alpha".into(), 100)], forged)
            .is_empty(),
        "stopped runtimes must remain excluded from reconcile_scanned_workers"
    );
}
