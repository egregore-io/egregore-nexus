//! Real-binary live smoke tests for built-in ACP adapters.
//!
//! These drive actual harness ACP bridges (a real model, real network), so
//! they are `#[ignore]`d by default and additionally **skip if the binary/runtime is absent** —
//! they never fail a machine that simply doesn't have the harness installed. Run them on a
//! machine that has the binaries + credentials with:
//!
//! ```bash
//! # build the live spawn path, then run the ignored smoke tests single-threaded
//! cargo test -p nexus-agent --test live_smoke -- --ignored --nocapture --test-threads=1
//! ```
//!
//! What they verify on a real machine: spawn the bridge → ACP `initialize` → `session/new` →
//! one `session/prompt` → at least one `session/update` chunk relayed back. That is the same
//! path two real instances use to talk on the Nexus bus.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::Stdio;

use nexus_agent::adapter::{AcpEngine, Adapter, HarnessCommand, HermesAdapter, OpenCodeAdapter};
use nexus_contracts::AgentUpdateKind;

/// True if `program` resolves on PATH (best-effort: `program --version`). Used to skip the live
/// smoke when the harness runtime (e.g. `npx`/`node`) isn't installed.
fn program_available(program: &str) -> bool {
    std::process::Command::new(program)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Run one real turn through `adapter`, asserting a non-empty reply. Shared by both smokes.
async fn smoke_one_turn(adapter: impl Adapter, label: &str) {
    if let Err(e) = adapter.open_session().await {
        // A missing binary / auth / network issue must skip, not fail.
        eprintln!("[skip] {label}: open_session failed (binary/auth/network?): {e}");
        return;
    }
    adapter
        .inject("Reply with the single word: pong".to_string())
        .await
        .unwrap_or_else(|e| panic!("{label}: inject failed after a successful open: {e}"));
    let events = adapter
        .stream_updates()
        .await
        .unwrap_or_else(|e| panic!("{label}: stream_updates failed: {e}"));
    // The reply text is the `Text`-kind events of the full pass-through stream.
    let reply: String = events
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|t| t.as_str())
                .map(str::to_owned)
        })
        .collect();
    eprintln!("[{label}] reply: {reply:?}");
    assert!(
        !reply.trim().is_empty(),
        "{label}: expected a non-empty relayed reply"
    );
}

#[tokio::test]
#[ignore = "requires a real `opencode` binary with ACP support"]
async fn opencode_live_one_turn() {
    let adapter = OpenCodeAdapter::new(nexus_agent::adapter::engine::LaunchCtx::default());
    if !program_available(&adapter.command().program) {
        eprintln!(
            "[skip] opencode: `{}` not on PATH",
            adapter.command().program
        );
        return;
    }
    smoke_one_turn(adapter, "opencode").await;
}

#[tokio::test]
#[ignore = "requires a real `opencode` binary with ACP support and credentials"]
async fn opencode_live_one_turn_with_nexus_config() {
    let dir = std::env::temp_dir().join(format!(
        "nexus-opencode-live-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("temp live opencode cwd");
    let cwd = dir.to_string_lossy().into_owned();
    let adapter = OpenCodeAdapter::new(nexus_agent::adapter::engine::LaunchCtx {
        cwd: Some(cwd),
        env: vec![
            ("NEXUS_NAME".into(), "live-opencode-probe".into()),
            ("NEXUS_CLIENT_KEY".into(), "nexus_ck_live_probe".into()),
            ("NEXUS_PROJECT".into(), "default".into()),
            ("NEXUS_AGENT".into(), "opencode".into()),
        ],
        bus_name: Some("live-opencode-probe".into()),
        bus_project: Some("default".into()),
        bus_client_key: Some("nexus_ck_live_probe".into()),
        bus_agent: Some("opencode".into()),
        ..Default::default()
    });
    if !program_available(&adapter.command().program) {
        eprintln!(
            "[skip] opencode: `{}` not on PATH",
            adapter.command().program
        );
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    smoke_one_turn(adapter, "opencode+nexus-config").await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "requires a real `hermes` binary with ACP support"]
async fn hermes_live_one_turn() {
    let adapter = HermesAdapter::new(nexus_agent::adapter::engine::LaunchCtx::default());
    if !program_available(&adapter.command().program) {
        eprintln!("[skip] hermes: `{}` not on PATH", adapter.command().program);
        return;
    }
    smoke_one_turn(adapter, "hermes").await;
}

/// T-1330 live e2e helper: drive a real headless ACP bridge (`codex-acp.mjs` or
/// `claude-agent-acp.mjs`) through `AcpEngine` on an isolated temp cwd with a prompt that runs
/// a multi-line shell command and then writes a short summary paragraph. Asserts:
/// 1. At least one real tool call executed.
/// 2. Zero fieldless `{"id": "..."}` tool_call updates were emitted.
/// 3. The post-tool assistant reply stays on ONE single `acp_msg_*` itemId (one bubble).
async fn live_single_bubble_probe(label: &str, bridge_script: &str) {
    let bin_dir = match std::env::var("NEXUS_LIVE_ACP_BIN_DIR") {
        Ok(dir) if !dir.trim().is_empty() => PathBuf::from(dir),
        _ => {
            eprintln!("[skip] {label}: set NEXUS_LIVE_ACP_BIN_DIR to run real headless e2e");
            return;
        }
    };
    let script_path = bin_dir.join(bridge_script);
    if !script_path.exists() {
        eprintln!("[skip] {label}: {} not found", script_path.display());
        return;
    }

    let dir = std::env::temp_dir().join(format!(
        "t1330-live-{label}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("temp isolated cwd");
    let cwd = dir.to_string_lossy().into_owned();

    let engine =
        AcpEngine::for_harness(nexus_contracts::HarnessId::new(label).expect("valid harness id"));
    let mut env = Vec::new();
    for key in ["CODEX_PATH", "CLAUDE_CODE_EXECUTABLE"] {
        if let Ok(val) = std::env::var(key) {
            env.push((key.to_string(), val));
        }
    }
    let cmd = HarnessCommand {
        program: "node".into(),
        args: vec![script_path.to_string_lossy().into_owned()],
        cwd: Some(cwd.clone()),
        env,
    };

    engine
        .spawn_and_initialize(&cmd)
        .await
        .unwrap_or_else(|e| panic!("{label}: spawn_and_initialize failed: {e}"));

    let ctx = nexus_agent::adapter::engine::LaunchCtx {
        cwd: Some(cwd.clone()),
        ..Default::default()
    };
    engine
        .new_session(Some(&cwd), &ctx)
        .await
        .unwrap_or_else(|e| panic!("{label}: new_session failed: {e}"));

    let prompt = "Run this exact shell command: `for i in 1 2 3 4 5; do echo line-$i; sleep 0.05; done`. \
        After it finishes, reply with one single short paragraph of 2 sentences confirming all 5 lines printed cleanly."
        .to_string();

    engine
        .inject(prompt)
        .await
        .unwrap_or_else(|e| panic!("{label}: inject failed: {e}"));

    let events = engine.take_updates();
    let _ = engine.kill().await;
    let _ = std::fs::remove_dir_all(&dir);

    let mut tool_ids = BTreeSet::new();
    let mut fieldless_tool_updates = 0usize;
    let mut saw_tool = false;
    let mut post_tool_text_ids: Vec<String> = Vec::new();
    let mut post_tool_text = String::new();
    let mut post_tool_chunks = 0usize;

    for ev in &events {
        match ev.kind {
            AgentUpdateKind::ToolCall => {
                saw_tool = true;
                if let Some(id) = ev
                    .data
                    .get("id")
                    .or_else(|| ev.data.get("toolCallId"))
                    .and_then(|v| v.as_str())
                {
                    tool_ids.insert(id.to_string());
                }
                if let Some(obj) = ev.data.as_object() {
                    let meaningful = obj
                        .keys()
                        .filter(|k| {
                            !matches!(k.as_str(), "id" | "toolCallId" | "streamEventId" | "_meta")
                        })
                        .count();
                    if meaningful == 0 {
                        fieldless_tool_updates += 1;
                    }
                }
            }
            AgentUpdateKind::Text => {
                if saw_tool {
                    post_tool_chunks += 1;
                    if let Some(iid) = ev.data.get("itemId").and_then(|v| v.as_str()) {
                        if !post_tool_text_ids.iter().any(|existing| existing == iid) {
                            post_tool_text_ids.push(iid.to_string());
                        }
                    }
                    if let Some(t) = ev.data.get("text").and_then(|v| v.as_str()) {
                        post_tool_text.push_str(t);
                    }
                }
            }
            _ => {}
        }
    }

    eprintln!(
        "[T-1330 {label}] total_events={} tool_ids={:?} fieldless_tool_updates={} post_tool_chunks={} post_tool_text_ids={:?} reply={:?}",
        events.len(),
        tool_ids,
        fieldless_tool_updates,
        post_tool_chunks,
        post_tool_text_ids,
        post_tool_text
    );

    assert!(
        !tool_ids.is_empty(),
        "{label}: expected at least one real tool call"
    );
    assert_eq!(
        fieldless_tool_updates, 0,
        "{label}: fieldless ToolCallUpdates must be dropped"
    );
    assert_eq!(
        post_tool_text_ids.len(),
        1,
        "{label}: expected exactly 1 post-tool reply bubble (itemId), got {post_tool_text_ids:?}"
    );
    assert!(
        !post_tool_text.trim().is_empty(),
        "{label}: expected non-empty post-tool reply text"
    );
}

#[tokio::test]
#[ignore = "T-1330 real headless Codex ACP e2e (set NEXUS_LIVE_ACP_BIN_DIR)"]
async fn codex_headless_single_bubble_with_tool_output() {
    live_single_bubble_probe("codex", "codex-acp.mjs").await;
}

#[tokio::test]
#[ignore = "T-1330 real headless Claude ACP e2e (set NEXUS_LIVE_ACP_BIN_DIR)"]
async fn claude_headless_single_bubble_with_tool_output() {
    live_single_bubble_probe("claude", "claude-agent-acp.mjs").await;
}
