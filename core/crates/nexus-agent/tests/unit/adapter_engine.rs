use super::*;
use agent_client_protocol::schema::v1::{ContentChunk, TextContent, ToolCall, UsageUpdate};
use nexus_contracts::AgentUpdateKind;

include!("acp_configured_lock_order.rs");

fn text_chunk(s: &str) -> SessionUpdate {
    SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(s))))
}
fn thought_chunk(s: &str) -> SessionUpdate {
    SessionUpdate::AgentThoughtChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(s))))
}

/// A scripted turn (thought → tool_call → text) ingested by the notification handler buffers
/// **three** ordered `StreamEvent`s with kinds Thinking, ToolCall, Text — the full stream, no
/// AgentMessageChunk-only drop.
#[test]
fn ingest_buffers_full_stream_in_order() {
    let activity = TurnActivity::new();
    activity.ingest(&thought_chunk("hmm"));
    activity.ingest(&SessionUpdate::ToolCall(ToolCall::new("tc_1", "Read")));
    activity.ingest(&text_chunk("done"));

    let drained = activity.take();
    let kinds: Vec<AgentUpdateKind> = drained.iter().map(|e| e.kind).collect();
    assert_eq!(
        kinds,
        vec![
            AgentUpdateKind::Thinking,
            AgentUpdateKind::ToolCall,
            AgentUpdateKind::Text
        ]
    );
    assert_eq!(drained[0].data["text"], "hmm");
    assert_eq!(drained[1].data["id"], "tc_1");
    assert_eq!(drained[2].data["text"], "done");
}

/// A non-renderable update (a trailing `usage_update`) is NOT buffered, but it still bumps
/// stream activity (quiescence book-keeping) — the engine must keep the stream alive for every
/// notification, renderable or not.
#[test]
fn ingest_non_renderable_bumps_activity_without_buffering() {
    let activity = TurnActivity::new();
    let before = activity.activity();
    activity.ingest(&SessionUpdate::UsageUpdate(UsageUpdate::new(0, 0)));
    assert!(
        activity.activity() > before,
        "every notification bumps activity"
    );
    assert_eq!(
        activity.buffered_len(),
        0,
        "a non-renderable update is not buffered"
    );
}

#[test]
fn inherited_opencode_state_env_is_scrubbed() {
    for key in [
        "OPENCODE_HOME",
        "OPENCODE_CONFIG_DIR",
        "OPENCODE_CONFIG_CONTENT",
        "OPENCODE_DB",
    ] {
        assert!(
            should_scrub_inherited_env(std::ffi::OsStr::new(key)),
            "{key} must not leak into daemon-owned OpenCode launches"
        );
    }
}

#[test]
fn turn_activity_stamps_consistent_item_ids_across_chunks_splits_and_resets_on_clear() {
    let activity = TurnActivity::new();
    let (token, mut rx) = activity.install_live_owned();

    activity.ingest(&thought_chunk("thinking "));
    activity.ingest(&thought_chunk("hard"));
    activity.ingest(&text_chunk("part1 "));
    let oversized = "x".repeat(MAX_LIVE_TEXT_DELTA_BYTES + 128);
    activity.ingest(&text_chunk(&oversized));
    activity.ingest(&SessionUpdate::ToolCall(ToolCall::new("tc_9", "run")));
    activity.ingest(&text_chunk("after tool"));

    let mut live = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        live.push(ev);
    }
    let buffered = activity.take();
    assert_eq!(
        live, buffered,
        "live and buffered ACP events must carry identical IDs"
    );

    let thought_id = buffered[0].data["itemId"].as_str().expect("thought id");
    assert_eq!(buffered[1].data["itemId"].as_str(), Some(thought_id));
    let first_msg_id = buffered[2].data["itemId"].as_str().expect("msg1 id");
    assert_ne!(first_msg_id, thought_id);
    // Oversized chunk splits into multiple Text events sharing the exact same itemId.
    let tool_idx = buffered
        .iter()
        .position(|e| e.kind == AgentUpdateKind::ToolCall)
        .expect("tool call");
    assert!(
        tool_idx >= 5,
        "oversized message must split into >= 2 chunks"
    );
    for ev in &buffered[2..tool_idx] {
        assert_eq!(ev.data["itemId"].as_str(), Some(first_msg_id));
    }
    let after_tool_id = buffered[tool_idx + 1].data["itemId"]
        .as_str()
        .expect("msg2 id");
    assert_ne!(after_tool_id, first_msg_id);

    // Clearing live (turn end / error / cancel) must reset the active block ID.
    activity.clear_live_owned(token);
    activity.ingest(&text_chunk("fresh turn"));
    let next_turn = activity.take();
    let next_turn_id = next_turn[0].data["itemId"].as_str().expect("next turn id");
    assert_ne!(next_turn_id, after_tool_id);
}

#[test]
fn acp_pending_tool_calls_block_idle_for_teardown_until_completed() {
    use agent_client_protocol::schema::v1::{
        ToolCall, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
    };

    let engine = AcpEngine::new();
    let connection = {
        let mut ev = engine.evidence.lock().unwrap();
        ev.state = TurnState::VerifiedIdle;
        ev.connection.clone()
    };
    assert!(engine.is_idle_for_teardown());
    assert_eq!(engine.pending_tool_call_count(), 0);

    // Pending / in-progress tool call makes the headless ACP runtime non-idle even after VerifiedIdle.
    let mut tc = ToolCall::new("tc_bg_1", "run_tests");
    tc.status = ToolCallStatus::InProgress;
    engine
        .evidence
        .lock()
        .unwrap()
        .observe_session_update(&connection, &SessionUpdate::ToolCall(tc));
    assert_eq!(engine.pending_tool_call_count(), 1);
    assert!(
        !engine.is_idle_for_teardown(),
        "in-progress ACP tool call must keep is_idle_for_teardown() false (T-1184)"
    );

    // Completing the tool call restores idle-for-teardown.
    let mut fields = ToolCallUpdateFields::new();
    fields.status = Some(ToolCallStatus::Completed);
    let tcu = ToolCallUpdate::new("tc_bg_1", fields);
    engine
        .evidence
        .lock()
        .unwrap()
        .observe_session_update(&connection, &SessionUpdate::ToolCallUpdate(tcu));
    assert_eq!(engine.pending_tool_call_count(), 0);
    assert!(engine.is_idle_for_teardown());
}

#[tokio::test]
async fn tracked_prompt_future_never_repolls_after_completion() {
    async fn oneshot_async_fn(val: u32) -> u32 {
        tokio::task::yield_now().await;
        val
    }

    // Completed async fn: settle_if_pending must be a no-op and never trigger
    // "async fn resumed after completion".
    let mut resolved = TrackedPromptFuture::new(oneshot_async_fn(42));
    assert!(resolved.is_pending());
    assert_eq!((&mut resolved).await, 42);
    assert!(!resolved.is_pending());
    resolved.settle_if_pending(Duration::from_millis(50)).await;
    assert!(!resolved.is_pending());

    // Pending async fn: settle_if_pending polls it once up to the grace window and drains it.
    let (tx, rx) = tokio::sync::oneshot::channel::<u32>();
    let mut pending = TrackedPromptFuture::new(async move { rx.await.unwrap_or(0) });
    assert!(pending.is_pending());
    let _ = tx.send(7);
    pending.settle_if_pending(Duration::from_millis(50)).await;
    assert!(!pending.is_pending());
}

#[test]
fn acp_startup_and_session_open_timeouts_exceed_slow_70s_boot() {
    assert!(
        INIT_TIMEOUT > Duration::from_secs(70),
        "INIT_TIMEOUT ({INIT_TIMEOUT:?}) must exceed 70s slow startup"
    );
    assert!(
        SESSION_OPEN_TIMEOUT > Duration::from_secs(70),
        "SESSION_OPEN_TIMEOUT ({SESSION_OPEN_TIMEOUT:?}) must exceed 70s slow startup"
    );
    assert!(
        INIT_TIMEOUT < Duration::from_secs(120) && SESSION_OPEN_TIMEOUT < Duration::from_secs(120),
        "ACP open timeouts must stay below the 120s outer launch deadline"
    );
    assert!(
        INIT_IDLE_TIMEOUT < INIT_TIMEOUT && INIT_IDLE_TIMEOUT > Duration::from_secs(25),
        "INIT_IDLE_TIMEOUT ({INIT_IDLE_TIMEOUT:?}) must fail hung init faster than 90s while allowing 25s slow init"
    );
    assert!(
        SESSION_OPEN_IDLE_TIMEOUT < SESSION_OPEN_TIMEOUT
            && SESSION_OPEN_IDLE_TIMEOUT > Duration::from_secs(45),
        "SESSION_OPEN_IDLE_TIMEOUT ({SESSION_OPEN_IDLE_TIMEOUT:?}) must fail hung open faster than 90s while allowing 45s slow open"
    );
}

#[tokio::test]
async fn liveness_timeout_fails_hung_idle_process_at_idle_bound() {
    let started = std::time::Instant::now();
    let kind = wait_for_hang_or_hard_timeout(
        None,
        Duration::from_secs(10),
        Duration::from_millis(120),
    )
    .await;
    assert_eq!(kind, LivenessTimeoutKind::HungIdle(Duration::from_millis(120)));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "idle hang must fail near idle_timeout, not hard_timeout"
    );
}
