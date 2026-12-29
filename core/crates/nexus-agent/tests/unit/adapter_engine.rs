use super::*;
use agent_client_protocol::schema::v1::{
    ContentChunk, TextContent, ToolCall, ToolCallUpdate, ToolCallUpdateFields, UsageUpdate,
};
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
    let kind =
        wait_for_hang_or_hard_timeout(None, Duration::from_secs(10), Duration::from_millis(120))
            .await;
    assert_eq!(
        kind,
        LivenessTimeoutKind::HungIdle(Duration::from_millis(120))
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "idle hang must fail near idle_timeout, not hard_timeout"
    );
}

#[tokio::test]
async fn silent_pending_tool_call_outlives_inactivity_timeout_and_resumes_after_completion() {
    let activity = Arc::new(TurnActivity::new());
    let tc = ToolCall::new("tc_long_build", "cargo build").status(ToolCallStatus::InProgress);
    activity.ingest(&SessionUpdate::ToolCall(tc));
    assert!(activity.has_pending_tool_calls());

    let activity_bg = Arc::clone(&activity);
    let watchdog = tokio::spawn(async move {
        wait_for_inactivity_timeout(&activity_bg, Duration::from_millis(80)).await;
    });

    // Silence for >3x the inactivity timeout while the tool call is still pending: turn must live.
    tokio::time::sleep(Duration::from_millis(260)).await;
    assert!(
        !watchdog.is_finished(),
        "inactivity watchdog must stay suspended while a tool call is pending"
    );

    // Completing the tool call resumes the inactivity timeout for subsequent model silence.
    let mut fields = ToolCallUpdateFields::new();
    fields.status = Some(ToolCallStatus::Completed);
    activity.ingest(&SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
        "tc_long_build",
        fields,
    )));
    assert!(!activity.has_pending_tool_calls());

    tokio::time::timeout(Duration::from_millis(400), watchdog)
        .await
        .expect("watchdog should fire after tool call finishes and model remains silent")
        .unwrap();
}

#[tokio::test]
async fn silence_without_pending_tool_call_still_times_out_at_limit() {
    let activity = TurnActivity::new();
    assert!(!activity.has_pending_tool_calls());
    let started = std::time::Instant::now();
    wait_for_inactivity_timeout(&activity, Duration::from_millis(80)).await;
    assert!(started.elapsed() >= Duration::from_millis(60));
    assert!(started.elapsed() < Duration::from_millis(500));
}

#[tokio::test]
async fn clearing_pending_tool_calls_on_disconnect_unblocks_watchdog_and_ends_turn() {
    let activity = Arc::new(TurnActivity::new());
    let tc = ToolCall::new("tc_gone_proc", "sleep 3600").status(ToolCallStatus::InProgress);
    activity.ingest(&SessionUpdate::ToolCall(tc));
    assert!(activity.has_pending_tool_calls());

    // Simulate the program behind the call exiting (prompt future settles with disconnect error).
    let (disconnect_tx, disconnect_rx) =
        tokio::sync::oneshot::channel::<Result<(), &'static str>>();
    let activity_bg = Arc::clone(&activity);
    let race = tokio::spawn(async move {
        tokio::select! {
            res = disconnect_rx => res.unwrap_or(Err("channel_closed")),
            () = wait_for_inactivity_timeout(&activity_bg, Duration::from_millis(80)) => Err("timeout"),
        }
    });

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(!race.is_finished(), "pending tool call keeps turn alive");

    // Process behind the call dies -> disconnect error ends the turn immediately.
    let _ = disconnect_tx.send(Err("disconnected"));
    let outcome = tokio::time::timeout(Duration::from_millis(200), race)
        .await
        .expect("turn must end immediately when underlying program exits")
        .unwrap();
    assert_eq!(outcome, Err("disconnected"));

    // Clearing pending tool calls (e.g. on live teardown) also unblocks any standalone watchdog.
    activity.clear_pending_tool_calls();
    assert!(!activity.has_pending_tool_calls());
    tokio::time::timeout(
        Duration::from_millis(300),
        wait_for_inactivity_timeout(&activity, Duration::from_millis(60)),
    )
    .await
    .expect("clearing pending tool calls must unblock watchdog");
}

#[tokio::test]
async fn pending_tool_call_guards_quiescence_and_disconnect_ends_promotion_and_quiescence_waits() {
    let activity = Arc::new(TurnActivity::new());
    activity.begin_connection("conn-a");
    let _turn = activity.begin_turn_scope(Some("conn-a"));

    // Emit model text + an InProgress tool call; quiescence must NOT fire while tool is pending.
    activity.ingest_for_connection(Some("conn-a"), &text_chunk("starting build"));
    let tc = ToolCall::new("tc_hermes_build", "cargo test").status(ToolCallStatus::InProgress);
    activity.ingest_for_connection(Some("conn-a"), &SessionUpdate::ToolCall(tc));
    assert!(activity.has_pending_tool_calls());

    let activity_q = Arc::clone(&activity);
    let quiescence_task = tokio::spawn(async move {
        wait_for_model_quiescence(&activity_q, 0, Duration::from_millis(60), Some("conn-a")).await
    });

    tokio::time::sleep(Duration::from_millis(180)).await;
    assert!(
        !quiescence_task.is_finished(),
        "model quiescence must stay suspended while a tool call is pending"
    );

    // Completing the tool call lets quiescence settle cleanly after the quiet window.
    let mut done_fields = ToolCallUpdateFields::new();
    done_fields.status = Some(ToolCallStatus::Completed);
    activity.ingest_for_connection(
        Some("conn-a"),
        &SessionUpdate::ToolCallUpdate(ToolCallUpdate::new("tc_hermes_build", done_fields)),
    );
    let settled = tokio::time::timeout(Duration::from_millis(300), quiescence_task)
        .await
        .expect("quiescence should complete once tool call ends")
        .unwrap();
    assert!(settled);

    // Disconnect must immediately unblock both prompt-promotion wait and quiescence wait.
    let activity_p = Arc::clone(&activity);
    let promo_task = tokio::spawn(async move {
        wait_for_prompt_promotion(&activity_p, "queued prompt", Some("conn-a")).await
    });
    let activity_q2 = Arc::clone(&activity);
    let q2_task = tokio::spawn(async move {
        wait_for_model_quiescence(
            &activity_q2,
            activity_q2.model_events(),
            Duration::from_secs(5),
            Some("conn-a"),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    activity.disconnect_connection("conn-a");

    let promo_res = tokio::time::timeout(Duration::from_millis(200), promo_task)
        .await
        .expect("disconnect must unblock prompt promotion wait")
        .unwrap();
    assert_eq!(promo_res, None);

    let q2_res = tokio::time::timeout(Duration::from_millis(200), q2_task)
        .await
        .expect("disconnect must unblock quiescence wait")
        .unwrap();
    assert!(!q2_res);
}

#[test]
fn pending_tool_state_is_scoped_to_turn_and_connection_and_cleared_by_reset_buffer() {
    let activity = Arc::new(TurnActivity::new());
    activity.begin_connection("conn-1");

    // Outside an active turn, InProgress tool calls must not accumulate.
    let late_tc = ToolCall::new("tc_stray", "echo stray").status(ToolCallStatus::InProgress);
    activity.ingest_for_connection(Some("conn-1"), &SessionUpdate::ToolCall(late_tc));
    assert!(!activity.has_pending_tool_calls());

    // Inside a turn on conn-1, updates from conn-2 are ignored; updates from conn-1 are tracked.
    let guard = activity.begin_turn_scope(Some("conn-1"));
    let foreign_tc = ToolCall::new("tc_other", "echo other").status(ToolCallStatus::InProgress);
    activity.ingest_for_connection(Some("conn-2"), &SessionUpdate::ToolCall(foreign_tc));
    assert!(!activity.has_pending_tool_calls());

    let owned_tc = ToolCall::new("tc_owned", "cargo build").status(ToolCallStatus::InProgress);
    activity.ingest_for_connection(Some("conn-1"), &SessionUpdate::ToolCall(owned_tc));
    assert!(activity.has_pending_tool_calls());

    // reset_buffer must also clear pending tool calls.
    activity.reset_buffer();
    assert!(!activity.has_pending_tool_calls());

    // Dropping the turn scope clears pending tool calls too.
    let owned_tc2 = ToolCall::new("tc_owned2", "cargo test").status(ToolCallStatus::InProgress);
    activity.ingest_for_connection(Some("conn-1"), &SessionUpdate::ToolCall(owned_tc2));
    assert!(activity.has_pending_tool_calls());
    drop(guard);
    assert!(!activity.has_pending_tool_calls());
}

#[test]
fn late_tool_update_from_prior_turn_is_rejected_and_stale_guard_drop_cannot_clear_newer_turn() {
    let activity = Arc::new(TurnActivity::new());
    activity.begin_connection("conn-a");

    // Turn A opens tool `tc_prior_x` and is cancelled without a terminal update.
    let guard_a = activity.begin_turn_scope(Some("conn-a"));
    let tc_a = ToolCall::new("tc_prior_x", "cargo check").status(ToolCallStatus::InProgress);
    activity.ingest_for_connection(Some("conn-a"), &SessionUpdate::ToolCall(tc_a));
    assert!(activity.has_pending_tool_calls());

    // Turn B begins before Turn A's stale guard drops; Turn A's ID is retired immediately.
    let guard_b = activity.begin_turn_scope(Some("conn-a"));
    activity.reset_buffer();
    let mut live_rx_b = activity.install_live();
    assert!(!activity.has_pending_tool_calls());

    let model_events_before = activity.model_events();
    let progress_before = activity.turn_progress();
    let activity_before = activity.activity();
    let buffered_before = activity.buffered_len();

    // A late ToolCallUpdate(InProgress) for Turn A's ID must be completely excluded from
    // Turn B's pending tracking, progress, quiescence, model_events, buffer, and live relay.
    let mut late_fields = ToolCallUpdateFields::new();
    late_fields.status = Some(ToolCallStatus::InProgress);
    activity.ingest_for_connection(
        Some("conn-a"),
        &SessionUpdate::ToolCallUpdate(ToolCallUpdate::new("tc_prior_x", late_fields)),
    );
    assert!(
        !activity.has_pending_tool_calls(),
        "late ToolCallUpdate for prior turn ID must not suspend Turn B"
    );
    assert_eq!(
        activity.model_events(),
        model_events_before,
        "stale prior-turn tool update must not increment Turn B model_events"
    );
    assert_eq!(
        activity.turn_progress(),
        progress_before,
        "stale prior-turn tool update must not advance Turn B turn_progress"
    );
    assert_eq!(
        activity.activity(),
        activity_before,
        "stale prior-turn tool update must not reset Turn B quiescence activity"
    );
    assert_eq!(
        activity.buffered_len(),
        buffered_before,
        "stale prior-turn tool update must not leak into Turn B buffer"
    );
    assert!(
        live_rx_b.try_recv().is_err(),
        "stale prior-turn tool update must not leak into Turn B live relay"
    );

    // Genuinely new tool in Turn B is still tracked and relayed normally.
    let tc_b = ToolCall::new("tc_fresh_b", "npm test").status(ToolCallStatus::InProgress);
    activity.ingest_for_connection(Some("conn-a"), &SessionUpdate::ToolCall(tc_b));
    assert!(activity.has_pending_tool_calls());
    assert!(activity.turn_progress() > progress_before);
    assert!(live_rx_b.try_recv().is_ok());

    // Dropping Turn A's stale guard must NOT clear Turn B's active scope or pending tool.
    drop(guard_a);
    assert!(
        activity.has_pending_tool_calls(),
        "stale guard drop from Turn A must not clear Turn B's pending tool"
    );

    // Dropping Turn B's owning guard clears Turn B cleanly; inter-turn unsolicited lifecycle
    // updates remain observable once no turn is active.
    activity.clear_live();
    drop(guard_b);
    assert!(!activity.has_pending_tool_calls());

    let mut unsolicited_rx = activity.install_unsolicited_relay();
    let mut done_fields = ToolCallUpdateFields::new();
    done_fields.status = Some(ToolCallStatus::Completed);
    activity.ingest_for_connection(
        Some("conn-a"),
        &SessionUpdate::ToolCallUpdate(ToolCallUpdate::new("tc_prior_x", done_fields)),
    );
    assert!(
        unsolicited_rx.try_recv().is_ok(),
        "inter-turn unsolicited lifecycle update should still reach unsolicited relay"
    );
}
