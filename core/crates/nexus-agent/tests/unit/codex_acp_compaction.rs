use super::*;
use agent_client_protocol::schema::v1::{ContentChunk, TextContent};
use nexus_contracts::AgentUpdateKind;

const SENTINEL: &str = "*Context compacted to fit the model's context window.*\n\n";

fn chunk(s: &str) -> SessionUpdate {
    SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(s))))
}

fn chunk_with_meta(s: &str) -> SessionUpdate {
    let mut c = ContentChunk::new(ContentBlock::Text(TextContent::new(s)));
    c.meta = Some(
        serde_json::json!({ "codex": { "messagePhase": "final" } })
            .as_object()
            .unwrap()
            .clone(),
    );
    SessionUpdate::AgentMessageChunk(c)
}

fn codex_activity() -> TurnActivity {
    TurnActivity::for_harness(Some(HarnessId::new("codex").unwrap()))
}

#[test]
fn codex_acp_auto_compaction_emits_compaction_event_and_splits_text_block_ids() {
    let activity = codex_activity();
    activity.ingest(&chunk("Before compaction."));
    let model_before = activity.model_events();

    activity.ingest(&chunk(SENTINEL));
    assert_eq!(
        activity.model_events(),
        model_before,
        "adapter-authored compaction notice must not count as model output"
    );

    activity.ingest(&chunk("After compaction."));
    let drained = activity.take();

    assert_eq!(drained.len(), 3);
    assert_eq!(drained[0].kind, AgentUpdateKind::Text);
    assert_eq!(drained[0].data["text"], "Before compaction.");
    assert_eq!(drained[1].kind, AgentUpdateKind::Compaction);
    assert_eq!(drained[1].data["phase"], "ended");
    assert_eq!(drained[1].data["source"], "codex-acp");
    assert_eq!(drained[1].data["trigger"], "auto");
    assert!(drained[1].data["operationId"]
        .as_str()
        .is_some_and(|id| id.starts_with("codex-acp-")));
    assert!(drained[1].data["endedAt"].as_u64().is_some());
    assert_eq!(drained[2].kind, AgentUpdateKind::Text);
    assert_eq!(drained[2].data["text"], "After compaction.");
    assert_ne!(
        drained[0].data["itemId"], drained[2].data["itemId"],
        "compaction boundary must split assistant text itemId so text never coalesces"
    );
}

#[test]
fn codex_acp_deduplicates_back_to_back_compaction_sentinels() {
    let activity = codex_activity();
    activity.ingest(&chunk(SENTINEL));
    activity.ingest(&chunk(SENTINEL));
    activity.ingest(&chunk("Clean reply."));

    let drained = activity.take();
    assert_eq!(drained.len(), 2);
    assert_eq!(drained[0].kind, AgentUpdateKind::Compaction);
    assert_eq!(drained[1].kind, AgentUpdateKind::Text);
    assert_eq!(drained[1].data["text"], "Clean reply.");
}

#[test]
fn codex_acp_manual_compaction_lifecycle_links_started_and_ended_or_clears_fail_closed() {
    let activity = codex_activity();
    {
        let guard = ManualCompactionGuard::arm(&activity, CODEX_ACP_COMPACTION_SOURCE);
        guard.emit_started();
        activity.ingest(&chunk(SENTINEL));
        // Guard drop is a no-op once ended.
    }
    let drained = activity.take();
    assert_eq!(drained.len(), 2);
    assert_eq!(drained[0].kind, AgentUpdateKind::Compaction);
    assert_eq!(drained[0].data["phase"], "started");
    assert_eq!(drained[0].data["trigger"], "manual");
    assert_eq!(drained[1].kind, AgentUpdateKind::Compaction);
    assert_eq!(drained[1].data["phase"], "ended");
    assert_eq!(drained[1].data["trigger"], "manual");
    assert_eq!(
        drained[0].data["operationId"],
        drained[1].data["operationId"]
    );

    // Failure/no-sentinel path emits fail-closed cleared with refusal detail.
    let activity_fail = codex_activity();
    {
        let mut guard = ManualCompactionGuard::arm(&activity_fail, CODEX_ACP_COMPACTION_SOURCE);
        guard.emit_started();
        guard.set_detail("nothing to compact");
    }
    let failed = activity_fail.take();
    assert_eq!(failed.len(), 2);
    assert_eq!(failed[0].data["phase"], "started");
    assert_eq!(failed[1].data["phase"], "cleared");
    assert_eq!(failed[1].data["detail"], "nothing to compact");
    assert_eq!(failed[0].data["operationId"], failed[1].data["operationId"]);
}

#[test]
fn non_codex_harnesses_and_meta_tagged_model_chunks_never_convert_to_compaction() {
    let claude = TurnActivity::for_harness(Some(HarnessId::new("claude").unwrap()));
    claude.ingest(&chunk(SENTINEL));
    let claude_events = claude.take();
    assert_eq!(claude_events.len(), 1);
    assert_eq!(claude_events[0].kind, AgentUpdateKind::Text);

    let agy = TurnActivity::for_harness(Some(HarnessId::new("antigravity").unwrap()));
    agy.ingest(&chunk(SENTINEL));
    let agy_events = agy.take();
    assert_eq!(agy_events.len(), 1);
    assert_eq!(agy_events[0].kind, AgentUpdateKind::Text);

    let codex = codex_activity();
    codex.ingest(&chunk_with_meta(SENTINEL));
    codex.ingest(&chunk(
        "The log printed *Context compacted to fit the model's context window.*",
    ));
    let codex_events = codex.take();
    assert_eq!(codex_events.len(), 2);
    assert!(codex_events
        .iter()
        .all(|ev| ev.kind == AgentUpdateKind::Text));
}
