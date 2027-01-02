use nexus_harness_claude::ClaudeHarness;
use nexus_harness_core::{harness_conformance, Harness as _, SlashCommand, SlashCommandAction};

harness_conformance!(ClaudeHarness);

#[test]
fn claude_slash_commands_inject_verbatim() {
    let command = SlashCommand::parse("/clear").expect("slash command");
    let action = ClaudeHarness
        .translate_slash_command(&command)
        .expect("claude should accept non-native slash commands verbatim");

    assert_eq!(action, SlashCommandAction::InjectVerbatim);
}

#[test]
fn claude_compact_maps_to_native_action() {
    for raw in ["/compact", "/compact keep auth decisions"] {
        let command = SlashCommand::parse(raw).expect("slash command");
        let action = ClaudeHarness
            .translate_slash_command(&command)
            .expect("claude should map /compact to native compact");
        assert_eq!(action, SlashCommandAction::NativeCompact);
    }
}

#[test]
fn claude_harness_rejects_generic_revive_tail() {
    let err = ClaudeHarness
        .revive_tail()
        .expect_err("Claude revive must require an exact --resume id");

    assert!(
        err.to_string().contains("--resume"),
        "error should explain exact Claude resume requirement: {err}"
    );
}

#[test]
fn typed_model_selection_maps_to_native_configuration() {
    let command = SlashCommand::parse("/model provider/Next").unwrap();
    assert_eq!(
        ClaudeHarness.translate_slash_command(&command).unwrap(),
        SlashCommandAction::QueueModelSwitch,
    );
}

#[test]
fn generated_summary_never_answers_a_pending_prompt() {
    use nexus_contracts::AgentUpdateKind;
    use nexus_harness_claude::ClaudeExchangeAdapter;
    use nexus_harness_core::wire::{
        prompt_text_sha256, AdapterLaneState, ModelExchangeAdapter, PromptOriginRef,
        RawProxyExchange, RequestKind,
    };
    use serde_json::json;

    // Reduced from a Claude Code /compact request. Its regular tools and
    // system prompt remain present. The generated instruction is a user block.
    let task = "Your task is to create a detailed summary of the conversation so far";
    let generated = format!(
        "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\n{task}\n\
         <summary>...</summary>\n\nREMINDER: Do NOT call any tools. Respond with plain text only — \
         a <summary> block. Tool calls will be rejected and you will fail the task."
    );
    let mut request = RawProxyExchange {
        method: "POST".into(),
        path: "/v1/messages".into(),
        status: Some(200),
        exchange_id: "compact".into(),
        prompt_refs: vec![PromptOriginRef {
            client_message_id: "pending".into(),
            text_sha256: prompt_text_sha256("Reply only cherry"),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        }],
        response_chunks: vec![br#"{"type":"message","role":"assistant","content":[{"type":"text","text":"cherry"}],"stop_reason":"end_turn"}"#.to_vec()],
        ..Default::default()
    };
    request
        .caller
        .labels
        .insert("clientMessageId".into(), "pending".into());
    // Headless manual and automatic compaction send a JSON string.
    // Other clients send an array of content blocks.
    let body = |text: &str, scalar: bool| {
        let content = if scalar {
            json!(text)
        } else {
            json!([
                {"type":"text","text":"<system-reminder>sample</system-reminder>"},
                {"type":"text","text":text}
            ])
        };
        json!({
            "system": [{"type":"text","text":"You are a Claude agent, built on Anthropic's Claude Agent SDK."}],
            "tools": [{"name":"Read"}], "max_tokens":32000, "stream":true,
            "messages":[
                {"role":"user","content":"Reply only cherry"},
                {"role":"assistant","content":"cherry"},
                {"role":"user","content":content}
            ]
        }).to_string().into_bytes()
    };
    let adapter = ClaudeExchangeAdapter::new();
    for (active, scalar) in [(false, false), (true, false), (false, true), (true, true)] {
        request.request_body = body(&generated, scalar);
        let mut lane = AdapterLaneState::default();
        if active {
            lane.active_turn_id = Some("running".into());
            lane.active_turn_client_message_id = Some("pending".into());
            lane.main_awaiting_tool_result = true;
            lane.pending_tool_call_ids.insert("tool".into());
        }
        let before = lane.clone();
        let out = adapter.translate_exchange(&request, &mut lane);
        assert_eq!(out.request_kind, RequestKind::Compaction);
        assert!(out.events.is_empty() && out.matched_prompt.is_none() && out.turn_id.is_none());
        assert_eq!(out.recorder_pieces.len(), 1);
        assert_eq!(out.recorder_pieces[0].kind, AgentUpdateKind::Compaction);
        assert!(lane.saw_recent_compaction);
        assert_eq!(lane.main_awaiting_tool_result, active);
        assert_eq!(lane.active_turn_id, before.active_turn_id);
        assert_eq!(lane.pending_tool_call_ids, before.pending_tool_call_ids);
        assert!(!lane.is_client_message_consumed("pending"));
        if active {
            let mut next = request.clone();
            next.exchange_id = "continuation".into();
            // A summary instruction in history must not swallow a later tool reply.
            next.request_body = json!({"messages":[
                {"role":"user","content":generated},
                {"role":"assistant","content":[{"type":"tool_use","id":"tool","name":"Read","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"tool","content":"done"}]}
            ]})
            .to_string()
            .into_bytes();
            let resumed = adapter.translate_exchange(&next, &mut lane);
            assert_eq!(resumed.turn_id, before.active_turn_id);
            assert!(lane.is_client_message_consumed("pending"));
            assert_eq!(
                resumed
                    .recorder_pieces
                    .iter()
                    .filter(|p| p.kind == AgentUpdateKind::Text)
                    .count(),
                1
            );
            assert_eq!(lane.completed_turn_count, 1);
        }
    }
    request.request_body = json!({"messages":[
        {"role":"user","content":generated},
        {"role":"assistant","content":"previous answer"},
        {"role":"system","content":"context"}
    ]})
    .to_string()
    .into_bytes();
    let out = adapter.translate_exchange(&request, &mut AdapterLaneState::default());
    assert_ne!(out.request_kind, RequestKind::Compaction);

    for (literal, scalar) in [
        (task, false),
        (&generated, false),
        (task, true),
        (&generated, true),
    ] {
        request.request_body = body(literal, scalar);
        request.prompt_refs[0].text_sha256 = prompt_text_sha256(literal);
        let out = adapter.translate_exchange(&request, &mut AdapterLaneState::default());
        assert_eq!(out.request_kind, RequestKind::Chat);
        assert!(out
            .recorder_pieces
            .iter()
            .any(|piece| piece.kind == AgentUpdateKind::Text));
    }
}
