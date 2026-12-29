use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_harness_claude::native::model_catalog::ModelCatalog;
use nexus_harness_claude::native::model_switch::SwitchControl;
use nexus_harness_claude::native::transcript::parse_hook_record;
use serde_json::json;

fn allow() -> std::sync::Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> {
    std::sync::Arc::new(|| Ok(()))
}

fn catalog() -> ModelCatalog {
    ModelCatalog::parse_initialize_stream(
        &json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "1",
                "response": {
                    "models": [
                        {
                            "value": "opus",
                            "displayName": "Opus 4.6",
                            "resolvedModel": "claude-opus-4-6",
                            "supportsEffort": true,
                            "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]
                        },
                        {
                            "value": "sonnet",
                            "displayName": "Sonnet 4.6",
                            "resolvedModel": "claude-sonnet-4-6",
                            "supportsEffort": true,
                            "supportedEffortLevels": ["low", "medium", "high"]
                        },
                        {
                            "value": "haiku",
                            "displayName": "Haiku 4.5",
                            "resolvedModel": "claude-haiku-4-5",
                            "supportsEffort": false
                        }
                    ]
                }
            }
        })
        .to_string(),
    )
    .unwrap()
}

fn request(alias: &str) -> QueuedModelSwitchParams {
    serde_json::from_value(json!({"sessionId":"s","modelId":alias})).unwrap()
}

#[test]
fn only_changed_session_bound_response_after_request_time_and_floor_proves_switch() {
    let cat = catalog();
    let mut c = SwitchControl::default();
    c.observe_response("native", "claude-haiku-4", Some(15), Some(1));
    c.queue(
        "native".into(),
        request("opus"),
        &cat,
        None,
        None,
        5,
        Some(20),
        allow(),
    )
    .unwrap();
    c.manual();
    for (root, model, offset, time) in [
        ("other", "claude-opus-4", 30, i64::MAX),
        ("native", "claude-opus-4", 19, i64::MAX),
        ("native", "claude-opus-4", 30, 1),
        ("native", "claude-opusplan-4", 30, i64::MAX),
    ] {
        assert!(!c.observe_response(root, model, Some(offset), Some(time)));
    }
    assert!(c.observe_response("native", "claude-opus-4", Some(30), Some(i64::MAX)));
    assert_eq!(
        c.json()["confirmed"]["source"],
        "claude.transcript.assistant"
    );
    c.queue(
        "native".into(),
        request("opus"),
        &cat,
        None,
        None,
        10,
        Some(30),
        allow(),
    )
    .unwrap();
    assert!(!c.observe_response("native", "claude-opus-4", Some(40), Some(i64::MAX)));
}

#[test]
fn explicit_later_terminal_input_releases_prompt_gate_without_confirming_selection() {
    let cat = catalog();
    let mut c = SwitchControl::default();
    c.queue(
        "native".into(),
        request("opus"),
        &cat,
        None,
        None,
        5,
        None,
        allow(),
    )
    .unwrap();
    c.manual();
    c.staged();
    c.sent_once(6);
    c.observe_hook(&parse_hook_record(&json!({"event":"UserPromptSubmit","session_id":"native","prompt":"operator resumed in terminal"}),7));
    assert!(c.json()["confirmed"].is_null());
    assert_eq!(
        c.reason(),
        Some("terminal_input_resumed_without_confirmation")
    );
}

#[test]
fn closing_visible_confirmation_releases_input_without_claiming_approval() {
    use nexus_harness_claude::native::model_catalog::CommandSurface;
    let cat = catalog();
    let mut c = SwitchControl::default();
    c.queue(
        "native".into(),
        request("opus"),
        &cat,
        None,
        None,
        5,
        None,
        allow(),
    )
    .unwrap();
    c.manual();
    c.staged();
    c.sent_once(6);
    c.terminal_surface(CommandSurface::Confirmation);
    c.terminal_surface(CommandSurface::EmptyComposer);
    assert_eq!(
        c.reason(),
        Some("terminal_confirmation_closed_without_native_evidence")
    );
    assert!(c.json()["confirmed"].is_null());
}

fn switched(alias: &str, floor: u64) -> nexus_harness_claude::native::transcript::ClaudeHookRecord {
    parse_hook_record(
        &json!({"event":"PostModelSwitch","payload":{
            "hook_event_name":"PostModelSwitch","session_id":"native","source":"command",
            "requested_model":alias,"to_model":format!("resolved-{alias}")
        }}),
        floor,
    )
}

#[test]
fn identical_unwritten_queue_gets_fresh_request_id_without_duplicate_command() {
    let cat = catalog();
    let mut c = SwitchControl::default();
    assert!(c
        .queue(
            "native".into(),
            request("opus"),
            &cat,
            None,
            None,
            5,
            None,
            allow()
        )
        .unwrap());
    let old_receipt = c.json()["requested"].clone();
    assert_eq!(old_receipt["requestId"], 1);
    assert!(!c
        .queue(
            "native".into(),
            request("opus"),
            &cat,
            None,
            None,
            10,
            None,
            allow()
        )
        .unwrap());
    let new_receipt = c.json()["requested"].clone();
    assert_eq!(new_receipt["requestId"], 2);
    assert_eq!(c.queued_command().as_deref(), Some("/model opus"));
    assert!(c.json()["sent"].is_null());
    assert!(c.json()["confirmed"].is_null());
    c.observe_hook(&switched("opus", 11));
    assert!(
        c.json()["confirmed"].is_null(),
        "a queued replacement has not attempted its native command"
    );
    c.manual();
    c.staged();
    c.sent_once(12);
    assert!(
        c.queued_command().is_none(),
        "the one command cannot be dispatched twice"
    );
    c.observe_hook(&switched("opus", 13));
    assert_eq!(c.json()["sent"]["requestId"], new_receipt["requestId"]);
    assert_eq!(c.json()["confirmed"]["requestId"], new_receipt["requestId"]);
    assert_ne!(c.json()["confirmed"]["requestId"], old_receipt["requestId"]);
}

#[test]
fn staged_or_manual_same_choice_is_rejected_without_borrowing_old_receipt() {
    let cat = catalog();
    for staged in [false, true] {
        let mut c = SwitchControl::default();
        c.queue(
            "native".into(),
            request("opus"),
            &cat,
            None,
            None,
            5,
            None,
            allow(),
        )
        .unwrap();
        c.manual();
        if staged {
            c.staged();
            c.sent_once(6);
        }
        let old_requested = c.json()["requested"].clone();
        let old_sent = c.json()["sent"].clone();
        let error = c
            .queue(
                "native".into(),
                request("opus"),
                &cat,
                None,
                None,
                7,
                None,
                allow(),
            )
            .unwrap_err();
        assert_eq!(error.message, "model_switch_in_progress");
        assert_eq!(c.json()["requested"], old_requested);
        assert_eq!(c.json()["sent"], old_sent);
        assert_eq!(c.json()["rejected"]["requestId"], 2);
        assert_ne!(
            c.json()["rejected"]["requestId"],
            old_requested["requestId"]
        );
        assert!(c.queued_command().is_none());
        c.observe_hook(&switched("opus", 8));
        assert_eq!(c.json()["confirmed"]["requestId"], 1);
        assert_ne!(
            c.json()["confirmed"]["requestId"],
            c.json()["rejected"]["requestId"]
        );
    }
}

#[test]
fn unwritten_different_choice_supersedes_only_its_own_request_id() {
    let cat = catalog();
    let mut c = SwitchControl::default();
    c.queue(
        "native".into(),
        request("opus"),
        &cat,
        None,
        None,
        5,
        None,
        allow(),
    )
    .unwrap();
    let first = c.json()["requested"]["requestId"].clone();
    c.queue(
        "native".into(),
        request("sonnet"),
        &cat,
        None,
        None,
        6,
        None,
        allow(),
    )
    .unwrap();
    assert_eq!(c.json()["requested"]["requestId"], 2);
    c.observe_hook(&switched("opus", 7));
    assert!(c.json()["confirmed"].is_null());
    c.manual();
    c.staged();
    c.sent_once(8);
    c.observe_hook(&switched("sonnet", 9));
    assert_eq!(c.json()["confirmed"]["requestId"], 2);
    assert_ne!(c.json()["confirmed"]["requestId"], first);
}

#[test]
fn rejected_validation_and_revoked_authorization_keep_the_right_request_id() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let cat = catalog();
    let mut c = SwitchControl::default();
    assert!(c
        .queue(
            "native".into(),
            request("not-offered"),
            &cat,
            None,
            None,
            5,
            None,
            allow()
        )
        .is_err());
    assert_eq!(c.json()["rejected"]["requestId"], 1);
    let active = Arc::new(AtomicBool::new(true));
    let checked = active.clone();
    let check = Arc::new(move || {
        if checked.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err("revoked")
        }
    });
    c.queue(
        "native".into(),
        request("opus"),
        &cat,
        None,
        None,
        6,
        None,
        check,
    )
    .unwrap();
    assert_eq!(c.json()["requested"]["requestId"], 2);
    active.store(false, Ordering::Release);
    assert!(!c.check_authority());
    assert_eq!(c.json()["rejected"]["requestId"], 2);
    assert!(c.json()["requested"].is_null());
    assert!(c.json()["confirmed"].is_null());
}

#[test]
fn revived_controller_cannot_reuse_the_previous_binding_receipt() {
    let cat = catalog();
    let mut old = SwitchControl::default();
    let old_binding = old.json()["bindingId"].clone();
    assert!(old_binding.as_str().is_some_and(|id| !id.is_empty()));
    old.queue(
        "native".into(),
        request("opus"),
        &cat,
        None,
        None,
        5,
        None,
        allow(),
    )
    .unwrap();
    let old_receipt = old.json()["requested"].clone();
    assert_eq!(old_receipt["bindingId"], old_binding);

    let mut revived = SwitchControl::default();
    let revived_binding = revived.json()["bindingId"].clone();
    assert_ne!(revived_binding, old_binding);
    revived
        .queue(
            "native".into(),
            request("opus"),
            &cat,
            None,
            None,
            6,
            None,
            allow(),
        )
        .unwrap();
    assert_eq!(
        old_receipt["requestId"],
        revived.json()["requested"]["requestId"]
    );
    assert_ne!(
        old_receipt["bindingId"],
        revived.json()["requested"]["bindingId"]
    );
    revived.manual();
    revived.staged();
    revived.sent_once(7);
    revived.observe_hook(&switched("opus", 8));
    assert_eq!(revived.json()["sent"]["bindingId"], revived_binding);
    assert_eq!(revived.json()["confirmed"]["bindingId"], revived_binding);
    assert_ne!(
        old_receipt["bindingId"],
        revived.json()["confirmed"]["bindingId"]
    );
    assert!(old.json()["confirmed"].is_null());
    assert!(revived
        .queue(
            "native".into(),
            request("not-offered"),
            &cat,
            None,
            None,
            9,
            None,
            allow()
        )
        .is_err());
    assert_eq!(revived.json()["rejected"]["bindingId"], revived_binding);
    assert_eq!(revived.json()["bindingId"], revived_binding);
}

#[test]
fn only_the_native_model_dialog_with_yes_selected_can_send_confirmation() {
    use nexus_harness_claude::native::model_catalog::SlashCommandStep::Confirm;

    let screen = concat!(
        "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n",
        "  Switch model?\n",
        "  Your next response will be slower and use more tokens\n\n",
        "  This conversation is cached for the current model. Switching to Sonnet 5.5\n",
        "  means the full history gets re-read.\n\n",
        "  ❯ 1. Yes, switch to Sonnet 5.5\n",
        "    2. No, go back\n\n",
        "  Enter to confirm · Esc to cancel\n",
    );
    let mut writes = vec![];
    assert_eq!(
        Confirm.write_if_matching(screen, "/model sonnet", |bytes| {
            writes.extend_from_slice(bytes);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(writes, b"\r");

    for (pane, command) in [
        (screen.to_owned(), "/model opus"),
        (
            screen.replace("❯ 1.", "  1.").replace("2.", "❯ 2."),
            "/model sonnet",
        ),
        (
            screen.replace("Switch model?", "Do you want to proceed?"),
            "/model sonnet",
        ),
        (
            screen.replace("Switch model?", "Sign in to Claude"),
            "/model sonnet",
        ),
        (format!("{screen}\nAllow Bash?"), "/model sonnet"),
    ] {
        assert_eq!(
            Confirm.write_if_matching(&pane, command, |_| panic!("unowned confirmation")),
            Ok(false)
        );
    }

    // Border changes are tolerated when the title and both options match.
    let mut border_writes = vec![];
    assert_eq!(
        Confirm.write_if_matching(&screen.replace('▔', "─"), "/model sonnet", |bytes| {
            border_writes.extend_from_slice(bytes);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(border_writes, b"\r");
}

#[test]
fn automatic_confirmation_waits_for_the_matching_native_record() {
    use nexus_harness_claude::native::model_catalog::CommandSurface;

    let cat = catalog();
    let mut control = SwitchControl::default();
    control
        .queue(
            "native".into(),
            request("sonnet"),
            &cat,
            None,
            None,
            5,
            None,
            allow(),
        )
        .unwrap();
    control.manual();
    control.staged();
    assert_eq!(control.confirmation_command("native"), None);
    control.sent_once(6);
    control.record_submission_key_seq(Some(42));
    assert_eq!(control.confirmation_command("other"), None);
    assert_eq!(
        control.confirmation_command("native"),
        Some(("/model sonnet".into(), 42))
    );
    assert!(control.claim_confirmation());
    assert!(!control.claim_confirmation());
    assert_eq!(control.confirmation_command("native"), None);
    control.terminal_surface(CommandSurface::Confirmation);
    control.terminal_surface(CommandSurface::EmptyComposer);
    assert!(control.blocks_prompt());
    assert!(control.json()["confirmed"].is_null());
    control.observe_hook(&switched("opus", 7));
    control.observe_hook(&switched("sonnet", 6));
    assert!(control.json()["confirmed"].is_null());
    control.observe_hook(&switched("sonnet", 8));
    assert_eq!(
        control.json()["confirmed"]["source"],
        "claude.hook.PostModelSwitch"
    );
    assert!(!control.blocks_prompt());
}

#[test]
fn model_command_accepts_claudes_inline_footer_without_relaxing_exact_submit() {
    use nexus_harness_claude::native::model_catalog::SlashCommandStep::{Stage, Submit};

    let border = "────────────────────";
    let footer = format!("{border}⏵⏵ bypass permissions on (shift+tab to cycle) · ← 4 agents");
    let composer = |text| format!("{border}\n❯\u{a0}{text}\n{footer}");
    assert_eq!(
        Stage.write_if_matching(&composer(""), "/model sonnet", |bytes| {
            assert_eq!(bytes, b"/model sonnet");
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(
        Submit.write_if_matching(&composer("/model sonnet"), "/model sonnet", |bytes| {
            assert_eq!(bytes, b"\r");
            Ok(())
        }),
        Ok(true)
    );
    let default_mode = format!("{border}\n❯\u{a0}\n{border}\n  ⏸ manual mode on · ? for shortcuts");
    assert_eq!(
        Stage.write_if_matching(&default_mode, "/model sonnet", |bytes| {
            assert_eq!(bytes, b"/model sonnet");
            Ok(())
        }),
        Ok(true)
    );
    for unsafe_frame in [
        composer("/model"),
        composer("/model opus"),
        format!("{border}\n❯ /model sonnet\n{border}Enter to approve"),
    ] {
        assert_eq!(
            Submit.write_if_matching(&unsafe_frame, "/model sonnet", |_| panic!("unsafe Enter")),
            Ok(false)
        );
    }
}

#[test]
fn named_command_settles_on_a_native_hook_without_observing_a_dialog() {
    use nexus_harness_claude::native::model_catalog::CommandSurface;
    use nexus_harness_claude::native::model_switch::AWAITING_NATIVE;

    let cat = catalog();
    let mut control = SwitchControl::default();
    control
        .queue(
            "native".into(),
            request("sonnet"),
            &cat,
            None,
            None,
            5,
            None,
            allow(),
        )
        .unwrap();
    control.manual();
    control.staged();
    control.sent_once(6);
    assert_eq!(control.reason(), Some(AWAITING_NATIVE));
    control.terminal_surface(CommandSurface::EmptyComposer);
    assert!(control.blocks_prompt());
    assert!(control.json()["confirmed"].is_null());
    control.observe_hook(&switched("sonnet", 7));
    assert_eq!(control.json()["confirmed"]["requestedModelId"], "sonnet");
    assert!(!control.blocks_prompt());
}

#[test]
fn only_the_native_model_picker_can_receive_the_owned_cancel_key() {
    use nexus_harness_claude::native::model_catalog::SlashCommandStep::CancelPicker;

    let picker = concat!(
        "Select model\n",
        "Your pick is the default for new sessions. For other models, use --model.\n",
        "1.  Default (recommended)\n",
        "❯ 2. Opus 5.5\n",
        "3. Sonnet 5.5\n",
        "s to use this session only · Enter to save · Esc to cancel",
    );
    assert_eq!(
        CancelPicker.write_if_matching(picker, "/model sonnet", |bytes| {
            assert_eq!(bytes, b"\x1b");
            Ok(())
        }),
        Ok(true)
    );
    for (screen, command) in [
        (picker.to_owned(), "/model"),
        (
            picker.replace("Select model", "Allow tool request"),
            "/model sonnet",
        ),
        (format!("{picker}\nPermission request"), "/model sonnet"),
    ] {
        assert_eq!(
            CancelPicker.write_if_matching(&screen, command, |_| panic!("unsafe Escape")),
            Ok(false)
        );
    }
}

#[test]
fn effort_receipt_enforces_transcript_floor_and_rejects_untimestamped_backlog() {
    let cat = catalog();

    // 1. With a transcript write floor, records at/below floor (even timestamped in the future)
    //    and untimestamped records without an offset strictly past the floor are rejected.
    let mut floored = SwitchControl::default();
    floored
        .queue(
            "native".into(),
            serde_json::from_value(json!({"sessionId":"s","modelId":"opus","effort":"high"}))
                .unwrap(),
            &cat,
            Some("claude-opus-4-6"),
            Some("opus"),
            5,
            Some(100),
            allow(),
        )
        .unwrap();
    floored.manual();
    floored.staged();
    floored.sent_once(6);

    for (output, observed_at, offset) in [
        ("Set effort level to high.", Some(i64::MAX), Some(80)),
        ("Set effort level to high.", Some(i64::MAX), Some(100)),
        ("Set effort level to high.", None, None),
        ("Set effort level to high.", None, Some(100)),
        ("Set effort level to high.", Some(1), Some(140)),
    ] {
        assert!(
            !floored.observe_effort_command_output("native", output, observed_at, offset),
            "stale/untimestamped backlog output ({observed_at:?}, {offset:?}) must be rejected"
        );
    }
    assert!(floored.json()["confirmed"].is_null());

    // Own-command record strictly past the write floor confirms (even if untimestamped).
    assert!(floored.observe_effort_command_output(
        "native",
        "Set effort level to high.",
        None,
        Some(140),
    ));
    assert_eq!(
        floored.json()["confirmed"]["source"],
        "claude.transcript.local_command"
    );
    assert_eq!(floored.json()["confirmed"]["effort"], "high");

    // 2. Without a transcript floor, untimestamped records are never accepted; positive
    //    current-operation timing is required.
    let mut unfloored = SwitchControl::default();
    unfloored
        .queue(
            "native".into(),
            serde_json::from_value(json!({"sessionId":"s","modelId":"opus","effort":"medium"}))
                .unwrap(),
            &cat,
            Some("claude-opus-4-6"),
            Some("opus"),
            5,
            None,
            allow(),
        )
        .unwrap();
    unfloored.manual();
    unfloored.staged();
    unfloored.sent_once(6);

    for (observed_at, offset) in [(None, None), (None, Some(200)), (Some(1), None)] {
        assert!(
            !unfloored.observe_effort_command_output(
                "native",
                "Set effort level to medium.",
                observed_at,
                offset,
            ),
            "unfloored effort output ({observed_at:?}, {offset:?}) must be rejected"
        );
    }
    assert!(unfloored.observe_effort_command_output(
        "native",
        "Set effort level to medium.",
        Some(i64::MAX),
        None,
    ));
    assert_eq!(
        unfloored.json()["confirmed"]["source"],
        "claude.transcript.local_command"
    );
    assert_eq!(unfloored.json()["confirmed"]["effort"], "medium");
}

#[test]
fn effort_answer_recorded_as_a_user_row_confirms_an_unchanged_effort() {
    use nexus_harness_claude::native::transcript::{parse_transcript_value, CompactionPhase};
    let row = |content: &str| {
        serde_json::json!({
            "type": "user", "sessionId": "native", "timestamp": "2026-01-02T03:04:05.798Z",
            "message": {"role": "user", "content": content}
        })
    };
    let printed = "<local-command-stdout>Set effort level to high (saved as your default for new \
                   sessions): Comprehensive implementation</local-command-stdout>";
    let marker = parse_transcript_value(&row(printed))
        .unwrap()
        .compaction
        .unwrap();
    assert_eq!(marker.phase, CompactionPhase::CommandOutput);
    let answered = i64::try_from(marker.at_ms.unwrap()).unwrap();
    for other in [
        "Set effort level to high",
        "<local-command-stdout>Compacted</local-command-stdout>",
    ] {
        assert!(
            parse_transcript_value(&row(other)).is_none_or(|record| record.compaction.is_none())
        );
    }

    let mut control = SwitchControl::default();
    control
        .queue(
            "native".into(),
            serde_json::from_value(
                serde_json::json!({"sessionId":"s","modelId":"opus","effort":"high"}),
            )
            .unwrap(),
            &catalog(),
            Some("claude-opus-4"),
            Some("opus"),
            5,
            Some(100),
            allow(),
        )
        .unwrap();
    control.manual();
    control.staged();
    control.sent_once(6);
    let output = marker.summary.unwrap();
    // The terminal reported Enter only after Claude had answered.
    assert!(!control.observe_effort_command_output("native", &output, Some(answered), Some(140)));
    control.submitted_at(answered - 3);
    assert!(control.observe_effort_command_output("native", &output, Some(answered), Some(140)));
}
