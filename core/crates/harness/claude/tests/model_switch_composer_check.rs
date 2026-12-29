//! Regression tests for Claude Code 2.1.354 TUI model-switch recognizers and bounded
//! delivery-queue release when a model switch fails or the terminal surface is unverifiable.

use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_harness_claude::native::input_recovery::is_composer_top_border;
use nexus_harness_claude::native::model_catalog::{
    command_surface, CommandSurface, EffortAvailability, ModelCatalog, ModelOption,
    SlashCommandStep,
};
use nexus_harness_claude::native::model_switch::{
    ModelStageGuard, SwitchControl, COMPOSER_CHECK_WAIT, HOLD_TIMEOUT, LATE_DIALOG_WATCH_WINDOW,
    QUEUED_UNPROVED_STAGE_WAIT,
};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn test_catalog() -> ModelCatalog {
    ModelCatalog {
        options: vec![
            ModelOption {
                model_id: "sonnet".into(),
                name: "Sonnet".into(),
                description: None,
                resolved_model_id: Some("claude-sonnet-4-6".into()),
                alias: true,
                efforts: vec!["medium".into(), "high".into()],
                effort_availability: EffortAvailability::Available,
            },
            ModelOption {
                model_id: "opus".into(),
                name: "Opus".into(),
                description: None,
                resolved_model_id: Some("claude-opus-4-6".into()),
                alias: true,
                efforts: vec!["medium".into(), "high".into()],
                effort_availability: EffortAvailability::Available,
            },
        ],
        effort_availability: EffortAvailability::Available,
        effort_reason: None,
    }
}

#[test]
fn titled_composer_top_border_and_multi_line_status_footer_match_empty_composer() {
    let border = "──────── Egregore lens (2) ─";
    assert!(
        is_composer_top_border(border),
        "single trailing rule character titled border must match composer top border"
    );

    // Real Claude Code 2.1.354 idle screen: titled top border, empty prompt, bottom rule,
    // permission mode hint, statusLine, PR status, and weekly limit banner.
    let screen = concat!(
        "────────────────────────────────────────────────────────── Egregore lens (2) ─\n",
        "❯ \n",
        "────────────────────────────────────────────────────────────────────────────────────────────────────\n",
        "  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 4 agents\n",
        "  egregore-nexus-8.3.72.1-rover   fix/claude-composer-check-bounded-rover  Fable 5.2\n",
        "  gh auth login for PR status · ← 4 agents\n",
        "  You've used 84% of your weekly limit · resets 3am (Asia/Manila) · /usage-credits to keep using …\n",
    );
    assert_eq!(command_surface(screen), CommandSurface::EmptyComposer);

    let mut staged = vec![];
    assert_eq!(
        SlashCommandStep::Stage.write_if_matching(screen, "/model sonnet", |bytes| {
            staged.extend_from_slice(bytes);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(staged, b"/model sonnet");

    // Staged `/model sonnet` with Claude Code 2.1.354 slash-command autocomplete dropdown.
    let staged_screen = concat!(
        "────────────────────────────────────────────────────────── Egregore lens (2) ─\n",
        "❯ /model sonnet\n",
        "────────────────────────────────────────────────────────────────────────────────────────────────────\n",
        "  ❯ /model   Switch model (currently Fable 5.2)\n",
        "    /effort  Set the model's effort level\n",
    );
    let mut submitted = vec![];
    assert_eq!(
        SlashCommandStep::Submit.write_if_matching(staged_screen, "/model sonnet", |bytes| {
            submitted.extend_from_slice(bytes);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(submitted, b"\r");

    // A blocking dialog below the composer must still be rejected.
    let with_dialog = format!("{screen}  Enter to select\n");
    assert_eq!(command_surface(&with_dialog), CommandSurface::Other);
}

#[test]
fn model_picker_and_confirmation_dialog_match_lowercase_2_1_354_hints() {
    // Real Claude Code 2.1.354 `/model` picker capture.
    let picker = concat!(
        "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n",
        "  Select model\n",
        "  Your pick is the default for new sessions. For other models, use --model.\n",
        "    1.  Default (recommended)  Opus 5.6 · For most coding tasks\n",
        "    2.  Opus 5.6    For complex work and everyday tasks\n",
        "  ❯ 3.  Fable 5.2 ✔ For your toughest challenges\n",
        "    4.  Sonnet 5.6  Most efficient for simpler tasks\n",
        "  ◐ Medium effort (default) ←/→ to adjust\n",
        "  ↑/↓ to navigate · s to use this session only · enter to save · esc to cancel\n",
    );
    assert_eq!(command_surface(picker), CommandSurface::ModelPicker);
    let mut cancel_bytes = vec![];
    assert_eq!(
        SlashCommandStep::CancelPicker.write_if_matching(picker, "/model sonnet", |bytes| {
            cancel_bytes.extend_from_slice(bytes);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(cancel_bytes, b"\x1b");

    // Claude Code 2.1.354 lowercase `enter to confirm · esc to cancel` confirmation dialog.
    let confirm_dialog = concat!(
        "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n",
        "  Switch model?\n",
        "  Your next response will be slower and use more tokens\n\n",
        "  This conversation is cached for the current model. Switching to Sonnet 5.6\n",
        "  means the full history gets re-read.\n\n",
        "  ❯ 1. Yes, switch to Sonnet 5.6\n",
        "    2. No, go back\n\n",
        "  ↑/↓ to navigate · enter to confirm · esc to cancel\n",
    );
    assert_eq!(
        command_surface(confirm_dialog),
        CommandSurface::Confirmation
    );
    let mut confirm_bytes = vec![];
    assert_eq!(
        SlashCommandStep::Confirm.write_if_matching(confirm_dialog, "/model sonnet", |bytes| {
            confirm_bytes.extend_from_slice(bytes);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(confirm_bytes, b"\r");
}

#[test]
fn bounded_composer_check_and_unverifiable_surface_release_delivery_queue() {
    let cat = test_catalog();
    let mut ctrl = SwitchControl::default();
    let t0 = Instant::now();
    ctrl.queue(
        "root-session".into(),
        QueuedModelSwitchParams {
            session_id: "s_test".into(),
            model_id: "opus".into(),
            effort: Some("high".into()),
        },
        &cat,
        Some("claude-sonnet-4-6"),
        Some("sonnet"),
        0,
        Some(0),
        Arc::new(|| Ok(())),
    )
    .expect("queue model+effort switch");

    // 1a. Model step confirms (arming check_composer), then effort step times out with
    //     `model_command_not_sent`: `check_composer` clears immediately and emits a typed
    //     fallback carrying `confirmed_model` so the proxy fallback applies effort onto it.
    ctrl.sent_once(0);
    assert!(ctrl.observe_response(
        "root-session",
        "claude-opus-4-6",
        Some(10),
        Some(nexus_common::now() + 1000),
    ));
    assert!(ctrl.check_composer);
    assert!(ctrl.composer_check_active(t0));
    let after_bound = Instant::now() + COMPOSER_CHECK_WAIT + Duration::from_secs(1);
    assert!(!ctrl.composer_check_active(after_bound));
    assert!(ctrl.expire_composer_check_if_due(after_bound));
    assert!(!ctrl.check_composer);

    assert!(ctrl.wait_for_stage(ModelStageGuard::ComposerUnavailable, t0));
    assert!(!ctrl.wait_for_stage(
        ModelStageGuard::ComposerUnavailable,
        t0 + Duration::from_secs(9),
    ));
    assert_eq!(ctrl.reason(), Some("model_command_not_sent"));
    assert!(!ctrl.blocks_prompt());
    assert!(ctrl.queued_command().is_none());
    assert!(!ctrl.check_composer);
    let effort_fallback = ctrl
        .take_not_confirmed_fallback()
        .expect("timed-out effort step must emit typed fallback");
    assert_eq!(
        effort_fallback.confirmed_model.as_deref(),
        Some("claude-opus-4-6")
    );
    assert_eq!(effort_fallback.requested_effort.as_deref(), Some("high"));

    // 2. AWAITING_NATIVE holding state expires at HOLD_TIMEOUT (8s), clears pending state,
    //    emits ModelSwitchNotConfirmed, and releases `blocks_prompt()`.
    let mut awaiting = SwitchControl::default();
    awaiting
        .queue(
            "root-session".into(),
            serde_json::from_value(json!({"sessionId": "s_test", "modelId": "sonnet"})).unwrap(),
            &cat,
            Some("claude-opus-4-6"),
            Some("opus"),
            5,
            None,
            Arc::new(|| Ok(())),
        )
        .expect("queue model switch");
    awaiting.manual();
    awaiting.staged();
    awaiting.sent_once(6);
    assert!(awaiting.blocks_prompt());

    let after_hold = Instant::now() + HOLD_TIMEOUT + Duration::from_millis(50);
    assert!(awaiting.terminal_surface_at(CommandSurface::Other, after_hold));
    assert_eq!(awaiting.reason(), Some("terminal_surface_unverifiable"));
    assert!(!awaiting.blocks_prompt());
    assert!(!awaiting.check_composer);
    assert!(!awaiting.blocked_by_old_command());
    assert_eq!(
        awaiting.json()["unconfirmed"]["reason"],
        "terminal_surface_unverifiable"
    );
    let fallback = awaiting
        .take_not_confirmed_fallback()
        .expect("unverifiable switch must emit typed fallback outcome");
    assert_eq!(fallback.requested_model, "sonnet");
    assert_eq!(fallback.reason, "terminal_surface_unverifiable");
    assert!(awaiting.take_not_confirmed_fallback().is_none());

    // 3. MANUAL (staged/confirming) holding state expires at HOLD_TIMEOUT (8s) even without
    //    a terminal surface tick (via `expire_holding_state_if_due`), clearing barrier +
    //    pending state so no later message can trip over it.
    let mut manual_hold = SwitchControl::default();
    manual_hold
        .queue(
            "root-session".into(),
            serde_json::from_value(json!({"sessionId": "s_test", "modelId": "opus"})).unwrap(),
            &cat,
            Some("claude-sonnet-4-6"),
            Some("sonnet"),
            5,
            None,
            Arc::new(|| Ok(())),
        )
        .expect("queue model switch");
    manual_hold.manual();
    manual_hold.staged();
    assert!(manual_hold.blocks_prompt());
    assert!(manual_hold.blocked_by_old_command());

    let after_manual_hold = Instant::now() + HOLD_TIMEOUT + Duration::from_millis(50);
    assert!(manual_hold.expire_holding_state_if_due(after_manual_hold));
    assert_eq!(
        manual_hold.reason(),
        Some("model_switch_confirmation_timeout")
    );
    assert!(!manual_hold.blocks_prompt());
    assert!(!manual_hold.blocked_by_old_command());
    assert!(!manual_hold.check_composer);
    let manual_fallback = manual_hold
        .take_not_confirmed_fallback()
        .expect("expired MANUAL hold must emit typed fallback outcome");
    assert_eq!(manual_fallback.requested_model, "opus");
    assert_eq!(manual_fallback.reason, "model_switch_confirmation_timeout");
}

#[test]
fn queued_switch_blocked_on_unproved_native_boundary_expires_visibly_and_releases_queue() {
    let cat = test_catalog();
    let mut ctrl = SwitchControl::default();
    let t0 = Instant::now();
    ctrl.queue(
        "root-session".into(),
        QueuedModelSwitchParams {
            session_id: "s_test".into(),
            model_id: "opus".into(),
            effort: Some("high".into()),
        },
        &cat,
        Some("claude-sonnet-4-6"),
        Some("sonnet"),
        0,
        None,
        Arc::new(|| Ok(())),
    )
    .expect("queue model+effort switch");

    // Simulate an idle session where `state.unknown` or `hook_tail_unobserved` prevented staging
    // (previously stayed in `waiting_for_idle` forever).
    assert!(ctrl.wait_for_stage(ModelStageGuard::TurnUnknown, t0));
    assert!(ctrl.blocks_prompt());
    assert!(!ctrl.wait_for_stage(
        ModelStageGuard::TurnUnknown,
        t0 + QUEUED_UNPROVED_STAGE_WAIT + Duration::from_secs(1),
    ));
    assert_eq!(ctrl.reason(), Some("model_command_not_sent"));
    assert!(!ctrl.blocks_prompt());
    assert!(ctrl.queued_command().is_none());
    assert!(!ctrl.check_composer);
    assert_eq!(ctrl.json()["notSent"]["stageGuard"], "native_turn_unknown");

    let fallback = ctrl
        .take_not_confirmed_fallback()
        .expect("timed-out queued switch must emit typed fallback outcome");
    assert_eq!(fallback.requested_model, "opus");
    assert_eq!(
        fallback.resolved_model_id.as_deref(),
        Some("claude-opus-4-6")
    );
    assert_eq!(fallback.requested_effort.as_deref(), Some("high"));
    assert_eq!(fallback.reason, "model_command_not_sent");
    assert_eq!(fallback.stage_guard, Some("native_turn_unknown"));
}

#[test]
fn required_log_filter_enables_model_switch_info_even_under_rust_log_error() {
    let spec = nexus_common::log::default_tracing_filter_spec(Some("error"));
    assert!(
        spec.contains("nexus::model_switch=info"),
        "expected nexus::model_switch=info in required filter spec: {spec}"
    );
}

#[test]
fn redraw_tolerant_single_detector_accepts_unlisted_footers_and_dim_placeholders() {
    use nexus_harness_claude::native::model_catalog::command_surface_with_draft;

    // Arbitrary future Claude footer redraw with zero known footer keywords.
    let future_footer = concat!(
        "────────────────────────────────────────\n",
        "❯ \n",
        "────────────────────────────────────────\n",
        "  Custom status · 42% context · 2 subagents active\n",
    );
    assert_eq!(
        command_surface(future_footer),
        CommandSurface::EmptyComposer
    );

    // Dimmed placeholder in `full` pane classified as Empty (`Some("")`) by inspect_composer_draft.
    let dim_placeholder_screen = concat!(
        "────────────────────────────────────────\n",
        "❯ Try \"explain this codebase\"\n",
        "────────────────────────────────────────\n",
        "  Custom status\n",
    );
    assert_eq!(
        command_surface_with_draft(dim_placeholder_screen, Some("")),
        CommandSurface::EmptyComposer
    );
    let mut staged = vec![];
    assert_eq!(
        SlashCommandStep::Stage.write_if_matching_with_draft(
            dim_placeholder_screen,
            Some(""),
            "/model claude-sonnet-5-6",
            &[],
            |bytes| {
                staged.extend_from_slice(bytes);
                Ok(())
            },
        ),
        Ok(true)
    );
    assert_eq!(staged, b"/model claude-sonnet-5-6");

    // Blocking dialog below the composer must still fail closed even if inspected_draft is Some("").
    let with_dialog = format!("{dim_placeholder_screen}  Enter to approve\n");
    assert_eq!(
        command_surface_with_draft(&with_dialog, Some("")),
        CommandSurface::Other
    );
}

#[test]
fn confirmation_dialog_tolerates_border_wrapping_and_footer_changes_on_captured_screen() {
    // Verbatim captured Claude Code 2.1.354 "Switch model?" dialog.
    let captured = concat!(
        " ▐▛███▛█   Claude Code v2.1.354\n",
        "▝▜██████▀  Sonnet 5.6 with medium effort · Claude Ultra\n",
        " ▝▝   ▝▝   /tmp/session\n\n",
        "❯ Reply with just the word ok.\n\n",
        "● ok\n\n",
        "✻ Sautéed for 0s · done 11:41 AM\n\n",
        "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n",
        "  Switch model?\n",
        "  Your next response will be slower and use more tokens\n\n",
        "  This conversation is cached for the current model. Switching to Opus 5.6 means the full history gets re-read.\n\n",
        "  ❯ 1. Yes, switch to Opus 5.6\n",
        "    2. No, go back\n\n",
        "  enter to confirm · esc to cancel\n",
    );

    // 1. Cropped/scrolled footer absent (matches terminal cropped below option 2).
    let cropped_no_footer = concat!(
        "* Cogitated for 11s · done 11:35 AM\n",
        "────────────────────────────────────────────────────────────\n",
        "  Switch model?\n",
        "  Your next response will be slower and use more tokens\n\n",
        "  This conversation is cached for the current model. Switching to Opus 5.6 means the\n",
        "  full history gets re-read.\n\n",
        "  ❯ 1. Yes, switch to Opus 5.6\n",
        "    2. No, go back\n",
    );

    // 2. Extra status line below footer and reworded body/footer.
    let extra_status_below_footer = concat!(
        "  Switch model?\n",
        "  Prompt cache will be invalidated for the next turn.\n\n",
        "  ❯ 1. Yes, switch to Opus 5.6\n",
        "    2. No, go back\n\n",
        "  ↑/↓ to navigate · return to accept · esc to go back\n",
        "  /tmp/session  Sonnet 5.6\n",
    );

    for variant in [captured, cropped_no_footer, extra_status_below_footer] {
        assert_eq!(command_surface(variant), CommandSurface::Confirmation);
        let mut bytes = Vec::new();
        assert_eq!(
            SlashCommandStep::Confirm.write_if_matching(variant, "/model opus", |b| {
                bytes.extend_from_slice(b);
                Ok(())
            }),
            Ok(true),
            "expected Confirm to match variant:\n{variant}"
        );
        assert_eq!(bytes, b"\r");
    }

    // 3. Effort confirmation dialog with changed border, wrapped body, and missing footer.
    let effort_variant = concat!(
        "────────────────────────────────────────────────────────────\n",
        "  Change effort level?\n",
        "  Prompt cache will be reset when changing effort.\n\n",
        "  ❯ 1. Yes, switch to high\n",
        "    2. No, go back\n",
    );
    assert_eq!(
        command_surface(effort_variant),
        CommandSurface::Confirmation
    );
    let mut effort_bytes = Vec::new();
    assert_eq!(
        SlashCommandStep::Confirm.write_if_matching(effort_variant, "/effort high", |b| {
            effort_bytes.extend_from_slice(b);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(effort_bytes, b"\r");

    // 4. Mismatched model or effort never presses Enter, and CancelConfirmation sends Esc.
    for (dialog, command) in [
        (captured, "/model sonnet"),
        (cropped_no_footer, "/model haiku"),
        (
            captured
                .replace("❯ 1.", "  1.")
                .replace("2.", "❯ 2.")
                .as_str(),
            "/model opus",
        ),
        (effort_variant, "/effort low"),
        (effort_variant, "/model opus"),
    ] {
        assert_eq!(
            SlashCommandStep::Confirm.write_if_matching(dialog, command, |_| {
                panic!("mismatched confirmation must never press Enter")
            }),
            Ok(false)
        );
        let mut cancel_bytes = Vec::new();
        assert_eq!(
            SlashCommandStep::CancelConfirmation.write_if_matching(dialog, command, |b| {
                cancel_bytes.extend_from_slice(b);
                Ok(())
            }),
            Ok(true)
        );
        assert_eq!(cancel_bytes, b"\x1b");
    }

    // 5. Unrelated dialogs or trailing prompts must refuse BOTH Confirm and CancelConfirmation.
    for unrelated in [
        captured.replace("Switch model?", "Do you want to proceed?"),
        captured.replace("Switch model?", "Sign in to Claude"),
        format!("{captured}\nAllow Bash?"),
        "  Switch model?\n  ❯ Yes, switch\n".to_owned(),
    ] {
        assert_eq!(
            SlashCommandStep::Confirm.write_if_matching(&unrelated, "/model opus", |_| {
                panic!("unrelated dialog must not confirm")
            }),
            Ok(false)
        );
        assert_eq!(
            SlashCommandStep::CancelConfirmation.write_if_matching(
                &unrelated,
                "/model opus",
                |_| panic!("unrelated dialog must not cancel")
            ),
            Ok(false)
        );
    }
}

#[test]
fn post_timeout_late_dialog_watch_tracks_mid_turn_dialog_without_blocking_prompts() {
    let cat = test_catalog();
    let mut ctrl = SwitchControl::default();
    ctrl.queue(
        "root-session".into(),
        QueuedModelSwitchParams {
            session_id: "s_test".into(),
            model_id: "opus".into(),
            effort: None,
        },
        &cat,
        Some("claude-sonnet-4-6"),
        Some("sonnet"),
        5,
        None,
        Arc::new(|| Ok(())),
    )
    .expect("queue model switch");
    ctrl.manual();
    ctrl.staged();
    ctrl.sent_once(6);
    ctrl.record_submission_key_seq(Some(42));
    assert!(ctrl.blocks_prompt());

    // Simulate a change submitted mid-turn where the 8s hold timeout fires BEFORE the dialog
    // appears on screen (e.g. turn finished at 11s).
    let after_hold = Instant::now() + HOLD_TIMEOUT + Duration::from_millis(50);
    assert!(ctrl.expire_holding_state_if_due(after_hold));
    assert!(
        !ctrl.blocks_prompt(),
        "delivery queue must be released at 8s"
    );
    assert!(!ctrl.blocked_by_old_command());
    assert!(
        ctrl.has_active_late_dialog_watch(after_hold),
        "submitted switch must arm non-blocking late-dialog watch"
    );
    let (cmd, hints, gen, authorized) = ctrl
        .late_dialog_command("root-session", after_hold)
        .expect("late dialog command must be available for matching root");
    assert_eq!(cmd, "/model opus");
    assert!(hints.iter().any(|h| h == "Opus"));
    assert_eq!(gen, Some(42));
    assert!(authorized);
    assert!(ctrl
        .late_dialog_command("other-session", after_hold)
        .is_none());

    // One-shot claim prevents double Enter/Esc.
    assert!(ctrl.claim_late_dialog_cleanup());
    assert!(!ctrl.claim_late_dialog_cleanup());
    assert!(!ctrl.has_active_late_dialog_watch(after_hold));

    // Expiry after LATE_DIALOG_WATCH_WINDOW clears an unclaimed watch.
    let mut expiring = SwitchControl::default();
    expiring
        .queue(
            "root-session".into(),
            QueuedModelSwitchParams {
                session_id: "s_test".into(),
                model_id: "opus".into(),
                effort: None,
            },
            &cat,
            Some("claude-sonnet-4-6"),
            Some("sonnet"),
            5,
            None,
            Arc::new(|| Ok(())),
        )
        .unwrap();
    expiring.manual();
    expiring.staged();
    expiring.sent_once(6);
    let t_expired = Instant::now() + HOLD_TIMEOUT + Duration::from_millis(50);
    assert!(expiring.terminal_surface_at(CommandSurface::Other, t_expired));
    assert!(expiring.has_active_late_dialog_watch(t_expired));
    assert!(expiring.expire_late_dialog_watch_if_due(
        t_expired + LATE_DIALOG_WATCH_WINDOW + Duration::from_secs(1)
    ));
    assert!(!expiring.has_active_late_dialog_watch(t_expired));

    // Cancelling a mismatched active dialog settles cleanly without arming a late watch.
    let mut mismatch = SwitchControl::default();
    mismatch
        .queue(
            "root-session".into(),
            QueuedModelSwitchParams {
                session_id: "s_test".into(),
                model_id: "opus".into(),
                effort: None,
            },
            &cat,
            Some("claude-sonnet-4-6"),
            Some("sonnet"),
            5,
            None,
            Arc::new(|| Ok(())),
        )
        .unwrap();
    mismatch.manual();
    mismatch.staged();
    mismatch.sent_once(6);
    mismatch.mark_confirmation_canceled();
    assert_eq!(
        mismatch.reason(),
        Some("model_switch_confirmation_mismatch")
    );
    assert!(!mismatch.blocks_prompt());
    assert!(!mismatch.blocked_by_old_command());
    assert!(!mismatch.has_active_late_dialog_watch(Instant::now()));
    let fallback = mismatch
        .take_not_confirmed_fallback()
        .expect("mismatch cancel must emit typed fallback");
    assert_eq!(fallback.reason, "model_switch_confirmation_mismatch");
}

#[test]
fn prompt_gutter_is_not_part_of_the_typed_command() {
    use nexus_harness_claude::native::model_catalog::command_surface_with_draft;
    let rule = "─".repeat(40);
    let screen =
        |draft: &str| format!("{rule}\n❯\u{a0}{draft}\n{rule}\n  ⏵⏵ bypass permissions on");
    let wrote = |step: SlashCommandStep, draft: &str| {
        let mut wrote = Vec::new();
        step.write_if_matching_with_draft(
            &screen(draft),
            Some(&format!("\u{a0}{draft}")),
            "/model sonnet",
            &[],
            |bytes| {
                wrote.extend_from_slice(bytes);
                Ok(())
            },
        )
        .unwrap();
        wrote
    };
    assert_eq!(
        command_surface_with_draft(&screen(""), Some("\u{a0}")),
        CommandSurface::EmptyComposer
    );
    assert_eq!(wrote(SlashCommandStep::Submit, "/model sonnet"), b"\r");
    assert_eq!(wrote(SlashCommandStep::Retract, "/model sonnet"), b"\x15");
    for other in ["", "/model sonnet please", "\u{a0}/model sonnet"] {
        assert!(
            wrote(SlashCommandStep::Submit, other).is_empty(),
            "{other:?}"
        );
        assert!(
            wrote(SlashCommandStep::Retract, other).is_empty(),
            "{other:?}"
        );
    }
}

#[test]
fn staged_command_belongs_to_the_operator_after_a_keystroke() {
    let mut ctrl = SwitchControl::default();
    let now = Instant::now();
    ctrl.draft_staged("/model sonnet", Some(3));
    assert_eq!(
        ctrl.staged_draft(Some(3), now).as_deref(),
        Some("/model sonnet")
    );
    assert_eq!(ctrl.staged_draft(Some(4), now), None);
    assert!(!ctrl.has_staged_draft());

    ctrl.draft_staged("/model sonnet", None);
    assert!(ctrl.staged_draft(None, now).is_some());
    let much_later = now + LATE_DIALOG_WATCH_WINDOW + Duration::from_secs(1);
    assert_eq!(ctrl.staged_draft(None, much_later), None);
}
