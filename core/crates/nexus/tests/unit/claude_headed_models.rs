use std::sync::atomic::AtomicBool;

use super::*;

fn seeded_claude_catalog() -> nexus_harness_claude::native::model_catalog::ModelCatalog {
    nexus_harness_claude::native::model_catalog::ModelCatalog::parse_initialize_stream(
        &serde_json::json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "1",
                "response": {
                    "models": [
                        {
                            "value": "default",
                            "displayName": "Default (recommended)",
                            "description": "Opus 4.6",
                            "resolvedModel": "claude-opus-4-6",
                            "supportsEffort": true,
                            "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]
                        },
                        {
                            "value": "opus",
                            "displayName": "Opus 4.6",
                            "description": "Most capable model",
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
                            "resolvedModel": "claude-haiku-4-5-20251001",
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

fn seeded_completion(native_session: Option<String>, hook_log: Option<PathBuf>) -> Arc<ClaudeTurnCompletion> {
    let completion = Arc::new(ClaudeTurnCompletion::new(native_session, hook_log));
    completion.seed_model_catalog(Some(seeded_claude_catalog()));
    completion
}

impl ClaudeNativeHarness {
    // These transport-only controls assume an authorized caller. The Store-backed
    // controls below enter through AppState and use the production authority.
    async fn fixture_acp_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        crate::daemon::services::acp_session::MODEL_SWITCH_CHECK
            .scope(Arc::new(|| Ok(())), self.acp_call(method, params))
            .await
    }
}

#[tokio::test]
async fn claude_headed_model_catalog_discovery_is_read_only_and_fails_closed_when_unavailable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let completion = seeded_completion(Some("native".into()), None);
    let input = ClaudeNativeHarness {
        input: Arc::new(ClaudeSourceInput(calls.clone())),
        completion,
    };
    let state = input.acp_state().await.unwrap();
    assert_eq!(state["backend"], "headed");
    assert_eq!(state["modelCatalog"]["source"], "claude.cli.initialize");
    assert_eq!(state["modelCatalog"]["effortAvailability"], "available");
    let options = state["modelCatalog"]["options"].as_array().unwrap();
    assert_eq!(state["modelCatalog"]["globalDefaultRisk"], true);
    let opus = options
        .iter()
        .find(|option| option["modelId"] == "opus")
        .unwrap();
    assert_eq!(opus["alias"], true);
    assert_eq!(opus["resolvedModelId"], "claude-opus-4-6");
    assert_eq!(opus["effortAvailability"], "available");
    assert_eq!(
        opus["efforts"],
        serde_json::json!(["low", "medium", "high", "xhigh", "max"])
    );
    let haiku = options
        .iter()
        .find(|option| option["modelId"] == "haiku")
        .unwrap();
    assert_eq!(haiku["effortAvailability"], "unsupported");
    assert_eq!(haiku["efforts"], serde_json::json!([]));
    assert!(state["session"].is_null());
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Zero concrete-effort options with an unavailable option -> catalog effortAvailability is
    // unavailable with an explicit reason while model switching stays available.
    let unavailable_efforts_catalog =
        nexus_harness_claude::native::model_catalog::ModelCatalog::parse_initialize_stream(
            &serde_json::json!({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": "1",
                    "response": {
                        "models": [
                            {
                                "value": "claude-custom-v2",
                                "displayName": "Custom Model v2",
                                "supportsEffort": true
                            },
                            {
                                "value": "haiku",
                                "displayName": "Haiku 4.5",
                                "supportsEffort": false
                            }
                        ]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
    let unavailable_efforts_completion =
        Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    unavailable_efforts_completion.seed_model_catalog(Some(unavailable_efforts_catalog));
    let unavailable_efforts = ClaudeNativeHarness {
        input: Arc::new(ClaudeSourceInput(calls.clone())),
        completion: unavailable_efforts_completion,
    };
    let unavailable_efforts_state = unavailable_efforts.acp_state().await.unwrap();
    assert_eq!(
        unavailable_efforts_state["modelCatalog"]["effortAvailability"],
        "unavailable"
    );
    assert_eq!(
        unavailable_efforts_state["modelCatalog"]["effortReason"],
        "native_effort_levels_unavailable"
    );
    assert_eq!(
        unavailable_efforts_state["methods"],
        serde_json::json!([nexus_contracts::headed_models::QUEUE_MODEL_SWITCH])
    );
    let unavailable_opts = unavailable_efforts_state["modelCatalog"]["options"]
        .as_array()
        .unwrap();
    let custom = unavailable_opts
        .iter()
        .find(|option| option["modelId"] == "claude-custom-v2")
        .unwrap();
    assert_eq!(custom["effortAvailability"], "unavailable");
    assert_eq!(custom["efforts"], serde_json::json!([]));
    let haiku_only = unavailable_opts
        .iter()
        .find(|option| option["modelId"] == "haiku")
        .unwrap();
    assert_eq!(haiku_only["effortAvailability"], "unsupported");
    assert_eq!(haiku_only["efforts"], serde_json::json!([]));

    // Probe failure fails closed: null catalog, no methods, explicit reason, no hard-coded fallback.
    let failed_completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    failed_completion.seed_model_catalog(None);
    let failed = ClaudeNativeHarness {
        input: Arc::new(ClaudeSourceInput(calls.clone())),
        completion: failed_completion,
    };
    let failed_state = failed.acp_state().await.unwrap();
    assert!(failed_state["modelCatalog"].is_null());
    assert_eq!(failed_state["methods"], serde_json::json!([]));
    assert_eq!(failed_state["reason"], "native_model_catalog_unavailable");
    assert_eq!(
        failed
            .fixture_acp_call(
                "_nexus/session/queue_model_switch",
                serde_json::json!({"sessionId":"s","modelId":"opus"}),
            )
            .await
            .unwrap_err()
            .code,
        -32602
    );
}

#[tokio::test]
async fn claude_headed_model_switch_rejects_non_catalog_commands_and_unoffered_effort() {
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeSourceInput(Arc::new(AtomicUsize::new(0)))),
        completion: seeded_completion(Some("native".into()), None),
    };
    let method = "_nexus/session/queue_model_switch";
    for params in [
        serde_json::json!({"sessionId":"s","modelId":"opus\n/clear"}),
        serde_json::json!({"sessionId":"s","modelId":"haiku","effort":"high"}),
        serde_json::json!({"sessionId":"s","modelId":"opus","effort":"not-offered"}),
    ] {
        assert_eq!(
            harness
                .fixture_acp_call(method, params)
                .await
                .unwrap_err()
                .code,
            -32602
        );
    }
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["requested"].is_null());
}

#[tokio::test]
async fn claude_headed_model_switch_waits_for_an_idle_boundary_then_native_confirmation() {
    let calls = Arc::new(AtomicUsize::new(0));
    let completion = seeded_completion(Some("native".into()), None);
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeSourceInput(calls.clone())),
        completion: completion.clone(),
    };
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "in progress", 1)],
        Some(1),
        true,
    );
    let result = harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    assert_eq!(result["modelSwitch"]["requested"]["modelId"], "opus");
    assert!(result["modelSwitch"]["sent"].is_null());
    assert!(result["modelSwitch"]["confirmed"].is_null());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    completion.invalidate();
    assert!(harness.send_turn("replacement").await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[derive(Default)]
struct ModelTerminal {
    writes: Mutex<Vec<String>>,
    draft: Mutex<String>,
    after_capture: Mutex<Option<(nexus_pty::SlashCommandStep, Box<dyn FnOnce() + Send>)>>,
}

#[async_trait]
impl HarnessInput for ModelTerminal {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.writes.lock().unwrap().push(text.into());
        Err("fixture received user prompt".into())
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        self.writes.lock().unwrap().push("\u{1b}".into());
        Ok(())
    }

    fn slash_command_surface(&self) -> nexus_pty::CommandSurface {
        let draft = self.draft.lock().unwrap();
        if draft.is_empty() {
            nexus_pty::CommandSurface::EmptyComposer
        } else if draft.as_str() == "Switch model?" {
            nexus_pty::CommandSurface::Confirmation
        } else {
            nexus_pty::CommandSurface::Other
        }
    }

    fn begin_checked_slash_command_step(
        &self,
        command: &str,
        step: nexus_pty::SlashCommandStep,
        _expected_human_seq: Option<u64>,
        _expected_mux_viewer_seq: u64,
        admit: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<Option<nexus_pty::PendingAutomatedWrite>, String> {
        let mut draft = self.draft.lock().unwrap();
        let screen = format!("──────────────\n❯ {draft}\n──────────────");
        let mut after_capture = self.after_capture.lock().unwrap();
        if after_capture.as_ref().is_some_and(|(at, _)| *at == step) {
            (after_capture.take().unwrap().1)();
        }
        let matched = step.write_if_matching(&screen, command, |bytes| {
            admit()?;
            self.writes
                .lock()
                .unwrap()
                .push(String::from_utf8_lossy(bytes).into());
            *draft = match bytes {
                b"\r" => "Switch model?".into(),
                b"\x15" => String::new(),
                _ => command.into(),
            };
            Ok(())
        })?;
        Ok(matched.then_some(nexus_pty::PendingAutomatedWrite::Ready(Ok(()))))
    }
}

fn switch_hook(root: &str, requested: &str, offset: u64) -> ClaudeHookRecord {
    parse_hook_record(
        &serde_json::json!({"event":"PostModelSwitch","payload":{
            "session_id":root,"source":"command","requested_model":requested,"to_model":"opaque-native-model"
        }}),
        offset,
    )
}

#[tokio::test]
async fn claude_headed_model_switch_holds_prompt_for_fresh_matching_post_switch_hook() {
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    let harness = Arc::new(ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    });
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "previous", 1)],
        Some(1),
        true,
    );
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    // The terminal command is gated on Stop. A simultaneous prompt must wait for
    // native confirmation or receive an explicit error without writing its text.
    assert!(terminal.writes.lock().unwrap().is_empty());
    completion.observe_hooks(&[native_hook("Stop", "previous", 2)], Some(2), true);
    let task = tokio::spawn({
        let harness = harness.clone();
        async move { harness.send_turn("next").await }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_null() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    completion.observe_hooks(
        &[
            switch_hook("native", "opus", 1),
            switch_hook("native", "sonnet", 3),
        ],
        Some(3),
        true,
    );
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["confirmed"].is_null());
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model opus", "\r"]
    );
    *terminal.draft.lock().unwrap() = String::new();
    completion.observe_hooks(&[switch_hook("native", "opus", 4)], Some(4), true);
    let switch = &harness.acp_state().await.unwrap()["modelSwitch"];
    assert_eq!(switch["confirmed"]["modelId"], "opaque-native-model");
    assert_eq!(switch["confirmed"]["requestedModelId"], "opus");
    assert_eq!(switch["confirmed"]["source"], "claude.hook.PostModelSwitch");
    let result = task.await.unwrap().unwrap_err();
    if result.contains("needs_confirmation_in_terminal") {
        // An explicit refusal before acceptance permits the caller to retry once confirmed.
        assert_eq!(
            harness.send_turn("next").await.unwrap_err(),
            "fixture received user prompt"
        );
    } else {
        assert_eq!(result, "fixture received user prompt");
    }
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model opus", "\r", "next"]
    );
}

#[tokio::test]
async fn claude_headed_model_switch_never_writes_another_prompt_into_unverified_dialog() {
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    *terminal.draft.lock().unwrap() = "Switch model?".into();
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    assert!(harness
        .send_turn("do not type me")
        .await
        .unwrap_err()
        .contains("needs_confirmation_in_terminal"));
    assert!(terminal.writes.lock().unwrap().is_empty());
    let switch = &harness.acp_state().await.unwrap()["modelSwitch"];
    assert!(switch["sent"].is_null());
    assert_eq!(switch["reason"], "needs_confirmation_in_terminal");
}

#[tokio::test]
async fn claude_headed_model_switch_rejects_new_target_while_prior_dialog_is_unsettled() {
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "old", 1)], Some(1), true);
    let queue = |alias| {
        harness.fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":alias}),
        )
    };
    queue("opus").await.unwrap();
    queue("haiku").await.unwrap();
    completion.observe_hooks(&[native_hook("Stop", "old", 2)], Some(2), true);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_object() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model haiku", "\r"]
    );
    let old_requested = harness.acp_state().await.unwrap()["modelSwitch"]["requested"].clone();
    let error = queue("sonnet").await.unwrap_err();
    assert!(error.message.contains("model_switch_in_progress"));
    let rejected = harness.acp_state().await.unwrap()["modelSwitch"]["rejected"].clone();
    assert_eq!(rejected["bindingId"], old_requested["bindingId"]);
    assert_ne!(rejected["requestId"], old_requested["requestId"]);
    assert_eq!(
        harness.acp_state().await.unwrap()["modelSwitch"]["requested"],
        old_requested
    );
    assert!(harness.send_turn("held").await.is_err());
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model haiku", "\r"]
    );
    *terminal.draft.lock().unwrap() = String::new();
    // Dismissing the old confirmation does not replay the refused call.
    tokio::time::timeout(Duration::from_secs(5), async {
        while harness.acp_state().await.unwrap()["modelSwitch"]["reason"]
            != "terminal_confirmation_closed_without_native_evidence"
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model haiku", "\r"]
    );
    let fresh = queue("sonnet").await.unwrap()["modelSwitch"]["requested"].clone();
    assert_eq!(fresh["bindingId"], old_requested["bindingId"]);
    assert!(fresh["requestId"].as_u64().unwrap() > rejected["requestId"].as_u64().unwrap());
    tokio::time::timeout(Duration::from_secs(5), async {
        while harness.acp_state().await.unwrap()["modelSwitch"]["sent"]["requestId"]
            != fresh["requestId"]
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model haiku", "\r", "/model sonnet", "\r"]
    );
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["confirmed"].is_null());
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_model_switch_reports_rejection_without_displacing_valid_request() {
    let completion = seeded_completion(Some("native".into()), None);
    let harness = ClaudeNativeHarness {
        input: Arc::new(ModelTerminal::default()),
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "old", 1)], Some(1), true);
    let queue = |alias| {
        harness.fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":alias}),
        )
    };
    queue("opus").await.unwrap();
    assert!(queue("foreign").await.is_err());
    let switch = &harness.acp_state().await.unwrap()["modelSwitch"];
    assert_eq!(switch["requested"]["modelId"], "opus");
    assert_eq!(switch["rejected"]["modelId"], "foreign");
    assert_eq!(switch["rejected"]["reason"], "model_not_offered");
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_model_switch_failed_input_cannot_wait_forever_for_its_submit_hook() {
    let completion = seeded_completion(Some("native".into()), None);
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeSourceInput(Arc::new(AtomicUsize::new(0)))),
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    assert_eq!(
        harness.send_turn("failed").await.unwrap_err(),
        "input reached"
    );
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    assert_eq!(harness.send_turn("next").await.unwrap_err(), "input reached");
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_null());
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_model_interrupt_open_turn_before_queued_switch_is_staged() {
    struct InterruptOnly(Arc<AtomicUsize>);
    #[async_trait]
    impl HarnessInput for InterruptOnly {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            panic!("no prompt or command late write");
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let completion = seeded_completion(Some("native".into()), None);
    let harness = ClaudeNativeHarness {
        input: Arc::new(InterruptOnly(calls.clone())),
        completion: completion.clone(),
    };
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "stalled", 1)],
        Some(1),
        true,
    );
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    harness.interrupt_active_turn().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_null());

    // T-937: once the foreground ended, a queued model cannot be staged by Stop. Hold the
    // actual lane so the independent model worker cannot stage it during this refusal check.
    let held = completion.lock_input().await;
    completion.observe_hooks(&[native_hook("Stop", "stalled", 2)], Some(2), true);
    assert!(!completion.can_interrupt_before_queued_model());
    assert!(!completion.model_switch_quiet());
    let mut stop = Box::pin(harness.interrupt_active_turn());
    let refused = match futures::poll!(stop.as_mut()) {
        std::task::Poll::Ready(Err(error)) => error,
        other => panic!("Stop must refuse a pending model immediately without awaiting its lane: {other:?}"),
    };
    drop(stop);
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&refused).is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 1, "refusal sends no extra interrupt");
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_null());
    completion.invalidate();
    drop(held);
}

#[tokio::test(start_paused = true)]
async fn claude_headed_model_stop_retires_only_lane_owned_unwritten_proof_wait() {
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    let ack = harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    // A lane-owned probe deterministically records missing native proof while allowing
    // mid-turn / queued delivery to proceed without holding the bus.
    let lane = completion.lock_input().await;
    assert!(completion.before_model_sensitive_input(terminal.as_ref()).await.is_ok());
    let state = harness.acp_state().await.unwrap();
    assert_eq!(state["modelSwitch"]["stageGuard"], "hook_tail_unobserved");
    assert!(state["modelSwitch"]["sent"].is_null());
    // No lane means no retirement and no interrupt of the queued switch.
    assert!(harness.interrupt_active_turn().await.is_err());
    assert!(terminal.writes.lock().unwrap().is_empty());
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["notSent"].is_null());
    drop(lane);

    harness.interrupt_active_turn().await.unwrap();
    let after = harness.acp_state().await.unwrap();
    let not_sent = &after["modelSwitch"]["notSent"];
    assert_eq!(not_sent["requestId"], ack["modelSwitch"]["requested"]["requestId"]);
    assert_eq!(not_sent["bindingId"], ack["modelSwitch"]["requested"]["bindingId"]);
    assert_eq!(not_sent["disposition"], "canceled_for_explicit_stop");
    assert!(after["modelSwitch"]["sent"].is_null());
    assert!(after["modelSwitch"]["rejected"].is_null());
    assert!(completion.model_switch_quiet());
    assert_eq!(terminal.writes.lock().unwrap().as_slice(), ["\u{1b}"]);
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_model_stop_refuses_when_fresh_native_end_supersedes_held_guard() {
    let hook_dir = tempfile::tempdir().unwrap();
    let hook_path = hook_dir.path().join("hooks.jsonl");
    let completion = seeded_completion(Some("native".into()), Some(hook_path.clone()));
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    std::fs::write(&hook_path, [0, 0]).unwrap();
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "work", 1)], Some(2), false);
    let ack = harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    let lane = completion.lock_input().await;
    assert!(completion.before_model_sensitive_input(terminal.as_ref()).await.is_ok());
    let waiting = harness.acp_state().await.unwrap();
    assert_eq!(waiting["modelSwitch"]["stageGuard"], "native_turn_unknown");

    // A matching root Stop completes the previously unread tail. The queued
    // worker has not redispatched, so its last guard still says Unknown.
    std::fs::write(&hook_path, [0, 0, 0]).unwrap();
    completion.observe_hooks(&[native_hook("Stop", "", 3)], Some(3), true);
    assert_eq!(
        completion.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
    assert_eq!(
        harness.acp_state().await.unwrap()["modelSwitch"]["stageGuard"],
        "native_turn_unknown"
    );
    drop(lane);

    // No yield before the real Stop tries the free lane. It must refuse
    // without either canceling the queued selection or writing Escape.
    assert!(completion.try_lock_operator_input().is_some());
    let mut stop = Box::pin(harness.interrupt_active_turn());
    let refused = match futures::poll!(stop.as_mut()) {
        std::task::Poll::Ready(Err(error)) => error,
        other => panic!("Stop must refuse once the native boundary proves idle: {other:?}"),
    };
    drop(stop);
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&refused).is_some());
    let after = harness.acp_state().await.unwrap();
    assert_eq!(
        after["modelSwitch"]["requested"],
        ack["modelSwitch"]["requested"]
    );
    assert!(after["modelSwitch"]["notSent"].is_null());
    assert!(after["modelSwitch"]["sent"].is_null());
    assert!(terminal.writes.lock().unwrap().is_empty());
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_model_rechecks_revocation_without_native_guard_change() {
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    let permitted = Arc::new(AtomicBool::new(true));
    let check = {
        let permitted = permitted.clone();
        Arc::new(move || permitted.load(Ordering::SeqCst).then_some(()).ok_or("authority_revoked"))
    };
    crate::daemon::services::acp_session::MODEL_SWITCH_CHECK
        .scope(
            check,
            harness.acp_call(
                "_nexus/session/queue_model_switch",
                serde_json::json!({"sessionId":"s","modelId":"opus"}),
            ),
        )
        .await
        .unwrap();
    {
        let _lane = completion.lock_input().await;
        assert!(completion.before_model_sensitive_input(terminal.as_ref()).await.is_ok());
    }
    let waiting = harness.acp_state().await.unwrap();
    assert_eq!(waiting["modelSwitch"]["stageGuard"], "hook_tail_unobserved");
    permitted.store(false, Ordering::SeqCst);
    // No hook, terminal or binding transition wakes this queued request.
    tokio::time::timeout(Duration::from_secs(7), async {
        while harness.acp_state().await.unwrap()["modelSwitch"]["rejected"].is_null() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let after = harness.acp_state().await.unwrap();
    assert_eq!(after["modelSwitch"]["rejected"]["reason"], "authority_revoked");
    assert!(after["modelSwitch"]["sent"].is_null());
    assert!(terminal.writes.lock().unwrap().is_empty());
    assert!(completion.model_switch_quiet());
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_model_switch_needs_bound_root_without_requiring_a_response() {
    let completion = seeded_completion(None, None);
    let harness = ClaudeNativeHarness {
        input: Arc::new(ModelTerminal::default()),
        completion: completion.clone(),
    };
    let starting = harness.acp_state().await.unwrap();
    assert!(starting["nativeSessionId"].is_null());
    assert_eq!(starting["reason"], "awaiting_native_session");
    assert_eq!(starting["methods"], serde_json::json!([]));
    assert!(starting["modelCatalog"].is_null());
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    let ready = harness.acp_state().await.unwrap();
    assert_eq!(ready["nativeSessionId"], "native");
    assert_eq!(ready["modelCatalog"]["source"], "claude.cli.initialize");
    assert_eq!(
        ready["methods"],
        serde_json::json!([nexus_contracts::headed_models::QUEUE_MODEL_SWITCH])
    );
}

#[path = "deferred_authority.rs"]
mod deferred_authority;

#[tokio::test(start_paused = true)]
async fn claude_headed_model_switch_waits_for_unread_native_activity() {
    let hook_dir = tempfile::tempdir().unwrap();
    let hook_path = hook_dir.path().join("hooks.jsonl");
    let completion = seeded_completion(Some("native".into()), Some(hook_path.clone()));
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    std::fs::write(&hook_path, [0]).unwrap();
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    std::fs::write(&hook_path, [0, 0]).unwrap();
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    {
        let _lane = completion.lock_input().await;
        assert!(
            completion
                .before_model_sensitive_input(terminal.as_ref())
                .await
                .is_ok(),
            "queued switch waiting on unproved hook tail must not hold bus delivery"
        );
    }
    let waiting = harness.acp_state().await.unwrap();
    assert_eq!(waiting["modelSwitch"]["reason"], "waiting_for_native_proof");
    assert_eq!(waiting["modelSwitch"]["stageGuard"], "hook_tail_changed");
    // Advance under the 8s unproved-stage wait limit, then observe the real turn.
    tokio::time::advance(Duration::from_secs(7)).await;
    {
        let _lane = completion.lock_input().await;
        assert!(
            completion
                .before_model_sensitive_input(terminal.as_ref())
                .await
                .is_ok(),
            "queued switch waiting on unproved hook tail must not hold bus delivery"
        );
    }
    let waiting = harness.acp_state().await.unwrap();
    assert!(waiting["modelSwitch"]["notSent"].is_null());
    assert!(waiting["modelSwitch"]["rejected"].is_null());
    assert!(terminal.writes.lock().unwrap().is_empty());
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "held", 2)], Some(2), true);
    {
        let _lane = completion.lock_input().await;
        assert!(
            completion
                .before_model_sensitive_input(terminal.as_ref())
                .await
                .is_ok(),
            "queued switch during an open turn must allow mid-turn bus delivery"
        );
    }
    tokio::time::advance(Duration::from_secs(9)).await;
    let open = harness.acp_state().await.unwrap();
    assert_eq!(open["modelSwitch"]["reason"], "waiting_for_turn");
    assert_eq!(open["modelSwitch"]["stageGuard"], "native_turn_open");
    assert!(open["modelSwitch"]["notSent"].is_null());
    assert!(terminal.writes.lock().unwrap().is_empty());
    std::fs::write(&hook_path, [0, 0, 0]).unwrap();
    completion.observe_hooks(&[native_hook("Stop", "", 3)], Some(3), true);
    tokio::time::timeout(Duration::from_secs(2), async {
        while harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_null() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(*terminal.writes.lock().unwrap(), ["/model opus", "\r"]);
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_model_switch_reports_unsent_at_idle_without_holding_prompts() {
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    *terminal.draft.lock().unwrap() = "operator draft".into();
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    let initial = harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"sonnet"}),
        )
        .await
        .unwrap();
    let requested = &initial["modelSwitch"]["requested"];
    let not_sent = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let facts = &harness.acp_state().await.unwrap()["modelSwitch"];
            assert!(facts["sent"].is_null());
            assert!(facts["rejected"].is_null());
            if facts["notSent"].is_object() {
                break facts["notSent"].clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(not_sent["bindingId"], requested["bindingId"]);
    assert_eq!(not_sent["requestId"], requested["requestId"]);
    assert_eq!(not_sent["reason"], "model_command_not_sent");
    assert_eq!(not_sent["stageGuard"], "composer_not_writable");
    assert!(terminal.writes.lock().unwrap().is_empty());
    assert_eq!(*terminal.draft.lock().unwrap(), "operator draft");
    assert!(completion.model_switch_quiet());
}

#[tokio::test]
async fn claude_headed_statusline_reported_active_effort_and_effort_only_switch() {
    use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
    use nexus_harness_claude::native::statusline_capture::StatuslineSnapshot;

    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    completion.observe_statusline(Some(&StatuslineSnapshot {
        observed_at: 1000,
        payload: serde_json::json!({
            "session_id": "native",
            "model": {"id": "claude-opus-4-6", "display_name": "Opus 4.6"},
            "effort": {"level": "medium"}
        }),
    }));
    let state = harness.acp_state().await.unwrap();
    assert_eq!(state["reportedActive"]["kind"], "configured");
    assert_eq!(state["reportedActive"]["modelId"], "claude-opus-4-6");
    assert_eq!(state["reportedActive"]["effort"], "medium");
    assert_eq!(state["reportedActive"]["choiceId"], "opus");
    assert_eq!(state["reportedActive"]["source"], "claude.statusline");
    assert_eq!(state["reportedActive"]["observedAt"], 1000);
    assert_eq!(state["reportedActive"]["nativeSessionId"], "native");

    // Effort-only switch on already-active opus: skips /model and writes only /effort xhigh!
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId": "s", "modelId": "opus", "effort": "xhigh"}),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_null() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/effort xhigh", "\r"]
    );
    *terminal.draft.lock().unwrap() = String::new();
    let fresh_ts = nexus_common::now() + 5000;
    completion.observe_statusline(Some(&StatuslineSnapshot {
        observed_at: fresh_ts,
        payload: serde_json::json!({
            "session_id": "native",
            "model": {"id": "claude-opus-4-6", "display_name": "Opus 4.6"},
            "effort": {"level": "xhigh"}
        }),
    }));
    let after = harness.acp_state().await.unwrap();
    assert_eq!(after["modelSwitch"]["confirmed"]["modelId"], "claude-opus-4-6");
    assert_eq!(after["modelSwitch"]["confirmed"]["effort"], "xhigh");
    assert_eq!(after["modelSwitch"]["confirmed"]["source"], "claude.statusline");
    assert_eq!(after["reportedActive"]["effort"], "xhigh");

    // Switching to a model snapshot without effort clears reportedActive.effort (strict same-snapshot).
    completion.observe_statusline(Some(&StatuslineSnapshot {
        observed_at: fresh_ts + 1000,
        payload: serde_json::json!({
            "session_id": "native",
            "model": {"id": "claude-haiku-4-5-20251001", "display_name": "Haiku 4.5"}
        }),
    }));
    let haiku_state = harness.acp_state().await.unwrap();
    assert_eq!(haiku_state["reportedActive"]["modelId"], "claude-haiku-4-5-20251001");
    assert_eq!(haiku_state["reportedActive"]["choiceId"], "haiku");
    assert!(haiku_state["reportedActive"].get("effort").is_none());

    // Combined model + effort switch from haiku -> sonnet + high: /model sonnet -> confirm -> /effort high -> confirm.
    terminal.writes.lock().unwrap().clear();
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId": "s", "modelId": "sonnet", "effort": "high"}),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while terminal.writes.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model sonnet", "\r"]
    );
    *terminal.draft.lock().unwrap() = String::new();
    completion.observe_hooks(&[switch_hook("native", "sonnet", 2)], Some(2), true);
    tokio::time::timeout(Duration::from_secs(2), async {
        while terminal.writes.lock().unwrap().len() < 4 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.writes.lock().unwrap().as_slice(),
        ["/model sonnet", "\r", "/effort high", "\r"]
    );
    *terminal.draft.lock().unwrap() = String::new();
    completion.observe_statusline(Some(&StatuslineSnapshot {
        observed_at: fresh_ts + 10_000,
        payload: serde_json::json!({
            "session_id": "native",
            "model": {"id": "claude-sonnet-4-6", "display_name": "Sonnet 4.6"},
            "effort": {"level": "high"}
        }),
    }));
    let final_state = harness.acp_state().await.unwrap();
    assert_eq!(final_state["modelSwitch"]["confirmed"]["requestedModelId"], "sonnet");
    assert_eq!(final_state["modelSwitch"]["confirmed"]["effort"], "high");
    assert_eq!(final_state["reportedActive"]["choiceId"], "sonnet");
    assert_eq!(final_state["reportedActive"]["effort"], "high");
    completion.invalidate();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_headed_model_catalog_retries_after_backoff_and_serializes_concurrent_probes() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let count_path = dir.path().join("probe-count.txt");
    let mode_path = dir.path().join("probe-mode.txt");
    let fake_cli = dir.path().join("fake-claude");
    let ok_response = serde_json::json!({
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
                        "supportedEffortLevels": ["low", "medium", "high"]
                    }
                ]
            }
        }
    })
    .to_string();
    let script = format!(
        "#!/usr/bin/env sh\n\
         echo x >> '{}'\n\
         mode=$(cat '{}' 2>/dev/null || echo fail)\n\
         if [ \"$mode\" != \"ok\" ]; then\n\
           exit 1\n\
         fi\n\
         IFS= read -r _line\n\
         printf '%s\\n' '{}'\n",
        count_path.display(),
        mode_path.display(),
        ok_response.replace('\'', "'\"'\"'"),
    );
    std::fs::write(&fake_cli, script).unwrap();
    std::fs::set_permissions(&fake_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(&mode_path, "fail").unwrap();

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.set_probe_context(
        nexus_harness_claude::native::model_catalog::ClaudeProbeContext {
            cwd: Some(dir.path().to_path_buf()),
            env: vec![(
                "NEXUS_CLAUDE_BIN".into(),
                fake_cli.to_string_lossy().into_owned(),
            )],
        },
    );
    completion.set_model_catalog_retry_backoff(
        Duration::from_millis(120),
        Duration::from_millis(480),
    );
    let probe_count = || {
        std::fs::read_to_string(&count_path)
            .map(|s| s.lines().count())
            .unwrap_or(0)
    };

    // 1. Initial failure does not poison the binding forever, and suppresses immediate callers
    //    during the backoff window.
    assert!(completion.discover_model_catalog().await.is_none());
    assert_eq!(probe_count(), 1);
    let (a, b, c, d) = tokio::join!(
        completion.discover_model_catalog(),
        completion.discover_model_catalog(),
        completion.discover_model_catalog(),
        completion.discover_model_catalog(),
    );
    assert!(a.is_none() && b.is_none() && c.is_none() && d.is_none());
    assert_eq!(probe_count(), 1);

    // 2. Once the first 120ms backoff elapses, a retry runs; a second failure doubles backoff to 240ms.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(completion.discover_model_catalog().await.is_none());
    assert_eq!(probe_count(), 2);

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(completion.discover_model_catalog().await.is_none());
    assert_eq!(
        probe_count(),
        2,
        "exponential backoff (240ms) must suppress probe at 50ms"
    );

    // 3. After the 240ms backoff elapses, 4 concurrent callers serialize into ONE probe and cache success.
    tokio::time::sleep(Duration::from_millis(220)).await;
    std::fs::write(&mode_path, "ok").unwrap();
    let (r1, r2, r3, r4) = tokio::join!(
        completion.discover_model_catalog(),
        completion.discover_model_catalog(),
        completion.discover_model_catalog(),
        completion.discover_model_catalog(),
    );
    assert!(r1.is_some() && r2.is_some() && r3.is_some() && r4.is_some());
    assert_eq!(
        probe_count(),
        3,
        "concurrent callers must serialize to a single probe"
    );

    // 4. Subsequent failure in the CLI does not evict the cached catalog.
    std::fs::write(&mode_path, "fail").unwrap();
    let cached = completion.discover_model_catalog().await;
    assert!(cached.is_some());
    assert_eq!(probe_count(), 3);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_headed_slash_confirmation_fences_external_mux_input_with_held_notice_pump() {
    let dir = tempfile::tempdir().unwrap();
    let sid = format!("s_slash_fence_{}", std::process::id());
    let sock = nexus_mux::mux_socket_path(dir.path(), &sid);
    let token = "tok-slash-fence".to_owned();
    let capture = dir.path().join("pty_input_capture.txt");

    let dialog = concat!(
        "\\033[2J\\033[H",
        "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\\r\\n",
        "  Switch model?\\r\\n",
        "  Your next response will be slower and use more tokens\\r\\n\\r\\n",
        "  This conversation is cached for the current model. Switching to Opus 4.6\\r\\n",
        "  means the full history gets re-read.\\r\\n\\r\\n",
        "  ❯ 1. Yes, switch to Opus 4.6\\r\\n",
        "    2. No, go back\\r\\n\\r\\n",
        "  Enter to confirm · Esc to cancel\\r\\n",
    );
    let mut cfg =
        nexus_mux::MuxHostConfig::new(&sid, dir.path(), &sock, &token, "/bin/sh");
    cfg.args = vec![
        "-c".into(),
        format!(
            "printf '{dialog}'; stty raw -echo; exec cat > '{}'",
            capture.display()
        ),
    ];
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(dir.path().to_path_buf());

    let hooks = nexus_mux::host::MuxHostTestHooks {
        subscriber_queue_cap: Some(64),
        pause_daemon_writer: None,
        daemon_queue_full_notify: None,
    };
    let (pump_pause_tx, pump_pause_rx) = tokio::sync::watch::channel(false);
    let harness = nexus_pty::MuxHarness::spawn_in_process_with_pump_pause_for_test(
        cfg,
        hooks,
        Some(pump_pause_rx),
    )
    .await
    .expect("spawn in-process mux host");
    let model = nexus_pty::ScreenModelBackend::wrap(Arc::new(harness.clone()));
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !(model.input_screen_available()
        && model
            .contents_for_input()
            .is_some_and(|s| s.contains("Enter to confirm · Esc to cancel")))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for coherent Switch model? dialog"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let completion = seeded_completion(Some("native".into()), None);
    let raw_input = ClaudeRawPtyInput {
        input: Arc::new(harness.clone()),
        terminal: model.clone(),
        completion,
    };
    let hints = seeded_claude_catalog()
        .find("default")
        .unwrap()
        .confirmation_hints();

    // 1. Negative control (held notice pump): pause daemon event pump and advance mux-host
    //    viewer input from an external Driver client. Local mirror still sees mux_viewer_seq == 0.
    pump_pause_tx.send_replace(true);
    tokio::task::yield_now().await;
    let (driver, _, _, _driver_ev) =
        nexus_mux::MuxClient::connect(&sock, &token, nexus_mux::ClientRole::Driver)
            .await
            .expect("connect external driver");
    driver.send_input(b"DRIVER_KEY".to_vec()).await.unwrap();
    let driver_deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !std::fs::read(&capture)
        .map(|b| b == b"DRIVER_KEY")
        .unwrap_or(false)
    {
        assert!(
            std::time::Instant::now() < driver_deadline,
            "timed out waiting for external driver bytes in PTY"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(model.human_input_snapshot().mux_viewer_seq, 0);
    assert!(harness.is_coherent());

    let err = raw_input
        .checked_slash_command_step_with_hints(
            "/model default",
            &hints,
            nexus_pty::SlashCommandStep::Confirm,
            &mut || Ok(()),
        )
        .await
        .unwrap_err();
    assert!(
        err.contains("human input interrupted") && err.contains("expected mux_viewer_seq=0, current=1"),
        "expected strict mux_viewer_seq fence rejection, got: {err}"
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        std::fs::read(&capture).unwrap(),
        b"DRIVER_KEY",
        "rejected slash confirmation must write ZERO bytes and never fall back to ordinary Input"
    );
    assert_eq!(model.human_input_snapshot().mux_viewer_seq, 1);

    // 2. Uncontested positive control: resume pump, then confirm at the updated watermark.
    pump_pause_tx.send_replace(false);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(model.human_input_snapshot().mux_viewer_seq, 1);
    let confirmed = raw_input
        .checked_slash_command_step_with_hints(
            "/model default",
            &hints,
            nexus_pty::SlashCommandStep::Confirm,
            &mut || Ok(()),
        )
        .await
        .expect("uncontested slash confirmation must succeed");
    assert!(confirmed);
    let confirm_deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !std::fs::read(&capture)
        .map(|b| b == b"DRIVER_KEY\r")
        .unwrap_or(false)
    {
        assert!(
            std::time::Instant::now() < confirm_deadline,
            "timed out waiting for uncontested confirmation CR byte in PTY"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    drop(driver);
    drop(raw_input);
    drop(model);
    harness.kill().unwrap();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_queued_model_switch_during_open_turn_allows_mid_turn_delivery_and_runs_at_idle()
{
    let hook_dir = tempfile::tempdir().unwrap();
    let hook_path = hook_dir.path().join("hooks.jsonl");
    std::fs::write(&hook_path, [0]).unwrap();
    let completion = seeded_completion(Some("native".into()), Some(hook_path.clone()));
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };

    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    std::fs::write(&hook_path, [0, 0]).unwrap();
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "active work", 2)],
        Some(2),
        true,
    );
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId": "s", "modelId": "opus"}),
        )
        .await
        .unwrap();

    // While the turn is open, a queued switch must NOT block bus/prompt delivery.
    {
        let _lane = completion.lock_input().await;
        assert!(
            completion
                .before_model_sensitive_input(terminal.as_ref())
                .await
                .is_ok(),
            "queued switch during an open turn must allow mid-turn bus delivery"
        );
    }
    assert!(terminal.writes.lock().unwrap().is_empty());

    // Once the turn finishes (`Stop`), the queued switch stages and submits at idle.
    std::fs::write(&hook_path, [0, 0, 0]).unwrap();
    completion.observe_hooks(&[native_hook("Stop", "", 3)], Some(3), true);
    tokio::time::timeout(Duration::from_secs(2), async {
        while harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_null() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("queued model switch must stage and submit at the next idle boundary");
    assert_eq!(*terminal.writes.lock().unwrap(), ["/model opus", "\r"]);
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_incomplete_hook_read_unknown_clears_on_next_complete_read() {
    let completion = seeded_completion(Some("native".into()), None);
    completion.observe_hooks(
        &[
            native_hook("SessionStart", "", 1),
            native_hook("UserPromptSubmit", "work", 2),
            native_hook("Stop", "", 3),
        ],
        Some(3),
        true,
    );
    assert_eq!(
        completion.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );

    // A partial hook read marks state unknown.
    completion.observe_hooks(&[], Some(4), false);
    assert_eq!(
        completion.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );

    // The next complete read (e.g. a live subagent hook record completing) must clear
    // transient `unknown` when no turn is open and nothing is ambiguous.
    completion.observe_hooks(&[native_hook("SubagentStart", "", 5)], Some(5), true);
    assert_eq!(
        completion.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_compact_releases_input_lane_after_hold_timeout_and_allows_delivery() {
    struct HangingCompactInput {
        delivered: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait]
    impl HarnessInput for HangingCompactInput {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.delivered.lock().unwrap().push(text.to_owned());
            Err("input reached".into())
        }
        async fn compact(&self) -> Result<(), String> {
            std::future::pending::<Result<(), String>>().await
        }
    }

    let delivered = Arc::new(Mutex::new(Vec::new()));
    let completion = seeded_completion(Some("native".into()), None);
    let harness = ClaudeNativeHarness {
        input: Arc::new(HangingCompactInput {
            delivered: delivered.clone(),
        }),
        completion: completion.clone(),
    };

    // `/compact` must time out at HOLD_TIMEOUT (8s), release the input lane, and report a
    // visible not-executed error instead of wedging subsequent bus delivery.
    let err = harness
        .compact()
        .await
        .expect_err("hung /compact must expire at HOLD_TIMEOUT (8s)");
    assert!(
        err.contains("compact_not_executed"),
        "expected visible compact_not_executed error, got: {err}"
    );

    // Subsequent bus delivery must reach the harness input immediately with zero lingering hold.
    assert_eq!(
        harness
            .send_turn("bus message after compact timeout")
            .await
            .unwrap_err(),
        "input reached"
    );
    assert_eq!(
        delivered.lock().unwrap().as_slice(),
        ["bus message after compact timeout"]
    );
    completion.invalidate();
}

#[tokio::test]
async fn adopted_idle_claude_session_stages_and_confirms_model_switch_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let hook_log = dir.path().join("hooks.jsonl");
    let history = concat!(
        r#"{"event":"UserPromptSubmit","payload":{"session_id":"root","prompt_id":"p1","prompt":"hi"}}"#,
        "\n",
        r#"{"event":"Stop","payload":{"session_id":"root","prompt_id":"p1","stop_hook_active":false}}"#,
        "\n",
    );
    std::fs::write(&hook_log, history).unwrap();
    let len = history.len() as u64;

    let completion = Arc::new(ClaudeTurnCompletion::for_adoption(Some(hook_log.clone())));
    completion.attach_resume_identity(Some("root".to_owned()));
    completion.seed_adopted_idle(&hook_log);
    completion.observe_hooks(&[], Some(len), true);
    completion.seed_model_catalog(Some(seeded_claude_catalog()));

    let input = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: input.clone(),
        completion: completion.clone(),
    };

    let queued = harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({ "sessionId": "s", "modelId": "opus" }),
        )
        .await
        .expect("queue_model_switch should succeed on adopted idle session");
    assert_eq!(queued["modelSwitch"]["requested"]["modelId"], "opus");

    // Dispatch must stage immediately without stalling on `native_turn_unknown`.
    let keep_waiting = completion.dispatch_model(input.as_ref()).await;
    assert!(!keep_waiting, "adopted idle session should stage immediately");
    assert!(
        input
            .writes
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.contains("/model opus")),
        "expected /model opus to be staged, got {:?}",
        *input.writes.lock().unwrap()
    );

    // Native PostModelSwitch confirms the switch cleanly.
    completion.observe_hooks(&[switch_hook("root", "opus", len + 1)], Some(len + 1), true);
    let state = harness.acp_state().await.unwrap();
    assert_eq!(state["modelSwitch"]["confirmed"]["modelId"], "opaque-native-model");
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn adopted_claude_session_with_inconclusive_hook_log_stays_turn_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let hook_log = dir.path().join("hooks.jsonl");
    // Two overlapping unmatched starts -> truly inconclusive after restart.
    let history = concat!(
        r#"{"event":"UserPromptSubmit","payload":{"session_id":"root","prompt_id":"p1","prompt":"first"}}"#,
        "\n",
        r#"{"event":"UserPromptSubmit","payload":{"session_id":"root","prompt_id":"p2","prompt":"second"}}"#,
        "\n",
    );
    std::fs::write(&hook_log, history).unwrap();
    let len = history.len() as u64;

    let completion = Arc::new(ClaudeTurnCompletion::for_adoption(Some(hook_log.clone())));
    completion.attach_resume_identity(Some("root".to_owned()));
    completion.seed_adopted_idle(&hook_log);
    completion.observe_hooks(&[], Some(len), true);
    completion.seed_model_catalog(Some(seeded_claude_catalog()));

    let input = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: input.clone(),
        completion: completion.clone(),
    };
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({ "sessionId": "s", "modelId": "opus" }),
        )
        .await
        .unwrap();

    // First dispatch waits on `native_turn_unknown`.
    assert!(completion.dispatch_model(input.as_ref()).await);
    assert!(input.writes.lock().unwrap().is_empty());

    // After 8s hold timeout, drops cleanly with `notSent.stageGuard == "native_turn_unknown"`.
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(!completion.dispatch_model(input.as_ref()).await);
    let state = harness.acp_state().await.unwrap();
    assert_eq!(
        state["modelSwitch"]["notSent"]["stageGuard"].as_str(),
        Some("native_turn_unknown")
    );
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn adopted_claude_session_with_single_open_turn_holds_as_turn_open() {
    let dir = tempfile::tempdir().unwrap();
    let hook_log = dir.path().join("hooks.jsonl");
    let history = concat!(
        r#"{"event":"UserPromptSubmit","payload":{"session_id":"root","prompt_id":"p1","prompt":"still running"}}"#,
        "\n",
    );
    std::fs::write(&hook_log, history).unwrap();
    let len = history.len() as u64;

    let completion = Arc::new(ClaudeTurnCompletion::for_adoption(Some(hook_log.clone())));
    completion.attach_resume_identity(Some("root".to_owned()));
    completion.seed_adopted_idle(&hook_log);
    completion.observe_hooks(&[], Some(len), true);
    completion.seed_model_catalog(Some(seeded_claude_catalog()));

    let input = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: input.clone(),
        completion: completion.clone(),
    };
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({ "sessionId": "s", "modelId": "opus" }),
        )
        .await
        .unwrap();

    // Single unambiguous open turn is reconstructed as NativeOpen -> holds on `native_turn_open`
    // (`waiting_for_turn`) instead of timing out as `native_turn_unknown`.
    assert!(completion.dispatch_model(input.as_ref()).await);
    assert!(input.writes.lock().unwrap().is_empty());

    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(completion.dispatch_model(input.as_ref()).await);
    let state = harness.acp_state().await.unwrap();
    assert_eq!(state["modelSwitch"]["reason"].as_str(), Some("waiting_for_turn"));
    assert_eq!(state["modelSwitch"]["stageGuard"].as_str(), Some("native_turn_open"));
    assert!(state["modelSwitch"]["notSent"].is_null());
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_stop_proves_native_idle_falls_back_to_escape_and_fails_only_if_still_running() {
    struct CountingInterruptInput {
        interrupts: Arc<AtomicUsize>,
        on_interrupt: Arc<dyn Fn(usize) + Send + Sync>,
    }
    #[async_trait]
    impl HarnessInput for CountingInterruptInput {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            let count = self.interrupts.fetch_add(1, Ordering::SeqCst) + 1;
            (self.on_interrupt)(count);
            Ok(())
        }
    }

    fn hook_with_id(kind: &str, prompt_id: &str, offset: u64) -> ClaudeHookRecord {
        parse_hook_record(
            &serde_json::json!({
                "event": kind,
                "session_id": "native",
                "prompt_id": prompt_id,
                "prompt": "turn"
            }),
            offset,
        )
    }

    // 1. Already verified idle: returns AlreadyIdle with zero Escape presses.
    let interrupts = Arc::new(AtomicUsize::new(0));
    let completion = seeded_completion(Some("native".into()), None);
    completion.observe_hooks(&[hook_with_id("UserPromptSubmit", "turn-a", 1)], Some(1), true);
    completion.observe_hooks(&[hook_with_id("Stop", "turn-a", 2)], Some(2), true);
    let harness = ClaudeNativeHarness {
        input: Arc::new(CountingInterruptInput {
            interrupts: interrupts.clone(),
            on_interrupt: Arc::new(|_| {}),
        }),
        completion: completion.clone(),
    };
    assert_eq!(
        harness.stop_active_turn_with_outcome(false).await.unwrap(),
        nexus_pty::HeadedStopOutcome::AlreadyIdle
    );
    assert_eq!(interrupts.load(Ordering::SeqCst), 0);

    // 2. Active turn settles on Claude's Stop hook after first Escape: Stopped with 1 Escape.
    let completion_hook = completion.clone();
    completion.observe_hooks(&[hook_with_id("UserPromptSubmit", "turn-b", 3)], Some(3), true);
    let harness_settles_first = ClaudeNativeHarness {
        input: Arc::new(CountingInterruptInput {
            interrupts: interrupts.clone(),
            on_interrupt: Arc::new(move |n| {
                if n == 1 {
                    completion_hook.observe_hooks(
                        &[hook_with_id("Stop", "turn-b", 4)],
                        Some(4),
                        true,
                    );
                }
            }),
        }),
        completion: completion.clone(),
    };
    assert_eq!(
        harness_settles_first
            .stop_active_turn_with_outcome(false)
            .await
            .unwrap(),
        nexus_pty::HeadedStopOutcome::Stopped {
            evidence: "native-turn-ended".into(),
        }
    );
    assert_eq!(interrupts.load(Ordering::SeqCst), 1);

    // 3. Active turn gives no sign after first Escape -> adapter sends fallback Escape inside
    //    adapter -> turn settles on 2nd Escape: Stopped(fallback-interrupt-key) with 2 Escapes.
    interrupts.store(0, Ordering::SeqCst);
    let completion_fallback = completion.clone();
    completion.observe_hooks(&[hook_with_id("UserPromptSubmit", "turn-c", 5)], Some(5), true);
    let harness_fallback = ClaudeNativeHarness {
        input: Arc::new(CountingInterruptInput {
            interrupts: interrupts.clone(),
            on_interrupt: Arc::new(move |n| {
                if n == 2 {
                    completion_fallback.observe_hooks(
                        &[hook_with_id("Stop", "turn-c", 6)],
                        Some(6),
                        true,
                    );
                }
            }),
        }),
        completion: completion.clone(),
    };
    assert_eq!(
        harness_fallback
            .stop_active_turn_with_outcome(false)
            .await
            .unwrap(),
        nexus_pty::HeadedStopOutcome::Stopped {
            evidence: "fallback-interrupt-key".into(),
        }
    );
    assert_eq!(interrupts.load(Ordering::SeqCst), 2);

    // 4. Active turn genuinely keeps running past both windows -> fails with stop_failed.
    interrupts.store(0, Ordering::SeqCst);
    completion.observe_hooks(&[hook_with_id("UserPromptSubmit", "turn-d", 7)], Some(7), true);
    let harness_stuck = ClaudeNativeHarness {
        input: Arc::new(CountingInterruptInput {
            interrupts: interrupts.clone(),
            on_interrupt: Arc::new(|_| {}),
        }),
        completion: completion.clone(),
    };
    let err = harness_stuck
        .stop_active_turn_with_outcome(false)
        .await
        .expect_err("continuing Claude turn must fail with stop_failed");
    assert!(err.contains("stop_failed"), "unexpected error: {err}");
    assert_eq!(interrupts.load(Ordering::SeqCst), 2);
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_stop_fallback_rechecks_binding_and_model_switch_guards() {
    struct GuardCheckInterruptInput {
        interrupts: Arc<AtomicUsize>,
        on_interrupt: Arc<dyn Fn(usize) + Send + Sync>,
    }
    #[async_trait]
    impl HarnessInput for GuardCheckInterruptInput {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            let n = self.interrupts.fetch_add(1, Ordering::SeqCst) + 1;
            (self.on_interrupt)(n);
            Ok(())
        }
    }

    // 1. If the binding is invalidated after the first Escape, stop returns an error and never
    //    sends a fallback Escape into a retired binding.
    let completion = seeded_completion(Some("native".into()), None);
    let interrupts = Arc::new(AtomicUsize::new(0));
    completion.observe_hooks(
        &[parse_hook_record(
            &serde_json::json!({
                "event": "UserPromptSubmit",
                "session_id": "native",
                "prompt_id": "turn-guard",
                "prompt": "active"
            }),
            1,
        )],
        Some(1),
        true,
    );
    let completion_cb = completion.clone();
    let harness = ClaudeNativeHarness {
        input: Arc::new(GuardCheckInterruptInput {
            interrupts: interrupts.clone(),
            on_interrupt: Arc::new(move |n| {
                if n == 1 {
                    completion_cb.invalidate();
                }
            }),
        }),
        completion: completion.clone(),
    };
    let err = harness
        .stop_active_turn_with_outcome(false)
        .await
        .expect_err("stop must fail if binding is invalidated before fallback");
    assert!(
        err.contains("native binding was replaced"),
        "unexpected invalidation error: {err}"
    );
    assert_eq!(
        interrupts.load(Ordering::SeqCst),
        1,
        "fallback Escape must not fire on an invalidated binding"
    );

    // 2. The guarded interrupt path used by both primary and fallback presses refuses to send
    //    Escape when a model switch is already staged/confirming.
    let completion2 = seeded_completion(Some("native".into()), None);
    let terminal2 = Arc::new(ModelTerminal::default());
    let harness2 = ClaudeNativeHarness {
        input: terminal2.clone(),
        completion: completion2.clone(),
    };
    completion2.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    harness2
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    assert!(!completion2.dispatch_model(terminal2.as_ref()).await);
    assert!(!completion2.model_switch_quiet());
    let err2 = harness2
        .interrupt_active_turn_inner(false)
        .await
        .expect_err("guarded interrupt path must refuse while model switch is staged");
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err2).is_some(),
        "expected pre-entry deferral from guarded interrupt path, got: {err2}"
    );
    completion2.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_compact_with_note_proves_hook_refusal_or_unknown_without_hanging() {
    struct CompactInput {
        notes: Arc<Mutex<Vec<Option<String>>>>,
        on_compact: Arc<dyn Fn(usize) + Send + Sync>,
        calls: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl HarnessInput for CompactInput {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        async fn compact_with_instructions(
            &self,
            instructions: Option<&str>,
        ) -> Result<nexus_pty::HeadedCompactOutcome, String> {
            self.notes
                .lock()
                .unwrap()
                .push(instructions.map(str::to_owned));
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            (self.on_compact)(n);
            Ok(nexus_pty::HeadedCompactOutcome::Started {
                evidence: "command-sent".into(),
            })
        }
    }

    let completion = seeded_completion(Some("native".into()), None);
    let notes = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let completion_cb = completion.clone();
    let harness = ClaudeNativeHarness {
        input: Arc::new(CompactInput {
            notes: notes.clone(),
            calls: calls.clone(),
            on_compact: Arc::new(move |n| match n {
                1 => {
                    let rec = parse_hook_record(
                        &serde_json::json!({
                            "event": "PreCompact",
                            "session_id": "native",
                            "trigger": "manual"
                        }),
                        10,
                    );
                    completion_cb.observe_hooks(&[rec], Some(10), true);
                }
                2 => {
                    completion_cb.observe_local_command_output(
                        "native",
                        "Not enough messages to compact.",
                        Some(20),
                        Some(20),
                    );
                }
                _ => {
                    // No hook or transcript sign arrives (tests bounded unknown outcome).
                }
            }),
        }),
        completion: completion.clone(),
    };

    // 1. PreCompact hook wakes immediately and reports Started with note forwarded.
    assert_eq!(
        harness
            .compact_with_instructions(Some("preserve auth notes"))
            .await
            .unwrap(),
        nexus_pty::HeadedCompactOutcome::Started {
            evidence: "pre-compact-hook".into(),
        }
    );

    // 2. Claude local_command refusal wakes immediately and fails with Claude's reason.
    let err = harness
        .compact_with_instructions(None)
        .await
        .expect_err("Claude compact refusal must fail with reason");
    assert!(
        err.contains("Not enough messages to compact"),
        "unexpected refusal error: {err}"
    );

    // 3. When no Claude hook or refusal ever arrives, ends as "unknown, no sign from Claude",
    //    never hanging and never reporting failed.
    assert_eq!(
        harness.compact_with_instructions(Some("focus")).await.unwrap(),
        nexus_pty::HeadedCompactOutcome::Unknown {
            reason: "unknown, no sign from Claude".into(),
        }
    );
    assert_eq!(
        *notes.lock().unwrap(),
        vec![Some("preserve auth notes".into()), None, Some("focus".into())]
    );
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_model_switch_holds_operator_prompt_not_bus_and_reports_failure_clearly() {
    let completion = seeded_completion(Some("native".into()), None);
    let input = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: input.clone(),
        completion: completion.clone(),
    };

    // Start an open foreground turn, then queue a model switch (stays QUEUED waiting for idle).
    completion.observe_hooks(
        &[parse_hook_record(
            &serde_json::json!({
                "event": "UserPromptSubmit",
                "session_id": "native",
                "prompt_id": "turn-open-1",
                "prompt": "busy"
            }),
            1,
        )],
        Some(1),
        true,
    );
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({ "sessionId": "s", "modelId": "opus" }),
        )
        .await
        .unwrap();

    // Bus message from another agent passes a waiting switch cleanly.
    completion
        .before_model_sensitive_input_for(
            input.as_ref(),
            crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Bus,
        )
        .await
        .expect("bus message must pass a waiting switch mid-turn");

    // Operator's own next message must NOT silently run on the old model while switch waits.
    let deferred = completion
        .before_model_sensitive_input_for(
            input.as_ref(),
            crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Operator,
        )
        .await
        .expect_err("operator prompt must hold behind waiting model switch");
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&deferred).is_some(),
        "expected pre-entry deferral, got: {deferred}"
    );
    assert!(
        deferred.contains("old model"),
        "deferral should explain why message is held: {deferred}"
    );

    // When the turn ends and the staged switch times out without confirmation, the operator's
    // next message is told clearly once instead of silently running on the old model.
    completion.observe_hooks(
        &[parse_hook_record(
            &serde_json::json!({
                "event": "Stop",
                "session_id": "native",
                "prompt_id": "turn-open-1",
                "prompt": "busy"
            }),
            2,
        )],
        Some(2),
        true,
    );
    assert!(!completion.dispatch_model(input.as_ref()).await);
    assert!(harness.acp_state().await.unwrap()["modelSwitch"]["sent"].is_object());
    assert!(completion.expire_model_switch_at(std::time::Instant::now() + Duration::from_secs(9)));

    let failed = completion
        .before_model_sensitive_input_for(
            input.as_ref(),
            crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Operator,
        )
        .await
        .expect_err("operator must be told clearly when model switch failed");
    assert!(
        failed.contains("model switch to opus did not apply"),
        "expected clear switch failure notice, got: {failed}"
    );
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&failed).is_none(),
        "failure notice should surface directly to Lens, not loop silently as deferred"
    );

    // A follow-up operator message after acknowledging the notice is not permanently locked out.
    completion
        .before_model_sensitive_input_for(
            input.as_ref(),
            crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Operator,
        )
        .await
        .expect("subsequent operator message should proceed after one-shot failure notice");
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_acp_state_reports_checked_and_unchecked_harness_versions() {
    let completion = seeded_completion(Some("native".into()), None);
    let harness = ClaudeNativeHarness {
        input: Arc::new(ModelTerminal::default()),
        completion: completion.clone(),
    };

    // Checked version: reported with harnessVersionChecked=true and no warning.
    completion.record_launch_claude_version("2.1.357".into());
    let state = harness.acp_state().await.unwrap();
    assert_eq!(state["harnessVersion"].as_str(), Some("2.1.357"));
    assert_eq!(state["harnessVersionChecked"].as_bool(), Some(true));
    assert!(state["harnessVersionWarning"].is_null());

    // Unchecked future version: reported with harnessVersionChecked=false and clear warning,
    // while keeping methods available (no behavior hangs on it).
    let unchecked = seeded_completion(Some("native".into()), None);
    let unchecked_harness = ClaudeNativeHarness {
        input: Arc::new(ModelTerminal::default()),
        completion: unchecked.clone(),
    };
    unchecked.record_launch_claude_version("2.9.999".into());
    let state2 = unchecked_harness.acp_state().await.unwrap();
    assert_eq!(state2["harnessVersion"].as_str(), Some("2.9.999"));
    assert_eq!(state2["harnessVersionChecked"].as_bool(), Some(false));
    assert!(
        state2["harnessVersionWarning"]
            .as_str()
            .is_some_and(|w| w.contains("2.9.999") && w.contains("not been checked")),
        "expected unchecked version warning, got: {state2}"
    );
    assert!(state2["methods"]
        .as_array()
        .is_some_and(|m| m.iter().any(|v| v.as_str() == Some("_nexus/session/queue_model_switch"))));
    completion.invalidate();
    unchecked.invalidate();
}

/// Rows and repaints recorded from an idle Claude terminal: `❯` is followed by a no-break
/// space, and typing repaints only the text behind it.
struct RecordedClaudeTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writes: Mutex<Vec<String>>,
    /// Enter is answered with a confirmation dialog instead of an empty composer.
    asks: AtomicBool,
    /// Repaint typed text only once this is set, as a terminal under load does.
    paints: AtomicBool,
}

impl RecordedClaudeTerminal {
    const PLACEHOLDER: &str = "\x1b[37;3H\x1b[0;2mTry \"edit <filepath> to…\"\x1b[m\x1b[K\x1b[?25h";

    fn idle_screen() -> String {
        let rule = "─".repeat(120);
        format!(
            "\x1b[0m\x1b[H\x1b[2J\x1b[36;1H\x1b[0;38;2;136;136;136m{rule}\x1b[37;1H\x1b[0m❯\u{a0}\
             \x1b[38;1H\x1b[0;38;2;136;136;136m{rule}\x1b[39;1H\x1b[40;1H  \x1b[0;38;2;255;107;128m\
             ⏵⏵ bypass permissions on\x1b[0m \x1b[0;38;2;168;168;168m(shift+tab to cycle)\x1b[0m{}",
            Self::PLACEHOLDER
        )
    }

    fn open_dialog(&self) {
        let _ = self.output.send(
            "\x1b[H\x1b[2J  Switch model?\r\n  Your next response will be slower and use more \
             tokens\r\n\r\n  ❯ 1. Yes, switch to Sonnet 4.6\r\n    2. No, go back\r\n\r\n  \
             enter to confirm · esc to cancel"
                .into(),
        );
    }

    fn paint_typed(&self, text: &str) {
        let (command, argument) = text.split_once(' ').unwrap();
        let _ = self.output.send(
            format!("\x1b[37;3H\x1b[38;2;177;185;249m{command} \x1b[m{argument}\x1b[K\x1b[?25h")
                .into_bytes(),
        );
    }
}

impl nexus_pty::TerminalWriter for RecordedClaudeTerminal {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        let text = String::from_utf8_lossy(bytes).into_owned();
        if bytes == b"\r" && self.asks.load(Ordering::SeqCst) {
            // The test opens the dialog.
        } else if matches!(bytes, b"\r" | b"\x15") {
            let _ = self.output.send(Self::PLACEHOLDER.into());
        } else if self.paints.load(Ordering::SeqCst) {
            self.paint_typed(&text);
        }
        self.writes.lock().unwrap().push(text);
        Ok(())
    }
}

struct RecordedClaudeBackend(Arc<RecordedClaudeTerminal>);

impl TerminalBackend for RecordedClaudeBackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.0.output.subscribe(),
            writer: self.0.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 40))
    }
}

async fn recorded_claude() -> (
    Arc<RecordedClaudeTerminal>,
    Arc<ScreenModelBackend>,
    Arc<ClaudeTurnCompletion>,
    ClaudeNativeHarness,
) {
    let program = Arc::new(RecordedClaudeTerminal {
        output: tokio::sync::broadcast::channel(64).0,
        writes: Mutex::default(),
        asks: AtomicBool::new(false),
        paints: AtomicBool::new(true),
    });
    let terminal = ScreenModelBackend::wrap(Arc::new(RecordedClaudeBackend(program.clone())));
    program
        .output
        .send(RecordedClaudeTerminal::idle_screen().into_bytes())
        .unwrap();
    while !terminal.contents().contains("shift+tab to cycle") {
        tokio::task::yield_now().await;
    }
    let completion = seeded_completion(Some("native".into()), None);
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: Arc::new(LivenessProbeInput { alive: true }),
            terminal: terminal.clone(),
            completion: completion.clone(),
        }),
        completion: completion.clone(),
    };
    (program, terminal, completion, harness)
}

async fn switch_fact(harness: &ClaudeNativeHarness, fact: &str) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let switch = harness.acp_state().await.unwrap()["modelSwitch"].clone();
            if switch[fact].is_object() {
                return switch[fact].clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("model switch never reported {fact}"))
}

#[tokio::test]
async fn claude_headed_model_command_is_submitted_from_the_recorded_composer() {
    let (program, _terminal, completion, harness) = recorded_claude().await;
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"sonnet"}),
        )
        .await
        .unwrap();
    assert_eq!(switch_fact(&harness, "sent").await["modelId"], "sonnet");
    assert_eq!(*program.writes.lock().unwrap(), ["/model sonnet", "\r"]);
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_unsubmitted_model_command_leaves_an_empty_composer() {
    let (program, terminal, completion, harness) = recorded_claude().await;
    program.paints.store(false, Ordering::SeqCst);
    let queue = |alias| {
        harness.fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":alias}),
        )
    };
    queue("sonnet").await.unwrap();
    // The terminal shows the command only after the submit gave up.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    program.paint_typed("/model sonnet");
    let not_sent = switch_fact(&harness, "notSent").await;
    assert_eq!(not_sent["reason"], "model_command_not_sent");
    assert_eq!(*program.writes.lock().unwrap(), ["/model sonnet", "\x15"]);
    let failed = completion
        .before_model_sensitive_input_for(
            harness.input.as_ref(),
            crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Operator,
        )
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_not_sent(&failed)
            .is_some_and(|reason| reason.contains("model switch to sonnet did not apply")
                && reason.contains("the message was not sent")),
        "{failed}"
    );

    program.paints.store(true, Ordering::SeqCst);
    while !terminal.contents().contains("Try \"edit") {
        tokio::task::yield_now().await;
    }
    queue("opus").await.unwrap();
    assert_eq!(switch_fact(&harness, "sent").await["modelId"], "opus");
    completion.invalidate();
}

#[tokio::test]
async fn claude_headed_model_command_is_taken_back_and_sent_again_when_a_turn_opens_first() {
    let completion = seeded_completion(Some("native".into()), None);
    let terminal = Arc::new(ModelTerminal::default());
    let harness = ClaudeNativeHarness {
        input: terminal.clone(),
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("SessionStart", "", 1)], Some(1), true);
    harness
        .fixture_acp_call(
            "_nexus/session/queue_model_switch",
            serde_json::json!({"sessionId":"s","modelId":"opus"}),
        )
        .await
        .unwrap();
    let written = |expected: &'static [&'static str]| {
        let terminal = terminal.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(3), async {
                while terminal.writes.lock().unwrap().len() < expected.len() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(*terminal.writes.lock().unwrap(), expected);
        }
    };
    written(&["/model opus"]).await;
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "woken", 2)], Some(2), true);
    written(&["/model opus", "\x15"]).await;
    completion.observe_hooks(&[native_hook("Stop", "woken", 3)], Some(3), true);
    written(&["/model opus", "\x15", "/model opus", "\r"]).await;
    completion.invalidate();
}

#[tokio::test(start_paused = true)]
async fn claude_headed_model_change_waits_out_a_turn_that_a_bus_message_joined() {
    // Test the common same-prompt_id case first (~93% of real joined Claude turns),
    // then the distinct-prompt_id case.
    for same_prompt_id in [true, false] {
        let (program, terminal, completion, harness) = recorded_claude().await;
        let footer = |hint: &str| {
            let _ = program
                .output
                .send(format!("\x1b[40;48H{hint}\x1b[K\x1b[37;3H").into_bytes());
        };
        footer(" · esc to interrupt");
        while !terminal.contents().contains("esc to interrupt") {
            tokio::task::yield_now().await;
        }
        let hook_with_prompt = |kind: &str, prompt_id: &str, prompt: &str, offset: u64| {
            parse_hook_record(
                &serde_json::json!({
                    "event": kind,
                    "session_id": "native",
                    "prompt_id": prompt_id,
                    "prompt": prompt,
                }),
                offset,
            )
        };
        let first_hook = if same_prompt_id {
            native_hook("UserPromptSubmit", "work", 2)
        } else {
            hook_with_prompt("UserPromptSubmit", "work", "work", 2)
        };
        let second_hook = if same_prompt_id {
            native_hook("UserPromptSubmit", "bus", 3)
        } else {
            hook_with_prompt("UserPromptSubmit", "bus", "bus", 3)
        };
        completion.observe_hooks(&[first_hook], Some(2), true);
        harness
            .fixture_acp_call(
                "_nexus/session/queue_model_switch",
                serde_json::json!({"sessionId":"s","modelId":"sonnet"}),
            )
            .await
            .unwrap();
        completion.observe_hooks(&[second_hook], Some(3), true);
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_secs(8)).await;
            let switch = harness.acp_state().await.unwrap()["modelSwitch"].clone();
            assert_eq!(
                switch["reason"], "waiting_for_turn",
                "same_prompt_id={same_prompt_id}: {switch}"
            );
            assert!(
                switch["notSent"].is_null(),
                "same_prompt_id={same_prompt_id}: {switch}"
            );
        }
        assert!(program.writes.lock().unwrap().is_empty());

        // Same-prompt_id joined turns (~94% of real Claude sessions) stay on TurnOpen until Stop
        // (0 silent Stop losses across 330 real hooks.jsonl files; temporary footer redraws must
        // not abort a healthy joined turn). Distinct-prompt_id joined turns set state.ambiguous
        // and fall back to TurnAmbiguous -> notSent after 8s once the footer loses the hint.
        footer("");
        while terminal.contents().contains("esc to interrupt") {
            tokio::task::yield_now().await;
        }
        if same_prompt_id {
            tokio::time::sleep(Duration::from_secs(12)).await;
            let switch = harness.acp_state().await.unwrap()["modelSwitch"].clone();
            assert_eq!(switch["reason"], "waiting_for_turn", "{switch}");
            assert!(switch["notSent"].is_null(), "{switch}");
            assert!(program.writes.lock().unwrap().is_empty());
            completion.observe_hooks(&[native_hook("Stop", "bus", 4)], Some(4), true);
            assert_eq!(switch_fact(&harness, "sent").await["modelId"], "sonnet");
        } else {
            let not_sent = switch_fact(&harness, "notSent").await;
            assert_eq!(not_sent["stageGuard"], "native_turn_ambiguous");
        }
        completion.invalidate();
    }
}

#[tokio::test]
async fn claude_headed_model_dialog_is_confirmed_past_terminal_replies_but_not_keystrokes() {
    for keystroke in [false, true] {
        let (program, terminal, completion, harness) = recorded_claude().await;
        program.asks.store(true, Ordering::SeqCst);
        harness
            .fixture_acp_call(
                "_nexus/session/queue_model_switch",
                serde_json::json!({"sessionId":"s","modelId":"sonnet"}),
            )
            .await
            .unwrap();
        while program.writes.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
        // An attached terminal answers the dialog's own queries; an operator presses a key.
        terminal.record_human_input();
        if keystroke {
            terminal.record_key_input();
        }
        program.open_dialog();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let expected: &[&str] = if keystroke {
            &["/model sonnet", "\r"]
        } else {
            &["/model sonnet", "\r", "\r"]
        };
        assert_eq!(*program.writes.lock().unwrap(), expected);
        completion.invalidate();
    }
}
