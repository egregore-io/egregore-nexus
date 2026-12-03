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

    fn checked_slash_command_step(
        &self,
        command: &str,
        step: nexus_pty::SlashCommandStep,
        admit: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<bool, String> {
        let mut draft = self.draft.lock().unwrap();
        let screen = format!("──────────────\n❯ {draft}\n──────────────");
        let mut after_capture = self.after_capture.lock().unwrap();
        if after_capture.as_ref().is_some_and(|(at, _)| *at == step) {
            (after_capture.take().unwrap().1)();
        }
        step.write_if_matching(&screen, command, |bytes| {
            admit()?;
            self.writes
                .lock()
                .unwrap()
                .push(String::from_utf8_lossy(bytes).into());
            *draft = if bytes == b"\r" {
                "Switch model?".into()
            } else {
                command.into()
            };
            Ok(())
        })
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
    assert!(harness
        .send_turn("next")
        .await
        .unwrap_err()
        .contains("model switch pending: waiting_for_idle"));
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

#[tokio::test]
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
        let error = completion
            .before_model_sensitive_input(terminal.as_ref())
            .await
            .unwrap_err();
        assert!(error.contains("waiting_for_idle"), "{error}");
    }
    assert_eq!(
        harness.acp_state().await.unwrap()["modelSwitch"]["reason"],
        "waiting_for_idle"
    );
    assert!(terminal.writes.lock().unwrap().is_empty());
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "held", 2)], Some(2), true);
    {
        let _lane = completion.lock_input().await;
        let error = completion
            .before_model_sensitive_input(terminal.as_ref())
            .await
            .unwrap_err();
        assert!(error.contains("waiting_for_idle"), "{error}");
    }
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

#[tokio::test]
async fn claude_headed_model_switch_rejects_an_unwritten_command_without_holding_prompts() {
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
    let rejected = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let facts = &harness.acp_state().await.unwrap()["modelSwitch"];
            assert!(facts["sent"].is_null());
            if facts["rejected"].is_object() {
                break facts["rejected"].clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(rejected["bindingId"], requested["bindingId"]);
    assert_eq!(rejected["requestId"], requested["requestId"]);
    assert_eq!(rejected["reason"], "model_command_not_sent");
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
