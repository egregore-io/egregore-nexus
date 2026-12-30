use super::super::native_model_choice::{switch_model, NativeModelChoice};
use crate::daemon::antigravity_native_forwarder::AntigravityTurnCompletion;
use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_antigravity::native::model_selection::{ModelCatalog, Selection};
use nexus_harness_antigravity::native::transcript::parse_hook_record;
use nexus_pty::{
    HumanInputTracker, PendingAutomatedWrite, PtyError, RepaintWitness, ScreenModelBackend,
    TerminalAttachment, TerminalBackend, TerminalWriter, TuiSubmitStrategy,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const RULE: &str = "────────────────────────────────────────";
const MODEL_ROOT: &str = "conv-model-switch";
const INITIAL_FOOTER: &str = "workspace · auto · Claude Sonnet 4 · medium";
const TARGET_FOOTER: &str = "workspace · auto · Gemini 3.0 Pro · high";
const EXPECTED_MUX_VIEWER_SEQ: u64 = 7;
const WATCHDOG_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ScreenPhase {
    EmptyComposer,
    CommandFocused,
    Confirmed,
    PickerSearchFocused,
}

#[derive(Clone, Copy)]
enum AfterEnter {
    Confirm,
    OpenPicker,
}

struct FakeModelSwitchAgy {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    human_input: Arc<HumanInputTracker>,
    command: String,
    after_enter: AfterEnter,
    reject_fence_reason: Mutex<Option<String>>,
    reject_after_stage: Option<String>,
    revoke_auth_on_stage: Option<Arc<AtomicBool>>,
    observed_writes: Mutex<Vec<(Vec<u8>, u64)>>,
    phase: Mutex<ScreenPhase>,
}

impl FakeModelSwitchAgy {
    fn frame(&self, phase: ScreenPhase) -> String {
        match phase {
            ScreenPhase::EmptyComposer => format!(
                "\x1b[2J\x1b[H● earlier reply\r\n\r\n{RULE}\r\n> \r\n{RULE}\r\n{INITIAL_FOOTER}\x1b[4;3H"
            ),
            ScreenPhase::CommandFocused => {
                let prompt_line = format!("> {}", self.command);
                let cursor_col = prompt_line.len() + 1;
                format!(
                    "\x1b[2J\x1b[H● earlier reply\r\n\r\n{RULE}\r\n{prompt_line}\r\n{RULE}\r\n> Gemini 3.0 Pro (High)  gemini-3.0-pro-high\r\n↑/↓ Navigate · enter Select · tab Complete\r\n{INITIAL_FOOTER}\x1b[4;{cursor_col}H"
                )
            }
            ScreenPhase::Confirmed => format!(
                "\x1b[2J\x1b[H● earlier reply\r\n  ⎿  Model set to Gemini 3.0 Pro (High)\r\n\r\n{RULE}\r\n> \r\n{RULE}\r\n{TARGET_FOOTER}\x1b[5;3H"
            ),
            ScreenPhase::PickerSearchFocused => {
                "\x1b[2J\x1b[HSwitch Model\r\nSearch:\r\n  Gemini 3.0 Pro (High)\r\nKeyboard: ↑/↓ Move · enter Select · esc Go Back\x1b[2;9H"
                    .to_owned()
            }
        }
    }

    fn paint(&self) {
        let phase = *self.phase.lock().unwrap();
        let _ = self.output.send(self.frame(phase).into_bytes());
    }

    fn handle_write(&self, bytes: &[u8]) -> Result<(), String> {
        let next_phase = if bytes == self.command.as_bytes() {
            if let Some(allow_auth) = &self.revoke_auth_on_stage {
                allow_auth.store(false, Ordering::SeqCst);
            }
            if let Some(reason) = &self.reject_after_stage {
                *self.reject_fence_reason.lock().unwrap() = Some(reason.clone());
            }
            ScreenPhase::CommandFocused
        } else if bytes == b"\r" {
            match self.after_enter {
                AfterEnter::Confirm => ScreenPhase::Confirmed,
                AfterEnter::OpenPicker => ScreenPhase::PickerSearchFocused,
            }
        } else if bytes == b"\x1b" || (!bytes.is_empty() && bytes.iter().all(|&b| b == 0x7f)) {
            ScreenPhase::EmptyComposer
        } else {
            return Err(format!("unexpected bytes written: {bytes:?}"));
        };
        *self.phase.lock().unwrap() = next_phase;
        self.paint();
        Ok(())
    }
}

impl TerminalWriter for FakeModelSwitchAgy {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.handle_write(bytes)
    }
}

struct FakeModelSwitchTerminal(Arc<FakeModelSwitchAgy>);

impl TerminalBackend for FakeModelSwitchTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.0.output.subscribe(),
            writer: self.0.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 38))
    }

    fn shared_human_input(&self) -> Option<Arc<HumanInputTracker>> {
        Some(self.0.human_input.clone())
    }

    fn begin_automated_fenced_write(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> PendingAutomatedWrite {
        self.0
            .observed_writes
            .lock()
            .unwrap()
            .push((bytes.to_vec(), expected_mux_viewer_seq));
        if let Some(reason) = self.0.reject_fence_reason.lock().unwrap().clone() {
            return PendingAutomatedWrite::Ready(Err(PtyError::FencedWriteRejected(reason)));
        }
        let res = self.0.handle_write(bytes).map_err(PtyError::Io);
        PendingAutomatedWrite::Ready(res)
    }
}

struct ModelSwitchRig {
    fake: Arc<FakeModelSwitchAgy>,
    screen: Arc<ScreenModelBackend>,
    owner: Arc<AntigravityTurnCompletion>,
    catalog: ModelCatalog,
    choice: Selection,
    _keepalive: tokio::sync::broadcast::Receiver<Vec<u8>>,
}

async fn setup_rig(
    after_enter: AfterEnter,
    reject_fence_reason: Option<String>,
    reject_after_stage: Option<String>,
    revoke_auth_on_stage: Option<Arc<AtomicBool>>,
) -> ModelSwitchRig {
    let catalog = ModelCatalog::parse("gemini-3.0-pro-high\tGemini 3.0 Pro (High)\n")
        .expect("parse model catalog");
    let choice = catalog
        .select("gemini-3.0-pro", Some("high"))
        .expect("select gemini-3.0-pro high");
    let human_input = Arc::new(HumanInputTracker::default());
    human_input.advance_to_watermark(EXPECTED_MUX_VIEWER_SEQ, 0);

    let (output, keepalive) = tokio::sync::broadcast::channel(64);
    let fake = Arc::new(FakeModelSwitchAgy {
        output,
        human_input,
        command: choice.command(),
        after_enter,
        reject_fence_reason: Mutex::new(reject_fence_reason),
        reject_after_stage,
        revoke_auth_on_stage,
        observed_writes: Mutex::new(Vec::new()),
        phase: Mutex::new(ScreenPhase::EmptyComposer),
    });
    let screen = ScreenModelBackend::wrap_with_witness(
        Arc::new(FakeModelSwitchTerminal(fake.clone())),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );
    fake.paint();

    let deadline = Instant::now() + Duration::from_secs(2);
    while !(screen.input_screen_available() && screen.contents().contains(INITIAL_FOOTER)) {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for coherent AGY composer screen"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let owner = Arc::new(AntigravityTurnCompletion::new(
        Some(MODEL_ROOT.into()),
        None,
    ));
    owner.observe_hooks(
        &[parse_hook_record(
            &serde_json::json!({
                "event": "SessionStart",
                "payload": {"hookEventName": "SessionStart", "conversationId": MODEL_ROOT}
            }),
            10,
        )],
        None,
        true,
    );
    owner.set_question_probe(Arc::new(|| false));
    let queue_screen = screen.clone();
    owner.set_queue_rows_probe(Arc::new(move || {
        let pane = queue_screen.contents_for_input()?;
        Some(
            nexus_harness_antigravity::native::input_queue::native_queue_entries(&pane)
                .into_iter()
                .map(|entry| entry.preview)
                .collect(),
        )
    }));

    ModelSwitchRig {
        fake,
        screen,
        owner,
        catalog,
        choice,
        _keepalive: keepalive,
    }
}

fn run_with_watchdog<F, Fut>(name: &'static str, build: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name(format!("watchdog-{name}"))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build current-thread tokio runtime");
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                rt.block_on(build());
            }));
            let _ = tx.send(result);
        })
        .expect("spawn watchdog test thread");

    match rx.recv_timeout(WATCHDOG_TIMEOUT) {
        Ok(Ok(())) => {}
        Ok(Err(payload)) => std::panic::resume_unwind(payload),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("{name} timed out after {WATCHDOG_TIMEOUT:?} (possible synchronous mutex deadlock)")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            panic!("{name} worker thread disconnected unexpectedly")
        }
    }
}

#[test]
fn native_model_choice_happy_path_stages_submits_and_confirms() {
    run_with_watchdog("native_model_choice_happy_path", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        let state = NativeModelChoice::default();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));

        let result = switch_model(
            &state,
            &rig.owner,
            &rig.screen,
            MODEL_ROOT,
            &rig.choice,
            &authorized,
        )
        .await;
        assert_eq!(result, Ok(()));

        let observed = rig.fake.observed_writes.lock().unwrap().clone();
        assert_eq!(
            observed,
            vec![
                (rig.choice.command().into_bytes(), EXPECTED_MUX_VIEWER_SEQ),
                (b"\r".to_vec(), EXPECTED_MUX_VIEWER_SEQ),
            ]
        );
        assert_eq!(
            *rig.fake.phase.lock().unwrap(),
            ScreenPhase::Confirmed
        );
    });
}

#[test]
fn native_model_choice_unauthorized_after_staging_cancels_with_backspaces() {
    run_with_watchdog("native_model_choice_unauthorized_cancel", || async {
        let allow_auth = Arc::new(AtomicBool::new(true));
        let rig = setup_rig(AfterEnter::Confirm, None, None, Some(allow_auth.clone())).await;
        let state = NativeModelChoice::default();
        let auth_flag = allow_auth.clone();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(move || {
                if auth_flag.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err("authorization revoked")
                }
            });

        let result = switch_model(
            &state,
            &rig.owner,
            &rig.screen,
            MODEL_ROOT,
            &rig.choice,
            &authorized,
        )
        .await;
        assert_eq!(result, Err("native_model_command_canceled"));

        let observed = rig.fake.observed_writes.lock().unwrap().clone();
        assert_eq!(
            observed,
            vec![
                (rig.choice.command().into_bytes(), EXPECTED_MUX_VIEWER_SEQ),
                (
                    vec![0x7f; rig.choice.command().len()],
                    EXPECTED_MUX_VIEWER_SEQ
                ),
            ]
        );
        assert_eq!(
            *rig.fake.phase.lock().unwrap(),
            ScreenPhase::EmptyComposer
        );
    });
}

#[test]
fn native_model_choice_picker_search_open_cancels_with_escape() {
    run_with_watchdog("native_model_choice_picker_cancel", || async {
        let rig = setup_rig(AfterEnter::OpenPicker, None, None, None).await;
        let state = NativeModelChoice::default();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));

        let result = switch_model(
            &state,
            &rig.owner,
            &rig.screen,
            MODEL_ROOT,
            &rig.choice,
            &authorized,
        )
        .await;
        assert_eq!(result, Err("native_model_picker_canceled"));

        let observed = rig.fake.observed_writes.lock().unwrap().clone();
        assert_eq!(
            observed,
            vec![
                (rig.choice.command().into_bytes(), EXPECTED_MUX_VIEWER_SEQ),
                (b"\r".to_vec(), EXPECTED_MUX_VIEWER_SEQ),
                (b"\x1b".to_vec(), EXPECTED_MUX_VIEWER_SEQ),
            ]
        );
        assert_eq!(
            *rig.fake.phase.lock().unwrap(),
            ScreenPhase::EmptyComposer
        );
    });
}

#[test]
fn native_model_choice_host_fence_rejection_fails_closed_without_hanging() {
    run_with_watchdog("native_model_choice_host_fence_rejection", || async {
        // (1) Rejection during staging write.
        let staging_rig = setup_rig(
            AfterEnter::Confirm,
            Some("stale mux viewer seq".into()),
            None,
            None,
        )
        .await;
        let state = NativeModelChoice::default();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));

        let staging_result = switch_model(
            &state,
            &staging_rig.owner,
            &staging_rig.screen,
            MODEL_ROOT,
            &staging_rig.choice,
            &authorized,
        )
        .await;
        assert_eq!(staging_result, Err("model_command_write_failed"));
        assert_eq!(
            staging_rig.fake.observed_writes.lock().unwrap().clone(),
            vec![(
                staging_rig.choice.command().into_bytes(),
                EXPECTED_MUX_VIEWER_SEQ
            )]
        );
        assert_eq!(
            *staging_rig.fake.phase.lock().unwrap(),
            ScreenPhase::EmptyComposer
        );

        // (2) Rejection during submit (`\r`) write.
        let submit_rig = setup_rig(
            AfterEnter::Confirm,
            None,
            Some("stale mux viewer seq on submit".into()),
            None,
        )
        .await;
        let submit_result = switch_model(
            &state,
            &submit_rig.owner,
            &submit_rig.screen,
            MODEL_ROOT,
            &submit_rig.choice,
            &authorized,
        )
        .await;
        assert_eq!(submit_result, Err("model_command_outcome_unknown"));
        assert_eq!(
            submit_rig.fake.observed_writes.lock().unwrap().clone(),
            vec![
                (
                    submit_rig.choice.command().into_bytes(),
                    EXPECTED_MUX_VIEWER_SEQ
                ),
                (b"\r".to_vec(), EXPECTED_MUX_VIEWER_SEQ),
            ]
        );
        assert_eq!(
            *submit_rig.fake.phase.lock().unwrap(),
            ScreenPhase::CommandFocused
        );
    });
}

#[test]
fn native_model_choice_queue_entry_publishes_confirmed_snapshot() {
    run_with_watchdog("native_model_choice_queue_entry", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        let state = Arc::new(NativeModelChoice::default());
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));
        let params = QueuedModelSwitchParams {
            session_id: "s_model_switch".into(),
            model_id: "gemini-3.0-pro".into(),
            effort: Some("high".into()),
        };

        let queued = state
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                params,
                authorized,
            )
            .expect("queue native model switch");
        assert_eq!(queued["modelSwitch"]["reason"], "waiting_for_composer");

        let owner_id = rig.owner.owner_id().to_string();
        let deadline = Instant::now() + Duration::from_secs(3);
        let facts = loop {
            let (_, facts) = state.snapshot(&owner_id);
            if facts["reason"].is_null() {
                break facts;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for queued model switch to settle: {facts}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        assert_eq!(facts["confirmed"]["kind"], "configured");
        assert_eq!(facts["confirmed"]["nativeSessionId"], MODEL_ROOT);
        assert!(facts["rejected"].is_null(), "unexpected rejection: {facts}");
        assert!(state.configured(MODEL_ROOT, &rig.screen, Some(&rig.catalog)).is_some());
        assert_eq!(
            rig.fake.observed_writes.lock().unwrap().clone(),
            vec![
                (rig.choice.command().into_bytes(), EXPECTED_MUX_VIEWER_SEQ),
                (b"\r".to_vec(), EXPECTED_MUX_VIEWER_SEQ),
            ]
        );
    });
}

#[test]
fn native_model_choice_on_change_with_gateway_stream_and_reentrancy() {
    use crate::daemon::gateway_stream_socket::{
        serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
        GatewayStreamFrame, GatewayStreamPublisher,
    };
    use tokio::io::{duplex, AsyncReadExt};

    async fn read_frame<R: tokio::io::AsyncRead + Unpin>(reader: &mut R) -> GatewayStreamFrame {
        let len = reader.read_u32().await.unwrap() as usize;
        let mut payload = vec![0_u8; len];
        reader.read_exact(&mut payload).await.unwrap();
        serde_json::from_slice(&payload).unwrap()
    }

    run_with_watchdog("t1161_native_model_choice_on_change_gw", || async {
        let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let publisher = GatewayStreamPublisher::new(32);
        let (client, server) = duplex(8192);
        let (mut client_read, mut client_write) = tokio::io::split(client);
        let server_task = tokio::spawn(serve_gateway_stream_connection(
            server,
            store,
            publisher.clone(),
            "agy-gw-token".to_string(),
            "boot_t1161_agy".to_string(),
        ));
        write_gateway_client_frame(
            &mut client_write,
            &GatewayStreamClientFrame::Hello {
                version: 1,
                token: "agy-gw-token".to_string(),
                subscriptions: vec![],
                hooks: None,
            },
        )
        .await
        .unwrap();
        let ready = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut client_read))
            .await
            .unwrap();
        assert!(matches!(ready, GatewayStreamFrame::Ready { .. }));

        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        let state = Arc::new(NativeModelChoice::default());
        let owner_id = rig.owner.owner_id().to_string();
        let reentrant_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let state_cb = state.clone();
        let pub_cb = publisher.clone();
        let owner_cb = owner_id.clone();
        let calls_cb = reentrant_calls.clone();
        state.set_on_change(Arc::new(move || {
            // Re-entrancy proof: `snapshot` locks `NativeModelChoice.state` on the callback thread.
            let (revision, switch) = state_cb.snapshot(&owner_cb);
            calls_cb.fetch_add(1, Ordering::SeqCst);
            pub_cb.publish_session_model_state(
                "s_t1161_agy_model",
                None,
                serde_json::json!({
                    "backend": "headed",
                    "revision": revision,
                    "modelSwitch": switch,
                }),
            );
        }));

        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));
        let params = QueuedModelSwitchParams {
            session_id: "s_t1161_agy_model".into(),
            model_id: "gemini-3.0-pro".into(),
            effort: Some("high".into()),
        };
        let _ = state
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                params,
                authorized,
            )
            .expect("queue native model switch");

        let confirmed_state = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let GatewayStreamFrame::SessionModelState {
                    session_id, state, ..
                } = read_frame(&mut client_read).await
                {
                    assert_eq!(session_id, "s_t1161_agy_model");
                    if state["modelSwitch"]["confirmed"]["kind"] == "configured" {
                        break state;
                    }
                }
            }
        })
        .await
        .expect("expected confirmed SessionModelState frame from Antigravity on_change");

        assert!(reentrant_calls.load(Ordering::SeqCst) >= 2);
        assert_eq!(
            confirmed_state["modelSwitch"]["confirmed"]["nativeSessionId"],
            MODEL_ROOT
        );

        let _ = (client_read, client_write);
        let _ = server_task.await;
    });
}

#[test]
fn headed_agy_acp_call_executes_screen_rewind_driver_end_to_end() {
    use nexus_contracts::history_ops::NEXUS_SESSION_REWIND;
    use nexus_pty::HarnessInput;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum RewindScreen {
        Idle,
        PickerRow0,
        PickerRow1,
        ConversationOnlyChoice,
        Done,
    }

    struct FakeRewindAgy {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        human_input: Arc<HumanInputTracker>,
        writes: Mutex<Vec<Vec<u8>>>,
        phase: Mutex<RewindScreen>,
    }

    impl FakeRewindAgy {
        fn frame(&self, phase: RewindScreen) -> String {
            match phase {
                RewindScreen::Idle => format!(
                    "\x1b[2J\x1b[H● earlier reply\r\n\r\n{RULE}\r\n> \r\n{RULE}\r\n{INITIAL_FOOTER}\x1b[4;3H"
                ),
                RewindScreen::PickerRow0 => {
                    "\x1b[2J\x1b[HRewind to checkpoint\r\n❯ second prompt\r\n  first prompt\r\n".to_owned()
                }
                RewindScreen::PickerRow1 => {
                    "\x1b[2J\x1b[HRewind to checkpoint\r\n  second prompt\r\n❯ first prompt\r\n".to_owned()
                }
                RewindScreen::ConversationOnlyChoice => {
                    "\x1b[2J\x1b[HConversation only\r\nRestore code and conversation\r\n".to_owned()
                }
                RewindScreen::Done => format!(
                    "\x1b[2J\x1b[H● rewound\r\n\r\n{RULE}\r\n> \r\n{RULE}\r\n{INITIAL_FOOTER}\x1b[4;3H"
                ),
            }
        }

        fn paint(&self) {
            let phase = *self.phase.lock().unwrap();
            let _ = self.output.send(self.frame(phase).into_bytes());
        }

        fn handle_write(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            let cur = *self.phase.lock().unwrap();
            let next = match (cur, bytes) {
                (RewindScreen::Idle, b"/rewind\r") => RewindScreen::PickerRow0,
                (RewindScreen::PickerRow0, b"\x1b[B") => RewindScreen::PickerRow1,
                (RewindScreen::PickerRow1, b"\r") => RewindScreen::ConversationOnlyChoice,
                (RewindScreen::ConversationOnlyChoice, b"\r") => RewindScreen::Done,
                (_, b"\x1b") => RewindScreen::Idle,
                _ => cur,
            };
            *self.phase.lock().unwrap() = next;
            self.paint();
            Ok(())
        }
    }

    impl TerminalWriter for FakeRewindAgy {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.handle_write(bytes)
        }
    }

    struct FakeRewindTerminal(Arc<FakeRewindAgy>);

    impl TerminalBackend for FakeRewindTerminal {
        fn attach(&self) -> TerminalAttachment {
            TerminalAttachment {
                reader: self.0.output.subscribe(),
                writer: self.0.clone(),
            }
        }
        fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((120, 38))
        }
        fn shared_human_input(&self) -> Option<Arc<HumanInputTracker>> {
            Some(self.0.human_input.clone())
        }
        fn begin_automated_fenced_write(
            &self,
            bytes: &[u8],
            _expected_mux_viewer_seq: u64,
        ) -> PendingAutomatedWrite {
            PendingAutomatedWrite::Ready(self.0.handle_write(bytes).map_err(PtyError::Io))
        }
    }

    struct DummyInput;
    #[async_trait::async_trait]
    impl HarnessInput for DummyInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }
    }

    run_with_watchdog("t529_headed_agy_rewind_driver", || async {
        let human_input = Arc::new(HumanInputTracker::default());
        human_input.advance_to_watermark(EXPECTED_MUX_VIEWER_SEQ, 0);
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let fake = Arc::new(FakeRewindAgy {
            output,
            human_input,
            writes: Mutex::new(Vec::new()),
            phase: Mutex::new(RewindScreen::Idle),
        });
        let screen = ScreenModelBackend::wrap_with_witness(
            Arc::new(FakeRewindTerminal(fake.clone())),
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        fake.paint();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !(screen.input_screen_available() && screen.contents().contains(INITIAL_FOOTER)) {
            assert!(Instant::now() < deadline, "timed out waiting for idle agy screen");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let owner = Arc::new(AntigravityTurnCompletion::new(Some(MODEL_ROOT.into()), None));
        let harness = super::super::AntigravityNativeHarness {
            model_choice: Arc::new(NativeModelChoice::default()),
            input: Arc::new(DummyInput),
            completion: owner,
            terminal: Some(screen),
        };

        assert!(harness.acp_config_methods().contains(NEXUS_SESSION_REWIND));
        let res = harness
            .acp_call(
                NEXUS_SESSION_REWIND,
                serde_json::json!({
                    "sessionId": "s_agy_rew",
                    "targetPromptText": "first prompt",
                    "stepsFromNewest": 1,
                    "contextOnly": true
                }),
            )
            .await
            .expect("headed agy rewind via ScreenRewindDriver must succeed");
        assert_eq!(res["inPlace"], true);
        assert_eq!(res["stepsMoved"], 1);
        assert_eq!(
            *fake.writes.lock().unwrap(),
            vec![
                b"/rewind\r".to_vec(),
                b"\x1b[B".to_vec(),
                b"\r".to_vec(),
                b"\r".to_vec(),
            ]
        );
    });
}

#[test]
fn queued_model_switch_wakes_on_stop_event_not_timer() {
    run_with_watchdog("queued_model_switch_wakes_on_stop_event", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": "first turn"
                    }
                }),
                20,
            )],
            None,
            true,
        );
        assert!(rig.owner.has_open_turn());

        let state = Arc::new(NativeModelChoice::default());
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));
        state
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                QueuedModelSwitchParams {
                    session_id: "s_model_switch".into(),
                    model_id: "gemini-3.0-pro".into(),
                    effort: Some("high".into()),
                },
                authorized,
            )
            .expect("queue model switch while turn is open");
        assert!(state.has_pending_switch());

        // Let the spawned switch task enter its event-driven wait on turn_notify.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let stop_fired_at = Instant::now();
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "Stop",
                    "payload": {
                        "hookEventName": "Stop",
                        "conversationId": MODEL_ROOT,
                        "fullyIdle": true,
                        "lastUserInput": "first turn"
                    }
                }),
                30,
            )],
            None,
            true,
        );

        state
            .wait_for_pending_switch(Duration::from_secs(2))
            .await
            .expect("switch must settle after Stop");
        let elapsed = stop_fired_at.elapsed();
        let (_, facts) = state.snapshot(&rig.owner.owner_id().to_string());
        assert_eq!(facts["confirmed"]["modelId"], "gemini-3.0-pro");
        assert_eq!(facts["confirmed"]["effort"], "high");
        assert!(
            elapsed < Duration::from_millis(80),
            "expected immediate event-driven wake on Stop (<80ms), took {elapsed:?}"
        );
    });
}

struct ModelTrackingHarnessInput {
    fake: Arc<FakeModelSwitchAgy>,
    owner: Arc<AntigravityTurnCompletion>,
    next_offset: std::sync::atomic::AtomicU64,
    interrupts: std::sync::atomic::AtomicUsize,
    submissions: Mutex<Vec<(String, ScreenPhase)>>,
}

#[async_trait::async_trait]
impl super::super::HarnessInput for ModelTrackingHarnessInput {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.submit_prompt_with_receipt(text, &|| false)
            .await
            .map(|_| ())
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        let offset = self.next_offset.fetch_add(10, Ordering::SeqCst);
        self.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "Stop",
                    "payload": {
                        "hookEventName": "Stop",
                        "conversationId": MODEL_ROOT,
                        "fullyIdle": true,
                        "lastUserInput": "active turn to interrupt"
                    }
                }),
                offset,
            )],
            None,
            true,
        );
        Ok(())
    }

    async fn submit_prompt_with_receipt(
        &self,
        text: &str,
        _receipt_arrived: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        let phase = *self.fake.phase.lock().unwrap();
        self.submissions
            .lock()
            .unwrap()
            .push((text.to_owned(), phase));
        let offset = self.next_offset.fetch_add(10, Ordering::SeqCst);
        self.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": text
                    }
                }),
                offset,
            )],
            None,
            true,
        );
        self.owner.credit_transcript_user_inputs(&[text.to_owned()]);
        self.owner.accept_drained_inputs().await;
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    }

    fn is_alive(&self) -> bool {
        true
    }
}

#[test]
fn post_turn_model_switch_at_offsets_applies_before_immediate_message() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build runtime");
    rt.block_on(async {
        for delay_ms in [0u64, 100, 255, 1000] {
            let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
            rig.owner.observe_hooks(
                &[parse_hook_record(
                    &serde_json::json!({
                        "event": "PreInvocation",
                        "payload": {
                            "hookEventName": "PreInvocation",
                            "conversationId": MODEL_ROOT,
                            "invocationNum": 0,
                            "lastUserInput": "opening turn"
                        }
                    }),
                    20,
                )],
                None,
                true,
            );

            // Simulate Stop arriving after the proxy response (40ms past queue for short offsets,
            // already settled before queue for the 1000ms offset).
            let stop_owner = rig.owner.clone();
            let stop_at_ms = if delay_ms <= 255 { delay_ms + 40 } else { 300 };
            let stop_task = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(stop_at_ms)).await;
                stop_owner.observe_hooks(
                    &[parse_hook_record(
                        &serde_json::json!({
                            "event": "Stop",
                            "payload": {
                                "hookEventName": "Stop",
                                "conversationId": MODEL_ROOT,
                                "fullyIdle": true,
                                "lastUserInput": "opening turn"
                            }
                        }),
                        30,
                    )],
                    None,
                    true,
                );
            });

            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }

            let model_choice = Arc::new(NativeModelChoice::default());
            let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
                Arc::new(|| Ok(()));
            let input = Arc::new(ModelTrackingHarnessInput {
                fake: rig.fake.clone(),
                owner: rig.owner.clone(),
                next_offset: std::sync::atomic::AtomicU64::new(40),
                interrupts: std::sync::atomic::AtomicUsize::new(0),
                submissions: Mutex::new(Vec::new()),
            });
            let harness = super::super::AntigravityNativeHarness {
                model_choice: model_choice.clone(),
                input: input.clone(),
                completion: rig.owner.clone(),
                terminal: Some(rig.screen.clone()),
            };

            model_choice
                .queue(
                    rig.owner.clone(),
                    rig.screen.clone(),
                    MODEL_ROOT.into(),
                    &rig.catalog,
                    QueuedModelSwitchParams {
                        session_id: "s_model_switch".into(),
                        model_id: "gemini-3.0-pro".into(),
                        effort: Some("high".into()),
                    },
                    authorized,
                )
                .expect("queue switch");

            // Send the follow-up message immediately after the model choice.
            let prompt_text = format!("follow-up after {delay_ms}ms offset");
            let admission = harness
                .submit_observed(
                    &prompt_text,
                    Arc::new(super::super::NoopBusAcceptance),
                    false,
                    super::super::ObservedInput::Operator,
                )
                .await
                .unwrap_or_else(|err| {
                    panic!("follow-up message failed at {delay_ms}ms offset: {err}")
                });
            assert!(matches!(
                admission,
                super::super::ObservedAdmission::Submitted
                    | super::super::ObservedAdmission::Retained
            ));

            stop_task.await.expect("stop task finished");
            let submissions = input.submissions.lock().unwrap();
            assert_eq!(submissions.len(), 1, "expected exactly one prompt submission");
            assert_eq!(
                submissions[0].1,
                ScreenPhase::Confirmed,
                "at {delay_ms}ms offset, follow-up message must run AFTER model switch confirmed (not on old model)"
            );
            let (_, facts) = model_choice.snapshot(&rig.owner.owner_id().to_string());
            assert_eq!(facts["confirmed"]["modelId"], "gemini-3.0-pro");
        }
    });
}

#[test]
fn message_waits_boundedly_and_defers_unwritten_when_switch_stays_pending() {
    run_with_watchdog("message_waits_boundedly_on_pending_switch", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": "long turn"
                    }
                }),
                20,
            )],
            None,
            true,
        );

        let model_choice = Arc::new(NativeModelChoice::default());
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));
        let input = Arc::new(ModelTrackingHarnessInput {
            fake: rig.fake.clone(),
            owner: rig.owner.clone(),
            next_offset: std::sync::atomic::AtomicU64::new(40),
            interrupts: std::sync::atomic::AtomicUsize::new(0),
            submissions: Mutex::new(Vec::new()),
        });
        let harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };

        model_choice
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                QueuedModelSwitchParams {
                    session_id: "s_model_switch".into(),
                    model_id: "gemini-3.0-pro".into(),
                    effort: Some("high".into()),
                },
                authorized,
            )
            .expect("queue switch");

        let attempt = crate::daemon::input_priority::OperatorAttempt {
            deadline: Instant::now() + Duration::from_millis(300),
            requeue: Arc::new(|| Duration::from_millis(50)),
        };
        let err = match crate::daemon::input_priority::with_operator_attempt(
            attempt,
            harness.submit_observed(
                "must wait for switch",
                Arc::new(super::super::NoopBusAcceptance),
                false,
                super::super::ObservedInput::Operator,
            ),
        )
        .await
        {
            Err(err) => err,
            Ok(_) => panic!("message must defer unwritten instead of overtaking pending switch"),
        };

        let reason = nexus_pty::parse_headed_pre_entry_deferred(&err)
            .expect("must return headed pre-entry deferred error");
        assert!(
            reason.contains("queued model switch"),
            "unexpected deferral reason: {reason}"
        );
        assert!(
            input.submissions.lock().unwrap().is_empty(),
            "message must NOT be written when waiting for a pending switch times out"
        );

        // Release the background switch task cleanly.
        rig.owner.invalidate();
        let _ = model_choice
            .wait_for_pending_switch(Duration::from_secs(1))
            .await;
    });
}

#[test]
fn settled_and_stale_switch_guard_drops_never_clear_next_queued_switch() {
    let state = Arc::new(NativeModelChoice::default());

    // 1) Normal settlement disarms A inside the settlement lock; B queues BEFORE A's guard drops.
    let (req_a, mut guard_a) = state.begin_pending_for_test();
    assert_eq!(state.pending_request_id(), Some(req_a));
    assert!(state.settle_pending_for_test(&mut guard_a, req_a));
    assert!(!state.has_pending_switch());

    let (req_b, mut guard_b) = state.begin_pending_for_test();
    assert_eq!(state.pending_request_id(), Some(req_b));
    drop(guard_a);
    assert!(
        state.has_pending_switch(),
        "dropping settled switch A guard must never clear newly queued switch B"
    );
    assert_eq!(state.pending_request_id(), Some(req_b));

    // 2) Even an armed stale guard from an earlier request ID cannot clear a newer pending switch.
    assert!(state.settle_pending_for_test(&mut guard_b, req_b));
    let (req_c, guard_c) = state.begin_pending_for_test();
    let stale_guard_for_b = state.stale_armed_guard_for_test(req_b);
    drop(stale_guard_for_b);
    assert!(
        state.has_pending_switch(),
        "dropping an armed guard for stale request B must never clear active request C"
    );
    assert_eq!(state.pending_request_id(), Some(req_c));

    // 3) An armed guard matching the currently pending request DOES clear pending on abnormal drop.
    drop(guard_c);
    assert!(
        !state.has_pending_switch(),
        "dropping armed guard for active request must clear pending on panic/abort"
    );
    assert_eq!(state.pending_request_id(), None);
}

#[test]
fn interrupt_replacement_applies_queued_model_switch_before_sending_prompt() {
    run_with_watchdog("interrupt_replacement_waits_for_switch", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": "active turn to interrupt"
                    }
                }),
                20,
            )],
            None,
            true,
        );
        assert!(rig.owner.has_open_turn());

        let model_choice = Arc::new(NativeModelChoice::default());
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));
        let input = Arc::new(ModelTrackingHarnessInput {
            fake: rig.fake.clone(),
            owner: rig.owner.clone(),
            next_offset: std::sync::atomic::AtomicU64::new(40),
            interrupts: std::sync::atomic::AtomicUsize::new(0),
            submissions: Mutex::new(Vec::new()),
        });
        let harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };

        model_choice
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                QueuedModelSwitchParams {
                    session_id: "s_model_switch".into(),
                    model_id: "gemini-3.0-pro".into(),
                    effort: Some("high".into()),
                },
                authorized,
            )
            .expect("queue switch");

        let admission = match harness
            .submit_observed(
                "replacement prompt after interrupt",
                Arc::new(super::super::NoopBusAcceptance),
                true,
                super::super::ObservedInput::Direct,
            )
            .await
        {
            Ok(admission) => admission,
            Err(err) => panic!("interrupt replacement should succeed after switch confirms: {err}"),
        };
        assert!(matches!(
            admission,
            super::super::ObservedAdmission::Submitted
                | super::super::ObservedAdmission::Retained
        ));
        assert_eq!(
            input.interrupts.load(Ordering::SeqCst),
            1,
            "active turn must be interrupted exactly once"
        );
        let submissions = input.submissions.lock().unwrap();
        assert_eq!(submissions.len(), 1);
        assert_eq!(
            submissions[0].1,
            ScreenPhase::Confirmed,
            "interrupt replacement must submit AFTER the queued model switch confirms"
        );
        let (_, facts) = model_choice.snapshot(&rig.owner.owner_id().to_string());
        assert_eq!(facts["confirmed"]["modelId"], "gemini-3.0-pro");
    });
}

#[test]
fn bus_submit_shares_one_deadline_across_switch_wait_and_lane_wait() {
    run_with_watchdog("bus_submit_shares_one_deadline", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": "open turn"
                    }
                }),
                20,
            )],
            None,
            true,
        );

        let model_choice = Arc::new(NativeModelChoice::default());
        let allow_switch = Arc::new(AtomicBool::new(true));
        let allow_flag = allow_switch.clone();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(move || {
                if allow_flag.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err("native_model_command_canceled")
                }
            });

        let input = Arc::new(ModelTrackingHarnessInput {
            fake: rig.fake.clone(),
            owner: rig.owner.clone(),
            next_offset: std::sync::atomic::AtomicU64::new(40),
            interrupts: std::sync::atomic::AtomicUsize::new(0),
            submissions: Mutex::new(Vec::new()),
        });
        let harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };

        // Hold the bus input lane for the whole test so lane acquisition must time out against the
        // remaining portion of BUS_INPUT_LANE_WAIT (1s in unit tests), NOT a fresh 1s window.
        let _held_lane = rig.owner.lock_bus_input().await;

        model_choice
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                QueuedModelSwitchParams {
                    session_id: "s_model_switch".into(),
                    model_id: "gemini-3.0-pro".into(),
                    effort: Some("high".into()),
                },
                authorized,
            )
            .expect("queue switch");

        // Cancel the switch after 550ms (>50% of the 1000ms BUS_INPUT_LANE_WAIT) and wake it.
        let wake_owner = rig.owner.clone();
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(550)).await;
            allow_switch.store(false, Ordering::SeqCst);
            wake_owner.turn_notify().notify_waiters();
        });

        let started = Instant::now();
        let err = match harness
            .submit_observed(
                "bus message under shared deadline",
                Arc::new(super::super::NoopBusAcceptance),
                false,
                super::super::ObservedInput::Bus,
            )
            .await
        {
            Err(err) => err,
            Ok(_) => panic!("bus message must defer when held lane exceeds shared deadline"),
        };
        let elapsed = started.elapsed();
        cancel_task.await.expect("cancel task finished");

        let reason = nexus_pty::parse_headed_pre_entry_deferred(&err)
            .expect("must return headed pre-entry deferred error");
        assert_eq!(
            reason,
            format!("bus message waiting: {}", super::super::INPUT_LANE_BUSY),
            "expected lane-busy deferral after switch settled, got: {reason}"
        );
        assert!(
            elapsed < Duration::from_millis(1350),
            "bus submit must share one BUS_INPUT_LANE_WAIT (1s) deadline across switch + lane wait, took {elapsed:?}"
        );
        assert!(input.submissions.lock().unwrap().is_empty());
    });
}

#[test]
fn interrupt_replacement_with_pending_switch_does_not_interrupt_when_question_open() {
    run_with_watchdog("interrupt_replacement_question_open", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": "active turn with question"
                    }
                }),
                20,
            )],
            None,
            true,
        );

        let question_open = Arc::new(AtomicBool::new(true));
        let q_flag = question_open.clone();
        rig.owner
            .set_question_probe(Arc::new(move || q_flag.load(Ordering::SeqCst)));

        let model_choice = Arc::new(NativeModelChoice::default());
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));
        let input = Arc::new(ModelTrackingHarnessInput {
            fake: rig.fake.clone(),
            owner: rig.owner.clone(),
            next_offset: std::sync::atomic::AtomicU64::new(40),
            interrupts: std::sync::atomic::AtomicUsize::new(0),
            submissions: Mutex::new(Vec::new()),
        });
        let harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };

        model_choice
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                QueuedModelSwitchParams {
                    session_id: "s_model_switch".into(),
                    model_id: "gemini-3.0-pro".into(),
                    effort: Some("high".into()),
                },
                authorized,
            )
            .expect("queue switch");

        // Case 1: question already open before entry -> defers without acquiring lane or sending Escape.
        let err = match harness
            .submit_observed(
                "replacement while question open",
                Arc::new(super::super::NoopBusAcceptance),
                true,
                super::super::ObservedInput::Bus,
            )
            .await
        {
            Err(err) => err,
            Ok(_) => panic!("must defer when question is open"),
        };
        let reason = nexus_pty::parse_headed_pre_entry_deferred(&err)
            .expect("expected pre-entry deferred error");
        assert!(
            reason.contains(nexus_pty::WAITING_ON_A_QUESTION),
            "expected waiting_on_a_question deferral, got: {reason}"
        );
        assert_eq!(input.interrupts.load(Ordering::SeqCst), 0);
        assert!(input.submissions.lock().unwrap().is_empty());

        // Case 2: question opens AFTER the outer check, while waiting for the input lane.
        question_open.store(false, Ordering::SeqCst);
        let held_lane = rig.owner.lock_operator_input().await;
        let q_flip = question_open.clone();
        let h_input = input.clone();
        let h_completion = rig.owner.clone();
        let h_choice = model_choice.clone();
        let h_screen = rig.screen.clone();
        let replace_task = tokio::spawn(async move {
            let h = super::super::AntigravityNativeHarness {
                model_choice: h_choice,
                input: h_input,
                completion: h_completion,
                terminal: Some(h_screen),
            };
            h.submit_observed(
                "replacement racing question open",
                Arc::new(super::super::NoopBusAcceptance),
                true,
                super::super::ObservedInput::Bus,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(40)).await;
        q_flip.store(true, Ordering::SeqCst);
        drop(held_lane);

        let err2 = match replace_task.await.expect("replace task finished") {
            Err(err) => err,
            Ok(_) => panic!("must defer when question opened while waiting for lane"),
        };
        let reason2 = nexus_pty::parse_headed_pre_entry_deferred(&err2)
            .expect("expected pre-entry deferred error");
        assert!(
            reason2.contains(nexus_pty::WAITING_ON_A_QUESTION),
            "expected waiting_on_a_question deferral under lane, got: {reason2}"
        );
        assert_eq!(
            input.interrupts.load(Ordering::SeqCst),
            0,
            "must never send Escape when a question/permission prompt is open"
        );
        assert!(input.submissions.lock().unwrap().is_empty());
    });
}

#[test]
fn operator_prompt_waiting_on_switch_keeps_priority_over_bus_scheduled_first() {
    run_with_watchdog("operator_priority_across_switch_wait", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": "open turn"
                    }
                }),
                20,
            )],
            None,
            true,
        );

        let model_choice = Arc::new(NativeModelChoice::default());
        let allow_switch = Arc::new(AtomicBool::new(true));
        let allow_flag = allow_switch.clone();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(move || {
                if allow_flag.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err("native_model_command_canceled")
                }
            });

        let input = Arc::new(ModelTrackingHarnessInput {
            fake: rig.fake.clone(),
            owner: rig.owner.clone(),
            next_offset: std::sync::atomic::AtomicU64::new(40),
            interrupts: std::sync::atomic::AtomicUsize::new(0),
            submissions: Mutex::new(Vec::new()),
        });

        model_choice
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                QueuedModelSwitchParams {
                    session_id: "s_model_switch".into(),
                    model_id: "gemini-3.0-pro".into(),
                    effort: Some("high".into()),
                },
                authorized,
            )
            .expect("queue switch");

        // Start Bus FIRST so it registers earlier on switch_done (FIFO wake ahead of Operator).
        let bus_harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };
        let bus_task = tokio::spawn(async move {
            bus_harness
                .submit_observed(
                    "bus message",
                    Arc::new(super::super::NoopBusAcceptance),
                    false,
                    super::super::ObservedInput::Bus,
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;

        let op_harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };
        let op_task = tokio::spawn(async move {
            op_harness
                .submit_observed(
                    "operator prompt",
                    Arc::new(super::super::NoopBusAcceptance),
                    false,
                    super::super::ObservedInput::Operator,
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            rig.owner.operator_waiting(),
            "operator prompt must hold operator_waiting across the pending switch wait"
        );
        assert!(
            rig.owner.try_lock_operator_input().is_some(),
            "operator_waiting across switch wait must not hold the input lane"
        );

        allow_switch.store(false, Ordering::SeqCst);
        rig.owner.turn_notify().notify_waiters();

        assert!(op_task.await.expect("op task finished").is_ok());
        assert!(bus_task.await.expect("bus task finished").is_ok());
        assert!(
            !rig.owner.operator_waiting(),
            "operator_waiting must clear after operator prompt finishes"
        );

        let submissions = input.submissions.lock().unwrap();
        assert_eq!(submissions.len(), 2, "both operator and bus must submit");
        assert_eq!(
            submissions[0].0, "operator prompt",
            "operator prompt must paste before bus even when bus wakes first on switch_done"
        );
        assert_eq!(submissions[1].0, "bus message");
    });
}

#[test]
fn cancelled_operator_prompt_waiting_on_switch_releases_priority_for_bus() {
    run_with_watchdog("cancelled_operator_releases_switch_wait", || async {
        let rig = setup_rig(AfterEnter::Confirm, None, None, None).await;
        rig.owner.observe_hooks(
            &[parse_hook_record(
                &serde_json::json!({
                    "event": "PreInvocation",
                    "payload": {
                        "hookEventName": "PreInvocation",
                        "conversationId": MODEL_ROOT,
                        "invocationNum": 0,
                        "lastUserInput": "open turn"
                    }
                }),
                20,
            )],
            None,
            true,
        );

        let model_choice = Arc::new(NativeModelChoice::default());
        let allow_switch = Arc::new(AtomicBool::new(true));
        let allow_flag = allow_switch.clone();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(move || {
                if allow_flag.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err("native_model_command_canceled")
                }
            });

        let input = Arc::new(ModelTrackingHarnessInput {
            fake: rig.fake.clone(),
            owner: rig.owner.clone(),
            next_offset: std::sync::atomic::AtomicU64::new(40),
            interrupts: std::sync::atomic::AtomicUsize::new(0),
            submissions: Mutex::new(Vec::new()),
        });

        model_choice
            .queue(
                rig.owner.clone(),
                rig.screen.clone(),
                MODEL_ROOT.into(),
                &rig.catalog,
                QueuedModelSwitchParams {
                    session_id: "s_model_switch".into(),
                    model_id: "gemini-3.0-pro".into(),
                    effort: Some("high".into()),
                },
                authorized,
            )
            .expect("queue switch");

        let op_harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };
        let op_task = tokio::spawn(async move {
            op_harness
                .submit_observed(
                    "cancelled operator prompt",
                    Arc::new(super::super::NoopBusAcceptance),
                    false,
                    super::super::ObservedInput::Operator,
                )
                .await
        });
        let bus_harness = super::super::AntigravityNativeHarness {
            model_choice: model_choice.clone(),
            input: input.clone(),
            completion: rig.owner.clone(),
            terminal: Some(rig.screen.clone()),
        };
        let bus_task = tokio::spawn(async move {
            bus_harness
                .submit_observed(
                    "bus after cancel",
                    Arc::new(super::super::NoopBusAcceptance),
                    false,
                    super::super::ObservedInput::Bus,
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(rig.owner.operator_waiting());

        op_task.abort();
        let _ = op_task.await;
        assert!(
            !rig.owner.operator_waiting(),
            "aborting operator prompt mid-switch wait must release operator_waiting"
        );

        allow_switch.store(false, Ordering::SeqCst);
        rig.owner.turn_notify().notify_waiters();
        assert!(bus_task.await.expect("bus task finished").is_ok());

        let submissions = input.submissions.lock().unwrap();
        assert_eq!(submissions.len(), 1);
        assert_eq!(submissions[0].0, "bus after cancel");
    });
}
