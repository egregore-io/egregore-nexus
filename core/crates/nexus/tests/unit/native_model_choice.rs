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
            panic!(
                "{name} timed out after {WATCHDOG_TIMEOUT:?} (possible synchronous mutex deadlock)"
            )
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
        assert_eq!(*rig.fake.phase.lock().unwrap(), ScreenPhase::Confirmed);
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
        assert_eq!(*rig.fake.phase.lock().unwrap(), ScreenPhase::EmptyComposer);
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
        assert_eq!(*rig.fake.phase.lock().unwrap(), ScreenPhase::EmptyComposer);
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
        assert!(state
            .configured(MODEL_ROOT, &rig.screen, Some(&rig.catalog))
            .is_some());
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
            assert!(
                Instant::now() < deadline,
                "timed out waiting for idle agy screen"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let owner = Arc::new(AntigravityTurnCompletion::new(
            Some(MODEL_ROOT.into()),
            None,
        ));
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
