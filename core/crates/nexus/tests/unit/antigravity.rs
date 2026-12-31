use super::*;
use crate::daemon::app::AppState;
use nexus_common::Config;
use nexus_contracts::{HarnessId, SessionId, SpawnRequest};
use nexus_store::repos::Sessions;

fn hid(s: &str) -> HarnessId {
    HarnessId::new(s).expect("valid harness id literal")
}

#[tokio::test]
async fn m7_agy_revive_reconstructs_persisted_add_dir_and_normalizes_conversation_equals_and_agent_id_resume(
) {
    let root = tempfile::tempdir().unwrap();
    let daemon_store =
        nexus_store::DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let state_dir = root.path().join("state");
    let session_cwd = root.path().join("agents/a_m7/sessions/s_m7");
    std::fs::create_dir_all(&session_cwd).unwrap();

    let session = SessionId("s_m7".into());
    state
        .register_and_wake(
            &session,
            "a_m7",
            Some("agm7"),
            "default",
            hid("agy"),
            None,
            "ck_m7",
            Some(session_cwd.to_string_lossy().into_owned()),
            "pty",
            None,
        )
        .await
        .unwrap();
    nexus_store::repos::IdentitySessions::new(&store)
        .upsert(nexus_store::repos::NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_m7".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headed".into(),
            backend: Some("pty".into()),
            cwd: Some(session_cwd.to_string_lossy().into_owned()),
            native_resume_key: None,
            client_key: Some("ck_m7".into()),
        })
        .await
        .unwrap();

    let supervisor = PtySupervisor::with_runtime_store(store.clone());
    supervisor
        .prepare_antigravity_native_runtime_with_mode(
            &session,
            "a_m7",
            Some("agm7"),
            "default",
            "ck_m7",
            "/usr/bin/nexus",
            session_cwd.to_str().unwrap(),
            &["/work/m7-project".to_string()],
            Some("plan"),
            &state_dir,
            Some("conv-m7-plan"),
        )
        .await
        .unwrap();

    let row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();

    // (1) Revival tail must reconstruct persisted --add-dir workspace AND --mode plan alongside --conversation.
    let tail = state
        .headed_revive_tail_for_row(&row, &hid("agy"))
        .await
        .unwrap();
    assert!(
        tail.windows(2)
            .any(|w| w == ["--conversation", "conv-m7-plan"]),
        "revive tail must include --conversation conv-m7-plan: {tail:?}"
    );
    assert!(
        tail.windows(2).any(|w| w == ["--mode", "plan"]),
        "revive tail must reconstruct persisted --mode plan: {tail:?}"
    );
    assert!(
        tail.windows(2)
            .any(|w| w == ["--add-dir", "/work/m7-project"]),
        "revive tail must reconstruct persisted --add-dir workspace: {tail:?}"
    );

    // (2) In-place reuse must normalize `--conversation=ID` spelling equally to `--conversation ID`.
    let eq_req = SpawnRequest {
        kind: hid("agy"),
        name: Some("agm7".into()),
        project: Some("default".into()),
        role: None,
        cwd: None,
        headless: false,
        resume: None,
        harness_args: vec!["--conversation=conv-m7-plan".into()],
        initial_prompt: None,
        backend: Some("pty".into()),
        identity_policy: None,
        auto_reply: None,
        launch_config: None,
        model: None,
        effort: None,
        return_when_starting: false,
    };
    let matched = state
        .same_identity_resume_row(&eq_req, "default")
        .await
        .unwrap();
    assert_eq!(
        matched.map(|r| r.session_id),
        Some(session.clone()),
        "--conversation=ID must match same-identity in-place headed reuse"
    );

    // (3) Existing agent-ID launch with mismatching native resume key must fail closed on key
    // validation (not via an OpenCode-only host rejection).
    let mismatch_req = SpawnRequest {
        kind: hid("agy"),
        name: Some("a_m7".into()),
        project: Some("default".into()),
        role: None,
        cwd: None,
        headless: false,
        resume: None,
        harness_args: vec!["--conversation=conv-m7-wrong".into()],
        initial_prompt: None,
        backend: Some("pty".into()),
        identity_policy: None,
        auto_reply: None,
        launch_config: None,
        model: None,
        effort: None,
        return_when_starting: false,
    };
    let mismatch_err = state
        .launch_agent(mismatch_req, "default", None)
        .await
        .unwrap_err();
    assert!(
        !mismatch_err
            .message
            .contains("selected runtime host does not accept this native resume request"),
        "PTY runtime must validate the native key rather than rejecting via OpenCode-only gate: {}",
        mismatch_err.message
    );
}

#[tokio::test]
async fn m13_production_turn_completion_model_observer_reports_first_turn_model_and_usage() {
    use crate::daemon::antigravity_native_forwarder::{
        AntigravityModelSource, AntigravityTurnCompletion,
    };
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::model_report::{
        ModelEvidenceValue, ModelObservationSink, ModelProfileIdentity, NativeModelUpdate,
    };
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue};
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::native::model_reporting::{
        capture_response_source_in_brain_root, profile,
    };
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;
    use serde_json::json;
    use std::sync::Mutex;

    struct CaptureModelSink {
        identity: ModelProfileIdentity,
        models: Mutex<Vec<String>>,
        usages: Mutex<Vec<(u64, u64)>>,
        contexts: Mutex<Vec<u64>>,
    }
    impl ModelObservationSink for CaptureModelSink {
        fn accepts_profile(&self, p: &ModelProfileIdentity) -> bool {
            self.identity.matches(p)
        }
        fn bind_native_root(&self, _: &str) -> bool {
            true
        }
        fn observe(&self, update: NativeModelUpdate) -> bool {
            if let ModelEvidenceValue::Observed(obs) = update.value {
                self.models.lock().unwrap().push(obs.model_id);
            }
            true
        }
        fn observe_telemetry(&self, update: NativeTelemetryUpdate) -> bool {
            match update {
                NativeTelemetryUpdate::Usage {
                    value: NativeTelemetryValue::Observed(usage),
                    ..
                } => {
                    self.usages.lock().unwrap().push((
                        usage.input_tokens.map_or(0, |c| c.get()),
                        usage.output_tokens.map_or(0, |c| c.get()),
                    ));
                }
                NativeTelemetryUpdate::Context {
                    value: NativeTelemetryValue::Observed(ctx),
                    ..
                } => {
                    if let Some(used) = ctx.used_tokens {
                        self.contexts.lock().unwrap().push(used.value.get());
                    }
                }
                _ => {}
            }
            true
        }
        fn revoke(&self) {}
    }

    struct NoopEventSink;
    #[async_trait::async_trait]
    impl EventSink for NoopEventSink {
        async fn emit(&self, _: WsEvent) {}
    }

    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_m13_prod".into());
    let paths = AntigravityNativeBridgePaths::new(&root.path().join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.path().join("brain");
    let conv_id = "conv-m13-prod";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.path().join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Write SessionStart WITHOUT transcriptPath + PreInvocation WITH transcriptPath + Turn 1 reply.
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            json!({
                "step_index": 1,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "created_at": "2026-11-23T05:00:00Z",
                "model": "gemini-4-neon-high",
                "input_tokens": 512,
                "cache_read_tokens": 64,
                "output_tokens": 42,
                "content": "hello from turn 1"
            })
        ),
    )
    .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n{}\n",
            json!({
                "event": "SessionStart",
                "payload": {
                    "hookEventName": "SessionStart",
                    "conversationId": conv_id
                }
            }),
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": conv_id,
                    "invocationNum": 0,
                    "lastUserInput": "hi",
                    "transcriptPath": transcript_path.to_string_lossy()
                }
            })
        ),
    )
    .unwrap();

    let prof = profile();
    let model_sink = Arc::new(CaptureModelSink {
        identity: prof.identity().clone(),
        models: Mutex::new(Vec::new()),
        usages: Mutex::new(Vec::new()),
        contexts: Mutex::new(Vec::new()),
    });
    let reporting = prof.capture(model_sink.clone()).unwrap();
    let completion = Arc::new(AntigravityTurnCompletion::new(None, None));
    let source = capture_response_source_in_brain_root(
        &paths.hook_log_path,
        0,
        None,
        None,
        Some(&brain_root),
    )
    .unwrap()
    .expect("fresh source captured");
    completion.attach_model_reporting(reporting, AntigravityModelSource::Ready(source));

    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        Arc::new(NoopEventSink),
        None,
        Some(completion),
        Some(&brain_root),
    )
    .await
    .unwrap();

    assert_eq!(
        *model_sink.models.lock().unwrap(),
        vec!["gemini-4-neon-high".to_string()],
        "production AntigravityTurnCompletion model observer must report Turn 1 model"
    );
    assert_eq!(
        *model_sink.usages.lock().unwrap(),
        vec![(512, 42)],
        "production AntigravityTurnCompletion model observer must report Turn 1 token usage"
    );
    assert_eq!(
        *model_sink.contexts.lock().unwrap(),
        vec![576],
        "production AntigravityTurnCompletion model observer must report Turn 1 context occupancy"
    );
}

#[tokio::test]
async fn m12a_teardown_releases_agy_native_forwarder_generically_by_session() {
    use crate::daemon::services::loop_wiring::LoopWiring;
    use crate::daemon::services::presence::PresenceWriter;
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::AtomicBool;
    use std::sync::Mutex;

    struct NoopSink;
    #[async_trait::async_trait]
    impl EventSink for NoopSink {
        async fn emit(&self, _: WsEvent) {}
    }

    let root = tempfile::tempdir().unwrap();
    let daemon_store =
        nexus_store::DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let wiring = LoopWiring {
        store: store.clone(),
        bell: nexus_dispatch::Bell::new(),
        registry: nexus_dispatch::AgentRegistry::new(),
        events: Arc::new(NoopSink),
        turn_exec: state.agent.clone(),
        gateway_stream: None,
        drain_limit: 8,
        preview_chars: 120,
        spawned: Arc::new(Mutex::new(HashMap::new())),
        shutting_down: Arc::new(AtomicBool::new(false)),
        native_forwarders: Arc::new(Mutex::new(HashMap::new())),
        raw_stream_writers: Arc::new(Mutex::new(HashSet::new())),
        presence: PresenceWriter::new(
            store.clone(),
            Arc::new(NoopSink),
            crate::daemon::services::presence::TransportRegistry::new(),
        ),
        heartbeat_keeper_shutdown: tokio_util::sync::CancellationToken::new(),
        heartbeat_keeper: Default::default(),
    };
    let session = SessionId("s_m12a_agy".into());
    let owner = uuid::Uuid::new_v4();
    {
        let transition = store.lock_presence_transition().await;
        assert!(
            wiring.claim_native_forwarder_for_owner("agy", &session, owner, &transition),
            "initial agy native forwarder claim must succeed"
        );
    }
    let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(false, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let alive_task = alive.clone();
    let handle = tokio::spawn(async move {
        let _guard = DropFlag(alive_task);
        std::future::pending::<()>().await;
    });
    wiring.track_native_forwarder_for_owner("agy", &session, owner, handle);
    tokio::task::yield_now().await;
    assert!(alive.load(std::sync::atomic::Ordering::SeqCst));

    wiring.teardown_session_transports(&session);
    // Allow aborted task drop to execute.
    for _ in 0..20 {
        if !alive.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        !alive.load(std::sync::atomic::Ordering::SeqCst),
        "teardown_session_transports must abort and release the agy native forwarder task"
    );
    {
        let transition = store.lock_presence_transition().await;
        assert!(
            wiring.claim_native_forwarder_for_owner("agy", &session, owner, &transition),
            "agy native forwarder slot must be cleared after teardown"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn m12b_raw_pty_post_spawn_persistence_failure_kills_newly_spawned_child() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let bin_dir = dir.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let pid_file = dir.path().join("spawned.pid");
    let fake_agy = bin_dir.join("agy");
    std::fs::write(
        &fake_agy,
        format!(
            "#!/bin/sh\necho $$ > \"{}\"\nexec sleep 30\n",
            pid_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

    let path_env = format!("{}:/usr/bin:/bin", bin_dir.display());
    let _env = crate::cli::ambient::TestEnvGuard::new(&[
        ("PATH", Some(&path_env)),
        ("NEXUS_HOME", dir.path().join("state").to_str()),
    ]);

    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let repo = nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(&store);
    repo.ensure_schema().await.unwrap();
    // Inject a deterministic post-spawn failure when `persist_antigravity_process_detail` updates
    // `bridge_pid` right after `PtySession::spawn` succeeds.
    store
        .conn
        .execute(
            "CREATE TRIGGER fail_agy_pid_update
             BEFORE UPDATE OF bridge_pid ON antigravity_runtime_state
             BEGIN
                 SELECT RAISE(ABORT, 'injected post-spawn persistence failure');
             END",
            (),
        )
        .await
        .unwrap();

    let supervisor = PtySupervisor::with_runtime_store(store.clone());
    let session = SessionId("s_m12b_leak".into());
    let cwd = dir.path().join("sessions/s_m12b_leak");
    std::fs::create_dir_all(&cwd).unwrap();

    let err = supervisor
        .launch_headed_pty(
            &session,
            &hid("agy"),
            "a_m12b",
            Some("agm12b"),
            "default",
            "ck_m12b",
            "/usr/bin/nexus",
            cwd.to_str().unwrap(),
            portable_pty::PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
            &[],
            None,
            None,
        )
        .await
        .expect_err("post-spawn persistence failure must return Err");
    assert!(
        err.to_string()
            .contains("injected post-spawn persistence failure"),
        "expected injected post-spawn error, got: {err}"
    );

    // Wait briefly so any leaked child would have finished writing its PID file.
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    if let Ok(raw) = std::fs::read_to_string(&pid_file) {
        if let Ok(pid) = raw.trim().parse::<i32>() {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                let alive = unsafe { libc::kill(pid, 0) } == 0;
                if !alive {
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    unsafe {
                        libc::kill(pid, libc::SIGKILL);
                    }
                    panic!(
                        "leaked live raw PTY child process {pid} after post-spawn persistence failure"
                    );
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn pending_production_model_observer_discovers_off_mutex_and_respects_stale_owner() {
    use crate::daemon::antigravity_native_forwarder::{
        AntigravityModelSource, AntigravityTurnCompletion,
    };
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::model_report::{
        ModelEvidenceValue, ModelObservationSink, ModelProfileIdentity, NativeModelUpdate,
    };
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue};
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::{
        forward_once_with_observations_in_brain_root, AntigravityHookObservationSink,
    };
    use nexus_harness_antigravity::native::model_reporting::profile;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;
    use serde_json::json;
    use std::io::Write;
    use std::sync::Mutex;

    struct CaptureModelSink {
        identity: ModelProfileIdentity,
        models: Mutex<Vec<String>>,
        usages: Mutex<Vec<(u64, u64)>>,
        contexts: Mutex<Vec<u64>>,
    }
    impl ModelObservationSink for CaptureModelSink {
        fn accepts_profile(&self, p: &ModelProfileIdentity) -> bool {
            self.identity.matches(p)
        }
        fn bind_native_root(&self, _: &str) -> bool {
            true
        }
        fn observe(&self, update: NativeModelUpdate) -> bool {
            if let ModelEvidenceValue::Observed(obs) = update.value {
                self.models.lock().unwrap().push(obs.model_id);
            }
            true
        }
        fn observe_telemetry(&self, update: NativeTelemetryUpdate) -> bool {
            match update {
                NativeTelemetryUpdate::Usage {
                    value: NativeTelemetryValue::Observed(usage),
                    ..
                } => {
                    self.usages.lock().unwrap().push((
                        usage.input_tokens.map_or(0, |c| c.get()),
                        usage.output_tokens.map_or(0, |c| c.get()),
                    ));
                }
                NativeTelemetryUpdate::Context {
                    value: NativeTelemetryValue::Observed(ctx),
                    ..
                } => {
                    if let Some(used) = ctx.used_tokens {
                        self.contexts.lock().unwrap().push(used.value.get());
                    }
                }
                _ => {}
            }
            true
        }
        fn revoke(&self) {}
    }

    struct NoopEventSink;
    #[async_trait::async_trait]
    impl EventSink for NoopEventSink {
        async fn emit(&self, _: WsEvent) {}
    }

    // Part A: Prove NEITHER `attach_model_reporting` NOR `observe_hooks` ever performs blocking
    // file I/O under the activity mutex! Point `Pending.hook_path` at a Unix FIFO with no writer:
    // if either call runs synchronous `capture_response_source` under `self.activity`, it blocks.
    let root = tempfile::tempdir().unwrap();
    let fifo_path = root.path().join("blocking_hooks.fifo");
    let c_fifo = std::ffi::CString::new(fifo_path.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);

    let prof_a = profile();
    let sink_a = Arc::new(CaptureModelSink {
        identity: prof_a.identity().clone(),
        models: Mutex::new(Vec::new()),
        usages: Mutex::new(Vec::new()),
        contexts: Mutex::new(Vec::new()),
    });
    let comp_a = Arc::new(AntigravityTurnCompletion::new(None, None));
    let reporting_a = prof_a.capture(sink_a).unwrap();
    let comp_a_clone = comp_a.clone();
    let fifo_for_task = fifo_path.clone();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let probe_cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let probe_cancelled_bg = probe_cancelled.clone();
    // Run the synchronous probe on a dedicated OS thread (not Tokio's blocking pool) so a RED
    // failure under unfixed blocking I/O fails cleanly within 250ms instead of hanging runtime drop.
    std::thread::spawn(move || {
        comp_a_clone.attach_model_reporting(
            reporting_a,
            AntigravityModelSource::Pending {
                hook_path: fifo_for_task,
                after_offset: 0,
                root: None,
                stored: None,
            },
        );
        if !probe_cancelled_bg.load(std::sync::atomic::Ordering::SeqCst) {
            comp_a_clone.observe_hooks(&[], None, true);
        }
        let _ = done_tx.send(());
    });
    let observe_done = tokio::time::timeout(std::time::Duration::from_millis(250), done_rx).await;
    if observe_done.is_err() {
        probe_cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
        // Unblock the synchronous FIFO open so the probe thread exits cleanly.
        let unblock_path = fifo_path.clone();
        std::thread::spawn(move || {
            let _ = std::fs::OpenOptions::new().write(true).open(&unblock_path);
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        panic!("R7 bug: attach_model_reporting/observe_hooks blocked on synchronous Pending file I/O under activity mutex");
    }
    // Also verify the activity mutex remained uncontended after Pending attach + observe_hooks.
    let _ = comp_a.observe_turn();

    // Part B: Real Pending -> no-source poll -> file-growth discovery -> Turn 1 model & usage
    //         reported through the production forwarder + AntigravityTurnCompletion.
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_agy_r7_pending".into());
    let paths = AntigravityNativeBridgePaths::new(&root.path().join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.path().join("brain");
    let conv_id = "conv-r7-pending";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.path().join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let prof_b = profile();
    let sink_b = Arc::new(CaptureModelSink {
        identity: prof_b.identity().clone(),
        models: Mutex::new(Vec::new()),
        usages: Mutex::new(Vec::new()),
        contexts: Mutex::new(Vec::new()),
    });
    let comp_b = Arc::new(AntigravityTurnCompletion::new(None, None));
    comp_b.attach_model_reporting(
        prof_b.capture(sink_b.clone()).unwrap(),
        AntigravityModelSource::Pending {
            hook_path: paths.hook_log_path.clone(),
            after_offset: 0,
            root: None,
            stored: None,
        },
    );

    // Poll 1: SessionStart WITHOUT transcriptPath (Pending stays Pending).
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":conv_id}})
        ),
    )
    .unwrap();
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(NoopEventSink),
        None,
        Some(comp_b.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert!(sink_b.models.lock().unwrap().is_empty());

    // Poll 2: transcript appears with Turn 1 answer + PreInvocation WITH transcriptPath.
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            json!({
                "step_index": 1,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "created_at": "2026-11-23T05:00:00Z",
                "model": "gemini-4-neon-high",
                "input_tokens": 777,
                "cache_read_tokens": 50,
                "output_tokens": 55,
                "content": "r7 pending answer"
            })
        ),
    )
    .unwrap();
    {
        let mut hf = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            hf,
            "{}",
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"r7 hi","transcriptPath":transcript_path.to_string_lossy()}})
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths.clone(),
        Arc::new(NoopEventSink),
        None,
        Some(comp_b.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(
        *sink_b.models.lock().unwrap(),
        vec!["gemini-4-neon-high".to_string()],
        "Pending production observer must discover source off-mutex and report Turn 1 model"
    );
    assert_eq!(*sink_b.usages.lock().unwrap(), vec![(777, 55)]);
    assert_eq!(*sink_b.contexts.lock().unwrap(), vec![827]);

    // Part C: Stale/invalidated owner safety — once invalidated, Pending resolution during a
    //         production forwarder pass must NOT publish, bind_native_root, or resurrect reporting
    //         even when a valid hook+transcript exists on disk.
    let store_c = Arc::new(Store::open(":memory:").await.unwrap());
    store_c.migrate().await.unwrap();
    let session_c = SessionId("s_agy_r7_stale".into());
    AntigravityRuntimeStateRepo::new(&store_c)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session_c.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.path().join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();
    let prof_c = profile();
    let sink_c = Arc::new(CaptureModelSink {
        identity: prof_c.identity().clone(),
        models: Mutex::new(Vec::new()),
        usages: Mutex::new(Vec::new()),
        contexts: Mutex::new(Vec::new()),
    });
    let comp_c = Arc::new(AntigravityTurnCompletion::new(None, None));
    comp_c.attach_model_reporting(
        prof_c.capture(sink_c.clone()).unwrap(),
        AntigravityModelSource::Pending {
            hook_path: paths.hook_log_path.clone(),
            after_offset: 0,
            root: None,
            stored: None,
        },
    );
    comp_c.invalidate();
    assert!(!comp_c.is_current());
    forward_once_with_observations_in_brain_root(
        store_c,
        session_c,
        paths,
        Arc::new(NoopEventSink),
        None,
        Some(comp_c.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert!(
        comp_c.model_byte_floor(&transcript_path).is_none(),
        "invalidated owner must never publish a discovered Pending model source"
    );
    assert!(sink_c.models.lock().unwrap().is_empty());
    assert!(sink_c.usages.lock().unwrap().is_empty());
}

#[tokio::test]
async fn daemon_resume_preserves_headless_acp_agy_session_id_mode_backend_and_cwd() {
    tokio::time::timeout(Duration::from_secs(30), async {
    use crate::cli::read_client::ReadClient;
    use nexus_contracts::Tier;

    struct ResumingMockAdapter {
        inner: nexus_agent::MockAdapter,
        resumed_id: Mutex<Option<String>>,
    }

    #[async_trait::async_trait]
    impl nexus_agent::Adapter for ResumingMockAdapter {
        async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
            self.inner.open_session().await
        }
        async fn resume(&self, native_session_id: &str) -> Result<(), nexus_common::NexusError> {
            *self.resumed_id.lock().unwrap() = Some(native_session_id.to_string());
            self.inner.resume(native_session_id).await
        }
        async fn inject(
            &self,
            prompt: String,
        ) -> Result<(), nexus_agent::adapter::AdapterInjectError> {
            self.inner.inject(prompt).await
        }
        async fn stream_updates(
            &self,
        ) -> Result<Vec<nexus_agent::adapter::StreamEvent>, nexus_common::NexusError> {
            self.inner.stream_updates().await
        }
        async fn acp_session_id(&self) -> Option<String> {
            self.resumed_id.lock().unwrap().clone()
        }
    }

    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("original-project");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let project_cwd_str = project_cwd.to_string_lossy().into_owned();

    let daemon_store =
        nexus_store::DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    // Register a hermetic fake ACP adapter for `agy` that records the exact launch cwd
    // and confirms the resumed native session root.
    let captured_cwds: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_for_factory = captured_cwds.clone();
    let mut registry = nexus_agent::AdapterRegistry::new();
    registry.register(
        &hid("agy"),
        Arc::new(move |ctx| {
            captured_for_factory.lock().unwrap().push(ctx.cwd.clone());
            Arc::new(ResumingMockAdapter {
                inner: nexus_agent::MockAdapter::new(),
                resumed_id: Mutex::new(None),
            })
        }),
    );

    let mut config = Config::default();
    config.revive_on_startup = false;
    let mut state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.session_mints = Arc::new(crate::daemon::session_mint::SessionMintService::in_memory());
    let readiness_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readiness_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let readiness_ready_hook = readiness_ready.clone();
    let readiness_calls_hook = readiness_calls.clone();
    state.set_revive_readiness_hook_for_test(Some(Arc::new(move || {
        readiness_calls_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let ready = readiness_ready_hook.load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if ready {
                Ok(())
            } else {
                Err("login_keyring_not_ready")
            }
        })
    })));
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session = SessionId("s_agy_acp_158".into());
    state
        .register_and_wake(
            &session,
            "a_agy_158",
            Some("ag158"),
            "default",
            hid("agy"),
            None,
            "ck_agy_158",
            Some(project_cwd_str.clone()),
            "acp",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_harness_session_id(&session, "conv-agy-acp-158")
        .await
        .unwrap();
    nexus_store::repos::IdentitySessions::new(&store)
        .upsert(nexus_store::repos::NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_agy_158".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some(project_cwd_str.clone()),
            native_resume_key: Some("conv-agy-acp-158".into()),
            client_key: Some("ck_agy_158".into()),
        })
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    // 1. `resume_revive_plan` preserves headless ACP + original project cwd.
    let resume_plan = read.resume_revive_plan("ag158").await.unwrap();
    assert_eq!(resume_plan.session_id, session);
    assert!(resume_plan.spawn.headless);
    assert_eq!(resume_plan.spawn.backend.as_deref(), Some("acp"));
    assert_eq!(
        resume_plan.spawn.cwd.as_deref(),
        Some(project_cwd_str.as_str())
    );
    assert_eq!(
        resume_plan.spawn.resume.as_deref(),
        Some("conv-agy-acp-158")
    );
    assert!(resume_plan.spawn.harness_args.is_empty());

    // 2a. When the desktop readiness prerequisite is denied, explicit resume must invoke the
    //     readiness hook and fail fast with the real prerequisite reason (never hanging 30s).
    let denied = state
        .launch_agent(resume_plan.spawn.clone(), "default", None)
        .await
        .expect_err("explicit resume must fail fast when readiness prerequisite is unavailable");
    assert!(
        denied.message.contains("login_keyring_not_ready"),
        "expected login_keyring_not_ready denial, got: {}",
        denied.message
    );
    assert_eq!(
        readiness_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "readiness hook must be invoked on explicit resume denial"
    );

    // 2b. Once readiness is satisfied, daemon `launch_agent` routes straight into in-place ACP
    //     revive preserving exact `session_id`, `transport=acp`, `mode=headless`, `backend=acp`,
    //     and original project `cwd`.
    readiness_ready.store(true, std::sync::atomic::Ordering::SeqCst);
    let launched = state
        .launch_agent(resume_plan.spawn, "default", None)
        .await
        .unwrap();
    assert_eq!(
        readiness_calls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "readiness hook must be invoked on successful explicit resume"
    );
    assert_eq!(
        launched.session_id, session,
        "T-158: daemon resume must preserve exact session_id so Gateway/Lens history stays intact"
    );

    let after_row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_row.transport.as_deref(), Some("acp"));
    assert_eq!(after_row.cwd.as_deref(), Some(project_cwd_str.as_str()));

    let capsule = nexus_store::repos::IdentitySessions::new(&store)
        .find(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capsule.mode, "headless");
    assert_eq!(capsule.backend.as_deref(), Some("acp"));
    assert_eq!(capsule.cwd.as_deref(), Some(project_cwd_str.as_str()));

    let cwds = captured_cwds.lock().unwrap().clone();
    assert_eq!(
        cwds,
        vec![Some(project_cwd_str.clone())],
        "ACP revive must launch in original project cwd, not rewrite to ~/.nexus/agents/.../sessions/..."
    );

    // 3. `attach_revive_plan` keeps explicit headed PTY upgrade behavior intact.
    let attach_plan = read.attach_revive_plan("ag158").await.unwrap();
    assert!(!attach_plan.spawn.headless);
    assert_eq!(attach_plan.spawn.backend.as_deref(), Some("pty"));
    assert_eq!(
        attach_plan.spawn.harness_args,
        vec!["--conversation".to_string(), "conv-agy-acp-158".to_string()]
    );
    })
    .await
    .expect("T-158 daemon resume test must finish within 30s");
}
