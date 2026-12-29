//! `CodexBridge` integration tests for the fresh-headed codex launch path.
//!
//! These tests use the hermetic fake app-server binary and create the rollout file that a real
//! codex TUI writes after its first turn. The bridge must discover that rollout, resume the
//! thread on its own JSON-RPC connection, bind injection, and forward notifications.

use std::sync::Arc;

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::AgentUpdateKind;
use nexus_harness_codex::{BridgeLaunchOptions, CodexAppServerClient, CodexBridge, SupervisorOpts};

const FAKE_BIN: &str = env!("CARGO_BIN_EXE_fake_codex_app_server");

struct ModelSink {
    profile: nexus_contracts::model_report::ModelProfileIdentity,
    root: std::sync::Mutex<Option<String>>,
    updates: std::sync::Mutex<Vec<nexus_contracts::model_report::NativeModelUpdate>>,
    closed: std::sync::atomic::AtomicBool,
}
impl nexus_contracts::model_report::ModelObservationSink for ModelSink {
    fn accepts_profile(
        &self,
        identity: &nexus_contracts::model_report::ModelProfileIdentity,
    ) -> bool {
        self.profile.matches(identity) && !self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            return false;
        }
        let mut captured = self.root.lock().unwrap();
        match captured.as_deref() {
            Some(old) => old == root,
            None => {
                *captured = Some(root.into());
                true
            }
        }
    }
    fn observe(&self, update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst)
            || self.root.lock().unwrap().as_deref() != Some(&update.native_session_id)
        {
            return false;
        }
        self.updates.lock().unwrap().push(update);
        true
    }
    fn revoke(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

fn captured_model() -> (Arc<ModelSink>, nexus_agent::adapter::NativeModelReporting) {
    let profile = nexus_harness_codex::app_server::model_reporting::profile();
    let sink = Arc::new(ModelSink {
        profile: profile.identity().clone(),
        root: Default::default(),
        updates: Default::default(),
        closed: Default::default(),
    });
    (sink.clone(), profile.capture(sink).unwrap())
}
fn model_payload(resume: bool) -> serde_json::Value {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../nexus/tests/fixtures/model_reporting/native.json"
    ))
    .unwrap();
    fixture["rows"]["codex.headed"]["events"][if resume { 1 } else { 0 }]["payload"].clone()
}

async fn check_native_model_binding(resume: bool) {
    use nexus_contracts::model_report::{ModelEvidenceField, ModelEvidenceValue};
    let dir = tempdir(if resume { "mr" } else { "ms" });
    let payload = model_payload(resume);
    let root = payload["thread"]["id"].as_str().unwrap().to_owned();
    if resume {
        write_rollout(&dir, &root);
    }
    let (sink, reporting) = captured_model();
    let bridge = CodexBridge::new();
    let session = SessionId("model-session".into());
    bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.into(),
                session_dir: dir.clone(),
                codex_home: Some(dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![(
                    if resume {
                        "FAKE_CODEX_RESUME_RESPONSE"
                    } else {
                        "FAKE_CODEX_START_RESPONSE"
                    }
                    .into(),
                    payload.to_string(),
                )],
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                model_reporting: Some(reporting.clone()),
                known_thread_id: resume.then(|| root.clone()),
                create_thread_if_missing: !resume,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let updates = sink.updates.lock().unwrap().clone();
    let current =
        bridge
            .transport()
            .with_current_model_binding(&session, &reporting, str::to_owned);
    let (_, foreign) = captured_model();
    let foreign_callback =
        bridge
            .transport()
            .with_current_model_binding(&session, &foreign, |_| true);
    bridge.kill(&session);
    let after_kill = bridge
        .transport()
        .with_current_model_binding(&session, &reporting, |_| true);
    let closed = sink.closed.load(std::sync::atomic::Ordering::SeqCst);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        updates.len(),
        1,
        "actual client response must reach captured model observer"
    );
    assert_eq!(updates[0].field, ModelEvidenceField::Configured);
    assert_eq!(updates[0].native_session_id, root);
    assert!(
        matches!(&updates[0].value,ModelEvidenceValue::Observed(value) if value.model_id=="gpt-astra" && value.provider_id.as_deref()==Some("fixture"))
    );
    assert_eq!(current, Some(root));
    assert_eq!(foreign_callback, None);
    assert_eq!(after_kill, None);
    assert!(closed, "native kill closes captured model admission");
}
#[tokio::test]
async fn native_model_start_uses_actual_client_and_exact_published_owner() {
    check_native_model_binding(false).await;
}
#[tokio::test]
async fn native_model_resume_uses_actual_client_and_exact_published_owner() {
    check_native_model_binding(true).await;
}

#[tokio::test]
async fn native_model_cancelled_setup_closes_before_any_late_response() {
    let dir = tempdir("mc");
    let payload = model_payload(true);
    let root = payload["thread"]["id"].as_str().unwrap().to_owned();
    write_rollout(&dir, &root);
    let entered = dir.join("entered");
    let release = dir.join("release");
    let (sink, reporting) = captured_model();
    let bridge = CodexBridge::new();
    let worker = bridge.clone();
    let session = SessionId("model-cancel".into());
    let worker_session = session.clone();
    let opts = SupervisorOpts {
        codex_exe: FAKE_BIN.into(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            ("FAKE_CODEX_RESUME_RESPONSE".into(), payload.to_string()),
            ("FAKE_CODEX_RESUME_GATE_THREAD".into(), root.clone()),
            (
                "FAKE_CODEX_RESUME_ENTERED".into(),
                entered.to_string_lossy().into(),
            ),
            (
                "FAKE_CODEX_RESUME_RELEASE".into(),
                release.to_string_lossy().into(),
            ),
        ],
    };
    let task = tokio::spawn(async move {
        worker
            .launch_with_options(
                worker_session,
                opts,
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    model_reporting: Some(reporting),
                    known_thread_id: Some(root),
                    ..Default::default()
                },
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !entered.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let closed_before_kill = sink.closed.load(std::sync::atomic::Ordering::SeqCst);
    std::fs::write(&release, b"release").unwrap();
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        closed_before_kill,
        "abandoned setup must close OLD observer before late native reply"
    );
    assert!(sink.updates.lock().unwrap().is_empty());
}

#[derive(Default)]
struct RecSink(tokio::sync::Mutex<Vec<WsEvent>>);

#[tokio::test]
async fn native_model_old_setup_reply_cannot_borrow_new_same_process_binding() {
    let dir = tempdir("mn");
    let old_payload = model_payload(true);
    let new_payload = model_payload(false);
    let old_root = old_payload["thread"]["id"].as_str().unwrap().to_owned();
    let new_root = new_payload["thread"]["id"].as_str().unwrap().to_owned();
    write_rollout(&dir, &old_root);
    let rollout = dir.join("codex-home/sessions/2026/06/rollout-test.jsonl");
    std::fs::rename(&rollout, rollout.with_file_name("rollout-old.jsonl")).unwrap();
    write_rollout(&dir, &new_root);
    let entered = dir.join("entered");
    let release = dir.join("release");
    let replied = dir.join("replied");
    let responses = serde_json::json!({old_root.clone():old_payload,new_root.clone():new_payload});
    let opts = SupervisorOpts {
        codex_exe: FAKE_BIN.into(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            ("FAKE_CODEX_RESUME_RESPONSES".into(), responses.to_string()),
            ("FAKE_CODEX_RESUME_GATE_THREAD".into(), old_root.clone()),
            (
                "FAKE_CODEX_RESUME_ENTERED".into(),
                entered.to_string_lossy().into(),
            ),
            (
                "FAKE_CODEX_RESUME_RELEASE".into(),
                release.to_string_lossy().into(),
            ),
            (
                "FAKE_CODEX_RESUME_REPLIED".into(),
                replied.to_string_lossy().into(),
            ),
        ],
    };
    let session = SessionId("model-new-wins".into());
    let bridge = CodexBridge::new();
    let (old_sink, old_reporting) = captured_model();
    let worker = bridge.clone();
    let worker_session = session.clone();
    let old_options = opts.clone();
    let captured = old_reporting.clone();
    let old = tokio::spawn(async move {
        worker
            .launch_with_options(
                worker_session,
                old_options,
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    model_reporting: Some(captured),
                    known_thread_id: Some(old_root),
                    ..Default::default()
                },
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !entered.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let original_pid = bridge.process_ledger(&session).unwrap().os_pid;
    let (new_sink, new_reporting) = captured_model();
    let new = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        bridge.launch_with_options(
            session.clone(),
            opts,
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                model_reporting: Some(new_reporting.clone()),
                known_thread_id: Some(new_root.clone()),
                ..Default::default()
            },
        ),
    )
    .await;
    let new_before_old_release = matches!(&new, Ok(Ok(_)));
    let replacement_pid = bridge.process_ledger(&session).map(|ids| ids.os_pid);
    std::fs::write(&release, b"release").unwrap();
    let old_reply_attempted = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !replied.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    let old = tokio::time::timeout(std::time::Duration::from_secs(5), old).await;
    let old_callback =
        bridge
            .transport()
            .with_current_model_binding(&session, &old_reporting, |_| true);
    let new_callback =
        bridge
            .transport()
            .with_current_model_binding(&session, &new_reporting, str::to_owned);
    let old_closed = old_sink.closed.load(std::sync::atomic::Ordering::SeqCst);
    let new_open = !new_sink.closed.load(std::sync::atomic::Ordering::SeqCst);
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(dir);
    assert!(
        new_before_old_release,
        "NEW binding must complete while OLD native response is parked"
    );
    assert_eq!(
        replacement_pid,
        Some(original_pid),
        "binding replacement reuses the same native process"
    );
    assert!(
        old_reply_attempted,
        "server attempted OLD response only after NEW completed"
    );
    assert!(matches!(old, Ok(Ok(Err(_)))));
    assert!(old_closed);
    assert!(new_open);
    assert!(old_sink.updates.lock().unwrap().is_empty());
    assert_eq!(new_sink.updates.lock().unwrap().len(), 1);
    assert_eq!(old_callback, None);
    assert_eq!(new_callback, Some(new_root));
}

#[async_trait]
impl EventSink for RecSink {
    async fn emit(&self, event: WsEvent) {
        self.0.lock().await.push(event);
    }
}

fn tempdir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "ncb-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ));
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}

fn write_rollout(session_dir: &std::path::Path, thread_id: &str) {
    let rollout_dir = session_dir
        .join("codex-home")
        .join("sessions")
        .join("2026")
        .join("06");
    std::fs::create_dir_all(&rollout_dir).expect("create rollout dir");
    let rollout = rollout_dir.join("rollout-test.jsonl");
    let first_line = serde_json::json!({
        "type": "session_meta",
        "payload": { "id": thread_id }
    });
    std::fs::write(&rollout, format!("{first_line}\n")).expect("write rollout");
}

#[tokio::test]
async fn same_directory_prelisten_cleanup_cannot_unlink_replacement() {
    assert_same_directory_retirement(false).await;
}

#[tokio::test]
async fn same_directory_listening_candidate_cannot_be_adopted_then_killed_by_old_owner() {
    assert_same_directory_retirement(true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn replacement_waits_for_registered_child_retirement_before_same_path_adoption() {
    let dir = tempdir("registered-retirement");
    let entered = dir.join("retiring");
    let release = dir.join("release");
    let bridge = CodexBridge::new();
    let session = SessionId("registered-retirement".into());
    let mut opts = SupervisorOpts {
        codex_exe: FAKE_BIN.into(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            (
                "FAKE_CODEX_TERM_ENTERED".into(),
                entered.to_string_lossy().into(),
            ),
            (
                "FAKE_CODEX_TERM_RELEASE".into(),
                release.to_string_lossy().into(),
            ),
        ],
    };
    bridge
        .launch_with_options(
            session.clone(),
            opts.clone(),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let old_pid = bridge.process_ledger(&session).unwrap().os_pid;
    assert!(bridge.kill(&session));
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !entered.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    opts.env.clear();
    let ready = Arc::new(tokio::sync::Notify::new());
    let mut new = tokio::spawn({
        let bridge = bridge.clone();
        let session = session.clone();
        let ready = ready.clone();
        async move {
            ready.notify_one();
            bridge
                .launch_with_options(
                    session,
                    opts,
                    Arc::new(RecSink::default()),
                    BridgeLaunchOptions {
                        create_thread_if_missing: true,
                        ..Default::default()
                    },
                )
                .await
        }
    });
    ready.notified().await;
    let early = tokio::time::timeout(std::time::Duration::from_millis(100), &mut new).await;
    let overtook = early.is_ok();
    std::fs::write(release, b"release").unwrap();
    let socket = if let Ok(result) = early {
        result.unwrap().unwrap()
    } else {
        new.await.unwrap().unwrap()
    };
    let replacement_pid = bridge.process_ledger(&session).map(|ids| ids.os_pid);
    let usable = CodexAppServerClient::connect(&socket, "control").await;
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(dir);
    assert!(
        !overtook,
        "replacement adopted a child whose registered shutdown had not finished"
    );
    assert!(replacement_pid.is_some_and(|pid| pid != old_pid));
    assert!(usable.is_ok());
}

async fn assert_same_directory_retirement(listening: bool) {
    let dir = tempdir("same-directory-retirement");
    let entered = dir.join("entered");
    let release = dir.join("release");
    let bridge = CodexBridge::new();
    let session = SessionId("same-directory-retirement".into());
    let old = tokio::spawn({
        let bridge = bridge.clone();
        let session = session.clone();
        let dir = dir.clone();
        let entered = entered.clone();
        let release = release.clone();
        async move {
            bridge
                .launch_with_options(
                    session,
                    SupervisorOpts {
                        codex_exe: FAKE_BIN.into(),
                        session_dir: dir.clone(),
                        codex_home: Some(dir.join("home")),
                        model: None,
                        bus_mcp: None,
                        mcp_hub: None,
                        cwd: None,
                        env: vec![
                            (
                                if listening {
                                    "FAKE_CODEX_PROBE_ENTERED"
                                } else {
                                    "FAKE_CODEX_START_ENTERED"
                                }
                                .into(),
                                entered.to_string_lossy().into(),
                            ),
                            (
                                if listening {
                                    "FAKE_CODEX_PROBE_RELEASE"
                                } else {
                                    "FAKE_CODEX_START_RELEASE"
                                }
                                .into(),
                                release.to_string_lossy().into(),
                            ),
                        ],
                    },
                    Arc::new(RecSink::default()),
                    BridgeLaunchOptions {
                        create_thread_if_missing: true,
                        ..Default::default()
                    },
                )
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !entered.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(!bridge.has(&session));
    bridge.kill(&session);
    let socket = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        bridge.launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.into(),
                session_dir: dir.clone(),
                codex_home: Some(dir.join("home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![],
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    std::fs::write(release, b"release").unwrap();
    assert!(tokio::time::timeout(std::time::Duration::from_secs(3), old)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    let usable = CodexAppServerClient::connect(&socket, "replacement-control").await;
    let owns_replacement = bridge.process_ledger(&session).is_some();
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(dir);
    assert!(
        usable.is_ok(),
        "old cleanup removed the current physical endpoint"
    );
    assert!(
        owns_replacement,
        "replacement adopted an unregistered retiring child"
    );
}

#[tokio::test]
async fn kill_before_handle_publication_revokes_old_setup_without_harming_replacement() {
    let old_dir = tempdir("prehandle-old");
    let new_dir = tempdir("prehandle-new");
    let entered = old_dir.join("entered");
    let release = old_dir.join("release");
    let bridge = CodexBridge::new();
    let session = SessionId("prehandle-same-session".into());
    let old = tokio::spawn({
        let bridge = bridge.clone();
        let session = session.clone();
        let old_dir = old_dir.clone();
        let entered = entered.clone();
        let release = release.clone();
        async move {
            bridge
                .launch_with_options(
                    session,
                    SupervisorOpts {
                        codex_exe: FAKE_BIN.into(),
                        session_dir: old_dir.clone(),
                        codex_home: Some(old_dir.join("home")),
                        model: None,
                        bus_mcp: None,
                        mcp_hub: None,
                        cwd: None,
                        env: vec![
                            (
                                "FAKE_CODEX_START_ENTERED".into(),
                                entered.to_string_lossy().into(),
                            ),
                            (
                                "FAKE_CODEX_START_RELEASE".into(),
                                release.to_string_lossy().into(),
                            ),
                        ],
                    },
                    Arc::new(RecSink::default()),
                    BridgeLaunchOptions {
                        create_thread_if_missing: true,
                        ..Default::default()
                    },
                )
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !entered.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(!bridge.has(&session));
    bridge.kill(&session);
    bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.into(),
                session_dir: new_dir.clone(),
                codex_home: Some(new_dir.join("home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![],
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let replacement_pid = bridge.process_ledger(&session).unwrap().os_pid;
    std::fs::write(&release, b"release").unwrap();
    let old_result = tokio::time::timeout(std::time::Duration::from_secs(3), old)
        .await
        .unwrap()
        .unwrap();
    let actual_pid = bridge.process_ledger(&session).unwrap().os_pid;
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(old_dir);
    let _ = std::fs::remove_dir_all(new_dir);
    assert!(
        old_result.is_err(),
        "revoked pre-handle setup published after replacement"
    );
    assert_eq!(
        actual_pid, replacement_pid,
        "stale setup replaced or cleaned up the new handle"
    );
}

#[tokio::test]
async fn launch_discovers_rollout_binds_transport_and_forwards_notifications() {
    let session_dir = tempdir("launch");
    let sink = Arc::new(RecSink::default());
    let bridge = CodexBridge::new();
    let session = SessionId("test-codex-bridge".into());

    let sock_path = bridge
        .launch(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.to_string(),
                session_dir: session_dir.clone(),
                codex_home: Some(session_dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![],
            },
            sink.clone() as Arc<dyn EventSink>,
        )
        .await
        .expect("bridge launch should start fake app-server");

    assert!(
        bridge.has(&session),
        "bridge should track the launched session immediately"
    );

    write_rollout(&session_dir, "fake-thread");

    let transport = bridge.transport();
    let bind_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while !transport.is_bound(&session) {
        assert!(
            tokio::time::Instant::now() < bind_deadline,
            "bridge did not bind transport after rollout discovery"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let driver = CodexAppServerClient::connect(&sock_path, "driver")
        .await
        .expect("driver client should connect");
    driver
        .turn_start("fake-thread", "go")
        .await
        .expect("turn_start should succeed");

    let event_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let got = sink.0.lock().await.clone();
        if got.iter().any(|e| {
            matches!(
                e,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::Text,
                    ..
                }
            )
        }) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < event_deadline,
            "timed out waiting for Text AgentUpdate; got events: {got:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    assert!(
        bridge.kill(&session),
        "kill should remove the launched session"
    );
    assert!(
        !bridge.has(&session),
        "killed session should no longer be tracked"
    );
    let _ = std::fs::remove_dir_all(&session_dir);
}

#[tokio::test]
async fn fresh_launch_can_create_and_bind_an_injectable_thread_immediately() {
    let session_dir = tempdir("eager-thread");
    let sink = Arc::new(RecSink::default());
    let bridge = CodexBridge::new();
    let session = SessionId("test-codex-eager-thread".into());

    bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.to_string(),
                session_dir: session_dir.clone(),
                codex_home: Some(session_dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: Some(session_dir.clone()),
                env: vec![],
            },
            sink as Arc<dyn EventSink>,
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..BridgeLaunchOptions::default()
            },
        )
        .await
        .expect("fresh bridge launch should create its initial thread");

    assert_eq!(
        bridge.transport().bound_thread_id(&session).as_deref(),
        Some("fake-thread"),
        "a fresh headed session must accept Nexus delivery before a human types in the TUI"
    );

    assert!(bridge.kill(&session));
    let _ = std::fs::remove_dir_all(session_dir);
}

#[tokio::test]
async fn launch_reports_discovered_thread_id_for_persistence() {
    let session_dir = tempdir("thread-callback");
    let sink = Arc::new(RecSink::default());
    let bridge = CodexBridge::new();
    let session = SessionId("test-codex-thread-callback".into());
    let seen = Arc::new(tokio::sync::Mutex::new(Vec::<(SessionId, String)>::new()));
    let seen_cb = seen.clone();

    let _sock_path = bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.to_string(),
                session_dir: session_dir.clone(),
                codex_home: Some(session_dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![],
            },
            sink.clone() as Arc<dyn EventSink>,
            BridgeLaunchOptions {
                known_thread_id: None,
                on_thread_discovered: Some(Arc::new(move |session, thread_id| {
                    let seen = seen_cb.clone();
                    Box::pin(async move {
                        seen.lock().await.push((session, thread_id));
                    })
                })),
                ..BridgeLaunchOptions::default()
            },
        )
        .await
        .expect("bridge launch should start fake app-server");

    write_rollout(&session_dir, "persist-me-thread");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let got = seen.lock().await.clone();
        if got == vec![(session.clone(), "persist-me-thread".to_string())] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for thread persistence callback; got {got:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    assert!(bridge.kill(&session));
    let _ = std::fs::remove_dir_all(&session_dir);
}

#[tokio::test]
async fn launch_with_known_thread_rebinds_existing_bound_session_when_thread_differs() {
    let session_dir = tempdir("known-rebind");
    let sink = Arc::new(RecSink::default());
    let bridge = CodexBridge::new();
    let session = SessionId("test-codex-known-rebind".into());

    let sock_path = bridge
        .launch(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.to_string(),
                session_dir: session_dir.clone(),
                codex_home: Some(session_dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![],
            },
            sink.clone() as Arc<dyn EventSink>,
        )
        .await
        .expect("bridge launch should start fake app-server");

    write_rollout(&session_dir, "thread-one");

    let transport = bridge.transport();
    let first_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while transport.bound_thread_id(&session).as_deref() != Some("thread-one") {
        assert!(
            tokio::time::Instant::now() < first_deadline,
            "bridge did not bind initial thread"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    write_rollout(&session_dir, "thread-two");
    let resumed_sock_path = bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.to_string(),
                session_dir: session_dir.clone(),
                codex_home: Some(session_dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![],
            },
            sink.clone() as Arc<dyn EventSink>,
            BridgeLaunchOptions {
                known_thread_id: Some("thread-two".to_string()),
                ..BridgeLaunchOptions::default()
            },
        )
        .await
        .expect("known-thread launch should reuse the live app-server");

    assert_eq!(
        resumed_sock_path, sock_path,
        "same app-server socket is reused"
    );

    assert_eq!(
        transport.bound_thread_id(&session).as_deref(),
        Some("thread-two"),
        "known-thread launch must not return before rebinding an existing live bridge"
    );

    assert!(bridge.kill(&session));
    let _ = std::fs::remove_dir_all(&session_dir);
}

#[tokio::test]
async fn launch_with_known_thread_id_binds_from_existing_codex_home() {
    let session_dir = tempdir("known-thread");
    let external_session_dir = tempdir("known-thread-source");
    let external_codex_home = external_session_dir.join("codex-home");
    write_rollout(&external_session_dir, "known-thread");
    let sink = Arc::new(RecSink::default());
    let bridge = CodexBridge::new();
    let session = SessionId("test-codex-known-thread".into());

    let _sock_path = bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.to_string(),
                session_dir: session_dir.clone(),
                codex_home: Some(session_dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![],
            },
            sink.clone() as Arc<dyn EventSink>,
            BridgeLaunchOptions {
                known_thread_id: Some("known-thread".to_string()),
                resume_codex_homes: vec![external_codex_home],
                on_thread_discovered: None,
                ..BridgeLaunchOptions::default()
            },
        )
        .await
        .expect("bridge launch should start fake app-server");

    let transport = bridge.transport();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while !transport.is_bound(&session) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "bridge did not bind known thread without rollout"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    assert!(bridge.kill(&session));
    let _ = std::fs::remove_dir_all(&session_dir);
    let _ = std::fs::remove_dir_all(&external_session_dir);
}

#[tokio::test]
async fn launch_with_known_thread_returns_only_after_transport_binding() {
    let session_dir = tempdir("known-thread-ready");
    let external_session_dir = tempdir("known-thread-ready-source");
    let external_codex_home = external_session_dir.join("codex-home");
    write_rollout(&external_session_dir, "known-thread-ready");
    let bridge = CodexBridge::new();
    let session = SessionId("test-codex-known-thread-ready".into());

    let _sock_path = bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.to_string(),
                session_dir: session_dir.clone(),
                codex_home: Some(session_dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![("FAKE_CODEX_RESUME_DELAY_MS".into(), "250".into())],
            },
            Arc::new(RecSink::default()) as Arc<dyn EventSink>,
            BridgeLaunchOptions {
                known_thread_id: Some("known-thread-ready".to_string()),
                resume_codex_homes: vec![external_codex_home],
                ..BridgeLaunchOptions::default()
            },
        )
        .await
        .expect("known-thread launch should bind before returning");

    assert_eq!(
        bridge.transport().bound_thread_id(&session).as_deref(),
        Some("known-thread-ready"),
        "known-thread launch returned before publishing the exact transport binding"
    );

    assert!(bridge.kill(&session));
    let _ = std::fs::remove_dir_all(&session_dir);
    let _ = std::fs::remove_dir_all(&external_session_dir);
}

#[tokio::test(flavor = "current_thread")]
async fn publish_revive_fences_on_thread_discovered_callback_on_retire_with_unretired_mirror() {
    for retire_first in [false, true] {
        struct Scratch(std::path::PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let dir = Scratch(std::path::PathBuf::from(format!(
            "/tmp/nx-r4-{}-{retire_first}",
            std::process::id()
        )));
        let _ = std::fs::remove_dir_all(&dir.0);
        std::fs::create_dir(&dir.0).unwrap();
        write_rollout(&dir.0, "r4-revive-thread");
        let bridge = CodexBridge::new();
        let session = SessionId("s_r4_callback".into());
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = calls.clone();
        let u = bridge
            .spawn_unpublished_revive(
                SupervisorOpts {
                    codex_exe: FAKE_BIN.into(),
                    session_dir: dir.0.clone(),
                    codex_home: Some(dir.0.join("codex-home")),
                    model: None,
                    bus_mcp: None,
                    mcp_hub: None,
                    cwd: None,
                    env: vec![],
                },
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some("r4-revive-thread".into()),
                    on_thread_discovered: Some(Arc::new(move |_, _| {
                        let count = count.clone();
                        Box::pin(async move {
                            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        })
                    })),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        bridge.publish_revive(session.clone(), u).await.unwrap();
        // No await/yield between publication and retirement: callback's first poll is still pending.
        if retire_first {
            assert!(bridge.kill(&session));
        }
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        let observed = calls.load(std::sync::atomic::Ordering::SeqCst);
        if !retire_first {
            assert!(bridge.kill(&session));
        }
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        assert_eq!(
            observed,
            usize::from(!retire_first),
            "retired={retire_first}: retired binding must not start a late thread persistence callback"
        );
    }
}

#[cfg(target_os = "linux")]
async fn check_group_cleanup_after_exit(drop_bridge: bool) {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, Instant};
    let dir = tempdir("group-exit");
    let wrapper = dir.join("with-child");
    std::fs::write(
        &wrapper,
        "#!/bin/sh\nsleep 45 &\necho $! > \"$DESCENDANT_FILE\"\nexec \"$FAKE_SERVER\" \"$@\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    let bridge = CodexBridge::new();
    let session = SessionId("external-root-exit".into());
    let descendant_file = dir.join("descendant");
    bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: wrapper.to_str().unwrap().into(),
                session_dir: dir.clone(),
                codex_home: Some(dir.join("home")),
                mcp_hub: None,
                cwd: None,
                bus_mcp: None,
                model: None,
                env: vec![
                    ("FAKE_SERVER".into(), FAKE_BIN.into()),
                    (
                        "DESCENDANT_FILE".into(),
                        descendant_file.to_str().unwrap().into(),
                    ),
                ],
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let root = bridge.process_ledger(&session).unwrap().os_pid;
    let child: u32 = std::fs::read_to_string(descendant_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let state = || {
        let stat = std::fs::read_to_string(format!("/proc/{child}/stat")).ok()?;
        let mut fields = stat.rsplit_once(") ")?.1.split_whitespace();
        let state = fields.next()?.chars().next()?;
        let group = fields.nth(1)?.parse::<u32>().ok()?;
        (group == root).then_some(state)
    };
    assert!(matches!(state(), Some(s) if s != 'Z'));
    assert!(std::process::Command::new("kill")
        .args(["-TERM", &root.to_string()])
        .status()
        .unwrap()
        .success());
    let transport = bridge.transport();
    let deadline = Instant::now() + Duration::from_secs(3);
    while transport.owned_process_alive(&session) != Some(false) {
        assert!(
            Instant::now() < deadline,
            "external root exit was not observed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    if drop_bridge {
        drop(bridge);
    } else {
        assert!(bridge.kill_and_wait(&session).await);
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while matches!(state(), Some(s) if s != 'Z') && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let leaked = matches!(state(), Some(s) if s != 'Z');
    if leaked {
        let _ = std::process::Command::new("kill")
            .args(["-KILL", &child.to_string()])
            .status();
    }
    std::fs::remove_dir_all(dir).unwrap();
    assert!(
        !leaked,
        "same-group descendant survived retirement after the root exit probe"
    );
    assert!(
        !std::path::Path::new(&format!("/proc/{root}")).exists(),
        "owned root must be reaped"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shutdown_cleans_group_after_external_root_exit() {
    check_group_cleanup_after_exit(false).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn drop_cleans_group_after_external_root_exit() {
    check_group_cleanup_after_exit(true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn shared_codex_app_server_isolates_threads_refuses_foreign_auth_and_survives_single_agent_kill(
) {
    let root = tempdir("t624-shared");
    let shared_dir = nexus_harness_codex::CodexAppServer::shared_dir_for_state_dir(&root);
    let codex_home_a = root.join("codex-home-main");
    let codex_home_foreign = root.join("codex-home-foreign");
    let cwd_a = root.join("workspace-alpha");
    let cwd_b = root.join("workspace-beta");
    for d in [
        &shared_dir,
        &codex_home_a,
        &codex_home_foreign,
        &cwd_a,
        &cwd_b,
    ] {
        std::fs::create_dir_all(d).unwrap();
    }
    let req_log = root.join("requests.jsonl");
    let argv_probe = root.join("argv.json");
    let env_probe = root.join("env.json");
    let cwd_probe = root.join("cwd.txt");

    let bridge = CodexBridge::new();
    let s_alpha = SessionId("s_shared_alpha".into());
    let s_beta = SessionId("s_shared_beta".into());
    let s_foreign = SessionId("s_shared_foreign".into());
    let s_nocwd = SessionId("s_shared_nocwd".into());

    // Fail-closed: shared launch without explicit cwd is refused before starting any server.
    let nocwd_err = bridge
        .launch_with_options(
            s_nocwd.clone(),
            SupervisorOpts {
                mcp_hub: None,
                codex_exe: FAKE_BIN.into(),
                session_dir: shared_dir.clone(),
                codex_home: Some(codex_home_a.clone()),
                model: None,
                bus_mcp: None,
                cwd: None,
                env: vec![("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into())],
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("shared launch without cwd must fail closed");
    assert!(
        nocwd_err.to_string().contains("cwd"),
        "expected cwd refusal error, got: {nocwd_err}"
    );

    let shared_test_env = |name: &str, sid: &str, key: &str| {
        vec![
            ("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into()),
            ("FAKE_CODEX_UNIQUE_THREADS".into(), "1".into()),
            (
                "FAKE_CODEX_REQUEST_LOG".into(),
                req_log.to_string_lossy().into(),
            ),
            (
                "FAKE_CODEX_ARGV_PROBE".into(),
                argv_probe.to_string_lossy().into(),
            ),
            (
                "FAKE_CODEX_ENV_PROBE".into(),
                env_probe.to_string_lossy().into(),
            ),
            (
                "FAKE_CODEX_CWD_PROBE".into(),
                cwd_probe.to_string_lossy().into(),
            ),
            ("NEXUS_NAME".into(), name.into()),
            ("NEXUS_SESSION_ID".into(), sid.into()),
            ("NEXUS_AGENT_ID".into(), format!("a_{name}")),
            ("NEXUS_PROJECT".into(), "default".into()),
            ("NEXUS_CLIENT_KEY".into(), key.into()),
            ("NEXUS_AGENT".into(), "codex".into()),
            ("NEXUS_TIER".into(), String::new()),
            ("NEXUS_HOME".into(), root.to_string_lossy().into()),
        ]
    };

    let sock_a = bridge
        .launch_with_options(
            s_alpha.clone(),
            SupervisorOpts {
                mcp_hub: None,
                codex_exe: FAKE_BIN.into(),
                session_dir: shared_dir.clone(),
                codex_home: Some(codex_home_a.clone()),
                model: Some("gpt-5-alpha".into()),
                bus_mcp: Some(nexus_harness_codex::BusMcp {
                    command: "/usr/bin/nexus".into(),
                    args: vec![
                        "mcp".into(),
                        "--as".into(),
                        "alpha".into(),
                        "--client-key".into(),
                        "key-alpha".into(),
                    ],
                }),
                cwd: Some(cwd_a.clone()),
                env: shared_test_env("alpha", &s_alpha.0, "key-alpha"),
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch alpha on shared server");

    let sock_b = bridge
        .launch_with_options(
            s_beta.clone(),
            SupervisorOpts {
                mcp_hub: None,
                codex_exe: FAKE_BIN.into(),
                session_dir: shared_dir.clone(),
                codex_home: Some(codex_home_a.clone()),
                model: Some("gpt-5-beta".into()),
                bus_mcp: Some(nexus_harness_codex::BusMcp {
                    command: "/usr/bin/nexus".into(),
                    args: vec![
                        "mcp".into(),
                        "--as".into(),
                        "beta".into(),
                        "--client-key".into(),
                        "key-beta".into(),
                    ],
                }),
                cwd: Some(cwd_b.clone()),
                env: shared_test_env("beta", &s_beta.0, "key-beta"),
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                launch_args: vec!["--ask-for-approval".into(), "on-request".into()],
                ..Default::default()
            },
        )
        .await
        .expect("launch beta on SAME shared server");

    // Both agents MUST share the exact same socket and OS PID, with distinct threads.
    assert_eq!(sock_a, sock_b);
    let pid_a = bridge
        .process_ledger(&s_alpha)
        .expect("alpha ledger")
        .os_pid;
    let pid_b = bridge.process_ledger(&s_beta).expect("beta ledger").os_pid;
    assert_eq!(pid_a, pid_b, "alpha and beta must share ONE app-server PID");
    assert!(bridge.is_shared_session(&s_alpha));
    assert!(bridge.is_shared_session(&s_beta));
    let tid_a = bridge
        .transport()
        .bound_thread_id(&s_alpha)
        .expect("alpha thread");
    let tid_b = bridge
        .transport()
        .bound_thread_id(&s_beta)
        .expect("beta thread");
    assert_ne!(tid_a, tid_b, "alpha and beta must get distinct threads");

    // Verify ZERO per-agent identity leaked into the shared server process argv, env, or cwd.
    let argv: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(&argv_probe).unwrap()).unwrap();
    let argv_joined = argv.join(" ");
    assert!(!argv_joined.contains("key-alpha"));
    assert!(!argv_joined.contains("gpt-5-alpha"));
    assert!(!argv_joined.contains("developer_instructions"));
    assert!(!argv_joined.contains("mcp_servers.nexus-bus"));
    let proc_env: std::collections::BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(&env_probe).unwrap()).unwrap();
    for forbidden in [
        "NEXUS_NAME",
        "NEXUS_SESSION_ID",
        "NEXUS_AGENT_ID",
        "NEXUS_CLIENT_KEY",
        "NEXUS_PROJECT",
        "NEXUS_TIER",
    ] {
        assert!(
            !proc_env.contains_key(forbidden),
            "shared server process must NOT inherit per-agent env {forbidden}"
        );
    }
    assert_eq!(
        std::fs::canonicalize(std::fs::read_to_string(&cwd_probe).unwrap().trim()).unwrap(),
        std::fs::canonicalize(&shared_dir).unwrap(),
        "shared server cwd must be shared_dir, not agent alpha workspace"
    );

    // Verify per-thread thread/start params carry distinct isolated cwd, model, policy,
    // developerInstructions, mcp_servers.nexus-bus, and shell_environment_policy.set!
    let requests: Vec<serde_json::Value> = std::fs::read_to_string(&req_log)
        .unwrap()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .filter(|v: &serde_json::Value| v["method"] == "thread/start")
        .collect();
    assert_eq!(requests.len(), 2, "expected 2 thread/start requests");
    let p_a = &requests[0]["params"];
    let p_b = &requests[1]["params"];
    assert_eq!(p_a["cwd"].as_str(), Some(cwd_a.to_str().unwrap()));
    assert_eq!(p_b["cwd"].as_str(), Some(cwd_b.to_str().unwrap()));
    assert_eq!(p_a["model"].as_str(), Some("gpt-5-alpha"));
    assert_eq!(p_b["model"].as_str(), Some("gpt-5-beta"));
    assert_eq!(p_a["approvalPolicy"].as_str(), Some("never"));
    assert_eq!(p_b["approvalPolicy"].as_str(), Some("on-request"));
    assert!(p_a["developerInstructions"]
        .as_str()
        .unwrap()
        .contains("You are alpha"));
    assert!(p_b["developerInstructions"]
        .as_str()
        .unwrap()
        .contains("You are beta"));
    assert_eq!(
        p_a["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"].as_str(),
        Some("key-alpha")
    );
    assert_eq!(
        p_b["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"].as_str(),
        Some("key-beta")
    );
    assert!(p_a["config"]["mcp_servers"]["nexus-bus"]["args"]
        .to_string()
        .contains("key-alpha"));
    assert!(p_b["config"]["mcp_servers"]["nexus-bus"]["args"]
        .to_string()
        .contains("key-beta"));

    // Fail-closed CODEX_HOME auth isolation: foreign CODEX_HOME MUST be refused!
    let auth_err = bridge
        .launch_with_options(
            s_foreign.clone(),
            SupervisorOpts {
                mcp_hub: None,
                codex_exe: FAKE_BIN.into(),
                session_dir: shared_dir.clone(),
                codex_home: Some(codex_home_foreign.clone()),
                model: None,
                bus_mcp: None,
                cwd: Some(cwd_a.clone()),
                env: shared_test_env("foreign", &s_foreign.0, "key-foreign"),
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("foreign CODEX_HOME must be refused fail-closed on shared server");
    assert!(
        auth_err.to_string().contains("CODEX_HOME"),
        "expected CODEX_HOME auth refusal, got: {auth_err}"
    );

    // Single-agent kill_and_wait MUST NOT kill the shared server or disrupt sibling beta!
    assert!(bridge.kill_and_wait(&s_alpha).await);
    assert!(!bridge.has(&s_alpha));
    assert!(bridge.has(&s_beta));
    assert_eq!(
        bridge.transport().owned_process_alive(&s_beta),
        Some(true),
        "shared server must stay alive after killing only sibling alpha"
    );
    assert!(
        nexus_common::process_ids::runtime_process_ids_for_pid(pid_a).is_some(),
        "shared app-server OS process must survive single-agent kill"
    );

    // Clean daemon shutdown of non-scoped shared server terminates it cleanly.
    bridge.finalize_for_shutdown().await;
    assert!(
        nexus_common::process_ids::runtime_process_ids_for_pid(pid_a).is_none(),
        "finalize_for_shutdown must terminate non-scoped shared server"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn shared_app_server_kill_and_wait_interrupts_active_turn_and_preserves_sibling() {
    let root = tempdir("t624-active");
    let shared_dir = root.join("codex-app-server");
    let cwd_a = root.join("work-alpha");
    let cwd_b = root.join("work-beta");
    let codex_home = root.join("codex-home");
    for d in [&shared_dir, &cwd_a, &cwd_b, &codex_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    let req_log = root.join("requests.jsonl");
    // Script a long-running native turn that emits `turn/started` + delta WITHOUT `turn/completed`
    // so alpha remains actively running until explicitly interrupted by `kill_and_wait`.
    let active_script = serde_json::json!([
        { "method": "turn/started", "params": { "threadId": "THREAD_ID", "turn": { "id": "t1" } } },
        { "method": "item/agentMessage/delta", "params": { "threadId": "THREAD_ID", "turnId": "t1", "itemId": "i1", "delta": "working" } }
    ])
    .to_string();

    let mut base_env: Vec<(String, String)> = vec![
        // Keep fake servers test-owned so shutdown reaps them instead of detaching a scope.
        ("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into()),
        (
            "FAKE_CODEX_REQUEST_LOG".into(),
            req_log.display().to_string(),
        ),
        ("FAKE_CODEX_SCRIPT".into(), active_script),
        ("FAKE_CODEX_UNIQUE_THREADS".into(), "1".into()),
        ("FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS".into(), "1".into()),
    ];
    let make_env = |name: &str, sid: &str, key: &str| {
        let mut env = base_env.clone();
        env.extend([
            ("NEXUS_NAME".into(), name.into()),
            ("NEXUS_SESSION_ID".into(), sid.into()),
            ("NEXUS_CLIENT_KEY".into(), key.into()),
        ]);
        env
    };

    let bridge = CodexBridge::new();
    let s_alpha = SessionId("s_shared_kill_alpha".into());
    let s_beta = SessionId("s_shared_kill_beta".into());
    let sink_alpha = Arc::new(RecSink::default());
    let sink_beta = Arc::new(RecSink::default());

    bridge
        .launch_with_options(
            s_alpha.clone(),
            SupervisorOpts {
                mcp_hub: None,
                codex_exe: FAKE_BIN.into(),
                session_dir: shared_dir.clone(),
                codex_home: Some(codex_home.clone()),
                model: None,
                bus_mcp: None,
                cwd: Some(cwd_a.clone()),
                env: make_env("alpha", &s_alpha.0, "key-alpha"),
            },
            sink_alpha.clone(),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch alpha on shared server");

    bridge
        .launch_with_options(
            s_beta.clone(),
            SupervisorOpts {
                mcp_hub: None,
                codex_exe: FAKE_BIN.into(),
                session_dir: shared_dir.clone(),
                codex_home: Some(codex_home.clone()),
                model: None,
                bus_mcp: None,
                cwd: Some(cwd_b.clone()),
                env: make_env("beta", &s_beta.0, "key-beta"),
            },
            sink_beta.clone(),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch beta on shared server");

    let pid_shared = bridge
        .process_ledger(&s_alpha)
        .expect("shared ledger")
        .os_pid;
    let tid_alpha = bridge
        .transport()
        .bound_thread_id(&s_alpha)
        .expect("alpha thread id");
    let tid_beta = bridge
        .transport()
        .bound_thread_id(&s_beta)
        .expect("beta thread id");
    assert_ne!(tid_alpha, tid_beta, "fixture must bind two native threads");

    // Start a long-running native turn on alpha directly on the shared socket.
    let sock_path = shared_dir.join("codex.sock");
    let driver = CodexAppServerClient::connect(&sock_path, "test-driver")
        .await
        .expect("connect driver client to shared server");
    driver
        .turn_start(&tid_alpha, "long running alpha task")
        .await
        .expect("start active turn on alpha");

    // Wait until alpha's tracker observes the active native turn `t1` while beta remains idle.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !bridge.transport().active_turn_sessions().contains(&s_alpha) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "alpha never observed active native turn"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !bridge.transport().active_turn_sessions().contains(&s_beta),
        "beta must remain idle"
    );

    // Explicit kill_and_wait on alpha MUST interrupt alpha's active native turn, await terminal
    // settlement, return true, and preserve beta + the shared server!
    assert!(
        bridge.kill_and_wait(&s_alpha).await,
        "kill_and_wait must confirm native turn retirement on alpha"
    );
    assert!(!bridge.has(&s_alpha));
    assert!(bridge.has(&s_beta));
    assert_eq!(bridge.transport().owned_process_alive(&s_beta), Some(true));
    assert!(
        nexus_common::process_ids::runtime_process_ids_for_pid(pid_shared).is_some(),
        "shared app-server OS process must survive sibling alpha active-turn kill"
    );

    // Verify exact `turn/interrupt` targeted ONLY alpha's `(threadId, turnId)` and NEVER beta.
    let interrupts: Vec<serde_json::Value> = std::fs::read_to_string(&req_log)
        .unwrap()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .filter(|v: &serde_json::Value| v["method"] == "turn/interrupt")
        .collect();
    assert_eq!(interrupts.len(), 1, "expected exactly 1 turn/interrupt");
    assert_eq!(
        interrupts[0]["params"]["threadId"].as_str(),
        Some(tid_alpha.as_str())
    );
    assert_eq!(interrupts[0]["params"]["turnId"].as_str(), Some("t1"));
    assert_ne!(
        interrupts[0]["params"]["threadId"].as_str(),
        Some(tid_beta.as_str())
    );

    // Verify beta remains live and able to start a native turn on the surviving shared server.
    driver
        .turn_start(&tid_beta, "beta still works")
        .await
        .expect("beta turn_start must succeed after alpha kill");

    // Now test fail-closed behavior when native `turn/interrupt` is refused on a second shared server.
    bridge.finalize_for_shutdown().await;
    assert!(
        nexus_common::process_ids::runtime_process_ids_for_pid(pid_shared).is_none(),
        "finalize_for_shutdown must reap the first test-owned shared server"
    );
    let root_err = tempdir("t624-shared-kill-failclosed");
    let shared_err_dir = root_err.join("codex-app-server");
    let cwd_err = root_err.join("work");
    let home_err = root_err.join("codex-home");
    for d in [&shared_err_dir, &cwd_err, &home_err] {
        std::fs::create_dir_all(d).unwrap();
    }
    base_env.push(("FAKE_CODEX_INTERRUPT_ERROR".into(), "1".into()));
    let bridge_err = CodexBridge::new();
    let s_refused = SessionId("s_shared_kill_refused".into());
    let mut err_env = base_env;
    err_env.extend([
        ("NEXUS_NAME".into(), "refused".into()),
        ("NEXUS_SESSION_ID".into(), s_refused.0.clone()),
        ("NEXUS_CLIENT_KEY".into(), "key-refused".into()),
    ]);
    bridge_err
        .launch_with_options(
            s_refused.clone(),
            SupervisorOpts {
                mcp_hub: None,
                codex_exe: FAKE_BIN.into(),
                session_dir: shared_err_dir.clone(),
                codex_home: Some(home_err.clone()),
                model: None,
                bus_mcp: None,
                cwd: Some(cwd_err.clone()),
                env: err_env,
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch refused-interrupt session");
    let pid_refused = bridge_err
        .process_ledger(&s_refused)
        .expect("refused shared ledger")
        .os_pid;
    let tid_refused = bridge_err
        .transport()
        .bound_thread_id(&s_refused)
        .expect("refused thread id");
    let driver_err =
        CodexAppServerClient::connect(&shared_err_dir.join("codex.sock"), "test-driver-err")
            .await
            .expect("connect error driver");
    driver_err
        .turn_start(&tid_refused, "stuck active turn")
        .await
        .expect("start stuck turn");
    let deadline_err = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !bridge_err
        .transport()
        .active_turn_sessions()
        .contains(&s_refused)
    {
        assert!(tokio::time::Instant::now() < deadline_err);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !bridge_err.kill_and_wait(&s_refused).await,
        "kill_and_wait MUST fail closed (false) when native turn/interrupt is refused"
    );
    assert!(
        bridge_err.has(&s_refused),
        "a refused retirement must retain its captured owner for retry"
    );
    assert!(bridge_err.transport().is_bound(&s_refused));
    assert!(bridge_err
        .transport()
        .active_turn_sessions()
        .contains(&s_refused));
    assert_eq!(
        bridge_err.transport().owned_process_alive(&s_refused),
        Some(true)
    );

    bridge_err.finalize_for_shutdown().await;
    assert!(
        nexus_common::process_ids::runtime_process_ids_for_pid(pid_refused).is_none(),
        "finalize_for_shutdown must reap the refused-interrupt test-owned shared server"
    );
    let _ = std::fs::remove_dir_all(root);
    let _ = std::fs::remove_dir_all(root_err);
}

#[cfg(unix)]
struct SharedRetirementFixture {
    root: std::path::PathBuf,
    bridge: CodexBridge,
    alpha: SessionId,
    beta: SessionId,
    alpha_thread: String,
    beta_thread: String,
    pid: u32,
}

#[cfg(unix)]
impl SharedRetirementFixture {
    async fn new(tag: &str, gate_start: bool) -> Self {
        let root = tempdir(tag);
        let shared = root.join("codex-app-server");
        let home = root.join("codex-home");
        let work_a = root.join("alpha");
        let work_b = root.join("beta");
        for path in [&shared, &home, &work_a, &work_b] {
            std::fs::create_dir_all(path).unwrap();
        }
        let script = serde_json::json!([
            {"method":"turn/started", "params":{"threadId":"THREAD_ID", "turn":{"id":"t1"}}},
            {"method":"item/agentMessage/delta", "params":{"threadId":"THREAD_ID", "turnId":"t1", "itemId":"i1", "delta":"working"}}
        ]).to_string();
        let mut env = vec![
            ("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into()),
            ("FAKE_CODEX_UNIQUE_THREADS".into(), "1".into()),
            ("FAKE_CODEX_SCRIPT".into(), script),
            ("FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS".into(), "1".into()),
            (
                "FAKE_CODEX_REQUEST_LOG".into(),
                root.join("requests.jsonl").display().to_string(),
            ),
            (
                "FAKE_CODEX_INTERRUPT_ENTERED".into(),
                root.join("interrupt-entered").display().to_string(),
            ),
            (
                "FAKE_CODEX_INTERRUPT_RELEASE".into(),
                root.join("interrupt-release").display().to_string(),
            ),
        ];
        if gate_start {
            env.extend([
                (
                    "FAKE_CODEX_TURN_ENTERED".into(),
                    root.join("start-entered").display().to_string(),
                ),
                (
                    "FAKE_CODEX_TURN_RELEASE".into(),
                    root.join("start-release").display().to_string(),
                ),
            ]);
        }
        let bridge = CodexBridge::new();
        let alpha = SessionId(format!("s_{tag}_alpha"));
        let beta = SessionId(format!("s_{tag}_beta"));
        for (session, cwd) in [(&alpha, &work_a), (&beta, &work_b)] {
            bridge
                .launch_with_options(
                    session.clone(),
                    SupervisorOpts {
                        mcp_hub: None,
                        codex_exe: FAKE_BIN.into(),
                        session_dir: shared.clone(),
                        codex_home: Some(home.clone()),
                        model: None,
                        bus_mcp: None,
                        cwd: Some(cwd.clone()),
                        env: env.clone(),
                    },
                    Arc::new(RecSink::default()),
                    BridgeLaunchOptions {
                        create_thread_if_missing: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        let alpha_thread = bridge.transport().bound_thread_id(&alpha).unwrap();
        let beta_thread = bridge.transport().bound_thread_id(&beta).unwrap();
        assert_ne!(alpha_thread, beta_thread);
        let pid = bridge.process_ledger(&alpha).unwrap().os_pid;
        assert_eq!(bridge.process_ledger(&beta).unwrap().os_pid, pid);
        Self {
            root,
            bridge,
            alpha,
            beta,
            alpha_thread,
            beta_thread,
            pid,
        }
    }

    async fn wait_file(&self, name: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !self.root.join(name).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("native gate {name} was never entered"));
    }

    fn release(&self, name: &str) {
        std::fs::write(self.root.join(name), b"release").unwrap();
    }

    async fn wait_active(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !self
                .bridge
                .transport()
                .active_turn_sessions()
                .contains(&self.alpha)
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("native alpha turn must become visible to its captured owner");
    }

    fn assert_owner_and_peer_retained(&self) {
        assert!(
            self.bridge.has(&self.alpha),
            "unsettled retirement lost alpha owner"
        );
        assert!(
            self.bridge.transport().is_bound(&self.alpha),
            "unsettled retirement detached alpha input binding"
        );
        self.assert_peer_alive();
    }

    fn assert_peer_alive(&self) {
        assert!(self.bridge.has(&self.beta));
        assert!(self.bridge.transport().is_bound(&self.beta));
        assert_eq!(
            self.bridge.transport().owned_process_alive(&self.beta),
            Some(true)
        );
        assert!(nexus_common::process_ids::runtime_process_ids_for_pid(self.pid).is_some());
    }

    fn assert_exact_alpha_interrupt(&self) {
        let rows: Vec<serde_json::Value> =
            std::fs::read_to_string(self.root.join("requests.jsonl"))
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str(line).ok())
                .filter(|row: &serde_json::Value| row["method"] == "turn/interrupt")
                .collect();
        assert_eq!(
            rows.len(),
            1,
            "retirement must send exactly one native interrupt"
        );
        assert_eq!(rows[0]["params"]["threadId"], self.alpha_thread);
        assert_eq!(rows[0]["params"]["turnId"], "t1");
        assert_ne!(rows[0]["params"]["threadId"], self.beta_thread);
    }

    async fn finish(&self) {
        self.assert_peer_alive();
        assert!(!self.bridge.has(&self.alpha));
        assert!(!self.bridge.transport().is_bound(&self.alpha));
        self.assert_exact_alpha_interrupt();
        // Exercise beta's real native connection after alpha's interrupt/settlement.
        let driver = CodexAppServerClient::connect(
            &self.root.join("codex-app-server/codex.sock"),
            "r3-peer-proof",
        )
        .await
        .unwrap();
        driver
            .turn_start(&self.beta_thread, "beta remains usable")
            .await
            .unwrap();
        self.bridge.finalize_for_shutdown().await;
    }
}

#[cfg(unix)]
impl Drop for SharedRetirementFixture {
    fn drop(&mut self) {
        // Keep assertion failures from leaving this private fake app-server alive.
        self.release("start-release");
        self.release("interrupt-release");
        self.bridge.kill_all();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn shared_sync_kill_interrupts_active_exact_owner_before_detaching() {
    let fixture = SharedRetirementFixture::new("r3-sync", false).await;
    let driver = CodexAppServerClient::connect(
        &fixture.root.join("codex-app-server/codex.sock"),
        "r3-active-driver",
    )
    .await
    .unwrap();
    driver
        .turn_start(&fixture.alpha_thread, "active alpha")
        .await
        .unwrap();
    fixture.wait_active().await;
    assert!(
        fixture.bridge.kill(&fixture.alpha),
        "kill acknowledges scheduling, not native completion"
    );
    fixture.wait_file("interrupt-entered").await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    fixture.assert_owner_and_peer_retained();
    assert!(fixture
        .bridge
        .transport()
        .active_turn_sessions()
        .contains(&fixture.alpha));
    fixture.release("interrupt-release");
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while fixture.bridge.has(&fixture.alpha) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("scheduled kill never completed native retirement");
    fixture.finish().await;
}

#[cfg(unix)]
#[tokio::test]
async fn shared_kill_waits_for_admitted_start_response_then_interrupts_and_settles() {
    let fixture = SharedRetirementFixture::new("r3-start", true).await;
    let prompt = tokio::spawn({
        let transport = fixture.bridge.transport();
        let alpha = fixture.alpha.clone();
        async move {
            transport
                .prompt(&alpha, "admitted operator prompt".into())
                .await
        }
    });
    fixture.wait_file("start-entered").await;
    assert!(
        !prompt.is_finished(),
        "fake gate must hold the native turn/start response"
    );
    let mut retirement = tokio::spawn({
        let bridge = fixture.bridge.clone();
        let alpha = fixture.alpha.clone();
        async move { bridge.kill_and_wait(&alpha).await }
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut retirement)
            .await
            .is_err(),
        "a native-admitted start cannot be declared idle before its response/started evidence"
    );
    fixture.assert_owner_and_peer_retained();
    fixture.release("start-release");
    fixture.wait_file("interrupt-entered").await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    fixture.assert_owner_and_peer_retained();
    assert!(
        !retirement.is_finished(),
        "RPC acknowledgement without settlement cannot retire the owner"
    );
    fixture.release("interrupt-release");
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), retirement)
            .await
            .unwrap()
            .unwrap()
    );
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), prompt)
        .await
        .unwrap()
        .unwrap();
    fixture.finish().await;
}

#[cfg(unix)]
#[tokio::test]
async fn shared_cancelled_admitted_start_never_reports_false_idle_retirement() {
    let fixture = SharedRetirementFixture::new("r3-cancel", true).await;
    let prompt = tokio::spawn({
        let transport = fixture.bridge.transport();
        let alpha = fixture.alpha.clone();
        async move {
            transport
                .prompt(&alpha, "cancel caller after native admission".into())
                .await
        }
    });
    fixture.wait_file("start-entered").await;
    prompt.abort();
    assert!(prompt.await.unwrap_err().is_cancelled());
    let mut retirement = tokio::spawn({
        let bridge = fixture.bridge.clone();
        let alpha = fixture.alpha.clone();
        async move { bridge.kill_and_wait(&alpha).await }
    });
    let refused_early =
        match tokio::time::timeout(std::time::Duration::from_millis(100), &mut retirement).await {
            Ok(outcome) => {
                assert!(
                    !outcome.unwrap(),
                    "cancelled caller is not proof the native start never happened"
                );
                true
            }
            Err(_) => false,
        };
    fixture.assert_owner_and_peer_retained();
    fixture.release("start-release");
    fixture.wait_active().await;
    if refused_early {
        retirement = tokio::spawn({
            let bridge = fixture.bridge.clone();
            let alpha = fixture.alpha.clone();
            async move { bridge.kill_and_wait(&alpha).await }
        });
    }
    fixture.wait_file("interrupt-entered").await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    fixture.assert_owner_and_peer_retained();
    fixture.release("interrupt-release");
    assert!(
        !tokio::time::timeout(std::time::Duration::from_secs(5), retirement)
            .await
            .unwrap()
            .unwrap(),
        "native terminal cannot invent the cancelled caller's missing correlated start receipt"
    );
    fixture.assert_owner_and_peer_retained();
    fixture.assert_exact_alpha_interrupt();
    assert!(
        !fixture
            .bridge
            .transport()
            .active_turn_sessions()
            .contains(&fixture.alpha),
        "the exact native terminal must settle even while its uncertain receipt stays fenced"
    );
    assert!(fixture
        .bridge
        .transport()
        .prompt(&fixture.alpha, "must remain fenced".into())
        .await
        .is_err());
    // Conservative retirement refusal retains alpha's observer/binding; use whole-fixture
    // shutdown rather than pretending a single-agent detach succeeded.
    let driver = CodexAppServerClient::connect(
        &fixture.root.join("codex-app-server/codex.sock"),
        "r3-cancel-peer-proof",
    )
    .await
    .unwrap();
    driver
        .turn_start(&fixture.beta_thread, "beta remains usable")
        .await
        .unwrap();
    fixture.bridge.finalize_for_shutdown().await;
}

#[cfg(unix)]
fn read_json_lines(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .collect()
}

#[cfg(unix)]
fn reconcile_agent_opts(
    shared_dir: &std::path::Path,
    codex_home: &std::path::Path,
    cwd: &std::path::Path,
    req_log: &std::path::Path,
    effective_probe: &std::path::Path,
    extra_env: &[(&str, &str)],
    name: &str,
    sid: &str,
    key: &str,
) -> SupervisorOpts {
    let mut env = vec![
        ("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into()),
        (
            "FAKE_CODEX_REQUEST_LOG".into(),
            req_log.display().to_string(),
        ),
        (
            "FAKE_CODEX_EFFECTIVE_CONFIG_PROBE".into(),
            effective_probe.display().to_string(),
        ),
        ("FAKE_CODEX_UNIQUE_THREADS".into(), "1".into()),
        ("NEXUS_NAME".into(), name.into()),
        ("NEXUS_SESSION_ID".into(), sid.into()),
        ("NEXUS_AGENT_ID".into(), format!("a_{name}")),
        ("NEXUS_PROJECT".into(), "default".into()),
        ("NEXUS_CLIENT_KEY".into(), key.into()),
        ("NEXUS_AGENT".into(), "codex".into()),
        ("NEXUS_TIER".into(), "peer".into()),
    ];
    for (k, v) in extra_env {
        env.push(((*k).into(), (*v).into()));
    }
    SupervisorOpts {
        mcp_hub: None,
        codex_exe: FAKE_BIN.into(),
        session_dir: shared_dir.to_path_buf(),
        codex_home: Some(codex_home.to_path_buf()),
        model: Some("gpt-5-codex".into()),
        bus_mcp: Some(nexus_harness_codex::BusMcp {
            command: "/usr/local/bin/nexus".into(),
            args: vec![
                "mcp".into(),
                "--name".into(),
                name.into(),
                "--key".into(),
                key.into(),
            ],
        }),
        cwd: Some(cwd.to_path_buf()),
        env,
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stale_loaded_idle_thread_reloads_and_applies_identity_and_mcp_config() {
    let root = tempdir("t997-stale-idle");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-bravo");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-stale-idle";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    // Start a shared app-server via bridge1 (owning the fake process), then simulate a bare
    // external thread/resume (e.g. TUI or pre-T-997 daemon) loading `tid` without `config`.
    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor on shared server");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    let bare_client = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-tui")
        .await
        .unwrap();
    bare_client.thread_resume(tid).await.unwrap();
    drop(bare_client);

    let before_probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert!(
        before_probe["loaded"][tid].is_null(),
        "pre-loaded bare thread must start without Nexus config: {before_probe}"
    );

    // Clear request log before daemon-restart revive so we observe exact revive RPCs.
    std::fs::write(&req_log, "").unwrap();

    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_bravo".into());
    let peer_opts = reconcile_agent_opts(
        &shared_dir,
        &codex_home,
        &cwd,
        &req_log,
        &effective_probe,
        &[],
        "bravo",
        &s_peer.0,
        "key-bravo-v1",
    );
    let unpublished = bridge2
        .adopt_unpublished_revive_with_timeout_base(
            peer_opts,
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
            std::time::Duration::from_secs(10),
        )
        .await
        .expect("adopt revive")
        .expect("shared server must be adopted");
    bridge2
        .publish_revive(s_peer.clone(), unpublished)
        .await
        .expect("publish revive");

    let methods: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .filter(|m| m != "initialize")
        .collect();
    assert_eq!(
        methods,
        vec![
            "thread/loaded/list",
            "thread/resume",
            "thread/archive",
            "thread/unarchive",
            "thread/resume",
        ],
        "stale already-loaded idle thread must reconcile via archive -> unarchive -> cold resume"
    );

    let after_probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        after_probe["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_NAME"].as_str(),
        Some("bravo"),
        "cold resume after archive/unarchive must apply shell_environment_policy: {after_probe}"
    );
    assert_eq!(
        after_probe["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"].as_str(),
        Some("key-bravo-v1")
    );
    assert!(
        after_probe["loaded"][tid]["mcp_servers"]["nexus-bus"]["args"]
            .to_string()
            .contains("key-bravo-v1"),
        "cold resume must apply per-thread nexus-bus MCP config: {after_probe}"
    );
    assert_eq!(
        after_probe["archived"],
        serde_json::json!([]),
        "thread must not remain archived after reload"
    );

    let state = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_peer)
        .await
        .unwrap()
        .expect("runtime state persisted");
    let digest = state
        .launch_config_digest
        .expect("launch_config_digest must be persisted after verified load");
    assert_eq!(digest.len(), 64);
    assert!(!digest.contains("key-bravo-v1"));

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn healthy_surviving_thread_with_matching_digest_does_not_reload() {
    let root = tempdir("t997-healthy-skip");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-alpha");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_alpha = SessionId("s_t997_alpha".into());
    let alpha_opts = reconcile_agent_opts(
        &shared_dir,
        &codex_home,
        &cwd,
        &req_log,
        &effective_probe,
        &[],
        "alpha",
        &s_alpha.0,
        "key-alpha-v1",
    );
    bridge1
        .launch_with_options(
            s_alpha.clone(),
            alpha_opts.clone(),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("launch alpha");
    let tid = bridge1
        .transport()
        .bound_thread_id(&s_alpha)
        .expect("created thread id");
    write_rollout(&root, &tid);
    let server_pid = bridge1
        .process_ledger(&s_alpha)
        .expect("shared server pid")
        .os_pid;

    let persisted_before = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_alpha)
        .await
        .unwrap()
        .expect("row persisted")
        .launch_config_digest
        .expect("digest persisted after thread/start");

    // Simulate daemon restart adopting the same surviving shared server with identical config.
    std::fs::write(&req_log, "").unwrap();
    let bridge2 = CodexBridge::new();
    let unpublished = bridge2
        .adopt_unpublished_revive_with_timeout_base(
            alpha_opts,
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.clone()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
            std::time::Duration::from_secs(10),
        )
        .await
        .expect("adopt revive")
        .expect("shared server adopted");
    bridge2
        .publish_revive(s_alpha.clone(), unpublished)
        .await
        .expect("publish revive");

    let methods: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .filter(|m| m != "initialize")
        .collect();
    assert_eq!(
        methods,
        vec!["thread/loaded/list", "thread/resume"],
        "matching launch_config_digest must NOT archive/unarchive a healthy thread"
    );

    let persisted_after = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_alpha)
        .await
        .unwrap()
        .unwrap()
        .launch_config_digest
        .unwrap();
    assert_eq!(persisted_before, persisted_after);

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn config_changed_revive_reloads_and_rotates_effective_config() {
    let root = tempdir("t997-config-rotate");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-alpha");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_alpha = SessionId("s_t997_rotate".into());
    bridge1
        .launch_with_options(
            s_alpha.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "alpha",
                &s_alpha.0,
                "key-v1",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("launch alpha v1");
    let tid = bridge1
        .transport()
        .bound_thread_id(&s_alpha)
        .expect("created thread id");
    write_rollout(&root, &tid);
    let server_pid = bridge1
        .process_ledger(&s_alpha)
        .expect("shared server pid")
        .os_pid;

    let initial_digest = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_alpha)
        .await
        .unwrap()
        .unwrap()
        .launch_config_digest
        .unwrap();

    std::fs::write(&req_log, "").unwrap();
    let bridge2 = CodexBridge::new();
    let unpublished = bridge2
        .adopt_unpublished_revive_with_timeout_base(
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "alpha",
                &s_alpha.0,
                "key-v2",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.clone()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
            std::time::Duration::from_secs(10),
        )
        .await
        .expect("adopt revive v2")
        .expect("shared server adopted");
    bridge2
        .publish_revive(s_alpha.clone(), unpublished)
        .await
        .expect("publish revive v2");

    let methods: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .filter(|m| m != "initialize")
        .collect();
    assert_eq!(
        methods,
        vec![
            "thread/loaded/list",
            "thread/resume",
            "thread/archive",
            "thread/unarchive",
            "thread/resume",
        ]
    );

    let probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe["loaded"][&tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"].as_str(),
        Some("key-v2")
    );
    assert!(probe["loaded"][&tid]["mcp_servers"]["nexus-bus"]["args"]
        .to_string()
        .contains("key-v2"));

    let rotated_digest = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_alpha)
        .await
        .unwrap()
        .unwrap()
        .launch_config_digest
        .unwrap();
    assert_ne!(initial_digest, rotated_digest);
    assert!(!rotated_digest.contains("key-v2"));

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn stale_active_thread_defers_reload_without_archiving() {
    let root = tempdir("t997-stale-active");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-active");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-stale-active";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let active_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "active" },
            "turns": [
                { "id": "turn-live-1", "status": "inProgress", "items": [] }
            ]
        }
    })
    .to_string();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_active_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[("FAKE_CODEX_RESUME_RESPONSE", &active_resume)],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    let bare_client = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-tui")
        .await
        .unwrap();
    bare_client.thread_resume(tid).await.unwrap();
    drop(bare_client);

    std::fs::write(&req_log, "").unwrap();
    let bridge2 = CodexBridge::new();
    let s_active = SessionId("s_t997_active".into());
    let unpublished = bridge2
        .adopt_unpublished_revive_with_timeout_base(
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_active.0,
                "key-bravo-active",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
            std::time::Duration::from_secs(10),
        )
        .await
        .expect("adopt active thread")
        .expect("shared server adopted");
    bridge2
        .publish_revive(s_active.clone(), unpublished)
        .await
        .expect("publish active thread");

    let methods: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .filter(|m| m != "initialize")
        .collect();
    assert_eq!(
        methods,
        vec!["thread/loaded/list", "thread/resume"],
        "active turn must NEVER be interrupted by thread/archive"
    );
    assert!(
        bridge2
            .transport()
            .active_turn_sessions()
            .contains(&s_active),
        "active turn must remain tracked after deferred config reload"
    );
    let state = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_active)
        .await
        .unwrap()
        .expect("runtime state persisted");
    assert!(
        state.launch_config_digest.is_none(),
        "deferred reload must leave launch_config_digest unset so the next idle revive reconciles it"
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
async fn wait_for_path_exists(path: &std::path::Path) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {}",
            path.display()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn incomplete_loaded_list_fails_closed_without_persisting_digest() {
    let root = tempdir("t997-r1-incomplete");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r1");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r1-loaded-stale";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let mode_file = root.join("loaded_list_mode.txt");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r1_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[(
                    "FAKE_CODEX_LOADED_LIST_MODE_FILE",
                    mode_file.to_str().unwrap(),
                )],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    // Pre-load `tid` bare (without Nexus config) so the server genuinely holds a stale entry.
    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-r1")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_one_bravo".into());
    for mode in [
        "unsupported",
        "malformed_missing_data",
        "malformed_entry",
        "malformed_cursor",
        "repeated_cursor",
        "page_cap",
    ] {
        std::fs::write(&mode_file, mode).unwrap();
        let err = bridge2
            .launch_with_options(
                s_peer.clone(),
                reconcile_agent_opts(
                    &shared_dir,
                    &codex_home,
                    &cwd,
                    &req_log,
                    &effective_probe,
                    &[],
                    "bravo",
                    &s_peer.0,
                    "key-bravo-r1",
                ),
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some(tid.into()),
                    runtime_store: Some(store.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect_err(&format!(
                "mode {mode} must fail closed on incomplete inventory"
            ));
        assert!(
            err.to_string().contains("incomplete"),
            "mode {mode} should report incomplete inventory: {err}"
        );
        assert!(
            !bridge2.transport().is_bound(&s_peer),
            "mode {mode} must not install a usable binding"
        );
        let persisted = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
            .find_by_runtime_id(&s_peer)
            .await
            .unwrap()
            .and_then(|row| row.launch_config_digest);
        assert!(
            persisted.is_none(),
            "mode {mode} must never persist a verified launch_config_digest"
        );
    }

    // Positive control: once complete inventory returns, reload succeeds and persists digest.
    let _ = std::fs::remove_file(&mode_file);
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-r1",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("complete inventory reload must succeed");
    assert!(bridge2.transport().is_bound(&s_peer));
    let probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-bravo-r1"
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn active_turn_deferral_fences_steer_and_reconciles_before_successor_turn() {
    deferred_mail_reconciliation_case(false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn archive_timeout_must_not_dead_letter_unsubmitted_mail() {
    deferred_mail_reconciliation_case(true).await;
}

#[cfg(unix)]
async fn deferred_mail_reconciliation_case(hold_archive_reply: bool) {
    use nexus_contracts::{
        AgentTurnExecutionPort, BatchCounts, DispatchPort, InjectError, Kind, Message, MessageId,
        NexusBatch, ProjectId, Provenance, Scope,
    };
    use nexus_dispatch::{AgentRegistry, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps};
    use std::time::Duration;

    let root = tempdir("t997-r2-deferred");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r2");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r2-active";
    write_rollout(&root, tid);
    // Adoption pins a concrete rollout path. Seed it at the same path where the
    // fake app-server will append the native user-input record on turn/start.
    std::fs::rename(
        codex_home.join("sessions/2026/06/rollout-test.jsonl"),
        codex_home.join(format!("sessions/rollout-{tid}.jsonl")),
    )
    .unwrap();
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let resume_file = root.join("resume_response.json");
    let complete_file = root.join("complete_active.json");
    let turn_cfg_log = root.join("turn_start_configs.jsonl");
    let archive_entered = root.join("archive-entered");
    let archive_release = root.join("archive-release");
    let unarchive_fail = root.join("unarchive-fail");
    if hold_archive_reply {
        std::fs::write(&unarchive_fail, b"fail").unwrap();
    } else {
        std::fs::write(&archive_release, "").unwrap();
    }
    let completed = serde_json::json!({
        "method": "turn/completed",
        "params": { "threadId": "THREAD_ID", "turnId": "t1" }
    });
    let turn_scripts = serde_json::json!({
        (tid): [[{
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID", "turnId": "t1",
                "item": {
                    "type": "userMessage", "id": "native-t1197",
                    "content": [{
                        "type": "text",
                        "text": "<nexus id=\"m_t1197_deferred\">deliver only under the reconciled configuration</nexus>"
                    }]
                }
            }
        }, completed.clone()], [completed]]
    })
    .to_string();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let active_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "active" },
            "turns": [
                { "id": "turn-live-r2", "status": "inProgress", "items": [] }
            ]
        }
    });
    let idle_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "idle" },
            "turns": [
                { "id": "turn-live-r2", "status": "completed", "items": [] }
            ]
        }
    });
    std::fs::write(&resume_file, active_resume.to_string()).unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r2_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_RESUME_RESPONSE_FILE",
                        resume_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_COMPLETE_ACTIVE_FILE",
                        complete_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                    ("FAKE_CODEX_THREAD_SCRIPTS", &turn_scripts),
                    (
                        "FAKE_CODEX_ARCHIVE_ENTERED",
                        archive_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_RELEASE",
                        archive_release.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                        unarchive_fail.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    // Pre-load `tid` with stale config (`key-old`) so we can assert it is NEVER used on successor.
    let stale_client = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "stale-r2")
        .await
        .unwrap();
    let stale_cfg =
        nexus_harness_codex::app_server::thread_launch_config_from_opts(&reconcile_agent_opts(
            &shared_dir,
            &codex_home,
            &cwd,
            &req_log,
            &effective_probe,
            &[],
            "bravo",
            "s_bridge_two_bravo",
            "key-old",
        ));
    stale_client
        .thread_resume_with_config_timeout(
            tid,
            Some(cwd.to_str().unwrap()),
            nexus_harness_codex::CodexPolicy::Autonomous,
            &stale_cfg,
            std::time::Duration::from_secs(10),
        )
        .await
        .unwrap();
    drop(stale_client);

    // Revive with NEW config (`key-new`) while `turn-live-r2` is active.
    std::fs::write(&req_log, "").unwrap();
    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_two_bravo".into());
    let rec = Arc::new(RecSink::default());
    let unpublished = bridge2
        .adopt_unpublished_revive_with_timeout_base(
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-new",
            ),
            rec.clone(),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
            std::time::Duration::from_secs(10),
        )
        .await
        .expect("adopt active thread")
        .expect("shared server adopted");
    bridge2
        .publish_revive(s_peer.clone(), unpublished)
        .await
        .expect("publish active thread");

    // While the active turn is still running, steers and prompt admissions must be visibly refused.
    let dummy_event = WsEvent::AgentUpdate {
        session_id: s_peer.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({ "text": "blocked" }),
    };
    let steer_err = bridge2
        .transport()
        .steer_observed(
            &s_peer,
            "must not steer stale turn".into(),
            Arc::new(RecSink::default()),
            dummy_event.clone(),
        )
        .await
        .expect_err("steer must be refused while config reconciliation is pending");
    assert!(steer_err.message.contains("reconciliation is pending"));
    assert!(!steer_err.message.starts_with("headed_pre_entry_deferred:"));
    let admit_err = bridge2
        .transport()
        .admit_operator_prompt(
            &s_peer,
            "must not steer via operator prompt".into(),
            Arc::new(RecSink::default()),
            dummy_event.clone(),
        )
        .await
        .expect_err("active operator prompt must be refused while reconciliation is pending");
    assert!(admit_err.message.contains("reconciliation is pending"));
    assert!(!admit_err.message.starts_with("headed_pre_entry_deferred:"));
    let queue_err = bridge2
        .transport()
        .queue_prompt_observed(
            &s_peer,
            "must not steer via bus queue".into(),
            Arc::new(RecSink::default()),
            dummy_event.clone(),
        )
        .await
        .expect_err("active bus prompt must be refused while reconciliation is pending");
    assert!(queue_err.message.contains("reconciliation is pending"));
    assert!(queue_err.message.starts_with("headed_pre_entry_deferred:"));
    // If dispatch sampled idle just before the adopted turn appeared, its observed
    // start port must return the typed equivalent without waiting under an inbox claim.
    let idle_route = tokio::time::timeout(
        Duration::from_secs(1),
        bridge2.transport().inject_turn_observed(
            &s_peer,
            &NexusBatch {
                counts: BatchCounts {
                    dms: 0,
                    thread: 0,
                    total: 0,
                },
                dms: vec![],
                threads: vec![],
                dm_message_ids: vec![],
                thread_message_ids: vec![],
                message_ids: vec![],
            },
            rec.clone(),
            dummy_event,
        ),
    )
    .await
    .expect("pre-entry idle-route race must not wait on the old turn");
    assert!(matches!(
        idle_route,
        Err(InjectError::Deferred { session, reason, .. })
            if session == s_peer && reason.contains("reconciliation is pending")
    ));

    // T-1197: go through the real inbox/wake/dispatch loop, not just the Codex port.
    // The active turn was adopted, not started by this dispatcher.
    let project = "default";
    let message = MessageId("m_t1197_deferred".into());
    nexus_store::repos::Messages::new(&store)
        .insert(&Message {
            id: message.clone(),
            project: ProjectId(project.into()),
            from: "alex".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "deliver only under the reconciled configuration".into(),
            summary: None,
            provenance: Provenance {
                from: "alex".into(),
                kind: Kind::Human,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 0,
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    let bell = Bell::new();
    let registry = AgentRegistry::new();
    let service = DispatchService::new(ServiceDeps {
        store: store.clone(),
        bell: bell.clone(),
        registry: registry.clone(),
        project: project.into(),
        drain_limit: 50,
        preview_chars: 10_000,
    });
    let dispatch = EventLoop::spawn(
        s_peer.clone(),
        LoopDeps {
            store: store.clone(),
            bell,
            registry,
            turn_exec: Arc::new(bridge2.transport()),
            events: rec.clone(),
            project: project.into(),
            drain_limit: 50,
            preview_chars: 10_000,
            // The reconciliation RPC itself waits 30s; do not measure the
            // dispatcher's unrelated overall timeout in this fault case.
            completion_timeout: Duration::from_secs(if hold_archive_reply { 50 } else { 10 }),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );
    service.enqueue(&s_peer, &message).await.unwrap();
    let delivery_row = || async {
        let mut rows = store
            .conn
            .query(
                "SELECT state, attempt_count, error_code, error_reason FROM in_flight WHERE message_id = ?1",
                [message.0.as_str()],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        (
            row.get::<String>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<Option<String>>(2).unwrap(),
            row.get::<Option<String>>(3).unwrap(),
        )
    };
    // Keep the native turn open across a dispatcher boundary recheck. Fail fast on RED.
    let held_until = tokio::time::Instant::now() + Duration::from_millis(1250);
    let held = loop {
        let row = delivery_row().await;
        if row.0 == "error" || (tokio::time::Instant::now() >= held_until && row.0 != "injecting") {
            break row;
        }
        assert!(tokio::time::Instant::now() < held_until + Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // Deferred pre-entry retries undo the claim increment so attempt_count stays 0 while held.
    if held.0 != "notified" || held.1 != 0 || held.2.is_some() || held.3.is_some() {
        dispatch.abort();
        bridge2.finalize_for_shutdown().await;
        bridge1.finalize_for_shutdown().await;
        let _ = std::fs::remove_dir_all(root);
        panic!("T-1197: active adopted turn must retain the unsent delivery, got {held:?}");
    }

    let methods_while_active: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .collect();
    assert!(
        !methods_while_active
            .iter()
            .any(|m| matches!(m.as_str(), "thread/archive" | "turn/steer" | "turn/start")),
        "no archive/steer/start may run while active turn is live: {methods_while_active:?}"
    );

    // Finish the live turn WITHOUT restarting daemon or dropping the binding.
    std::fs::write(&resume_file, idle_resume.to_string()).unwrap();
    std::fs::write(
        &complete_file,
        serde_json::json!({ "threadId": tid, "turnId": "turn-live-r2" }).to_string(),
    )
    .unwrap();
    let idle_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while bridge2.transport().active_turn_sessions().contains(&s_peer) {
        assert!(
            tokio::time::Instant::now() < idle_deadline,
            "timed out waiting for live turn completion"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    if hold_archive_reply {
        let entered_until = tokio::time::Instant::now() + Duration::from_secs(10);
        while !archive_entered.exists() {
            assert!(
                tokio::time::Instant::now() < entered_until,
                "fake never reached thread/archive"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The fake has already archived but withholds the response beyond the
        // real 30s deadline. A late response is not a native input receipt.
        let after_rpc_deadline = tokio::time::Instant::now() + Duration::from_secs(33);
        let after_timeout = loop {
            let row = delivery_row().await;
            if matches!(row.0.as_str(), "error" | "notified")
                || tokio::time::Instant::now() >= after_rpc_deadline
            {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let outbound_input = read_json_lines(&req_log)
            .iter()
            .filter(|event| matches!(event["method"].as_str(), Some("turn/start" | "turn/steer")))
            .count();
        std::fs::write(&archive_release, "").unwrap();
        if after_timeout.0 != "notified" {
            dispatch.abort();
            bridge2.finalize_for_shutdown().await;
            bridge1.finalize_for_shutdown().await;
            let _ = std::fs::remove_dir_all(&root);
        }
        assert!(
            after_timeout.0 == "notified" && after_timeout.2.is_none()
                && after_timeout.3.is_none() && outbound_input == 0,
            "T-1197: archive RPC timeout must retain known-unsent mail: in_flight={after_timeout:?}; native start/steer count={outbound_input}"
        );

        // A definite unarchive refusal still leaves the exact-thread archive
        // obligation unresolved. It must hold the same delivery a second time.
        let unarchive_before = read_json_lines(&req_log)
            .iter()
            .filter(|event| event["method"].as_str() == Some("thread/unarchive"))
            .count();
        let retry_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let row = delivery_row().await;
            assert!(
                matches!(row.0.as_str(), "notified" | "injecting")
                    && row.2.is_none()
                    && row.3.is_none()
                    && tokio::time::Instant::now() < retry_deadline,
                "T-1197: a failed unarchive must leave mail retryable: {row:?}"
            );
            let unarchive_now = read_json_lines(&req_log)
                .iter()
                .filter(|event| event["method"].as_str() == Some("thread/unarchive"))
                .count();
            if row.0 == "notified" && unarchive_now > unarchive_before {
                assert_eq!(
                    row.1, 0,
                    "deferred archive retry must not inflate attempt_count"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(!read_json_lines(&req_log)
            .iter()
            .any(|event| matches!(event["method"].as_str(), Some("turn/start" | "turn/steer"))));
        std::fs::remove_file(&unarchive_fail).unwrap();
    }

    // The existing dispatcher recheck drains the same row at idle, with no new message/bell.
    let delivered_until = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let row = delivery_row().await;
        if row.0 == "delivered" {
            assert!(
                row.1 > held.1 && row.2.is_none() && row.3.is_none(),
                "{row:?}"
            );
            break;
        }
        assert!(
            row.0 != "error" && tokio::time::Instant::now() < delivered_until,
            "T-1197: retained mail did not deliver after the native boundary: {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let successor_requests = read_json_lines(&req_log);
    let methods_on_successor: Vec<String> = successor_requests
        .iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .collect();
    let archive_pos = methods_on_successor
        .iter()
        .position(|m| m == "thread/archive")
        .expect("successor prompt must archive stale thread before turn/start");
    let unarchive_pos = methods_on_successor
        .iter()
        .position(|m| m == "thread/unarchive")
        .expect("successor prompt must unarchive before cold resume");
    let turn_start_pos = methods_on_successor
        .iter()
        .position(|m| m == "turn/start")
        .expect("successor prompt must send turn/start after reconciliation");
    assert!(archive_pos < unarchive_pos && unarchive_pos < turn_start_pos);
    assert_eq!(
        methods_on_successor
            .iter()
            .filter(|m| *m == "thread/archive")
            .count(),
        1,
        "retry must restore the original archive, not archive again"
    );
    if hold_archive_reply {
        assert!(
            methods_on_successor
                .iter()
                .filter(|m| *m == "thread/unarchive")
                .count()
                >= 2,
            "the failed unarchive and its retry must both precede delivery"
        );
    }
    assert!(
        successor_requests[turn_start_pos]["params"]["input"][0]["text"]
            .as_str()
            .unwrap()
            .contains("m_t1197_deferred")
    );
    assert!(!methods_on_successor
        .iter()
        .any(|m| matches!(m.as_str(), "turn/steer" | "turn/interrupt")));

    let turn_cfgs = read_json_lines(&turn_cfg_log);
    assert_eq!(turn_cfgs.len(), 1);
    assert_eq!(
        turn_cfgs[0]["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-new",
        "successor turn/start MUST run with key-new, never key-old: {:?}",
        turn_cfgs[0]
    );
    let persisted = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_peer)
        .await
        .unwrap()
        .and_then(|row| row.launch_config_digest);
    assert!(
        persisted.is_some(),
        "post-idle reconciliation must persist verified launch_config_digest"
    );

    // Subsequent prompt on the now-healthy binding runs directly with ZERO extra reload.
    std::fs::write(&req_log, "").unwrap();
    bridge2
        .transport()
        .prompt(&s_peer, "healthy follow-up".into())
        .await
        .expect("follow-up prompt succeeds directly");
    let methods_followup: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .collect();
    assert!(
        !methods_followup.iter().any(|m| m == "thread/archive"),
        "already-reconciled continuation must not reload again: {methods_followup:?}"
    );

    dispatch.abort();
    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn existing_bound_launch_with_options_reconciles_changed_config() {
    let root = tempdir("t997-r2-existing-bound");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r2-bound");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r2-bound";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge = CodexBridge::new();
    let s_peer = SessionId("s_t997_r2_bound".into());
    bridge
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-v1",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("initial bind");
    let server_pid = bridge.process_ledger(&s_peer).expect("pid").os_pid;

    // Calling launch_with_options again with the SAME key must do ZERO reload (healthy skip).
    std::fs::write(&req_log, "").unwrap();
    bridge
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-v1",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("healthy repeat launch");
    assert!(
        read_json_lines(&req_log).is_empty(),
        "matching-digest repeat launch_with_options must not rebind or reload"
    );

    // Calling launch_with_options with a ROTATED key must reconcile on the existing handle!
    bridge
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-v2",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("rotated-key launch_with_options must reconcile");
    let probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-v2"
    );

    bridge.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn cancelled_launch_while_archive_held_still_completes_unarchive_restoration() {
    let root = tempdir("t997-r3-cancel");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r3-cancel");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r3-cancel";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let archive_entered = root.join("archive-entered");
    let archive_release = root.join("archive-release");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r3c_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_ARCHIVE_ENTERED",
                        archive_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_RELEASE",
                        archive_release.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-r3c")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    let bridge2 = Arc::new(CodexBridge::new());
    let s_peer = SessionId("s_bridge_c_bravo".into());
    let launch_task = tokio::spawn({
        let bridge2 = bridge2.clone();
        let s_peer = s_peer.clone();
        let store = store.clone();
        let opts = reconcile_agent_opts(
            &shared_dir,
            &codex_home,
            &cwd,
            &req_log,
            &effective_probe,
            &[],
            "bravo",
            &s_peer.0,
            "key-bravo-r3c",
        );
        async move {
            bridge2
                .launch_with_options(
                    s_peer,
                    opts,
                    Arc::new(RecSink::default()),
                    BridgeLaunchOptions {
                        known_thread_id: Some(tid.into()),
                        runtime_store: Some(store),
                        ..Default::default()
                    },
                )
                .await
        }
    });

    // Wait until native server has confirmed archiving `tid` and is holding the response.
    wait_for_path_exists(&archive_entered).await;
    let mid_probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        mid_probe["archived"],
        serde_json::json!([tid]),
        "thread must be archived while response is held"
    );
    assert!(bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid
    ));

    // Cancel/revoke the launch caller BEFORE releasing the archive response!
    launch_task.abort();
    assert!(launch_task.await.unwrap_err().is_cancelled());

    // Now release the held archive response and prove the detached task STILL unarchives `tid`!
    std::fs::write(&archive_release, b"go").unwrap();
    let restore_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let probe: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
        if probe["archived"] == serde_json::json!([])
            && !bridge2.has_pending_archive_restoration(
                Some(server_pid),
                &shared_dir.join("codex.sock"),
                tid,
            )
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < restore_deadline,
            "detached restoration must unarchive exact thread after caller cancellation; probe={probe}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn unarchive_failure_retains_obligation_and_recovers_without_duplicate_archive_or_turns() {
    let root = tempdir("t997-r3-unarchive-fail");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r3-uf");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r3-uf";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let unarchive_fail = root.join("unarchive-fail");
    std::fs::write(&unarchive_fail, b"fail").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r3uf_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[(
                    "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                    unarchive_fail.to_str().unwrap(),
                )],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-r3uf")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    // Attempt 1: archive succeeds, unarchive fails -> must fail closed and retain unresolved obligation!
    std::fs::write(&req_log, "").unwrap();
    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_uf_bravo".into());
    let err = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-r3uf",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("unarchive failure after confirmed archive must fail closed");
    assert!(err.to_string().contains("unresolved"));
    assert!(!bridge2.transport().is_bound(&s_peer));
    assert!(
        bridge2.has_pending_archive_restoration(
            Some(server_pid),
            &shared_dir.join("codex.sock"),
            tid
        ),
        "unresolved archive restoration obligation must be retained"
    );

    // Clear the unarchive fault and retry: must run thread/unarchive ONLY (no second thread/archive!)
    // followed by cold thread/resume with new config, and ZERO duplicate user turns.
    std::fs::remove_file(&unarchive_fail).unwrap();
    std::fs::write(&req_log, "").unwrap();
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-r3uf",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("recovery after unarchive fault must restore and cold-resume");

    let recovery_methods: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .filter(|m| m != "initialize")
        .collect();
    assert_eq!(
        recovery_methods,
        vec!["thread/unarchive", "thread/resume"],
        "recovery must unarchive once without re-archiving or duplicating turns: {recovery_methods:?}"
    );
    assert!(!bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid
    ));
    let probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(probe["archived"], serde_json::json!([]));
    assert_eq!(
        probe["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-bravo-r3uf"
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn held_idle_to_archive_boundary_active_refusal_defers_with_fenced_gate() {
    let root = tempdir("t997-r3-idle-race");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r3-race");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r3-race";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let resume_file = root.join("resume_response.json");
    let archive_refuse = root.join("archive-refuse");
    let complete_file = root.join("complete_active.json");
    let turn_cfg_log = root.join("turn_start_configs.jsonl");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let idle_resume = serde_json::json!({
        "thread": { "id": tid, "status": { "type": "idle" }, "turns": [] }
    });
    let raced_active_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "active" },
            "turns": [
                { "id": "turn-raced-boundary", "status": "inProgress", "items": [] }
            ]
        }
    });
    // Start idle for the initial resume snapshot; when thread/archive arrives, the server refuses
    // it with -32000 AND flips resume_file to `raced_active_resume` (simulating a turn starting at
    // the exact idle-to-archive boundary!).
    std::fs::write(&resume_file, idle_resume.to_string()).unwrap();
    std::fs::write(&archive_refuse, raced_active_resume.to_string()).unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r3race_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_RESUME_RESPONSE_FILE",
                        resume_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_REFUSE_FILE",
                        archive_refuse.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_COMPLETE_ACTIVE_FILE",
                        complete_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-r3race")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    // Launch sees idle initially, hits active-turn refusal on thread/archive, rechecks thread/resume,
    // sees `turn-raced-boundary`, and installs a fenced R2 deferred gate (no verified digest, no
    // false archive obligation).
    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_race_bravo".into());
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-race",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("active-turn boundary refusal must defer cleanly with fenced gate");
    assert!(bridge2.transport().active_turn_sessions().contains(&s_peer));
    assert!(!bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid
    ));
    let persisted = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_peer)
        .await
        .unwrap()
        .and_then(|row| row.launch_config_digest);
    assert!(persisted.is_none());

    // Steer while `turn-raced-boundary` is live must be refused!
    let dummy_event = WsEvent::AgentUpdate {
        session_id: s_peer.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({ "text": "blocked" }),
    };
    assert!(bridge2
        .transport()
        .steer_observed(
            &s_peer,
            "blocked".into(),
            Arc::new(RecSink::default()),
            dummy_event,
        )
        .await
        .is_err());

    // Complete `turn-raced-boundary` and clear archive refusal; successor prompt reconciles & starts
    // with `key-bravo-race`!
    let _ = std::fs::remove_file(&archive_refuse);
    std::fs::write(&resume_file, idle_resume.to_string()).unwrap();
    std::fs::write(
        &complete_file,
        serde_json::json!({ "threadId": tid, "turnId": "turn-raced-boundary" }).to_string(),
    )
    .unwrap();
    let idle_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while bridge2.transport().active_turn_sessions().contains(&s_peer) {
        assert!(tokio::time::Instant::now() < idle_deadline);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    bridge2
        .transport()
        .prompt(&s_peer, "post-race successor".into())
        .await
        .expect("successor prompt after raced turn completes must reconcile and start");
    let turn_cfgs = read_json_lines(&turn_cfg_log);
    assert_eq!(turn_cfgs.len(), 1);
    assert_eq!(
        turn_cfgs[0]["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-bravo-race"
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn revocation_during_held_deferred_reconciliation_fences_prompt_and_restores_thread() {
    let root = tempdir("t997-r2-cancel-reconcile");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r2-cancel");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r2-cancel";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let resume_file = root.join("resume_response.json");
    let complete_file = root.join("complete_active.json");
    let archive_entered = root.join("archive-entered");
    let archive_release = root.join("archive-release");
    let turn_cfg_log = root.join("turn_start_configs.jsonl");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let active_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "active" },
            "turns": [
                { "id": "turn-live-cancel", "status": "inProgress", "items": [] }
            ]
        }
    });
    let idle_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "idle" },
            "turns": [
                { "id": "turn-live-cancel", "status": "completed", "items": [] }
            ]
        }
    });
    std::fs::write(&resume_file, active_resume.to_string()).unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r2c_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_RESUME_RESPONSE_FILE",
                        resume_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_COMPLETE_ACTIVE_FILE",
                        complete_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_ENTERED",
                        archive_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_RELEASE",
                        archive_release.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-r2c")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_two_c_bravo".into());
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-r2c",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("deferred active bind");

    // Finish active turn so successor prompt enters deferred reconciliation.
    std::fs::write(&resume_file, idle_resume.to_string()).unwrap();
    std::fs::write(
        &complete_file,
        serde_json::json!({ "threadId": tid, "turnId": "turn-live-cancel" }).to_string(),
    )
    .unwrap();
    let idle_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while bridge2.transport().active_turn_sessions().contains(&s_peer) {
        assert!(tokio::time::Instant::now() < idle_deadline);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let prompt_task = tokio::spawn({
        let transport = bridge2.transport();
        let s_peer = s_peer.clone();
        async move {
            transport
                .prompt(&s_peer, "must not start after revoke".into())
                .await
        }
    });

    // Wait until deferred reconciliation reaches held thread/archive, then revoke the binding!
    wait_for_path_exists(&archive_entered).await;
    bridge2.transport().unbind(&s_peer);

    // Revoked prompt must fail cleanly and never send turn/start.
    let prompt_err = tokio::time::timeout(std::time::Duration::from_secs(5), prompt_task)
        .await
        .expect("revoked prompt must unblock promptly")
        .unwrap()
        .expect_err("revoked prompt must fail");
    assert!(prompt_err.message.contains("revoked"));
    assert!(
        read_json_lines(&turn_cfg_log).is_empty(),
        "revoked prompt must never dispatch turn/start"
    );

    // Releasing archive response must still restore `tid` via detached R3 unarchive!
    std::fs::write(&archive_release, b"go").unwrap();
    let restore_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let probe: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
        if probe["archived"] == serde_json::json!([])
            && !bridge2.has_pending_archive_restoration(
                Some(server_pid),
                &shared_dir.join("codex.sock"),
                tid,
            )
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < restore_deadline,
            "detached restoration must unarchive thread after deferred reconciliation revocation"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_replacement_during_held_reconciliation_certifies_winner_config() {
    let root = tempdir("t997-r2-replace");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r2-replace");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r2-replace";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let resume_file = root.join("resume_response.json");
    let complete_file = root.join("complete_active.json");
    let archive_entered = root.join("archive-entered");
    let archive_release = root.join("archive-release");
    let turn_cfg_log = root.join("turn_start_configs.jsonl");
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let active_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "active" },
            "turns": [
                { "id": "turn-live-replace", "status": "inProgress", "items": [] }
            ]
        }
    });
    let idle_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "idle" },
            "turns": [
                { "id": "turn-live-replace", "status": "completed", "items": [] }
            ]
        }
    });
    std::fs::write(&resume_file, active_resume.to_string()).unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r2rep_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_RESUME_RESPONSE_FILE",
                        resume_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_COMPLETE_ACTIVE_FILE",
                        complete_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_ENTERED",
                        archive_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_RELEASE",
                        archive_release.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    // Pre-load `tid` with stale config `key-old`.
    let stale_client = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "stale-r2rep")
        .await
        .unwrap();
    let stale_cfg =
        nexus_harness_codex::app_server::thread_launch_config_from_opts(&reconcile_agent_opts(
            &shared_dir,
            &codex_home,
            &cwd,
            &req_log,
            &effective_probe,
            &[],
            "bravo",
            "s_bridge_rep_bravo",
            "key-old",
        ));
    stale_client
        .thread_resume_with_config_timeout(
            tid,
            Some(cwd.to_str().unwrap()),
            nexus_harness_codex::CodexPolicy::Autonomous,
            &stale_cfg,
            std::time::Duration::from_secs(10),
        )
        .await
        .unwrap();
    drop(stale_client);

    // Bind published A with config `key-A` while `turn-live-replace` is active (defers gate A).
    let bridge2 = Arc::new(CodexBridge::new());
    let s_peer = SessionId("s_bridge_rep_bravo".into());
    let opts_a = reconcile_agent_opts(
        &shared_dir,
        &codex_home,
        &cwd,
        &req_log,
        &effective_probe,
        &[],
        "bravo",
        &s_peer.0,
        "key-A",
    );
    let opts_b = reconcile_agent_opts(
        &shared_dir,
        &codex_home,
        &cwd,
        &req_log,
        &effective_probe,
        &[],
        "bravo",
        &s_peer.0,
        "key-B",
    );
    let expected_digest_a = nexus_harness_codex::app_server::thread_launch_config_digest(
        server_pid,
        tid,
        nexus_harness_codex::CodexPolicy::Autonomous,
        &nexus_harness_codex::app_server::thread_launch_config_from_opts(&opts_a),
    );
    let expected_digest_b = nexus_harness_codex::app_server::thread_launch_config_digest(
        server_pid,
        tid,
        nexus_harness_codex::CodexPolicy::Autonomous,
        &nexus_harness_codex::app_server::thread_launch_config_from_opts(&opts_b),
    );
    bridge2
        .launch_with_options(
            s_peer.clone(),
            opts_a,
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("deferred active bind A");

    // Complete `turn-live-replace` so A's next prompt enters deferred reconciliation and holds archive.
    std::fs::write(&resume_file, idle_resume.to_string()).unwrap();
    std::fs::write(
        &complete_file,
        serde_json::json!({ "threadId": tid, "turnId": "turn-live-replace" }).to_string(),
    )
    .unwrap();
    let idle_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while bridge2.transport().active_turn_sessions().contains(&s_peer) {
        assert!(tokio::time::Instant::now() < idle_deadline);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let prompt_a_task = tokio::spawn({
        let transport = bridge2.transport();
        let s_peer = s_peer.clone();
        async move { transport.prompt(&s_peer, "prompt-on-A".into()).await }
    });
    wait_for_path_exists(&archive_entered).await;

    // Concurrent replacement B starts on the SAME session/thread WITHOUT explicit unbind while A
    // holds archive. Replacement candidate B MUST immediately fence A's deferred gate and stale
    // dispatch BEFORE archive releases.
    let launch_b_task = tokio::spawn({
        let bridge2 = bridge2.clone();
        let s_peer = s_peer.clone();
        let store = store.clone();
        async move {
            bridge2
                .launch_with_options(
                    s_peer,
                    opts_b,
                    Arc::new(RecSink::default()),
                    BridgeLaunchOptions {
                        known_thread_id: Some(tid.into()),
                        runtime_store: Some(store),
                        ..Default::default()
                    },
                )
                .await
        }
    });

    let prompt_a_err = tokio::time::timeout(std::time::Duration::from_secs(5), prompt_a_task)
        .await
        .expect("A's deferred prompt must unblock immediately when replacement B competes")
        .unwrap()
        .expect_err("superseded A prompt must fail visibly");
    assert!(
        prompt_a_err.message.contains("superseded") || prompt_a_err.message.contains("revoked"),
        "unexpected error for superseded prompt A: {prompt_a_err:?}"
    );

    // Any new dispatch on the stale published binding while B is competing must also be refused.
    let stale_dispatch_err = bridge2
        .transport()
        .prompt(&s_peer, "must-not-use-stale-A".into())
        .await
        .expect_err("dispatch on stale binding A must be refused while replacement B is pending");
    assert!(
        stale_dispatch_err.message.contains("replaced")
            || stale_dispatch_err.message.contains("superseded")
            || stale_dispatch_err.message.contains("pending"),
        "unexpected stale dispatch error: {stale_dispatch_err:?}"
    );

    // Release archive so detached restoration completes and winner B performs the sole cold resume.
    std::fs::write(&archive_release, b"go").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), launch_b_task)
        .await
        .expect("replacement B must finish promptly after archive release")
        .unwrap()
        .expect("replacement B launch must succeed");

    // Verify effective server config (both shell env AND MCP args) and persisted digest match B!
    let probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-B",
        "winner B must have effective shell config key-B, never key-A or key-old: {probe}"
    );
    assert!(
        probe["loaded"][tid]["mcp_servers"]["nexus-bus"]["args"]
            .to_string()
            .contains("key-B"),
        "winner B must have effective MCP config key-B: {probe}"
    );
    let persisted = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_peer)
        .await
        .unwrap()
        .and_then(|row| row.launch_config_digest);
    assert_eq!(persisted.as_deref(), Some(expected_digest_b.as_str()));
    assert_ne!(persisted.as_deref(), Some(expected_digest_a.as_str()));

    // Dispatch on winner B runs with effective config key-B (and A never sent turn/start).
    bridge2
        .transport()
        .prompt(&s_peer, "prompt-on-winner-B".into())
        .await
        .expect("winner B prompt succeeds");
    let turn_cfgs = read_json_lines(&turn_cfg_log);
    assert_eq!(turn_cfgs.len(), 1);
    assert_eq!(
        turn_cfgs[0]["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-B",
        "winner B turn/start must execute with key-B: {:?}",
        turn_cfgs[0]
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn same_verified_process_reconnect_completes_unarchive_and_reconciles() {
    let root = tempdir("t997-r3-same-peer");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r3-same-peer");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r3-same-peer";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let close_after_archive = root.join("close-after-archive");
    std::fs::write(&close_after_archive, b"1").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r3same_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[(
                    "FAKE_CODEX_CLOSE_AFTER_ARCHIVE_FILE",
                    close_after_archive.to_str().unwrap(),
                )],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    // Pre-load `tid` with stale config so reload triggers thread/archive -> connection close.
    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-r3same")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    std::fs::write(&req_log, "").unwrap();
    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_same_bravo".into());
    // First attempt: thread/archive succeeds, server closes that connection before unarchive,
    // detached restoration reconnects to the SAME verified PID+incarnation and unarchives `tid`.
    let _first = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-same-peer",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await;

    // Detached verified-peer reconnect must have unarchived `tid` and cleared the obligation.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let probe: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
        if probe["archived"] == serde_json::json!([])
            && !bridge2.has_pending_archive_restoration(
                Some(server_pid),
                &shared_dir.join("codex.sock"),
                tid,
            )
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "verified same-process reconnect must unarchive thread and clear obligation: {probe}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // Subsequent launch cold-resumes with `key-same-peer` and issues ZERO duplicate archives.
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-same-peer",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("follow-up launch must cold-resume cleanly after verified reconnect restoration");

    let methods: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        methods
            .iter()
            .filter(|m| m.as_str() == "thread/archive")
            .count(),
        1,
        "must issue exactly one thread/archive: {methods:?}"
    );
    assert_eq!(
        methods
            .iter()
            .filter(|m| m.as_str() == "thread/unarchive")
            .count(),
        1,
        "verified same-process reconnect must issue exactly one thread/unarchive: {methods:?}"
    );
    let probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-same-peer"
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn replaced_endpoint_reconnect_refused_without_mutating_q_or_clearing_obligation() {
    let root = tempdir("t997-r3-replaced-peer");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r3-replaced-peer");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r3-replaced-peer";
    write_rollout(&root, tid);
    let p_req_log = root.join("p-requests.jsonl");
    let p_probe = root.join("p-effective.json");
    let q_req_log = root.join("q-requests.jsonl");
    let q_probe = root.join("q-effective.json");
    let unarchive_fail = root.join("unarchive-fail");
    std::fs::write(&unarchive_fail, b"1").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    // Launch process P with unarchive failure enabled so P archives `tid` and retains an
    // Unresolved obligation bound to P's captured PID + Linux start_time_ticks.
    let bridge_p = CodexBridge::new();
    let s_anchor_p = SessionId("s_t997_r3p_anchor".into());
    bridge_p
        .launch_with_options(
            s_anchor_p.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &p_req_log,
                &p_probe,
                &[(
                    "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                    unarchive_fail.to_str().unwrap(),
                )],
                "anchor-p",
                &s_anchor_p.0,
                "key-anchor-p",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch P");
    let pid_p = bridge_p.process_ledger(&s_anchor_p).expect("P pid").os_pid;
    let sock = shared_dir.join("codex.sock");

    let bare = CodexAppServerClient::connect(&sock, "bare-p")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_p_bravo".into());
    let err = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &p_req_log,
                &p_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-p",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("transient unarchive failure on P must fail closed and retain obligation");
    assert!(err.to_string().contains("unresolved"));
    assert!(bridge2.has_pending_archive_restoration(Some(pid_p), &sock, tid));

    // P exits and a DIFFERENT process Q binds the EXACT SAME socket path `sock`!
    bridge_p.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(pid_p).is_none());

    let bridge_q = CodexBridge::new();
    let s_anchor_q = SessionId("s_t997_r3q_anchor".into());
    bridge_q
        .launch_with_options(
            s_anchor_q.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &q_req_log,
                &q_probe,
                &[],
                "anchor-q",
                &s_anchor_q.0,
                "key-anchor-q",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch replacement server Q on same socket path");
    let pid_q = bridge_q.process_ledger(&s_anchor_q).expect("Q pid").os_pid;
    assert_ne!(pid_p, pid_q);

    // Clear Q's request log, then attempt restoration reconnect for P's old obligation.
    std::fs::write(&q_req_log, "").unwrap();
    let retry_err = bridge2
        .retry_pending_archive_restoration_via_reconnect(Some(pid_p), &sock, tid)
        .await
        .expect_err("restoration reconnect MUST refuse replaced endpoint Q");
    assert!(
        retry_err.to_string().contains("replaced endpoint")
            || retry_err.to_string().contains("expected pid"),
        "unexpected reconnect refusal error: {retry_err}"
    );
    // Q must receive ZERO JSON-RPC requests (not even initialize or thread/unarchive)!
    let q_requests = read_json_lines(&q_req_log);
    assert!(
        q_requests.is_empty(),
        "replaced endpoint Q must receive zero restoration RPCs: {q_requests:?}"
    );
    // P's restoration obligation MUST stay retained in Unresolved state (never cleared by Q!).
    assert!(
        bridge2.has_pending_archive_restoration(Some(pid_p), &sock, tid),
        "P's unresolved archive restoration obligation must remain retained after refusing Q"
    );

    bridge2.finalize_for_shutdown().await;
    bridge_q.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(pid_q).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn cancelled_cold_resume_invalidates_prior_digest_so_followup_reloads() {
    let root = tempdir("t997-r2-cancel-cold-resume");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r2-cancel");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r2-cancel-cold";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let turn_cfg_log = root.join("turn-configs.jsonl");
    let archive_entered = root.join("archive-entered");
    let archive_release = root.join("archive-release");
    let resume_entered = root.join("resume-entered");
    let resume_release = root.join("resume-release");
    // Allow initial B certification and probe resumes to proceed immediately.
    std::fs::write(&resume_release, b"go").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r2cancel_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_ARCHIVE_ENTERED",
                        archive_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_RELEASE",
                        archive_release.to_str().unwrap(),
                    ),
                    ("FAKE_CODEX_RESUME_GATE_THREAD", tid),
                    (
                        "FAKE_CODEX_RESUME_ENTERED",
                        resume_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_RESUME_RELEASE",
                        resume_release.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    // 1) Certify `tid` with config B (`key-B`) so digestB is recorded in memory and runtime_store.
    let bridge2 = Arc::new(CodexBridge::new());
    let s_peer = SessionId("s_bridge_cancel_bravo".into());
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-B",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("certify initial config B");
    let probe_b: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe_b["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-B"
    );

    // 2) Launch config A (`key-A`): let it archive `tid`, then pause its cold `thread/resume(configA)`
    // AFTER the native server loads `key-A` into memory and BEFORE the RPC response returns.
    let b2_for_a = Arc::clone(&bridge2);
    let s_peer_a = s_peer.clone();
    let opts_a = reconcile_agent_opts(
        &shared_dir,
        &codex_home,
        &cwd,
        &req_log,
        &effective_probe,
        &[],
        "bravo",
        &s_peer.0,
        "key-A",
    );
    let store_a = store.clone();
    let task_a = tokio::spawn(async move {
        b2_for_a
            .launch_with_options(
                s_peer_a,
                opts_a,
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some(tid.into()),
                    runtime_store: Some(store_a),
                    ..Default::default()
                },
            )
            .await
    });

    // Wait for `thread/archive` to enter, then arm the resume gate before releasing archive.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !archive_entered.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "configA reload never reached thread/archive"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let _ = std::fs::remove_file(&resume_release);
    let _ = std::fs::remove_file(&resume_entered);
    std::fs::write(&archive_release, b"go").unwrap();

    // Wait until cold `thread/resume(configA)` has loaded `key-A` in the native server.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !resume_entered.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cold thread/resume(configA) never entered server gate"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let probe_a: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe_a["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-A",
        "native server must have already loaded configA before cancellation"
    );

    // Cancel/revoke attempt A BEFORE its cold thread/resume returns, so digestA is never recorded.
    bridge2.kill_and_wait(&s_peer).await;
    let res_a = task_a.await.expect("task_a join");
    assert!(
        res_a.is_err(),
        "revoked attempt A must fail closed before publishing: {res_a:?}"
    );
    // Release the resume gate so the follow-up launch can complete.
    std::fs::write(&resume_release, b"go").unwrap();

    // 3) Follow-up launch requesting config B MUST NOT see stale digestB (must have been
    // invalidated before archive/cold-resume), MUST reload over configA, and MUST end with key-B.
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-B",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("follow-up config B launch must reload cleanly over cancelled configA");

    let probe_final: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe_final["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-B",
        "follow-up config B must reload over native configA instead of warm-resuming on stale digestB: {probe_final}"
    );
    bridge2
        .transport()
        .prompt(&s_peer, "turn-on-reloaded-B".into())
        .await
        .expect("prompt on reloaded config B succeeds");
    let turn_cfgs = read_json_lines(&turn_cfg_log);
    assert_eq!(turn_cfgs.len(), 1);
    assert_eq!(
        turn_cfgs[0]["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-B",
        "dispatched turn must execute with effective key-B and zero prior A turns: {:?}",
        turn_cfgs[0]
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn finish_existing_refuses_direct_unarchive_on_rebound_client_while_p_alive() {
    let root = tempdir("t997-r3-direct-rebound");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("work-r3-direct");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-r3-direct-rebound";
    write_rollout(&root, tid);
    let p_req_log = root.join("p-requests.jsonl");
    let p_probe = root.join("p-effective.json");
    let q_req_log = root.join("q-requests.jsonl");
    let q_probe = root.join("q-effective.json");
    let unarchive_fail = root.join("unarchive-fail");
    std::fs::write(&unarchive_fail, b"1").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    // Launch P with unarchive failure enabled; P stays ALIVE throughout the test so
    // `bridge2`'s shared-server entry keeps `known_pid == pid_p`.
    let bridge_p = CodexBridge::new();
    let s_anchor_p = SessionId("s_t997_r3d_anchor".into());
    bridge_p
        .launch_with_options(
            s_anchor_p.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &p_req_log,
                &p_probe,
                &[(
                    "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                    unarchive_fail.to_str().unwrap(),
                )],
                "anchor-p",
                &s_anchor_p.0,
                "key-anchor-p",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch P");
    let pid_p = bridge_p.process_ledger(&s_anchor_p).expect("P pid").os_pid;
    let sock = shared_dir.join("codex.sock");

    let bare = CodexAppServerClient::connect(&sock, "bare-p")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_bridge_d_bravo".into());
    let err = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &p_req_log,
                &p_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-p",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("transient unarchive failure on P must fail closed and retain obligation");
    assert!(err.to_string().contains("unresolved"));
    assert!(bridge2.has_pending_archive_restoration(Some(pid_p), &sock, tid));

    // Keep P ALIVE, unlink `sock`, and spawn a distinct process Q bound to the SAME `sock` path.
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(pid_p).is_some());
    std::fs::remove_file(&sock).unwrap();
    struct KillOnDrop(std::process::Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let child_q = KillOnDrop(
        std::process::Command::new(FAKE_BIN)
            .args([
                "app-server",
                "--listen",
                &format!("unix://{}", sock.display()),
            ])
            .env("NEXUS_NO_SYSTEMD_SCOPE", "1")
            .env("FAKE_CODEX_REQUEST_LOG", &q_req_log)
            .env("FAKE_CODEX_EFFECTIVE_CONFIG_PROBE", &q_probe)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn replacement process Q on same socket path while P is still alive"),
    );
    let pid_q = child_q.0.id();
    assert_ne!(pid_p, pid_q);

    // Wait for Q to bind `sock`.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !sock.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "Q did not bind socket path in time"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    std::fs::write(&q_req_log, "").unwrap();

    // Follow-up launch on `bridge2` sees P still live in `ensure_shared_server`, connects a new
    // `clientQ` to `sock`, and enters `finish_existing(key_P, Some(clientQ), Some(P))`.
    // Direct unarchive MUST refuse `clientQ` BEFORE sending `thread/unarchive` to Q.
    let followup_err = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &p_req_log,
                &p_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-p",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("finish_existing MUST refuse direct unarchive on rebound clientQ");
    assert!(
        followup_err.to_string().contains("replaced endpoint")
            || followup_err.to_string().contains("unresolved"),
        "unexpected direct-unarchive refusal error: {followup_err}"
    );

    // Q must receive ZERO `thread/unarchive` RPCs, and P's obligation must stay retained.
    let q_methods: Vec<String> = read_json_lines(&q_req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .collect();
    assert!(
        !q_methods.iter().any(|m| m == "thread/unarchive"),
        "replaced endpoint Q must receive zero thread/unarchive RPCs via direct client path: {q_methods:?}"
    );
    assert!(
        bridge2.has_pending_archive_restoration(Some(pid_p), &sock, tid),
        "P's unresolved archive restoration obligation must remain retained after refusing direct clientQ"
    );

    drop(child_q);
    bridge2.finalize_for_shutdown().await;
    bridge_p.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(pid_q).is_none());
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(pid_p).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn dropped_existing_handle_reconcile_revokes_prior_live_binding() {
    let root = tempdir("t997-r2-drop-existing-handle");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("cwd");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019a0000-0000-7000-8000-000000009911";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let turn_cfg_log = root.join("turn-configs.jsonl");
    let archive_entered = root.join("archive-entered");
    let archive_release = root.join("archive-release");
    let resume_entered = root.join("resume-entered");
    let resume_release = root.join("resume-release");
    std::fs::write(&resume_release, b"go").unwrap();

    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t997_r2drop_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_ARCHIVE_ENTERED",
                        archive_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_ARCHIVE_RELEASE",
                        archive_release.to_str().unwrap(),
                    ),
                    ("FAKE_CODEX_RESUME_GATE_THREAD", tid),
                    (
                        "FAKE_CODEX_RESUME_ENTERED",
                        resume_entered.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_RESUME_RELEASE",
                        resume_release.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    // 1) Certify `tid` with config B (`key-B`) so Binding_B is live with `config_reconcile: None`.
    let bridge2 = Arc::new(CodexBridge::new());
    let s_peer = SessionId("s_bridge_drop_bravo".into());
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-B",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("certify initial live Binding_B");

    // 2) Start a config-changing `launch_with_options(configA)` against the SAME existing handle
    // (no `kill_and_wait`, no unbind).
    let b2_for_a = Arc::clone(&bridge2);
    let s_peer_a = s_peer.clone();
    let opts_a = reconcile_agent_opts(
        &shared_dir,
        &codex_home,
        &cwd,
        &req_log,
        &effective_probe,
        &[],
        "bravo",
        &s_peer.0,
        "key-A",
    );
    let store_a = store.clone();
    let task_a = tokio::spawn(async move {
        b2_for_a
            .launch_with_options(
                s_peer_a,
                opts_a,
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some(tid.into()),
                    runtime_store: Some(store_a),
                    ..Default::default()
                },
            )
            .await
    });

    // Wait for `thread/archive` to enter: prior Binding_B MUST already be fenced mid-flight.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !archive_entered.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "configA reload never reached thread/archive"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    bridge2
        .transport()
        .prompt(&s_peer, "must-not-run-mid-archive".into())
        .await
        .expect_err("prior Binding_B must be fenced/revoked while configA archive is in flight");

    // Arm the cold-resume gate and release archive so native server loads `key-A`.
    let _ = std::fs::remove_file(&resume_release);
    let _ = std::fs::remove_file(&resume_entered);
    std::fs::write(&archive_release, b"go").unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !resume_entered.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cold thread/resume(configA) never entered server gate"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let probe_a: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe_a["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-A",
        "native server must have already loaded configA before future drop"
    );

    // Mid-flight prompt during paused cold `thread/resume(configA)` MUST fail closed.
    bridge2
        .transport()
        .prompt(&s_peer, "must-not-run-mid-resume".into())
        .await
        .expect_err(
            "prior Binding_B must not dispatch onto native configA while cold resume is blocked",
        );

    // 3) Drop/abort the launch future WITHOUT `kill_and_wait` so `AttemptInner::drop` runs
    // `transport.cancel_binding` against the surviving handle.
    task_a.abort();
    let _ = task_a.await;
    std::fs::write(&resume_release, b"go").unwrap();

    // Post-drop: prior Binding_B MUST NOT remain live/callable in transport, zero turns may have
    // dispatched onto native configA, and durable digestB must stay invalidated.
    bridge2
        .transport()
        .prompt(&s_peer, "must-not-use-stale-binding-B-after-drop".into())
        .await
        .expect_err(
            "post-drop transport MUST NOT leave stale Binding_B callable over native configA",
        );
    assert!(
        read_json_lines(&turn_cfg_log).is_empty(),
        "zero turns may execute on native configA before reconciliation"
    );
    let persisted_after_drop = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&s_peer)
        .await
        .unwrap()
        .and_then(|row| row.launch_config_digest);
    assert_eq!(
        persisted_after_drop, None,
        "durable launch_config_digest must remain cleared after dropped cold resume"
    );

    // 4) Follow-up launch requesting config B MUST reload over configA and execute turns on key-B.
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-B",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("follow-up config B launch must recover cleanly");
    let probe_final: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&effective_probe).unwrap()).unwrap();
    assert_eq!(
        probe_final["loaded"][tid]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-B",
        "follow-up config B must reload over native configA: {probe_final}"
    );
    bridge2
        .transport()
        .prompt(&s_peer, "turn-after-reload-B".into())
        .await
        .expect("prompt after reload to config B succeeds");
    let turn_cfgs = read_json_lines(&turn_cfg_log);
    assert_eq!(turn_cfgs.len(), 1);
    assert_eq!(
        turn_cfgs[0]["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"], "key-B",
        "dispatched turn must execute with effective key-B and zero prior A turns: {:?}",
        turn_cfgs[0]
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn system_error_after_cyber_policy_turn_reconciles_and_delivers_after_upgrade() {
    use nexus_contracts::{DispatchPort, Kind, Message, MessageId, ProjectId, Provenance, Scope};
    use nexus_dispatch::{AgentRegistry, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps};
    use std::time::Duration;

    let root = tempdir("c1");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("w");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f575c-t1249-cyber";
    write_rollout(&root, tid);
    std::fs::rename(
        codex_home.join("sessions/2026/06/rollout-test.jsonl"),
        codex_home.join(format!("sessions/rollout-{tid}.jsonl")),
    )
    .unwrap();
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let resume_file = root.join("resume_response.json");
    let complete_file = root.join("complete_active.json");
    let turn_cfg_log = root.join("turn_start_configs.jsonl");
    let completed = serde_json::json!({
        "method": "turn/completed",
        "params": { "threadId": "THREAD_ID", "turnId": "t-after-cyber" }
    });
    let turn_scripts = serde_json::json!({
        (tid): [[{
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID", "turnId": "t-after-cyber",
                "item": {
                    "type": "userMessage", "id": "native-t1249-cyber",
                    "content": [{
                        "type": "text",
                        "text": "<nexus id=\"m_t1249_cyber\">deliver after cyber_policy systemError</nexus>"
                    }]
                }
            }
        }, completed]]
    })
    .to_string();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    // Active turn at upgrade time (plus a historical unclosed turn in rollout history).
    let active_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "active" },
            "turns": [
                { "id": "turn-historic-crash", "status": "inProgress", "items": [] },
                { "id": "turn-cyber-live", "status": "inProgress", "items": [] }
            ]
        }
    });
    // After cyber_policy error turn ends, Codex reports thread.status.type = "systemError"
    // while retaining historical crashed turns in rollout history.
    let system_error_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "systemError" },
            "turns": [
                { "id": "turn-historic-crash", "status": "inProgress", "items": [] },
                { "id": "turn-cyber-live", "status": "failed", "items": [] }
            ]
        }
    });
    std::fs::write(&resume_file, active_resume.to_string()).unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t1249_cyber_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_RESUME_RESPONSE_FILE",
                        resume_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_COMPLETE_ACTIVE_FILE",
                        complete_file.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                    ("FAKE_CODEX_THREAD_SCRIPTS", &turn_scripts),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1.process_ledger(&s_anchor).expect("pid").os_pid;

    // Pre-load `tid` with stale config (`key-old`) under daemon N.
    let stale_client = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "stale-t1249")
        .await
        .unwrap();
    let stale_cfg =
        nexus_harness_codex::app_server::thread_launch_config_from_opts(&reconcile_agent_opts(
            &shared_dir,
            &codex_home,
            &cwd,
            &req_log,
            &effective_probe,
            &[],
            "bravo",
            "s_cyber_bravo",
            "key-old",
        ));
    stale_client
        .thread_resume_with_config_timeout(
            tid,
            Some(cwd.to_str().unwrap()),
            nexus_harness_codex::CodexPolicy::Autonomous,
            &stale_cfg,
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    drop(stale_client);

    // Daemon N+1 revives `tid` with NEW config (`key-new`) while `turn-cyber-live` is running.
    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_cyber_bravo".into());
    let rec = Arc::new(RecSink::default());
    let unpublished = bridge2
        .adopt_unpublished_revive_with_timeout_base(
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-new",
            ),
            rec.clone(),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
            Duration::from_secs(10),
        )
        .await
        .expect("adopt active thread")
        .expect("shared server adopted");
    bridge2
        .publish_revive(s_peer.clone(), unpublished)
        .await
        .expect("publish active thread");

    let message = MessageId("m_t1249_cyber".into());
    nexus_store::repos::Messages::new(&store)
        .insert(&Message {
            id: message.clone(),
            project: ProjectId("default".into()),
            from: "triage".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "deliver after cyber_policy systemError".into(),
            summary: None,
            provenance: Provenance {
                from: "triage".into(),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 0,
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    let bell = Bell::new();
    let registry = AgentRegistry::new();
    let service = DispatchService::new(ServiceDeps {
        store: store.clone(),
        bell: bell.clone(),
        registry: registry.clone(),
        project: "default".into(),
        drain_limit: 50,
        preview_chars: 10_000,
    });
    let dispatch = EventLoop::spawn(
        s_peer.clone(),
        LoopDeps {
            store: store.clone(),
            bell,
            registry,
            turn_exec: Arc::new(bridge2.transport()),
            events: rec.clone(),
            project: "default".into(),
            drain_limit: 50,
            preview_chars: 10_000,
            completion_timeout: Duration::from_secs(10),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );
    service.enqueue(&s_peer, &message).await.unwrap();

    // End the active turn in systemError (Bravo's cyber_policy case).
    std::fs::write(&resume_file, system_error_resume.to_string()).unwrap();
    std::fs::write(
        &complete_file,
        serde_json::json!({ "threadId": tid, "turnId": "turn-cyber-live" }).to_string(),
    )
    .unwrap();

    let delivered_until = tokio::time::Instant::now() + Duration::from_secs(6);
    let final_row = loop {
        let mut rows = store
            .conn
            .query(
                "SELECT state, attempt_count, error_code FROM in_flight WHERE message_id = ?1",
                [message.0.as_str()],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let state = row.get::<String>(0).unwrap();
        let attempts = row.get::<i64>(1).unwrap();
        let err = row.get::<Option<String>>(2).unwrap();
        if state == "delivered"
            || state == "error"
            || tokio::time::Instant::now() >= delivered_until
        {
            break (state, attempts, err);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    dispatch.abort();
    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());

    assert_eq!(
        final_row,
        ("delivered".to_string(), 1, None),
        "T-1249: thread ending in systemError after cyber_policy must cold-reload and deliver with attempt_count=1"
    );
    let turn_cfgs = read_json_lines(&turn_cfg_log);
    assert_eq!(turn_cfgs.len(), 1);
    assert_eq!(
        turn_cfgs[0]["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-new"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn stale_active_turn_recovers_via_thread_read_and_cold_reload_clears_active_turn() {
    use nexus_contracts::{DispatchPort, Kind, Message, MessageId, ProjectId, Provenance, Scope};
    use nexus_dispatch::{AgentRegistry, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps};
    use std::time::Duration;

    let root = tempdir("c2");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("w");
    for d in [&shared_dir, &codex_home, &cwd] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid = "019f4d4b-t1249-stale";
    write_rollout(&root, tid);
    std::fs::rename(
        codex_home.join("sessions/2026/06/rollout-test.jsonl"),
        codex_home.join(format!("sessions/rollout-{tid}.jsonl")),
    )
    .unwrap();
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let resume_file = root.join("resume_response.json");
    let saved_read_file = root.join("saved_read.json");
    let turn_cfg_log = root.join("turn_start_configs.jsonl");
    let completed = serde_json::json!({
        "method": "turn/completed",
        "params": { "threadId": "THREAD_ID", "turnId": "t-after-stale" }
    });
    let turn_scripts = serde_json::json!({
        (tid): [[{
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID", "turnId": "t-after-stale",
                "item": {
                    "type": "userMessage", "id": "native-t1249-stale",
                    "content": [{
                        "type": "text",
                        "text": "<nexus id=\"m_t1249_stale\">deliver after missed terminal</nexus>"
                    }]
                }
            }
        }, completed]]
    })
    .to_string();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let active_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "active" },
            "turns": [
                { "id": "turn-missed-terminal", "status": "inProgress", "items": [] }
            ]
        }
    });
    let idle_resume = serde_json::json!({
        "thread": {
            "id": tid,
            "status": { "type": "idle" },
            "turns": [
                { "id": "turn-missed-terminal", "status": "completed", "items": [] }
            ]
        }
    });
    std::fs::write(&resume_file, active_resume.to_string()).unwrap();
    std::fs::write(
        &saved_read_file,
        serde_json::json!({
            "thread": { "id": tid, "status": { "type": "active" }, "turns": [] }
        })
        .to_string(),
    )
    .unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t1249_stale_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_RESUME_RESPONSE_FILE",
                        resume_file.to_str().unwrap(),
                    ),
                    ("FAKE_CODEX_SAVED_READ", saved_read_file.to_str().unwrap()),
                    (
                        "FAKE_CODEX_TURN_START_CONFIG_LOG",
                        turn_cfg_log.to_str().unwrap(),
                    ),
                    ("FAKE_CODEX_THREAD_SCRIPTS", &turn_scripts),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1.process_ledger(&s_anchor).expect("pid").os_pid;

    let stale_client =
        CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "stale-t1249b")
            .await
            .unwrap();
    let stale_cfg =
        nexus_harness_codex::app_server::thread_launch_config_from_opts(&reconcile_agent_opts(
            &shared_dir,
            &codex_home,
            &cwd,
            &req_log,
            &effective_probe,
            &[],
            "prism",
            "s_stale_prism",
            "key-old",
        ));
    stale_client
        .thread_resume_with_config_timeout(
            tid,
            Some(cwd.to_str().unwrap()),
            nexus_harness_codex::CodexPolicy::Autonomous,
            &stale_cfg,
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    drop(stale_client);

    let bridge2 = CodexBridge::new();
    let s_secondary = SessionId("s_stale_prism".into());
    let rec = Arc::new(RecSink::default());
    let unpublished = bridge2
        .adopt_unpublished_revive_with_timeout_base(
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "prism",
                &s_secondary.0,
                "key-new",
            ),
            rec.clone(),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
            Duration::from_secs(10),
        )
        .await
        .expect("adopt active thread")
        .expect("shared server adopted");
    bridge2
        .publish_revive(s_secondary.clone(), unpublished)
        .await
        .expect("publish active thread");

    let message = MessageId("m_t1249_stale".into());
    nexus_store::repos::Messages::new(&store)
        .insert(&Message {
            id: message.clone(),
            project: ProjectId("default".into()),
            from: "triage".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "deliver after missed terminal".into(),
            summary: None,
            provenance: Provenance {
                from: "triage".into(),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 0,
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    let bell = Bell::new();
    let registry = AgentRegistry::new();
    let service = DispatchService::new(ServiceDeps {
        store: store.clone(),
        bell: bell.clone(),
        registry: registry.clone(),
        project: "default".into(),
        drain_limit: 50,
        preview_chars: 10_000,
    });
    let dispatch = EventLoop::spawn(
        s_secondary.clone(),
        LoopDeps {
            store: store.clone(),
            bell,
            registry,
            turn_exec: Arc::new(bridge2.transport()),
            events: rec.clone(),
            project: "default".into(),
            drain_limit: 50,
            preview_chars: 10_000,
            completion_timeout: Duration::from_secs(10),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );
    service.enqueue(&s_secondary, &message).await.unwrap();

    // Hold active across one 1s recheck to confirm attempt_count is NOT inflated while deferred.
    tokio::time::sleep(Duration::from_millis(1250)).await;
    {
        let mut rows = store
            .conn
            .query(
                "SELECT state, attempt_count FROM in_flight WHERE message_id = ?1",
                [message.0.as_str()],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "notified");
        assert_eq!(
            row.get::<i64>(1).unwrap(),
            0,
            "T-1249: deferred pre-entry retries must not inflate attempt_count"
        );
    }

    // Turn finishes on app-server WITHOUT delivering turn/completed on our socket.
    std::fs::write(&resume_file, idle_resume.to_string()).unwrap();
    std::fs::write(
        &saved_read_file,
        serde_json::json!({
            "thread": { "id": tid, "status": { "type": "idle" }, "turns": [] }
        })
        .to_string(),
    )
    .unwrap();

    let delivered_until = tokio::time::Instant::now() + Duration::from_secs(6);
    let final_row = loop {
        let mut rows = store
            .conn
            .query(
                "SELECT state, attempt_count, error_code FROM in_flight WHERE message_id = ?1",
                [message.0.as_str()],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let state = row.get::<String>(0).unwrap();
        let attempts = row.get::<i64>(1).unwrap();
        let err = row.get::<Option<String>>(2).unwrap();
        if state == "delivered"
            || state == "error"
            || tokio::time::Instant::now() >= delivered_until
        {
            break (state, attempts, err);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    dispatch.abort();
    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    assert!(nexus_common::process_ids::runtime_process_ids_for_pid(server_pid).is_none());

    assert_eq!(
        final_row,
        ("delivered".to_string(), 1, None),
        "T-1249: stale active_turn_id must recover via thread/read + cold reload without sticking"
    );
    let turn_cfgs = read_json_lines(&turn_cfg_log);
    assert_eq!(turn_cfgs.len(), 1);
    assert_eq!(
        turn_cfgs[0]["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "key-new"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn active_writer_on_unarchive_settles_restoration_obligation_and_delivers() {
    let root = tempdir("t1273-active-writer");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&shared_dir).unwrap();
    std::fs::create_dir_all(&codex_home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    let tid = "019f575c-t1273-aw";
    write_rollout(&root, tid);
    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let unarchive_fail = root.join("unarchive-fail");
    let active_writer_file = root.join("unarchive-active-writer");
    std::fs::write(&unarchive_fail, b"fail").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t1273_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                        unarchive_fail.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_UNARCHIVE_ACTIVE_WRITER_FILE",
                        active_writer_file.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1
        .process_ledger(&s_anchor)
        .expect("shared server pid")
        .os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-t1273")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    // Step 1: trigger an unresolved archive restoration obligation (archive succeeds, unarchive fails).
    std::fs::write(&req_log, "").unwrap();
    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_rollout_bravo".into());
    let err = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-rollout",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("transient unarchive failure must still retain unresolved obligation");
    assert!(err.to_string().contains("unresolved"));
    assert!(bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid
    ));

    // Step 2: thread is now demonstrably live with an active writer (-32600 on thread/unarchive).
    // Retry must settle the restoration obligation, bind cleanly, and deliver a user turn.
    std::fs::remove_file(&unarchive_fail).unwrap();
    std::fs::write(&active_writer_file, b"active").unwrap();
    std::fs::write(&req_log, "").unwrap();
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-rollout",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("T-1273: active writer on thread/unarchive must settle restoration obligation");
    assert!(
        !bridge2.has_pending_archive_restoration(
            Some(server_pid),
            &shared_dir.join("codex.sock"),
            tid
        ),
        "T-1273: restoration obligation must be cleared once thread is proven active"
    );
    assert!(bridge2.transport().is_bound(&s_peer));
    let recovery_methods: Vec<String> = read_json_lines(&req_log)
        .into_iter()
        .filter_map(|v| v["method"].as_str().map(str::to_owned))
        .filter(|m| m != "initialize")
        .collect();
    assert_eq!(
        recovery_methods,
        vec!["thread/unarchive", "thread/resume"],
        "T-1273: active-writer settlement must unarchive once and resume without re-archiving: {recovery_methods:?}"
    );

    // Step 3: also verify the verified-reconnect restoration path settles on -32600 active writer.
    let tid2 = "019f575c-t1273-aw2";
    write_rollout(&root, tid2);
    let bare2 = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-t1273-2")
        .await
        .unwrap();
    bare2.thread_resume(tid2).await.unwrap();
    drop(bare2);
    std::fs::remove_file(&active_writer_file).unwrap();
    std::fs::write(&unarchive_fail, b"fail").unwrap();
    let s_peer_two = SessionId("s_rollout_bravo2".into());
    let _ = bridge2
        .launch_with_options(
            s_peer_two.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo2",
                &s_peer_two.0,
                "key-bravo2-rollout",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid2.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("transient unarchive failure must retain obligation for tid2");
    assert!(bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid2
    ));
    std::fs::remove_file(&unarchive_fail).unwrap();
    std::fs::write(&active_writer_file, b"active").unwrap();
    bridge2
        .retry_pending_archive_restoration_via_reconnect(
            Some(server_pid),
            &shared_dir.join("codex.sock"),
            tid2,
        )
        .await
        .expect("T-1273: verified reconnect must settle active-writer restoration obligation");
    assert!(!bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid2
    ));

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn unarchive_not_archived_error_settles_obligation_and_resumes_peer() {
    let root = tempdir("t1285-not-archived");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&shared_dir).unwrap();
    std::fs::create_dir_all(codex_home.join("sessions/2026/07/13")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    // Exact Bravo thread id and live rollout layout under codex_home/sessions/ (NOT archived).
    let tid = "019f575c-727f-77c0-a93d-65d4c1181537";
    let live_rollout = codex_home
        .join("sessions/2026/07/13")
        .join(format!("rollout-2026-07-13T01-25-04-{tid}.jsonl"));
    std::fs::write(
        &live_rollout,
        format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{tid}\"}}}}\n"),
    )
    .unwrap();

    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let unarchive_fail = root.join("unarchive-fail");
    let not_archived_file = root.join("unarchive-not-archived");
    std::fs::write(&unarchive_fail, b"fail").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t1285_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                        unarchive_fail.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_UNARCHIVE_NOT_ARCHIVED_FILE",
                        not_archived_file.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1.process_ledger(&s_anchor).unwrap().os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-t1285")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    // Step 1: seed an unresolved archive restoration obligation.
    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_resume_bravo".into());
    let _ = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-resume",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("initial unarchive failure must retain obligation");
    assert!(bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid
    ));

    // Step 2: switch to "no archived rollout found" -> must settle stale obligation and resume Bravo!
    std::fs::remove_file(&unarchive_fail).unwrap();
    std::fs::write(&not_archived_file, b"1").unwrap();
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-resume",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("not-archived error with live rollout must settle obligation and resume Bravo");

    assert!(
        !bridge2.has_pending_archive_restoration(
            Some(server_pid),
            &shared_dir.join("codex.sock"),
            tid
        ),
        "settled obligation must be cleared"
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn unarchive_timeout_with_live_rollout_settles_obligation_and_resumes_peer() {
    let root = tempdir("t1285-timeout-live");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&shared_dir).unwrap();
    std::fs::create_dir_all(codex_home.join("sessions/2026/07/13")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    let tid = "019f575c-727f-77c0-a93d-65d4c1181537";
    let live_rollout = codex_home
        .join("sessions/2026/07/13")
        .join(format!("rollout-2026-07-13T01-25-04-{tid}.jsonl"));
    std::fs::write(
        &live_rollout,
        format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{tid}\"}}}}\n"),
    )
    .unwrap();

    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let unarchive_fail = root.join("unarchive-fail");
    let unarchive_stall = root.join("unarchive-stall");
    std::fs::write(&unarchive_fail, b"fail").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    // Shorten restoration unarchive timeout for fast deterministic test.
    unsafe {
        std::env::set_var("NEXUS_CODEX_RESTORATION_UNARCHIVE_TIMEOUT_MS", "500");
    }

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t1285_to_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[
                    (
                        "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                        unarchive_fail.to_str().unwrap(),
                    ),
                    (
                        "FAKE_CODEX_UNARCHIVE_STALL_FILE",
                        unarchive_stall.to_str().unwrap(),
                    ),
                ],
                "anchor",
                &s_anchor.0,
                "key-anchor-to",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1.process_ledger(&s_anchor).unwrap().os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-t1285-to")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_resume_to_bravo".into());
    let _ = bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-timeout",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("initial unarchive failure must retain obligation");

    // Now thread/unarchive hangs/times out while rollout is live in sessions/ and NOT archived.
    std::fs::remove_file(&unarchive_fail).unwrap();
    std::fs::write(&unarchive_stall, b"1").unwrap();
    bridge2
        .launch_with_options(
            s_peer.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[],
                "bravo",
                &s_peer.0,
                "key-bravo-timeout",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(tid.into()),
                runtime_store: Some(store.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("T-1285: unarchive timeout with live non-archived rollout must settle obligation and resume Bravo");

    assert!(!bridge2.has_pending_archive_restoration(
        Some(server_pid),
        &shared_dir.join("codex.sock"),
        tid
    ));

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    unsafe {
        std::env::remove_var("NEXUS_CODEX_RESTORATION_UNARCHIVE_TIMEOUT_MS");
    }
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn persistent_unarchive_failure_without_live_rollout_clears_with_terminal_error() {
    let root = tempdir("t1285-terminal-cap");
    let shared_dir = root.join("codex-app-server");
    let codex_home = root.join("codex-home");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&shared_dir).unwrap();
    std::fs::create_dir_all(codex_home.join("archived_sessions")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    // Thread has an archived rollout in archived_sessions/ (not cleared on disk), while
    // sessions/ entry allows launch_with_options to enter reconciliation.
    let tid = "019f575c-t1285-archived";
    write_rollout(&root, tid);
    std::fs::write(
        codex_home
            .join("archived_sessions")
            .join(format!("rollout-2026-07-13T01-25-04-{tid}.jsonl")),
        format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{tid}\"}}}}\n"),
    )
    .unwrap();

    let req_log = root.join("requests.jsonl");
    let effective_probe = root.join("effective.json");
    let unarchive_fail = root.join("unarchive-fail");
    std::fs::write(&unarchive_fail, b"fail").unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let bridge1 = CodexBridge::new();
    let s_anchor = SessionId("s_t1285_cap_anchor".into());
    bridge1
        .launch_with_options(
            s_anchor.clone(),
            reconcile_agent_opts(
                &shared_dir,
                &codex_home,
                &cwd,
                &req_log,
                &effective_probe,
                &[(
                    "FAKE_CODEX_UNARCHIVE_FAIL_FILE",
                    unarchive_fail.to_str().unwrap(),
                )],
                "anchor",
                &s_anchor.0,
                "key-anchor-cap",
            ),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch anchor");
    let server_pid = bridge1.process_ledger(&s_anchor).unwrap().os_pid;

    let bare = CodexAppServerClient::connect(&shared_dir.join("codex.sock"), "bare-t1285-cap")
        .await
        .unwrap();
    bare.thread_resume(tid).await.unwrap();
    drop(bare);

    let bridge2 = CodexBridge::new();
    let s_peer = SessionId("s_resume_cap_bravo".into());
    let mut last_err = String::new();
    for _attempt in 1..=3 {
        let err = bridge2
            .launch_with_options(
                s_peer.clone(),
                reconcile_agent_opts(
                    &shared_dir,
                    &codex_home,
                    &cwd,
                    &req_log,
                    &effective_probe,
                    &[],
                    "bravo",
                    &s_peer.0,
                    "key-bravo-cap",
                ),
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some(tid.into()),
                    runtime_store: Some(store.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect_err("persistent unarchive failure must fail");
        last_err = err.to_string();
    }
    assert!(
        last_err.contains("terminally") && last_err.contains("cleared"),
        "bounded retry cap must return clear terminal error and clear stale obligation; got: {last_err}"
    );
    assert!(
        !bridge2.has_pending_archive_restoration(
            Some(server_pid),
            &shared_dir.join("codex.sock"),
            tid
        ),
        "after terminal failure, stale obligation must be cleared instead of blocking forever"
    );

    bridge2.finalize_for_shutdown().await;
    bridge1.finalize_for_shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}
