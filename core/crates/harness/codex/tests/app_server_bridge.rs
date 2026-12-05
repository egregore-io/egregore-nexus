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
                proxy_openai_base_url: None,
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
        proxy_openai_base_url: None,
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
        proxy_openai_base_url: None,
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
        "nexus-codex-bridge-{}-{}-{}",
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
        proxy_openai_base_url: None,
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
                        proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                        proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                    proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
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
                proxy_openai_base_url: None,
            },
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                ..Default::default()
            },
        )
        .await
        .expect("launch refused-interrupt session");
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
                        proxy_openai_base_url: None,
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

#[tokio::test]
async fn codex_bridge_cold_bind_publishes_proxy_url_atomically_with_thread_id() {
    use nexus_common::{compose_proxy_route_url, new_proxy_route_token};
    use nexus_contracts::ProxyRouteSuffix;

    let dir = tempdir("proxy-r6");
    let t1 = "thr_r6_1".to_string();
    let t2 = "thr_r6_2".to_string();
    let t_stale = "thr_r6_stale".to_string();
    let t_win = "thr_r6_win".to_string();
    for tid in [&t1, &t2, &t_stale, &t_win] {
        let rollout_dir = dir.join("codex-home/sessions/2026/06");
        std::fs::create_dir_all(&rollout_dir).unwrap();
        let line = serde_json::json!({ "type": "session_meta", "payload": { "id": tid } });
        std::fs::write(
            rollout_dir.join(format!("rollout-{tid}.jsonl")),
            format!("{line}\n"),
        )
        .unwrap();
    }

    let req_log = dir.join("requests.jsonl");
    let entered = dir.join("stale_entered");
    let release = dir.join("stale_release");
    let replied = dir.join("stale_replied");
    let responses = serde_json::json!({
        t1.clone(): { "thread": { "id": t1, "path": "/tmp/r1.jsonl", "ephemeral": false, "turns": [] } },
        t2.clone(): { "thread": { "id": t2, "path": "/tmp/r2.jsonl", "ephemeral": false, "turns": [] } },
        t_stale.clone(): { "thread": { "id": t_stale, "path": "/tmp/rs.jsonl", "ephemeral": false, "turns": [] } },
        t_win.clone(): { "thread": { "id": t_win, "path": "/tmp/rw.jsonl", "ephemeral": false, "turns": [] } },
    });

    let route_a = compose_proxy_route_url(
        "http://127.0.0.1:4100",
        &new_proxy_route_token(),
        ProxyRouteSuffix::CodexV1,
    )
    .unwrap();
    let route_b = compose_proxy_route_url(
        "http://127.0.0.1:4100",
        &new_proxy_route_token(),
        ProxyRouteSuffix::CodexV1,
    )
    .unwrap();
    let route_c = compose_proxy_route_url(
        "http://127.0.0.1:4100",
        &new_proxy_route_token(),
        ProxyRouteSuffix::CodexV1,
    )
    .unwrap();

    let base_env = vec![
        (
            "FAKE_CODEX_REQUEST_LOG".into(),
            req_log.to_string_lossy().into(),
        ),
        ("FAKE_CODEX_RESUME_RESPONSES".into(), responses.to_string()),
        ("FAKE_CODEX_RESUME_GATE_THREAD".into(), t_stale.clone()),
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
    ];
    let make_opts = |proxy_url| SupervisorOpts {
        codex_exe: FAKE_BIN.into(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: base_env.clone(),
        proxy_openai_base_url: proxy_url,
    };

    let bridge = CodexBridge::new();
    let session = SessionId("r6-cold-bind".into());

    // 1. Start initial no-thread handle (proxy_openai_base_url = None), then cold-bind None -> A.
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(None),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(bridge.transport().bound_thread_id(&session), None);
    assert_eq!(bridge.handle_proxy_openai_base_url(&session), None);

    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_a.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t1.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.transport().bound_thread_id(&session).as_deref(),
        Some(t1.as_str())
    );
    assert_eq!(
        bridge.handle_proxy_openai_base_url(&session).as_ref(),
        Some(&route_a)
    );
    // Repeat-current A succeeds; swapping loaded thread to B refuses.
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_a.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t1.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let swap_err = bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_b.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t1.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(swap_err.to_string().contains("proxy_route_unenforceable"));

    // 2. Unbind transport (retaining live handle with cached A), then cold-bind T2 with B (A -> B).
    bridge.transport().unbind(&session);
    assert_eq!(bridge.transport().bound_thread_id(&session), None);

    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_b.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t2.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.transport().bound_thread_id(&session).as_deref(),
        Some(t2.as_str())
    );
    assert_eq!(
        bridge.handle_proxy_openai_base_url(&session).as_ref(),
        Some(&route_b)
    );
    // Repeating actual B succeeds; requesting stale A (or None) on loaded T2 is refused!
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_b.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t2.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for bad_req in [Some(route_a.clone()), None] {
        let err = bridge
            .launch_with_options(
                session.clone(),
                make_opts(bad_req),
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some(t2.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("proxy_route_unenforceable"));
    }

    // 3. Held stale attempt cannot overwrite the winner's thread_id or cached proxy_openai_base_url.
    bridge.transport().unbind(&session);
    let stale_bridge = bridge.clone();
    let stale_session = session.clone();
    let stale_opts = make_opts(Some(route_a.clone()));
    let stale_tid = t_stale.clone();
    let stale_task = tokio::spawn(async move {
        stale_bridge
            .launch_with_options(
                stale_session,
                stale_opts,
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some(stale_tid),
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

    // Winner cold-binds T_win with route_c while stale attempt is parked in thread/resume.
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_c.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t_win.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    std::fs::write(&release, b"release").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !replied.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(stale_task.await.unwrap().is_err());

    assert_eq!(
        bridge.transport().bound_thread_id(&session).as_deref(),
        Some(t_win.as_str())
    );
    assert_eq!(
        bridge.handle_proxy_openai_base_url(&session).as_ref(),
        Some(&route_c)
    );
    // Repeat C succeeds; stale A is refused.
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_c.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t_win.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_a.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t_win.clone()),
                ..Default::default()
            },
        )
        .await
        .is_err());

    // Verify wire thread/resume payloads carried the exact requested openai_base_url per thread.
    let log_raw = std::fs::read_to_string(&req_log).unwrap();
    let resume_urls: std::collections::HashMap<String, String> = log_raw
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|v| v["method"] == "thread/resume")
        .filter_map(|v| {
            let tid = v["params"]["threadId"].as_str()?.to_string();
            let url = v["params"]["config"]["openai_base_url"]
                .as_str()?
                .to_string();
            Some((tid, url))
        })
        .collect();
    assert_eq!(
        resume_urls.get(&t1).map(String::as_str),
        Some(route_a.expose_url())
    );
    assert_eq!(
        resume_urls.get(&t2).map(String::as_str),
        Some(route_b.expose_url())
    );
    assert_eq!(
        resume_urls.get(&t_win).map(String::as_str),
        Some(route_c.expose_url())
    );

    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn codex_prequalification_snapshot_race_refuses_stale_url_and_allows_current_url() {
    use nexus_common::{compose_proxy_route_url, new_proxy_route_token};
    use nexus_contracts::ProxyRouteSuffix;

    let dir = tempdir("proxy-r6-h1");
    let t1 = "thr_h1_1".to_string();
    let t2 = "thr_h1_2".to_string();
    for tid in [&t1, &t2] {
        let rollout_dir = dir.join("codex-home/sessions/2026/06");
        std::fs::create_dir_all(&rollout_dir).unwrap();
        let line = serde_json::json!({ "type": "session_meta", "payload": { "id": tid } });
        std::fs::write(
            rollout_dir.join(format!("rollout-{tid}.jsonl")),
            format!("{line}\n"),
        )
        .unwrap();
    }

    let responses = serde_json::json!({
        t1.clone(): { "thread": { "id": t1, "path": "/tmp/h1_1.jsonl", "ephemeral": false, "turns": [] } },
        t2.clone(): { "thread": { "id": t2, "path": "/tmp/h1_2.jsonl", "ephemeral": false, "turns": [] } },
    });
    let route_a = compose_proxy_route_url(
        "http://127.0.0.1:4100",
        &new_proxy_route_token(),
        ProxyRouteSuffix::CodexV1,
    )
    .unwrap();
    let route_b = compose_proxy_route_url(
        "http://127.0.0.1:4100",
        &new_proxy_route_token(),
        ProxyRouteSuffix::CodexV1,
    )
    .unwrap();

    let make_opts = |proxy_url| SupervisorOpts {
        codex_exe: FAKE_BIN.into(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_RESUME_RESPONSES".into(), responses.to_string())],
        proxy_openai_base_url: proxy_url,
    };

    let bridge = CodexBridge::new();
    let session = SessionId("r6-h1-prequal".into());

    // Live owned handle caches route_a, then its transport is unbound.
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_a.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t1.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.handle_proxy_openai_base_url(&session).as_ref(),
        Some(&route_a)
    );
    bridge.transport().unbind(&session);
    assert_eq!(bridge.transport().bound_thread_id(&session), None);

    // Pause X right after its prequalification snapshot while requesting known T2 / stale route_a.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let x_bridge = bridge.clone();
    let x_session = session.clone();
    let x_opts = make_opts(Some(route_a.clone()));
    let x_t2 = t2.clone();
    let x_task = tokio::spawn(async move {
        x_bridge
            .launch_with_options_paused_prequalification_for_test(
                x_session,
                x_opts,
                Arc::new(RecSink::default()),
                BridgeLaunchOptions {
                    known_thread_id: Some(x_t2),
                    ..Default::default()
                },
                entered_tx,
                release_rx,
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx)
        .await
        .unwrap()
        .unwrap();

    // B cold-binds T2 with route_b on the same live handle while X is paused.
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_b.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t2.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.transport().bound_thread_id(&session).as_deref(),
        Some(t2.as_str())
    );
    assert_eq!(
        bridge.handle_proxy_openai_base_url(&session).as_ref(),
        Some(&route_b)
    );

    // Resume X: must refuse stale route_a rather than succeeding with mismatched URL A != B.
    let _ = release_tx.send(());
    let x_err = x_task.await.unwrap().unwrap_err();
    assert!(
        x_err.to_string().contains("proxy_route_unenforceable"),
        "expected proxy_route_unenforceable, got: {x_err}"
    );

    // Repeating current route_b on loaded T2 succeeds cleanly.
    bridge
        .launch_with_options(
            session.clone(),
            make_opts(Some(route_b.clone())),
            Arc::new(RecSink::default()),
            BridgeLaunchOptions {
                known_thread_id: Some(t2.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);
}
