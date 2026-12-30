//! Codex app-server bridge integration coverage from the daemon package.
//!
//! This stays hermetic: it launches the fake app-server, creates the rollout a fresh human TUI
//! would write after its first turn, and proves the bridge resumes that thread, binds injection,
//! and forwards notifications. No tmux and no real codex binary are required here.

use std::sync::Arc;

use async_trait::async_trait;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::pty_supervisor::{PtyBackend, PtySupervisor};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, HarnessId, SpawnRequest};
use nexus_harness_codex::storage::CodexRuntimeStateRepo;
use nexus_harness_codex::{CodexAppServerClient, CodexBridge, SupervisorOpts};
use nexus_store::repos::{AgentRuntimes, IdentitySessions, Sessions};
use nexus_store::{DaemonStore, Store};
use portable_pty::PtySize;

mod model_projection_artifacts {
    include!("support/model_projection_artifacts.rs");
}

const FAKE_BIN: &str = env!("CARGO_BIN_EXE_nexus_fake_codex_app_server");

/// Exercise AppState in a child so PATH/HOME and native probes never race another test.
#[cfg(unix)]
#[test]
fn headed_codex_boot_precedes_saved_read_and_viewer() {
    use std::os::unix::fs::PermissionsExt as _;
    const FIXTURE: &str = "NEXUS_CODEX_BOOT_FIXTURE";
    let Some(root) = std::env::var_os(FIXTURE).map(std::path::PathBuf::from) else {
        for case in [
            "replacement",
            "default",
            "override",
            "resume",
            "timeout",
            "cancel",
            "empty",
        ] {
            let root = tempfile::Builder::new()
                .prefix("nx-boot-")
                .tempdir()
                .unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "headed_codex_boot_precedes_saved_read_and_viewer",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("HOME", root.path().join("home"))
                .env("CODEX_HOME", root.path().join("home/.codex"))
                .env("NEXUS_HOME", root.path().join("nexus-home"))
                .env("NEXUS_NO_AUTOSTART", "1")
                .env(FIXTURE, root.path())
                .env("NEXUS_CODEX_BOOT_CASE", case)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{case}:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    let case = std::env::var("NEXUS_CODEX_BOOT_CASE").unwrap();
    // The child owns every process started here. Reap even on assertion failure; never signal
    // a reused PID or a process that is not a direct child of this isolated fixture.
    struct FixtureChildren(std::path::PathBuf);
    impl Drop for FixtureChildren {
        fn drop(&mut self) {
            for name in ["viewer-pid", "backend-pid"] {
                let Some(pid) = std::fs::read_to_string(self.0.join(name))
                    .ok()
                    .and_then(|v| v.trim().parse::<libc::pid_t>().ok())
                else {
                    continue;
                };
                let mut status = 0;
                // SAFETY: waitpid verifies ownership before any signal; each fake execs in place.
                unsafe {
                    if libc::waitpid(pid, &mut status, libc::WNOHANG) == 0 {
                        libc::kill(pid, libc::SIGKILL);
                        while libc::waitpid(pid, &mut status, 0) < 0
                            && std::io::Error::last_os_error().kind()
                                == std::io::ErrorKind::Interrupted
                        {}
                    }
                }
            }
        }
    }
    let _children = FixtureChildren(root.clone());
    let bin = root.join("bin");
    let work = root.join("work");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    std::fs::create_dir_all(root.join("home")).unwrap();
    let saved = root.join("saved.json");
    let requests = root.join("requests.jsonl");
    let viewer = root.join("viewer");
    let premature = root.join("premature");
    let command = bin.join("codex");
    let is_resume = case == "resume";
    if is_resume {
        let rollout = root.join("home/.codex/sessions/2026/11");
        std::fs::create_dir_all(&rollout).unwrap();
        std::fs::write(
            rollout.join("rollout-resume.jsonl"),
            "{\"type\":\"session_meta\",\"payload\":{\"id\":\"fake-thread\"}}\n",
        )
        .unwrap();
        std::fs::write(&saved, "already materialized").unwrap();
    }
    let boot = if case == "override" {
        "My explicit boot"
    } else {
        "Connected to Nexus."
    };
    let script = serde_json::json!([
        {"method":"item/completed","params":{"threadId":"THREAD_ID","turnId":"t1","item":{"id":"u1","type":"userMessage","content":[{"type":"text","text":boot}]}}},
        {"method":"item/agentMessage/delta","params":{"threadId":"THREAD_ID","turnId":"t1","itemId":"a1","delta":"ready"}},
        {"method":"turn/completed","params":{"threadId":"THREAD_ID","turnId":"t1"}}
    ]);
    std::fs::write(&command, format!(
        "#!/bin/sh\nif [ \"$1\" = app-server ]; then\n echo $$ > '{}'\n export FAKE_CODEX_REQUEST_LOG='{}' FAKE_CODEX_SAVED_READ='{}' FAKE_CODEX_SCRIPT='{}'\n exec '{}' \"$@\"\nfi\necho $$ > '{}'\nprintf '%s\\n' \"$@\" > '{}'\nif [ ! -f '{}' ]; then touch '{}'; exit 42; fi\nexec sleep 300\n",
        root.join("backend-pid").display(), requests.display(), saved.display(), script, FAKE_BIN, root.join("viewer-pid").display(), viewer.display(), saved.display(), premature.display())).unwrap();
    std::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _path = EnvGuard::set("PATH", format!("{}:/usr/bin:/bin", bin.display()));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let state = Arc::new(AppState::wire_pty(store.clone(), &Config::default()));
        state.wait_for_runtime_identity_ready().await.unwrap();
        let worker = state.clone();
        let cwd = work.to_string_lossy().into_owned();
        let explicit = match case.as_str() {
            "override" => Some("My explicit boot".to_string()),
            "empty" => Some(String::new()),
            _ => None,
        };
        let launch = tokio::spawn(async move {
            worker.launch_agent_with_program(SpawnRequest {
                kind: HarnessId::new("codex").unwrap(), name: Some("boot-fixture".into()),
                identity_policy: None, cwd: Some(cwd), project: Some("default".into()),
                role: None, initial_prompt: explicit, resume: is_resume.then(|| "fake-thread".into()), harness_args: vec![],
                headless: false, backend: Some("pty".into()),
                auto_reply: None,
                launch_config: None,
                model: None,
                effort: None,
                return_when_starting: false,
            }, "default", "codex", None).await
        });
        if is_resume || case == "empty" {
            let result = launch.await.unwrap();
            if is_resume {
                result.expect("explicit existing native resume succeeds without boot");
                let log = std::fs::read_to_string(&requests).unwrap();
                let calls: Vec<serde_json::Value> = log.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
                assert_eq!(calls.iter().filter(|v| v["method"] == "thread/resume").count(), 1);
                assert!(!calls.iter().any(|v| ["turn/start", "thread/start", "thread/read", "thread/name/set"].contains(&v["method"].as_str().unwrap())));
            } else {
                assert!(result.unwrap_err().message.contains("initial prompt"));
                assert!(!requests.exists(), "explicit empty prompt validation must not start native runtime");
            }
            state.teardown_owned_transports_for_shutdown().await;
            return;
        }
        let read_seen = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if std::fs::read_to_string(&requests).unwrap_or_default().contains("thread/read") { break; }
                if viewer.exists() { break; }
                if launch.is_finished() { break; }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await;
        let early_viewer = viewer.exists();
        if launch.is_finished() && !early_viewer && !std::fs::read_to_string(&requests).unwrap_or_default().contains("thread/read") {
            let outcome = launch.await;
            state.teardown_owned_transports_for_shutdown().await;
            panic!("launch ended before the saved-history probe: {outcome:?}");
        }
        if early_viewer || read_seen.is_err() {
            launch.abort(); let _ = launch.await;
            state.teardown_owned_transports_for_shutdown().await;
            assert!(!early_viewer, "viewer must not spawn before boot turn and readable saved history");
            panic!("expected read-only saved-history probe after actual initial turn");
        }
        let row = Sessions::new(&store).find_by_name("default", "boot-fixture").await.unwrap().unwrap();
        if case == "replacement" {
            // A new owner of the same native thread supersedes this pending launch. The old
            // AppState error path must not kill or release that successor by shared SessionId.
            let supervisor = state.pty_supervisor().unwrap();
            let transport = supervisor.codex_transport();
            let repo = CodexRuntimeStateRepo::new(&store);
            let before = repo.find_by_runtime_id(&row.session_id).await.unwrap().unwrap();
            let client = Arc::new(CodexAppServerClient::connect(before.app_server_sock.as_ref().unwrap(), "successor-owner").await.unwrap());
            transport.bind(row.session_id.clone(), client, "fake-thread".into());
            let successor = transport.capture_viewer_readiness(&row.session_id).unwrap();
            let error = launch.await.unwrap().unwrap_err();
            assert!(error.message.contains("revoked"), "old launch rejects its retired owner: {}", error.message);
            assert!(successor.is_current(), "actual AppState stale-launch cleanup must preserve the successor binding");
            assert_eq!(repo.find_by_runtime_id(&row.session_id).await.unwrap(), Some(before.clone()), "stale launch must preserve successor Codex state");
            let native = nexus_store::repos::NativeThreadBindings::new(&store).find("codex", "fake-thread").await.unwrap().unwrap();
            assert!(native.released_at.is_none(), "stale launch must not release successor native ownership");
            // SAFETY: signal 0 only observes this fixture's own native process.
            assert_eq!(unsafe { libc::kill(before.app_server_pid.unwrap() as libc::pid_t, 0) }, 0, "successor native process must remain alive");
            transport.prompt(&row.session_id, "ordinary successor prompt".into()).await.expect("normal unscoped successor prompt remains usable after old AppState error");
            assert!(successor.is_current());
            assert!(!viewer.exists(), "stale launch must never attach its viewer");
            let log = std::fs::read_to_string(&requests).unwrap();
            let calls: Vec<serde_json::Value> = log.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
            let turns: Vec<_> = calls.iter().filter(|v| v["method"] == "turn/start").collect();
            assert_eq!(turns.len(), 2, "one boot plus the explicit successor usability control");
            assert_eq!(turns[1]["params"]["input"][0]["text"], "ordinary successor prompt");
            state.teardown_owned_transports_for_shutdown().await;
            return;
        }
        if case == "cancel" {
            launch.abort(); assert!(launch.await.unwrap_err().is_cancelled());
            assert!(!viewer.exists());
        } else if case == "timeout" {
            let error = tokio::time::timeout(std::time::Duration::from_secs(35), launch).await.unwrap().unwrap().unwrap_err();
            assert!(error.message.contains("saved") && error.message.contains("fake-thread"), "contextual readiness timeout: {}", error.message);
            assert!(!viewer.exists());
        } else {
            // Metadata alone, a foreign thread, or an ephemeral response cannot open attach.
            let valid = serde_json::json!({"thread":{"id":"fake-thread","path":"/fixture/rollout.jsonl","ephemeral":false,"turns":[{"id":"t1","items":[]}]}});
            for invalid in [
                serde_json::json!({"thread":{"id":"other-thread","path":"/fixture/rollout.jsonl","ephemeral":false,"turns":[{"id":"t1","items":[]}]}}),
                serde_json::json!({"thread":{"id":"fake-thread","path":"/fixture/rollout.jsonl","ephemeral":false,"turns":[]}}),
                serde_json::json!({"thread":{"id":"fake-thread","path":null,"ephemeral":false,"turns":[{"id":"t1","items":[]}]}}),
                serde_json::json!({"thread":{"id":"fake-thread","path":"/fixture/rollout.jsonl","ephemeral":true,"turns":[{"id":"t1","items":[]}]}}),
            ] {
                let before = std::fs::read_to_string(&requests).unwrap().matches("thread/read").count();
                replace_atomically(&saved, &invalid.to_string());
                tokio::time::timeout(std::time::Duration::from_secs(3), async {
                    while std::fs::read_to_string(&requests).unwrap().matches("thread/read").count() < before + 2 {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                }).await.unwrap();
                assert!(!viewer.exists(), "invalid saved history must not unlock attach: {invalid}");
            }
            replace_atomically(&saved, &valid.to_string());
            let spawned = launch.await.unwrap().unwrap();
            assert_eq!(spawned.session_id, row.session_id);
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                while !viewer.exists() { tokio::time::sleep(std::time::Duration::from_millis(10)).await; }
            }).await.unwrap();
            let argv = std::fs::read_to_string(&viewer).unwrap();
            assert!(argv.contains("resume\n") && argv.contains("fake-thread\n"));
            let before = std::fs::read_to_string(&requests).unwrap();
            assert_eq!(state.ensure_codex_appserver_live("boot-fixture", "default").await.unwrap(), spawned.session_id);
            assert_eq!(before, std::fs::read_to_string(&requests).unwrap(), "live reuse must not send a second boot turn");
        }
        if case == "cancel" || case == "timeout" {
            let pid = std::fs::read_to_string(root.join("backend-pid")).unwrap().trim().parse::<libc::pid_t>().unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                // SAFETY: signal 0 observes this fixture's recorded direct child, never mutates it.
                while unsafe { libc::kill(pid, 0) } == 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }).await.expect("failed/canceled fresh launch must retire its owned native process before test teardown");
        }
        state.teardown_owned_transports_for_shutdown().await;
        let log = std::fs::read_to_string(&requests).unwrap();
        let calls: Vec<serde_json::Value> = log.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        let turns: Vec<_> = calls.iter().filter(|v| v["method"] == "turn/start").collect();
        assert_eq!(turns.len(), 1, "one real initial user turn only");
        assert_eq!(turns[0]["params"]["threadId"], "fake-thread");
        assert_eq!(turns[0]["params"]["input"][0]["text"], if case == "override" { "My explicit boot" } else { "Connected to Nexus." });
        assert!(calls.iter().filter(|v| v["method"] == "thread/read").all(|v| v["params"]["includeTurns"] == true));
        assert_eq!(calls.iter().filter(|v| v["method"] == "thread/start").count(), 1);
        assert_eq!(calls.iter().filter(|v| v["method"] == "thread/resume").count(), 0, "readiness is read-only");
        assert!(!calls.iter().any(|v| v["method"] == "thread/name/set"), "boot must not name the thread");
        assert!(!premature.exists());
    });
}

async fn configured_frame(
    rx: &mut tokio::sync::broadcast::Receiver<GatewayStreamFrame>,
    session: &SessionId,
    after: u64,
) -> Result<serde_json::Value, tokio::time::error::Elapsed> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = rx.recv().await.unwrap() {
                let payload = event.payload;
                if payload["runtimeId"] == session.0
                    && payload["modelReport"]["observerActive"] == true
                    && payload["modelReport"]["configured"]["observation"]["modelId"] == "gpt-astra"
                    && payload["modelReport"]["telemetry"]["context"]["observation"]["usedTokens"]
                        ["value"]
                        == 42000
                    && payload["modelReport"]["telemetry"]["quota"]["observation"]["windows"][0]
                        ["usedPercent"]
                        == 42.0
                    && payload["modelReport"]["reportRevision"]
                        .as_u64()
                        .is_some_and(|revision| revision > after)
                {
                    return payload;
                }
            }
        }
    })
    .await
}

#[derive(Default)]
struct RecSink(tokio::sync::Mutex<Vec<WsEvent>>);

#[async_trait]
impl EventSink for RecSink {
    async fn emit(&self, event: WsEvent) {
        self.0.lock().await.push(event);
    }
}

/// Replace a file the fake app-server may be reading at the same moment. `std::fs::write`
/// truncates before writing, so a concurrent `thread/read` could parse an empty or partial
/// file and the fake would stop serving that connection. A same-directory rename swaps in the
/// complete contents in one step.
#[cfg(unix)]
fn replace_atomically(path: &std::path::Path, contents: &str) {
    let staged = path.with_extension("json.staged");
    std::fs::write(&staged, contents).unwrap();
    std::fs::rename(&staged, path).unwrap();
}

fn tempdir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-bridge-{}-{}-{}",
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
    let first_line = serde_json::json!({
        "type": "session_meta",
        "payload": { "id": thread_id }
    });
    std::fs::write(
        rollout_dir.join("rollout-test.jsonl"),
        format!("{first_line}\n"),
    )
    .expect("write rollout");
}

#[cfg(unix)]
fn write_fake_codex_tui(dir: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt as _;

    let path = dir.join("codex");
    std::fs::write(
        &path,
        "#!/bin/sh\nprintf 'fake codex tui ready\\n'\nwhile true; do sleep 1; done\n",
    )
    .expect("write fake codex tui");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .expect("chmod fake codex tui");
    path
}

#[cfg(unix)]
struct EnvGuard {
    key: &'static str,
    previous: Option<std::ffi::OsString>,
}

#[cfg(unix)]
impl EnvGuard {
    fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
        let previous = std::env::var_os(key);
        std::env::set_var(key, value);
        Self { key, previous }
    }
}

#[cfg(unix)]
impl Drop for EnvGuard {
    fn drop(&mut self) {
        match self.previous.take() {
            Some(value) => std::env::set_var(self.key, value),
            None => std::env::remove_var(self.key),
        }
    }
}

#[cfg(unix)]
fn write_fake_codex_command(dir: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt as _;

    let path = dir.join("codex");
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\nif [ \"$1\" = app-server ]; then exec '{}' \"$@\"; fi\nprintf 'fake codex tui ready\\n'\nwhile true; do sleep 1; done\n",
            FAKE_BIN
        ),
    )
    .expect("write fake codex command");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .expect("chmod fake codex command");
    path
}

#[cfg(unix)]
#[test]
fn headed_codex_session_directory_is_private_under_shared_umask() {
    use std::os::unix::fs::PermissionsExt as _;

    const FIXTURE: &str = "NEXUS_CODEX_DIRECTORY_MODE_FIXTURE";
    let Some(root) = std::env::var_os(FIXTURE).map(std::path::PathBuf::from) else {
        let root = tempfile::Builder::new()
            .prefix("nx-mode-")
            .tempdir()
            .unwrap();
        // Set umask before exec, never in the parallel test harness. This subprocess runs only
        // this test, with fixture-owned homes and no inherited provider or Nexus configuration.
        let output = std::process::Command::new("/bin/sh")
            .args(["-c", "umask 0002; exec \"$@\"", "codex-mode-test"])
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "headed_codex_session_directory_is_private_under_shared_umask",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", root.path().join("home"))
            .env("CODEX_HOME", root.path().join("home/.codex"))
            .env("NEXUS_HOME", root.path().join("nexus-home"))
            .env("NEXUS_NO_AUTOSTART", "1")
            .env(FIXTURE, root.path())
            .output()
            .expect("run isolated directory-mode regression");
        assert!(
            output.status.success(),
            "isolated headed Codex launch failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    };

    // Only the isolated subprocess reaches this guard. Kill every fixture-owned transport,
    // then reap its direct children (including the raw-PTY viewer) even if an assertion panics.
    struct OwnedLaunch(PtySupervisor);
    impl Drop for OwnedLaunch {
        fn drop(&mut self) {
            self.0.kill_all();
            let mut status = 0;
            loop {
                // SAFETY: waitpid(-1) waits only for this isolated test process's own children;
                // all its fixture transports have just been killed, and no host daemon is used.
                let result = unsafe { libc::waitpid(-1, &mut status, 0) };
                if result < 0 {
                    if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    break;
                }
            }
        }
    }

    let bin = root.join("bin");
    let cwd = root.join("work");
    let state = root.join("state");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o775)).unwrap();
    let fake_codex = bin.join("codex");
    // exec keeps each fake to one directly owned child; there are no shell-loop descendants.
    std::fs::write(
        &fake_codex,
        format!(
            "#!/bin/sh\nif [ \"$1\" = app-server ]; then exec '{}' \"$@\"; fi\nexec sleep 300\n",
            FAKE_BIN,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_codex, std::fs::Permissions::from_mode(0o755)).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _runtime = runtime.enter();

    for (name, existing_mode, expected_mode) in [
        ("new", None, 0o700),
        ("existing-private", Some(0o700), 0o700),
        ("existing-shared", Some(0o775), 0o775),
    ] {
        let session = SessionId(format!("s_{name}"));
        let case_state = state.join(name);
        std::fs::create_dir_all(&case_state).unwrap();
        std::fs::set_permissions(&case_state, std::fs::Permissions::from_mode(0o775)).unwrap();
        let leaf =
            nexus_harness_codex::CodexAppServer::shared_dir_for_state_dir(&case_state);
        if let Some(mode) = existing_mode {
            std::fs::create_dir(&leaf).unwrap();
            std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        let owner = OwnedLaunch(PtySupervisor::new());
        let launched = runtime.block_on(owner.0.launch_codex_appserver(
            &session,
            "a_directory_mode",
            Some("directory-mode"),
            "default",
            "fixture-client-key",
            "nexus",
            cwd.to_str().unwrap(),
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
            Arc::new(RecSink::default()),
            fake_codex.to_str().unwrap(),
            None,
            case_state.to_str().unwrap(),
            None,
            Vec::new(),
            &[],
            None,
            "pty",
            None,
            None,
        ));
        let leaf_mode = std::fs::metadata(&leaf).unwrap().permissions().mode() & 0o777;
        let parent_mode = std::fs::metadata(&case_state).unwrap().permissions().mode() & 0o777;
        let backend = owner.0.pty_backend_kind(&session);
        drop(owner);
        launched.expect("actual headed Codex production launch with hermetic fake");
        assert_eq!(backend, Some("mux"));
        assert_eq!(
            parent_mode, 0o775,
            "preexisting parent must remain unchanged"
        );
        assert_eq!(
            format!("{leaf_mode:04o}"),
            format!("{expected_mode:04o}"),
            "{name} shared codex-app-server dir mode under umask 0002",
        );
    }
}

#[cfg(unix)]
#[test]
fn fresh_headed_codex_launch_persists_discovered_thread_in_resurrection_capsule() {
    const FIXTURE: &str = "NEXUS_CODEX_CAP_FIXTURE";
    let Some(root) = std::env::var_os(FIXTURE).map(std::path::PathBuf::from) else {
        let root = tempfile::Builder::new()
            .prefix("nx-cap-")
            .tempdir()
            .expect("create isolated fixture root");
        // Run in an isolated child with a short scratch NEXUS_HOME so inherited env (such as
        // nightly's long NEXUS_HOME under ~/.cache/nexus-nightly-scratch/nexus, which pushes
        // app-server.sock past Unix SUN_LEN, or a live ~/.nexus) and parallel tests never collide.
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "fresh_headed_codex_launch_persists_discovered_thread_in_resurrection_capsule",
            "--nocapture",
            "--test-threads=1",
        ])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", root.path().join("h"))
        .env("CODEX_HOME", root.path().join("h/.codex"))
        .env("NEXUS_HOME", root.path().join("nx"))
        .env("NEXUS_NO_AUTOSTART", "1")
        .env(FIXTURE, root.path());
        for passthrough in [
            "NEXUS_MODEL_PROJECTION_FIXTURE_DIR",
            "NEXUS_MODEL_PROJECTION_RUN_ID",
        ] {
            if let Some(value) = std::env::var_os(passthrough) {
                cmd.env(passthrough, value);
            }
        }
        let output = cmd.output().expect("run isolated codex capsule test");
        assert!(
            output.status.success(),
            "isolated fresh headed Codex launch failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    };

    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async move {
        let fake_bin_dir = root.join("bin");
        let work = root.join("work");
        let home = root.join("h");
        std::fs::create_dir_all(&fake_bin_dir).expect("create fake bin dir");
        std::fs::create_dir_all(&work).expect("create work dir");
        std::fs::create_dir_all(&home).expect("create home dir");
        let fake_command = write_fake_codex_command(&fake_bin_dir);
        // Replay captured setup metadata through the actual native client, not requested argv.
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/model_reporting/native.json")).unwrap();
        let native = fixture["rows"]["codex.headed"]["events"][0]["payload"].clone();
        let native_root = native["thread"]["id"].as_str().unwrap();
        let script = std::fs::read_to_string(&fake_command).unwrap();
        std::fs::write(&fake_command, script.replacen("#!/bin/sh\n", &format!(
            "#!/bin/sh\nexport FAKE_CODEX_START_RESPONSE='{}'\nexport FAKE_CODEX_RESUME_RESPONSE='{}'\n", native, native), 1)).unwrap();

        let path = format!(
            "{}:{}",
            fake_bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let _path = EnvGuard::set("PATH", path);
        let _home = EnvGuard::set("HOME", &home);
    let mut usage: serde_json::Value = serde_json::from_str(include_str!(
        "../../harness/codex/tests/fixtures/codex-token-usage.json"
    ))
    .unwrap();
    usage["threadId"] = serde_json::json!("THREAD_ID");
    usage["turnId"] = serde_json::json!("t1");
    let mut baseline: serde_json::Value = serde_json::from_str(include_str!(
        "../../harness/codex/tests/fixtures/codex-token-usage-baseline.json"
    ))
    .unwrap();
    baseline["threadId"] = serde_json::json!("THREAD_ID");
    let quota: serde_json::Value = serde_json::from_str(include_str!(
        "../../harness/codex/tests/fixtures/codex-account-rate-limits.json"
    ))
    .unwrap();
    let initial_prompt_script = serde_json::json!([
        {"method":"thread/tokenUsage/updated", "params":baseline},
        {"method":"turn/started","params":{"threadId":"THREAD_ID","turn":{"id":"t1"}}},
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "userMessage",
                    "id": "um1",
                    "content": [{"type": "text", "text": "boot"}]
                }
            }
        },
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1",
                "delta": "boot acknowledged"
            }
        },
        {
            "method": "thread/tokenUsage/updated", "params": usage.clone()
        },
        {
            "method": "thread/tokenUsage/updated", "params": usage
        },
        { "method": "account/rateLimits/updated", "params": quota },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]);
    let _script = EnvGuard::set("FAKE_CODEX_SCRIPT", initial_prompt_script.to_string());

    let store_path = root.join("nexus.db");
    let daemon = DaemonStore::open(store_path.to_string_lossy().as_ref())
        .await
        .expect("split store");
    let store = Arc::new(daemon.compatibility_store());
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let state = Arc::new(AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &Config::default(),
        Some(publisher),
    ));
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let spawned = state
        .launch_agent_with_program(
            SpawnRequest {
                kind: HarnessId::new("codex").unwrap(),
                name: Some("headed-codex".into()),
                identity_policy: None,
                cwd: Some(work.to_string_lossy().into_owned()),
                project: Some("default".into()),
                role: None,
                initial_prompt: Some("boot".into()),
                resume: None,
                harness_args: Vec::new(),
                headless: false,
                backend: Some("pty".into()),
                auto_reply: None,
                launch_config: None,
                model: None,
                effort: None,
                return_when_starting: false,
            },
            "default",
            "codex",
            None,
        )
        .await
        .expect("fresh headed Codex launch");

    let descriptor = IdentitySessions::new(&store)
        .find(&spawned.session_id.0)
        .await
        .expect("descriptor lookup")
        .expect("resurrection descriptor");
    assert_eq!(
        descriptor.native_resume_key.as_deref(),
        Some(native_root),
        "the first daemon restart must not be the event that makes a headed Codex native thread durable"
    );

    let fresh = configured_frame(&mut frames, &spawned.session_id, 0).await;
    let stored_usage = AgentRuntimes::new(&store)
        .find_by_runtime_id(&spawned.session_id.0)
        .await
        .unwrap()
        .unwrap()
        .model_report
        .unwrap();
    state.teardown_owned_transports_for_shutdown().await;
    let stopped = AgentRuntimes::new(&store)
        .find_by_runtime_id(&spawned.session_id.0)
        .await
        .unwrap()
        .unwrap();
    // The fake viewer does not create a native rollout. Supply the exact captured root in the
    // actual selected home so the ordinary cold-resume path can validate native correlation.
    let native_state = CodexRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&spawned.session_id)
        .await
        .unwrap()
        .unwrap();
    let rollout = native_state.codex_home.unwrap().join("sessions/2026/06");
    std::fs::create_dir_all(&rollout).unwrap();
    std::fs::write(
        rollout.join("rollout-model.jsonl"),
        format!(
            "{}\n",
            serde_json::json!({"type":"session_meta","payload":{"id":native_root}})
        ),
    )
    .unwrap();
    let resumed = state
        .ensure_codex_appserver_live("headed-codex", "default")
        .await;
    let resumed_frame = if resumed.is_ok() {
        // An explicit fixture-only turn on the actual cold app-server connection supplies
        // new-owner telemetry. Setup metadata alone is not a resumed usage observation.
        let current = CodexRuntimeStateRepo::new(&store)
            .find_by_runtime_id(&spawned.session_id)
            .await
            .unwrap()
            .unwrap();
        let client = CodexAppServerClient::connect(
            current.app_server_sock.as_ref().unwrap(),
            "usage-fixture",
        )
        .await
        .unwrap();
        client
            .turn_start(native_root, "fixture measurement")
            .await
            .unwrap();
        configured_frame(
            &mut frames,
            &spawned.session_id,
            fresh
                .as_ref()
                .ok()
                .and_then(|value| value["modelReport"]["reportRevision"].as_u64())
                .unwrap_or(0),
        )
        .await
        .ok()
    } else {
        None
    };
    state.teardown_owned_transports_for_shutdown().await;
    let stopped_frame = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let after = resumed_frame
            .as_ref()
            .and_then(|frame| frame["modelReport"]["reportRevision"].as_u64())
            .unwrap_or(0);
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                let payload = event.payload;
                if payload["runtimeId"] == spawned.session_id.0
                    && payload["active"] == false
                    && payload["presence"] == "offline"
                    && payload["modelReport"]["observerActive"] == false
                    && payload["modelReport"]["reportRevision"]
                        .as_u64()
                        .is_some_and(|r| r > after)
                {
                    break payload;
                }
            }
        }
    })
    .await
    .ok();
    // Park the actual required initial turn AFTER native setup returned. Canceling this outer
    // launch must close its committed model claim even though the native binding still exists.
    let entered = root.join("turn-entered");
    let release = root.join("turn-release");
    let mut cancel_native = native.clone();
    cancel_native["thread"]["id"] = serde_json::json!("cancel-native-root");
    let script = std::fs::read_to_string(&fake_command).unwrap();
    std::fs::write(&fake_command, script.replacen("if [", &format!(
        "export FAKE_CODEX_START_RESPONSE='{}'\nexport FAKE_CODEX_TURN_ENTERED='{}'\nexport FAKE_CODEX_TURN_RELEASE='{}'\nif [",
        cancel_native, entered.display(), release.display()), 1)).unwrap();
    let worker = state.clone();
    let cancel_work = work.to_string_lossy().into_owned();
    let launch = tokio::spawn(async move {
        worker
            .launch_agent_with_program(
                SpawnRequest {
                    kind: HarnessId::new("codex").unwrap(),
                    name: Some("cancel-model".into()),
                    identity_policy: None,
                    cwd: Some(cancel_work),
                    project: Some("default".into()),
                    role: None,
                    initial_prompt: Some("boot".into()),
                    resume: None,
                    harness_args: vec![],
                    headless: false,
                    backend: Some("pty".into()),
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                    return_when_starting: false,
                },
                "default",
                "codex",
                None,
            )
            .await
    });
    let turn_entered = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !entered.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    let cancel_row = Sessions::new(&store)
        .find_by_name("default", "cancel-model")
        .await
        .unwrap();
    let before_cancel = if let Some(row) = &cancel_row {
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&row.session_id.0)
            .await
            .unwrap()
    } else {
        None
    };
    launch.abort();
    let caller_cancelled = launch.await.is_err_and(|error| error.is_cancelled());
    let claim_closed = if let (Some(row), Some(before)) = (&cancel_row, &before_cancel) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let current = AgentRuntimes::new(&store)
                    .find_by_runtime_id(&row.session_id.0)
                    .await
                    .unwrap()
                    .unwrap();
                if current.model_observer_token.is_none()
                    && current.model_report_revision > before.model_report_revision
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok()
    } else {
        false
    };
    std::fs::write(&release, b"release").unwrap();
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(state);
    drop(store);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
    let fresh = fresh.expect("actual headed launch publishes captured configured model");
    let telemetry = &fresh["modelReport"]["telemetry"];
    // A repeat can publish a new receive timestamp between frame/store reads. Compare the
    // actual measurement rather than asserting a nonexistent cross-read snapshot boundary.
    let stored = serde_json::to_value(stored_usage.telemetry).unwrap();
    assert_eq!(stored["usage"]["observation"]["totalTokens"], 930000);
    for value in [&stored, &telemetry] {
        assert_eq!(value["quota"]["observation"]["providerId"], "openai");
        assert!(value["quota"]["observation"].get("accountId").is_none());
        assert_eq!(
            value["quota"]["observation"]["windows"][0]["usedPercent"],
            42.0
        );
        assert_eq!(
            value["quota"]["observation"]["windows"][0]["windowSeconds"],
            18000
        );
        assert_eq!(
            value["quota"]["observation"]["windows"][0]["resetsAt"],
            1800000000000_i64
        );
    }
    assert_eq!(
        stored["context"]["observation"]["remainingPercent"]["value"],
        84.0
    );
    assert_eq!(telemetry["usage"]["observation"]["totalTokens"], 930000);
    assert_eq!(
        telemetry["usage"]["observation"]["scope"],
        "sessionCumulative"
    );
    assert_eq!(
        telemetry["usage"]["observation"]["metadata"]["nativeSessionId"],
        native_root
    );
    assert_eq!(telemetry["usage"]["observation"]["nativeTurnId"], "t1");
    assert!(telemetry["usage"]["observation"].get("resetId").is_none());
    assert_eq!(
        telemetry["context"]["observation"]["effectiveCapacityTokens"]["provenance"],
        "native"
    );
    assert_eq!(
        telemetry["context"]["observation"]["remainingTokens"]["value"],
        158000
    );
    assert_eq!(
        telemetry["context"]["observation"]["usedTokens"]["provenance"],
        "estimated"
    );
    assert_eq!(
        telemetry["context"]["observation"]["remainingPercent"]["value"],
        84.0
    );
    assert!(
        turn_entered,
        "actual initial-turn submission must witness returned native setup"
    );
    assert!(
        before_cancel.is_some_and(|runtime| runtime.model_observer_token.is_some()),
        "outer launch had a committed captured claim"
    );
    assert!(caller_cancelled);
    assert!(
        claim_closed,
        "canceled caller closes its claim before explicit native teardown"
    );
    assert_eq!(fresh["modelReport"]["backend"], "codex.appserver");
    assert_eq!(
        fresh["modelReport"]["configured"]["observation"]["nativeSessionId"],
        native_root
    );
    assert_eq!(
        fresh["modelReport"]["configured"]["observation"]["providerId"],
        "fixture"
    );
    assert!(!stopped.active);
    assert!(stopped.stopped_at.is_some());
    assert_eq!(resumed.unwrap(), spawned.session_id);
    let resumed = resumed_frame.expect("cold resume publishes a newer captured observer");
    assert_eq!(resumed["agentId"], fresh["agentId"]);
    assert_eq!(resumed["runtimeId"], fresh["runtimeId"]);
    assert_eq!(
        resumed["modelReport"]["configured"]["observation"]["nativeSessionId"],
        native_root
    );
    model_projection_artifacts::export(
        "codex",
        "headed",
        &fresh,
        &resumed,
        &stopped_frame.expect("actual offline projection after resumed native owner"),
    );
    });
}

#[cfg(unix)]
#[tokio::test]
async fn codex_remote_viewer_runs_in_daemon_owned_raw_pty() {
    let root = tempdir("codex-appserver-raw-viewer");
    let fake_bin_dir = root.join("bin");
    let cwd = root.join("work");
    std::fs::create_dir_all(&fake_bin_dir).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let fake_codex = write_fake_codex_tui(&fake_bin_dir);
    let supervisor = PtySupervisor::new();
    let session = SessionId("s_codex_raw_viewer".into());

    supervisor
        .launch_codex_remote_raw_pty(
            &session,
            fake_codex.to_str().unwrap(),
            &["--remote".into(), "unix:///tmp/fake-codex.sock".into()],
            cwd.to_str().unwrap(),
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
            &[],
        )
        .await
        .expect("mux Codex viewer should spawn");

    assert_eq!(supervisor.pty_backend_kind(&session), Some("mux"));
    assert!(
        supervisor.terminal_endpoint(&session).is_some(),
        "raw Codex viewer should expose the local terminal socket"
    );

    supervisor.kill(&session);
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(unix)]
#[tokio::test]
async fn codex_restart_adopts_live_app_server_without_spawning_a_duplicate() {
    let root = std::env::temp_dir().join(format!(
        "nx-codex-restart-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos()
    ));
    let fake_bin_dir = root.join("bin");
    let cwd = root.join("work");
    let state_dir = root.join("state");
    std::fs::create_dir_all(&fake_bin_dir).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let fake_codex = write_fake_codex_command(&fake_bin_dir);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let owner = PtySupervisor::with_runtime_store(store.clone());
    let restarted = PtySupervisor::with_runtime_store(store.clone());
    let session = SessionId("s_codex_restart_adopts_live_server".into());
    let sink = Arc::new(RecSink::default());
    let size = PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    };

    owner
        .launch_codex_appserver(
            &session,
            "a_codex_restart_adopts_live_server",
            Some("restart-codex"),
            "default",
            "client-key",
            "nexus",
            cwd.to_str().unwrap(),
            size,
            sink.clone(),
            fake_codex.to_str().unwrap(),
            None,
            state_dir.to_str().unwrap(),
            None,
            Vec::new(),
            &[],
            None,
            "pty",
            None,
            None,
        )
        .await
        .expect("initial headed Codex launch");

    let repo = CodexRuntimeStateRepo::new(&store);
    let owner_state = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("owner runtime state");
    let owner_pid = owner_state
        .app_server_pid
        .expect("the original supervisor owns the app-server process");
    let owner_home = owner_state.codex_home.clone().expect("owner Codex home");
    let session_dir = state_dir.join("codex-sessions").join(&session.0);
    write_rollout(&session_dir, "fake-thread");

    restarted
        .respawn_codex_appserver(
            &session,
            "a_codex_restart_adopts_live_server",
            "restart-codex",
            "default",
            "client-key",
            "nexus",
            cwd.to_str().unwrap(),
            size,
            sink,
            fake_codex.to_str().unwrap(),
            None,
            state_dir.to_str().unwrap(),
            Some("fake-thread".into()),
            vec![owner_home],
            None,
            "pty",
            None,
        )
        .await
        .expect("restart should adopt the live app-server");

    let restarted_state = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("restarted runtime state");
    assert!(
        restarted_state.app_server_adopted,
        "daemon restart must adopt a live app-server instead of replacing it"
    );
    assert_eq!(
        restarted_state.app_server_pid,
        Some(owner_pid),
        "adopted app-server must record the exact surviving app-server PID rather than spawning a replacement"
    );
    assert!(
        nexus_common::process_ids::runtime_process_ids_for_pid(
            u32::try_from(owner_pid).expect("app-server pid fits u32"),
        )
        .is_some(),
        "adoption must leave the original app-server process alive"
    );

    let transport = restarted.codex_transport();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while transport.bound_thread_id(&session).as_deref() != Some("fake-thread") {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("adopted bridge should bind the durable native thread");
    transport
        .prompt(&session, "after restart".into())
        .await
        .expect("adopted bridge should accept a turn");
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !transport.active_turn_sessions().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("adopted completion forwarder should observe turn completion");

    restarted.kill(&session);
    owner.kill(&session);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn bridge_emits_text_update_after_rollout_discovery() {
    let session_dir = tempdir("codex-appserver-launch");
    let sink = Arc::new(RecSink::default());
    let bridge = CodexBridge::new();
    let session = SessionId("test-codex-daemon-bridge".into());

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

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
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
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Text AgentUpdate; got events: {got:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    assert!(bridge.kill(&session));
    let _ = std::fs::remove_dir_all(&session_dir);
}

#[cfg(unix)]
#[path = "support/shared_codex_stop_fixture.rs"]
mod shared_codex_stop_fixture;

/// Isolate terminal sockets/manifests and native fake processes from the operator environment.
#[cfg(unix)]
#[test]
fn shared_codex_supervisor_stop_preserves_refused_owner_and_cleans_only_settled_alpha() {
    run_shared_codex_wrapper_cases(
        "shared_codex_supervisor_stop_preserves_refused_owner_and_cleans_only_settled_alpha",
        &[
            "async-refused",
            "async-settled",
            "sync-refused",
            "sync-settled",
        ],
    );
}

#[cfg(unix)]
#[test]
fn shared_codex_stop_succeeds_when_companion_viewer_already_exited() {
    run_shared_codex_wrapper_cases(
        "shared_codex_stop_succeeds_when_companion_viewer_already_exited",
        &["async-dead-viewer"],
    );
}

#[cfg(unix)]
#[test]
fn shared_codex_direct_shutdown_detach_waits_for_native_stop_and_preserves_refusals() {
    run_shared_codex_wrapper_cases(
        "shared_codex_direct_shutdown_detach_waits_for_native_stop_and_preserves_refusals",
        &["detach-refused", "detach-settled"],
    );
}

#[cfg(unix)]
fn run_shared_codex_wrapper_cases(test_name: &str, cases: &[&str]) {
    const FIXTURE: &str = "NEXUS_R4_WRAPPER_HOME";
    const CASE: &str = "NEXUS_R4_WRAPPER_CASE";
    let Some(home) = std::env::var_os(FIXTURE).map(std::path::PathBuf::from) else {
        for &case in cases {
            let root = tempfile::Builder::new()
                .prefix("nx-r4-home-")
                .tempdir()
                .unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("HOME", root.path().join("home"))
                .env("NEXUS_HOME", root.path().join("nexus"))
                .env("XDG_DATA_HOME", root.path().join("data"))
                .env("XDG_CONFIG_HOME", root.path().join("config"))
                .env("XDG_STATE_HOME", root.path().join("state"))
                .env("NEXUS_NO_SYSTEMD_SCOPE", "1")
                .env("NEXUS_NO_AUTOSTART", "1")
                .env(FIXTURE, root.path())
                .env(CASE, case)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{case}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    for path in [
        home.join("home"),
        home.join("nexus"),
        home.join("data"),
        home.join("config"),
        home.join("state"),
    ] {
        std::fs::create_dir_all(path).unwrap();
    }
    let case = std::env::var(CASE).unwrap();
    assert!(
        cases.contains(&case.as_str()),
        "private wrapper case does not belong to this exact test"
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        use shared_codex_stop_fixture::SharedCodexStopFixture;
        use std::sync::atomic::Ordering;
        use std::time::Duration;
        let supervisor = Arc::new(PtySupervisor::new());
        let refused = case.ends_with("refused");
        let fixture = SharedCodexStopFixture::new(supervisor.clone(), FAKE_BIN, refused).await;
        fixture.start_alpha().await;
        fixture.assert_alpha_retained();
        match case.as_str() {
            "async-refused" => {
                let stopped = tokio::time::timeout(
                    Duration::from_secs(5),
                    supervisor.kill_and_wait(&fixture.alpha),
                )
                .await
                .unwrap();
                assert!(
                    !stopped,
                    "viewer kill(true) must not mask native shared-turn refusal"
                );
                fixture.assert_alpha_retained();
                fixture.assert_exact_alpha_interrupt();
            }
            "async-settled" => {
                let mut stopped = tokio::spawn({
                    let supervisor = supervisor.clone();
                    let alpha = fixture.alpha.clone();
                    async move { supervisor.kill_and_wait(&alpha).await }
                });
                fixture.wait_interrupt_ack().await;
                fixture.assert_alpha_retained();
                assert!(
                    tokio::time::timeout(Duration::from_millis(100), &mut stopped)
                        .await
                        .is_err(),
                    "native ACK is not native terminal settlement"
                );
                fixture.release_interrupt();
                assert!(tokio::time::timeout(Duration::from_secs(5), stopped)
                    .await
                    .unwrap()
                    .unwrap());
                fixture.assert_alpha_removed();
            }
            "sync-refused" => {
                assert!(
                    supervisor.kill(&fixture.alpha),
                    "sync wrapper acknowledges scheduling only"
                );
                fixture.wait_interrupt().await;
                tokio::time::sleep(Duration::from_millis(150)).await;
                fixture.assert_alpha_retained();
                fixture.assert_exact_alpha_interrupt();
            }
            "sync-settled" => {
                assert!(
                    supervisor.kill(&fixture.alpha),
                    "sync wrapper acknowledges scheduling only"
                );
                fixture.wait_interrupt_ack().await;
                fixture.assert_alpha_retained();
                fixture.release_interrupt();
                tokio::time::timeout(Duration::from_secs(5), async {
                    while fixture.alpha_viewer.kills.load(Ordering::SeqCst) == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("scheduled wrapper never cleaned the settled native owner");
                fixture.assert_alpha_removed();
            }
            "async-dead-viewer" => {
                // Native Codex remains active after its companion viewer has already exited.
                fixture.alpha_viewer.alive.store(false, Ordering::SeqCst);
                assert_eq!(PtyBackend::is_alive(fixture.alpha_viewer.as_ref()), Some(false));
                let mut stopped = tokio::spawn({
                    let supervisor = supervisor.clone(); let alpha = fixture.alpha.clone();
                    async move { supervisor.kill_and_wait(&alpha).await }
                });
                fixture.wait_interrupt_ack().await;
                fixture.assert_alpha_bindings_retained();
                assert!(!fixture.alpha_viewer.alive.load(Ordering::SeqCst));
                assert!(tokio::time::timeout(Duration::from_millis(100), &mut stopped).await.is_err(),
                    "a dead viewer is not proof that its still-active native Codex turn settled");
                fixture.release_interrupt();
                assert!(tokio::time::timeout(Duration::from_secs(5), stopped).await.unwrap().unwrap(),
                    "confirmed native stop plus already-dead viewer must not be reported as refusal");
                fixture.assert_dead_alpha_removed();
            }
            "detach-refused" => {
                let detached = tokio::time::timeout(Duration::from_secs(5),
                    supervisor.detach_for_shutdown(&fixture.alpha, false)).await.unwrap();
                assert!(!detached, "non-survivable direct detach must propagate native refusal");
                fixture.assert_alpha_retained();
                fixture.assert_exact_alpha_interrupt();
            }
            "detach-settled" => {
                let mut detached = tokio::spawn({
                    let supervisor = supervisor.clone(); let alpha = fixture.alpha.clone();
                    async move { supervisor.detach_for_shutdown(&alpha, false).await }
                });
                fixture.wait_interrupt_ack().await;
                fixture.assert_alpha_retained();
                assert!(tokio::time::timeout(Duration::from_millis(100), &mut detached).await.is_err(),
                    "non-survivable direct detach cannot destroy the viewer on an ACK alone");
                fixture.release_interrupt();
                assert!(tokio::time::timeout(Duration::from_secs(5), detached).await.unwrap().unwrap());
                fixture.assert_alpha_removed();
            }
            _ => panic!("unknown private wrapper case"),
        }
        fixture.assert_peer_alive();
        fixture.close().await;
    });
}
