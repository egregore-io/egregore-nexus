use super::*;

#[path = "adopted_bus_idle.rs"]
mod adopted_bus_idle;

#[path = "adopted_turn_state.rs"]
mod adopted_turn_state;

#[path = "bus_paste_recovery.rs"]
mod bus_paste_recovery;

#[path = "claude_receipt_suffix.rs"]
mod claude_receipt_suffix;

#[path = "claude_headed_models.rs"]
mod claude_headed_models;

#[path = "claude_bus_queue.rs"]
mod claude_bus_queue;

#[path = "delivery.rs"]
mod delivery;
#[path = "harnesses.rs"]
mod harnesses;
#[path = "interrupted_prompt.rs"]
mod interrupted_prompt;
#[path = "paste_pileup.rs"]
mod paste_pileup;

#[cfg(unix)]
#[path = "opencode_revival.rs"]
mod opencode_revival;

#[path = "antigravity.rs"]
mod antigravity;

#[path = "model_observer_revive.rs"]
mod model_observer_revive;

#[path = "native_model_choice.rs"]
mod native_model_choice_tests;

#[path = "terminal_socket_pre_enter.rs"]
mod terminal_socket;
#[cfg(unix)]
#[path = "headed_hermes_acp.rs"]
mod headed_hermes_acp;
use std::sync::atomic::{AtomicUsize, Ordering};

use nexus_harness_core::native_executable::resolve_opencode_executable;
use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use async_trait::async_trait;
use nexus_contracts::batch::{BatchCounts, NexusBatch};
use nexus_contracts::ports::AgentTurnExecutionPort;
use nexus_harness_claude::native::{
    forwarder::ClaudeHookObservationSink,
    transcript::{parse_hook_record, ClaudeHookRecord},
};
use nexus_harness_core::{native_harness_program, NativeProcessPlatform};
use nexus_pty::PtySession;
use portable_pty::CommandBuilder;

mod model_projection_artifacts {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/support/model_projection_artifacts.rs"
    ));
}

mod claude_operator_live {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/support/claude_operator_live.rs"
    ));
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn headed_model_projection_hermes_claim_precedes_native_and_publishes_after_live_setup() {
    use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use nexus_store::repos::AgentRuntimes;
    use std::os::unix::fs::PermissionsExt;
    for mode in ["success", "cancel", "ledger-error"] {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::create_dir(&source).unwrap();
        let fake = dir.path().join("hermes");
        std::fs::write(&fake, r#"#!/usr/bin/env python3
import asyncio, importlib.util, json, os, pathlib, socket, sqlite3, time
home=pathlib.Path(os.environ['HERMES_HOME']); gates=pathlib.Path(os.environ['HOME'])
s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); s.connect(os.environ['NEXUS_HERMES_BRIDGE_SOCKET'])
s.sendall((json.dumps({'t':'subscribe','token':os.environ['NEXUS_HERMES_BRIDGE_TOKEN']})+'\n').encode())
(gates/'witness').write_text(json.dumps({'session':os.environ['NEXUS_SESSION_ID']}))
if (gates/'cancel').exists():
    incoming=json.loads(s.makefile('rb').readline())
    assert incoming['t']=='incoming'
    (gates/'input-entered').write_text('captured input')
    while not (gates/'release').exists(): time.sleep(.01)
    for kind in ['processing_started','delivered']:
        s.sendall((json.dumps({'t':kind,'id':incoming['id'],'token':os.environ['NEXUS_HERMES_BRIDGE_TOKEN']})+'\n').encode())
    s.sendall((json.dumps({'t':'model_source','token':os.environ['NEXUS_HERMES_BRIDGE_TOKEN']})+'\n').encode())
    assert s.makefile('rb').readline()
    (gates/'released').write_text('bridge processed receipt')
while not (gates/'emit').exists(): time.sleep(.01)
db=sqlite3.connect(home/'state.db')
db.execute('CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY, model TEXT, model_config TEXT, parent_session_id TEXT, ended_at REAL, input_tokens INTEGER, output_tokens INTEGER, cache_read_tokens INTEGER, cache_write_tokens INTEGER, reasoning_tokens INTEGER, api_call_count INTEGER)')
db.execute('INSERT OR REPLACE INTO sessions VALUES(?,?,?,?,?,?,?,?,?,?,?)',('native-root','native-configured','{}',None,None,120,30,80,20,12,3)); db.commit(); db.close()
spec=importlib.util.spec_from_file_location('model_hook',home/'hooks/nexus-model/handler.py')
hook=importlib.util.module_from_spec(spec); spec.loader.exec_module(hook)
asyncio.run(hook.handle('agent:start',{'platform':'nexus','user_id':'nexus','chat_id':'nexus','chat_type':'dm','thread_id':'','session_id':'native-root'}))
while True: time.sleep(1)
"#).unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!("{}:/usr/bin:/bin", dir.path().display());
        if mode == "cancel" {
            std::fs::write(dir.path().join("cancel"), b"").unwrap();
        }
        let _env = crate::cli::ambient::TestEnvGuard::new(&[
            ("HOME", dir.path().to_str()),
            ("HERMES_HOME", source.to_str()),
            ("PATH", Some(&path)),
        ]);
        let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let publisher = GatewayStreamPublisher::new(128);
        let mut frames = publisher.subscribe();
        let mut config = nexus_common::Config::default();
        config.revive_on_startup = false;
        let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
            store.clone(),
            &config,
            Some(publisher),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        struct Cleanup(crate::daemon::AppState, std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                if self.1.join("input-entered").exists() {
                    let _ = std::fs::write(self.1.join("release"), b"");
                    let deadline = std::time::Instant::now() + Duration::from_secs(2);
                    while !self.1.join("released").exists() && std::time::Instant::now() < deadline
                    {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
                self.0.pty_supervisor().unwrap().kill_all();
            }
        }
        let _cleanup = Cleanup(state.clone(), dir.path().to_owned());
        if mode == "ledger-error" {
            store.identity_conn().execute_batch("CREATE TRIGGER model_ledger_error BEFORE UPDATE OF os_pid ON agent_runtimes WHEN NEW.os_pid IS NOT NULL BEGIN SELECT RAISE(ABORT,'native ledger rejected'); END;").await.unwrap();
        }
        let req = serde_json::from_value(serde_json::json!({"kind":"hermes","name":"native-model","backend":"pty","headless":false,"cwd":dir.path().to_str().unwrap(),"initialPrompt":if mode == "cancel" {Some("fixture input")} else {None}})).unwrap();
        let launched = state.clone();
        let task = tokio::spawn(async move { launched.launch_agent(req, "default", None).await });
        let native: serde_json::Value = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(bytes) = std::fs::read(dir.path().join("witness")) {
                    if let Ok(value) = serde_json::from_slice(&bytes) {
                        break value;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual generated gateway process subscribed");
        let session = SessionId(native["session"].as_str().unwrap().into());
        let staged = AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap();
        if mode != "ledger-error" {
            assert!(
                staged
                    .as_ref()
                    .is_some_and(|row| row.model_observer_token.is_some()),
                "native setup must be preceded by captured model claim: {mode}"
            );
        }
        // The ledger failure can already have revoked its committed claim before the fake
        // process writes the witness. Success/cancel above establish pre-native claim ordering.
        assert!(!staged.unwrap().model_report.unwrap().observer_active);
        if mode == "cancel" {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !dir.path().join("input-entered").exists() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("actual native input entered before cancellation");
            assert!(!task.is_finished());
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            let result = task.await.unwrap();
            if mode == "ledger-error" {
                assert!(result
                    .unwrap_err()
                    .message
                    .contains("native ledger rejected"));
            } else {
                result.unwrap();
            }
        }
        if mode != "success" {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let row = AgentRuntimes::new(&store)
                        .find_by_runtime_id(&session.0)
                        .await
                        .unwrap()
                        .unwrap();
                    if row.model_observer_token.is_none() {
                        assert!(!row.model_report.unwrap().observer_active);
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("captured failed launch revokes without shutdown");
        } else {
            std::fs::write(dir.path().join("emit"), b"").unwrap();
            let fresh_frame = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                        if event.payload["runtimeId"] == session.0
                            && event.payload["modelReport"]["configured"]["observation"]["modelId"]
                                == "native-configured"
                            && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                                ["inputTokens"]
                                == 120
                        {
                            assert_eq!(event.payload["modelReport"]["observerActive"], true);
                            assert_eq!(event.payload["modelReport"]["backend"], "hermes.gateway");
                            break event.payload;
                        }
                    }
                }
            })
            .await
            .expect("native hook reaches canonical Rust publisher");
            let first = AgentRuntimes::new(&store)
                .find_by_runtime_id(&session.0)
                .await
                .unwrap()
                .unwrap();
            state
                .ensure_harness_live("native-model", "default")
                .await
                .unwrap();
            assert_eq!(
                AgentRuntimes::new(&store)
                    .find_by_runtime_id(&session.0)
                    .await
                    .unwrap()
                    .unwrap()
                    .model_observer_token,
                first.model_observer_token
            );
            state.pty_supervisor().unwrap().kill_and_wait(&session).await;
            state.presence.materialize_offline(&session).await.unwrap();
            state
                .ensure_harness_live("native-model", "default")
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let row = AgentRuntimes::new(&store)
                        .find_by_runtime_id(&session.0)
                        .await
                        .unwrap()
                        .unwrap();
                    if row.model_observer_token.is_some()
                        && row.model_observer_token != first.model_observer_token
                        && row
                            .model_report
                            .as_ref()
                            .is_some_and(|report| report.observer_active)
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cold native resume owns a fresh observed claim");
            let mut newer = model_projection_artifacts::next(
                &mut frames,
                &session.0,
                fresh_frame["modelReport"]["reportRevision"]
                    .as_u64()
                    .unwrap(),
                true,
                "configured",
            )
            .await;
            while newer["modelReport"]["telemetry"]["usage"]["observation"]["inputTokens"] != 120 {
                newer = model_projection_artifacts::next(
                    &mut frames,
                    &session.0,
                    newer["modelReport"]["reportRevision"].as_u64().unwrap(),
                    true,
                    "configured",
                )
                .await;
            }
            state.presence.materialize_offline(&session).await.unwrap();
            let stopped = model_projection_artifacts::next(
                &mut frames,
                &session.0,
                newer["modelReport"]["reportRevision"].as_u64().unwrap(),
                false,
                "configured",
            )
            .await;
            for body in [&fresh_frame, &newer, &stopped] {
                let usage = &body["modelReport"]["telemetry"]["usage"]["observation"];
                assert_eq!(usage["scope"], "sessionCumulative");
                assert_eq!(usage["inputTokens"], 120);
                assert_eq!(usage["cacheReadTokens"], 80);
                assert_eq!(usage["cacheWriteTokens"], 20);
                assert!(usage.get("totalTokens").is_none());
                assert!(usage.get("resetId").is_none());
                assert_eq!(
                    body["modelReport"]["telemetry"]["context"]["capability"],
                    "supported"
                );
            }
            model_projection_artifacts::export("hermes", "headed", &fresh_frame, &newer, &stopped);
        }
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn headed_model_projection_opencode_stages_and_publishes_fresh_resume_offline() {
    opencode_model_root_fixture("success").await;
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn opencode_model_root_cancel_and_required_ledger_error_do_not_activate() {
    for mode in ["cancel", "ledger-error"] {
        opencode_model_root_fixture(mode).await;
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn opencode_model_root_cold_resume_rejects_wrong_root_and_retains_liveness_cause() {
    for mode in ["resume-owner", "resume-error", "resume-mismatch"] {
        opencode_model_root_fixture(mode).await;
    }
}

#[cfg(unix)]
async fn opencode_model_root_fixture(mode: &str) {
    use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use nexus_store::repos::AgentRuntimes;
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let fake = dir.path().join("native-viewer");
    std::fs::write(&fake, r#"#!/usr/bin/env node
const fs = require('node:fs');
const path = require('node:path');
const {pathToFileURL} = require('node:url');
const home = process.env.HOME;
const root = fs.existsSync(path.join(home,'wrong-root')) ? 'ses_wrong' : 'ses_exact';
const wait = p => new Promise(resolve => { const t = setInterval(() => {if(fs.existsSync(p)){clearInterval(t);resolve();}},5); });
(async () => {
  fs.writeFileSync(path.join(home,'witness'), JSON.stringify({session:process.env.NEXUS_SESSION_ID,pid:process.pid}));
  await wait(path.join(home,'go'));
  fs.writeFileSync(process.env.NEXUS_OPENCODE_READY_PATH,JSON.stringify({sessionId:root,pid:process.pid,readyOwner:fs.existsSync(path.join(home,'wrong-owner'))?'foreign-owner':process.env.NEXUS_NATIVE_READY_OWNER}));
  process.env.NEXUS_OPENCODE_SERVER_URL = 'http://native.invalid';
  process.env.OPENCODE_SERVER_PASSWORD = 'fixture';
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    if (String(url).endsWith('/turn/next')) return new Promise(() => {});
    if (String(url).endsWith('/config/providers')) return new Response(JSON.stringify({providers:[{id:'native-provider',models:{'opaque-selected':{limit:{context:200000}}}}]}),{status:200});
    if (String(url).startsWith('http://native.invalid/')) return new Response(JSON.stringify({id:root}),{status:200});
    return realFetch(url,init);
  };
  const {nexus} = await import(pathToFileURL(process.env.NEXUS_OPENCODE_PLUGIN_PATH).href);
  const hooks = await nexus();
  await wait(path.join(home,'emit'));
  await hooks.event({event:{type:'message.updated',properties:{info:{sessionID:root,id:'native-message',role:'assistant',modelID:'opaque-selected',providerID:'native-provider',time:{created:123}}}}});
  await hooks.event({event:{type:'message.updated',properties:{info:{sessionID:root,id:'native-message',role:'assistant',modelID:'opaque-selected',providerID:'native-provider',finish:'stop',tokens:{input:40000,output:1000,reasoning:100,cache:{read:800,write:100}}}}}});
  setInterval(()=>{},1000);
})().catch(e=>{console.error(e);process.exit(1)});
"#).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[
        ("HOME", dir.path().to_str()),
        ("NEXUS_NODE_BIN", fake.to_str()),
        ("NEXUS_OPENCODE_BIN", fake.to_str()),
    ]);
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    struct Cleanup(crate::daemon::AppState);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            self.0.pty_supervisor().unwrap().kill_all();
        }
    }
    let _cleanup = Cleanup(state.clone());
    let req: nexus_contracts::SpawnRequest = serde_json::from_value(serde_json::json!({"kind":"opencode","name":"model-root","backend":"pty","headless":false,"cwd":dir.path().to_str().unwrap()})).unwrap();
    let launched = state.clone();
    let task = tokio::spawn(async move { launched.launch_agent(req, "default", None).await });
    let witness = dir.path().join("witness");
    let native: serde_json::Value = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(bytes) = std::fs::read(&witness) {
                if let Ok(value) = serde_json::from_slice(&bytes) {
                    break value;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual fake native launch reached ready gate");
    let session = SessionId(native["session"].as_str().unwrap().into());
    let staged = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap();
    assert!(
        staged
            .as_ref()
            .is_some_and(|r| r.model_observer_token.is_some()),
        "claim committed before native launch"
    );
    assert!(!staged.unwrap().model_report.unwrap().observer_active);
    if mode == "cancel" {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    } else {
        if mode == "ledger-error" {
            store.identity_conn().execute_batch("CREATE TRIGGER native_model_ledger_error BEFORE UPDATE OF os_pid ON agent_runtimes WHEN NEW.os_pid IS NOT NULL BEGIN SELECT RAISE(ABORT,'captured ledger failure'); END;").await.unwrap();
        }
        std::fs::write(dir.path().join("go"), b"").unwrap();
        let result = task.await.unwrap();
        if mode == "ledger-error" {
            let error = result.unwrap_err();
            assert!(
                error
                    .message
                    .contains("opencode process-ledger persistence failed"),
                "{error:?}"
            );
            assert!(error.message.contains("captured ledger failure"));
            assert!(
                state
                    .pty_supervisor()
                    .unwrap()
                    .has_opencode_plugin(&session),
                "failure is after native binding returned"
            );
        } else {
            result.unwrap();
        }
    }
    if matches!(mode, "cancel" | "ledger-error") {
        let row = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let row = AgentRuntimes::new(&store)
                    .find_by_runtime_id(&session.0)
                    .await
                    .unwrap()
                    .unwrap();
                if row.model_observer_token.is_none() {
                    break row;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("captured launch failure revokes before coordinator shutdown");
        assert!(!row.model_report.unwrap().observer_active);
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
        return;
    }
    std::fs::write(dir.path().join("emit"), b"").unwrap();
    let fresh_frame = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["turnSelected"]["observation"]["modelId"]
                        == "opaque-selected"
                    && event.payload["modelReport"]["telemetry"]["context"]["observation"]
                        ["usedTokens"]["value"]
                        == 42000
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("actual generated plugin through root and canonical publisher");
    assert_eq!(fresh_frame["modelReport"]["observerActive"], true);
    assert_eq!(fresh_frame["modelReport"]["backend"], "opencode.plugin");
    let first = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    state
        .ensure_opencode_plugin_live("model-root", "default")
        .await
        .unwrap();
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .model_observer_token,
        first.model_observer_token,
        "hot path retains owner"
    );
    state.pty_supervisor().unwrap().kill_and_wait(&session).await;
    state.presence.materialize_offline(&session).await.unwrap();
    std::fs::remove_file(&witness).unwrap();
    std::fs::remove_file(dir.path().join("emit")).unwrap();
    if mode.starts_with("resume-") {
        if mode == "resume-error" {
            store.conn.execute_batch("CREATE TRIGGER native_model_presence_error BEFORE UPDATE OF last_heartbeat ON sessions BEGIN SELECT RAISE(ABORT,'captured native heartbeat failure'); END;").await.unwrap();
        } else if mode == "resume-owner" {
            std::fs::write(dir.path().join("wrong-owner"), b"").unwrap();
        } else {
            std::fs::write(dir.path().join("wrong-root"), b"").unwrap();
        }
        let error = state
            .ensure_opencode_plugin_live("model-root", "default")
            .await
            .unwrap_err();
        let expected = if mode == "resume-error" {
            "captured native heartbeat failure"
        } else {
            "native ready root"
        };
        assert!(error.message.contains(expected), "{error:?}");
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
        let failed = AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap();
        assert!(failed.model_observer_token.is_none());
        assert!(!failed.model_report.unwrap().observer_active);
        return;
    }
    state
        .ensure_opencode_plugin_live("model-root", "default")
        .await
        .unwrap();
    let resumed = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        resumed.model_observer_token, first.model_observer_token,
        "cold resume captures new ownership"
    );
    std::fs::write(dir.path().join("emit"), b"").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = AgentRuntimes::new(&store)
                .find_by_runtime_id(&session.0)
                .await
                .unwrap()
                .unwrap();
            if row.model_report.as_ref().is_some_and(|r| {
                r.observer_active
                    && matches!(
                        r.turn_selected,
                        nexus_contracts::ModelEvidenceSlot::Observed { .. }
                    )
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut newer = model_projection_artifacts::next(
        &mut frames,
        &session.0,
        fresh_frame["modelReport"]["reportRevision"]
            .as_u64()
            .unwrap(),
        true,
        "turnSelected",
    )
    .await;
    while newer["modelReport"]["telemetry"]["context"]["observation"]["usedTokens"]["value"]
        != 42000
    {
        newer = model_projection_artifacts::next(
            &mut frames,
            &session.0,
            newer["modelReport"]["reportRevision"].as_u64().unwrap(),
            true,
            "turnSelected",
        )
        .await;
    }
    state.presence.materialize_offline(&session).await.unwrap();
    let offline = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["reportRevision"].as_i64()
                        == Some(offline.model_report_revision)
                    && event.payload["active"] == false
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(frame["active"], false);
    assert_eq!(frame["stoppedAt"], serde_json::json!(offline.stopped_at));
    assert_eq!(
        frame["modelReport"],
        serde_json::to_value(offline.model_report).unwrap()
    );
    model_projection_artifacts::export("opencode", "headed", &fresh_frame, &newer, &frame);
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

struct ClaudeModelCapture {
    identity: nexus_contracts::model_report::ModelProfileIdentity,
    updates: Mutex<Vec<nexus_contracts::model_report::NativeModelUpdate>>,
    closed: std::sync::atomic::AtomicBool,
    telemetry: Mutex<Vec<nexus_contracts::telemetry::NativeTelemetryUpdate>>,
}
impl nexus_contracts::model_report::ModelObservationSink for ClaudeModelCapture {
    fn accepts_profile(
        &self,
        identity: &nexus_contracts::model_report::ModelProfileIdentity,
    ) -> bool {
        self.identity.matches(identity) && !self.closed.load(Ordering::SeqCst)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        root == "native" && !self.closed.load(Ordering::SeqCst)
    }
    fn observe(&self, update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
        if self.closed.load(Ordering::SeqCst) {
            return false;
        }
        self.updates.lock().unwrap().push(update);
        true
    }
    fn revoke(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }
    fn observe_telemetry(&self, update: nexus_contracts::telemetry::NativeTelemetryUpdate) -> bool {
        if self.closed.load(Ordering::SeqCst) {
            return false;
        }
        self.telemetry.lock().unwrap().push(update);
        true
    }
}

fn claude_model_capture() -> (
    Arc<ClaudeModelCapture>,
    nexus_agent::adapter::NativeModelReporting,
) {
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(ClaudeModelCapture {
        identity: profile.identity().clone(),
        updates: Mutex::new(Vec::new()),
        closed: std::sync::atomic::AtomicBool::new(false),
        telemetry: Mutex::new(Vec::new()),
    });
    let pair = profile.capture(sink.clone()).unwrap();
    (sink, pair)
}

#[test]
fn claude_response_usage_has_independent_api_message_dedupe_under_captured_source() {
    use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue};
    use nexus_harness_claude::native::model_reporting::ClaudeTranscriptRead;
    let dir = temp_test_dir("claude-usage-owner");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"").unwrap();
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let (sink, pair) = claude_model_capture();
    assert!(owner.attach_model_reporting(pair, claude_model_source(&path)));
    let mut bytes = String::new();
    for (index, root, id, input, stop) in [
        (0, "native", "api_one", 120, false),
        (1, "native", "api_one", 120, true),
        (2, "native", "api_one", 999, true),
        (3, "child", "api_two", 999, true),
        (4, "native", "api_two", 12, true),
    ] {
        let row = serde_json::json!({"type":"assistant","isSidechain":false,"sessionId":root,"uuid":format!("block-{index}"),"message":{"type":"message","role":"assistant","id":id,"model":"response-native","stop_reason":if stop {Some("end_turn")} else {None},"usage":{"input_tokens":input,"output_tokens":30,"cache_read_input_tokens":80,"cache_creation_input_tokens":20}}});
        bytes.push_str(&serde_json::to_string(&row).unwrap());
        bytes.push('\n');
        std::fs::write(&path, &bytes).unwrap();
        let read = ClaudeTranscriptRead::open(&path).unwrap();
        owner.observe_models(&path, &read.response_models_after(0), Some(&read), true);
        let expected = match index {
            0 => 0,
            1..=3 => 1,
            _ => 2,
        };
        assert_eq!(
            sink.telemetry.lock().unwrap().len(),
            expected,
            "row {index}: model dedupe must not suppress usage or count content blocks twice"
        );
    }
    let values = sink.telemetry.lock().unwrap();
    let NativeTelemetryUpdate::Usage {
        value: NativeTelemetryValue::Observed(usage),
        ..
    } = values.last().unwrap()
    else {
        panic!("usage")
    };
    assert_eq!(usage.input_tokens.unwrap().get(), 12);
    drop(values);
    owner.close_model_reporting();
    assert!(sink.closed.load(Ordering::SeqCst));
}

#[test]
fn claude_statusline_observation_dedupes_polls_and_ignores_foreign_roots() {
    use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue};
    use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
    use nexus_harness_claude::native::statusline_capture::StatuslineSnapshot;

    let dir = temp_test_dir("claude-statusline-owner");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"").unwrap();
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let (sink, pair) = claude_model_capture();
    assert!(owner.attach_model_reporting(pair, claude_model_source(&path)));

    let make_snapshot =
        |session_id: &str, observed_at: i64, used_pct: f64, quota_pct: f64| StatuslineSnapshot {
            observed_at,
            payload: serde_json::json!({
                "session_id": session_id,
                "context_window": {
                    "context_window_size": 200000,
                    "used_percentage": used_pct,
                    "remaining_percentage": 100.0 - used_pct,
                    "current_usage": {
                        "input_tokens": 10000,
                        "cache_creation_input_tokens": 2000,
                        "cache_read_input_tokens": 8000
                    }
                },
                "rate_limits": {
                    "five_hour": {"used_percentage": quota_pct, "resets_at": 1800000000}
                }
            }),
        };

    // Foreign session snapshot is ignored without revoking or emitting.
    let foreign = make_snapshot("foreign-root", 100, 15.0, 5.0);
    owner.observe_statusline(Some(&foreign));
    assert!(sink.telemetry.lock().unwrap().is_empty());
    assert!(!sink.closed.load(Ordering::SeqCst));

    // Owned root emits Context + Quota once, then identical poll ticks are deduplicated.
    let snap1 = make_snapshot("native", 101, 20.0, 10.0);
    owner.observe_statusline(Some(&snap1));
    assert_eq!(sink.telemetry.lock().unwrap().len(), 2);
    owner.observe_statusline(Some(&snap1));
    assert_eq!(
        sink.telemetry.lock().unwrap().len(),
        2,
        "identical statusline snapshot must not churn on repeated polls"
    );

    // Updated snapshot emits fresh Context + Quota.
    let snap2 = make_snapshot("native", 102, 35.0, 12.5);
    owner.observe_statusline(Some(&snap2));
    let events = sink.telemetry.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert!(matches!(
        &events[2],
        NativeTelemetryUpdate::Context {
            value: NativeTelemetryValue::Observed(ctx),
            ..
        } if ctx.used_percent.as_ref().map(|p| p.value.get()) == Some(35.0)
    ));
    assert!(matches!(
        &events[3],
        NativeTelemetryUpdate::Quota {
            value: NativeTelemetryValue::Observed(quota),
            ..
        } if quota.windows[0].used_percent.map(|p| p.get()) == Some(12.5)
    ));
    drop(events);
    owner.close_model_reporting();
}

#[test]
fn observe_models_above_256k_rejects_interior_rewrite_before_first_sink_emission() {
    use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
    use nexus_harness_claude::native::model_reporting::ClaudeTranscriptRead;
    use std::io::Write;

    let dir = temp_test_dir("r4-observe-above-256k");
    let path = dir.join("transcript.jsonl");
    let mut original = Vec::with_capacity(650 * 1024);
    for i in 0..160 {
        let mut row = serde_json::json!({
            "type": "user",
            "sessionId": "native",
            "uuid": format!("u{i}"),
            "message": {"role": "user", "content": format!("row-{i}")},
            "padding": ""
        });
        let n = row.to_string().len() + 1;
        row["padding"] = serde_json::json!("p".repeat(4096 - n));
        original.extend_from_slice(row.to_string().as_bytes());
        original.push(b'\n');
    }
    std::fs::write(&path, &original).unwrap();

    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let (sink, pair) = claude_model_capture();
    assert!(owner.attach_model_reporting(pair, claude_model_source(&path)));
    let floor = owner.model_byte_floor(&path).expect("model floor");
    assert_eq!(floor, original.len() as u64);

    // Mutate an interior byte at ~200 KiB on the same inode AND append an eligible assistant row.
    let eligible = serde_json::json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": "a-opus",
        "message": {
            "type": "message",
            "role": "assistant",
            "id": "api-opus-1",
            "model": "claude-opus-4-6",
            "content": [{"type": "text", "text": "hello"}],
            "stop_reason": "end_turn"
        }
    })
    .to_string();
    let mut mutated = original;
    let mutate_pos = 3 * 64 * 1024 + 8192;
    mutated[mutate_pos] = if mutated[mutate_pos] == b'p' {
        b'q'
    } else {
        b'p'
    };
    mutated.extend_from_slice(eligible.as_bytes());
    mutated.push(b'\n');
    let mut writer = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    writer.write_all(&mutated).unwrap();
    drop(writer);

    let tail = ClaudeTranscriptRead::open_tail(&path, floor, 262_144).unwrap();
    let records = tail.response_models_after(floor);
    assert_eq!(records.len(), 1);
    owner.observe_models(&path, &records, Some(&tail), true);
    assert!(
        !owner.verify_model_source_full_prefix(),
        "full-prefix verification must detect interior rewrite and revoke model reporting fail-closed"
    );
    assert!(
        sink.closed.load(Ordering::SeqCst),
        "sink must be revoked fail-closed once full-prefix verification detects interior rewrite"
    );
    assert!(!owner.has_live_model_reporting());
}

#[test]
fn observe_models_post_floor_partial_record_never_checkpointed_and_rejects_rewrite() {
    use nexus_contracts::model_report::ModelEvidenceValue;
    use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
    use nexus_harness_claude::native::model_reporting::ClaudeTranscriptRead;
    use std::io::Write;

    let make_prefix = || {
        let mut original = Vec::with_capacity(650 * 1024);
        for i in 0..160 {
            let mut row = serde_json::json!({
                "type": "user",
                "sessionId": "native",
                "uuid": format!("u{i}"),
                "message": {"role": "user", "content": format!("row-{i}")},
                "padding": ""
            });
            let n = row.to_string().len() + 1;
            row["padding"] = serde_json::json!("p".repeat(4096 - n));
            original.extend_from_slice(row.to_string().as_bytes());
            original.push(b'\n');
        }
        original
    };
    let full_row = serde_json::json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": "a-partial-daemon",
        "message": {
            "type": "message",
            "role": "assistant",
            "id": "api-partial-1",
            "model": "claude-opus-4-6",
            "content": [{"type": "text", "text": "completed"}],
            "stop_reason": "end_turn"
        }
    })
    .to_string();
    let split = full_row.find("\"content\"").unwrap();

    // Adverse case: write incomplete post-floor row -> poll 1 (must not checkpoint partial bytes)
    // -> mutate interior byte + complete row -> poll 2 must fail closed with zero emissions.
    {
        let dir = temp_test_dir("r4-partial-adverse");
        let path = dir.join("transcript.jsonl");
        let original = make_prefix();
        std::fs::write(&path, &original).unwrap();

        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let (sink, pair) = claude_model_capture();
        assert!(owner.attach_model_reporting(pair, claude_model_source(&path)));
        let initial_floor = owner.model_byte_floor(&path).unwrap();

        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(&full_row.as_bytes()[..split]).unwrap();
        drop(file);

        let poll1 = ClaudeTranscriptRead::open_tail(&path, initial_floor, 262_144).unwrap();
        let records1 = poll1.response_models_after(initial_floor);
        assert!(records1.is_empty());
        owner.observe_models(&path, &records1, Some(&poll1), false);
        assert_eq!(owner.model_byte_floor(&path), Some(initial_floor));
        assert!(sink.updates.lock().unwrap().is_empty());
        assert!(owner.has_live_model_reporting());

        // Mutate interior byte at ~328 KiB (block 5) and complete the partial row.
        let mut mutated = original;
        let mutate_pos = 5 * 64 * 1024 + 8192;
        mutated[mutate_pos] = if mutated[mutate_pos] == b'p' {
            b'q'
        } else {
            b'p'
        };
        mutated.extend_from_slice(full_row.as_bytes());
        mutated.push(b'\n');
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        writer.write_all(&mutated).unwrap();
        drop(writer);

        let poll2 = ClaudeTranscriptRead::open_tail(&path, initial_floor, 262_144).unwrap();
        let records2 = poll2.response_models_after(initial_floor);
        assert_eq!(records2.len(), 1);
        owner.observe_models(&path, &records2, Some(&poll2), true);
        assert!(
            !owner.verify_model_source_full_prefix(),
            "mutated interior transcript must fail full-prefix verification and revoke when partial row completes"
        );
        assert!(sink.closed.load(Ordering::SeqCst));
        assert!(!owner.has_live_model_reporting());
    }

    // Positive mirror: unmutated partial row completes cleanly -> emits claude-opus-4-6 once.
    {
        let dir = temp_test_dir("r4-partial-positive");
        let path = dir.join("transcript.jsonl");
        let original = make_prefix();
        std::fs::write(&path, &original).unwrap();

        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let (sink, pair) = claude_model_capture();
        assert!(owner.attach_model_reporting(pair, claude_model_source(&path)));
        let initial_floor = owner.model_byte_floor(&path).unwrap();

        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(&full_row.as_bytes()[..split]).unwrap();
        drop(file);

        let poll1 = ClaudeTranscriptRead::open_tail(&path, initial_floor, 262_144).unwrap();
        let records1 = poll1.response_models_after(initial_floor);
        owner.observe_models(&path, &records1, Some(&poll1), false);
        assert_eq!(owner.model_byte_floor(&path), Some(initial_floor));
        assert!(sink.updates.lock().unwrap().is_empty());

        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(&full_row.as_bytes()[split..]).unwrap();
        file.write_all(b"\n").unwrap();
        drop(file);

        let poll2 = ClaudeTranscriptRead::open_tail(&path, initial_floor, 262_144).unwrap();
        let records2 = poll2.response_models_after(initial_floor);
        assert_eq!(records2.len(), 1);
        owner.observe_models(&path, &records2, Some(&poll2), true);

        let updates = sink.updates.lock().unwrap();
        assert_eq!(updates.len(), 1);
        assert!(matches!(
            &updates[0].value,
            ModelEvidenceValue::Observed(obs) if obs.model_id.as_str() == "claude-opus-4-6"
        ));
        assert!(owner.has_live_model_reporting());
    }
}

fn claude_model_source(
    path: &std::path::Path,
) -> crate::daemon::claude_native_forwarder::ClaudeModelSource {
    crate::daemon::claude_native_forwarder::ClaudeModelSource::Ready(
        nexus_harness_claude::native::model_reporting::capture_response_source(
            &path.with_extension("no-hooks"),
            0,
            Some("native"),
            Some(("native", path)),
        )
        .unwrap()
        .unwrap(),
    )
}

struct ClaudeSourceInput(Arc<AtomicUsize>);
#[async_trait]
impl HarnessInput for ClaudeSourceInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err("input reached".into())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn claude_model_pending_source_fences_both_input_paths_and_preserves_legacy() {
    for observed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("pending-source".into()));
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let owner = Arc::new(ClaudeTurnCompletion::new(
            None,
            Some(paths.hook_log_path.clone()),
        ));
        let (sink, pair) = claude_model_capture();
        let source = owner.capture_model_source(&paths, None).unwrap();
        assert!(owner.attach_model_reporting(pair, source));
        let calls = Arc::new(AtomicUsize::new(0));
        let harness = ClaudeNativeHarness {
            input: Arc::new(ClaudeSourceInput(calls.clone())),
            completion: owner.clone(),
        };
        let accept = Arc::new(CountAcceptance::default());
        let mut send = Box::pin(async {
            if observed {
                harness.send_turn_observed("prepared", accept.clone()).await
            } else {
                harness.send_turn("prepared").await
            }
        });
        assert!(
            futures::poll!(&mut send).is_pending(),
            "source must be ready before input handoff"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(accept.count.load(Ordering::SeqCst), 0);
        let path = paths.bridge_dir.join("native.jsonl");
        std::fs::write(&paths.hook_log_path,serde_json::json!({"event":"SessionStart","session_id":"native","transcript_path":path}).to_string()).unwrap();
        owner.observe_hooks(&[], Some(0), true);
        assert_eq!(send.await.unwrap_err(), "input reached");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            sink.updates.lock().unwrap().is_empty(),
            "source readiness is not model evidence"
        );
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let legacy = ClaudeNativeHarness {
        input: Arc::new(ClaudeSourceInput(calls.clone())),
        completion: Arc::new(ClaudeTurnCompletion::default()),
    };
    assert_eq!(
        legacy.send_turn("legacy").await.unwrap_err(),
        "input reached"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn headed_model_projection_claude_attachment_reports_only_new_response() {
    for case in ["resume", "fresh", "delayed", "shutdown-pending"] {
        claude_model_actual_attachment(case).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn claude_model_rejected_admission_preserves_display_but_rejects_modeled_input() {
    claude_model_actual_attachment("rejected-admission").await;
}

#[tokio::test(flavor = "current_thread")]
async fn claude_model_pending_source_timeout_cancel_replacement_and_loss_revoke_only_old() {
    for reason in [
        "timeout",
        "cancel",
        "replaced",
        "forwarder-closed",
        "claim-closed",
        "setup-canceled",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("pending-loss".into()));
        let owner = Arc::new(ClaudeTurnCompletion::new(None, None));
        let (sink, pair) = claude_model_capture();
        let source = owner.capture_model_source(&paths, None).unwrap();
        assert!(owner.attach_model_reporting(pair, source));
        let (new_sink, new_pair) = claude_model_capture();
        let new_owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        assert!(new_owner
            .attach_model_reporting(new_pair, claude_model_source(&dir.path().join("new.jsonl"))));
        if reason == "timeout" {
            assert!(owner
                .wait_for_model_source(Duration::ZERO)
                .await
                .unwrap_err()
                .contains("timed out"));
        } else {
            let mut wait = Box::pin(owner.wait_for_model_source(Duration::from_secs(2)));
            assert!(futures::poll!(&mut wait).is_pending());
            match reason {
                "cancel" => drop(wait),
                "replaced" => {
                    owner.invalidate();
                    assert!(wait.await.unwrap_err().contains("replaced"));
                }
                "forwarder-closed" => {
                    owner.close_model_reporting();
                    assert!(wait.await.unwrap_err().contains("closed"));
                }
                "claim-closed" => {
                    sink.closed.store(true, Ordering::SeqCst);
                    assert!(wait.await.unwrap_err().contains("unavailable"));
                }
                "setup-canceled" => {
                    drop(owner.begin_model_source());
                    assert!(wait.await.unwrap_err().contains("canceled"));
                }
                _ => unreachable!(),
            }
        }
        assert!(
            sink.closed.load(Ordering::SeqCst),
            "{reason}: OLD pending claim must close"
        );
        assert!(
            !new_sink.closed.load(Ordering::SeqCst),
            "{reason}: NEW claim must remain usable"
        );
        new_owner
            .wait_for_model_source(Duration::ZERO)
            .await
            .unwrap();
        assert!(
            owner.wait_for_model_source(Duration::ZERO).await.is_err(),
            "{reason}: cannot fall through after loss"
        );
    }
}

async fn claude_model_actual_attachment(case: &str) {
    let fresh = case != "resume";
    let delayed = matches!(case, "delayed" | "shutdown-pending" | "rejected-admission");
    let shutdown_pending = case == "shutdown-pending";
    use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use nexus_store::repos::AgentRuntimes;
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    // Actual harness descriptor + explicitly captured sidecar owner: real admission,
    // poll forwarder and publisher, not an operator/native process launch or boot adoption.
    let mut request = shared_activation_request("claude-model-root");
    request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
    let session = state.identity.register(request).await.unwrap().session_id;
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let owner = if fresh {
        let owner = Arc::new(ClaudeTurnCompletion::new(
            None,
            Some(paths.hook_log_path.clone()),
        ));
        state
            .pty_supervisor()
            .unwrap()
            .claude_completions
            .lock()
            .unwrap()
            .insert(session.clone(), owner.clone());
        owner
    } else {
        seed_managed_claude_owner(state.pty_supervisor().unwrap(), &session)
    };
    let path = paths.bridge_dir.join("actual-native.jsonl");
    let mut row = serde_json::json!({"type":"assistant","isSidechain":false,"sessionId":"native","message":{"type":"message","role":"assistant","id":"history","model":"old","content":[]}});
    let history = if fresh {
        String::new()
    } else {
        row.to_string()
    };
    if !fresh {
        std::fs::write(&path, &history).unwrap();
    }
    if !delayed {
        std::fs::write(
        &paths.hook_log_path,
        serde_json::json!({"event":"SessionStart","session_id":"native","transcript_path":path})
            .to_string(),
    )
    .unwrap();
    }
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: (!fresh).then(|| "native".into()),
            launch_cwd: dir.path().into(),
            transcript_path: Some(path.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    if case == "rejected-admission" {
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
    }
    state
        .spawn_claude_native_forwarder_if_needed(&session)
        .await;
    let claimed = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    if case == "rejected-admission" {
        assert!(
            claimed.model_observer_token.is_none(),
            "closed coordinator cannot grant a model claim"
        );
        assert!(
            owner.wait_for_model_source(Duration::ZERO).await.is_err(),
            "model-enabled input cannot fall back after admission rejection"
        );
        std::fs::write(&paths.message_delta_log_path,r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"display remains independent"}}"#).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let GatewayStreamFrame::AgentUpdate {
                    session_id,
                    kind,
                    data,
                    ..
                } = frames.recv().await.unwrap()
                {
                    if session_id == session.0 && kind == nexus_contracts::AgentUpdateKind::Text {
                        assert_eq!(data["text"], "display remains independent");
                        break;
                    }
                }
            }
        })
        .await
        .expect("rejected model attachment must not suppress native display forwarding");
        owner.invalidate();
        return;
    }
    assert!(
        claimed.model_observer_token.is_some(),
        "actual attachment must own a committed claim before native output"
    );
    assert!(!claimed.model_report.as_ref().unwrap().observer_active);
    if shutdown_pending {
        let mut ready = Box::pin(owner.wait_for_model_source(Duration::from_secs(2)));
        assert!(futures::poll!(&mut ready).is_pending());
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
        let error = ready.await.unwrap_err();
        assert!(
            error.contains("unavailable") || error.contains("closed"),
            "{error}"
        );
        assert!(
            owner.is_current(),
            "model shutdown is not native-owner invalidation"
        );
        owner.invalidate();
        return;
    }
    if delayed {
        let mut ready = Box::pin(owner.wait_for_model_source(Duration::from_secs(2)));
        assert!(futures::poll!(&mut ready).is_pending());
        std::fs::write(&paths.hook_log_path, serde_json::json!({"event":"SessionStart","session_id":"native","transcript_path":path}).to_string()).unwrap();
        ready.await.unwrap();
    }
    row["message"]["id"] = serde_json::json!("unknown");
    row["message"].as_object_mut().unwrap().remove("model");
    let unknown = format!("{history}\n{row}");
    std::fs::write(&path, &unknown).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let native = ClaudeRuntimeStateRepo::new(&store)
                .find_by_runtime_id(&session)
                .await
                .unwrap()
                .unwrap();
            if native.transcript_cursor >= unknown.len() as i64 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        !AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .model_report
            .unwrap()
            .observer_active,
        "Unknown cannot activate reporting"
    );
    row["message"]["id"] = serde_json::json!("fresh-response");
    row["message"]["model"] = serde_json::json!("claude-native-response");
    row["message"]["stop_reason"] = serde_json::json!("end_turn");
    row["message"]["usage"] = serde_json::json!({"input_tokens":120,"output_tokens":30,"cache_read_input_tokens":80,"cache_creation_input_tokens":20,"output_tokens_details":{"thinking_tokens":12}});
    std::fs::write(&path, format!("{unknown}\n{row}")).unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                let payload = event.payload;
                if payload["runtimeId"] == session.0
                    && payload["modelReport"]["responseReported"]["observation"]["modelId"]
                        == "claude-native-response"
                    && payload["modelReport"]["telemetry"]["usage"]["observation"]["inputTokens"]
                        == 120
                {
                    break payload;
                }
            }
        }
    })
    .await
    .expect("actual Claude forwarder must publish its accepted response model");
    let durable = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame["agentId"], durable.agent_id);
    assert_eq!(
        frame["modelReport"],
        serde_json::to_value(durable.model_report.unwrap()).unwrap()
    );
    assert_eq!(frame["modelReport"]["observerActive"], true);
    assert_eq!(
        frame["modelReport"]["responseReported"]["observation"]["nativeSessionId"],
        "native"
    );
    assert_eq!(
        frame["modelReport"]["responseReported"]["observation"]["nativeMessageId"],
        "fresh-response"
    );
    assert!(frame.get("modelObserverToken").is_none());
    let newer = if case == "fresh" {
        let first_record = row.to_string();
        row["message"]["id"] = serde_json::json!("second-response");
        row["message"]["model"] = serde_json::json!("claude-next-response");
        std::fs::write(&path, format!("{unknown}\n{first_record}\n{row}")).unwrap();
        Some(
            model_projection_artifacts::next(
                &mut frames,
                &session.0,
                frame["modelReport"]["reportRevision"].as_u64().unwrap(),
                true,
                "responseReported",
            )
            .await,
        )
    } else {
        None
    };
    owner.invalidate();
    state.presence.materialize_offline(&session).await.unwrap();
    let stopped = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0 && event.payload["presence"] == "offline"
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .unwrap();
    let durable = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped["active"], false);
    assert_eq!(stopped["stoppedAt"], durable.stopped_at.unwrap());
    assert_eq!(
        stopped["modelReport"],
        serde_json::to_value(durable.model_report.unwrap()).unwrap()
    );
    if let Some(newer) = newer {
        assert_eq!(
            newer["modelReport"]["responseReported"]["observation"]["modelId"],
            "claude-next-response"
        );
        model_projection_artifacts::export("claude", "headed", &frame, &newer, &stopped);
    }
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn claude_model_forwarder_cancelled_before_first_poll_closes_only_captured_reporting() {
    use crate::daemon::claude_native_forwarder::spawn_claude_native_forwarder_with_tool_events;
    let dir = tempfile::tempdir().unwrap();
    let session = SessionId("claude-model-cancel".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let path = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let (sink, pair) = claude_model_capture();
    assert!(owner.attach_model_reporting(pair, claude_model_source(&path)));
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    let worker = spawn_claude_native_forwarder_with_tool_events(
        store,
        session,
        paths,
        Arc::new(DiscardClaudeDisplay),
        Bell::new(),
        250,
        None,
        Some(owner.clone()),
    );
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    assert!(
        sink.closed.load(Ordering::SeqCst),
        "unpolled task cancellation must drop its captured reporter"
    );
    assert!(
        owner.is_current(),
        "model revocation does not fabricate native process death"
    );
}

#[test]
fn claude_model_completion_fences_history_replay_foreign_root_and_replaced_owner() {
    use nexus_harness_claude::native::model_reporting::{
        ClaudeResponseModel, ClaudeTranscriptRead,
    };
    let dir = temp_test_dir("claude-model-owner");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"history").unwrap();
    let initial = ClaudeTranscriptRead::open(&path).unwrap();
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let (sink, pair) = claude_model_capture();
    assert!(owner.attach_model_reporting(pair.clone(), claude_model_source(&path)));
    assert!(
        !owner.attach_model_reporting(pair, claude_model_source(&path)),
        "one source lifetime per native owner"
    );
    let model = ClaudeResponseModel {
        transcript_start: None,
        native_session_id: "native".into(),
        native_message_id: "msg-1".into(),
        model: Ok(Some("response-exact".into())),
        native_reported_at: Some(1),
        usage: None,
    };
    owner.observe_models(&path, &[(model.clone(), 7)], Some(&initial), true);
    assert!(
        sink.updates.lock().unwrap().is_empty(),
        "captured EOF excludes resumed history"
    );
    std::fs::write(&path, b"history new one").unwrap();
    let next = ClaudeTranscriptRead::open(&path).unwrap();
    let mut foreign = model.clone();
    foreign.native_session_id = "child".into();
    owner.observe_models(
        &path,
        &[(foreign, 8), (model.clone(), 15)],
        Some(&next),
        true,
    );
    assert_eq!(sink.updates.lock().unwrap().len(), 1);
    std::fs::write(&path, b"history new one replay").unwrap();
    let replay = ClaudeTranscriptRead::open(&path).unwrap();
    owner.observe_models(&path, &[(model.clone(), 22)], Some(&replay), true);
    assert_eq!(
        sink.updates.lock().unwrap().len(),
        1,
        "same native message cannot become a new response"
    );
    owner.invalidate();
    assert!(sink.closed.load(Ordering::SeqCst));
    owner.observe_models(&path, &[(model, 22)], Some(&replay), true);
    assert_eq!(sink.updates.lock().unwrap().len(), 1);
    drop((initial, next, replay, owner));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn claude_model_completion_source_loss_revoke_is_sticky_and_drop_closes() {
    use nexus_harness_claude::native::model_reporting::ClaudeTranscriptRead;
    let dir = temp_test_dir("claude-model-source");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"old").unwrap();
    let initial = ClaudeTranscriptRead::open(&path).unwrap();
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let (sink, pair) = claude_model_capture();
    assert!(owner.attach_model_reporting(pair, claude_model_source(&path)));
    std::fs::rename(&path, dir.join("old.jsonl")).unwrap();
    std::fs::write(&path, b"old new").unwrap();
    let replacement = ClaudeTranscriptRead::open(&path).unwrap();
    owner.observe_models(&path, &[], Some(&replacement), true);
    assert!(
        sink.closed.load(Ordering::SeqCst),
        "same-path replacement closes captured reporting, not activity policy"
    );
    assert!(owner.is_current());
    let (new_sink, new_pair) = claude_model_capture();
    assert!(!owner.attach_model_reporting(new_pair.clone(), claude_model_source(&path)));
    let next_owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    assert!(next_owner.attach_model_reporting(new_pair, claude_model_source(&path)));
    drop(next_owner);
    assert!(new_sink.closed.load(Ordering::SeqCst));
    drop((owner, initial, replacement));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn attach_model_reporting_with_gateway_publisher_must_not_deadlock() {
    let dir = temp_test_dir("t1161-attach-deadlock");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"").unwrap();
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let published: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_frames = published.clone();
    owner.set_model_state_publisher(Arc::new(move |state| {
        sink_frames.lock().unwrap().push(state);
    }));
    let (_sink, pair) = claude_model_capture();
    let source = claude_model_source(&path);
    let (tx, rx) = std::sync::mpsc::channel();
    let owner_thread = owner.clone();
    std::thread::spawn(move || {
        let attached = owner_thread.attach_model_reporting(pair, source);
        let _ = tx.send(attached);
    });
    let attached = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("attach_model_reporting deadlocked on self.activity while notifying gateway model_state_publisher");
    assert!(attached);
    assert!(
        !published.lock().unwrap().is_empty(),
        "expected live model state push after resolving model source"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn observe_hooks_resolving_pending_model_source_with_publisher_must_not_deadlock() {
    let dir = temp_test_dir("t1161-observe-hooks-deadlock");
    let session = SessionId("s_t1161_observe_hooks_deadlock".into());
    let paths = ClaudeNativeBridgePaths::new(&dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    std::fs::write(&paths.hook_log_path, b"").unwrap();
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript, b"").unwrap();

    let owner = Arc::new(ClaudeTurnCompletion::new(
        Some("native-pending".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let published: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_frames = published.clone();
    owner.set_model_state_publisher(Arc::new(move |state| {
        sink_frames.lock().unwrap().push(state);
    }));
    let (_sink, pair) = claude_model_capture();
    let pending = owner.capture_model_source(&paths, None).unwrap();
    assert!(
        owner.attach_model_reporting(pair, pending),
        "attaching an unresolved Pending source must return cleanly"
    );

    let hook_line = serde_json::json!({
        "event": "SessionStart",
        "payload": {
            "hook_event_name": "SessionStart",
            "session_id": "native-pending",
            "transcript_path": transcript.to_string_lossy(),
        }
    });
    let raw = format!("{hook_line}\n");
    std::fs::write(&paths.hook_log_path, raw.as_bytes()).unwrap();
    let file_len = raw.len() as u64;
    let record = parse_hook_record(&hook_line, file_len);

    let (tx, rx) = std::sync::mpsc::channel();
    let owner_thread = owner.clone();
    std::thread::spawn(move || {
        owner_thread.observe_hooks(&[record], Some(file_len), true);
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(2))
        .expect("observe_hooks deadlocked on self.activity while resolve_model_source notified gateway model_state_publisher");
    assert!(
        !published.lock().unwrap().is_empty(),
        "expected live model state push after resolving pending model source"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn claude_full_lifecycle_with_gateway_stream_socket_never_deadlocks_and_emits_frames() {
    use crate::daemon::gateway_stream_socket::{
        serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
    };
    use nexus_harness_claude::native::model_reporting::{
        ClaudeResponseModel, ClaudeTranscriptRead,
    };
    use nexus_harness_claude::native::statusline_capture::StatuslineSnapshot;
    use tokio::io::{duplex, AsyncReadExt};

    async fn read_frame<R: tokio::io::AsyncRead + Unpin>(reader: &mut R) -> GatewayStreamFrame {
        let len = reader.read_u32().await.unwrap() as usize;
        let mut payload = vec![0_u8; len];
        reader.read_exact(&mut payload).await.unwrap();
        serde_json::from_slice(&payload).unwrap()
    }

    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(64);
    let (client, server) = duplex(16_384);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher.clone(),
        "t1161-token".to_string(),
        "boot_t1161_claude".to_string(),
    ));
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "t1161-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut client_read))
        .await
        .expect("ready frame timeout");
    assert!(matches!(ready, GatewayStreamFrame::Ready { .. }));

    let dir = temp_test_dir("t1161-claude-gw-stream");
    let session = SessionId("s_t1161_claude_gw".into());
    let paths = ClaudeNativeBridgePaths::new(&dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript, b"").unwrap();
    std::fs::write(&paths.hook_log_path, b"").unwrap();

    // 1. Direct attach_model_reporting with Ready source over real GatewayStreamSocket.
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let sid = session.0.clone();
    let pub_clone = publisher.clone();
    owner.set_model_state_publisher(Arc::new(move |state| {
        pub_clone.publish_session_model_state(&sid, None, state);
    }));
    let (_sink, pair) = claude_model_capture();
    assert!(owner.attach_model_reporting(pair, claude_model_source(&transcript)));
    let attach_frame = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let GatewayStreamFrame::SessionModelState {
                session_id, state, ..
            } = read_frame(&mut client_read).await
            {
                break (session_id, state);
            }
        }
    })
    .await
    .expect("SessionModelState frame after attach_model_reporting");
    assert_eq!(attach_frame.0, "s_t1161_claude_gw");
    assert_eq!(attach_frame.1["nativeSessionId"], "native");

    // 2. observe_hooks resolving Pending source (including truncated early-return branch),
    //    followed by observe_models, observe_statusline, and invalidate.
    let pending_owner = Arc::new(ClaudeTurnCompletion::new(
        Some("native-pending".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let sid2 = "s_t1161_claude_pending".to_string();
    let pub_clone2 = publisher.clone();
    pending_owner.set_model_state_publisher(Arc::new(move |state| {
        pub_clone2.publish_session_model_state(&sid2, None, state);
    }));
    let (_sink2, pair2) = claude_model_capture();
    let pending_source = pending_owner.capture_model_source(&paths, None).unwrap();
    assert!(pending_owner.attach_model_reporting(pair2, pending_source));

    let hook_line = serde_json::json!({
        "event": "SessionStart",
        "payload": {
            "hook_event_name": "SessionStart",
            "session_id": "native-pending",
            "transcript_path": transcript.to_string_lossy(),
        }
    });
    let raw = format!("{hook_line}\n");
    std::fs::write(&paths.hook_log_path, raw.as_bytes()).unwrap();
    let file_len = raw.len() as u64;
    let record = parse_hook_record(&hook_line, file_len);
    // Advance offset above file_len first? No, first resolve on a normal complete hook, then also test
    // statusline + transcript model + invalidate!
    pending_owner.observe_hooks(&[record], Some(file_len), true);
    let hook_frame = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let GatewayStreamFrame::SessionModelState {
                session_id, state, ..
            } = read_frame(&mut client_read).await
            {
                if session_id == "s_t1161_claude_pending" {
                    break state;
                }
            }
        }
    })
    .await
    .expect("SessionModelState frame after observe_hooks");
    assert_eq!(hook_frame["nativeSessionId"], "native-pending");

    std::fs::write(&transcript, b"row1\n").unwrap();
    let transcript_read = ClaudeTranscriptRead::open(&transcript).unwrap();
    pending_owner.observe_models(
        &transcript,
        &[(
            ClaudeResponseModel {
                transcript_start: Some(0),
                native_session_id: "native-pending".into(),
                native_message_id: "msg-t1161".into(),
                model: Ok(Some("claude-opus-4-6".into())),
                native_reported_at: Some(10),
                usage: None,
            },
            5,
        )],
        Some(&transcript_read),
        true,
    );

    pending_owner.observe_statusline(Some(&StatuslineSnapshot {
        observed_at: 2000,
        payload: serde_json::json!({
            "session_id": "native-pending",
            "model": {"id": "claude-opus-4-6", "display_name": "Opus 4.6"},
            "effort": {"level": "high"}
        }),
    }));
    let statusline_frame = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let GatewayStreamFrame::SessionModelState {
                session_id, state, ..
            } = read_frame(&mut client_read).await
            {
                if session_id == "s_t1161_claude_pending" && state["reportedActive"].is_object() {
                    break state;
                }
            }
        }
    })
    .await
    .expect("SessionModelState frame after observe_statusline");
    assert_eq!(
        statusline_frame["reportedActive"]["modelId"],
        "claude-opus-4-6"
    );
    assert_eq!(statusline_frame["reportedActive"]["effort"], "high");

    pending_owner.invalidate();
    let _ = (client_read, client_write);
    let _ = server_task.await;
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn claude_model_state_publisher_callback_is_lock_free_and_reentrant_safe() {
    use nexus_harness_claude::native::statusline_capture::StatuslineSnapshot;

    let dir = temp_test_dir("t1161-claude-reentrant");
    let session = SessionId("s_t1161_reentrant".into());
    let paths = ClaudeNativeBridgePaths::new(&dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript, b"").unwrap();
    std::fs::write(&paths.hook_log_path, b"").unwrap();

    let owner = Arc::new(ClaudeTurnCompletion::new(
        Some("native-reentrant".into()),
        Some(paths.hook_log_path.clone()),
    ));
    let observed_reentrant = Arc::new(AtomicUsize::new(0));
    let owner_cb = owner.clone();
    let count_cb = observed_reentrant.clone();
    // Re-entrant callback locks `owner.activity` via `switch_state_with_active`,
    // `has_open_turn`, and `build_acp_state` on the SAME thread: any caller still
    // holding `activity` or `raw_write_lane` would deadlock immediately.
    owner.set_model_state_publisher(Arc::new(move |_state| {
        let _ = owner_cb.switch_state_with_active();
        let _ = owner_cb.has_open_turn();
        let _ = owner_cb.build_acp_state(None);
        count_cb.fetch_add(1, Ordering::SeqCst);
    }));

    let (_sink, pair) = claude_model_capture();
    let pending = owner.capture_model_source(&paths, None).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let owner_t = owner.clone();
    std::thread::spawn(move || {
        assert!(owner_t.attach_model_reporting(pair, pending));
        let hook_line = serde_json::json!({
            "event": "SessionStart",
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "native-reentrant",
                "transcript_path": transcript.to_string_lossy(),
            }
        });
        let raw = format!("{hook_line}\n");
        std::fs::write(&paths.hook_log_path, raw.as_bytes()).unwrap();
        let file_len = raw.len() as u64;
        let record = parse_hook_record(&hook_line, file_len);
        // Also exercise truncated early-return branch (`file_len < state.offset` after advancing
        // offset first, or normal resolve then statusline then invalidate).
        owner_t.observe_hooks(&[record], Some(file_len), true);
        owner_t.observe_statusline(Some(&StatuslineSnapshot {
            observed_at: 3000,
            payload: serde_json::json!({
                "session_id": "native-reentrant",
                "model": {"id": "claude-sonnet-4-6", "display_name": "Sonnet 4.6"},
            }),
        }));
        owner_t.invalidate();
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(2))
        .expect("re-entrant model_state_publisher deadlocked against caller lock");
    assert!(
        observed_reentrant.load(Ordering::SeqCst) >= 2,
        "expected multiple re-entrant publisher callbacks"
    );
    let _ = std::fs::remove_dir_all(dir);
}

fn native_hook(kind: &str, prompt: &str, offset: u64) -> ClaudeHookRecord {
    parse_hook_record(
        &serde_json::json!({"event": kind, "session_id": "native", "prompt_id": "A", "prompt": prompt}),
        offset,
    )
}

struct LivenessProbeInput {
    alive: bool,
}

struct SubmissionSignalWriter {
    completion: Arc<ClaudeTurnCompletion>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    output: Option<tokio::sync::broadcast::Sender<Vec<u8>>>,
}

struct StructuredAcceptedInput {
    completion: Arc<ClaudeTurnCompletion>,
    emit_native_receipt: bool,
}

#[async_trait]
impl HarnessInput for StructuredAcceptedInput {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        if self.emit_native_receipt {
            let submit = native_hook("UserPromptSubmit", text, 1);
            self.completion.observe_hooks(
                &[submit.clone(), native_hook("Stop", text, 2)],
                Some(2),
                true,
            );
            self.completion.accept_native_user_input(&submit).await;
            self.completion
                .accept_transcript_inputs(&[
                    nexus_harness_claude::native::transcript::TranscriptUserInput {
                        session_id: None,
                        text: text.to_owned(),
                        at_ms: None,
                        end_offset: 1,
                    },
                ])
                .await;
        }
        self.completion.signal();
        Ok(())
    }
}

#[derive(Default)]
struct CountAcceptance {
    count: AtomicUsize,
}

#[async_trait]
impl TurnAcceptanceObserver for CountAcceptance {
    async fn accepted(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}

impl nexus_pty::TerminalWriter for SubmissionSignalWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        if let Some(output) = &self.output {
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = &bytes[6..bytes.len() - 6];
                let text = String::from_utf8_lossy(inner);
                let first_line = text.lines().next().unwrap_or("").trim();
                let frame = format!("\x1b[2J\x1b[H❯ {first_line}\r\n────────────────────\r\n");
                let _ = output.send(frame.into_bytes());
            }
        }
        if bytes == b"\r" {
            self.completion.signal_submission();
        }
        Ok(())
    }
}

struct SubmissionSignalTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writer: Arc<SubmissionSignalWriter>,
}

fn echoing_pty_program() -> &'static str {
    #[cfg(windows)]
    {
        "cmd.exe"
    }
    #[cfg(not(windows))]
    {
        "cat"
    }
}

impl TerminalBackend for SubmissionSignalTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 30))
    }
}

#[async_trait]
impl HarnessInput for LivenessProbeInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn is_alive(&self) -> bool {
        self.alive
    }
}

#[test]
fn opencode_plugin_input_is_dead_when_its_headed_runtime_exits() {
    let bridge: Arc<dyn HarnessInput> = Arc::new(LivenessProbeInput { alive: true });
    let runtime: Arc<dyn HarnessInput> = Arc::new(LivenessProbeInput { alive: false });

    let input = OpenCodeHeadedHarness::new(bridge, runtime);

    assert!(
        !input.is_alive(),
        "a live loopback bridge cannot keep an exited OpenCode TUI online"
    );
}

#[tokio::test]
async fn opencode_headed_acp_never_probes_runtime_and_delegates_retirement() {
    use crate::daemon::opencode_plugin_bridge::{OpenCodeHeadedAcpPolicy, OpenCodePluginBridge};
    use nexus_contracts::{acp::AcpMessage, AcpSessionTarget, AgentId};
    struct Runtime(AtomicUsize);
    #[async_trait]
    impl HarnessInput for Runtime {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            panic!("no TUI injection")
        }
        fn is_alive(&self) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst);
            true
        }
    }
    let target = AcpSessionTarget {
        agent_id: AgentId("a".into()),
        runtime_id: SessionId("r".into()),
        session_id: SessionId("r".into()),
        conversation_id: Some("primary".into()),
    };
    for grant in [false, true] {
        let bridge = OpenCodePluginBridge::start_with_acp_policy(
            SessionId("r".into()),
            AgentId("a".into()),
            Arc::new(DiscardClaudeDisplay),
            Default::default(),
            None,
            if grant {
                OpenCodeHeadedAcpPolicy::ExistingNativePolicy
            } else {
                OpenCodeHeadedAcpPolicy::Deny
            },
        )
        .await
        .unwrap();
        bridge.bind_child_root("ses_root");
        let runtime = Arc::new(Runtime(AtomicUsize::new(0)));
        let input = OpenCodeHeadedHarness::new(bridge.input(), runtime.clone());
        let attached = input.attach_acp(&target).await;
        assert_eq!(
            runtime.0.load(Ordering::SeqCst),
            0,
            "ACP acquisition must not issue blocking runtime probes"
        );
        if grant {
            let mut scope = attached.unwrap();
            input.invalidate_observation_owner();
            assert!(tokio::time::timeout(Duration::from_secs(1), scope.recv())
                .await
                .unwrap()
                .unwrap()
                .is_none());
            scope.close().await.unwrap();
            let scope = input.attach_acp(&target).await.unwrap();
            scope.sender().send(AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#).unwrap()).await.unwrap();
            scope.close().await.unwrap();
        } else {
            assert!(matches!(
                attached,
                Err(nexus_contracts::AcpPortError::Unsupported)
            ));
        }
        assert_eq!(runtime.0.load(Ordering::SeqCst), 0);
        assert!(input.is_alive());
        assert_eq!(
            runtime.0.load(Ordering::SeqCst),
            1,
            "only the explicit existing Core probe should inspect the runtime"
        );
    }
}

#[tokio::test]
async fn opencode_headed_observed_receipt_precedes_completion_without_late_echo() {
    use crate::daemon::opencode_plugin_bridge::OpenCodePluginBridge;
    use serde_json::{json, Value};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn request(
        bridge: &OpenCodePluginBridge,
        method: &str,
        path: &str,
        body: Value,
    ) -> (u16, Value) {
        let body = body.to_string();
        let mut stream = tokio::net::TcpStream::connect(
            bridge
                .endpoint()
                .base_url()
                .strip_prefix("http://")
                .unwrap(),
        )
        .await
        .unwrap();
        stream.write_all(format!(
            "{method} {path} HTTP/1.1\r\nHost: bridge\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            bridge.endpoint().token(), body.len()
        ).as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        let status = response.split_whitespace().nth(1).unwrap().parse().unwrap();
        let body = response.split_once("\r\n\r\n").unwrap().1;
        (
            status,
            if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_str(body).unwrap()
            },
        )
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        let bridge = OpenCodePluginBridge::start(
            SessionId("s_headed_receipt_fixture".into()),
            Arc::new(DiscardClaudeDisplay),
            Default::default(),
        )
        .await
        .unwrap();
        let input = Arc::new(OpenCodeHeadedHarness::new(
            bridge.input(),
            Arc::new(LivenessProbeInput { alive: true }),
        ));
        let count = Arc::new(CountAcceptance::default());
        // Equal text is two intentional submissions, not a content-deduplication key.
        for ordinal in 1..=2 {
            let (input, observer) = (input.clone(), count.clone());
            let pending =
                tokio::spawn(
                    async move { input.send_turn_observed("still there?", observer).await },
                );
            let (status, turn) = request(&bridge, "GET", "/turn/next", Value::Null).await;
            assert_eq!(status, 200);
            let path = format!("/turn/{}", turn["id"].as_str().unwrap());
            let binding = json!({"sessionID":"ses_exact", "messageID":format!("msg_{ordinal}")});
            assert_eq!(
                request(&bridge, "POST", &format!("{path}/bind"), binding.clone())
                    .await
                    .0,
                204
            );
            let accepted_body = json!({
                "sessionID": "ses_exact",
                "messageID": format!("msg_{ordinal}"),
                "text": "still there?",
            });
            for _ in 0..2 {
                let (status, receipt) = request(
                    &bridge,
                    "POST",
                    &format!("{path}/accepted"),
                    accepted_body.clone(),
                )
                .await;
                assert_eq!(status, 200);
                assert_eq!(
                    receipt["canonicalEcho"], true,
                    "headed wrapper must pass acceptance authority to the bridge"
                );
            }
            assert_eq!(count.count.load(Ordering::SeqCst), ordinal);
            // T-539: native admission settles the input; turn completion is not awaited.
            pending.await.unwrap().unwrap();
            assert!(
                bridge.input().has_observed_open_turn(),
                "the accepted turn still runs"
            );
            assert_eq!(
                request(&bridge, "POST", &format!("{path}/complete"), json!({}))
                    .await
                    .0,
                204
            );
            assert_eq!(
                count.count.load(Ordering::SeqCst),
                ordinal,
                "completion must not emit another user echo"
            );
        }
        bridge.shutdown();
    })
    .await
    .expect("headed receipt fixture timed out");
}

#[test]
fn claude_raw_prompt_detection_tracks_a_wrapped_live_draft() {
    let live = "status\n❯ existential humanist; begin from Nietzschean self-overcoming.\n  This is explicitly a load-test debate.\n  If a Nexus action fails, stop and wait for the operator.\n────────────────────────────────────────\n⏵⏵ bypass permissions on";
    assert!(claude_raw_prompt_rendered(live));
    assert!(claude_raw_draft_in_input_box(
        live,
        "You are Simone, the claude/pty participant",
        "stop and wait for the operator."
    ));

    let settled = "❯ stop and wait for the operator.\nassistant response\n────────────────────────────────────────\n❯\n────────────────────────────────────────\n⏵⏵ bypass permissions on";
    assert!(claude_raw_prompt_rendered(settled));
    assert!(!claude_raw_draft_in_input_box(
        settled,
        "You are Simone, the claude/pty participant",
        "stop and wait for the operator."
    ));
}

#[tokio::test]
async fn claude_raw_submit_accepts_structured_hook_evidence_while_queue_preview_remains() {
    let completion = Arc::new(ClaudeTurnCompletion::default());
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(16);
    let backend = Arc::new(SubmissionSignalTerminal {
        output: output.clone(),
        writer: Arc::new(SubmissionSignalWriter {
            completion: completion.clone(),
            writes: writes.clone(),
            output: Some(output.clone()),
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);
    output
        .send(
            b"tool call running\r\n\xe2\x9d\xaf \r\n\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n"
                .to_vec(),
        )
        .unwrap();
    let ready_deadline = Instant::now() + Duration::from_secs(1);
    while !terminal.contents().contains('❯') && Instant::now() < ready_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let input = ClaudeRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal,
        completion: completion.clone(),
    };
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "old", 1)], Some(1), true);
    tokio::time::timeout(
        Duration::from_secs(2),
        input.submit_prompt("queued during a tool loop"),
    )
    .await
    .expect("structured hook acceptance should settle before the screen preview disappears")
    .expect("Claude raw PTY submission should succeed");

    let recorded = writes.lock().unwrap();
    assert!(recorded.iter().any(|bytes| bytes == b"\r"));
    assert!(
        !recorded
            .iter()
            .any(|bytes| bytes == &[0x01] || bytes == &[0x0b]),
        "draft-preserving submission must never send C-a/C-k clear keys"
    );
    assert!(
        !recorded.iter().any(|bytes| bytes.contains(&3)),
        "normal submission never sends Ctrl-C"
    );
}

#[tokio::test]
async fn claude_raw_input_rechecks_manual_activity_before_terminal_write() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(16);
    let backend = Arc::new(SubmissionSignalTerminal {
        output: output.clone(),
        writer: Arc::new(SubmissionSignalWriter {
            completion: completion.clone(),
            writes: writes.clone(),
            output: None,
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    let input = ClaudeRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: terminal.clone(),
        completion: completion.clone(),
    };
    // Native input arrived while the raw path was waiting for its terminal readiness projection.
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "manual", 1)],
        Some(1),
        true,
    );
    output
        .send(
            "❯ queued during a tool loop\r\n------------------------\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    while !terminal.contents().contains("queued during") {
        assert!(Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        input.send_turn("queued during a tool loop"),
    )
    .await
    .unwrap();
    assert!(
        result.is_err(),
        "newly observed manual work must reject native admission"
    );
    assert!(writes.lock().unwrap().is_empty());
}

struct EchoingComposerWriter {
    prompt_prefix: &'static str,
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    echo_paste: bool,
    clear_on_enter: bool,
}

impl nexus_pty::TerminalWriter for EchoingComposerWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        if self.echo_paste && bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            let inner = &bytes[6..bytes.len() - 6];
            let text = String::from_utf8_lossy(inner);
            let first_line = text.lines().next().unwrap_or("").trim();
            let frame = format!(
                "\x1b[2J\x1b[H────────────────────\r\n{} {}\r\n────────────────────\r\n",
                self.prompt_prefix, first_line
            );
            let _ = self.output.send(frame.into_bytes());
        } else if self.clear_on_enter && bytes == b"\r" {
            let frame = format!(
                "\x1b[2J\x1b[H────────────────────\r\n{} \r\n────────────────────\r\n",
                self.prompt_prefix
            );
            let _ = self.output.send(frame.into_bytes());
        }
        Ok(())
    }
}

struct EchoingComposerTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writer: Arc<EchoingComposerWriter>,
}

impl TerminalBackend for EchoingComposerTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 30))
    }
}

#[tokio::test]
async fn claude_raw_pty_holds_bus_message_while_human_draft_present_and_delivers_when_empty_and_idle(
) {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let backend = Arc::new(EchoingComposerTerminal {
        output: output.clone(),
        writer: Arc::new(EchoingComposerWriter {
            prompt_prefix: "❯",
            output: output.clone(),
            writes: writes.clone(),
            echo_paste: true,
            clear_on_enter: true,
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output
        .send(
            "────────────────────\r\n❯ human unfinished draft\r\n────────────────────\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    while !terminal.contents().contains("human unfinished draft") {
        tokio::task::yield_now().await;
    }
    // Simulate active human typing inside the 5s HUMAN_TYPING_QUIET_WINDOW (500ms remaining).
    terminal.record_human_input_at(Instant::now() - Duration::from_millis(4500));

    let input = Arc::new(ClaudeRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: terminal.clone(),
        completion: completion.clone(),
    });
    let send_task = tokio::spawn({
        let input = input.clone();
        async move { input.send_turn("bus message after draft").await }
    });

    // While human draft sits in the composer, ZERO bytes may be written (never C-a/C-k, never paste, never Enter).
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        writes.lock().unwrap().is_empty(),
        "Claude raw PTY must hold delivery without clearing or writing while human draft is present; got {:?}",
        *writes.lock().unwrap()
    );

    // Human submits their own draft -> composer becomes empty AND a native turn opens.
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "human unfinished draft", 1)],
        Some(1),
        true,
    );
    output
        .send(
            "\x1b[2J\x1b[H────────────────────\r\n❯ \r\n────────────────────\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        writes.lock().unwrap().is_empty(),
        "Claude raw PTY must continue holding while human turn is still running"
    );

    // Human turn finishes (Stop -> idle) with composer empty -> bus message delivers automatically!
    completion.observe_hooks(&[native_hook("Stop", "", 2)], Some(2), true);
    tokio::time::timeout(Duration::from_secs(3), send_task)
        .await
        .expect("bus message must deliver once composer is empty and idle")
        .unwrap()
        .expect("Claude raw PTY delivery must succeed");

    let recorded = writes.lock().unwrap().clone();
    assert!(
        !recorded.iter().any(|b| b == &[0x01] || b == &[0x0b]),
        "must NEVER send C-a (0x01) or C-k (0x0b) clear keys"
    );
    let paste_idx = recorded
        .iter()
        .position(|b| b.starts_with(b"\x1b[200~"))
        .expect("must emit bracketed paste");
    let enter_idx = recorded
        .iter()
        .position(|b| b == b"\r")
        .expect("must emit Enter after verifying paste");
    assert!(
        paste_idx < enter_idx,
        "Enter must come strictly after paste"
    );
}

#[tokio::test]
async fn antigravity_raw_pty_holds_bus_message_while_human_draft_present_and_delivers_when_empty_and_idle(
) {
    use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
    use nexus_harness_antigravity::native::transcript::parse_hook_record;

    let completion = Arc::new(AntigravityTurnCompletion::new(Some("conv-1".into()), None));
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let backend = Arc::new(EchoingComposerTerminal {
        output: output.clone(),
        writer: Arc::new(EchoingComposerWriter {
            prompt_prefix: ">",
            output: output.clone(),
            writes: writes.clone(),
            echo_paste: true,
            clear_on_enter: true,
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output
        .send(
            "────────────────────\r\n> human unfinished agy draft\r\n────────────────────\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    while !terminal.contents().contains("human unfinished agy draft") {
        tokio::task::yield_now().await;
    }
    // Simulate active human typing inside the 5s HUMAN_TYPING_QUIET_WINDOW (500ms remaining).
    terminal.record_human_input_at(Instant::now() - Duration::from_millis(4500));

    let input = Arc::new(AntigravityRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: terminal.clone(),
        completion: completion.clone(),
    });
    let send_task = tokio::spawn({
        let input = input.clone();
        async move { input.send_turn("bus message for agy").await }
    });

    // While human draft sits in the composer, ZERO bytes may be written.
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        writes.lock().unwrap().is_empty(),
        "Antigravity raw PTY must hold delivery while human draft is present"
    );

    // Human submits their draft -> composer empties and PreInvocation opens a turn.
    completion.observe_hooks(
        &[parse_hook_record(
            &serde_json::json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": "conv-1",
                    "invocationNum": 0,
                    "lastUserInput": "human unfinished agy draft"
                }
            }),
            10,
        )],
        Some(10),
        true,
    );
    output
        .send(
            "\x1b[2J\x1b[H────────────────────\r\n> \r\n────────────────────\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        writes.lock().unwrap().is_empty(),
        "Antigravity raw PTY must continue holding while human turn is still running"
    );

    // Human turn finishes (Stop fullyIdle=true) with composer empty -> bus message delivers!
    completion.observe_hooks(
        &[parse_hook_record(
            &serde_json::json!({
                "event": "Stop",
                "payload": {
                    "hookEventName": "Stop",
                    "conversationId": "conv-1",
                    "fullyIdle": true,
                    "terminationReason": "NO_TOOL_CALL"
                }
            }),
            20,
        )],
        Some(20),
        true,
    );
    tokio::time::timeout(Duration::from_secs(3), send_task)
        .await
        .expect("bus message must deliver once composer is empty and idle")
        .unwrap()
        .expect("Antigravity raw PTY delivery must succeed");

    let recorded = writes.lock().unwrap().clone();
    assert!(!recorded.iter().any(|b| b == &[0x01] || b == &[0x0b]));
    let paste_idx = recorded
        .iter()
        .position(|b| b.starts_with(b"\x1b[200~"))
        .expect("must emit bracketed paste");
    let enter_idx = recorded
        .iter()
        .position(|b| b == b"\r")
        .expect("must emit Enter after verifying paste");
    assert!(paste_idx < enter_idx);
}

#[tokio::test]
async fn headed_raw_pty_refuses_enter_when_paste_is_not_verified_in_composer() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some("conv-1".into()), None));
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(16);
    let backend = Arc::new(EchoingComposerTerminal {
        output: output.clone(),
        writer: Arc::new(EchoingComposerWriter {
            prompt_prefix: ">",
            output: output.clone(),
            writes: writes.clone(),
            echo_paste: false, // Paste is never observed in composer!
            clear_on_enter: false,
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output
        .send(
            "────────────────────\r\n> \r\n────────────────────\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    while !terminal.contents().contains('>') {
        tokio::task::yield_now().await;
    }

    let input = AntigravityRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal,
        completion,
    };
    let err = input
        .send_turn("unverified paste must not press enter")
        .await
        .expect_err("must refuse to press Enter when paste is never observed in composer");
    assert!(
        err.to_ascii_lowercase().contains("enter") || err.to_ascii_lowercase().contains("composer"),
        "expected unverified-paste error, got: {err}"
    );
    let recorded = writes.lock().unwrap().clone();
    assert!(
        recorded.iter().any(|b| b.starts_with(b"\x1b[200~")),
        "bracketed paste should have been attempted"
    );
    assert!(
        !recorded.iter().any(|b| b == b"\r"),
        "Enter MUST NOT be sent when paste was never verified in the composer"
    );
}

struct SimulatedComposerWriter {
    prompt_prefix: &'static str,
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    buffer: Arc<Mutex<String>>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    submitted: Arc<Mutex<Vec<String>>>,
}

impl SimulatedComposerWriter {
    fn new(
        prompt_prefix: &'static str,
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        initial_draft: &str,
    ) -> Self {
        let writer = Self {
            prompt_prefix,
            output,
            buffer: Arc::new(Mutex::new(initial_draft.to_string())),
            writes: Arc::new(Mutex::new(Vec::new())),
            submitted: Arc::new(Mutex::new(Vec::new())),
        };
        writer.repaint();
        writer
    }

    fn repaint(&self) {
        let buf = self.buffer.lock().unwrap().clone();
        let mut frame = String::from("\x1b[2J\x1b[H────────────────────\r\n");
        if buf.is_empty() {
            frame.push_str(self.prompt_prefix);
            frame.push_str(" \r\n");
        } else {
            let mut lines = buf.split('\n');
            let first = lines.next().unwrap_or("");
            frame.push_str(self.prompt_prefix);
            frame.push(' ');
            frame.push_str(first);
            frame.push_str("\r\n");
            for line in lines {
                frame.push_str(line);
                frame.push_str("\r\n");
            }
        }
        frame.push_str("────────────────────\r\n");
        let _ = self.output.send(frame.into_bytes());
    }

    fn set_human_draft(&self, draft: &str) {
        *self.buffer.lock().unwrap() = draft.to_string();
        self.repaint();
    }

    fn current_buffer(&self) -> String {
        self.buffer.lock().unwrap().clone()
    }
}

impl nexus_pty::TerminalWriter for SimulatedComposerWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
            let mut buf = self.buffer.lock().unwrap();
            buf.push_str(&inner);
            drop(buf);
            self.repaint();
        } else if bytes == b"\r" {
            let mut buf = self.buffer.lock().unwrap();
            let sent = std::mem::take(&mut *buf);
            drop(buf);
            self.submitted.lock().unwrap().push(sent);
            self.repaint();
        } else if bytes == [0x01] || bytes == [0x05] {
            // Cursor home/end (no buffer mutation)
        } else if bytes == [0x0b] || bytes == [0x15] {
            // Kill current line
            let mut buf = self.buffer.lock().unwrap();
            if let Some(pos) = buf.rfind('\n') {
                buf.truncate(pos + 1);
            } else {
                buf.clear();
            }
            drop(buf);
            self.repaint();
        } else if bytes == [0x7f] {
            // Backspace deletes one character / newline
            let mut buf = self.buffer.lock().unwrap();
            buf.pop();
            drop(buf);
            self.repaint();
        }
        Ok(())
    }
}

struct SimulatedComposerTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writer: Arc<SimulatedComposerWriter>,
}

impl TerminalBackend for SimulatedComposerTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 30))
    }
}

fn fast_t24_delivery_config() -> HeadedDeliveryConfig {
    HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(3),
        paste_commit_timeout: Duration::from_secs(2),
        submit_verify_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(25),
        submit_retry: Duration::from_millis(250),
        typing_quiet_window: Duration::from_millis(250),
        restore_empty_timeout: Duration::from_millis(250),
    }
}

#[tokio::test]
async fn t24_typing_holds_delivery_until_quiet_window_elapses_on_empty_and_nonempty_composer() {
    let config = fast_t24_delivery_config();
    for (strategy, prefix) in [
        (TuiSubmitStrategy::Claude, "❯"),
        (TuiSubmitStrategy::Antigravity, ">"),
    ] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let writer = Arc::new(SimulatedComposerWriter::new(prefix, output.clone(), ""));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        while !terminal.contents().contains(prefix) {
            tokio::task::yield_now().await;
        }

        // Human keystroke on an EMPTY composer must still hold delivery during the quiet window.
        terminal.record_human_input();
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let profile = HeadedComposerProfile {
            strategy,
            append_trailing_newline: strategy == TuiSubmitStrategy::Claude,
            paste_settle: Duration::from_millis(20),
            label: "headed raw PTY",
        };
        let liveness = Arc::new(LivenessProbeInput { alive: true });
        let deliver = tokio::spawn({
            let liveness = liveness.clone();
            let terminal = terminal.clone();
            let completion = completion.clone();
            async move {
                write_headed_raw_prompt_with_config(
                    liveness.as_ref(),
                    terminal.as_ref(),
                    completion.as_ref(),
                    profile,
                    "bus ping while human active",
                    false,
                    config,
                    None,
                )
                .await
            }
        });

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            writer.writes.lock().unwrap().is_empty(),
            "{strategy:?}: must hold delivery with zero writes during typing quiet window"
        );

        tokio::time::timeout(Duration::from_secs(2), deliver)
            .await
            .expect("must deliver after quiet window elapses")
            .unwrap()
            .expect("delivery should succeed once quiet");
        assert_eq!(writer.submitted.lock().unwrap().len(), 1);
        assert!(
            writer.submitted.lock().unwrap()[0].starts_with("bus ping while human active"),
            "bus message should be submitted after quiet window"
        );
    }
}

#[tokio::test]
async fn t24_quiet_single_and_multiline_drafts_restored_byte_for_byte_across_claude_and_antigravity(
) {
    let config = fast_t24_delivery_config();
    let cases = [
        ("single-line", "unfinished human thought"),
        (
            "multi-line",
            "first draft line\nsecond draft line\nthird draft line",
        ),
        (
            "bracketed-paste",
            "pasted block line 1\npasted block line 2",
        ),
    ];

    for (strategy, prefix) in [
        (TuiSubmitStrategy::Claude, "❯"),
        (TuiSubmitStrategy::Antigravity, ">"),
    ] {
        for (label, draft) in cases {
            let (output, _keepalive) = tokio::sync::broadcast::channel(64);
            let writer = Arc::new(SimulatedComposerWriter::new(prefix, output.clone(), ""));
            let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
                output: output.clone(),
                writer: writer.clone(),
            }));
            if label == "bracketed-paste" {
                // Simulate human entering the draft via bracketed paste > quiet_window ago.
                nexus_pty::TerminalWriter::write_bytes(
                    writer.as_ref(),
                    &nexus_pty::bracketed_paste(draft),
                )
                .unwrap();
                writer.writes.lock().unwrap().clear();
            } else {
                writer.set_human_draft(draft);
            }
            let first_line = draft.lines().next().unwrap();
            while !terminal.contents().contains(first_line) {
                tokio::task::yield_now().await;
            }
            // Mark human input older than the quiet window so Case (2) fires cleanly.
            terminal.record_human_input_at(Instant::now() - Duration::from_secs(10));

            let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
            let profile = HeadedComposerProfile {
                strategy,
                append_trailing_newline: strategy == TuiSubmitStrategy::Claude,
                paste_settle: Duration::from_millis(20),
                label: "headed raw PTY",
            };
            let liveness = LivenessProbeInput { alive: true };
            let bus_msg = format!("bus delivery for {label}");
            write_headed_raw_prompt_with_config(
                &liveness,
                terminal.as_ref(),
                completion.as_ref(),
                profile,
                &bus_msg,
                false,
                config,
                None,
            )
            .await
            .expect("quiet draft-restore delivery must succeed");

            // Bus message submitted ONCE; human draft NEVER submitted!
            let submitted = writer.submitted.lock().unwrap().clone();
            assert_eq!(
                submitted.len(),
                1,
                "{strategy:?}/{label}: only the bus message may be submitted, got {submitted:?}"
            );
            assert_eq!(submitted[0].trim_end_matches('\n'), bus_msg);

            // Exact saved draft restored byte-for-byte in the composer!
            assert_eq!(
                writer.current_buffer(),
                draft,
                "{strategy:?}/{label}: human draft must be restored byte-for-byte"
            );

            // Restored draft MUST arrive via bracketed paste with ZERO trailing Enter after it!
            let writes = writer.writes.lock().unwrap().clone();
            let last_write = writes.last().expect("restore write must exist");
            assert_eq!(
                last_write,
                &nexus_pty::bracketed_paste(draft),
                "{strategy:?}/{label}: final write must be bracketed paste restoring the exact draft (never Enter)"
            );
        }
    }
}

#[tokio::test]
async fn t24_uncertain_or_collapsed_paste_composer_holds_and_surfaces_waiting_notice() {
    let config = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_millis(250),
        paste_commit_timeout: Duration::from_millis(250),
        submit_verify_timeout: Duration::from_millis(250),
        poll_interval: Duration::from_millis(25),
        submit_retry: Duration::from_millis(100),
        typing_quiet_window: Duration::from_millis(50),
        restore_empty_timeout: Duration::from_millis(200),
    };
    let scenarios = [
        (
            TuiSubmitStrategy::Claude,
            "────────────────────\r\n❯ [Pasted text #1 +12 lines]\r\n────────────────────\r\n",
            "[Pasted text #1",
        ),
        (
            TuiSubmitStrategy::Antigravity,
            "────────────────────\r\n> scrolled line 1\r\nscrolled line 2\r\nscrolled line 3\r\n",
            "scrolled line 3",
        ),
    ];

    for (strategy, screen_bytes, marker) in scenarios {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let backend = Arc::new(EchoingComposerTerminal {
            output: output.clone(),
            writer: Arc::new(EchoingComposerWriter {
                prompt_prefix: if strategy == TuiSubmitStrategy::Claude {
                    "❯"
                } else {
                    ">"
                },
                output: output.clone(),
                writes: writes.clone(),
                echo_paste: true,
                clear_on_enter: true,
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output.send(screen_bytes.as_bytes().to_vec()).unwrap();
        while !terminal.contents().contains(marker) {
            tokio::task::yield_now().await;
        }
        terminal.record_human_input_at(Instant::now() - Duration::from_secs(10));

        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let profile = HeadedComposerProfile {
            strategy,
            append_trailing_newline: strategy == TuiSubmitStrategy::Claude,
            paste_settle: Duration::from_millis(20),
            label: "headed raw PTY",
        };
        let liveness = LivenessProbeInput { alive: true };
        let err = write_headed_raw_prompt_with_config(
            &liveness,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "must wait while uncertain",
            false,
            config,
            None,
        )
        .await
        .expect_err("uncertain composer MUST refuse to deliver");

        assert!(
            err.to_ascii_lowercase().contains("waiting"),
            "{strategy:?}: error must surface waiting bus message, got: {err}"
        );
        assert!(
            writes.lock().unwrap().is_empty(),
            "{strategy:?}: ZERO bytes may be written when composer draft is uncertain"
        );
        let notice = terminal
            .waiting_delivery_notice()
            .expect("terminal must surface waiting delivery notice");
        assert!(
            notice.to_ascii_lowercase().contains("waiting"),
            "waiting notice must indicate a bus message is waiting: {notice}"
        );
    }
}

#[tokio::test]
async fn t24_keystroke_between_draft_read_and_paste_aborts_cleanly_and_retries_after_quiet_window()
{
    let config = fast_t24_delivery_config();
    for (strategy, prefix) in [
        (TuiSubmitStrategy::Claude, "❯"),
        (TuiSubmitStrategy::Antigravity, ">"),
    ] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let writer = Arc::new(SimulatedComposerWriter::new(
            prefix,
            output.clone(),
            "initial draft",
        ));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        while !terminal.contents().contains("initial draft") {
            tokio::task::yield_now().await;
        }
        terminal.record_human_input_at(Instant::now() - Duration::from_secs(10));

        let raced_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writes_at_race = Arc::new(Mutex::new(None::<usize>));
        let hook = {
            let raced_once = raced_once.clone();
            let writes_at_race = writes_at_race.clone();
            let writer = writer.clone();
            let terminal = terminal.clone();
            move || {
                if !raced_once.swap(true, Ordering::SeqCst) {
                    // Record how many bytes were written before our race keystroke (MUST be 0!).
                    *writes_at_race.lock().unwrap() = Some(writer.writes.lock().unwrap().len());
                    // Human types another keystroke right between draft read and clear/paste!
                    terminal.record_human_input();
                    writer.set_human_draft("initial draft + late edit");
                }
            }
        };

        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let profile = HeadedComposerProfile {
            strategy,
            append_trailing_newline: strategy == TuiSubmitStrategy::Claude,
            paste_settle: Duration::from_millis(20),
            label: "headed raw PTY",
        };
        let liveness = LivenessProbeInput { alive: true };
        write_headed_raw_prompt_with_config(
            &liveness,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "bus message after race retry",
            false,
            config,
            Some(&hook),
        )
        .await
        .expect("delivery should abort on late keystroke and succeed after retry quiet window");

        assert!(
            raced_once.load(Ordering::SeqCst),
            "race hook must have fired"
        );
        assert_eq!(
            *writes_at_race.lock().unwrap(),
            Some(0),
            "{strategy:?}: zero bytes may be written before the pre-paste race guard checks"
        );
        let submitted = writer.submitted.lock().unwrap().clone();
        assert_eq!(submitted.len(), 1);
        assert_eq!(
            submitted[0].trim_end_matches('\n'),
            "bus message after race retry"
        );
        assert_eq!(
            writer.current_buffer(),
            "initial draft + late edit",
            "{strategy:?}: retry must restore the UPDATED draft including the late keystroke"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn t24_terminal_socket_input_records_human_keystroke_on_daemon_pty() {
    use crate::daemon::terminal_socket::{
        read_terminal_frame, write_terminal_frame, TerminalFrame, TerminalSocketRegistry,
    };

    let (output, _keepalive) = tokio::sync::broadcast::channel(16);
    let writer = Arc::new(SimulatedComposerWriter::new(">", output.clone(), ""));
    let model = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
        output,
        writer: writer.clone(),
    }));
    assert_eq!(model.human_input_snapshot().seq, 0);

    let registry = TerminalSocketRegistry::default();
    let session = SessionId(format!("s_t24_socket_{}", uuid::Uuid::new_v4()));
    let endpoint = registry.bind(session.clone(), model.clone()).unwrap();

    let mut client = tokio::net::UnixStream::connect(&endpoint.path)
        .await
        .unwrap();
    write_terminal_frame(&mut client, TerminalFrame::Auth(endpoint.token.clone()))
        .await
        .unwrap();
    let hello = read_terminal_frame(&mut client).await.unwrap();
    assert!(matches!(hello, TerminalFrame::Hello { .. }));

    // Attached human keystroke over the local terminal socket MUST update the daemon PTY tracker.
    write_terminal_frame(&mut client, TerminalFrame::Input(b"x".to_vec()))
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while model.human_input_snapshot().seq == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let snap = model.human_input_snapshot();
    assert!(
        snap.seq >= 1 && snap.last_input_at.is_some(),
        "TerminalFrame::Input must record human keystroke timestamp on ScreenModelBackend"
    );
    registry.unbind(&session);
}

#[tokio::test]
async fn t24_gap1_raw_pty_typing_and_uncertain_hold_return_pre_entry_deferred_while_post_submit_stays_terminal(
) {
    let short_cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_millis(120),
        paste_commit_timeout: Duration::from_millis(120),
        submit_verify_timeout: Duration::from_millis(120),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(60),
        typing_quiet_window: Duration::from_secs(5),
        restore_empty_timeout: Duration::from_millis(150),
    };
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let liveness = LivenessProbeInput { alive: true };
    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(10),
        label: "headed raw PTY",
    };

    // 1. Typing hold timeout -> pre-entry deferred (never terminal error).
    {
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let writer = Arc::new(SimulatedComposerWriter::new(">", output.clone(), ""));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output,
            writer: writer.clone(),
        }));
        writer.repaint();
        while !terminal.contents().contains('>') {
            tokio::task::yield_now().await;
        }
        terminal.record_human_input();
        let err = write_headed_raw_prompt_with_config(
            &liveness,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "hold while typing",
            false,
            short_cfg,
            None,
        )
        .await
        .expect_err("typing hold must defer");
        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "typing hold must return pre-entry deferred marker, got: {err}"
        );
        assert!(
            terminal
                .waiting_delivery_notice()
                .is_some_and(|n| n.to_ascii_lowercase().contains("waiting")),
            "typing hold must surface a waiting notice"
        );
    }

    // 2. Uncertain composer timeout -> pre-entry deferred (never terminal error).
    {
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let writer = Arc::new(SimulatedComposerWriter::new(
            ">",
            output.clone(),
            "[Pasted text #1 +20 lines]",
        ));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output,
            writer: writer.clone(),
        }));
        writer.repaint();
        while !terminal.contents().contains("[Pasted text") {
            tokio::task::yield_now().await;
        }
        let err = write_headed_raw_prompt_with_config(
            &liveness,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "hold while uncertain",
            false,
            short_cfg,
            None,
        )
        .await
        .expect_err("uncertain composer must defer");
        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "uncertain composer must return pre-entry deferred marker, got: {err}"
        );
    }

    // 3. Post-submit failure (Enter was transmitted, harness never cleared draft) -> MUST NOT be deferred!
    {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let backend = Arc::new(EchoingComposerTerminal {
            output: output.clone(),
            writer: Arc::new(EchoingComposerWriter {
                prompt_prefix: ">",
                output: output.clone(),
                writes: writes.clone(),
                echo_paste: true,
                clear_on_enter: false, // Enter sent, but harness never clears the pasted turn!
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output
            .send(
                "────────────────────\r\n> \r\n────────────────────\r\n"
                    .as_bytes()
                    .to_vec(),
            )
            .unwrap();
        while !terminal.contents().contains('>') {
            tokio::task::yield_now().await;
        }
        let err = write_headed_raw_prompt_with_config(
            &liveness,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "post submit stuck",
            false,
            short_cfg,
            None,
        )
        .await
        .expect_err("unaccepted post-submit must fail");
        assert!(
            writes.lock().unwrap().iter().any(|b| b == b"\r"),
            "Enter must have been sent before post-submit failure"
        );
        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_none(),
            "post-submit failure MUST NEVER be classified as pre-entry deferred: {err}"
        );
    }
}

#[tokio::test]
async fn t24_gap2_post_clear_paste_or_submit_failure_restores_saved_draft_byte_for_byte() {
    struct FailingDeliveryWriter {
        prompt_prefix: &'static str,
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        buffer: Arc<Mutex<String>>,
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
        fail_bus_paste_echo: bool,
        ignore_enter: bool,
        bus_text_marker: &'static str,
    }

    impl FailingDeliveryWriter {
        fn frame(&self) -> Vec<u8> {
            let buf = self.buffer.lock().unwrap().clone();
            let mut frame = String::from("\x1b[2J\x1b[H────────────────────\r\n");
            if buf.is_empty() {
                frame.push_str(self.prompt_prefix);
                frame.push_str(" \r\n");
            } else {
                let mut lines = buf.split('\n');
                frame.push_str(self.prompt_prefix);
                frame.push(' ');
                frame.push_str(lines.next().unwrap_or(""));
                frame.push_str("\r\n");
                for line in lines {
                    frame.push_str(line);
                    frame.push_str("\r\n");
                }
            }
            frame.push_str("────────────────────\r\n");
            frame.into_bytes()
        }

        fn repaint(&self) {
            let _ = self.output.send(self.frame());
        }

        /// A program that ignores a key still paints on.
        fn paint_on(&self) {
            let (output, frame) = (self.output.clone(), self.frame());
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(60));
                let _ = output.send(frame);
            });
        }
    }

    impl nexus_pty::TerminalWriter for FailingDeliveryWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
                if self.fail_bus_paste_echo && inner.contains(self.bus_text_marker) {
                    // Drop the bus paste (paste never lands in composer), while still echoing restore pastes!
                    return Ok(());
                }
                self.buffer.lock().unwrap().push_str(&inner);
                self.repaint();
            } else if bytes == b"\r" {
                if self.ignore_enter {
                    self.paint_on();
                } else {
                    self.buffer.lock().unwrap().clear();
                    self.repaint();
                }
            } else if bytes == [0x0b] || bytes == [0x15] {
                let mut buf = self.buffer.lock().unwrap();
                if let Some(pos) = buf.rfind('\n') {
                    buf.truncate(pos + 1);
                } else {
                    buf.clear();
                }
                drop(buf);
                self.repaint();
            } else if bytes == [0x7f] {
                self.buffer.lock().unwrap().pop();
                self.repaint();
            }
            Ok(())
        }
    }

    struct FailingDeliveryTerminal {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        writer: Arc<FailingDeliveryWriter>,
    }

    impl TerminalBackend for FailingDeliveryTerminal {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.output.subscribe(),
                writer: self.writer.clone(),
            }
        }
        fn resize(&self, _: u16, _: u16) -> Result<(), String> {
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((120, 30))
        }
    }

    let cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(2),
        paste_commit_timeout: Duration::from_millis(180),
        submit_verify_timeout: Duration::from_millis(180),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(80),
        typing_quiet_window: Duration::from_millis(50),
        restore_empty_timeout: Duration::from_millis(200),
    };
    let saved = "precious line 1\nprecious line 2";

    for (strategy, prefix) in [
        (TuiSubmitStrategy::Claude, "❯"),
        (TuiSubmitStrategy::Antigravity, ">"),
    ] {
        for (mode, fail_paste, ignore_enter) in [
            ("paste-unverified", true, false),
            ("submit-unaccepted", false, true),
        ] {
            let (output, _keepalive) = tokio::sync::broadcast::channel(64);
            let writer = Arc::new(FailingDeliveryWriter {
                prompt_prefix: prefix,
                output: output.clone(),
                buffer: Arc::new(Mutex::new(saved.to_string())),
                writes: Arc::new(Mutex::new(Vec::new())),
                fail_bus_paste_echo: fail_paste,
                ignore_enter,
                bus_text_marker: "bus turn fails",
            });
            let terminal = ScreenModelBackend::wrap(Arc::new(FailingDeliveryTerminal {
                output,
                writer: writer.clone(),
            }));
            writer.repaint();
            while !terminal.contents().contains("precious line 2") {
                tokio::task::yield_now().await;
            }
            terminal.record_human_input_at(Instant::now() - Duration::from_secs(10));

            let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
            let profile = HeadedComposerProfile {
                strategy,
                append_trailing_newline: strategy == TuiSubmitStrategy::Claude,
                paste_settle: Duration::from_millis(10),
                label: "headed raw PTY",
            };
            let liveness = LivenessProbeInput { alive: true };
            let err = write_headed_raw_prompt_with_config(
                &liveness,
                terminal.as_ref(),
                completion.as_ref(),
                profile,
                "bus turn fails",
                false,
                cfg,
                None,
            )
            .await
            .expect_err("failing delivery must return Err");

            assert!(
                nexus_pty::parse_headed_pre_entry_deferred(&err).is_none(),
                "{strategy:?}/{mode}: failure must stay non-deferred: {err}"
            );
            assert_eq!(
                writer.buffer.lock().unwrap().as_str(),
                saved,
                "{strategy:?}/{mode}: saved human draft MUST be restored byte-for-byte after post-clear error"
            );
        }
    }
}

#[tokio::test]
async fn t24_gap3_human_keystroke_during_delivery_preserves_draft_for_explicit_recovery() {
    let cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(2),
        paste_commit_timeout: Duration::from_secs(2),
        submit_verify_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(200),
        typing_quiet_window: Duration::from_millis(120),
        restore_empty_timeout: Duration::from_millis(250),
    };

    // A cursor key and a deliberate clear can both leave an empty composer.
    {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let writer = Arc::new(SimulatedComposerWriter::new(
            ">",
            output.clone(),
            "saved before non-printing key",
        ));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        while !terminal
            .contents()
            .contains("saved before non-printing key")
        {
            tokio::task::yield_now().await;
        }
        terminal.record_human_input_at(Instant::now() - Duration::from_secs(10));

        // Watch for Enter (\r) of the bus message, then immediately simulate a human non-printing keystroke (Escape/arrow).
        let watch = tokio::spawn({
            let writes = writer.writes.clone();
            let terminal = terminal.clone();
            async move {
                let deadline = Instant::now() + Duration::from_secs(2);
                while Instant::now() < deadline {
                    if writes.lock().unwrap().iter().any(|b| b == b"\r") {
                        terminal.record_human_input();
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        });

        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let profile = HeadedComposerProfile {
            strategy: TuiSubmitStrategy::Antigravity,
            append_trailing_newline: false,
            paste_settle: Duration::from_millis(15),
            label: "headed raw PTY",
        };
        let liveness = LivenessProbeInput { alive: true };
        write_headed_raw_prompt_with_config(
            &liveness,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "bus message subcase A",
            false,
            cfg,
            None,
        )
        .await
        .expect("delivery should succeed");
        watch.await.unwrap();

        assert_eq!(
            writer.current_buffer(),
            "",
            "a newer input generation owns the empty composer"
        );
        assert_eq!(terminal.saved_drafts(), ["saved before non-printing key"]);
    }

    // Subcase B: human types brand-new text during delivery -> NEVER overwrite new text AND surface runtime notice!
    {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let writer = Arc::new(SimulatedComposerWriter::new(
            "❯",
            output.clone(),
            "old saved draft",
        ));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        while !terminal.contents().contains("old saved draft") {
            tokio::task::yield_now().await;
        }
        terminal.record_human_input_at(Instant::now() - Duration::from_secs(10));

        // As soon as Enter (\r) clears the bus message, simulate human typing brand-new text!
        let watch = tokio::spawn({
            let writes = writer.writes.clone();
            let writer = writer.clone();
            let terminal = terminal.clone();
            async move {
                let deadline = Instant::now() + Duration::from_secs(2);
                while Instant::now() < deadline {
                    if writes.lock().unwrap().iter().any(|b| b == b"\r") {
                        terminal.record_human_input();
                        writer.set_human_draft("brand new human prompt");
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        });

        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let profile = HeadedComposerProfile {
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            paste_settle: Duration::from_millis(15),
            label: "headed raw PTY",
        };
        let liveness = LivenessProbeInput { alive: true };
        write_headed_raw_prompt_with_config(
            &liveness,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "bus message subcase B",
            false,
            cfg,
            None,
        )
        .await
        .expect("delivery should succeed");
        watch.await.unwrap();

        assert_eq!(
            writer.current_buffer(),
            "brand new human prompt",
            "newly typed human text MUST NEVER be overwritten by old draft restore"
        );
        let notice = terminal.waiting_delivery_notice().expect(
            "must explicitly surface a runtime notice when restore is skipped due to new typing",
        );
        assert!(
            notice.to_ascii_lowercase().contains("draft"),
            "notice must mention the un-restored draft: {notice}"
        );
    }
}

#[tokio::test]
async fn t24_gap4_restore_never_pastes_onto_nonempty_composer_and_surfaces_notice() {
    let cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(2),
        paste_commit_timeout: Duration::from_secs(2),
        submit_verify_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(200),
        typing_quiet_window: Duration::from_millis(50),
        restore_empty_timeout: Duration::from_millis(180),
    };
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let (output, _keepalive) = tokio::sync::broadcast::channel(64);

    // Custom writer: accepts paste & signals hook submission on Enter, but LEAVES non-empty text in composer!
    struct NonClearingAfterSubmitWriter {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        completion: Arc<ClaudeTurnCompletion>,
        buffer: Arc<Mutex<String>>,
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
    }
    impl NonClearingAfterSubmitWriter {
        fn repaint(&self) {
            let buf = self.buffer.lock().unwrap().clone();
            let frame =
                format!("\x1b[2J\x1b[H────────────────────\r\n❯ {buf}\r\n────────────────────\r\n");
            let _ = self.output.send(frame.into_bytes());
        }
    }
    impl nexus_pty::TerminalWriter for NonClearingAfterSubmitWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
                self.buffer
                    .lock()
                    .unwrap()
                    .push_str(inner.trim_end_matches('\n'));
                self.repaint();
            } else if bytes == b"\r" {
                // Signal structured hook submission WITHOUT clearing the composer!
                self.completion.signal_submission();
            } else if bytes == [0x0b] || bytes == [0x15] {
                self.buffer.lock().unwrap().clear();
                self.repaint();
            }
            Ok(())
        }
    }
    struct NonClearingTerminal {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        writer: Arc<NonClearingAfterSubmitWriter>,
    }
    impl TerminalBackend for NonClearingTerminal {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.output.subscribe(),
                writer: self.writer.clone(),
            }
        }
        fn resize(&self, _: u16, _: u16) -> Result<(), String> {
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((120, 30))
        }
    }

    let writer = Arc::new(NonClearingAfterSubmitWriter {
        output: output.clone(),
        completion: completion.clone(),
        buffer: Arc::new(Mutex::new("saved human draft".to_string())),
        writes: Arc::new(Mutex::new(Vec::new())),
    });
    let terminal = ScreenModelBackend::wrap(Arc::new(NonClearingTerminal {
        output,
        writer: writer.clone(),
    }));
    writer.repaint();
    while !terminal.contents().contains("saved human draft") {
        tokio::task::yield_now().await;
    }
    terminal.record_human_input_at(Instant::now() - Duration::from_secs(10));

    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Claude,
        append_trailing_newline: true,
        paste_settle: Duration::from_millis(10),
        label: "headed raw PTY",
    };
    let liveness = LivenessProbeInput { alive: true };
    write_headed_raw_prompt_with_config(
        &liveness,
        terminal.as_ref(),
        completion.as_ref(),
        profile,
        "bus message stays visible",
        false,
        cfg,
        None,
    )
    .await
    .expect("structured submission should succeed");

    // Composer NEVER cleared -> saved draft MUST NOT be pasted onto the non-empty composer!
    assert_eq!(
        writer.buffer.lock().unwrap().as_str(),
        "bus message stays visible",
        "saved draft MUST NOT be pasted onto a non-empty composer"
    );
    let paste_count = writer
        .writes
        .lock()
        .unwrap()
        .iter()
        .filter(|b| b.starts_with(b"\x1b[200~"))
        .count();
    assert_eq!(
        paste_count, 1,
        "only the bus message paste may occur; restore paste MUST be refused when composer is non-empty"
    );
    let notice = terminal
        .waiting_delivery_notice()
        .expect("must surface explicit runtime notice when composer never cleared for restore");
    assert!(
        notice.to_ascii_lowercase().contains("draft"),
        "notice must explain draft could not be restored: {notice}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn t24_gap5_live_terminal_socket_emits_waiting_notice_on_hold_and_clears_on_delivery() {
    use crate::daemon::terminal_socket::{
        read_terminal_frame, write_terminal_frame, TerminalFrame, TerminalSocketRegistry,
    };

    let cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(3),
        paste_commit_timeout: Duration::from_secs(2),
        submit_verify_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(200),
        typing_quiet_window: Duration::from_millis(200),
        restore_empty_timeout: Duration::from_millis(200),
    };
    let (output, _keepalive) = tokio::sync::broadcast::channel(64);
    let writer = Arc::new(SimulatedComposerWriter::new(
        ">",
        output.clone(),
        "[Pasted text #1 +15 lines]",
    ));
    let model = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
        output,
        writer: writer.clone(),
    }));
    writer.repaint();
    while !model.contents().contains("[Pasted text") {
        tokio::task::yield_now().await;
    }

    let registry = TerminalSocketRegistry::default();
    let session = SessionId(format!("s_t24_notice_{}", uuid::Uuid::new_v4()));
    let endpoint = registry.bind(session.clone(), model.clone()).unwrap();

    let mut client = tokio::net::UnixStream::connect(&endpoint.path)
        .await
        .unwrap();
    write_terminal_frame(&mut client, TerminalFrame::Auth(endpoint.token.clone()))
        .await
        .unwrap();
    let hello = read_terminal_frame(&mut client).await.unwrap();
    assert!(matches!(hello, TerminalFrame::Hello { .. }));

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(15),
        label: "headed raw PTY",
    };
    let liveness = Arc::new(LivenessProbeInput { alive: true });
    let delivery = tokio::spawn({
        let liveness = liveness.clone();
        let model = model.clone();
        let completion = completion.clone();
        async move {
            write_headed_raw_prompt_with_config(
                liveness.as_ref(),
                model.as_ref(),
                completion.as_ref(),
                profile,
                "live notice bus message",
                false,
                cfg,
                None,
            )
            .await
        }
    });

    // Attached terminal client MUST receive a live OSC waiting notice frame (and registry exposes it)!
    let mut saw_waiting_osc = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(200), read_terminal_frame(&mut client))
            .await
        {
            Ok(Ok(TerminalFrame::Output(bytes))) => {
                let text = String::from_utf8_lossy(&bytes);
                if text.contains("\x1b]0;Nexus:") && text.to_ascii_lowercase().contains("waiting") {
                    saw_waiting_osc = true;
                    break;
                }
            }
            _ => {}
        }
    }
    assert!(
        saw_waiting_osc,
        "attached terminal client must receive a live OSC waiting notice while delivery is held"
    );
    assert!(
        registry
            .waiting_delivery_notice(&session)
            .is_some_and(|n| n.to_ascii_lowercase().contains("waiting")),
        "TerminalSocketRegistry must expose the live waiting notice for runtime inspection"
    );
    assert!(
        writer.writes.lock().unwrap().is_empty(),
        "emitting live notice to attached viewer must NEVER write bytes to the agent PTY stdin"
    );

    // Clear the uncertain composer -> bus message delivers AND attached client receives OSC clear frame!
    writer.set_human_draft("");
    tokio::time::timeout(Duration::from_secs(3), delivery)
        .await
        .expect("bus delivery must finish once composer clears")
        .unwrap()
        .expect("delivery must succeed");

    let mut saw_clear_osc = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(200), read_terminal_frame(&mut client))
            .await
        {
            Ok(Ok(TerminalFrame::Output(bytes))) => {
                if String::from_utf8_lossy(&bytes).contains("\x1b]0;Nexus\x07") {
                    saw_clear_osc = true;
                    break;
                }
            }
            _ => {}
        }
    }
    assert!(
        saw_clear_osc,
        "attached terminal client must receive the OSC clear frame once the waiting bus message delivers"
    );
    assert_eq!(registry.waiting_delivery_notice(&session), None);
    registry.unbind(&session);
}

#[tokio::test]
async fn claude_observed_turn_uses_exact_native_input_as_its_only_acceptance_boundary() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let input = ClaudeNativeHarness {
        input: Arc::new(StructuredAcceptedInput {
            completion: completion.clone(),
            emit_native_receipt: true,
        }),
        completion,
    };
    let observer = Arc::new(CountAcceptance::default());

    input
        .send_turn_observed("one canonical input", observer.clone())
        .await
        .expect("the matching native receipt should settle the observed turn");

    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn claude_observed_turn_rejects_terminal_without_exact_native_input_receipt() {
    let completion = Arc::new(ClaudeTurnCompletion::default());
    let input = ClaudeNativeHarness {
        input: Arc::new(StructuredAcceptedInput {
            completion: completion.clone(),
            emit_native_receipt: false,
        }),
        completion,
    };
    let observer = Arc::new(CountAcceptance::default());

    tokio::time::timeout(
        Duration::from_millis(25),
        input.send_turn_observed("missing native receipt", observer.clone()),
    )
    .await
    .expect_err("a terminal hook alone cannot prove which prompt Claude admitted");
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

struct BlockAcceptance {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

struct QueuedOperatorInput {
    completion: Arc<ClaudeTurnCompletion>,
    calls: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl HarnessInput for QueuedOperatorInput {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.calls.lock().unwrap().push(format!("input:{text}"));
        let submit = parse_hook_record(
            &serde_json::json!({
                "event": "UserPromptSubmit", "session_id": "native", "prompt_id": "B", "prompt": text
            }),
            2,
        );
        self.completion
            .observe_hooks(&[submit.clone()], Some(2), true);
        assert!(self.completion.accept_native_user_input(&submit).await);
        self.completion
            .accept_transcript_inputs(&[
                nexus_harness_claude::native::transcript::TranscriptUserInput {
                    session_id: None,
                    text: text.to_owned(),
                    at_ms: None,
                    end_offset: 2,
                },
            ])
            .await;
        Ok(())
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        self.calls.lock().unwrap().push("interrupt".into());
        // Ctrl-C delivery does not synchronously generate a Stop hook.
        assert!(self.completion.has_open_turn());
        Ok(())
    }
}

#[tokio::test]
async fn claude_operator_input_submits_during_native_work_without_interrupt_or_stop() {
    check_claude_operator_input(false).await;
}

#[tokio::test]
async fn claude_operator_redirect_interrupts_then_submits_without_old_stop() {
    check_claude_operator_input(true).await;
}

async fn check_claude_operator_input(redirect: bool) {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "old", 1)], Some(1), true);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = PtyTransport::default();
    let session = SessionId("isolated-claude-operator-input".into());
    transport.bind(
        session.clone(),
        Arc::new(ClaudeNativeHarness {
            input: Arc::new(QueuedOperatorInput {
                completion: completion.clone(),
                calls: calls.clone(),
            }),
            completion: completion.clone(),
        }),
    );
    assert!(transport.accepts_prompt_while_busy(&session));
    assert_eq!(
        transport.busy_input_behavior(&session),
        nexus_contracts::BusyInputBehavior::NativeComposerQueue
    );
    assert_eq!(
        transport.steer_capability(&session),
        nexus_contracts::SteerCapability::None
    );
    assert_eq!(
        transport.observe_turn(&session).steer_capability,
        nexus_contracts::SteerCapability::InterruptAndSend,
        "explicit operator steer stays separate from ordinary dispatch"
    );
    assert!(!transport.accepts_prompt_while_busy(&SessionId("foreign".into())));
    let event = nexus_contracts::WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: nexus_contracts::AgentUpdateKind::UserInput,
        data: serde_json::json!({"text":"new", "clientMessageId":"isolated-input"}),
    };
    let events = Arc::new(DiscardClaudeDisplay);
    let result = tokio::time::timeout(Duration::from_secs(1), async {
        if redirect {
            transport
                .steer_observed(&session, "new".into(), events, event)
                .await
                .map(|_| ())
        } else {
            transport
                .prompt_observed(&session, "new".into(), events, event)
                .await
        }
    })
    .await
    .expect("operator acceptance must not wait for native Stop");
    result.expect("active Claude must accept operator input through its native queue");
    let expected = if redirect {
        vec!["interrupt", "input:new"]
    } else {
        vec!["input:new"]
    };
    assert_eq!(*calls.lock().unwrap(), expected);
    assert!(
        completion.has_open_turn(),
        "input receipt must not synthesize turn completion"
    );
}

#[tokio::test]
async fn claude_operator_plain_prompt_uses_native_acceptance_without_stop() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.observe_hooks(&[native_hook("UserPromptSubmit", "old", 1)], Some(1), true);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = PtyTransport::default();
    let session = SessionId("isolated-plain-operator".into());
    transport.bind(
        session.clone(),
        Arc::new(ClaudeNativeHarness {
            input: Arc::new(QueuedOperatorInput {
                completion: completion.clone(),
                calls: calls.clone(),
            }),
            completion: completion.clone(),
        }),
    );
    tokio::time::timeout(
        Duration::from_secs(1),
        transport.prompt(&session, "plain".into()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(*calls.lock().unwrap(), ["input:plain"]);
    assert!(completion.has_open_turn());
}

#[tokio::test]
async fn claude_operator_receipt_does_not_accept_stop_only() {
    struct StopOnlyInput(Arc<ClaudeTurnCompletion>);
    #[async_trait]
    impl HarnessInput for StopOnlyInput {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            self.0
                .observe_hooks(&[native_hook("Stop", "", 1)], Some(1), true);
            Ok(())
        }
    }
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let input = ClaudeNativeHarness {
        input: Arc::new(StopOnlyInput(completion.clone())),
        completion,
    };
    let observer = Arc::new(CountAcceptance::default());
    tokio::time::timeout(
        Duration::from_millis(25),
        input.submit_prompt_observed("unproven", observer.clone(), false),
    )
    .await
    .expect_err("Stop cannot substitute for an exact submit receipt");
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn claude_operator_overlap_preserves_exact_bus_terminal_authority() {
    for same_native_turn in [false, true] {
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let bus = completion.register_accepted_input("bus", Arc::new(CountAcceptance::default()));
        let old = native_hook("UserPromptSubmit", "bus", 1);
        completion.observe_hooks(&[old.clone()], Some(1), true);
        assert!(completion.accept_native_user_input(&old).await);
        completion
            .accept_transcript_inputs(&[
                nexus_harness_claude::native::transcript::TranscriptUserInput {
                    session_id: None,
                    text: "bus".into(),
                    at_ms: None,
                    end_offset: 1,
                },
            ])
            .await;
        let operator =
            completion.register_accepted_input("operator", Arc::new(CountAcceptance::default()));
        let id = if same_native_turn { "A" } else { "B" };
        let new = parse_hook_record(
            &serde_json::json!({"event":"UserPromptSubmit","session_id":"native","prompt_id":id,"prompt":"operator"}),
            2,
        );
        completion.observe_hooks(&[new.clone()], Some(2), true);
        assert!(completion.accept_native_user_input(&new).await);
        completion
            .accept_transcript_inputs(&[
                nexus_harness_claude::native::transcript::TranscriptUserInput {
                    session_id: None,
                    text: "operator".into(),
                    at_ms: None,
                    end_offset: 2,
                },
            ])
            .await;
        operator
            .wait_accepted(Duration::from_millis(10))
            .await
            .unwrap();
        assert!(completion.has_open_turn());
        let stop = parse_hook_record(
            &serde_json::json!({"event":"Stop","session_id":"native","prompt_id":id}),
            3,
        );
        completion.observe_hooks(&[stop], Some(3), true);
        operator.wait(Duration::from_millis(10)).await.unwrap();
        assert_eq!(
            bus.wait(Duration::from_millis(10)).await.is_ok(),
            same_native_turn,
            "NEW Stop cannot settle interrupted OLD bus turn"
        );
        assert!(!completion.has_open_turn());
        assert!(!completion.is_unknown());
    }
}

struct NativeWriteBarrier {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

#[tokio::test]
async fn claude_operator_cancel_after_write_releases_receipt_and_next_input_lane() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let writer = Arc::new(NativeWriteBarrier {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let input = Arc::new(ClaudeNativeHarness {
        input: writer.clone(),
        completion: completion.clone(),
    });
    let abandoned_observer = Arc::new(CountAcceptance::default());
    let first_input = input.clone();
    let first_observer = abandoned_observer.clone();
    let first = tokio::spawn(async move {
        first_input
            .submit_prompt_observed("abandoned", first_observer, false)
            .await
    });
    writer.entered.acquire().await.unwrap().forget();
    writer.release.add_permits(1);
    drop(
        tokio::time::timeout(Duration::from_secs(1), completion.lock_input())
            .await
            .unwrap(),
    );
    assert!(
        !first.is_finished(),
        "write returned, exact receipt still pending"
    );
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let late = native_hook("UserPromptSubmit", "abandoned", 1);
    completion.observe_hooks(&[late.clone()], Some(1), true);
    assert!(
        !completion.accept_native_user_input(&late).await,
        "cancelled caller cannot acquire a late accepted event"
    );
    completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: None,
                text: "abandoned".into(),
                at_ms: None,
                end_offset: 10,
            },
        ])
        .await;
    assert_eq!(abandoned_observer.count.load(Ordering::SeqCst), 0);
    let next_observer = Arc::new(CountAcceptance::default());
    let next_input = input.clone();
    let observed = next_observer.clone();
    let next = tokio::spawn(async move {
        next_input
            .submit_prompt_observed("next", observed, false)
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), writer.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    writer.release.add_permits(1);
    let receipt = native_hook("UserPromptSubmit", "next", 2);
    completion.observe_hooks(&[receipt.clone()], Some(2), true);
    assert!(completion.accept_native_user_input(&receipt).await);
    completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: None,
                text: "next".into(),
                at_ms: None,
                end_offset: 20,
            },
        ])
        .await;
    tokio::time::timeout(Duration::from_secs(1), next)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(next_observer.count.load(Ordering::SeqCst), 1);
    assert!(
        completion.has_open_turn(),
        "cancelled API future does not erase native work"
    );
}

#[tokio::test]
async fn claude_operator_waiting_lane_rechecks_replacement_before_interrupt_or_write() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let writer = Arc::new(NativeWriteBarrier {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let input = Arc::new(ClaudeNativeHarness {
        input: writer.clone(),
        completion: completion.clone(),
    });
    let first_input = input.clone();
    let first = tokio::spawn(async move {
        first_input
            .submit_prompt_observed("first", Arc::new(CountAcceptance::default()), false)
            .await
    });
    writer.entered.acquire().await.unwrap().forget();
    let mut second = Box::pin(input.submit_prompt_observed(
        "second",
        Arc::new(CountAcceptance::default()),
        true,
    ));
    assert!(
        std::future::Future::poll(
            second.as_mut(),
            &mut std::task::Context::from_waker(std::task::Waker::noop())
        )
        .is_pending(),
        "redirect must wait for captured input lane"
    );
    completion.invalidate();
    writer.release.add_permits(1);
    assert!(first.await.unwrap().unwrap_err().contains("replaced"));
    assert!(second.await.unwrap_err().contains("replaced"));
    assert_eq!(
        writer.entered.available_permits(),
        0,
        "no second native write"
    );
}

#[async_trait]
impl HarnessInput for NativeWriteBarrier {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(())
    }
}

#[async_trait]
impl TurnAcceptanceObserver for BlockAcceptance {
    async fn accepted(&self) {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
    }
}

#[tokio::test]
async fn claude_same_pass_terminal_waits_for_its_blocked_accepted_callback() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let writer = Arc::new(NativeWriteBarrier {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let input = Arc::new(ClaudeNativeHarness {
        input: writer.clone(),
        completion: completion.clone(),
    });
    let observer = Arc::new(BlockAcceptance {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let mut call = {
        let observer = observer.clone();
        tokio::spawn(async move { input.send_turn_observed("text", observer).await })
    };
    writer.entered.acquire().await.unwrap().forget();
    let submit = native_hook("UserPromptSubmit", "text", 1);
    completion.observe_hooks(
        &[submit.clone(), native_hook("Stop", "text", 2)],
        Some(2),
        true,
    );
    let accept = {
        let completion = completion.clone();
        tokio::spawn(async move {
            completion.accept_native_user_input(&submit).await;
            completion
                .accept_transcript_inputs(&[
                    nexus_harness_claude::native::transcript::TranscriptUserInput {
                        session_id: None,
                        text: "text".into(),
                        at_ms: None,
                        end_offset: 10,
                    },
                ])
                .await;
        })
    };
    observer.entered.acquire().await.unwrap().forget();
    writer.release.add_permits(1);
    let prematurely_finished = tokio::time::timeout(Duration::from_millis(25), &mut call)
        .await
        .is_ok();
    observer.release.add_permits(1);
    accept.await.unwrap();
    assert!(
        !prematurely_finished,
        "receipt callback completion is part of successful wrapper settlement"
    );
    if !prematurely_finished {
        call.await.unwrap().unwrap();
    }
}

#[test]
fn claude_teardown_invalidates_old_owner_and_replacement_is_fresh() {
    let supervisor = PtySupervisor::new();
    let session = SessionId("owner-replacement".into());
    let old = supervisor.claude_turn_completion(&session);
    supervisor.kill(&session);
    let new = supervisor.claude_turn_completion(&session);
    assert!(
        !old.is_current(),
        "teardown must invalidate outstanding captured owners"
    );
    assert_ne!(old.owner_id(), new.owner_id());
}

#[test]
fn claude_same_session_binding_capture_replaces_owner_without_waiting_for_teardown() {
    let supervisor = PtySupervisor::new();
    let session = SessionId(format!("fixture-{}", uuid::Uuid::new_v4()));
    let old = supervisor
        .capture_claude_binding(
            &session,
            HeadedRuntimeKind::ClaudeNative,
            &["--resume".into(), "old-native".into()],
        )
        .unwrap();
    let new = supervisor
        .capture_claude_binding(
            &session,
            HeadedRuntimeKind::ClaudeNative,
            &["--resume".into(), "new-native".into()],
        )
        .unwrap();
    assert!(!old.is_current());
    assert!(new.is_current());
    assert_ne!(old.owner_id(), new.owner_id());
    assert_eq!(
        supervisor.claude_turn_completion(&session).owner_id(),
        new.owner_id()
    );
    // A late old attachment must not obtain replacement authority.
    old.attach_resume_identity(Some("wrong".into()));
    assert!(!old.is_current());
    assert_eq!(
        supervisor.claude_turn_completion(&session).owner_id(),
        new.owner_id()
    );
    assert!(supervisor
        .bind_claude_input(&session, old, Arc::new(LivenessProbeInput { alive: true }))
        .is_err());
    assert!(new.is_current());
    assert!(supervisor
        .with_claude_owner(&session, &new, || ())
        .is_some());
}

#[tokio::test]
async fn manual_claude_submit_blocks_transport_until_matching_stop_not_tool_output() {
    let transport = PtyTransport::default();
    let session = SessionId("manual-open".into());
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    transport.bind(
        session.clone(),
        Arc::new(ClaudeNativeHarness {
            input: Arc::new(LivenessProbeInput { alive: true }),
            completion: completion.clone(),
        }),
    );
    let initial = transport.observe_turn(&session);
    assert_eq!(initial.state, nexus_contracts::TurnState::Unknown);
    assert_eq!(initial, transport.observe_turn(&session));
    assert!(transport.active_turn_sessions().is_empty());
    tokio::time::timeout(
        Duration::from_secs(1),
        transport.wait_for_turn_completion(&session),
    )
    .await
    .unwrap()
    .unwrap();
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "manual", 1)],
        Some(1),
        true,
    );
    assert_eq!(transport.active_turn_sessions(), vec![session.clone()]);
    let open = transport.observe_turn(&session);
    assert_eq!(open.state, nexus_contracts::TurnState::NativeOpen);
    assert_eq!(
        open.steer_capability,
        nexus_contracts::SteerCapability::InterruptAndSend
    );
    assert_eq!(
        transport.steer_capability(&session),
        nexus_contracts::SteerCapability::None
    );
    assert_ne!(initial.stamp, open.stamp);
    completion.observe_hooks(&[native_hook("PostToolUse", "manual", 2)], Some(2), true);
    assert_eq!(transport.active_turn_sessions(), vec![session.clone()]);
    assert!(tokio::time::timeout(
        Duration::from_millis(25),
        transport.wait_for_turn_completion(&session)
    )
    .await
    .is_err());
    completion.observe_hooks(&[native_hook("Stop", "manual", 3)], Some(3), true);
    transport.wait_for_turn_completion(&session).await.unwrap();
    assert!(transport.active_turn_sessions().is_empty());
    let idle = transport.observe_turn(&session);
    assert_eq!(idle.state, nexus_contracts::TurnState::VerifiedIdle);
    assert_eq!(idle, transport.observe_turn(&session));
    completion.invalidate();
    assert_eq!(
        transport.observe_turn(&session).state,
        nexus_contracts::TurnState::Unavailable
    );
}

#[tokio::test]
async fn claude_receipt_requires_exact_offset_native_session_and_live_owner() {
    use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
    use nexus_harness_claude::native::transcript::TranscriptUserInput;
    let dir = temp_test_dir("receipt-provenance");
    let log = dir.join("hooks.jsonl");
    let transcript = dir.join("transcript.jsonl");
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("native".into()),
        Some(log.clone()),
    ));
    // The historical identical text is on disk before registration, but not yet ingested.
    std::fs::write(&log, vec![b' '; 100]).unwrap();
    std::fs::write(&transcript, vec![b' '; 100]).unwrap();
    let t_fid = nexus_harness_claude::native::forwarder::file_identity(
        &std::fs::symlink_metadata(&transcript).unwrap(),
    );
    completion.observe_transcript_source(&transcript, Some(&t_fid), 100);
    let observer = Arc::new(CountAcceptance::default());
    let accepted = completion.register_accepted_input("same", observer.clone());
    let old = native_hook("UserPromptSubmit", "same", 50);
    let mut foreign = native_hook("UserPromptSubmit", "same", 110);
    foreign.session_id = Some("foreign".into());
    let current = native_hook("UserPromptSubmit", "same", 120);
    completion.observe_hooks(
        &[old.clone(), foreign.clone(), current.clone()],
        Some(120),
        true,
    );
    assert!(
        !completion.accept_native_user_input(&old).await,
        "historical text cannot consume a registration authorized by the later record"
    );
    assert!(!completion.accept_native_user_input(&foreign).await);
    assert!(!accepted.was_accepted());
    assert!(completion.accept_native_user_input(&current).await);
    assert!(!accepted.was_accepted(), "hook alone must not confirm");
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: None,
            text: "same".into(),
            at_ms: None,
            end_offset: 50,
        }])
        .await;
    assert!(
        !accepted.was_accepted(),
        "pre-paste transcript offset must not confirm"
    );
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: None,
            text: "same".into(),
            at_ms: None,
            end_offset: 120,
        }])
        .await;
    assert!(accepted.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    let retired = completion.register_accepted_input("late", observer.clone());
    completion.invalidate();
    let late = native_hook("UserPromptSubmit", "late", 130);
    completion.observe_hooks(&[late.clone()], Some(130), true);
    assert!(!completion.accept_native_user_input(&late).await);
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: None,
            text: "late".into(),
            at_ms: None,
            end_offset: 130,
        }])
        .await;
    assert!(!retired.was_accepted());
}

#[tokio::test]
async fn claude_dropped_registration_after_transcript_acceptance_still_absorbs_hook() {
    // Live T-141 Gap 3A repro (triage seg10 rev 24 lens:... + rev 25 claude_user:...):
    // Case 1: Hook observed in observe_hooks -> transcript accepts & emits caller UserInput ->
    // wait_accepted() returns and drops ClaudeAcceptedInputRegistration BEFORE emit_hook_prefix
    // calls accept_native_user_input. Hook MUST still be absorbed (no duplicate claude_user:*).
    let dir = tempfile::tempdir().unwrap();
    let transcript = dir.path().join("transcript.jsonl");
    std::fs::write(&transcript, "x".repeat(100)).unwrap();
    let t_fid = nexus_harness_claude::native::forwarder::file_identity(
        &std::fs::symlink_metadata(&transcript).unwrap(),
    );
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.observe_transcript_source(&transcript, Some(&t_fid), 100);
    let observer = Arc::new(CountAcceptance::default());
    let reg1 = completion.register_accepted_input("why did this happen?", observer.clone());
    let hook1 = native_hook("UserPromptSubmit", "why did this happen?", 120);
    completion.observe_hooks(std::slice::from_ref(&hook1), Some(120), true);
    completion
        .accept_transcript_inputs(&[nexus_harness_claude::native::transcript::TranscriptUserInput {
            session_id: Some("native".into()),
            text: "why did this happen?".into(),
            at_ms: None,
            end_offset: 140,
        }])
        .await;
    assert!(reg1.was_accepted());
    drop(reg1);
    assert!(
        completion.accept_native_user_input(&hook1).await,
        "dropped registration after transcript acceptance must still absorb its observed UserPromptSubmit hook"
    );

    // Case 2: Transcript accepts & drops registration BEFORE the late UserPromptSubmit hook arrives.
    let reg2 = completion.register_accepted_input("late hook prompt", observer.clone());
    completion
        .accept_transcript_inputs(&[nexus_harness_claude::native::transcript::TranscriptUserInput {
            session_id: Some("native".into()),
            text: "late hook prompt".into(),
            at_ms: None,
            end_offset: 200,
        }])
        .await;
    assert!(reg2.was_accepted());
    drop(reg2);
    let hook2 = native_hook("UserPromptSubmit", "late hook prompt", 220);
    completion.observe_hooks(std::slice::from_ref(&hook2), Some(220), true);
    assert!(
        completion.accept_native_user_input(&hook2).await,
        "dropped registration after transcript acceptance must still absorb a late UserPromptSubmit hook"
    );
    // A second unrelated duplicate hook must NOT be swallowed once absorbed.
    assert!(!completion.accept_native_user_input(&hook2).await);
}

#[test]
fn claude_replay_truncation_missing_and_invalid_evidence_cannot_clear_open_work() {
    let completion = ClaudeTurnCompletion::new(Some("native".into()), None);
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "manual", 100)],
        Some(100),
        true,
    );
    completion.observe_hooks(
        &[
            native_hook("UserPromptSubmit", "old", 1),
            native_hook("Stop", "old", 2),
        ],
        Some(100),
        true,
    );
    assert!(
        completion.has_open_turn(),
        "replayed old Submit/Stop cannot replace newer work"
    );
    let terminal = native_hook("Stop", "manual", 90);
    completion.observe_hooks(&[terminal.clone()], Some(100), true);
    assert!(completion.has_open_turn());
    completion.observe_hooks(&[terminal], Some(90), true);
    assert!(completion.has_open_turn());
    assert!(completion.is_unknown());
    completion.observe_hooks(&[], None, false);
    assert!(completion.has_open_turn());
    let mut invalid = native_hook("Stop", "manual", 110);
    invalid.valid = false;
    completion.observe_hooks(&[invalid], Some(110), true);
    assert!(completion.has_open_turn());
    let mut unidentified = native_hook("Stop", "manual", 120);
    unidentified.prompt_id = None;
    completion.observe_hooks(&[unidentified], Some(120), true);
    assert!(
        completion.has_open_turn(),
        "absent prompt ids cannot invent a matching terminal"
    );
}

#[test]
fn claude_valid_submit_before_partial_tail_still_establishes_open_work() {
    let completion = ClaudeTurnCompletion::new(Some("native".into()), None);
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "manual", 100)],
        Some(110),
        false,
    );
    assert!(
        completion.has_open_turn(),
        "partial trailing JSON cannot discard a fully parsed submit prefix"
    );
    assert!(completion.is_unknown());
}

#[test]
fn claude_complete_stop_before_partial_tail_retains_terminal_authority() {
    let completion = ClaudeTurnCompletion::new(Some("native".into()), None);
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "manual", 100)],
        Some(100),
        true,
    );
    completion.observe_hooks(&[native_hook("Stop", "manual", 200)], Some(210), false);
    assert!(
        !completion.has_open_turn(),
        "complete Stop is authoritative independently of a later partial JSON suffix"
    );
    assert_eq!(completion.snapshot(), 1);
    assert!(
        completion.is_unknown(),
        "the unfinished suffix still limits subsequent freshness"
    );
}

#[test]
fn claude_fresh_launch_cannot_inherit_stored_native_session_identity() {
    let completion = ClaudeTurnCompletion::new(None, None);
    completion.attach_resume_identity(Some("old-native".into()));
    let start = parse_hook_record(
        &serde_json::json!({"event": "SessionStart", "session_id": "native"}),
        1,
    );
    completion.observe_hooks(
        &[start, native_hook("UserPromptSubmit", "manual", 2)],
        Some(2),
        true,
    );
    assert!(
        completion.has_open_turn(),
        "fresh SessionStart must establish NEW, not stale persisted resume metadata"
    );
}

#[tokio::test]
async fn claude_initial_registration_learns_identity_only_from_new_valid_session_start() {
    let completion = Arc::new(ClaudeTurnCompletion::new(None, None));
    let observer = Arc::new(CountAcceptance::default());
    let registration = completion.register_accepted_input("initial", observer.clone());
    let start = parse_hook_record(
        &serde_json::json!({"event": "SessionStart", "session_id": "native"}),
        1,
    );
    let submit = native_hook("UserPromptSubmit", "initial", 2);
    completion.observe_hooks(
        &[start, submit.clone(), native_hook("Stop", "initial", 3)],
        Some(3),
        true,
    );
    assert!(completion.accept_native_user_input(&submit).await);
    completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: None,
                text: "initial".into(),
                at_ms: None,
                end_offset: 10,
            },
        ])
        .await;
    registration.wait(Duration::from_millis(25)).await.unwrap();
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn claude_initial_registration_accepts_fresh_start_written_before_registration() {
    let dir = temp_test_dir("start-before-registration");
    let path = dir.join("hooks");
    let completion = Arc::new(ClaudeTurnCompletion::new(None, Some(path.clone())));
    let start = serde_json::json!({"event": "SessionStart", "session_id": "native"});
    let text = start.to_string();
    std::fs::write(&path, &text).unwrap();
    let offset = text.len() as u64;
    let observer = Arc::new(CountAcceptance::default());
    let registration = completion.register_accepted_input("initial", observer.clone());
    let submit = native_hook("UserPromptSubmit", "initial", offset + 1);
    completion.observe_hooks(
        &[
            parse_hook_record(&start, offset),
            submit.clone(),
            native_hook("Stop", "initial", offset + 2),
        ],
        Some(offset + 2),
        true,
    );
    assert!(
        completion.accept_native_user_input(&submit).await,
        "the binding floor, not the prompt-write floor, validates SessionStart lineage"
    );
    completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: None,
                text: "initial".into(),
                at_ms: None,
                end_offset: 10,
            },
        ])
        .await;
    registration.wait(Duration::from_millis(25)).await.unwrap();
}

#[test]
fn claude_optional_ids_allow_unambiguous_single_turn_but_not_overlap_or_conflict() {
    for ids in [(None, None), (Some("A"), None), (None, Some("A"))] {
        let completion = ClaudeTurnCompletion::new(Some("native".into()), None);
        let mut submit = native_hook("UserPromptSubmit", "manual", 1);
        submit.prompt_id = ids.0.map(str::to_string);
        let mut stop = native_hook("Stop", "manual", 2);
        stop.prompt_id = ids.1.map(str::to_string);
        completion.observe_hooks(&[submit, stop], Some(2), true);
        assert_eq!(
            completion.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle
        );
        assert!(
            !completion.has_open_turn(),
            "single native turn with optional ids {ids:?} must retain supported Stop semantics"
        );
    }
    for conflicting in [false, true] {
        let completion = ClaudeTurnCompletion::new(Some("native".into()), None);
        let mut a = native_hook("UserPromptSubmit", "A", 1);
        a.prompt_id = None;
        let mut b = native_hook("UserPromptSubmit", "B", 2);
        b.prompt_id = None;
        if conflicting {
            b.valid = false;
        }
        let mut stop = native_hook("Stop", "A", 3);
        stop.prompt_id = None;
        completion.observe_hooks(&[a, b, stop], Some(3), true);
        assert!(
            completion.has_open_turn(),
            "overlap/conflict cannot be guessed away without matching ids"
        );
        assert!(completion.is_unknown());
        assert_eq!(
            completion.observe_turn().state,
            nexus_contracts::TurnState::Unknown
        );
    }
}

#[tokio::test]
async fn claude_old_waiter_retains_terminal_when_next_manual_turn_opens() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let accepted = completion.register_accepted_input("A", observer);
    let submit = native_hook("UserPromptSubmit", "A", 1);
    let mut next = native_hook("UserPromptSubmit", "B", 3);
    next.prompt_id = Some("B".into());
    completion.observe_hooks(
        &[submit.clone(), native_hook("Stop", "A", 2), next],
        Some(3),
        true,
    );
    assert!(completion.has_open_turn());
    completion.accept_native_user_input(&submit).await;
    completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: None,
                text: "A".into(),
                at_ms: None,
                end_offset: 10,
            },
        ])
        .await;
    accepted.wait(Duration::from_millis(25)).await.unwrap();
    assert!(
        completion.has_open_turn(),
        "settling A cannot make manual B idle"
    );
}

struct WrittenHarness {
    input: Arc<dyn HarnessInput>,
    written: tokio::sync::Semaphore,
}

#[tokio::test]
async fn manual_no_id_hooks_close_transport_through_real_forwarder_pass() {
    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    use std::io::Write;
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId(format!("fixture-{}", uuid::Uuid::new_v4()));
    let dir = temp_test_dir("manual-no-id");
    let paths = ClaudeNativeBridgePaths::new(&dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("native".into()),
        Some(paths.hook_log_path.clone()),
    ));
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("native".into()),
            launch_cwd: dir,
            transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    let transport = PtyTransport::default();
    transport.bind(
        session.clone(),
        Arc::new(ClaudeNativeHarness {
            input: Arc::new(LivenessProbeInput { alive: true }),
            completion: completion.clone(),
        }),
    );
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.hook_log_path)
        .unwrap();
    for (payload, open) in [
        (
            serde_json::json!({"hook_event_name": "UserPromptSubmit", "session_id": "native", "prompt": "manual"}),
            true,
        ),
        (
            serde_json::json!({"hook_event_name": "PostToolUse", "session_id": "native", "tool_name": "Read", "tool_use_id": "tool"}),
            true,
        ),
        (
            serde_json::json!({"hook_event_name": "Stop", "session_id": "native", "last_assistant_message": "done"}),
            false,
        ),
    ] {
        writeln!(
            file,
            "{}",
            serde_json::json!({"event": payload["hook_event_name"], "payload": payload})
        )
        .unwrap();
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(DiscardClaudeDisplay),
            None,
            Some(completion.clone()),
        )
        .await
        .unwrap();
        assert_eq!(
            transport.active_turn_sessions().contains(&session),
            open,
            "native optional-id payload must retain singleton lifecycle semantics"
        );
    }
    transport.wait_for_turn_completion(&session).await.unwrap();
}

#[async_trait]
impl HarnessInput for WrittenHarness {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.input.send_turn(text).await?;
        self.written.add_permits(1);
        Ok(())
    }
}

struct DiscardClaudeDisplay;

// Initialized-coordinator AppState fixture, not production boot/adoption coverage. No background
// loops, provider/native processes, endpoint handles, or operator files are created.
struct ShutdownModelFixture {
    state: crate::daemon::AppState,
    reporting: Arc<crate::daemon::model_reporting::ModelReporting>,
    identity_gate: Arc<tokio::sync::Mutex<()>>,
    _dir: tempfile::TempDir,
}

impl ShutdownModelFixture {
    async fn new(events: Arc<dyn EventSink>) -> Self {
        use crate::daemon::app::WsSink;
        use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};
        let dir = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let identity_gate = daemon.identity().write_lock();
        let store = Arc::new(daemon.compatibility_store());
        let reporting = Arc::new(crate::daemon::model_reporting::ModelReporting::new(
            store.clone(),
            events.clone(),
        ));
        reporting.initialize().await.unwrap();
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_shutdown".into(),
                project: "default".into(),
                name: None,
                default_harness: None,
                role: None,
                tier: None,
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: "s_shutdown".into(),
                agent_id: "a_shutdown".into(),
                harness: "other".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        let config = nexus_common::Config::default();
        let identity = Arc::new(nexus_identity::Identity::new(
            store.clone(),
            events.clone(),
            &config,
        ));
        let agent = Arc::new(PtyTransport::default());
        let realtime = Arc::new(nexus_dispatch::DispatchService::new(
            nexus_dispatch::ServiceDeps {
                store: store.clone(),
                bell: Bell::new(),
                registry: nexus_dispatch::AgentRegistry::new(),
                project: "default".into(),
                drain_limit: 100,
                preview_chars: 100,
            },
        ));
        let bus = Arc::new(nexus_bus::Bus::new(
            store.clone(),
            realtime.clone(),
            identity.clone(),
            events.clone(),
        ));
        let search = Arc::new(nexus_search::Search::new(store.clone(), identity.clone()));
        let notify = Arc::new(nexus_notify::Notify::new(
            store.clone(),
            bus.clone(),
            events.clone(),
            nexus_notify::RoutingRules::new(vec![]),
        ));
        let admin = Arc::new(nexus_admin::Admin::new(
            identity.clone(),
            agent.clone(),
            notify.clone(),
            events,
        ));
        let state = crate::daemon::AppState::new_with_model_reporting(
            store.clone(),
            WsSink::new(16, Some(store)),
            identity,
            agent,
            realtime,
            bus,
            search,
            notify,
            admin,
            "default".into(),
            reporting.clone(),
            None,
        );
        Self {
            _dir: dir,
            state,
            reporting,
            identity_gate,
        }
    }

    fn reserve(
        &self,
    ) -> Result<crate::daemon::model_reporting::ModelObserverHandle, nexus_common::NexusError> {
        use crate::daemon::model_reporting::ModelCapabilityProfile;
        use nexus_contracts::model_report::{ModelEvidenceCapability, ModelReportBackend};
        self.reporting.reserve(
            "a_shutdown".into(),
            SessionId("s_shutdown".into()),
            ModelReportBackend::new("fixture/shutdown").unwrap(),
            ModelCapabilityProfile {
                configured: ModelEvidenceCapability::Supported,
                turn_selected: ModelEvidenceCapability::Unsupported,
                response_reported: ModelEvidenceCapability::Unsupported,
            },
        )
    }

    async fn wait_for_store_waiter(&self, baseline: usize) {
        // The only spawned task is the real model worker. begin_write_txn clones this Arc for
        // lock_owned before awaiting its held mutex; the extra owner proves entry into that gate.
        tokio::time::timeout(Duration::from_secs(2), async {
            while Arc::strong_count(&self.identity_gate) <= baseline {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("model worker never reached the held identity write gate");
    }

    async fn assert_drained_row(&self, revision: i64) {
        let row = nexus_store::repos::AgentRuntimes::new(&self.state.store)
            .find_by_runtime_id("s_shutdown")
            .await
            .unwrap()
            .unwrap();
        assert!(row.model_observer_token.is_none());
        assert_eq!(row.model_report_revision, revision);
        assert!(!row.model_report.unwrap().observer_active);
    }
}

async fn assert_shutdown_waiter_is_bounded_and_cancellable(fixture: &ShutdownModelFixture) {
    let mut abandoned = Box::pin(
        fixture
            .state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2)),
    );
    assert!(
        futures::poll!(&mut abandoned).is_pending(),
        "actual owned work must keep AppState drain pending"
    );
    assert!(
        fixture.reserve().is_err(),
        "first poll must close this SAME coordinator's admission"
    );
    drop(abandoned);
    let error = fixture
        .state
        .drain_model_reporting_for_shutdown(Duration::ZERO)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("shutdown incomplete"), "{error}");
}

#[tokio::test]
async fn app_model_shutdown_retains_parked_claim_after_waiter_cancellation_and_timeout() {
    use nexus_contracts::model_report::ModelObservationSink;
    let fixture = ShutdownModelFixture::new(Arc::new(DiscardClaudeDisplay)).await;
    let observer = fixture.reserve().unwrap();
    let gate = fixture.identity_gate.clone().lock_owned().await;
    let baseline = Arc::strong_count(&fixture.identity_gate);
    let mut claim = Box::pin(fixture.reporting.commit_claim(&observer));
    assert!(futures::poll!(&mut claim).is_pending());
    fixture.wait_for_store_waiter(baseline).await;
    assert_shutdown_waiter_is_bounded_and_cancellable(&fixture).await;
    assert!(!observer.bind_native_root("late"));
    drop(gate);
    assert!(!claim.await.unwrap());
    fixture
        .state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
    fixture.assert_drained_row(2).await;
}

#[tokio::test]
async fn app_model_shutdown_retains_parked_apply_after_waiter_cancellation_and_timeout() {
    use nexus_contracts::model_report::ModelObservationSink;
    let fixture = ShutdownModelFixture::new(Arc::new(DiscardClaudeDisplay)).await;
    let observer = fixture.reserve().unwrap();
    assert!(observer.bind_native_root("native"));
    assert!(fixture.reporting.commit_claim(&observer).await.unwrap());
    let gate = fixture.identity_gate.clone().lock_owned().await;
    let baseline = Arc::strong_count(&fixture.identity_gate);
    assert!(fixture.reporting.activate(&observer, "native"));
    fixture.wait_for_store_waiter(baseline).await;
    assert_shutdown_waiter_is_bounded_and_cancellable(&fixture).await;
    assert!(!observer.bind_native_root("native"));
    drop(gate);
    fixture
        .state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
    fixture.assert_drained_row(3).await;
}

#[derive(Default)]
struct ShutdownPublicationGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: AtomicUsize,
}

#[async_trait]
impl EventSink for ShutdownPublicationGate {
    async fn emit(&self, _: nexus_contracts::WsEvent) {
        panic!("unexpected fixture event");
    }

    async fn project_runtime_binding(&self, _: &SessionId, _: &nexus_contracts::AgentId) {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

#[tokio::test]
async fn app_model_shutdown_retains_parked_publication_after_waiter_cancellation_and_timeout() {
    let events = Arc::new(ShutdownPublicationGate::default());
    let fixture = ShutdownModelFixture::new(events.clone()).await;
    let observer = fixture.reserve().unwrap();
    let mut claim = Box::pin(fixture.reporting.commit_claim(&observer));
    assert!(futures::poll!(&mut claim).is_pending());
    tokio::time::timeout(Duration::from_secs(2), events.entered.notified())
        .await
        .unwrap();
    assert_shutdown_waiter_is_bounded_and_cancellable(&fixture).await;
    events.release.notify_one();
    assert!(!claim.await.unwrap());
    fixture
        .state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
    fixture.assert_drained_row(2).await;
    assert_eq!(events.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn app_model_shutdown_retains_settlement_failure_for_later_waiters() {
    let fixture = ShutdownModelFixture::new(Arc::new(DiscardClaudeDisplay)).await;
    let observer = fixture.reserve().unwrap();
    assert!(fixture.reporting.commit_claim(&observer).await.unwrap());
    fixture.state.store.identity_conn().execute_batch(
        "CREATE TRIGGER reject_shutdown_revoke BEFORE UPDATE OF model_observer_token ON agent_runtimes WHEN NEW.model_observer_token IS NULL BEGIN SELECT RAISE(FAIL, 'shutdown-revoke-marker'); END;"
    ).await.unwrap();
    for _ in 0..2 {
        let error = fixture
            .state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("shutdown-revoke-marker"),
            "{error}"
        );
    }
    assert!(fixture.reserve().is_err());
    let row = nexus_store::repos::AgentRuntimes::new(&fixture.state.store)
        .find_by_runtime_id("s_shutdown")
        .await
        .unwrap()
        .unwrap();
    assert!(
        row.model_observer_token.is_some(),
        "failed revoke is not rollback/success proof"
    );
}

#[tokio::test]
async fn app_model_shutdown_admission_stays_open_through_empty_or_failed_transport_sweep() {
    for list_fails in [false, true] {
        let fixture = ShutdownModelFixture::new(Arc::new(DiscardClaudeDisplay)).await;
        fixture.state.begin_command_worker_shutdown().await;
        if list_fails {
            fixture
                .state
                .store
                .conn
                .execute_batch("DROP TABLE sessions")
                .await
                .unwrap();
            assert!(nexus_store::repos::Sessions::new(&fixture.state.store)
                .list_all()
                .await
                .is_err());
        }
        assert_eq!(
            fixture.state.teardown_owned_transports_for_shutdown().await,
            0
        );
        let observer = fixture
            .reserve()
            .expect("delivery fence/sweep must not close model admission");
        assert!(fixture.reporting.commit_claim(&observer).await.unwrap());
        fixture
            .state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
        assert!(fixture.reserve().is_err());
        fixture.assert_drained_row(2).await;
    }
}

// Real coordinator/presence/wiring, but no provider, native process, or operator-home access.
async fn managed_attachment_fixture() -> (
    tempfile::TempDir,
    crate::daemon::app::LoopWiring,
    Arc<crate::daemon::model_reporting::ModelReporting>,
) {
    use crate::daemon::services::presence::{PresenceWriter, TransportRegistry};
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_attachment".into(),
            project: "default".into(),
            name: None,
            default_harness: None,
            role: None,
            tier: None,
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_attachment".into(),
            agent_id: "a_attachment".into(),
            harness: "other".into(),
            cwd: None,
            transport: None,
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    let events: Arc<dyn EventSink> = Arc::new(DiscardClaudeDisplay);
    let reporting = Arc::new(crate::daemon::model_reporting::ModelReporting::new(
        store.clone(),
        events.clone(),
    ));
    reporting.initialize().await.unwrap();
    let presence = PresenceWriter::new(store.clone(), events.clone(), TransportRegistry::new())
        .with_model_reporting(reporting.clone());
    let wiring = crate::daemon::app::LoopWiring {
        store,
        bell: Bell::new(),
        registry: nexus_dispatch::AgentRegistry::new(),
        events,
        turn_exec: Arc::new(PtyTransport::default()),
        gateway_stream: None,
        drain_limit: 100,
        preview_chars: 100,
        spawned: Default::default(),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        native_forwarders: Default::default(),
        raw_stream_writers: Default::default(),
        presence,
        heartbeat_keeper_shutdown: tokio_util::sync::CancellationToken::new(),
        heartbeat_keeper: Default::default(),
    };
    (dir, wiring, reporting)
}

#[derive(Debug, Clone, Copy)]
enum ManagedAttachment {
    EventLoop,
    RawStream,
    Native,
    PresenceWriter,
}

async fn attach_managed(
    wiring: &crate::daemon::app::LoopWiring,
    session: &SessionId,
    kind: ManagedAttachment,
) {
    match kind {
        ManagedAttachment::EventLoop => wiring.spawn_loop(session, "default").await,
        ManagedAttachment::RawStream => {
            let (_sender, output) = broadcast::channel(1);
            wiring.spawn_raw_stream_writer(session, output).await;
        }
        ManagedAttachment::Native => assert!(wiring.claim_native_forwarder("inert", session).await),
        ManagedAttachment::PresenceWriter => wiring
            .presence
            .mark_transport_present(
                session,
                crate::daemon::services::presence::TransportHandle::EventLoop,
            )
            .await
            .unwrap(),
    }
}

fn assert_no_managed_attachment(wiring: &crate::daemon::app::LoopWiring, session: &SessionId) {
    assert!(
        !wiring.presence.registry().is_present(session),
        "transport published before presence admission"
    );
    assert!(
        wiring.spawned.lock().unwrap().is_empty(),
        "event loop map published before presence admission"
    );
    assert!(
        wiring.raw_stream_writers.lock().unwrap().is_empty(),
        "raw writer map published before presence admission"
    );
    assert!(
        wiring.native_forwarders.lock().unwrap().is_empty(),
        "native map published before presence admission"
    );
}

async fn offline_blocks_managed_attachment(kind: ManagedAttachment) {
    use crate::daemon::model_reporting::ModelCapabilityProfile;
    use nexus_contracts::model_report::{
        ModelEvidenceCapability, ModelObservationSink, ModelReportBackend,
    };
    use nexus_store::repos::AgentRuntimes;
    let (_dir, wiring, reporting) = managed_attachment_fixture().await;
    let session = SessionId("s_attachment".into());
    let old = reporting
        .reserve(
            "a_attachment".into(),
            session.clone(),
            ModelReportBackend::new("fixture/opaque").unwrap(),
            ModelCapabilityProfile {
                configured: ModelEvidenceCapability::Supported,
                turn_selected: ModelEvidenceCapability::Unsupported,
                response_reported: ModelEvidenceCapability::Supported,
            },
        )
        .unwrap();
    assert!(reporting.commit_claim(&old).await.unwrap());
    assert!(old.bind_native_root("old-native"));
    assert!(reporting.activate(&old, "old-native"));
    let before = AgentRuntimes::new(&wiring.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(before.model_observer_token.is_some());
    let identity = wiring
        .store
        .begin_identity_write_txn("park_attachment_offline_stop")
        .await
        .unwrap();
    let mut offline = Box::pin(wiring.presence.materialize_offline(&session));
    assert!(futures::poll!(&mut offline).is_pending());
    assert!(
        !old.bind_native_root("old-native"),
        "offline admission closes the actual local observer"
    );
    let mut attachment = Box::pin(attach_managed(&wiring, &session, kind));
    let first_poll = futures::poll!(&mut attachment);
    assert_no_managed_attachment(&wiring, &session);
    assert!(
        first_poll.is_pending(),
        "{kind:?} must await the tracked offline transition"
    );
    drop(offline);
    assert!(
        futures::poll!(&mut attachment).is_pending(),
        "cancelled offline caller must not release presence"
    );
    assert_no_managed_attachment(&wiring, &session);
    let parked = AgentRuntimes::new(&wiring.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(parked.active);
    assert_eq!(parked.model_observer_token, before.model_observer_token);
    drop(identity);
    tokio::time::timeout(Duration::from_secs(2), attachment)
        .await
        .unwrap();
    assert!(wiring.presence.registry().is_present(&session));
    let after = AgentRuntimes::new(&wiring.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after.active,
        matches!(kind, ManagedAttachment::PresenceWriter)
    );
    assert!(after.model_observer_token.is_none());
    if matches!(kind, ManagedAttachment::PresenceWriter) {
        assert_eq!(after.presence.as_deref(), Some("online"));
        assert!(after.stopped_at.is_none());
    } else {
        assert_eq!(after.presence.as_deref(), Some("offline"));
        assert!(after.stopped_at.is_some());
    }
    assert!(!old.bind_native_root("old-native"));
    wiring.teardown_session_transports(&session);
    wiring.release_native_forwarder("inert", &session);
    reporting.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn managed_attachment_event_loop_waits_for_cancelled_offline_settlement() {
    offline_blocks_managed_attachment(ManagedAttachment::EventLoop).await;
}

#[tokio::test]
async fn managed_attachment_raw_writer_waits_for_cancelled_offline_settlement() {
    offline_blocks_managed_attachment(ManagedAttachment::RawStream).await;
}

#[tokio::test]
async fn managed_attachment_native_waits_for_cancelled_offline_settlement() {
    offline_blocks_managed_attachment(ManagedAttachment::Native).await;
}

#[tokio::test]
async fn managed_attachment_presence_writer_waits_for_cancelled_offline_settlement() {
    offline_blocks_managed_attachment(ManagedAttachment::PresenceWriter).await;
}

#[tokio::test]
async fn managed_attachment_cancelled_before_guard_publishes_nothing() {
    for kind in [
        ManagedAttachment::EventLoop,
        ManagedAttachment::RawStream,
        ManagedAttachment::Native,
        ManagedAttachment::PresenceWriter,
    ] {
        let (_dir, wiring, reporting) = managed_attachment_fixture().await;
        let session = SessionId("s_attachment".into());
        let transition = wiring.store.lock_presence_transition().await;
        let mut attachment = Box::pin(attach_managed(&wiring, &session, kind));
        let first_poll = futures::poll!(&mut attachment);
        assert_no_managed_attachment(&wiring, &session);
        assert!(first_poll.is_pending());
        drop(attachment);
        drop(transition);
        assert_no_managed_attachment(&wiring, &session);
        reporting.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

#[tokio::test]
async fn managed_attachment_captured_old_owner_is_revalidated_after_presence_wait() {
    let (_dir, wiring, reporting) = managed_attachment_fixture().await;
    let supervisor = PtySupervisor::new();
    let session = SessionId("s_attachment".into());
    let old = seed_managed_claude_owner(&supervisor, &session);
    let transition = wiring.store.lock_presence_transition().await;
    // The actual owner is captured outside the future's presence wait, just as adoption does.
    let mut claim = Box::pin(async {
        let presence = wiring.store.lock_presence_transition().await;
        let claimed = supervisor
            .with_claude_owner(&session, &old, || {
                wiring.claim_native_forwarder_for_owner(
                    "claude",
                    &session,
                    old.owner_id(),
                    &presence,
                )
            })
            .unwrap_or(false);
        drop(presence);
        claimed
    });
    assert!(futures::poll!(&mut claim).is_pending());
    assert_no_managed_attachment(&wiring, &session);
    let new = seed_managed_claude_owner(&supervisor, &session);
    assert_ne!(old.owner_id(), new.owner_id());
    drop(transition);
    assert!(
        !claim.await,
        "OLD must never borrow replacement owner authority"
    );
    assert_no_managed_attachment(&wiring, &session);
    assert!(new.is_current());
    reporting.shutdown(Duration::from_secs(2)).await.unwrap();
}

fn shared_activation_request(key: &str) -> nexus_contracts::register::RegisterRequest {
    nexus_contracts::register::RegisterRequest {
        name: Some(key.into()),
        agent_id: None,
        harness: nexus_contracts::HarnessId::new("other").unwrap(),
        harness_session_id: format!("fixture-{key}"),
        project: "default".into(),
        client_key: key.into(),
        runtime_credential: None,
        tier: nexus_contracts::Tier::Agent,
        kind: None,
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

// Boot-empty actual AppState, then fixture-only generic rows. No PTY supervisor, native
// adoption/forwarder, provider process, or production all-native boot guarantee is exercised.
#[tokio::test(flavor = "current_thread")]
async fn managed_full_purge_app_cancellation_before_presence_has_no_effects() {
    use nexus_store::repos::{AgentRuntimes, Sessions};
    let (_dir, state, _identity_gate, session) = outer_activation_fixture().await;
    let before = Sessions::new(&state.store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    let runtime = AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap();
    let caller = nexus_contracts::Caller {
        session: SessionId("local-operator".into()),
        agent_id: None,
        name: "operator".into(),
        tier: nexus_contracts::Tier::Admin,
        project: "default".into(),
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: None,
    };
    let agent = before.agent_id.clone().map(nexus_contracts::AgentId);
    let guard = state.store.lock_presence_transition().await;
    let mut delete = Box::pin(state.delete_agent(&caller, agent.as_ref(), "outer-tail"));
    witness_combined_presence_wait(&guard, delete.as_mut()).await;
    drop(delete);
    assert_eq!(
        Sessions::new(&state.store)
            .find_by_session_id(&session)
            .await
            .unwrap(),
        Some(before)
    );
    assert_eq!(
        AgentRuntimes::new(&state.store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap(),
        runtime
    );
    drop(guard);
    assert_eq!(
        state
            .delete_agent(&caller, agent.as_ref(), "outer-tail")
            .await
            .unwrap()
            .status,
        "deleted"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn managed_full_purge_app_shutdown_never_uses_legacy_fallback() {
    managed_full_purge_app_case(1).await;
}

#[tokio::test(flavor = "current_thread")]
async fn managed_full_purge_app_reports_committed_identity_on_transport_error() {
    managed_full_purge_app_case(2).await;
}

#[tokio::test(flavor = "current_thread")]
async fn managed_full_purge_app_ignored_native_clear_vetoes_identity_delete() {
    managed_full_purge_app_case(3).await;
}

#[tokio::test(flavor = "current_thread")]
async fn managed_full_purge_app_changed_native_clear_vetoes_identity_delete() {
    managed_full_purge_app_case(4).await;
}

#[tokio::test(flavor = "current_thread")]
async fn managed_full_purge_app_success_advances_native_clear() {
    managed_full_purge_app_case(0).await;
}

async fn managed_full_purge_app_case(mode: u8) {
    use nexus_store::repos::{AgentRuntimes, Sessions};
    let (_dir, state, _identity_gate, session) = outer_activation_fixture().await;
    let before = Sessions::new(&state.store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert!(before.harness_session_id.is_some());
    let caller = nexus_contracts::Caller {
        session: SessionId("local-operator".into()),
        agent_id: None,
        name: "operator".into(),
        tier: nexus_contracts::Tier::Admin,
        project: "default".into(),
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: None,
    };
    let agent = before.agent_id.clone().map(nexus_contracts::AgentId);
    match mode {
        1 => state.drain_model_reporting_for_shutdown(Duration::from_secs(2)).await.unwrap(),
        2 => state.store.conn.execute_batch("CREATE TRIGGER full_app_delete_fail BEFORE DELETE ON sessions BEGIN SELECT RAISE(ABORT,'app transport delete trigger'); END;").await.unwrap(),
        3 => state.store.conn.execute_batch("CREATE TRIGGER full_app_clear_ignore BEFORE UPDATE OF harness_session_id ON sessions BEGIN SELECT RAISE(IGNORE); END;").await.unwrap(),
        4 => state.store.conn.execute_batch("CREATE TRIGGER full_app_clear_change AFTER UPDATE OF harness_session_id ON sessions BEGIN UPDATE sessions SET client_key='replacement-key' WHERE session_id=NEW.session_id; END;").await.unwrap(),
        _ => {},
    }
    let result = state
        .delete_agent(&caller, agent.as_ref(), "outer-tail")
        .await;
    let runtime = AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap();
    let current = Sessions::new(&state.store)
        .find_by_session_id(&session)
        .await
        .unwrap();
    if mode == 0 {
        assert_eq!(result.unwrap().status, "deleted");
        assert!(runtime.is_none());
        assert!(current.is_none());
    } else {
        let error = result
            .expect_err("managed rejection must not report deleted")
            .message;
        assert!(
            current.is_some(),
            "failed purge lost selected transport row"
        );
        match mode {
            1 => {
                assert!(error.contains("not admitting purge"), "{error}");
                assert!(runtime.is_some());
            }
            2 => {
                assert!(error.contains("app transport delete trigger"), "{error}");
                assert!(
                    error.contains("identity purge committed"),
                    "partial outcome lost: {error}"
                );
                assert!(runtime.is_none());
            }
            _ => {
                assert!(error.contains("selection changed"), "{error}");
                assert!(runtime.is_some());
            }
        }
        if mode == 3 {
            assert_eq!(
                current.unwrap().harness_session_id,
                before.harness_session_id
            );
        }
    }
    // This fixture has no native supervisor or opened adapter. It proves the actual managed
    // AppState caller and durable partial outcome, not native kill/callback settlement.
}

async fn outer_activation_fixture() -> (
    tempfile::TempDir,
    crate::daemon::AppState,
    Arc<tokio::sync::Mutex<()>>,
    SessionId,
) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("identity.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_str().unwrap())
        .await
        .unwrap();
    let identity_gate = daemon.identity().write_lock();
    let store = Arc::new(daemon.compatibility_store());
    let mut config = nexus_common::Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_with_turn_exec(
        store.clone(),
        &config,
        Arc::new(PtyTransport::default()),
    );
    // Witness full boot completion (including backlog phase), not just ingress readiness.
    // Waiting on BootReadiness avoids coupling to unrelated daemon-lifetime tasks spawned
    // during boot (such as the owner-key unlock monitor).
    assert!(matches!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread
    ));
    tokio::time::timeout(Duration::from_secs(5), state.wait_for_boot_completed())
        .await
        .expect("empty boot task must complete")
        .expect("empty boot task must succeed");
    state.wait_for_runtime_identity_ready().await.unwrap();
    assert!(state.pty_supervisor().is_none());
    let session = state
        .identity
        .register(shared_activation_request("outer-tail"))
        .await
        .unwrap()
        .session_id;
    store.conn.execute(
        "UPDATE sessions SET transport='pty',presence='offline',last_heartbeat=1 WHERE session_id=?1",
        libsql::params![session.0.clone()],
    ).await.unwrap();
    store.identity_conn().execute(
        "UPDATE agent_runtimes SET transport='pty',presence='offline',last_heartbeat=1,stopped_at=9 WHERE runtime_id=?1",
        libsql::params![session.0.clone()],
    ).await.unwrap();
    assert!(!state.presence.registry().is_present(&session));
    (dir, state, identity_gate, session)
}

// Capture the actual initiating adoption warning, whose public caller intentionally returns ().
// Locks are held only during synchronous event recording, never across a test await.
struct OuterActivationWarnings(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for OuterActivationWarnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(&mut self.0, "{}={value:?};", field.name()).unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

async fn outer_activation_adoption(fail: bool) {
    use nexus_store::repos::{AgentRuntimes, Sessions};
    use tracing::instrument::WithSubscriber;
    let (_dir, state, identity_gate, session) = outer_activation_fixture().await;
    let store = &state.store;
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET stopped_at=NULL WHERE runtime_id=?1",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();
    let selected = AgentRuntimes::new(store)
        .list_active_by_transport("pty")
        .await
        .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].runtime_id, session.0);
    assert_eq!(selected[0].harness, "other");
    assert!(Sessions::new(store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap()
        .is_agent());
    if fail {
        store.identity_conn().execute_batch(
            "CREATE TRIGGER outer_activation_fail BEFORE UPDATE OF active ON agent_runtimes BEGIN SELECT RAISE(ABORT,'outer adoption activation trigger'); END;",
        ).await.unwrap();
    }
    let before = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    let held = identity_gate.clone().lock_owned().await;
    let baseline = Arc::strong_count(&identity_gate);
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let mut adoption = Box::pin(
        state
            .adopt_active_pty_runtimes()
            .with_subscriber(OuterActivationWarnings(warnings.clone())),
    );
    // Only the submitted managed activation worker can clone this identity gate now: boot is
    // ready, fixture writes are finished, and no event loop has been spawned. Transport Session
    // writes use the OTHER gate. The owned guard is unwind-safe and released before settlement.
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            _ = &mut adoption => panic!("adoption settled before actual managed activation wait"),
            _ = async {
                while Arc::strong_count(&identity_gate) == baseline {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    })
    .await
    .expect("adoption never submitted activation to the identity write gate");
    assert_eq!(Arc::strong_count(&identity_gate), baseline + 1);
    let registry = state.presence.registry();
    assert!(
        registry.is_present(&session),
        "first EventLoop attachment precedes activation"
    );
    let first_attachment = registry.snapshot();
    drop(held);
    adoption.await;
    let after = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    let row = Sessions::new(store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("online"));
    assert!(
        row.last_heartbeat.unwrap() > 1,
        "preceding Session writes are not rolled back"
    );
    let warnings = warnings.lock().unwrap().clone();
    if fail {
        assert!(
            warnings.iter().any(|warning| warning
                .contains("failed to materialize adopted PTY runtime presence")
                && warning.contains("outer adoption activation trigger")
                && warning.contains("NotCommitted")
                && warning.contains(
                    "Session heartbeat/conditional presence writes may already have committed"
                )),
            "initiating activation must reach and report the real failing trigger: {warnings:?}"
        );
        assert_eq!(
            after, before,
            "runtime activation failure preserves runtime projection"
        );
        assert!(registry.matches_captured(&session, &first_attachment),
            "failed managed activation must preserve the FIRST attachment, skipping later spawn_loop replacement");
        // The injected activation failure must not also fault shutdown's unrelated stop write.
        store
            .identity_conn()
            .execute_batch("DROP TRIGGER outer_activation_fail")
            .await
            .unwrap();
    } else {
        assert!(warnings.is_empty(), "{warnings:?}");
        assert_eq!(after.presence.as_deref(), Some("online"));
        assert_eq!(after.stopped_at, None);
        assert!(
            !registry.matches_captured(&session, &first_attachment),
            "successful same-branch adoption must execute later spawn_loop replacement"
        );
        assert!(registry.is_present(&session));
    }
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test]
async fn outer_activation_adoption_failure_skips_later_loop_replacement() {
    outer_activation_adoption(true).await;
}

#[tokio::test]
async fn outer_activation_adoption_success_replaces_first_attachment() {
    outer_activation_adoption(false).await;
}

async fn outer_activation_resume(closed: bool) {
    use crate::daemon::services::presence::TransportHandle;
    use nexus_store::repos::{AgentRuntimes, Sessions};
    let (_dir, state, _identity_gate, session) = outer_activation_fixture().await;
    let registry = state.presence.registry();
    registry.attach(&session, TransportHandle::EventLoop);
    registry.attach(&session, TransportHandle::RawStream);
    let prior = registry.snapshot();
    let before = AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap();
    if closed {
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
    }
    let result = state
        .finish_codex_appserver_resume("outer-tail", &session, "default", false)
        .await;
    let after = AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap();
    if closed {
        let error = result
            .expect_err("closed activation must fail actual resume finish")
            .to_string();
        assert!(
            error.contains("model reporting is not admitting activation")
                && error.contains("activation rejected before store")
                && error.contains(
                    "Session heartbeat/conditional presence writes may already have committed"
                ),
            "{error}"
        );
        assert_eq!(after, before);
        assert!(
            registry.matches_captured(&session, &prior),
            "resume failure must not publish wakeable tail"
        );
    } else {
        assert_eq!(result.unwrap(), session);
        assert_eq!(after.unwrap().presence.as_deref(), Some("online"));
        assert!(
            !registry.matches_captured(&session, &prior),
            "normal resume must make the agent wakeable"
        );
    }
    let row = Sessions::new(&state.store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("online"));
    assert!(row.last_heartbeat.unwrap() > 1);
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test]
async fn outer_activation_resume_closed_preserves_prior_attachment() {
    outer_activation_resume(true).await;
}

#[tokio::test]
async fn outer_activation_resume_success_restores_wakeable_tail() {
    outer_activation_resume(false).await;
}

async fn outer_activation_resume_with_failed_session_telemetry(fail_activation: bool) {
    use crate::daemon::services::presence::TransportHandle;
    use nexus_store::repos::{AgentRuntimes, Sessions};
    use tracing::instrument::WithSubscriber;
    let (_dir, state, _identity_gate, session) = outer_activation_fixture().await;
    let store = &state.store;
    let before = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    // One actual runtime, no sibling lifecycle appends: only Session's online transition fails.
    assert!(AgentRuntimes::new(store)
        .active_sibling_runtime_pairs(&before.agent_id, &session.0)
        .await
        .unwrap()
        .is_empty());
    store.conn.execute_batch("CREATE TRIGGER fail_session_resume_telemetry BEFORE INSERT ON developer_events WHEN NEW.lifecycle='started' BEGIN SELECT RAISE(ABORT,'Session resume telemetry failure'); END;").await.unwrap();
    if fail_activation {
        store.identity_conn().execute_batch("CREATE TRIGGER fail_resume_activation BEFORE UPDATE OF active ON agent_runtimes BEGIN SELECT RAISE(ABORT,'required resume activation failure'); END;").await.unwrap();
    }
    let registry = state.presence.registry();
    registry.attach(&session, TransportHandle::EventLoop);
    registry.attach(&session, TransportHandle::RawStream);
    let prior = registry.snapshot();
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let result = state
        .finish_codex_appserver_resume("outer-tail", &session, "default", false)
        .with_subscriber(OuterActivationWarnings(warnings.clone()))
        .await;
    let after = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    if fail_activation {
        let error = result
            .expect_err("required activation failure must still suppress wakeable tail")
            .to_string();
        assert!(
            error.contains("required resume activation failure")
                && error.contains("NotCommitted")
                && error.contains(
                    "Session heartbeat/conditional presence writes may already have committed"
                ),
            "{error}"
        );
        assert!(
            !error.contains("Session resume telemetry failure"),
            "{error}"
        );
        assert_eq!(after, before);
        assert!(registry.matches_captured(&session, &prior));
    } else {
        assert_eq!(
            result.expect("Session telemetry must not prevent required activation"),
            session
        );
        assert_eq!(after.presence.as_deref(), Some("online"));
        assert!(after.active);
        assert_eq!(after.stopped_at, None);
        assert!(after.last_heartbeat.unwrap() > 1);
        assert!(!registry.matches_captured(&session, &prior));
    }
    let warnings = warnings.lock().unwrap().clone();
    assert!(
        warnings
            .iter()
            .any(|warning| warning.contains("Session resume telemetry failure")),
        "actual Session append failure must be reported best-effort: {warnings:?}"
    );
    let row = Sessions::new(store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("online"));
    assert!(row.last_heartbeat.unwrap() > 1);
    store
        .conn
        .execute_batch("DROP TRIGGER fail_session_resume_telemetry")
        .await
        .unwrap();
    if fail_activation {
        store
            .identity_conn()
            .execute_batch("DROP TRIGGER fail_resume_activation")
            .await
            .unwrap();
    }
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test]
async fn outer_activation_resume_tolerates_session_telemetry_before_real_activation() {
    outer_activation_resume_with_failed_session_telemetry(false).await;
}

#[tokio::test]
async fn outer_activation_resume_session_telemetry_does_not_mask_activation_failure() {
    outer_activation_resume_with_failed_session_telemetry(true).await;
}

#[tokio::test]
async fn outer_activation_activity_liveness_busy_to_online_preserves_stopped_runtime() {
    use nexus_store::repos::{AgentRuntimes, Sessions};
    let (_dir, state, _identity_gate, session) = outer_activation_fixture().await;
    let store = &state.store;
    let before = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(before.active);
    assert_eq!(before.stopped_at, Some(9));
    assert_eq!(before.presence.as_deref(), Some("offline"));
    assert_eq!(before.last_heartbeat, Some(1));

    store
        .conn
        .execute(
            "UPDATE sessions SET presence='busy' WHERE session_id=?1",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();

    // First pass exercises busy -> online through sync_activity_presence -> sync_turn_presence.
    state.reconcile_activity_liveness_once().await;
    let session_after = Sessions::new(store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session_after.presence.as_deref(), Some("online"));
    let runtime_after_first = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(runtime_after_first, before);

    // Second pass exercises the fallback runtime-presence sync branch when session is already online.
    state.reconcile_activity_liveness_once().await;
    let runtime_after_second = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(runtime_after_second, before);

    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

async fn outer_activation_resume_required_projection_failure(status_read: bool) {
    use crate::daemon::services::presence::TransportHandle;
    use nexus_store::repos::AgentRuntimes;
    let (_dir, state, _identity_gate, session) = outer_activation_fixture().await;
    let store = &state.store;
    if status_read {
        // Lookup initially succeeds; only the later status read sees the invalid kind. The
        // Session UPDATE and actual activation/runtime projection are allowed to commit first.
        store.conn.execute_batch("CREATE TRIGGER fail_resume_status_read AFTER UPDATE OF presence ON sessions BEGIN UPDATE sessions SET kind='invalid-resume-status-kind' WHERE session_id=NEW.session_id; END;").await.unwrap();
    } else {
        store.identity_conn().execute_batch("CREATE TRIGGER fail_resume_runtime_presence BEFORE UPDATE OF presence ON agent_runtimes BEGIN SELECT RAISE(ABORT,'required resume runtime presence failure'); END;").await.unwrap();
    }
    let registry = state.presence.registry();
    registry.attach(&session, TransportHandle::EventLoop);
    let prior = registry.snapshot();
    let error = state
        .finish_codex_appserver_resume("outer-tail", &session, "default", false)
        .await
        .expect_err("required projection error must stop the wakeable tail")
        .to_string();
    let runtime = AgentRuntimes::new(store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(runtime.active);
    assert_eq!(
        runtime.stopped_at, None,
        "earlier activation is not rolled back"
    );
    assert!(registry.matches_captured(&session, &prior));
    if status_read {
        assert!(
            error.contains("unknown stored session kind")
                && error.contains("invalid-resume-status-kind"),
            "{error}"
        );
        assert_eq!(runtime.presence.as_deref(), Some("online"));
        assert!(runtime.last_heartbeat.unwrap() > 1);
        store
            .conn
            .execute_batch(
                "DROP TRIGGER fail_resume_status_read; UPDATE sessions SET kind='agent';",
            )
            .await
            .unwrap();
    } else {
        assert!(
            error.contains("required resume runtime presence failure"),
            "{error}"
        );
        assert_eq!(runtime.presence.as_deref(), Some("offline"));
        assert_eq!(runtime.last_heartbeat, Some(1));
        store
            .identity_conn()
            .execute_batch("DROP TRIGGER fail_resume_runtime_presence")
            .await
            .unwrap();
    }
    let row = nexus_store::repos::Sessions::new(store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("online"));
    assert!(row.last_heartbeat.unwrap() > 1);
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test]
async fn outer_activation_resume_runtime_presence_failure_skips_wakeable_tail() {
    outer_activation_resume_required_projection_failure(false).await;
}

#[tokio::test]
async fn outer_activation_resume_status_read_failure_skips_wakeable_tail() {
    outer_activation_resume_required_projection_failure(true).await;
}

async fn shared_activation_root(root: u8, identity: bool) {
    use nexus_store::repos::{AgentRuntimes, Sessions};
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        nexus_store::Store::open(dir.path().join("fixture.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let config = nexus_common::Config::default();
    // All constructors are inert: empty runtime worklists, no native open/launch/bind.
    let state = match root {
        0 => crate::daemon::AppState::wire_with_registry(
            store.clone(),
            &config,
            nexus_agent::AdapterRegistry::new(),
        ),
        1 => crate::daemon::AppState::wire_with_turn_exec(
            store.clone(),
            &config,
            Arc::new(PtyTransport::default()),
        ),
        _ => crate::daemon::AppState::wire_pty_with_gateway_stream(store.clone(), &config, None),
    };
    state.wait_for_runtime_identity_ready().await.unwrap();
    let registered = state
        .identity
        .register(shared_activation_request("before-close"))
        .await
        .unwrap();
    let session = registered.session_id;
    state.presence.materialize_online(&session).await.unwrap();
    state
        .presence
        .restore_online_on_activity(&session)
        .await
        .unwrap();
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
    if identity {
        let error = state
            .identity
            .register(shared_activation_request("after-close"))
            .await
            .expect_err("root Identity must share closed coordinator")
            .to_string();
        assert!(
            error.contains("not admitting activation"),
            "managed rejection cause: {error}"
        );
        // Fresh registration staged the compatibility row before managed activation rejection.
        let staged = Sessions::new(&store)
            .find_by_client_key("default", "after-close")
            .await
            .unwrap()
            .expect("managed rejection retains staged registration");
        assert!(AgentRuntimes::new(&store)
            .find_by_runtime_id(&staged.session_id.0)
            .await
            .unwrap()
            .is_none());
    } else {
        for activity in [false, true] {
            store
                .conn
                .execute(
                    "UPDATE sessions SET presence='offline',last_heartbeat=1 WHERE session_id=?1",
                    libsql::params![session.0.clone()],
                )
                .await
                .unwrap();
            store.identity_conn().execute("UPDATE agent_runtimes SET presence='offline',last_heartbeat=1,stopped_at=9 WHERE runtime_id=?1", libsql::params![session.0.clone()]).await.unwrap();
            let result = if activity {
                state.presence.restore_online_on_activity(&session).await
            } else {
                state.presence.materialize_online(&session).await
            };
            let error = result
                .expect_err("root Presence must share closed coordinator")
                .to_string();
            assert!(
                error.contains("not admitting activation")
                    && error.contains("Session")
                    && error.contains("already"),
                "{error}"
            );
            let row = Sessions::new(&store)
                .find_by_session_id(&session)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.presence.as_deref(), Some("online"));
            assert!(row.last_heartbeat.unwrap() > 1);
            let runtime = AgentRuntimes::new(&store)
                .find_by_runtime_id(&session.0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(runtime.presence.as_deref(), Some("offline"));
            assert_eq!(runtime.last_heartbeat, Some(1));
            assert_eq!(runtime.stopped_at, Some(9));
        }
    }
}

#[tokio::test]
async fn shared_activation_generated_late_failure_retains_coupled_state() {
    use nexus_store::repos::{AgentRuntimes, Agents, Sessions};
    for root in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            nexus_store::Store::open(dir.path().join("fixture.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let config = nexus_common::Config::default();
        let state = match root {
            0 => crate::daemon::AppState::wire_with_registry(
                store.clone(),
                &config,
                nexus_agent::AdapterRegistry::new(),
            ),
            1 => crate::daemon::AppState::wire_with_turn_exec(
                store.clone(),
                &config,
                Arc::new(PtyTransport::default()),
            ),
            _ => {
                crate::daemon::AppState::wire_pty_with_gateway_stream(store.clone(), &config, None)
            }
        };
        state.wait_for_runtime_identity_ready().await.unwrap();
        store.conn.execute_batch("CREATE TRIGGER shared_activation_stamp_fail BEFORE UPDATE OF agent_id ON sessions WHEN OLD.name='late-stamp' BEGIN SELECT RAISE(ABORT,'original late generated stamp failure'); END;").await.unwrap();
        let error = state
            .identity
            .register(shared_activation_request("late-stamp"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("original late generated stamp failure"),
            "{error}"
        );
        let session = Sessions::new(&store)
            .find_by_client_key("default", "late-stamp")
            .await
            .unwrap()
            .expect("Session must survive already-applied runtime activation");
        let runtime = AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.session_id.0)
            .await
            .unwrap()
            .expect("committed generated runtime must survive late stamp failure");
        assert!(runtime.active);
        assert_eq!(runtime.agent_id, format!("a_{}", session.session_id.0));
        assert!(Agents::new(&store)
            .find_by_id(&runtime.agent_id)
            .await
            .unwrap()
            .is_some());
        assert!(
            session.agent_id.is_none(),
            "the rejected stamp is not repaired"
        );
        assert!(
            error.contains("retained"),
            "partial registration disposition: {error}"
        );
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn shared_activation_registry_identity() {
    shared_activation_root(0, true).await;
}
#[tokio::test]
async fn shared_activation_registry_presence() {
    shared_activation_root(0, false).await;
}
#[tokio::test]
async fn shared_activation_turn_exec_identity() {
    shared_activation_root(1, true).await;
}
#[tokio::test]
async fn shared_activation_turn_exec_presence() {
    shared_activation_root(1, false).await;
}
#[tokio::test]
async fn shared_activation_pty_identity() {
    shared_activation_root(2, true).await;
}
#[tokio::test]
async fn shared_activation_pty_presence() {
    shared_activation_root(2, false).await;
}

// Fixture initial/replacement state only: production binding construction derives a hook path
// from HOME, so do not invoke it in these hermetic attachment tests. Actual owner revalidation and
// AppState adoption still run through production code; native binding construction is not tested.
fn seed_managed_claude_owner(
    supervisor: &PtySupervisor,
    session: &SessionId,
) -> Arc<ClaudeTurnCompletion> {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    if let Some(old) = supervisor
        .claude_completions
        .lock()
        .unwrap()
        .insert(session.clone(), owner.clone())
    {
        old.invalidate();
    }
    owner
}

#[tokio::test]
async fn managed_attachment_actual_wakeable_helper_waits_and_cancels_before_publication() {
    // Exercise the actual AppState helper without exposing its private loop/dispatch registry.
    // This observes attachment publication; registry Idle/Paused ordering is a source-level pin.
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = crate::daemon::AppState::wire_with_turn_exec(
        store.clone(),
        &nexus_common::Config::default(),
        Arc::new(PtyTransport::default()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let session = SessionId("s_wakeable_attachment".into());
    for paused in [false, true] {
        let transition = store.lock_presence_transition().await;
        let mut wake = Box::pin(state.make_live_agent_wakeable(&session, "default", paused));
        assert!(futures::poll!(&mut wake).is_pending());
        assert!(!state.presence.registry().is_present(&session));
        drop(wake);
        drop(transition);
        assert!(!state.presence.registry().is_present(&session));
    }
    tokio::time::timeout(
        Duration::from_secs(2),
        state.make_live_agent_wakeable(&session, "default", false),
    )
    .await
    .unwrap();
    assert!(state.presence.registry().is_present(&session));
    state.teardown_owned_transports_for_shutdown().await;
}

#[derive(Debug, Clone, Copy)]
enum ManagedBindingBranch {
    SameSession,
    DeadName,
    FreshName,
}

// On a current-thread executor, the only code running between these Arc counts is the target's
// synchronous poll. Store::lock_presence_transition clones this underlying mutex Arc at entry;
// Arc<Store> clones and repository reads do not. Keeping the guard proves a real queued wait.
async fn witness_combined_presence_wait(
    held: &tokio::sync::OwnedMutexGuard<()>,
    mut target: std::pin::Pin<&mut impl std::future::Future>,
) {
    assert!(matches!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread
    ));
    let mutex = tokio::sync::OwnedMutexGuard::mutex(held);
    tokio::time::timeout(
        Duration::from_secs(2),
        futures::future::poll_fn(|cx| {
            let before = Arc::strong_count(mutex);
            // Prevent Tokio's semaphore budget check from yielding before FIFO enqueue.
            let polled = std::future::Future::poll(
                std::pin::pin!(tokio::task::unconstrained(target.as_mut())),
                cx,
            );
            assert!(
                polled.is_pending(),
                "target settled before entering held presence gate"
            );
            let after = Arc::strong_count(mutex);
            if after == before {
                return std::task::Poll::Pending;
            }
            assert_eq!(
                after,
                before + 1,
                "target must retain exactly one presence-wait Arc"
            );
            std::task::Poll::Ready(())
        }),
    )
    .await
    .expect("target never entered actual presence gate");
}

#[tokio::test(flavor = "current_thread")]
async fn combined_stale_whole_caller_preserves_equal_handle_replacement() {
    use crate::daemon::services::presence::TransportHandle;
    use nexus_store::repos::{AgentRuntimes, Sessions};
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        nexus_store::Store::open(dir.path().join("combined.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = crate::daemon::AppState::wire_with_turn_exec(
        store.clone(),
        &nexus_common::Config::default(),
        Arc::new(PtyTransport::default()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let session = SessionId("s_combined".into());
    state
        .bind_member(
            &session,
            "a_combined",
            Some("combined"),
            "default",
            nexus_contracts::HarnessId::new("other").unwrap(),
            None,
            "key",
            None,
            "pty",
            None,
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET created_at=1,last_heartbeat=1 WHERE session_id='s_combined'",
            (),
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET started_at=1,last_heartbeat=1 WHERE runtime_id='s_combined'",
            (),
        )
        .await
        .unwrap();
    let registry = state.presence.registry();
    registry.attach(&session, TransportHandle::RawStream);
    let before = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap();
    let transition = store.lock_presence_transition().await;
    let mut stale = Box::pin(state.reconcile_stale_presence_once());
    witness_combined_presence_wait(&transition, stale.as_mut()).await;
    // Replacement under the same real admission gate deliberately leaves OLD heartbeat intact.
    registry.attach(&session, TransportHandle::RawStream);
    drop(transition);
    stale.await.unwrap();
    assert!(
        registry.is_present(&session),
        "both stale phases must preserve NEW attachment"
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap(),
        before,
        "runtime-only trailing sweep must not undo compatibility skip"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    state.teardown_owned_transports_for_shutdown().await;
}

async fn combined_actual_bind_race(stale_wins: bool) {
    use nexus_store::repos::{AgentRuntimes, Sessions};
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("bind-race.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let state = crate::daemon::AppState::wire_with_turn_exec(
        store.clone(),
        &nexus_common::Config::default(),
        Arc::new(PtyTransport::default()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let session = SessionId("s_combined_bind".into());
    let bind = || {
        state.bind_member(
            &session,
            "a_combined_bind",
            Some("combined-bind"),
            "default",
            nexus_contracts::HarnessId::new("other").unwrap(),
            None,
            "new-key",
            None,
            "pty",
            None,
        )
    };
    bind().await.unwrap();
    store
        .conn
        .execute("UPDATE sessions SET created_at=1,last_heartbeat=1", ())
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET started_at=1,last_heartbeat=1",
            (),
        )
        .await
        .unwrap();
    if stale_wins {
        let gate = store
            .begin_identity_write_txn("combined_bind_stale_wins")
            .await
            .unwrap();
        let mut stale = Box::pin(state.reconcile_stale_presence_once());
        assert!(futures::poll!(&mut stale).is_pending());
        // Durable first-store commit is an entered handshake, not a timed scheduling guess.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                assert!(futures::poll!(&mut stale).is_pending());
                if Sessions::new(&store)
                    .find_by_session_id(&session)
                    .await
                    .unwrap()
                    .unwrap()
                    .presence
                    .as_deref()
                    == Some("offline")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut new_bind = Box::pin(bind());
        assert!(futures::poll!(&mut new_bind).is_pending());
        drop(stale);
        assert!(
            futures::poll!(&mut new_bind).is_pending(),
            "owned stale settlement must retain presence after caller cancellation"
        );
        gate.commit().await.unwrap();
        new_bind.await.unwrap();
    } else {
        let guard = store.lock_presence_transition().await;
        let mut new_bind = Box::pin(bind());
        witness_combined_presence_wait(&guard, new_bind.as_mut()).await;
        let mut stale = Box::pin(state.reconcile_stale_presence_once());
        witness_combined_presence_wait(&guard, stale.as_mut()).await;
        drop(guard);
        new_bind.await.unwrap();
        let before = AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap();
        let before_session = Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap();
        stale.await.unwrap();
        assert_eq!(
            AgentRuntimes::new(&store)
                .find_by_runtime_id(&session.0)
                .await
                .unwrap(),
            before
        );
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&session)
                .await
                .unwrap(),
            before_session
        );
    }
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(runtime.active);
    assert_eq!(runtime.presence.as_deref(), Some("online"));
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn combined_stale_actual_new_bind_wins_zero_effects() {
    combined_actual_bind_race(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn combined_stale_actual_bind_waits_through_cancelled_owned_settlement() {
    combined_actual_bind_race(true).await;
}

async fn managed_binding_rows(
    store: &nexus_store::Store,
) -> (
    Vec<nexus_store::types::SessionRow>,
    Vec<nexus_store::types::AgentRow>,
    Vec<nexus_store::types::AgentRuntimeRow>,
) {
    use nexus_store::repos::{AgentRuntimes, Agents, Sessions};
    (
        Sessions::new(store).list_all().await.unwrap(),
        Agents::new(store).list(None, true).await.unwrap(),
        AgentRuntimes::new(store)
            .list_for_agent("a_binding", true)
            .await
            .unwrap(),
    )
}

async fn managed_binding_waits_for_presence(branch: ManagedBindingBranch, cancel: bool) {
    use nexus_contracts::Presence;
    use nexus_store::repos::{
        AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
    };

    // Real AppState, disposable store, and an empty inert transport: no native owner, launch,
    // provider metadata, or process-global HOME changes are needed to exercise bind_member.
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        nexus_store::Store::open(dir.path().join("binding.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = crate::daemon::AppState::wire_with_turn_exec(
        store.clone(),
        &nexus_common::Config::default(),
        Arc::new(PtyTransport::default()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let session = SessionId("s_binding".into());
    let fossil = SessionId("s_binding_fossil".into());
    let sessions = Sessions::new(&store);
    if !matches!(branch, ManagedBindingBranch::FreshName) {
        let existing = if matches!(branch, ManagedBindingBranch::DeadName) {
            &fossil
        } else {
            &session
        };
        sessions
            .create(NewSession {
                session_id: existing.clone(),
                name: Some("binding".into()),
                agent: Some("other".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("old-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        // Keep the background stale sweep from racing fixture rows while the waiter is driven.
        sessions.touch_heartbeat(existing).await.unwrap();
        sessions
            .set_presence(existing, Presence::Offline)
            .await
            .unwrap();
        if matches!(branch, ManagedBindingBranch::DeadName) {
            Agents::new(&store)
                .create(NewAgent {
                    agent_id: "a_binding".into(),
                    project: "default".into(),
                    name: Some("binding".into()),
                    default_harness: Some("other".into()),
                    role: None,
                    tier: None,
                    owner: None,
                })
                .await
                .unwrap();
            sessions.set_agent_id(existing, "a_binding").await.unwrap();
            AgentRuntimes::new(&store)
                .create(NewAgentRuntime {
                    runtime_id: fossil.0.clone(),
                    agent_id: "a_binding".into(),
                    harness: "other".into(),
                    cwd: None,
                    transport: None,
                    presence: Some("offline".into()),
                    active: false,
                })
                .await
                .unwrap();
        } else {
            assert!(sessions
                .find_by_session_id(existing)
                .await
                .unwrap()
                .unwrap()
                .agent_id
                .is_none());
        }
    }
    let before = managed_binding_rows(&store).await;
    let bind = || {
        state.bind_member(
            &session,
            "a_binding",
            Some("binding"),
            "default",
            nexus_contracts::HarnessId::new("other").unwrap(),
            None,
            "new-key",
            None,
            "pty",
            None,
        )
    };
    let transition = store.lock_presence_transition().await;
    let mut pending = Box::pin(bind());
    assert!(futures::poll!(&mut pending).is_pending());
    // Drive through any asynchronous store reads: a single Pending poll could precede the bug.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut pending)
            .await
            .is_err()
    );
    assert_eq!(
        managed_binding_rows(&store).await,
        before,
        "{branch:?}: binding changed rows before presence admission"
    );
    assert!(!state.presence.registry().is_present(&session));
    if cancel {
        drop(pending);
        drop(transition);
        tokio::task::yield_now().await;
        let control = store.lock_presence_transition().await;
        assert_eq!(managed_binding_rows(&store).await, before);
        assert!(!state.presence.registry().is_present(&session));
        drop(control);
        // A cancelled waiter must not strand admission for an independent ordinary call.
        tokio::time::timeout(Duration::from_secs(2), bind())
            .await
            .expect("independent binding must complete after cancellation")
            .unwrap();
    } else {
        drop(transition);
        tokio::time::timeout(Duration::from_secs(2), pending)
            .await
            .expect("admitted binding must not recursively acquire presence")
            .unwrap();
    }
    let row = sessions
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.agent_id.as_deref(), Some("a_binding"));
    assert_eq!(row.name.as_deref(), Some("binding"));
    assert_eq!(row.project, "default");
    assert_eq!(row.transport.as_deref(), Some("pty"));
    assert_eq!(row.presence.as_deref(), Some("online"));
    assert!(row.last_heartbeat.is_some());
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(runtime.agent_id, "a_binding");
    assert_eq!(runtime.presence.as_deref(), Some("online"));
    assert!(runtime.active);
    let agents = Agents::new(&store).list(None, true).await.unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0].agent_id, "a_binding");
    assert_eq!(agents[0].name.as_deref(), Some("binding"));
    assert_eq!(sessions.list_all().await.unwrap().len(), 1);
    if matches!(branch, ManagedBindingBranch::DeadName) {
        assert_eq!(agents, before.1, "reuse must retain the stable identity");
        assert!(sessions
            .find_by_session_id(&fossil)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            AgentRuntimes::new(&store)
                .find_by_runtime_id(&fossil.0)
                .await
                .unwrap(),
            before.2.first().cloned(),
            "name reuse must preserve the old inactive runtime fossil"
        );
    }
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn managed_binding_same_session_waits_before_identity_and_runtime_creation() {
    managed_binding_waits_for_presence(ManagedBindingBranch::SameSession, false).await;
}

#[tokio::test]
async fn managed_binding_dead_name_waits_before_rebinding() {
    managed_binding_waits_for_presence(ManagedBindingBranch::DeadName, false).await;
}

#[tokio::test]
async fn managed_binding_fresh_name_waits_before_creation() {
    managed_binding_waits_for_presence(ManagedBindingBranch::FreshName, false).await;
}

#[tokio::test]
async fn managed_binding_cancelled_before_admission_has_no_effects() {
    for branch in [
        ManagedBindingBranch::SameSession,
        ManagedBindingBranch::DeadName,
        ManagedBindingBranch::FreshName,
    ] {
        managed_binding_waits_for_presence(branch, true).await;
    }
}

#[tokio::test]
async fn managed_attachment_actual_adoption_captures_owner_before_presence_wait() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = crate::daemon::AppState::wire_pty(store.clone(), &nexus_common::Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let supervisor = state.pty_supervisor().unwrap();
    let session = SessionId("s_adoption_attachment".into());
    // Even an incorrect late-capture implementation can only read this disposable native path.
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    std::fs::write(&paths.hook_log_path, "").unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("native".into()),
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    let old = seed_managed_claude_owner(supervisor, &session);
    let transition = store.lock_presence_transition().await;
    let mut adoption = Box::pin(state.spawn_claude_native_forwarder_if_needed(&session));
    assert!(futures::poll!(&mut adoption).is_pending());
    assert!(!state.presence.registry().is_present(&session));
    let new = seed_managed_claude_owner(supervisor, &session);
    assert_ne!(old.owner_id(), new.owner_id());
    drop(transition);
    assert!(
        futures::poll!(&mut adoption).is_ready(),
        "obsolete adoption must return before native setup/I/O"
    );
    assert!(
        !state.presence.registry().is_present(&session),
        "late OLD adoption must not claim using NEW's owner"
    );
    assert!(new.is_current());

    let transition = store.lock_presence_transition().await;
    let mut cancelled = Box::pin(state.spawn_claude_native_forwarder_if_needed(&session));
    assert!(futures::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    drop(transition);
    assert!(!state.presence.registry().is_present(&session));
}

#[cfg(unix)]
#[derive(Default)]
struct ClaudeFixtureProcesses {
    raw: Option<Arc<PtySession>>,
    mux: Option<Arc<MuxHarness>>,
}

#[cfg(unix)]
impl Drop for ClaudeFixtureProcesses {
    fn drop(&mut self) {
        if let Some(raw) = &self.raw {
            let _ = raw.kill();
        }
        if let Some(mux) = &self.mux {
            let _ = mux.kill();
        }
    }
}
#[async_trait]
impl EventSink for DiscardClaudeDisplay {
    async fn emit(&self, _: nexus_contracts::WsEvent) {}
}

#[tokio::test]
async fn claude_new_forwarder_claim_survives_late_old_track_and_cleanup() {
    use crate::daemon::claude_native_forwarder::spawn_claude_native_forwarder_with_tool_events;
    use std::io::Write;
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = crate::daemon::AppState::wire_pty(store.clone(), &nexus_common::Config::default());
    let supervisor = state.pty_supervisor().unwrap();
    let wiring = crate::daemon::app::LoopWiring {
        store: store.clone(),
        bell: Bell::new(),
        registry: nexus_dispatch::AgentRegistry::new(),
        events: Arc::new(DiscardClaudeDisplay),
        turn_exec: state.agent.clone(),
        gateway_stream: None,
        drain_limit: 100,
        preview_chars: 100,
        spawned: Default::default(),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        native_forwarders: Default::default(),
        raw_stream_writers: Default::default(),
        presence: state.presence.clone(),
        heartbeat_keeper_shutdown: tokio_util::sync::CancellationToken::new(),
        heartbeat_keeper: Default::default(),
    };
    let session = SessionId(format!("fixture-{}", uuid::Uuid::new_v4()));
    let args = ["--resume".into(), "native".into()];
    let old = supervisor
        .capture_claude_binding(&session, HeadedRuntimeKind::ClaudeNative, &args)
        .unwrap();
    let transition = wiring.store.lock_presence_transition().await;
    assert!(wiring.claim_native_forwarder_for_owner(
        "claude",
        &session,
        old.owner_id(),
        &transition
    ));
    // OLD is parked after the real reservation and before attachment. NEW must replace it.
    let new = supervisor
        .capture_claude_binding(&session, HeadedRuntimeKind::ClaudeNative, &args)
        .unwrap();
    assert!(
        wiring.claim_native_forwarder_for_owner("claude", &session, new.owner_id(), &transition),
        "a stale reserved slot must not strand NEW without an observer"
    );
    drop(transition);
    let dir = temp_test_dir("forwarder-claim");
    let paths = ClaudeNativeBridgePaths::new(&dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    std::fs::write(&paths.hook_log_path, "").unwrap();
    new.attach_hook_source(paths.hook_log_path.clone());
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("native".into()),
            launch_cwd: dir,
            transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    let handle = spawn_claude_native_forwarder_with_tool_events(
        store,
        session.clone(),
        paths.clone(),
        Arc::new(DiscardClaudeDisplay),
        Bell::new(),
        5,
        None,
        Some(new.clone()),
    );
    let live = handle.abort_handle();
    wiring.track_native_forwarder_for_owner("claude", &session, new.owner_id(), handle);
    let obsolete = tokio::spawn(std::future::pending());
    let obsolete_status = obsolete.abort_handle();
    wiring.track_native_forwarder_for_owner("claude", &session, old.owner_id(), obsolete);
    wiring.release_native_forwarder_for_owner("claude", &session, old.owner_id());
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(paths.hook_log_path)
        .unwrap();
    writeln!(file, "{{\"event\":\"UserPromptSubmit\",\"session_id\":\"native\",\"prompt_id\":\"A\",\"prompt\":\"manual\"}}").unwrap();
    new.wait_for_submission_after(0, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(new.has_open_turn());
    assert!(
        !live.is_finished(),
        "OLD cleanup must not abort NEW's native forwarder"
    );
    assert!(
        obsolete_status.is_finished(),
        "late OLD attachment is aborted"
    );
    writeln!(
        file,
        "{{\"event\":\"Stop\",\"session_id\":\"native\",\"prompt_id\":\"A\"}}"
    )
    .unwrap();
    new.wait_after(0, Duration::from_secs(1)).await.unwrap();
    assert!(!new.has_open_turn());
    wiring.release_native_forwarder_for_owner("claude", &session, new.owner_id());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_raw_and_mux_claude_wrappers_require_fresh_native_receipt_and_matching_terminal() {
    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    use std::io::Write;
    for (backend, prompt_ids) in [("raw", true), ("mux", true), ("raw", false), ("mux", false)] {
        let dir = temp_test_dir(backend);
        let session = SessionId(format!("fixture-{}", uuid::Uuid::new_v4()));
        let paths = ClaudeNativeBridgePaths::new(&dir, &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let historical = "{\"event\":\"UserPromptSubmit\",\"session_id\":\"native\",\"prompt_id\":\"historical\",\"prompt\":\"same\"}\n";
        std::fs::write(&paths.hook_log_path, historical).unwrap();
        let completion = Arc::new(ClaudeTurnCompletion::new(
            Some("native".into()),
            Some(paths.hook_log_path.clone()),
        ));
        // Disposable shell simulates an echoing composer (empty -> shows pasted draft -> clears on
        // Enter). It is not Claude or provider proof.
        let script = concat!(
            "stty -echo; ",
            "printf '\\033[2J\\033[H❯ \\n────────────────────\\n'; ",
            "IFS= read -r _; ",
            "printf '\\033[2J\\033[H❯ same\\n────────────────────\\n'; ",
            "IFS= read -r _; ",
            "printf '\\033[2J\\033[H❯ \\n────────────────────\\n'; ",
            "sleep 30",
        );
        let mut processes = ClaudeFixtureProcesses::default();
        let native: Arc<dyn HarnessInput> = if backend == "raw" {
            let mut command = CommandBuilder::new("sh");
            command.args(["-c", script]);
            let pty = Arc::new(
                PtySession::spawn(
                    command,
                    PtySize {
                        rows: 24,
                        cols: 80,
                        pixel_width: 0,
                        pixel_height: 0,
                    },
                )
                .unwrap(),
            );
            let terminal = ScreenModelBackend::wrap(pty.clone());
            processes.raw = Some(pty.clone());
            Arc::new(ClaudeRawPtyInput {
                input: pty,
                terminal,
                completion: completion.clone(),
            })
        } else {
            let mux_home = dir.join("mux-home");
            std::fs::create_dir_all(&mux_home).unwrap();
            let socket_path = nexus_mux::mux_socket_path(&mux_home, &session.0);
            let mut cfg = nexus_mux::MuxHostConfig::new(
                &session.0,
                &mux_home,
                socket_path,
                uuid::Uuid::new_v4().to_string(),
                "sh",
            );
            cfg.args = vec!["-c".into(), script.into()];
            cfg.cwd = Some(dir.clone());
            cfg.cols = 80;
            cfg.rows = 24;
            let mux = Arc::new(MuxHarness::spawn_in_process(cfg).await.unwrap());
            let terminal = ScreenModelBackend::wrap(mux.clone());
            processes.mux = Some(mux.clone());
            Arc::new(ClaudeRawPtyInput {
                input: mux,
                terminal,
                completion: completion.clone(),
            })
        };
        let writer = Arc::new(WrittenHarness {
            input: native,
            written: tokio::sync::Semaphore::new(0),
        });
        let input = Arc::new(ClaudeNativeHarness {
            input: writer.clone(),
            completion: completion.clone(),
        });
        let observer = Arc::new(CountAcceptance::default());
        let mut call = {
            let input = input.clone();
            let observer = observer.clone();
            tokio::spawn(async move { input.send_turn_observed("same", observer).await })
        };
        tokio::time::timeout(Duration::from_secs(15), writer.written.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                claude_session_id: Some("native".into()),
                launch_cwd: dir.clone(),
                transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();
        if let Some(parent) = paths.hook_log_path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let mut hooks = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            hooks,
            "{{\"event\":\"Stop\",\"session_id\":\"native\",\"prompt_id\":\"A\"}}"
        )
        .unwrap();
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(DiscardClaudeDisplay),
            None,
            Some(completion.clone()),
        )
        .await
        .unwrap();
        assert_eq!(
            observer.count.load(Ordering::SeqCst),
            0,
            "{backend}: historical same-text receipt is not this write"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut call)
                .await
                .is_err(),
            "{backend}: terminal-only evidence cannot settle the wrapper"
        );
        let mut submit = serde_json::json!({"event": "UserPromptSubmit", "session_id": "native", "prompt_id": "A", "prompt": "same"});
        let mut stop =
            serde_json::json!({"event": "Stop", "session_id": "native", "prompt_id": "A"});
        if !prompt_ids {
            submit.as_object_mut().unwrap().remove("prompt_id");
            stop.as_object_mut().unwrap().remove("prompt_id");
        }
        writeln!(hooks, "{submit}\n{stop}").unwrap();
        let transcript_row = serde_json::json!({
            "type": "user",
            "sessionId": "native",
            "timestamp": nexus_common::time::format_rfc3339_ns(
                nexus_common::time::now_ns() + 50_000_000,
            ),
            "message": { "role": "user", "content": "same" }
        });
        std::fs::write(
            paths.bridge_dir.join("transcript.jsonl"),
            format!("{transcript_row}\n"),
        )
        .unwrap();
        forward_once_with_observations(
            store,
            session.clone(),
            paths,
            Arc::new(DiscardClaudeDisplay),
            None,
            Some(completion.clone()),
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(1), &mut call)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(observer.count.load(Ordering::SeqCst), 1);
        let transport = PtyTransport::default();
        transport.bind(session.clone(), input);
        let new = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        transport.bind(
            session,
            Arc::new(ClaudeNativeHarness {
                input: writer,
                completion: new.clone(),
            }),
        );
        assert!(!completion.is_current());
        assert!(new.is_current());
        assert_ne!(completion.owner_id(), new.owner_id());
        drop(processes);
    }
}

#[test]
fn merge_claude_trust_adds_cwd_and_preserves_other_state() {
    let existing = serde_json::json!({
        "someTopLevel": 42,
        "projects": { "/home/x": { "hasTrustDialogAccepted": true, "other": 1 } }
    });
    let out = merge_claude_trust(existing, "/home/agent/alpha");
    // Untouched: top-level state + the other project's entry.
    assert_eq!(out["someTopLevel"], 42);
    assert_eq!(out["projects"]["/home/x"]["other"], 1);
    assert_eq!(out["projects"]["/home/x"]["hasTrustDialogAccepted"], true);
    // Added: the new cwd is trusted + onboarded.
    assert_eq!(
        out["projects"]["/home/agent/alpha"]["hasTrustDialogAccepted"],
        true
    );
    assert_eq!(
        out["projects"]["/home/agent/alpha"]["hasCompletedProjectOnboarding"],
        true
    );
}

#[test]
fn claude_user_config_path_honors_custom_config_dir() {
    assert_eq!(
        claude_user_config_path(Some("/tmp/claude-config"), Some("/home/agent")),
        PathBuf::from("/tmp/claude-config/.claude.json")
    );
    assert_eq!(
        claude_user_config_path(None, Some("/home/agent")),
        PathBuf::from("/home/agent/.claude.json")
    );
}

#[test]
fn claude_trust_dirs_include_shared_bus_dir_only_and_never_arbitrary_add_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let shared_bus = dir.path().join("runtime").join("shared").join("claude-bus");
    let external_dir = dir.path().join("external-repo");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&shared_bus).unwrap();
    std::fs::create_dir_all(&external_dir).unwrap();

    let workspace_str = workspace.to_string_lossy().into_owned();
    let shared_str = shared_bus.to_string_lossy().into_owned();
    let external_str = external_dir.to_string_lossy().into_owned();
    let args = vec![
        "--permission-mode".to_string(),
        "bypassPermissions".to_string(),
        "--add-dir".to_string(),
        shared_str.clone(),
        "--add-dir".to_string(),
        external_str.clone(),
    ];

    let trust_dirs = claude_trust_dirs_for_launch(&workspace_str, &args, &shared_bus);
    assert!(trust_dirs.iter().any(|d| d == &workspace_str));
    assert!(trust_dirs.iter().any(|d| d == &shared_str));
    assert!(
        !trust_dirs.iter().any(|d| d == &external_str),
        "arbitrary user --add-dir paths must never be auto-trusted: {trust_dirs:?}"
    );

    let merged = merge_claude_trust_dirs(
        serde_json::json!({
            "someTopLevel": true,
            "projects": { "/existing": { "hasTrustDialogAccepted": true, "keep": 7 } }
        }),
        &trust_dirs.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    assert_eq!(merged["someTopLevel"], true);
    assert_eq!(merged["projects"]["/existing"]["keep"], 7);
    assert_eq!(
        merged["projects"][&workspace_str]["hasTrustDialogAccepted"],
        true
    );
    assert_eq!(
        merged["projects"][&shared_str]["hasTrustDialogAccepted"],
        true
    );
    assert!(merged["projects"].get(&external_str).is_none());
}

#[test]
fn effective_claude_config_dir_honors_account_overrides_and_unsets() {
    assert_eq!(
        effective_claude_config_dir(
            &[("CLAUDE_CONFIG_DIR".to_string(), "/custom/cfg".to_string())],
            &[]
        ),
        Some("/custom/cfg".to_string())
    );
    assert_eq!(
        effective_claude_config_dir(&[], &["CLAUDE_CONFIG_DIR".to_string()]),
        None
    );
}

#[test]
fn pi_headed_standing_instructions_materializes_in_session_dir_and_appends_flag() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path();
    let sid = SessionId("s_pi_headed_instr".into());
    let instr = |text: &str| nexus_contracts::LaunchStandingInstructions {
        text: text.into(),
        role_id: None,
        project_id: None,
        version_tag: Some("v1".into()),
        sha256: Some("abc123".into()),
    };

    // 1. Fresh launch writes inside <state_dir>/pi-sessions/<sid>/standing-instructions.md.
    let path = materialize_pi_standing_instructions(state_dir, &sid, Some(&instr("Pi rule ONE")))
        .unwrap()
        .expect("expected materialized path");
    assert_eq!(
        path,
        state_dir
            .join("pi-sessions")
            .join("s_pi_headed_instr")
            .join("standing-instructions.md")
    );
    assert!(std::fs::read_to_string(&path).unwrap().contains("Pi rule ONE"));

    // Flag appends before `--` and does not duplicate if already present.
    let mut args = vec!["--model".into(), "sonnet".into(), "--".into(), "prompt".into()];
    append_pi_standing_instructions_arg(&mut args, &path);
    assert_eq!(
        args,
        vec![
            "--model",
            "sonnet",
            "--append-system-prompt",
            path.to_str().unwrap(),
            "--",
            "prompt"
        ]
    );
    append_pi_standing_instructions_arg(&mut args, &path);
    assert_eq!(
        args.iter().filter(|a| a.as_str() == "--append-system-prompt").count(),
        1
    );

    // 2. Resume/restart with updated instructions overwrites the file.
    let path2 = materialize_pi_standing_instructions(state_dir, &sid, Some(&instr("Pi rule TWO")))
        .unwrap()
        .expect("expected updated path");
    assert_eq!(path2, path);
    let updated = std::fs::read_to_string(&path).unwrap();
    assert!(updated.contains("Pi rule TWO"));
    assert!(!updated.contains("Pi rule ONE"));

    // 3. Resume/restart with instructions cleared prunes the stale file.
    let cleared = materialize_pi_standing_instructions(state_dir, &sid, None).unwrap();
    assert!(cleared.is_none());
    assert!(!path.exists());
}

#[test]
fn claude_headed_env_re_exports_custom_config_after_tmux_sanitization() {
    let mut env = vec![("NEXUS_PROJECT".to_string(), "matrix".to_string())];
    append_claude_config_env_from(
        &mut env,
        HeadedRuntimeKind::ClaudeNative,
        Some("/tmp/claude-config"),
    );
    assert!(env
        .iter()
        .any(|(key, value)| { key == "CLAUDE_CONFIG_DIR" && value == "/tmp/claude-config" }));

    let mut non_claude = Vec::new();
    append_claude_config_env_from(
        &mut non_claude,
        HeadedRuntimeKind::CodexAppServer,
        Some("/tmp/claude-config"),
    );
    assert!(non_claude.is_empty());
}

#[test]
fn hermes_machine_home_collapses_runtime_profile_to_global_root() {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().join("operator");
    let profile = home.join(".hermes/profiles/nexus-s_agent");
    assert_eq!(
        resolve_machine_hermes_home(None, Some(&profile), Some(&home)).unwrap(),
        home.join(".hermes")
    );

    let custom_root = fixture.path().join("hermes-data");
    let custom_profile = custom_root.join("profiles/nexus-s_agent");
    assert_eq!(
        resolve_machine_hermes_home(None, Some(&custom_profile), Some(&home)).unwrap(),
        custom_root
    );
}

#[test]
fn hermes_machine_home_preserves_explicit_root_and_home_default() {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().join("operator");
    let explicit = fixture.path().join("hermes-data");
    assert_eq!(
        resolve_machine_hermes_home(None, Some(&explicit), Some(&home)).unwrap(),
        explicit
    );
    assert_eq!(
        resolve_machine_hermes_home(None, None, Some(&home)).unwrap(),
        home.join(".hermes")
    );
}

#[test]
fn harness_program_maps_each_tui_binary() {
    let platform = NativeProcessPlatform::current();
    assert_eq!(
        harness_program(&hid("claude")),
        native_harness_program("claude", platform)
    );
    assert_eq!(
        harness_program(&hid("codex")),
        native_harness_program("codex", platform)
    );
    assert_eq!(
        harness_program(&hid("opencode")),
        native_harness_program("opencode", platform)
    );
    assert_eq!(
        harness_program(&hid("hermes")),
        native_harness_program("hermes", platform)
    );
    assert_eq!(harness_program(&hid("pi")), None);
    assert_eq!(harness_program(&hid("other")), None);
}

#[test]
fn headed_harness_profiles_route_runtime_identity() {
    assert_eq!(harness_agent_token(&hid("claude")), "claude");
    assert_eq!(
        headed_runtime_kind(&hid("claude")),
        HeadedRuntimeKind::ClaudeNative
    );
    assert_eq!(harness_agent_token(&hid("codex")), "codex");
    assert_eq!(
        headed_runtime_kind(&hid("codex")),
        HeadedRuntimeKind::CodexAppServer
    );
    assert_eq!(harness_agent_token(&hid("opencode")), "opencode");
    assert_eq!(
        headed_runtime_kind(&hid("opencode")),
        HeadedRuntimeKind::OpenCodePlugin
    );
    assert_eq!(harness_agent_token(&hid("hermes")), "hermes");
    assert_eq!(
        headed_runtime_kind(&hid("hermes")),
        HeadedRuntimeKind::HermesGateway
    );
    assert_eq!(harness_agent_token(&hid("pi")), "pi");
    assert_eq!(headed_runtime_kind(&hid("pi")), HeadedRuntimeKind::Screen);
    assert_eq!(harness_agent_token(&hid("other")), "other");
    assert_eq!(
        headed_runtime_kind(&hid("other")),
        HeadedRuntimeKind::Screen
    );
}

#[test]
fn opencode_binary_preflight_reports_missing_path() {
    let err = resolve_opencode_executable(None, Some(""))
        .expect_err("empty PATH should not resolve opencode");
    assert!(err.contains("OpenCode executable"));
    assert!(err.contains("NEXUS_OPENCODE_BIN"));
}

#[test]
fn opencode_binary_preflight_resolves_path_and_override() {
    let tmp = tempfile::tempdir().unwrap();
    let bin = tmp.path().join(if cfg!(windows) {
        "opencode.exe"
    } else {
        "opencode"
    });
    std::fs::write(&bin, "fixture").unwrap();
    let path_env = tmp.path().to_string_lossy();

    assert_eq!(
        resolve_opencode_executable(None, Some(&path_env)).unwrap(),
        bin.to_string_lossy()
    );
    assert_eq!(
        resolve_opencode_executable(Some("opencode"), Some(&path_env)).unwrap(),
        bin.to_string_lossy()
    );
    assert_eq!(
        resolve_opencode_executable(Some(bin.to_string_lossy().as_ref()), Some("")).unwrap(),
        bin.to_string_lossy()
    );
}

#[cfg(unix)]
#[test]
fn headed_harness_program_resolution_honors_overrides_accepts_absolute_and_uses_launch_cwd() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().join("agent-cwd");
    let rel_bin = cwd.join("local-bin");
    std::fs::create_dir_all(&rel_bin).unwrap();

    let custom_claude = tmp.path().join("custom-claude");
    let custom_hermes = tmp.path().join("custom-hermes");
    let rel_agy = rel_bin.join("agy");
    for bin in [&custom_claude, &custom_hermes, &rel_agy] {
        std::fs::write(bin, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let claude_canon =
        std::fs::canonicalize(&custom_claude).unwrap_or_else(|_| custom_claude.clone());
    let hermes_canon =
        std::fs::canonicalize(&custom_hermes).unwrap_or_else(|_| custom_hermes.clone());
    let agy_canon = std::fs::canonicalize(&rel_agy).unwrap_or_else(|_| rel_agy.clone());

    let _env = crate::cli::ambient::TestEnvGuard::new(&[
        ("NEXUS_CLAUDE_BIN", custom_claude.to_str()),
        ("CLAUDE_CODE_EXECUTABLE", None),
        ("NEXUS_HERMES_BIN", custom_hermes.to_str()),
        ("NEXUS_AGY_BIN", None),
        ("NEXUS_ANTIGRAVITY_BIN", None),
        ("PATH", Some("local-bin")),
    ]);

    assert_eq!(
        resolve_headed_harness_program("claude", "claude", "claude", &cwd).unwrap(),
        claude_canon.to_string_lossy()
    );
    assert_eq!(
        resolve_headed_harness_program("hermes", "hermes", "hermes", &cwd).unwrap(),
        hermes_canon.to_string_lossy()
    );
    assert_eq!(
        resolve_headed_harness_program("agy", "agy", "agy", &cwd).unwrap(),
        agy_canon.to_string_lossy()
    );
    // A resolved absolute executable path returned by a harness is allowed (never blocked by
    // static-string equality against harness.program()).
    assert_eq!(
        resolve_headed_harness_program("agy", "agy", rel_agy.to_str().unwrap(), &cwd).unwrap(),
        agy_canon.to_string_lossy()
    );
    // Relative explicit override fails closed.
    drop(_env);
    let _bad = crate::cli::ambient::TestEnvGuard::new(&[
        ("NEXUS_HERMES_BIN", Some("./custom-hermes")),
        ("PATH", Some("local-bin")),
    ]);
    let err = resolve_headed_harness_program("hermes", "hermes", "hermes", &cwd)
        .expect_err("relative NEXUS_HERMES_BIN must fail closed");
    assert!(
        err.to_string().contains("must be an absolute executable path"),
        "{err}"
    );
}

#[test]
fn opencode_launch_env_reaches_generated_shim_without_ambient_cli() {
    // Other harness fixtures temporarily replace PATH. Hold the shared guard while
    // capturing and executing Node so this test cannot inherit their toolchain.
    let _env = crate::cli::ambient::TestEnvGuard::new(&[]);
    for (opt_outs, expected_skip) in [
        ([false, false], ""),
        ([true, false], "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL"),
        ([false, true], "NEXUS_SKIP_AGENT_HOOK_INSTALL"),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let session = SessionId("s_launch_env".into());
        let files = write_opencode_plugin_files(tmp.path(), &session).unwrap();
        let mut env = opencode_plugin_env(
            &session,
            "a_exact",
            Some("exact"),
            "project",
            "fixture-key",
            "/captured daemon/nexus",
            opt_outs,
        );
        assert_eq!(
            env.iter()
                .find(|(key, _)| key == "NEXUS_CLI")
                .map(|(_, value)| value.as_str()),
            Some("/captured daemon/nexus")
        );
        env.extend([
            (
                "NEXUS_OPENCODE_PLUGIN_PATH".into(),
                files.plugin_path.to_string_lossy().into_owned(),
            ),
            (
                "NEXUS_OPENCODE_HOME".into(),
                tmp.path().join("home").to_string_lossy().into_owned(),
            ),
            ("NEXUS_OPENCODE_BIN".into(), "fixture-native".into()),
        ]);
        let driver = tmp.path().join("launch-env.mjs");
        std::fs::write(&driver, r#"
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
globalThis.capture=(_bin,_args,options)=>{
 const expected=process.argv[3], config=JSON.parse(options.env.OPENCODE_CONFIG_CONTENT);
 for(const key of ['NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL','NEXUS_SKIP_AGENT_HOOK_INSTALL'])
   assert.equal(options.env[key],key===expected?'1':'0','captured opt-out survives launch');
 if(expected) assert.equal(config.mcp?.['nexus-bus'],undefined,'explicit opt-out does not install inline MCP');
 else assert.deepEqual(config.mcp['nexus-bus'].command,['/captured daemon/nexus','mcp','--as','exact','--project','project','--client-key','fixture-key','--agent','opencode']);
 process.exit(0);
};
const source=readFileSync(process.argv[2],'utf8').replace('import { spawn } from "node:child_process";','const spawn=globalThis.capture;');
await import(`data:text/javascript;base64,${Buffer.from(source).toString('base64')}`);
"#).unwrap();
        let args = vec![
            driver.to_string_lossy().into_owned(),
            files.serve_path.to_string_lossy().into_owned(),
            expected_skip.into(),
        ];
        let mut raw = std::process::Command::new("node");
        raw.env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .envs(std::env::vars_os().filter(|(name, _)| {
                cfg!(windows) && name.to_string_lossy().eq_ignore_ascii_case("SystemRoot")
            }))
            .env("NEXUS_CLI", "ambient-wrong")
            .env("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1")
            .env("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1")
            .envs(env.iter().cloned())
            .args(&args);
        let output = raw.output().unwrap();
        assert!(
            output.status.success(),
            "raw: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn codex_appserver_identity_is_runtime_key_backed_for_mcp_and_shell() {
    let session = SessionId("s_codex_runtime".into());
    let bus = codex_appserver_bus_mcp("/usr/bin/nexus", "alpha", "lens", "ck_secret");
    assert_eq!(bus.command, "/usr/bin/nexus");
    assert!(bus
        .args
        .windows(2)
        .any(|w| w[0] == "--client-key" && w[1] == "ck_secret"));
    assert!(bus
        .args
        .windows(2)
        .any(|w| w[0] == "--agent" && w[1] == "codex"));

    assert!(
        !bus.args.iter().any(|arg| arg == "--socket"),
        "store-backed MCP must not carry a daemon socket arg: {:?}",
        bus.args
    );

    let env = codex_appserver_env(
        &session,
        "a_s_codex_runtime",
        Some("alpha"),
        "lens",
        "ck_secret",
        "/opt/nexus/bin/nexus",
    );
    assert!(env
        .iter()
        .any(|(k, v)| k == "NEXUS_SESSION_ID" && v == "s_codex_runtime"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "NEXUS_AGENT_ID" && v == "a_s_codex_runtime"));
    assert!(env.iter().any(|(k, v)| k == "NEXUS_NAME" && v == "alpha"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "NEXUS_CLIENT_KEY" && v == "ck_secret"));
    assert!(env.iter().any(|(k, v)| k == "NEXUS_AGENT" && v == "codex"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "NEXUS_CLI" && v == "/opt/nexus/bin/nexus"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "PATH" && v.starts_with("/opt/nexus/bin")));
}

#[test]
fn nexus_runtime_env_exports_stable_session_id() {
    let env = nexus_runtime_env(
        &SessionId("s_stable_runtime".into()),
        "a_s_stable_runtime",
        None,
        "lens",
        "ck_secret",
        "codex",
    );
    assert!(env
        .iter()
        .any(|(k, v)| k == "NEXUS_SESSION_ID" && v == "s_stable_runtime"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "NEXUS_AGENT_ID" && v == "a_s_stable_runtime"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "NEXUS_CLIENT_KEY" && v == "ck_secret"));
    assert!(env.iter().any(|(k, v)| k == "NEXUS_PROJECT" && v == "lens"));
    assert!(env.iter().any(|(k, v)| k == "NEXUS_AGENT" && v == "codex"));
    assert!(env.iter().any(|(k, v)| k == "NEXUS_TIER" && v.is_empty()));
    assert!(
        env.iter()
            .any(|(k, v)| k == "NEXUS_NAME" && v == "a_s_stable_runtime"),
        "staged launch env falls back NEXUS_NAME to agent_id when name is omitted: {env:?}"
    );
}

#[test]
fn nexus_runtime_env_preserves_only_daemon_ipc_coordinates() {
    let _env = crate::cli::ambient::TestEnvGuard::new(&[
        ("NEXUS_HOME", Some("/tmp/nexus-home")),
        ("NEXUS_DB_URL", Some("http://127.0.0.1:8086")),
        ("NEXUS_DB_AUTH_TOKEN", Some("db-secret")),
        ("NEXUS_STREAM_DB_PATH", Some("/dev/shm/nexus-stream.db")),
        ("NEXUS_NO_AUTOSTART", Some("1")),
        ("TOKIO_WORKER_THREADS", Some("2")),
    ]);
    let env = nexus_runtime_env(
        &SessionId("s_transport".into()),
        "a_s_transport",
        Some("alpha"),
        "matrix",
        "ck_transport",
        "opencode",
    );

    for (key, value) in [
        ("NEXUS_HOME", "/tmp/nexus-home"),
        ("NEXUS_NO_AUTOSTART", "1"),
        ("TOKIO_WORKER_THREADS", "2"),
    ] {
        assert!(
            env.iter()
                .any(|(got_key, got_value)| { got_key == key && got_value == value }),
            "missing {key}={value:?} from headed runtime env"
        );
    }
    for key in [
        "NEXUS_DB_URL",
        "NEXUS_DB_AUTH_TOKEN",
        "NEXUS_STREAM_DB_PATH",
    ] {
        assert!(
            !env.iter().any(|(got_key, _)| got_key == key),
            "legacy direct-store coordinate leaked into headed runtime: {key}"
        );
    }
}

#[test]
fn inherited_nexus_identity_env_keys_include_all_identity_vars() {
    for key in [
        "NEXUS_NAME",
        "NEXUS_CLIENT_KEY",
        "NEXUS_AGENT_ID",
        "NEXUS_SESSION_ID",
        "NEXUS_TIER",
        "CLAUDE_CODE_SESSION_ID",
    ] {
        assert!(
            INHERITED_NEXUS_IDENTITY_ENV_KEYS.contains(&key),
            "{key} must be scrubbed from mux-host child env"
        );
    }
}

#[tokio::test]
async fn claude_native_runtime_writes_session_identity_manifest() {
    let supervisor = PtySupervisor::new();
    let session = SessionId("s_claude_identity".into());
    let state_dir = temp_test_dir("claude-identity");

    let paths = supervisor
        .prepare_claude_native_runtime(
            &session,
            "violet",
            Some("violet"),
            "default",
            "ck_violet",
            "/usr/bin/nexus",
            "/tmp/violet",
            &state_dir,
            None,
        )
        .await
        .unwrap();

    let body = std::fs::read_to_string(paths.identity_path).unwrap();
    assert!(body.contains("NEXUS_BRIDGE_NAME='violet'"));
    assert!(body.contains("NEXUS_BRIDGE_SESSION_ID='s_claude_identity'"));
}

#[tokio::test]
async fn codex_bridge_options_carry_runtime_store() {
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let supervisor = PtySupervisor::with_runtime_store(store.clone());

    let opts = supervisor.codex_bridge_options("a_alpha", "alpha", None, Vec::new(), None, false);

    assert!(opts
        .runtime_store
        .as_ref()
        .is_some_and(|got| Arc::ptr_eq(got, &store)));
    assert!(
        opts.create_thread_if_missing,
        "fresh headed Codex must be injectable before the operator types in the TUI"
    );
}

#[tokio::test]
async fn codex_bridge_options_fail_closed_without_a_decision_broker() {
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let supervisor = PtySupervisor::with_runtime_store(store);

    let opts = supervisor.codex_bridge_options("a_alpha", "alpha", None, Vec::new(), None, false);

    assert!(
        opts.approvals.is_none(),
        "no broker attached: Codex approvals decline fail-closed"
    );
    assert!(
        opts.questions.is_none(),
        "no broker attached: Codex questions stay disabled"
    );
    assert!(
        opts.hook_records.is_none(),
        "no broker attached: Codex hook record port stays absent"
    );
}

#[tokio::test]
async fn codex_bridge_options_carry_the_agent_scoped_decision_port() {
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let supervisor = PtySupervisor::with_runtime_store(store);
    let dir = tempfile::tempdir().unwrap();
    let broker = crate::daemon::hook_decisions::HookDecisionBroker::open(dir.path()).unwrap();
    supervisor.attach_hook_decisions(broker.clone());

    let opts = supervisor.codex_bridge_options("a_alpha", "alpha", None, Vec::new(), None, false);
    let port = opts
        .approvals
        .clone()
        .expect("attached broker reaches the Codex bridge");
    let hook_record_port = opts
        .hook_records
        .clone()
        .expect("attached broker reaches the Codex bridge as HookRecordPort");
    let question_port = opts
        .questions
        .clone()
        .expect("attached broker reaches the Codex bridge as QuestionPort");
    assert_eq!(question_port.agent_id, "a_alpha");

    // Verify the wired HookRecordPort persists directly into the daemon broker's durable journal
    // under the canonical Nexus session_id while preserving Codex threadId provenance.
    let sample_record = nexus_harness_codex::codex_notification_to_hook_record(
        "turn/completed",
        &serde_json::json!({
            "threadId": "th_codex_provenance",
            "turn": { "id": "turn-1", "status": "completed" }
        }),
        "s_alpha",
        "s_alpha",
        "gen-test-1",
        1,
        1_700_000_000_000,
    )
    .expect("turn/completed produces a Codex hook record");
    hook_record_port
        .append_record(sample_record)
        .await
        .expect("broker HookRecordPort persists Codex record");
    let persisted = broker.read_hook_records().expect("read broker hook records");
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].harness, "codex");
    assert_eq!(persisted[0].session_id, "s_alpha");
    assert_eq!(persisted[0].event, "turn/completed");
    assert_eq!(persisted[0].payload["threadId"], "th_codex_provenance");

    let request = nexus_harness_core::PermissionRequestRecord {
        request_id: "req_t473_unit".into(),
        session_id: "s_alpha".into(),
        runtime_id: "s_alpha".into(),
        harness: "codex".into(),
        mode: nexus_harness_core::HarnessMode::AppServer,
        tool_call_id: "item-1".into(),
        tool_title: Some("Run command: ls".into()),
        options: vec![nexus_harness_core::PermissionOptionSpec {
            option_id: "allow_once".into(),
            name: "Allow once".into(),
            kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
        }],
        deadline_ms: Some(50),
        raw_input: None,
    };
    let waiter = tokio::spawn(async move { port.request_permission(request).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let item = loop {
        if let Some(item) = broker.open_pending_for_session("s_alpha").into_iter().next() {
            break item;
        }
        assert!(tokio::time::Instant::now() < deadline, "offer never opened");
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(
        item.agent_id, "a_alpha",
        "offer is attributed to the launching agent"
    );
    assert!(
        waiter.await.unwrap().is_err(),
        "unanswered offer fails closed at its deadline"
    );
}

#[tokio::test]
async fn codex_bridge_options_carry_gateway_tool_observation_sink() {
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let mut rx = publisher.subscribe();
    let supervisor = PtySupervisor::with_runtime_store_and_gateway_stream(store, Some(publisher));

    let opts = supervisor.codex_bridge_options("a_alpha", "alpha", None, Vec::new(), None, false);
    let sink = opts
        .tool_observations
        .as_ref()
        .expect("Codex bridge options should carry a tool observation sink");

    sink.publish_tool_call(
        &SessionId("s_codex_tool".into()),
        ToolCallObservation {
            tool_call_id: Some("cmd1".to_string()),
            tool: "Bash".to_string(),
            phase: nexus_transcript::ToolCallPhase::Pre,
            ok: true,
        },
    );

    let frame = rx.try_recv().expect("gateway stream frame should publish");
    match frame {
        crate::daemon::gateway_stream_socket::GatewayStreamFrame::DeveloperEvent {
            session_id,
            event,
        } => {
            assert_eq!(session_id, "s_codex_tool");
            assert_eq!(event.agent.as_deref(), Some("alpha"));
            assert_eq!(
                event.session_id.as_ref().map(|id| id.0.as_str()),
                Some("s_codex_tool")
            );
            assert_eq!(event.tool.as_deref(), Some("Bash"));
        }
        other => panic!("expected developer.event frame, got {other:?}"),
    }
}

#[tokio::test]
async fn clear_codex_tmux_state_clears_legacy_runtime_state() {
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let supervisor = PtySupervisor::with_runtime_store(store.clone());
    let session = SessionId("s_codex_tmux".into());
    let repo = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store);
    repo.upsert_launch(nexus_harness_codex::storage::CodexRuntimeLaunch {
        runtime_id: session.clone(),
        codex_thread_id: None,
        codex_home: std::path::PathBuf::from("/tmp/codex-home"),
        app_server_sock: std::path::PathBuf::from("/tmp/codex.sock"),
        app_server_pid: None,
        mcp_sidecar_pids_json: None,
        app_server_adopted: true,
    })
    .await
    .unwrap();
    repo.set_tmux(&session, Some("/tmp/tmux.sock"), "nexus-s_codex_tmux")
        .await
        .unwrap();

    supervisor.clear_codex_tmux_state(&session).await.unwrap();

    let state = repo
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert!(state.tmux_socket.is_none());
    assert!(state.tmux_session.is_none());
}

#[tokio::test]
async fn launch_spawns_binds_and_routes_inject_through_the_pty() {
    // The platform's stdin pager echoes PTY input back out as an offline harness stand-in.
    let supervisor = PtySupervisor::new();
    let session = SessionId("s_cat_launch".into());
    let pty = supervisor
        .launch(
            &session,
            echoing_pty_program(),
            "alpha",
            Some("alpha"),
            "default",
            "nexus_ck_cat",
            "/usr/bin/nexus",
            "/tmp",
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

    let mut out = pty.subscribe();

    let batch = NexusBatch {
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
    };
    // The cloned transport is bound to the same PTY, so inject reaches it.
    supervisor
        .transport()
        .inject_turn(&session, &batch)
        .await
        .unwrap();

    let saw_envelope = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut buf = Vec::new();
        while let Ok(c) = out.recv().await {
            buf.extend_from_slice(&c);
            if String::from_utf8_lossy(&buf).contains("nexus-batch") {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    assert!(
        saw_envelope,
        "inject_turn must write the rendered <nexus-batch> into the bound PTY"
    );
}

fn temp_test_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-pty-supervisor-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn launch_stores_raw_runtime_behind_pty_backend_handle() {
    let supervisor = PtySupervisor::new();
    let session = SessionId("s_cat_backend_handle".into());
    supervisor
        .launch(
            &session,
            echoing_pty_program(),
            "alpha",
            Some("alpha"),
            "default",
            "nexus_ck_cat",
            "/usr/bin/nexus",
            "/tmp",
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

    assert_eq!(supervisor.pty_backend_kind(&session), Some("mux"));
    assert!(
        supervisor.pty_output(&session).is_some(),
        "raw PTY backend handle should remain available through the backend map"
    );

    let mut out = supervisor
        .pty_output(&session)
        .expect("raw backend handle should expose output");
    let batch = NexusBatch {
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
    };
    supervisor
        .transport()
        .inject_turn(&session, &batch)
        .await
        .unwrap();

    let saw_envelope = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut buf = Vec::new();
        while let Ok(c) = out.recv().await {
            buf.extend_from_slice(&c);
            if String::from_utf8_lossy(&buf).contains("nexus-batch") {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);

    assert!(saw_envelope, "backend output should expose PTY bytes");
}

#[tokio::test]
async fn raw_pty_bind_publishes_endpoint_manifest_and_kill_removes_it() {
    use crate::daemon::terminal_socket::{
        read_terminal_endpoint_manifest, terminal_endpoint_manifest_path,
    };

    let dir = std::env::temp_dir().join(format!("nexus-manifest-test-{}", std::process::id()));
    let dir_s = dir.display().to_string();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        Some(dir_s.as_str()),
    )]);

    let supervisor = PtySupervisor::new();
    let session = SessionId("s_manifest_cat".into());
    supervisor
        .launch(
            &session,
            echoing_pty_program(),
            "alpha",
            Some("alpha"),
            "default",
            "nexus_ck_manifest",
            "/usr/bin/nexus",
            "/tmp",
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

    let manifest = read_terminal_endpoint_manifest(&session)
        .expect("raw PTY bind must publish an endpoint manifest for local attach tooling");
    let live = supervisor.terminal_endpoint(&session).unwrap();
    assert_eq!(
        manifest.session_id, session,
        "manifest session id must identify the requested runtime"
    );
    assert_eq!(
        live.session_id, session,
        "live endpoint session id must identify the bound runtime"
    );
    assert_eq!(
        manifest.path, live.path,
        "manifest path mirrors the live endpoint"
    );
    assert_eq!(
        manifest.token, live.token,
        "manifest token mirrors the live endpoint"
    );

    supervisor.kill(&session);
    assert!(
        !terminal_endpoint_manifest_path(&session).exists(),
        "kill must remove the endpoint manifest so attach fails loud, not stale"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn terminal_endpoint_manifest_rejects_wrong_session_id() {
    use crate::daemon::terminal_socket::{
        read_terminal_endpoint_manifest, terminal_endpoint_manifest_path,
    };

    let dir = std::env::temp_dir().join(format!("nexus-manifest-mismatch-{}", std::process::id()));
    let dir_s = dir.display().to_string();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        Some(dir_s.as_str()),
    )]);
    let session = SessionId("s_manifest_expected".into());
    let path = terminal_endpoint_manifest_path(&session);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        serde_json::json!({
            "session_id": "s_manifest_other",
            "path": "/tmp/nexus-terminal-wrong.sock",
            "token": "token"
        })
        .to_string(),
    )
    .unwrap();

    assert!(
        read_terminal_endpoint_manifest(&session).is_none(),
        "manifest reader must reject a manifest whose embedded session id does not match"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn launch_exposes_terminal_socket_for_raw_pty_runtime() {
    use crate::daemon::terminal_socket::{
        read_terminal_frame, write_terminal_frame, TerminalFrame,
    };
    use tokio::net::UnixStream;

    let supervisor = PtySupervisor::new();
    let session = SessionId("s_terminal_cat".into());
    supervisor
        .launch(
            &session,
            echoing_pty_program(),
            "alpha",
            Some("alpha"),
            "default",
            "nexus_ck_cat",
            "/usr/bin/nexus",
            "/tmp",
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

    let endpoint = supervisor
        .terminal_endpoint(&session)
        .expect("raw PTY launch should expose terminal endpoint");
    let mut stream = UnixStream::connect(&endpoint.path).await.unwrap();
    write_terminal_frame(&mut stream, TerminalFrame::Auth(endpoint.token.clone()))
        .await
        .unwrap();
    let hello = read_terminal_frame(&mut stream).await.unwrap();
    assert!(
        matches!(hello, TerminalFrame::Hello { ref session_id } if session_id == &session.0),
        "terminal socket must identify the session before raw bytes flow, got {hello:?}"
    );
    write_terminal_frame(
        &mut stream,
        TerminalFrame::Input(b"socket-terminal\n".to_vec()),
    )
    .await
    .unwrap();

    let saw_echo = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if let TerminalFrame::Output(bytes) = read_terminal_frame(&mut stream).await.unwrap() {
                if String::from_utf8_lossy(&bytes).contains("socket-terminal") {
                    return true;
                }
            }
        }
    })
    .await
    .unwrap_or(false);

    assert!(saw_echo, "terminal socket must pump backend output");
    write_terminal_frame(
        &mut stream,
        TerminalFrame::Resize {
            cols: 100,
            rows: 30,
        },
    )
    .await
    .unwrap();
}

#[test]
fn terminal_endpoint_is_absent_without_a_pty_backend() {
    let supervisor = PtySupervisor::new();
    let session = SessionId("s_headless".into());

    assert!(
        supervisor.terminal_endpoint(&session).is_none(),
        "headless/ACP-style sessions must not expose terminal endpoints"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn terminal_socket_rejects_bad_auth_token() {
    use crate::daemon::terminal_socket::{
        read_terminal_frame, write_terminal_frame, TerminalFrame,
    };
    use tokio::net::UnixStream;

    let supervisor = PtySupervisor::new();
    let session = SessionId("s_terminal_auth".into());
    supervisor
        .launch(
            &session,
            "cat",
            "alpha",
            Some("alpha"),
            "default",
            "nexus_ck_cat",
            "/usr/bin/nexus",
            "/tmp",
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

    let endpoint = supervisor
        .terminal_endpoint(&session)
        .expect("raw PTY launch should expose terminal endpoint");
    let mut stream = UnixStream::connect(&endpoint.path).await.unwrap();
    write_terminal_frame(&mut stream, TerminalFrame::Auth("wrong".into()))
        .await
        .unwrap();

    let frame = read_terminal_frame(&mut stream).await.unwrap();
    assert!(
        matches!(frame, TerminalFrame::Error(ref msg) if msg.contains("unauthorized")),
        "bad token should get an unauthorized error frame, got {frame:?}"
    );
}

#[tokio::test]
async fn kill_removes_terminal_socket_endpoint() {
    let supervisor = PtySupervisor::new();
    let session = SessionId("s_terminal_kill".into());
    supervisor
        .launch(
            &session,
            echoing_pty_program(),
            "alpha",
            Some("alpha"),
            "default",
            "nexus_ck_cat",
            "/usr/bin/nexus",
            "/tmp",
            PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

    let endpoint = supervisor
        .terminal_endpoint(&session)
        .expect("raw PTY launch should expose terminal endpoint");
    #[cfg(unix)]
    assert!(endpoint.path.exists());
    #[cfg(windows)]
    assert!(endpoint.path.to_string_lossy().starts_with(r"\\.\pipe\"));
    assert_eq!(supervisor.pty_backend_kind(&session), Some("mux"));

    assert!(supervisor.kill(&session));

    assert!(supervisor.terminal_endpoint(&session).is_none());
    assert_eq!(supervisor.pty_backend_kind(&session), None);
    #[cfg(unix)]
    assert!(
        !endpoint.path.exists(),
        "terminal socket file should be removed when the runtime is killed"
    );
}

/// A validated [`nexus_contracts::HarnessId`] from a literal (panics on invalid — test-only).
fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}

#[tokio::test]
async fn raw_opencode_ready_wait_reports_last_screen_output_when_shim_exits() {
    let dir = temp_test_dir("opencode-crash");
    let mux_home = dir.join("mux-home");
    std::fs::create_dir_all(&mux_home).unwrap();
    let session_id = format!("s_opencode_crash_{}", std::process::id());
    let socket_path = nexus_mux::mux_socket_path(&mux_home, &session_id);
    let (prog, args) = if cfg!(windows) {
        (
            "cmd.exe",
            vec![
                "/D".to_string(),
                "/C".to_string(),
                "echo serve boom: ENOENT& exit 1".to_string(),
            ],
        )
    } else {
        (
            "sh",
            vec![
                "-c".to_string(),
                "echo 'serve boom: ENOENT'; exit 1".to_string(),
            ],
        )
    };
    let mut cfg = nexus_mux::MuxHostConfig::new(
        &session_id,
        &mux_home,
        socket_path,
        uuid::Uuid::new_v4().to_string(),
        prog,
    );
    cfg.args = args;
    cfg.cols = 80;
    cfg.rows = 24;
    let mux = Arc::new(MuxHarness::spawn_in_process(cfg).await.unwrap());
    let screen = ScreenModelBackend::wrap(mux.clone());
    let ready_path = dir.join("ready.json");
    let _ = std::fs::remove_file(&ready_path);

    let err = wait_for_opencode_plugin_ready_raw(
        mux.as_ref(),
        screen.as_ref(),
        &ready_path,
        Duration::from_secs(10),
    )
    .await
    .expect_err("a shim that exits before writing the ready file must fail the launch");

    assert!(
        err.starts_with(
            "mux PTY exited before OpenCode plugin reported ready; last screen output: "
        ),
        "{err}"
    );
    assert!(
        err.contains("serve boom: ENOENT"),
        "the operator-facing error must carry what the shim printed: {err}"
    );
    let _ = mux.kill();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn last_screen_output_is_omitted_when_the_screen_is_blank() {
    assert_eq!(
        with_last_screen_output("raw PTY exited", "  \n \n"),
        "raw PTY exited"
    );
    assert_eq!(
        with_last_screen_output("raw PTY exited", "\n  boom  \n"),
        "raw PTY exited; last screen output: boom"
    );
}

// Actual managed AppState + Agent + coordinator, with an inert metadata-emitting adapter.
// These are root ownership gates, not native executable/decoder evidence.
struct RootModelAdapter {
    carrier: Mutex<Option<nexus_agent::adapter::AdapterModelReporting>>,
    calls: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    park: std::sync::atomic::AtomicBool,
    missing_root: std::sync::atomic::AtomicBool,
}

impl RootModelAdapter {
    fn carrier(&self) -> nexus_agent::adapter::AdapterModelReporting {
        self.carrier
            .lock()
            .unwrap()
            .clone()
            .expect("actual root injects captured reporting")
    }
    fn update() -> nexus_contracts::model_report::NativeModelUpdate {
        use nexus_contracts::model_report::*;
        NativeModelUpdate {
            native_session_id: "root-native".into(),
            field: ModelEvidenceField::Configured,
            value: ModelEvidenceValue::Observed(ModelObservation {
                model_id: "opaque-root-model".into(),
                provider_id: None,
                source: ModelObservationSource::new("root-fixture-config").unwrap(),
                observed_at: 1,
                native_session_id: Some("root-native".into()),
                native_turn_id: None,
                native_message_id: None,
                native_reported_at: None,
            }),
        }
    }
}

#[async_trait]
impl nexus_agent::Adapter for RootModelAdapter {
    async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let carrier = self.carrier.lock().unwrap().clone();
        if let Some(carrier) = carrier {
            if !self.missing_root.load(Ordering::SeqCst) {
                assert!(carrier.sink().bind_native_root("root-native"));
                assert!(carrier.sink().observe(Self::update()));
            }
        }
        self.entered.notify_one();
        if self.park.load(Ordering::SeqCst) {
            self.release.acquire().await.unwrap().forget();
        }
        Ok(())
    }
    async fn resume(&self, _: &str) -> Result<(), nexus_common::NexusError> {
        self.open_session().await
    }
    async fn inject(&self, _: String) -> Result<(), nexus_agent::AdapterInjectError> {
        Ok(())
    }
    async fn stream_updates(
        &self,
    ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_common::NexusError> {
        Ok(vec![])
    }
    async fn acp_session_id(&self) -> Option<String> {
        (!self.missing_root.load(Ordering::SeqCst)).then(|| "root-native".into())
    }
}

struct RootModelFixture {
    state: crate::daemon::AppState,
    native: Arc<RootModelAdapter>,
    session: SessionId,
    _dir: tempfile::TempDir,
}

// This control observes existing pre-prepare libsql traces, before a connection is held.
// Its holds are test-local: no boot readiness export or production scheduling seam is needed.
struct FreshLaunchBootControl {
    start: std::time::Instant,
    sequence: AtomicUsize,
    boot_seen: std::sync::atomic::AtomicBool,
    owner_seen: std::sync::atomic::AtomicBool,
    pass_seen: std::sync::atomic::AtomicBool,
    reached: std::sync::mpsc::Sender<&'static str>,
    release: (Mutex<(bool, bool)>, std::sync::Condvar),
}

impl FreshLaunchBootControl {
    fn note(&self, stage: &'static str) {
        eprintln!(
            "FRESH-LAUNCH-BOOT seq={} elapsed_us={} stage={stage}",
            self.sequence.fetch_add(1, Ordering::AcqRel),
            self.start.elapsed().as_micros()
        );
    }

    fn hold(&self, boot: bool) {
        let seen = if boot {
            &self.boot_seen
        } else {
            &self.owner_seen
        };
        if seen.swap(true, Ordering::AcqRel) {
            return;
        }
        let stage = if boot {
            "boot-initial-presence-held"
        } else {
            "owner-post-claim-projection-held"
        };
        self.note(stage);
        let _ = self.reached.send(stage);
        let release = self.release.0.lock().unwrap();
        let (release, deadline) = self
            .release
            .1
            .wait_timeout_while(release, Duration::from_secs(20), |release| {
                !(if boot { release.0 } else { release.1 })
            })
            .unwrap();
        assert!(
            !deadline.timed_out() || if boot { release.0 } else { release.1 },
            "SETUP: bounded trace hold expired at {stage}"
        );
        self.note(if boot {
            "boot-initial-presence-released"
        } else {
            "owner-projection-released"
        });
    }

    fn release(&self, boot: bool) {
        let mut release = self.release.0.lock().unwrap();
        if boot {
            release.0 = true;
        } else {
            release.1 = true;
        }
        self.release.1.notify_all();
    }
}

struct FreshLaunchBootRelease(Arc<FreshLaunchBootControl>);
impl Drop for FreshLaunchBootRelease {
    fn drop(&mut self) {
        self.0.release(true);
        self.0.release(false);
    }
}

#[derive(Default)]
struct FreshLaunchSqlMessage(Option<String>);
impl tracing::field::Visit for FreshLaunchSqlMessage {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = Some(format!("{value:?}"));
        }
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.0 = Some(value.into());
        }
    }
}

struct FreshLaunchBootSubscriber(Arc<FreshLaunchBootControl>);
impl tracing::Subscriber for FreshLaunchBootSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().starts_with("libsql") && *metadata.level() == tracing::Level::TRACE
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if !self.enabled(event.metadata()) {
            return;
        }
        let mut fields = FreshLaunchSqlMessage::default();
        event.record(&mut fields);
        let Some(message) = fields.0 else {
            return;
        };
        // Match static placeholder SQL only; never print SQL, bound values, or backtraces.
        if !message.starts_with("preparing `") {
            return;
        }
        let boot = message.contains("FROM routing_threads WHERE archived_at IS NULL")
            && !self.0.boot_seen.load(Ordering::Acquire);
        let owner = message.contains("FROM agent_runtimes WHERE runtime_id = ?1")
            && !self.0.owner_seen.load(Ordering::Acquire);
        let pass = message.contains("AND ?1 - COALESCE(last_heartbeat, created_at) > ?2")
            && !self.0.pass_seen.load(Ordering::Acquire);
        if !boot && !owner && !pass {
            return;
        }
        let stack = std::backtrace::Backtrace::force_capture().to_string();
        if boot
            && stack.contains("restore_minimal_thread_routing_once")
            && stack.contains("spawn_boot_respawn")
        {
            self.0.hold(true);
        } else if owner
            // The compiler can render an inherent method with either the type
            // name or an impl qualifier. Require the owner frame and the nested
            // projection, independently of that spelling.
            && stack.lines().any(|frame| {
                frame.contains("model_reporting::") && frame.contains("::run_owner")
            })
            && stack.contains("project_runtime_binding")
        {
            self.0.hold(false);
        } else if pass
            && stack.contains("stale_online_rows")
            && stack.contains("spawn_boot_respawn")
            && !self.0.pass_seen.swap(true, Ordering::AcqRel)
        {
            // Nonblocking, branch-free evidence that the actual boot presume-dead attempt
            // returned. Unlike polling for retirement, this also completes on the fixed path.
            self.0
                .note("boot-presume-dead-pass-completed-at-stale-read");
            let _ = self
                .0
                .reached
                .send("boot-presume-dead-pass-completed-at-stale-read");
        }
    }
}

async fn fresh_launch_boot_stage(
    received: &std::sync::mpsc::Receiver<&'static str>,
    expected: &'static str,
) {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            match received.try_recv() {
                Ok(stage) => {
                    assert_eq!(stage, expected, "SETUP: unexpected ordered stage");
                    break;
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => tokio::task::yield_now().await,
                Err(error) => panic!("SETUP: stage {expected} channel closed: {error}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("SETUP: stage {expected} timed out"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn boot_presume_dead_preserves_fresh_launch_captured_observer() {
    use futures::FutureExt;
    use nexus_agent::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile};
    use nexus_contracts::{ModelEvidenceCapability, ModelObservationSource, ModelReportBackend};
    use nexus_store::repos::{AgentRuntimes, Sessions};
    use std::panic::AssertUnwindSafe;
    const CHILD: &str = "NEXUS_FRESH_LAUNCH_BOOT_CHILD";
    const TEST: &str =
        "daemon::pty_supervisor::tests::boot_presume_dead_preserves_fresh_launch_captured_observer";
    if std::env::var_os(CHILD).is_none() {
        let scratch = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(scratch.path().join("nexus")).unwrap();
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.env_clear()
            .env("HOME", scratch.path())
            .env("NEXUS_HOME", scratch.path().join("nexus"))
            .env("TMPDIR", "/tmp")
            .env("PATH", "/usr/bin:/bin")
            .env(CHILD, "1");
        if let Ok(stack) = std::env::var("RUST_MIN_STACK") {
            cmd.env("RUST_MIN_STACK", stack);
        }
        let mut child = cmd
            .args(["--exact", TEST, "--nocapture"])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("SETUP: isolated test child");
        let start = std::time::Instant::now();
        while child.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(35) {
            tokio::task::yield_now().await;
        }
        let timed_out = child.try_wait().unwrap().is_none();
        if timed_out {
            child.kill().unwrap();
        }
        let output = child.wait_with_output().unwrap();
        eprintln!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!timed_out, "SETUP: isolated child watchdog expired");
        assert!(
            output.status.success(),
            "desired-success regression child: {}",
            output.status
        );
        return;
    }

    let (sender, received) = std::sync::mpsc::channel();
    let control = Arc::new(FreshLaunchBootControl {
        start: std::time::Instant::now(),
        sequence: AtomicUsize::new(1),
        boot_seen: std::sync::atomic::AtomicBool::new(false),
        owner_seen: std::sync::atomic::AtomicBool::new(false),
        pass_seen: std::sync::atomic::AtomicBool::new(false),
        reached: sender,
        release: (Mutex::new((false, false)), std::sync::Condvar::new()),
    });
    let release = FreshLaunchBootRelease(control.clone());
    tracing::subscriber::set_global_default(FreshLaunchBootSubscriber(control.clone())).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let native = Arc::new(RootModelAdapter {
        carrier: Mutex::new(None),
        calls: AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
        park: std::sync::atomic::AtomicBool::new(false),
        missing_root: std::sync::atomic::AtomicBool::new(false),
    });
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let mut registry = nexus_agent::AdapterRegistry::new();
    let n = native.clone();
    let calls = factory_calls.clone();
    registry.register_observed(
        &hid("other"),
        Arc::new(move |ctx| {
            calls.fetch_add(1, Ordering::AcqRel);
            *n.carrier.lock().unwrap() = ctx.model_reporting;
            n.clone()
        }),
        AdapterModelReportingProfile::new(
            ModelReportBackend::new("root-fixture").unwrap(),
            ModelEvidenceCapability::Supported,
            ModelEvidenceCapability::Unsupported,
            ModelEvidenceCapability::Unsupported,
            AcpModelMetadataDialect::ConfigOptions {
                source: ModelObservationSource::new("root-fixture-config").unwrap(),
            },
        )
        .unwrap(),
    );
    let state = crate::daemon::AppState::wire_with_registry(
        Arc::new(daemon.compatibility_store()),
        &nexus_common::Config::default(),
        registry,
    );
    let mut launch = None;
    let proof = AssertUnwindSafe(async {
        tokio::time::timeout(Duration::from_secs(8), state.wait_for_runtime_identity_ready())
            .await.expect("SETUP: ingress readiness deadline").expect("SETUP: ingress readiness");
        control.note("existing-runtime-identity-ingress-ready");
        fresh_launch_boot_stage(&received, "boot-initial-presence-held").await;
        let req = serde_json::from_value(serde_json::json!({
            "kind":"other", "name":"fresh-boot-root", "headless":true,
            "cwd":dir.path().to_str().unwrap(), "project":"default"
        })).unwrap();
        let launched = state.clone();
        launch = Some(tokio::spawn(async move { launched.launch_agent(req, "default", None).await }));
        fresh_launch_boot_stage(&received, "owner-post-claim-projection-held").await;
        let mut rows = state.store.identity_conn().query(
            "SELECT runtime_id FROM agent_runtimes", (),
        ).await.unwrap();
        let runtime: String = rows.next().await.unwrap().expect("SETUP: fresh claimed runtime").get(0).unwrap();
        assert!(rows.next().await.unwrap().is_none(), "SETUP: one original runtime");
        drop(rows);
        let before = AgentRuntimes::new(&state.store).find_by_runtime_id(&runtime).await.unwrap().unwrap();
        let token = before.model_observer_token.as_ref().expect("SETUP: committed observer");
        assert!(!token.is_empty(), "SETUP: nonempty observer");
        assert!(before.active && before.stopped_at.is_none(), "SETUP: active unstopped claim");
        let session = SessionId(runtime.clone());
        assert!(!state.presence.registry().is_present(&session), "SETUP: transport absent before native construction");
        assert_eq!(factory_calls.load(Ordering::Acquire), 0, "SETUP: factory not reached");
        use sha2::{Digest, Sha256};
        let fingerprint = format!("{:x}", Sha256::digest(token.as_bytes()));
        control.note("fresh-runtime-committed-before-native-construction");
        eprintln!("FRESH-LAUNCH-BOOT runtime_id={runtime} agent_id={} observer_sha256={fingerprint} active=true stopped=false transport_present=false factory_calls=0", before.agent_id);
        control.release(true);
        fresh_launch_boot_stage(&received, "boot-presume-dead-pass-completed-at-stale-read").await;
        let after_pass = AgentRuntimes::new(&state.store).find_by_runtime_id(&runtime).await.unwrap().unwrap();
        let presence = Sessions::new(&state.store).find_by_session_id(&session).await.unwrap().unwrap().presence;
        assert!(!state.presence.registry().is_present(&session), "SETUP: owner still held before native open");
        assert_eq!(factory_calls.load(Ordering::Acquire), 0, "SETUP: factory still not reached");
        control.note("same-runtime-after-actual-boot-pass-before-owner-release");
        eprintln!("FRESH-LAUNCH-BOOT runtime_id={runtime} agent_id={} prior_observer_sha256={fingerprint} observer_present={} observer_unchanged={} active={} stopped={} presence={} transport_present=false factory_calls=0", after_pass.agent_id, after_pass.model_observer_token.is_some(), after_pass.model_observer_token == before.model_observer_token, after_pass.active, after_pass.stopped_at.is_some(), presence.as_deref().unwrap_or("none"));
        (before, after_pass, presence)
    }).catch_unwind().await;
    // Release BOTH controls on success, setup assertion failure, or unwind, before cleanup.
    drop(release);
    let mut launch_task_failed = false;
    let original = if let Some(mut task) = launch {
        match tokio::time::timeout(Duration::from_secs(8), &mut task).await {
            Ok(Ok(result)) => Some(result),
            Ok(Err(_)) => {
                launch_task_failed = true;
                None
            }
            Err(_) => {
                task.abort();
                let _ = task.await;
                launch_task_failed = true;
                None
            }
        }
    } else {
        None
    };
    if let Some(Err(error)) = &original {
        control.note("original-launch-returned-error");
        eprintln!("FRESH-LAUNCH-BOOT original_launch_error={}", error.message);
    }
    let final_row = if let Ok((before, _, _)) = &proof {
        AgentRuntimes::new(&state.store)
            .find_by_runtime_id(&before.runtime_id)
            .await
            .unwrap()
    } else {
        None
    };
    let final_factory_calls = factory_calls.load(Ordering::Acquire);
    let final_native_calls = native.calls.load(Ordering::Acquire);
    let teardown = tokio::time::timeout(
        Duration::from_secs(3),
        state.teardown_owned_transports_for_shutdown(),
    )
    .await;
    let drain = tokio::time::timeout(
        Duration::from_secs(3),
        state.drain_model_reporting_for_shutdown(Duration::from_secs(2)),
    )
    .await;
    eprintln!(
        "FRESH-LAUNCH-BOOT cleanup_teardown_completed={} cleanup_model_drain_settled={}",
        teardown.is_ok(),
        matches!(&drain, Ok(Ok(())))
    );
    let (before, after_pass, presence) = match proof {
        Ok(value) => value,
        Err(error) => std::panic::resume_unwind(error),
    };
    assert!(!launch_task_failed, "SETUP: original launch task panicked or exceeded completion deadline; controls released and cleanup attempted");
    let launched = original
        .expect("SETUP: original launch was started")
        .unwrap_or_else(|error| {
            panic!(
                "fresh launch must survive actual boot presume-dead with its captured observer: {}",
                error.message
            )
        });
    assert_eq!(
        launched.session_id.0, before.runtime_id,
        "same original launch, never retry"
    );
    assert!(
        after_pass.active && after_pass.stopped_at.is_none(),
        "boot must preserve the fresh runtime"
    );
    assert!(
        after_pass.model_observer_token == before.model_observer_token,
        "boot must preserve the captured observer"
    );
    assert_ne!(presence.as_deref(), Some("offline"));
    let final_row = final_row.expect("same original row after launch");
    assert!(final_row.active && final_row.stopped_at.is_none());
    assert!(
        final_row.model_observer_token == before.model_observer_token,
        "same captured observer after launch"
    );
    assert_eq!(final_factory_calls, 1);
    assert_eq!(final_native_calls, 1);
    teardown.expect("owned transport teardown must finish, not be abandoned");
    drain
        .expect("model drain deadline")
        .expect("model drain must settle");
}

impl RootModelFixture {
    async fn new(observed: bool) -> Self {
        use nexus_agent::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile};
        use nexus_contracts::{
            ModelEvidenceCapability, ModelObservationSource, ModelReportBackend,
        };
        let dir = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let native = Arc::new(RootModelAdapter {
            carrier: Mutex::new(None),
            calls: AtomicUsize::new(0),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
            park: std::sync::atomic::AtomicBool::new(false),
            missing_root: std::sync::atomic::AtomicBool::new(false),
        });
        let mut registry = nexus_agent::AdapterRegistry::new();
        let n = native.clone();
        let factory: nexus_agent::AdapterFactory = Arc::new(move |ctx| {
            *n.carrier.lock().unwrap() = ctx.model_reporting;
            n.clone()
        });
        if observed {
            registry.register_observed(
                &hid("other"),
                factory,
                AdapterModelReportingProfile::new(
                    ModelReportBackend::new("root-fixture").unwrap(),
                    ModelEvidenceCapability::Supported,
                    ModelEvidenceCapability::Unsupported,
                    ModelEvidenceCapability::Unsupported,
                    AcpModelMetadataDialect::ConfigOptions {
                        source: ModelObservationSource::new("root-fixture-config").unwrap(),
                    },
                )
                .unwrap(),
            );
        } else {
            registry.register(&hid("other"), factory);
        }
        let mut config = nexus_common::Config::default();
        config.revive_on_startup = false;
        let state = crate::daemon::AppState::wire_with_registry(
            store,
            &config,
            registry,
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        let mut req = shared_activation_request("root-model");
        req.cwd = Some(dir.path().to_string_lossy().into_owned());
        let session = state.identity.register(req).await.unwrap().session_id;
        state
            .store
            .conn
            .execute(
                "UPDATE sessions SET harness_session_id = NULL WHERE session_id = ?1",
                libsql::params![session.0.clone()],
            )
            .await
            .unwrap();
        state.presence.materialize_offline(&session).await.unwrap();
        Self {
            state,
            native,
            session,
            _dir: dir,
        }
    }
    async fn row(&self) -> nexus_store::types::SessionRow {
        nexus_store::repos::Sessions::new(&self.state.store)
            .find_by_session_id(&self.session)
            .await
            .unwrap()
            .unwrap()
    }
    async fn runtime(&self) -> nexus_store::types::AgentRuntimeRow {
        nexus_store::repos::AgentRuntimes::new(&self.state.store)
            .find_by_runtime_id(&self.session.0)
            .await
            .unwrap()
            .unwrap()
    }
    async fn drain(&self) {
        self.state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
    }
    async fn opened(&self) {
        tokio::time::timeout(Duration::from_secs(2), self.native.entered.notified())
            .await
            .expect("actual native open entered");
    }
}

// Pre-wire seeds exercise the real boot path, including restored directory rows whose birth
// timestamp is new even though their owned runtime/capsule predates ingress.
#[tokio::test(flavor = "current_thread")]
async fn boot_presume_dead_retires_recent_preboot_and_newly_reconstructed_directory_rows() {
    use futures::FutureExt;
    use nexus_contracts::model_report::{
        ModelEvidenceCapability, ModelEvidenceSlot, ModelReportBackend, RuntimeModelReport,
    };
    use nexus_store::repos::{
        identity_sessions::NewIdentitySession, AgentRuntimes, Agents, IdentitySessions, NewAgent,
        NewAgentRuntime, NewSession, Sessions,
    };
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let recent = nexus_common::now();
    for id in ["preboot", "reconstructed"] {
        let agent = format!("a_{id}");
        let runtime = format!("s_{id}");
        Agents::new(&store)
            .create(NewAgent {
                agent_id: agent.clone(),
                project: "default".into(),
                name: Some(id.into()),
                default_harness: Some("other".into()),
                role: None,
                tier: None,
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: runtime.clone(),
                agent_id: agent.clone(),
                harness: "other".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: runtime.clone(),
                agent_id: agent.clone(),
                project: "default".into(),
                harness: "other".into(),
                mode: "headless".into(),
                backend: None,
                cwd: None,
                native_resume_key: Some(format!("native-{id}")),
                client_key: Some(format!("key-{id}")),
            })
            .await
            .unwrap();
        let unknown = ModelEvidenceSlot::Unknown {
            capability: ModelEvidenceCapability::Supported,
            reason: None,
        };
        assert!(AgentRuntimes::new(&store)
            .claim_model_observer(
                &runtime,
                &agent,
                None,
                "preboot-observer",
                &RuntimeModelReport {
                    backend: ModelReportBackend::new("preboot-fixture").unwrap(),
                    observer_active: false,
                    report_revision: 1,
                    configured: unknown.clone(),
                    turn_selected: unknown.clone(),
                    response_reported: unknown,
                    telemetry: None,
                },
            )
            .await
            .unwrap());
        if id == "preboot" {
            Sessions::new(&store)
                .create(NewSession {
                    session_id: SessionId(runtime.clone()),
                    name: Some(id.into()),
                    agent: Some("other".into()),
                    kind: "agent".into(),
                    role: None,
                    tier: "agent".into(),
                    harness_session_id: None,
                    client_key: Some(format!("key-{id}")),
                    cwd: None,
                    project: "default".into(),
                    transport: None,
                })
                .await
                .unwrap();
            Sessions::new(&store)
                .set_agent_id(&SessionId(runtime.clone()), &agent)
                .await
                .unwrap();
            store
                .conn
                .execute(
                    "UPDATE sessions SET created_at=1,last_heartbeat=?1",
                    [recent],
                )
                .await
                .unwrap();
        }
    }
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET started_at=1,last_heartbeat=?1",
            [recent],
        )
        .await
        .unwrap();
    for runtime in ["s_preboot", "s_reconstructed"] {
        let row = AgentRuntimes::new(&store)
            .find_by_runtime_id(runtime)
            .await
            .unwrap()
            .unwrap();
        assert!(row.active && row.stopped_at.is_none() && row.model_observer_token.is_some());
    }
    assert!(Sessions::new(&store)
        .find_by_session_id(&"s_reconstructed".into())
        .await
        .unwrap()
        .is_none());
    let state = crate::daemon::AppState::wire_with_registry(
        store.clone(),
        &nexus_common::Config::default(),
        nexus_agent::AdapterRegistry::new(),
    );
    let mut events = state.ws.subscribe();
    let proof = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let mut retired = std::collections::HashSet::new();
        tokio::time::timeout(Duration::from_secs(3), async {
            while retired.len() < 2 {
                let notification = events.recv().await.unwrap();
                let event: nexus_contracts::WsEvent =
                    serde_json::from_value(notification.params.unwrap()).unwrap();
                if let nexus_contracts::WsEvent::AgentStatus {
                    session_id,
                    presence: nexus_contracts::Presence::Offline,
                    ..
                } = event
                {
                    assert!(["s_preboot", "s_reconstructed"].contains(&session_id.0.as_str()));
                    assert!(retired.insert(session_id));
                }
            }
        })
        .await
        .expect("actual boot must publish both offline facts despite recent heartbeat/birth");
        for runtime in ["s_preboot", "s_reconstructed"] {
            let row = AgentRuntimes::new(&store)
                .find_by_runtime_id(runtime)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.runtime_id, runtime);
            assert!(!row.active && row.stopped_at.is_some());
            assert_eq!(row.presence.as_deref(), Some("offline"));
            assert!(row.model_observer_token.is_none());
            assert_eq!(
                row.last_heartbeat,
                Some(recent),
                "not a stale-TTL retirement"
            );
            let session = Sessions::new(&store)
                .find_by_session_id(&runtime.into())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(session.presence.as_deref(), Some("offline"));
            if runtime == "s_preboot" {
                assert_eq!(session.created_at, 1);
                assert_eq!(session.last_heartbeat, Some(recent));
                assert!(session.transport.is_none());
            } else {
                assert!(
                    session.created_at >= recent,
                    "restored session birth is this boot, not runtime age"
                );
                assert!(session.last_heartbeat.is_none());
            }
            assert!(!state.presence.registry().is_present(&runtime.into()));
        }
    })
    .catch_unwind()
    .await;
    let teardown = tokio::time::timeout(
        Duration::from_secs(3),
        state.teardown_owned_transports_for_shutdown(),
    )
    .await;
    let drain = tokio::time::timeout(
        Duration::from_secs(3),
        state.drain_model_reporting_for_shutdown(Duration::from_secs(2)),
    )
    .await;
    if let Err(error) = proof {
        std::panic::resume_unwind(error);
    }
    teardown.expect("owned teardown completed");
    drain
        .expect("model drain deadline")
        .expect("model drain completed");
}

#[tokio::test]
async fn root_model_stages_before_native_then_activates_exact_success_and_hot_reuses() {
    let f = RootModelFixture::new(true).await;
    f.native.park.store(true, Ordering::SeqCst);
    let state = f.state.clone();
    let row = f.row().await;
    let task = tokio::spawn(async move { state.ensure_live_row(row).await });
    f.opened().await;
    let carrier = f.native.carrier();
    let staged = f.runtime().await;
    assert!(staged.model_observer_token.is_some());
    let report = staged.model_report.unwrap();
    assert!(!report.observer_active);
    assert!(matches!(
        report.configured,
        nexus_contracts::ModelEvidenceSlot::Unknown { .. }
    ));
    // Under two-stage revive, `task` drops `LifecycleLease` before `open_session()` while
    // retaining the per-runtime spawn slot. A single-polled local `Box::pin` contender would
    // acquire `LifecycleLease` inside `hold_automatic_supervision` and park unpolled across a
    // DB await, deadlocking `task`'s post-open `acquire_revive_gate`. Spawn the contender as a
    // real concurrent task so it finishes pre-spawn checks, drops `LifecycleLease`, and parks
    // deterministically behind `task` on the per-runtime spawn gate.
    let contender_row = f.row().await;
    let contender_agent_id = contender_row.agent_id.clone();
    let contender_state = f.state.clone();
    let contender =
        tokio::spawn(async move { contender_state.ensure_live_row(contender_row).await });
    let waited = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if f.state
                .runtime_revive_gate
                .spawn_slot_holders(contender_agent_id.as_deref(), &f.session)
                >= 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    if waited.is_err() {
        f.native.release.add_permits(1);
        panic!("contender did not reach per-runtime revive spawn gate within 2s");
    }
    assert!(
        !contender.is_finished(),
        "contender must remain queued behind the in-flight native open"
    );
    assert_eq!(
        f.native.calls.load(Ordering::SeqCst),
        1,
        "queued contender must not trigger a second native open"
    );
    assert_eq!(
        f.runtime().await.model_observer_token,
        staged.model_observer_token,
        "queued contender must not disturb the staged observer claim"
    );
    f.native.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("in-flight open completed after native gate release")
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), contender)
        .await
        .expect("queued contender completed after in-flight open published")
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if f.runtime().await.model_report.is_some_and(|r| {
                r.observer_active
                    && matches!(
                        r.configured,
                        nexus_contracts::ModelEvidenceSlot::Observed { .. }
                    )
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("activated native evidence persisted");
    let before = f.runtime().await;
    f.state.ensure_live_row(f.row().await).await.unwrap();
    let after = f.runtime().await;
    assert_eq!(f.native.calls.load(Ordering::SeqCst), 1);
    assert_eq!(before.model_observer_token, after.model_observer_token);
    assert_eq!(before.model_report_revision, after.model_report_revision);
    assert!(carrier.sink().accepts_profile(carrier.profile().identity()));
    f.drain().await;
}

#[tokio::test]
async fn root_model_cancel_native_open_revokes_and_cleans_staged_claim() {
    let f = RootModelFixture::new(true).await;
    f.native.park.store(true, Ordering::SeqCst);
    let state = f.state.clone();
    let row = f.row().await;
    let task = tokio::spawn(async move { state.ensure_live_row(row).await });
    f.opened().await;
    let carrier = f.native.carrier();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(!carrier.sink().observe(RootModelAdapter::update()));
    f.drain().await;
    let row = f.runtime().await;
    assert!(row.model_observer_token.is_none());
    assert!(!row.model_report.unwrap().observer_active);
}

#[tokio::test]
async fn root_model_required_liveness_failure_closes_returned_open_owner() {
    let f = RootModelFixture::new(true).await;
    f.state.store.conn.execute_batch("CREATE TRIGGER root_model_online_fail BEFORE UPDATE OF presence ON sessions WHEN NEW.presence='online' BEGIN SELECT RAISE(ABORT,'root required online failure'); END;").await.unwrap();
    let error = f.state.ensure_live_row(f.row().await).await.unwrap_err();
    assert!(error.message.contains("root required online failure"));
    let carrier = f.native.carrier();
    assert!(!carrier.sink().observe(RootModelAdapter::update()));
    f.drain().await;
    assert!(!f.runtime().await.model_report.unwrap().observer_active);
}

#[tokio::test]
async fn root_model_missing_native_root_rejects_activation_without_guessing() {
    let f = RootModelFixture::new(true).await;
    f.native.missing_root.store(true, Ordering::SeqCst);
    let error = f
        .state
        .ensure_live_row(f.row().await)
        .await
        .expect_err("missing root cannot authorize activation");
    assert!(error.message.contains("native root"));
    let carrier = f.native.carrier();
    assert!(!carrier.sink().bind_native_root("invented"));
    f.drain().await;
    assert!(!f.runtime().await.model_report.unwrap().observer_active);
}

#[tokio::test]
async fn root_model_shutdown_rejects_before_factory_but_legacy_profile_stays_absent() {
    let f = RootModelFixture::new(true).await;
    f.drain().await;
    let mut row = f.row().await;
    let cwd = f._dir.path().join("must-not-create");
    row.cwd = Some(cwd.to_string_lossy().into_owned());
    assert!(f.state.ensure_live_row(row).await.is_err());
    assert!(
        !cwd.exists(),
        "closed admission precedes context filesystem effects"
    );
    assert_eq!(f.native.calls.load(Ordering::SeqCst), 0);
    let legacy = RootModelFixture::new(false).await;
    legacy
        .state
        .ensure_live_row(legacy.row().await)
        .await
        .unwrap();
    assert!(legacy.native.carrier.lock().unwrap().is_none());
    assert!(legacy.runtime().await.model_report.is_none());
    legacy.drain().await;
}

#[tokio::test]
async fn root_model_fresh_launch_uses_same_captured_reporting_path() {
    let f = RootModelFixture::new(true).await;
    let req: nexus_contracts::SpawnRequest = serde_json::from_value(serde_json::json!({
        "kind":"other", "name":"fresh-root-model", "headless":true,
        "cwd":f._dir.path().to_str().unwrap(), "project":"default"
    }))
    .unwrap();
    let response = f.state.launch_agent(req, "default", None).await.unwrap();
    let carrier = f.native.carrier();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let row = nexus_store::repos::AgentRuntimes::new(&f.state.store)
                .find_by_runtime_id(&response.session_id.0)
                .await
                .unwrap()
                .unwrap();
            if row.model_report.is_some_and(|r| r.observer_active) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fresh root activated");
    assert!(carrier.sink().observe(RootModelAdapter::update()));
    f.drain().await;
}

#[tokio::test(flavor = "current_thread")]
async fn root_model_cancel_after_agent_return_before_liveness_closes_outer_owner() {
    let f = RootModelFixture::new(true).await;
    f.native.park.store(true, Ordering::SeqCst);
    let mut pending = Box::pin(f.state.ensure_live_row(f.row().await));
    tokio::select! {
        result = pending.as_mut() => panic!("open settled before native gate: {result:?}"),
        _ = f.opened() => {}
    }
    let carrier = f.native.carrier();
    let held = f.state.store.lock_presence_transition().await;
    f.native.release.add_permits(1);
    // Exact +1 mutex-Arc witness during ONLY the target poll. This path's first new presence
    // acquisition is establish_owned_acp_identity (before publishing the live agent binding).
    witness_combined_presence_wait(&held, pending.as_mut()).await;
    assert_eq!(f.state.agent.is_harness_alive(&f.session), Some(false));
    assert!(carrier.sink().accepts_profile(carrier.profile().identity()));
    drop(pending);
    assert!(!carrier.sink().observe(RootModelAdapter::update()));
    assert_eq!(
        f.state.agent.is_harness_alive(&f.session),
        Some(false),
        "native binding is not published before identity commit"
    );
    drop(held);
    f.drain().await;
    assert!(!f.runtime().await.model_report.unwrap().observer_active);
}

#[tokio::test]
async fn root_model_failed_claim_never_enters_factory_and_retains_original_error() {
    let f = RootModelFixture::new(true).await;
    f.state.store.identity_conn().execute_batch("CREATE TRIGGER root_model_claim_fail BEFORE UPDATE OF model_observer_token ON agent_runtimes WHEN NEW.model_observer_token IS NOT NULL BEGIN SELECT RAISE(ABORT,'root claim cause'); END;").await.unwrap();
    let error = f.state.ensure_live_row(f.row().await).await.unwrap_err();
    assert!(error.message.contains("root claim cause"));
    assert_eq!(f.native.calls.load(Ordering::SeqCst), 0);
    assert!(f.runtime().await.model_observer_token.is_none());
    let error = f
        .state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("root claim cause"));
}

#[tokio::test]
async fn root_model_captured_foreign_session_binding_rejects_before_context_or_claim() {
    let f = RootModelFixture::new(true).await;
    let mut row = f.row().await;
    row.agent_id = Some("a_foreign".into());
    let cwd = f._dir.path().join("foreign-context");
    row.cwd = Some(cwd.to_string_lossy().into_owned());
    let before = f.runtime().await;
    let error = f.state.ensure_live_row(row).await.unwrap_err();
    assert!(error.message.contains("bindings disagree"));
    assert!(!cwd.exists());
    assert_eq!(f.native.calls.load(Ordering::SeqCst), 0);
    let after = f.runtime().await;
    assert_eq!(before.model_report_revision, after.model_report_revision);
    assert_eq!(before.model_observer_token, after.model_observer_token);
    f.drain().await;
}

#[tokio::test]
async fn fault1_prompt_timeout_defers_while_alive_and_fails_when_dead() {
    let short_cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_millis(120),
        paste_commit_timeout: Duration::from_millis(120),
        submit_verify_timeout: Duration::from_millis(120),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(50),
        typing_quiet_window: Duration::from_millis(20),
        restore_empty_timeout: Duration::from_millis(120),
    };
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(10),
        label: "headed raw PTY",
    };

    // 1. Live PTY whose prompt has not rendered yet -> MUST defer pre-entry (zero bytes written)
    //    and surface a waiting notice instead of returning a terminal contract error.
    {
        let alive = LivenessProbeInput { alive: true };
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let terminal = ScreenModelBackend::wrap(Arc::new(EchoingComposerTerminal {
            output: output.clone(),
            writer: Arc::new(EchoingComposerWriter {
                prompt_prefix: ">",
                output: output.clone(),
                writes: writes.clone(),
                echo_paste: true,
                clear_on_enter: true,
            }),
        }));
        output
            .send(b"Antigravity starting up...\r\nLoading workspace...\r\n".to_vec())
            .unwrap();
        while !terminal.contents().contains("Loading workspace") {
            tokio::task::yield_now().await;
        }
        let err = write_headed_raw_prompt_with_config(
            &alive,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "hold while starting",
            false,
            short_cfg,
            None,
        )
        .await
        .expect_err("missing prompt while alive must defer");
        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "live PTY prompt timeout must return pre-entry deferred error, got: {err}"
        );
        assert!(
            writes.lock().unwrap().is_empty(),
            "pre-entry deferral must write zero bytes to PTY"
        );
        assert!(
            terminal
                .waiting_delivery_notice()
                .is_some_and(|n| n.to_ascii_lowercase().contains("waiting")),
            "live PTY prompt timeout must set waiting_delivery_notice"
        );
    }

    // 2. Dead PTY (`is_alive() == false`) -> MUST fail terminally (NOT deferred).
    {
        let dead = LivenessProbeInput { alive: false };
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let terminal = ScreenModelBackend::wrap(Arc::new(EchoingComposerTerminal {
            output: output.clone(),
            writer: Arc::new(EchoingComposerWriter {
                prompt_prefix: ">",
                output,
                writes,
                echo_paste: true,
                clear_on_enter: true,
            }),
        }));
        let err = write_headed_raw_prompt_with_config(
            &dead,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "dead runtime must fail",
            false,
            short_cfg,
            None,
        )
        .await
        .expect_err("dead PTY must fail");
        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_none(),
            "dead PTY must NEVER return pre-entry deferred error: {err}"
        );
        assert!(
            err.to_ascii_lowercase().contains("exited"),
            "dead PTY error should report exit, got: {err}"
        );
    }
}

#[tokio::test]
async fn fault1_signin_screen_fast_exits_with_operator_action_deferred_and_zero_pty_bytes() {
    let long_cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(5),
        paste_commit_timeout: Duration::from_millis(200),
        submit_verify_timeout: Duration::from_millis(200),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(80),
        typing_quiet_window: Duration::from_millis(20),
        restore_empty_timeout: Duration::from_millis(200),
    };
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let alive = LivenessProbeInput { alive: true };

    for (strategy, prefix, screen) in [
        (
            TuiSubmitStrategy::Antigravity,
            ">",
            "Antigravity CLI\r\nPlease sign in to continue\r\nhttps://accounts.google.com/o/oauth2/auth\r\n",
        ),
        (
            TuiSubmitStrategy::Claude,
            "❯",
            "Welcome to Claude Code\r\nSelect login method:\r\n1. Claude account\r\nhttps://claude.ai/oauth/authorize\r\n",
        ),
    ] {
        let profile = HeadedComposerProfile {
            strategy,
            append_trailing_newline: strategy == TuiSubmitStrategy::Claude,
            paste_settle: Duration::from_millis(10),
            label: "headed raw PTY",
        };
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let terminal = ScreenModelBackend::wrap(Arc::new(EchoingComposerTerminal {
            output: output.clone(),
            writer: Arc::new(EchoingComposerWriter {
                prompt_prefix: prefix,
                output: output.clone(),
                writes: writes.clone(),
                echo_paste: true,
                clear_on_enter: true,
            }),
        }));
        output.send(screen.as_bytes().to_vec()).unwrap();
        while !terminal.contents().contains("http") {
            tokio::task::yield_now().await;
        }

        let started = Instant::now();
        let err = write_headed_raw_prompt_with_config(
            &alive,
            terminal.as_ref(),
            completion.as_ref(),
            profile,
            "deliver after signin",
            false,
            long_cfg,
            None,
        )
        .await
        .expect_err("sign-in screen must defer with operator action");
        let elapsed = started.elapsed();

        assert!(
            elapsed < Duration::from_secs(1),
            "{strategy:?}: sign-in screen must fast-exit instead of burning timeout (elapsed={elapsed:?})"
        );
        assert!(
            writes.lock().unwrap().is_empty(),
            "{strategy:?}: sign-in hold must write ZERO bytes to PTY"
        );
        assert_eq!(
            terminal.waiting_delivery_notice().as_deref(),
            Some("operator action required: waiting for setup")
        );
        let reason = nexus_pty::parse_headed_operator_action_deferred(&err)
            .unwrap_or_else(|| panic!("{strategy:?}: expected operator-action deferred error, got: {err}"));
        assert!(
            reason.contains("operator action required"),
            "{strategy:?}: got reason={reason}"
        );
    }
}

#[tokio::test]
async fn agy_empty_live_composer_with_dim_prompt_delivers_with_zero_clear_keys() {
    let cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(2),
        paste_commit_timeout: Duration::from_secs(2),
        submit_verify_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(20),
        submit_retry: Duration::from_millis(200),
        typing_quiet_window: Duration::from_millis(20),
        restore_empty_timeout: Duration::from_millis(200),
    };
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let alive = LivenessProbeInput { alive: true };
    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(10),
        label: "headed raw PTY",
    };

    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let terminal = ScreenModelBackend::wrap(Arc::new(EchoingComposerTerminal {
        output: output.clone(),
        writer: Arc::new(EchoingComposerWriter {
            prompt_prefix: ">",
            output: output.clone(),
            writes: writes.clone(),
            echo_paste: true,
            clear_on_enter: true,
        }),
    }));

    let writer_agent_screen = concat!(
        "\x1b[2J\x1b[H",
        "─────────────────────────────────────────\r\n",
        "> i dont' think the messages for yhou is getting sentg\r\n",
        "─────────────────────────────────────────\r\n",
        "Sign-in update needed ... Run /logout to sign in again.\r\n",
        "\x1b[2m───────────────────────────────────────────────────────────────────────────────\x1b[0m\r\n",
        "\x1b[2m> \x1b[0m\r\n",
    );
    output.send(writer_agent_screen.as_bytes().to_vec()).unwrap();
    while !terminal.contents().contains("Sign-in update needed") {
        tokio::task::yield_now().await;
    }

    write_headed_raw_prompt_with_config(
        &alive,
        terminal.as_ref(),
        completion.as_ref(),
        profile,
        "hello quartz",
        false,
        cfg,
        None,
    )
    .await
    .expect("empty dimmed Antigravity composer must deliver without failing clear");

    let recorded = writes.lock().unwrap();
    assert!(
        !recorded
            .iter()
            .any(|b| matches!(b.as_slice(), [0x01] | [0x0b] | [0x15] | [0x7f])),
        "empty composer must send ZERO clear keys, got writes: {recorded:?}"
    );
    assert!(
        recorded
            .iter()
            .any(|b| { String::from_utf8_lossy(b).contains("hello quartz") }),
        "bus message must be pasted into the composer"
    );
    assert!(
        recorded.iter().any(|b| b == b"\r"),
        "Enter must be sent to submit the bus message"
    );
}

#[tokio::test]
async fn unclearable_draft_retains_agy_message_and_protects_partial_input() {
    struct PartialClearWriter {
        inner: Arc<SimulatedComposerWriter>,
        leave_suffix: bool,
    }
    impl nexus_pty::TerminalWriter for PartialClearWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            if matches!(bytes, [0x01] | [0x0b] | [0x15] | [0x7f]) {
                self.inner.writes.lock().unwrap().push(bytes.to_vec());
                if self.leave_suffix && bytes == [0x0b] {
                    self.inner.set_human_draft("surviving suffix");
                }
                Ok(())
            } else {
                nexus_pty::TerminalWriter::write_bytes(self.inner.as_ref(), bytes)
            }
        }
    }
    struct PartialClearTerminal {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        writer: Arc<PartialClearWriter>,
    }
    impl TerminalBackend for PartialClearTerminal {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.output.subscribe(),
                writer: self.writer.clone(),
            }
        }
        fn resize(&self, _: u16, _: u16) -> Result<(), String> {
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((100, 24))
        }
    }

    let cfg = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(1),
        paste_commit_timeout: Duration::from_secs(1),
        submit_verify_timeout: Duration::from_secs(1),
        poll_interval: Duration::from_millis(10),
        submit_retry: Duration::from_millis(100),
        typing_quiet_window: Duration::from_millis(10),
        restore_empty_timeout: Duration::from_millis(60),
    };
    let completion = ClaudeTurnCompletion::new(Some("native".into()), None);
    let alive = LivenessProbeInput { alive: true };

    for (strategy, prefix) in [
        (TuiSubmitStrategy::Antigravity, ">"),
        (TuiSubmitStrategy::Claude, "❯"),
    ] {
        for native_queue in [false, true] {
            for leave_suffix in [false, true] {
                let original = "original beginning and surviving suffix";
                let (output, _keepalive) = tokio::sync::broadcast::channel(64);
                let inner = Arc::new(SimulatedComposerWriter::new(
                    prefix,
                    output.clone(),
                    original,
                ));
                let writer = Arc::new(PartialClearWriter {
                    inner: inner.clone(),
                    leave_suffix,
                });
                let terminal =
                    ScreenModelBackend::wrap(Arc::new(PartialClearTerminal { output, writer }));
                inner.repaint();
                tokio::time::timeout(Duration::from_secs(1), async {
                    while !terminal.non_dim_contents().contains(original) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();

                let profile = HeadedComposerProfile {
                    strategy,
                    append_trailing_newline: false,
                    paste_settle: Duration::from_millis(5),
                    label: "headed raw PTY",
                };
                let err = write_headed_raw_prompt_with_config(
                    &alive,
                    terminal.as_ref(),
                    &completion,
                    profile,
                    "never paste onto partial draft",
                    native_queue,
                    cfg,
                    None,
                )
                .await
                .expect_err("failed clear must abort before paste");

                if strategy == TuiSubmitStrategy::Antigravity {
                    if leave_suffix {
                        assert!(
                            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
                            "partially changed draft must hold the unpasted message: {err}"
                        );
                        let before_retry = inner.writes.lock().unwrap().len();
                        let retry = write_headed_raw_prompt_with_config(
                            &alive,
                            terminal.as_ref(),
                            &completion,
                            profile,
                            "never paste onto partial draft",
                            native_queue,
                            cfg,
                            None,
                        )
                        .await
                        .expect_err("operator still has a partial draft");
                        assert!(nexus_pty::parse_headed_operator_action_deferred(&retry).is_some());
                        assert_eq!(inner.writes.lock().unwrap().len(), before_retry);
                    } else {
                        assert!(
                            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
                            "intact draft must leave the unpasted message pending for retry: {err}"
                        );
                    }
                } else {
                    assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_none());
                }
                assert!(
                    !inner
                        .writes
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|b| String::from_utf8_lossy(b)
                            .contains("never paste onto partial draft")),
                    "bus payload must NEVER be pasted when clearing failed"
                );
                assert!(
                    inner.submitted.lock().unwrap().is_empty(),
                    "bus payload must NEVER be submitted when clearing failed"
                );
                assert!(
                    terminal.waiting_delivery_notice().is_some(),
                    "failed clear recovery must surface an operator notice"
                );

                if strategy == TuiSubmitStrategy::Antigravity {
                    // If a human clears the suffix, respect that edit. Otherwise simulate
                    // a late clear repaint and restore the original after delivering once.
                    if leave_suffix {
                        terminal.record_human_input();
                    }
                    inner.set_human_draft("");
                    tokio::time::timeout(Duration::from_secs(1), async {
                        while terminal.contents().contains(if leave_suffix {
                            "surviving suffix"
                        } else {
                            original
                        }) {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
                    write_headed_raw_prompt_with_config(
                        &alive,
                        terminal.as_ref(),
                        &completion,
                        profile,
                        "deliver after recovery",
                        native_queue,
                        cfg,
                        None,
                    )
                    .await
                    .expect("held message delivers once the composer is ready");
                    assert_eq!(
                        &*inner.submitted.lock().unwrap(),
                        &["deliver after recovery"]
                    );
                    assert_eq!(
                        inner.current_buffer(),
                        if leave_suffix { "" } else { original }
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn mid_clear_ownership_change_stops_keys_before_bus_paste() {
    for retire in [false, true] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let writer = Arc::new(SimulatedComposerWriter::new(
            ">",
            output.clone(),
            "old draft",
        ));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output,
            writer: writer.clone(),
        }));
        writer.repaint();
        let completion = ClaudeTurnCompletion::new(Some("owner-test".into()), None);
        let profile = HeadedComposerProfile {
            strategy: TuiSubmitStrategy::Antigravity,
            append_trailing_newline: false,
            paste_settle: Duration::from_millis(50),
            label: "test PTY",
        };
        let interrupt = async {
            while !writer
                .writes
                .lock()
                .unwrap()
                .iter()
                .any(|bytes| bytes == &[1])
            {
                tokio::task::yield_now().await;
            }
            if retire {
                completion.invalidate();
            } else {
                terminal.record_human_input();
                writer.set_human_draft("new human edit");
            }
        };
        let attempt = write_headed_raw_prompt_with_config(
            &LivenessProbeInput { alive: true },
            &terminal,
            &completion,
            profile,
            "held message",
            true,
            fast_t24_delivery_config(),
            None,
        );
        let (result, ()) = tokio::time::timeout(Duration::from_secs(4), async {
            tokio::join!(attempt, interrupt)
        })
        .await
        .unwrap();
        assert_eq!(
            writer.writes.lock().unwrap().as_slice(),
            &[vec![1]],
            "retired={retire}"
        );
        assert!(result
            .unwrap_err()
            .starts_with(nexus_pty::HEADED_PRE_ENTRY_DEFERRED_PREFIX));
        assert_eq!(
            writer.current_buffer(),
            if retire {
                "old draft"
            } else {
                "new human edit"
            }
        );
    }
}

#[tokio::test]
async fn changed_input_never_reinserts_an_ambiguous_empty_draft() {
    for human_cleared in [false, true] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let writer = Arc::new(SimulatedComposerWriter::new(
            ">",
            output.clone(),
            "original",
        ));
        let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
            output,
            writer: writer.clone(),
        }));
        let profile = HeadedComposerProfile {
            strategy: TuiSubmitStrategy::Antigravity,
            append_trailing_newline: false,
            paste_settle: Duration::from_millis(5),
            label: "test PTY",
        };
        let state = ClaudeTurnCompletion::new(Some("test".into()), None);
        terminal.retain_interrupted_draft("original", 0);
        writer.repaint();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !terminal.contents().contains("original") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let restore = restore_saved_draft_safely(
            &terminal,
            &state,
            profile,
            "original",
            0,
            0,
            fast_t24_delivery_config(),
        );
        let edit = async {
            if human_cleared {
                writer.set_human_draft("edited");
                terminal.record_human_input();
                writer.set_human_draft("");
            } else {
                terminal.record_human_input(); // Cursor key before the daemon's clear repaints.
                writer.set_human_draft("");
            }
        };
        // Poll restore on the nonempty field first. Input arrives during its repaint wait.
        tokio::join!(biased; restore, edit);
        assert!(
            writer.writes.lock().unwrap().is_empty(),
            "human clear={human_cleared}"
        );
        assert_eq!(terminal.recover_interrupted_draft(None, 1).unwrap(), None);
        assert_eq!(terminal.saved_drafts(), ["original"]);
        assert!(writer.current_buffer().is_empty());

        // A retry can arrive without an immediate restore attempt ever running.
        terminal.retain_interrupted_draft("late original", 1);
        terminal.record_human_input();
        assert_eq!(terminal.recover_interrupted_draft(None, 2).unwrap(), None);
        assert_eq!(terminal.saved_drafts(), ["original", "late original"]);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn operator_reads_retained_drafts_without_writing_to_the_pty() {
    use crate::daemon::terminal_socket::{
        read_terminal_frame, write_terminal_frame, TerminalFrame, TerminalSocketRegistry,
    };
    let (output, _keepalive) = tokio::sync::broadcast::channel(16);
    let writer = Arc::new(SimulatedComposerWriter::new(
        ">",
        output.clone(),
        "new text",
    ));
    let model = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
        output,
        writer: writer.clone(),
    }));
    let session = SessionId(format!("s_saved_drafts_{}", uuid::Uuid::new_v4()));
    let registry = TerminalSocketRegistry::default();
    let endpoint = registry.bind(session.clone(), model.clone()).unwrap();
    let original = "first line\nsecond line";
    model.save_draft_for_operator(original);
    for token in ["bad", endpoint.token.as_str()] {
        let mut client = tokio::net::UnixStream::connect(&endpoint.path)
            .await
            .unwrap();
        write_terminal_frame(&mut client, TerminalFrame::ReadSavedDrafts(token.into()))
            .await
            .unwrap();
        let first = read_terminal_frame(&mut client).await.unwrap();
        if token == "bad" {
            assert!(matches!(first, TerminalFrame::Error(_)));
        } else {
            assert_eq!(
                first,
                TerminalFrame::Hello {
                    session_id: session.0.clone()
                }
            );
            let TerminalFrame::Output(bytes) = read_terminal_frame(&mut client).await.unwrap()
            else {
                panic!("expected drafts")
            };
            assert_eq!(
                serde_json::from_slice::<Vec<String>>(&bytes).unwrap(),
                [original]
            );
        }
    }
    assert!(writer.writes.lock().unwrap().is_empty());
    assert_eq!(model.human_input_snapshot().seq, 0);
    registry.unbind(&session);
}

#[tokio::test]
async fn human_key_after_possible_paste_stops_enter_without_making_message_retryable() {
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let writer = Arc::new(SimulatedComposerWriter::new(">", output.clone(), ""));
    let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
        output,
        writer: writer.clone(),
    }));
    writer.repaint();
    let state = ClaudeTurnCompletion::new(Some("owner-test".into()), None);
    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(40),
        label: "test PTY",
    };
    let attempt = write_headed_raw_prompt_with_config(
        &LivenessProbeInput { alive: true },
        &terminal,
        &state,
        profile,
        "bus payload",
        true,
        fast_t24_delivery_config(),
        None,
    );
    let observe = async {
        while writer.writes.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        terminal.record_human_input();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(attempt, observe)
    })
    .await
    .unwrap();
    let err = result.unwrap_err();
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_none());
    assert!(nexus_pty::parse_headed_operator_action_deferred(&err).is_none());
    assert_eq!(
        *writer.writes.lock().unwrap(),
        [bracketed_paste("bus payload")]
    );
    assert!(writer.submitted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn recheck_owner_after_clear_before_first_payload_byte() {
    struct RetireAtSubmissionSnapshot(std::sync::atomic::AtomicBool, Mutex<()>);
    impl HeadedTurnState for RetireAtSubmissionSnapshot {
        fn raw_write_lane(&self) -> &Mutex<()> {
            &self.1
        }
        fn is_current(&self) -> bool {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn has_open_turn(&self) -> bool {
            false
        }
        fn submission_snapshot(&self) -> u64 {
            self.0.store(false, std::sync::atomic::Ordering::SeqCst);
            0
        }
    }
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let writer = Arc::new(SimulatedComposerWriter::new(
        ">",
        output.clone(),
        "my draft",
    ));
    let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal {
        output,
        writer: writer.clone(),
    }));
    writer.repaint();
    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(5),
        label: "test PTY",
    };
    let err = write_headed_raw_prompt_with_config(
        &LivenessProbeInput { alive: true },
        &terminal,
        &RetireAtSubmissionSnapshot(true.into(), Mutex::new(())),
        profile,
        "held bus payload",
        true,
        fast_t24_delivery_config(),
        None,
    )
    .await
    .unwrap_err();
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_some());
    assert_eq!(*writer.writes.lock().unwrap(), [vec![1], vec![11]]);
    assert_eq!(terminal.saved_drafts(), ["my draft"]);
}

#[tokio::test]
async fn retirement_waits_for_an_admitted_raw_write() {
    let (output, _) = tokio::sync::broadcast::channel(8);
    let writer = Arc::new(SimulatedComposerWriter::new(">", output.clone(), ""));
    let terminal = ScreenModelBackend::wrap(Arc::new(SimulatedComposerTerminal { output, writer }));
    let owner = AntigravityTurnCompletion::default();
    let (started, start) = std::sync::mpsc::channel();
    let (retired, retirement) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let retire_owner = &owner;
        scope.spawn(move || {
            start.recv().unwrap();
            retire_owner.invalidate();
            retired.send(()).unwrap();
        });
        let wrote_while_current = with_raw_composer_owner(&terminal, &owner, 0, || {
            started.send(()).unwrap();
            // Give retirement an opportunity while the terminal writer is still busy.
            let _ = retirement.recv_timeout(Duration::from_millis(100));
            owner.is_current()
        });
        assert_eq!(wrote_while_current, Some(true));
    });
    assert_eq!(with_raw_composer_owner(&terminal, &owner, 0, || ()), None);
}

#[tokio::test]
async fn retired_agy_input_lane_defers_untouched_messages() {
    let owner = Arc::new(AntigravityTurnCompletion::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let harness = AntigravityNativeHarness {
        model_choice: Default::default(),
        completion: owner.clone(),
        input: Arc::new(ClaudeSourceInput(calls.clone())),
        terminal: None,
    };
    let lane = owner.lock_input().await;
    let observer = Arc::new(CountAcceptance::default());
    let mut send = Box::pin(harness.send_turn("queued"));
    let mut observed = Box::pin(harness.send_turn_observed("queued", observer.clone()));
    let mut submit = Box::pin(harness.submit_prompt_observed("queued", observer, false));
    assert!(futures::poll!(&mut send).is_pending());
    assert!(futures::poll!(&mut observed).is_pending());
    assert!(futures::poll!(&mut submit).is_pending());
    owner.invalidate();
    drop(lane);
    for result in [send.await, observed.await, submit.await] {
        assert!(nexus_pty::parse_headed_pre_entry_deferred(&result.unwrap_err()).is_some());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn claude_owned_bus_paste_has_no_recovery_enter_before_thirty_seconds() {
    bus_paste_recovery::no_early_enter(TuiSubmitStrategy::Claude).await;
}

#[tokio::test]
async fn agy_owned_bus_paste_has_no_recovery_enter_before_thirty_seconds() {
    bus_paste_recovery::no_early_enter(TuiSubmitStrategy::Antigravity).await;
}

#[tokio::test]
async fn t65_b1c_background_task_revalidates_active_turn_and_binding_at_final_write_fence() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(16);
    let backend = Arc::new(SubmissionSignalTerminal {
        output,
        writer: Arc::new(SubmissionSignalWriter {
            completion: completion.clone(),
            writes: writes.clone(),
            output: None,
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    let raw = Arc::new(ClaudeRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: terminal.clone(),
        completion: completion.clone(),
    });
    let harness = ClaudeNativeHarness {
        input: raw,
        completion: completion.clone(),
    };

    // 1. Quiet-window barrier: active turn starts, Stop arrives while waiting daemon keys quiet ->
    //    must return Ok(false) (not_sent) and write zero 0x02 bytes.
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "turn-quiet", 1)],
        Some(1),
        true,
    );
    assert!(completion.has_open_turn());
    terminal.quiet_daemon_keys_for(Duration::from_millis(90));
    let mut call = Box::pin(harness.background_active_task());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut call)
            .await
            .is_err(),
        "background_active_task should still be waiting out the daemon-key quiet window"
    );
    completion.observe_hooks(&[native_hook("Stop", "turn-quiet", 2)], Some(2), true);
    assert!(!completion.has_open_turn());
    let outcome = tokio::time::timeout(Duration::from_secs(2), call)
        .await
        .unwrap()
        .unwrap();
    assert!(!outcome, "Stop during quiet wait must report not_sent");
    assert!(
        writes.lock().unwrap().is_empty(),
        "no 0x02 byte may be written after turn ended during quiet wait"
    );

    // 2. Final raw-write-lane barrier: Stop arrives after quiet wait while waiting on raw_write_lane.
    let mut submit_lane = native_hook("UserPromptSubmit", "turn-lane", 3);
    submit_lane.prompt_id = Some("B".into());
    completion.observe_hooks(&[submit_lane], Some(3), true);
    assert!(completion.has_open_turn());
    {
        let _held = completion.raw_write_lane().lock().unwrap();
        let mut stop_lane = native_hook("Stop", "turn-lane", 4);
        stop_lane.prompt_id = Some("B".into());
        completion.observe_hooks(&[stop_lane], Some(4), true);
    }
    assert_eq!(
        fenced_background_task_key(&terminal, completion.as_ref())
            .await
            .unwrap(),
        false
    );
    assert!(writes.lock().unwrap().is_empty());

    // 3. Active & current positive control: writes exact single Ctrl+B (0x02) and returns Ok(true).
    let mut submit_active = native_hook("UserPromptSubmit", "turn-active", 5);
    submit_active.prompt_id = Some("C".into());
    completion.observe_hooks(&[submit_active], Some(5), true);
    assert!(completion.has_open_turn());
    let sent = tokio::time::timeout(Duration::from_secs(2), harness.background_active_task())
        .await
        .unwrap()
        .unwrap();
    assert!(sent);
    assert_eq!(writes.lock().unwrap().as_slice(), &[vec![0x02]]);

    // 4. Replaced-binding negative control during quiet wait: fails with replaced error and no write.
    terminal.quiet_daemon_keys_for(Duration::from_millis(90));
    let mut replaced_call = Box::pin(harness.background_active_task());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut replaced_call)
            .await
            .is_err(),
        "background_active_task should be held in quiet wait before invalidation"
    );
    completion.invalidate();
    let err = tokio::time::timeout(Duration::from_secs(2), replaced_call)
        .await
        .unwrap()
        .unwrap_err();
    assert!(err.contains("replaced"), "unexpected error: {err}");
    assert_eq!(
        writes.lock().unwrap().len(),
        1,
        "replaced binding must never write another 0x02 byte"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t65_b1c_background_task_mux_host_fences_unseen_viewer_input() {
    let dir = tempfile::tempdir().unwrap();
    let capture = dir.path().join("input");
    let session = "s_background_fence";
    let socket = nexus_mux::mux_socket_path(dir.path(), session);
    let token = uuid::Uuid::new_v4().to_string();
    let mut config = nexus_mux::MuxHostConfig::new(session, dir.path(), &socket, &token, "sh");
    config.args = vec![
        "-c".into(),
        "stty -echo -icanon min 1 time 0 && printf READY && exec cat > \"$1\"".into(),
        "capture".into(),
        capture.to_str().unwrap().into(),
    ];
    let (pause, pause_rx) = tokio::sync::watch::channel(false);
    let mux = Arc::new(
        MuxHarness::spawn_in_process_with_pump_pause_for_test(
            config,
            nexus_mux::host::MuxHostTestHooks {
                subscriber_queue_cap: Some(64),
                pause_daemon_writer: None,
                daemon_queue_full_notify: None,
            },
            Some(pause_rx),
        )
        .await
        .unwrap(),
    );
    let _process = ClaudeFixtureProcesses {
        raw: None,
        mux: Some(mux.clone()),
    };
    let terminal = ScreenModelBackend::wrap(mux.clone());
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "turn-active", 1)],
        Some(1),
        true,
    );
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: mux,
            terminal: terminal.clone(),
            completion: completion.clone(),
        }),
        completion,
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !terminal.input_screen_available() || !terminal.contents().contains("READY") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(harness.background_active_task().await.unwrap());
        pause.send_replace(true);
        let (driver, _, _, _events) =
            nexus_mux::MuxClient::connect(&socket, &token, nexus_mux::ClientRole::Driver)
                .await
                .unwrap();
        driver.send_input(b"first".to_vec()).await.unwrap();
        while std::fs::read(&capture).unwrap_or_default() != b"\x02first" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(terminal.human_input_snapshot().mux_viewer_seq, 0);
        assert!(terminal.input_screen_available());

        let err = harness.background_active_task().await.unwrap_err();
        assert_eq!(
            err,
            nexus_pty::PtyError::HumanInputInterrupted {
                expected: 0,
                actual: 1,
            }
            .to_string()
        );
        driver.send_input(b"last".to_vec()).await.unwrap();
        loop {
            let bytes = std::fs::read(&capture).unwrap_or_default();
            if bytes.ends_with(b"last") {
                assert_eq!(
                    bytes, b"\x02firstlast",
                    "no stale Ctrl+B must reach the PTY"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the mux fixture must observe the positive and stale-input controls");
}

struct NoopTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writer: Arc<dyn nexus_pty::TerminalWriter>,
}
impl TerminalBackend for NoopTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }
    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 30))
    }
}

#[tokio::test]
async fn shared_driver_retains_drafts_after_attempted_noop_partial_or_failed_writes() {
    struct NoopClearWriter {
        inner: Arc<SimulatedComposerWriter>,
        partial: bool,
        fail_first: bool,
    }
    impl nexus_pty::TerminalWriter for NoopClearWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.inner.writes.lock().unwrap().push(bytes.to_vec());
            if self.fail_first {
                return Err("write outcome unconfirmed".into());
            }
            if self.partial && bytes == [0x0b] {
                self.inner.set_human_draft("surviving suffix");
            }
            Ok(())
        }
    }
    for (strategy, prefix) in [
        (TuiSubmitStrategy::Antigravity, ">"),
        (TuiSubmitStrategy::Claude, "❯"),
    ] {
        for (partial, fail_first) in [(false, false), (true, false), (false, true)] {
            let original = "original beginning and surviving suffix";
            let (output, _keepalive) = tokio::sync::broadcast::channel(64);
            let inner = Arc::new(SimulatedComposerWriter::new(
                prefix,
                output.clone(),
                original,
            ));
            let writer = Arc::new(NoopClearWriter {
                inner: inner.clone(),
                partial,
                fail_first,
            });
            let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
                output: output.clone(),
                writer,
            }));
            output.send(format!("\x1b[2J\x1b[H────────────────────\r\n{prefix} {original}\r\n────────────────────\r\n\x1b[2;3H").into_bytes()).unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                while !terminal.non_dim_contents().contains(original) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let alive = LivenessProbeInput { alive: true };
            let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
            let result = headed_delivery::deliver_headed_prompt(
                &headed_delivery::DeliveryTarget {
                    input: &alive,
                    terminal: terminal.as_ref(),
                    owner: &owner,
                    strategy,
                    append_trailing_newline: false,
                    label: "shared fixture",
                    yields_to_operator: false,
                },
                "must remain unwritten",
                &headed_delivery::DeliveryEvidence {
                    accepted: &|| false,
                    native_queue: false,
                    receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
                },
                headed_delivery::DeliveryTiming {
                    prompt_ready: Duration::from_secs(1),
                    poll: Duration::from_millis(10),
                    paste_settle: Duration::from_millis(5),
                    restore_empty: Duration::from_millis(60),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
            assert!(
                nexus_pty::parse_headed_pre_entry_deferred(&result).is_some(),
                "{result}"
            );
            if partial {
                assert_eq!(terminal.saved_drafts(), [original]);
                assert_eq!(inner.current_buffer(), "surviving suffix");
            } else {
                assert_eq!(terminal.saved_drafts(), [original],
                    "accepted clear keys may have displaced the draft before an empty repaint arrives");
                assert_eq!(inner.current_buffer(), original);
            }
            let writes = inner.writes.lock().unwrap();
            if fail_first {
                assert_eq!(
                    writes.len(),
                    1,
                    "exercise an entered callback returning Err before any successful write"
                );
            }
            assert!(
                !writes.is_empty(),
                "must exercise clear attempts, not fail before the clear"
            );
            assert!(
                !writes
                    .iter()
                    .any(|bytes| bytes.starts_with(b"\x1b[200~") || bytes == b"\r"),
                "failed clear never pastes or submits"
            );
        }
    }
}

// A successful clear write can mutate the native editor before its output has
// reached the VT mirror. An unchanged mirror is therefore not proof that the
// captured human draft is still in the native buffer.
async fn delayed_empty_repaint_preserves_original(
    strategy: TuiSubmitStrategy,
    prefix: &'static str,
) {
    struct DelayedEmptyWriter {
        inner: Arc<SimulatedComposerWriter>,
        clear_rounds: AtomicUsize,
        first_clear: tokio::sync::Notify,
    }
    impl nexus_pty::TerminalWriter for DelayedEmptyWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            if matches!(bytes, [0x01] | [0x0b] | [0x15] | [0x7f]) {
                self.inner.writes.lock().unwrap().push(bytes.to_vec());
                if bytes != [0x01] {
                    // Native editor accepted the destructive keys. Deliberately
                    // withhold repaint so the mirror still shows the original.
                    self.inner.buffer.lock().unwrap().clear();
                }
                if bytes == [0x7f] && self.clear_rounds.fetch_add(1, Ordering::SeqCst) == 0 {
                    self.first_clear.notify_one();
                }
                Ok(())
            } else {
                nexus_pty::TerminalWriter::write_bytes(self.inner.as_ref(), bytes)
            }
        }
    }

    let original = "original human draft awaiting the delayed empty repaint";
    let pending = "pending bus payload must remain unwritten";
    let (output, _keepalive) = tokio::sync::broadcast::channel(64);
    let inner = Arc::new(SimulatedComposerWriter::new(
        prefix,
        output.clone(),
        original,
    ));
    let writer = Arc::new(DelayedEmptyWriter {
        inner: inner.clone(),
        clear_rounds: AtomicUsize::new(0),
        first_clear: tokio::sync::Notify::new(),
    });
    let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
        output: output.clone(),
        writer: writer.clone(),
    }));
    output.send(format!("\x1b[2J\x1b[H────────────────────\r\n{prefix} {original}\r\n────────────────────\r\n\x1b[2;3H").into_bytes()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !terminal.non_dim_contents().contains(original) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("initial draft rendered");

    let alive = LivenessProbeInput { alive: true };
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let target = headed_delivery::DeliveryTarget {
        input: &alive,
        terminal: terminal.as_ref(),
        owner: &owner,
        strategy,
        append_trailing_newline: false,
        label: "delayed-empty shared fixture",
        yields_to_operator: false,
    };
    let evidence = headed_delivery::DeliveryEvidence {
        accepted: &|| false,
        native_queue: false,
        receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
    };
    let timing = headed_delivery::DeliveryTiming {
        prompt_ready: Duration::from_secs(1),
        poll: Duration::from_millis(10),
        paste_settle: Duration::from_millis(5),
        answer_after: Duration::from_millis(50),
        paste_visible: Duration::from_millis(100),
        restore_empty: Duration::from_secs(5),
        ..Default::default()
    };
    let delayed_repaint = async {
        tokio::time::timeout(Duration::from_secs(10), writer.first_clear.notified())
            .await
            .expect("first clear round must run");
        // Longer than the driver waits for an answer to its clearing keys, and well inside the
        // recovery window.
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(
            writer.clear_rounds.load(Ordering::SeqCst),
            1,
            "no further clearing keys while the first ones are unanswered"
        );
        assert!(
            inner.current_buffer().is_empty(),
            "native clear must have taken effect"
        );
        assert!(
            terminal.non_dim_contents().contains(original),
            "mirror must stay stale through the clear attempt"
        );
        // Do not spin waiting for the mirror to stay empty: `restore_draft` can immediately
        // consume the empty repaint and restore `original` before this task polls again.
        inner.repaint();
    };
    let (result, ()) = tokio::join!(
        headed_delivery::deliver_headed_prompt(&target, pending, &evidence, timing),
        delayed_repaint,
    );
    let error = result.unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(
        inner.current_buffer() == original
            || terminal.saved_drafts().iter().any(|draft| draft == original),
        "accepted destructive clears with a stale mirror must restore or retain the original human draft; native={:?}, saved={:?}",
        inner.current_buffer(), terminal.saved_drafts(),
    );
    assert!(inner.submitted.lock().unwrap().is_empty());
    let writes = inner.writes.lock().unwrap();
    assert!(writes.iter().any(|bytes| bytes == &[0x0b]));
    assert!(
        !writes.iter().any(|bytes| bytes == b"\r"),
        "never send Enter"
    );
    assert!(
        !writes
            .iter()
            .any(|bytes| String::from_utf8_lossy(bytes).contains(pending)),
        "never write the pending payload after failed clear",
    );
}

#[tokio::test]
async fn claude_shared_driver_preserves_draft_after_delayed_empty_repaint() {
    delayed_empty_repaint_preserves_original(TuiSubmitStrategy::Claude, "❯").await;
}

#[tokio::test]
async fn agy_shared_driver_preserves_draft_after_delayed_empty_repaint() {
    delayed_empty_repaint_preserves_original(TuiSubmitStrategy::Antigravity, ">").await;
}

async fn unattempted_clear_keeps_original_without_a_saved_ghost(
    strategy: TuiSubmitStrategy,
    prefix: &'static str,
) {
    struct RetireAtClearFence {
        raw_write_lane: Mutex<()>,
        owner_checks: AtomicUsize,
    }
    impl HeadedTurnState for RetireAtClearFence {
        fn raw_write_lane(&self) -> &Mutex<()> {
            &self.raw_write_lane
        }
        fn is_current(&self) -> bool {
            // The observations in writable_composer and ensure_main_conversation_view
            // succeed; the final ownership check under the raw-write and key fences fails.
            self.owner_checks.fetch_add(1, Ordering::SeqCst) < 2
        }
        fn has_open_turn(&self) -> bool {
            false
        }
        fn submission_snapshot(&self) -> u64 {
            0
        }
    }

    let original = "original readable draft whose clear was never attempted";
    let pending = "pending bus payload must remain unwritten";
    let (output, _keepalive) = tokio::sync::broadcast::channel(64);
    let writer = Arc::new(SimulatedComposerWriter::new(
        prefix,
        output.clone(),
        original,
    ));
    let owner = RetireAtClearFence {
        raw_write_lane: Mutex::new(()),
        owner_checks: AtomicUsize::new(0),
    };
    let backend = Arc::new(NoopTerminal {
        output: output.clone(),
        writer: writer.clone(),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output.send(format!("\x1b[2J\x1b[H────────────────────\r\n{prefix} {original}\r\n────────────────────\r\n\x1b[2;3H").into_bytes()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !terminal.non_dim_contents().contains(original) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("initial draft rendered");
    assert!(writer.writes.lock().unwrap().is_empty());

    let error = headed_delivery::deliver_headed_prompt(
        &headed_delivery::DeliveryTarget {
            input: &LivenessProbeInput { alive: true },
            terminal: terminal.as_ref(),
            owner: &owner,
            strategy,
            append_trailing_newline: false,
            label: "unattempted-clear shared fixture",
            yields_to_operator: false,
        },
        pending,
        &headed_delivery::DeliveryEvidence {
            accepted: &|| false,
            native_queue: false,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
        },
        headed_delivery::DeliveryTiming {
            prompt_ready: Duration::from_secs(1),
            poll: Duration::from_millis(10),
            paste_settle: Duration::from_millis(5),
            restore_empty: Duration::from_millis(60),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(
        error.contains("could not clear the composer draft"),
        "must reach clear ownership fence: {error}"
    );
    assert_eq!(owner.owner_checks.load(Ordering::SeqCst), 4);
    assert_eq!(writer.current_buffer(), original);
    assert!(terminal.non_dim_contents().contains(original));
    assert!(
        terminal.saved_drafts().is_empty(),
        "an unattempted clear must not create a saved ghost"
    );
    assert!(
        writer.writes.lock().unwrap().is_empty(),
        "no clear, draft paste, pending payload or Enter callback may run"
    );
    assert!(writer.submitted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn claude_unattempted_clear_keeps_original_without_a_saved_ghost() {
    unattempted_clear_keeps_original_without_a_saved_ghost(TuiSubmitStrategy::Claude, "❯")
        .await;
}

#[tokio::test]
async fn agy_unattempted_clear_keeps_original_without_a_saved_ghost() {
    unattempted_clear_keeps_original_without_a_saved_ghost(
        TuiSubmitStrategy::Antigravity,
        ">",
    )
    .await;
}

#[tokio::test]
async fn agy_footer_variants_submit_once_without_clear_loop() {
    use std::sync::atomic::AtomicBool;

    struct AgyVariantWriter {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        extra_tray_and_footer: String,
        buffer: Mutex<String>,
        writes: Mutex<Vec<Vec<u8>>>,
        submitted: Mutex<Vec<String>>,
        accepted: Arc<AtomicBool>,
    }

    impl AgyVariantWriter {
        fn repaint(&self) {
            let hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
            let muted = "\x1b[0;38;2;154;160;166m";
            let caret = "\x1b[0;38;2;138;180;248m>";
            let border = "\x1b[0;38;2;60;64;67m";
            let rule = format!("{border}{}\x1b[m", "─".repeat(120));
            let buf = self.buffer.lock().unwrap().clone();
            let composer_body = if buf.is_empty() {
                format!("{caret}\x1b[m {muted}{hint}\x1b[m")
            } else {
                format!("{caret}\x1b[m {buf}")
            };
            let frame = format!(
                "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{composer_body}\r\n{rule}\r\n{}\x1b[3;3H",
                self.extra_tray_and_footer
            );
            let _ = self.output.send(frame.into_bytes());
        }
    }

    impl nexus_pty::TerminalWriter for AgyVariantWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
                self.buffer.lock().unwrap().push_str(&inner);
                self.repaint();
            } else if bytes == b"\r" {
                let sent = std::mem::take(&mut *self.buffer.lock().unwrap());
                self.submitted.lock().unwrap().push(sent);
                self.accepted.store(true, Ordering::SeqCst);
                self.repaint();
            }
            Ok(())
        }
    }

    let muted = "\x1b[0;38;2;154;160;166m";
    let border = "\x1b[0;38;2;60;64;67m";
    let rule = format!("{border}{}\x1b[m", "─".repeat(120));
    let running_tray_footer = format!(
        "  ● [15:38:27] flock -x /tmp/work.lock cargo test ... running\r\n{rule}\r\n{muted}? for shortcuts   auto · Gemini 4 Neon · high   1 task(s) · /tasks\x1b[m"
    );
    let esc_to_cancel_footer =
        format!("{muted}esc to cancel   auto · Gemini 4 Neon · high\x1b[m");
    let running_tray_esc_footer = format!(
        "  ● [15:38:27] flock -x /tmp/work.lock cargo test ... running\r\n{rule}\r\n{muted}esc to cancel   auto · Gemini 4 Neon · high   1 task(s)\x1b[m"
    );

    for (variant, extra_tray_and_footer) in [
        ("running-task-tray-with-shortcuts", running_tray_footer),
        ("esc-to-cancel-footer", esc_to_cancel_footer),
        ("running-task-tray-with-esc-to-cancel", running_tray_esc_footer),
    ] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let accepted = Arc::new(AtomicBool::new(false));
        let writer = Arc::new(AgyVariantWriter {
            output: output.clone(),
            extra_tray_and_footer,
            buffer: Mutex::new(String::new()),
            writes: Mutex::new(Vec::new()),
            submitted: Mutex::new(Vec::new()),
            accepted: accepted.clone(),
        });
        let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !terminal.contents().contains("Auto mode:") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("initial agy variant frame rendered");

        let alive = LivenessProbeInput { alive: true };
        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let payload = "deliver once across agy footer variants";
        let accepted_probe = accepted.clone();
        let result = headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: &alive,
                terminal: terminal.as_ref(),
                owner: &owner,
                strategy: TuiSubmitStrategy::Antigravity,
                append_trailing_newline: false,
                label: "t649 agy footer variant fixture",
                yields_to_operator: false,
            },
            payload,
            &headed_delivery::DeliveryEvidence {
                accepted: &|| accepted_probe.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
            },
            headed_delivery::DeliveryTiming {
                prompt_ready: Duration::from_secs(1),
                poll: Duration::from_millis(10),
                paste_settle: Duration::from_millis(5),
                restore_empty: Duration::from_millis(60),
                ..Default::default()
            },
        )
        .await;

        assert!(
            matches!(result, Ok(headed_delivery::Delivered::Accepted)),
            "variant={variant} must deliver on first call: {result:?}"
        );
        assert_eq!(
            writer.submitted.lock().unwrap().as_slice(),
            [payload],
            "variant={variant} must submit exactly once"
        );
        let writes = writer.writes.lock().unwrap();
        assert_eq!(
            writes
                .iter()
                .filter(|bytes| bytes.as_slice() == nexus_pty::bracketed_paste(payload).as_slice())
                .count(),
            1,
            "variant={variant} must write bracketed paste once: {writes:?}"
        );
        assert_eq!(
            writes
                .iter()
                .filter(|bytes| bytes.as_slice() == b"\r")
                .count(),
            1,
            "variant={variant} must press Enter once: {writes:?}"
        );
        assert!(
            !writes
                .iter()
                .any(|bytes| matches!(bytes.as_slice(), [0x01] | [0x0b] | [0x15] | [0x7f])),
            "variant={variant} must send ZERO composer-clear keys: {writes:?}"
        );
    }
}

#[tokio::test]
async fn agy_unmasked_mode_hint_never_captured_or_restored_after_delivery() {
    use std::sync::atomic::AtomicBool;

    struct AgyHintWriter {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        hint_markup: String,
        footer: String,
        buffer: Mutex<String>,
        writes: Mutex<Vec<Vec<u8>>>,
        submitted: Mutex<Vec<String>>,
        accepted: Arc<AtomicBool>,
    }

    impl AgyHintWriter {
        fn repaint(&self) {
            let caret = "\x1b[0;38;2;138;180;248m>";
            let border = "\x1b[0;38;2;60;64;67m";
            let rule = format!("{border}{}\x1b[m", "─".repeat(80));
            let buf = self.buffer.lock().unwrap().clone();
            let composer_body = if buf.is_empty() {
                format!("{caret}\x1b[m {}", self.hint_markup)
            } else {
                format!("{caret}\x1b[m {buf}")
            };
            let frame = format!(
                "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{composer_body}\r\n{rule}\r\n{}\x1b[3;3H",
                self.footer
            );
            let _ = self.output.send(frame.into_bytes());
        }
    }

    impl nexus_pty::TerminalWriter for AgyHintWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
                self.buffer.lock().unwrap().push_str(&inner);
                self.repaint();
            } else if bytes == b"\r" {
                let sent = std::mem::take(&mut *self.buffer.lock().unwrap());
                self.submitted.lock().unwrap().push(sent);
                self.accepted.store(true, Ordering::SeqCst);
                self.repaint();
            }
            Ok(())
        }
    }

    let hint = "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)";
    let muted = "\x1b[0;38;2;154;160;166m";

    for (variant, hint_markup, footer) in [
        (
            "subagent-footer-unmasked",
            format!("{muted}{hint}\x1b[m"),
            "subagent 5m22s".to_string(),
        ),
        (
            "default-fg-mode-hint",
            hint.to_string(),
            format!("{muted}? for shortcuts   auto · Gemini 4 Neon\x1b[m"),
        ),
        (
            "reverse-video-cursor-on-hint",
            format!("\x1b[7mA\x1b[27m{muted}uto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[m"),
            "  subagent 1m10s".to_string(),
        ),
    ] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let accepted = Arc::new(AtomicBool::new(false));
        let writer = Arc::new(AgyHintWriter {
            output: output.clone(),
            hint_markup,
            footer,
            buffer: Mutex::new(String::new()),
            writes: Mutex::new(Vec::new()),
            submitted: Mutex::new(Vec::new()),
            accepted: accepted.clone(),
        });
        let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !terminal.contents().contains("Auto mode:") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("initial agy hint frame rendered");

        let alive = LivenessProbeInput { alive: true };
        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let payload = "t665 bus delivery must not restore agy mode hint";
        let accepted_probe = accepted.clone();
        let result = headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: &alive,
                terminal: terminal.as_ref(),
                owner: &owner,
                strategy: TuiSubmitStrategy::Antigravity,
                append_trailing_newline: false,
                label: "t665 agy never-draft hint fixture",
                yields_to_operator: false,
            },
            payload,
            &headed_delivery::DeliveryEvidence {
                accepted: &|| accepted_probe.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
            },
            headed_delivery::DeliveryTiming {
                prompt_ready: Duration::from_secs(1),
                poll: Duration::from_millis(10),
                paste_settle: Duration::from_millis(5),
                restore_empty: Duration::from_millis(60),
                ..Default::default()
            },
        )
        .await;

        assert!(
            matches!(result, Ok(headed_delivery::Delivered::Accepted)),
            "variant={variant} must deliver cleanly: {result:?}"
        );
        assert_eq!(
            writer.submitted.lock().unwrap().as_slice(),
            [payload],
            "variant={variant} must submit only the bus payload"
        );
        assert!(
            writer.buffer.lock().unwrap().is_empty(),
            "variant={variant} must leave composer empty instead of pasting mode hint back: {:?}",
            writer.buffer.lock().unwrap()
        );
        assert!(
            terminal.saved_drafts().is_empty(),
            "variant={variant} must never save the mode hint as an operator draft"
        );
        let writes = writer.writes.lock().unwrap();
        assert!(
            !writes
                .iter()
                .any(|bytes| String::from_utf8_lossy(bytes).contains("Auto mode:")),
            "variant={variant} must never paste mode hint text back into the composer: {writes:?}"
        );
        assert!(
            !writes
                .iter()
                .any(|bytes| matches!(bytes.as_slice(), [0x01] | [0x0b] | [0x15] | [0x7f])),
            "variant={variant} must send ZERO composer-clear keys: {writes:?}"
        );
    }
}

#[tokio::test]
async fn owned_literal_hint_and_footer_payloads_submit_once() {
    use std::sync::atomic::AtomicBool;

    struct Ownedpayloadwriter {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        strategy: TuiSubmitStrategy,
        empty_placeholder: String,
        footer: String,
        ignore_enter: bool,
        buffer: Mutex<String>,
        writes: Mutex<Vec<Vec<u8>>>,
        submitted: Mutex<Vec<String>>,
        accepted: Arc<AtomicBool>,
    }

    impl Ownedpayloadwriter {
        fn frame(&self) -> Vec<u8> {
            let rule = "─".repeat(80);
            let glyph = match self.strategy {
                TuiSubmitStrategy::Antigravity => "\x1b[0;38;2;138;180;248m>\x1b[m",
                TuiSubmitStrategy::Claude => "❯",
            };
            let buf = self.buffer.lock().unwrap().clone();
            let composer_body = if buf.is_empty() {
                if self.empty_placeholder.is_empty() {
                    format!("{glyph} ")
                } else {
                    format!("{glyph} {}", self.empty_placeholder)
                }
            } else {
                let mut lines = buf.split('\n');
                let first = lines.next().unwrap_or("");
                let mut body = format!("{glyph} {first}");
                for cont in lines {
                    body.push_str("\r\n");
                    body.push_str(cont);
                }
                body
            };
            let frame = format!(
                "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{composer_body}\r\n{rule}\r\n{}\x1b[3;3H",
                self.footer
            );
            frame.into_bytes()
        }

        fn repaint(&self) {
            let _ = self.output.send(self.frame());
        }

        /// A program that ignores a key still paints on.
        fn paint_on(&self) {
            let (output, frame) = (self.output.clone(), self.frame());
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(60));
                let _ = output.send(frame);
            });
        }
    }

    impl nexus_pty::TerminalWriter for Ownedpayloadwriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6])
                    .trim_end_matches(['\n', '\r'])
                    .replace('\r', "\n");
                self.buffer.lock().unwrap().push_str(&inner);
                self.repaint();
            } else if bytes == b"\r" && !self.ignore_enter {
                let sent = std::mem::take(&mut *self.buffer.lock().unwrap());
                self.submitted.lock().unwrap().push(sent);
                self.accepted.store(true, Ordering::SeqCst);
                self.repaint();
            } else if bytes == b"\r" {
                self.paint_on();
            } else if matches!(bytes, [0x0b] | [0x15]) {
                self.buffer.lock().unwrap().clear();
                self.repaint();
            }
            Ok(())
        }
    }

    let muted = "\x1b[0;38;2;154;160;166m";
    let agy_placeholder =
        format!("{muted}Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[m");

    // 1. Owned authored payloads that literally equal a known mode hint, footer chrome, or
    //    R1 prefix-plus-prose MUST submit cleanly with exactly one paste and one Enter.
    let cases = [
        (
            "agy-plan-mode-hint-literal",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder.clone(),
            "subagent 5m22s",
            "Plan mode: research & plan only (shift+tab to cycle)",
        ),
        (
            "agy-same-auto-mode-hint-literal",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder.clone(),
            "subagent 5m22s",
            "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)",
        ),
        (
            "agy-esc-to-cancel-literal",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder.clone(),
            "subagent 5m22s",
            "esc to cancel",
        ),
        (
            "agy-shortcuts-literal",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder.clone(),
            "subagent 5m22s",
            "? for shortcuts",
        ),
        (
            "agy-r1-prefix-prose",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder.clone(),
            "subagent 5m22s",
            "? for shortcuts: document the handler",
        ),
        (
            "claude-esc-to-interrupt-literal",
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            "esc to interrupt",
        ),
        (
            "claude-shortcuts-literal",
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            "? for shortcuts",
        ),
        (
            "claude-permission-footer-literal",
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            "⏵⏵ bypass permissions on (shift+tab to cycle)",
        ),
        (
            "claude-r1-prefix-prose",
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            "esc to interrupt: explain SIGINT handling",
        ),
    ];

    for (label, strategy, append_trailing_newline, empty_placeholder, footer, payload) in cases {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let accepted = Arc::new(AtomicBool::new(false));
        let writer = Arc::new(Ownedpayloadwriter {
            output: output.clone(),
            strategy,
            empty_placeholder,
            footer: footer.to_string(),
            ignore_enter: false,
            buffer: Mutex::new(String::new()),
            writes: Mutex::new(Vec::new()),
            submitted: Mutex::new(Vec::new()),
            accepted: accepted.clone(),
        });
        let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !strategy.prompt_rendered(&terminal.contents()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("initial composer frame rendered");

        let alive = LivenessProbeInput { alive: true };
        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let accepted_probe = accepted.clone();
        let result = headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: &alive,
                terminal: terminal.as_ref(),
                owner: &owner,
                strategy,
                append_trailing_newline,
                label,
                yields_to_operator: false,
            },
            payload,
            &headed_delivery::DeliveryEvidence {
                accepted: &|| accepted_probe.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
            },
            headed_delivery::DeliveryTiming {
                prompt_ready: Duration::from_secs(1),
                poll: Duration::from_millis(10),
                paste_settle: Duration::from_millis(5),
                paste_visible: Duration::from_millis(250),
                restore_empty: Duration::from_millis(60),
                ..Default::default()
            },
        )
        .await;

        assert!(
            matches!(result, Ok(headed_delivery::Delivered::Accepted)),
            "case={label} must submit cleanly without false pre-entry retry: {result:?}"
        );
        assert_eq!(
            writer.submitted.lock().unwrap().as_slice(),
            [payload],
            "case={label} must submit exact payload once"
        );
        assert!(
            writer.buffer.lock().unwrap().is_empty(),
            "case={label} must leave no unsubmitted duplicate in composer: {:?}",
            writer.buffer.lock().unwrap()
        );
        assert!(
            terminal.saved_drafts().is_empty(),
            "case={label} must not save any draft"
        );
        let writes = writer.writes.lock().unwrap();
        let expected_paste = if append_trailing_newline {
            nexus_pty::bracketed_paste(&format!("{payload}\n"))
        } else {
            nexus_pty::bracketed_paste(payload)
        };
        assert_eq!(
            writes
                .iter()
                .filter(|bytes| bytes.as_slice() == expected_paste.as_slice())
                .count(),
            1,
            "case={label} must write bracketed paste exactly once: {writes:?}"
        );
        assert_eq!(
            writes.iter().filter(|bytes| bytes.as_slice() == b"\r").count(),
            1,
            "case={label} must press Enter exactly once: {writes:?}"
        );
    }

    // 2. When Enter is ignored on an owned literal hint/footer payload, `remove_own_paste`
    //    must actually clear it from the composer instead of mistaking it for Empty.
    for (label, strategy, append_trailing_newline, empty_placeholder, footer, payload) in [
        (
            "agy-remove-unsubmitted-hint-literal",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder,
            "subagent 5m22s",
            "Plan mode: research & plan only (shift+tab to cycle)",
        ),
        (
            "claude-remove-unsubmitted-footer-literal",
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            "esc to interrupt",
        ),
    ] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let accepted = Arc::new(AtomicBool::new(false));
        let writer = Arc::new(Ownedpayloadwriter {
            output: output.clone(),
            strategy,
            empty_placeholder,
            footer: footer.to_string(),
            ignore_enter: true,
            buffer: Mutex::new(String::new()),
            writes: Mutex::new(Vec::new()),
            submitted: Mutex::new(Vec::new()),
            accepted: accepted.clone(),
        });
        let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !strategy.prompt_rendered(&terminal.contents()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("initial composer frame rendered");

        let alive = LivenessProbeInput { alive: true };
        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let accepted_probe = accepted.clone();
        let err = headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: &alive,
                terminal: terminal.as_ref(),
                owner: &owner,
                strategy,
                append_trailing_newline,
                label,
                yields_to_operator: false,
            },
            payload,
            &headed_delivery::DeliveryEvidence {
                accepted: &|| accepted_probe.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
            },
            headed_delivery::DeliveryTiming {
                prompt_ready: Duration::from_secs(1),
                poll: Duration::from_millis(10),
                paste_settle: Duration::from_millis(5),
                paste_visible: Duration::from_millis(250),
                enter_retry: Duration::from_millis(15),
                answer_after: Duration::from_millis(40),
                restore_empty: Duration::from_millis(60),
                ..Default::default()
            },
        )
        .await
        .expect_err("ignored Enters must defer after removing own paste");

        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "case={label} must settle as pre-entry deferred after clean removal: {err}"
        );
        assert!(
            writer.buffer.lock().unwrap().is_empty(),
            "case={label} must remove the unsubmitted literal hint/footer paste from composer: {:?}",
            writer.buffer.lock().unwrap()
        );
        assert!(
            writer.submitted.lock().unwrap().is_empty(),
            "case={label} must not have submitted anything"
        );
    }
}

#[tokio::test]
async fn prefix_and_multiline_operator_drafts_preserved_and_restored() {
    use std::sync::atomic::AtomicBool;

    struct Draftwriter {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        strategy: TuiSubmitStrategy,
        empty_placeholder: String,
        footer: String,
        buffer: Mutex<String>,
        writes: Mutex<Vec<Vec<u8>>>,
        submitted: Mutex<Vec<String>>,
        accepted: Arc<AtomicBool>,
    }

    impl Draftwriter {
        fn repaint(&self) {
            let rule = "─".repeat(80);
            let glyph = match self.strategy {
                TuiSubmitStrategy::Antigravity => "\x1b[0;38;2;138;180;248m>\x1b[m",
                TuiSubmitStrategy::Claude => "❯",
            };
            let buf = self.buffer.lock().unwrap().clone();
            let composer_body = if buf.is_empty() {
                if self.empty_placeholder.is_empty() {
                    format!("{glyph} ")
                } else {
                    format!("{glyph} {}", self.empty_placeholder)
                }
            } else {
                let mut lines = buf.split('\n');
                let first = lines.next().unwrap_or("");
                let mut body = format!("{glyph} {first}");
                for cont in lines {
                    body.push_str("\r\n");
                    body.push_str(cont);
                }
                body
            };
            let frame = format!(
                "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{composer_body}\r\n{rule}\r\n{}\x1b[3;3H",
                self.footer
            );
            let _ = self.output.send(frame.into_bytes());
        }
    }

    impl nexus_pty::TerminalWriter for Draftwriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6])
                    .trim_end_matches(['\n', '\r'])
                    .replace('\r', "\n");
                self.buffer.lock().unwrap().push_str(&inner);
                self.repaint();
            } else if bytes == b"\r" {
                let sent = std::mem::take(&mut *self.buffer.lock().unwrap());
                self.submitted.lock().unwrap().push(sent);
                self.accepted.store(true, Ordering::SeqCst);
                self.repaint();
            } else if matches!(bytes, [0x0b] | [0x15]) {
                self.buffer.lock().unwrap().clear();
                self.repaint();
            }
            Ok(())
        }
    }

    let muted = "\x1b[0;38;2;154;160;166m";
    let agy_placeholder =
        format!("{muted}Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[m");
    let bus_payload = "t665 bus delivery must preserve prefix and multiline operator drafts";

    for (strategy, append_trailing_newline, empty_placeholder, footer) in [
        (
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder,
            format!("{muted}? for shortcuts   auto · Gemini 4 Neon\x1b[m"),
        ),
        (
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)".to_string(),
        ),
    ] {
        for (draft_label, operator_draft, sentinel) in [
            (
                "multiline-esc-to-cancel-prefix",
                "esc to cancel\nplease preserve this actual draft",
                "please preserve this actual draft",
            ),
            (
                "single-line-shortcuts-prefix",
                "? for shortcuts: document the handler",
                "document the handler",
            ),
        ] {
            let (output, _keepalive) = tokio::sync::broadcast::channel(64);
            let accepted = Arc::new(AtomicBool::new(false));
            let writer = Arc::new(Draftwriter {
                output: output.clone(),
                strategy,
                empty_placeholder: empty_placeholder.clone(),
                footer: footer.clone(),
                buffer: Mutex::new(operator_draft.to_string()),
                writes: Mutex::new(Vec::new()),
                submitted: Mutex::new(Vec::new()),
                accepted: accepted.clone(),
            });
            let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
                output: output.clone(),
                writer: writer.clone(),
            }));
            writer.repaint();
            tokio::time::timeout(Duration::from_secs(1), async {
                while !terminal.contents().contains(sentinel) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("initial operator draft frame rendered");

            let alive = LivenessProbeInput { alive: true };
            let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
            let accepted_probe = accepted.clone();
            let result = headed_delivery::deliver_headed_prompt(
                &headed_delivery::DeliveryTarget {
                    input: &alive,
                    terminal: terminal.as_ref(),
                    owner: &owner,
                    strategy,
                    append_trailing_newline,
                    label: draft_label,
                    yields_to_operator: false,
                },
                bus_payload,
                &headed_delivery::DeliveryEvidence {
                    accepted: &|| accepted_probe.load(Ordering::SeqCst),
                    native_queue: false,
                    receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
                },
                headed_delivery::DeliveryTiming {
                    prompt_ready: Duration::from_secs(1),
                    poll: Duration::from_millis(10),
                    paste_settle: Duration::from_millis(5),
                    restore_empty: Duration::from_millis(120),
                    ..Default::default()
                },
            )
            .await;

            assert!(
                matches!(result, Ok(headed_delivery::Delivered::Accepted)),
                "strategy={strategy:?} draft={draft_label} must deliver cleanly: {result:?}"
            );
            assert_eq!(
                writer.submitted.lock().unwrap().as_slice(),
                [bus_payload],
                "strategy={strategy:?} draft={draft_label} must submit ONLY the bus payload and never co-submit operator draft"
            );
            assert_eq!(
                writer.buffer.lock().unwrap().as_str(),
                operator_draft,
                "strategy={strategy:?} draft={draft_label} must restore operator draft intact"
            );
            assert!(
                terminal.saved_drafts().is_empty(),
                "strategy={strategy:?} draft={draft_label} restored draft should not fall back to saved_drafts"
            );
            let writes = writer.writes.lock().unwrap();
            assert_eq!(
                writes.iter().filter(|bytes| bytes.as_slice() == b"\r").count(),
                1,
                "strategy={strategy:?} draft={draft_label} must press Enter exactly once"
            );
        }
    }
}

#[tokio::test]
async fn fu2_line_oriented_multiline_cleanup_preserves_residual_ownership_until_empty() {
    use std::sync::atomic::AtomicBool;

    struct LineOrientedComposerWriter {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        strategy: TuiSubmitStrategy,
        empty_placeholder: String,
        footer: String,
        ignore_enter: Arc<AtomicBool>,
        state: Mutex<(String, usize)>,
        writes: Mutex<Vec<Vec<u8>>>,
        submitted: Mutex<Vec<String>>,
        accepted: Arc<AtomicBool>,
    }

    impl LineOrientedComposerWriter {
        fn frame(&self) -> Vec<u8> {
            let rule = "─".repeat(80);
            let glyph = match self.strategy {
                TuiSubmitStrategy::Antigravity => "\x1b[0;38;2;138;180;248m>\x1b[m",
                TuiSubmitStrategy::Claude => "❯",
            };
            let buf = self.state.lock().unwrap().0.clone();
            let composer_body = if buf.is_empty() {
                if self.empty_placeholder.is_empty() {
                    format!("{glyph} ")
                } else {
                    format!("{glyph} {}", self.empty_placeholder)
                }
            } else {
                let mut lines = buf.split('\n');
                let first = lines.next().unwrap_or("");
                let mut body = format!("{glyph} {first}");
                for cont in lines {
                    body.push_str("\r\n");
                    body.push_str(cont);
                }
                body
            };
            let frame = format!(
                "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{composer_body}\r\n{rule}\r\n{}\x1b[3;3H",
                self.footer
            );
            frame.into_bytes()
        }

        fn repaint(&self) {
            let _ = self.output.send(self.frame());
        }

        /// A program that ignores a key still paints on.
        fn paint_on(&self) {
            let (output, frame) = (self.output.clone(), self.frame());
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(60));
                let _ = output.send(frame);
            });
        }
    }

    impl nexus_pty::TerminalWriter for LineOrientedComposerWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6])
                    .trim_end_matches(['\n', '\r'])
                    .replace('\r', "\n");
                let mut guard = self.state.lock().unwrap();
                let (buf, cursor) = &mut *guard;
                let pos = (*cursor).min(buf.len());
                buf.insert_str(pos, &inner);
                *cursor = pos + inner.len();
                drop(guard);
                self.repaint();
            } else if bytes == b"\r" && !self.ignore_enter.load(Ordering::SeqCst) {
                let mut guard = self.state.lock().unwrap();
                let sent = std::mem::take(&mut guard.0);
                guard.1 = 0;
                drop(guard);
                self.submitted.lock().unwrap().push(sent);
                self.accepted.store(true, Ordering::SeqCst);
                self.repaint();
            } else if bytes == b"\r" {
                self.paint_on();
            } else if bytes == b"\x01" {
                let mut guard = self.state.lock().unwrap();
                let (buf, cursor) = &mut *guard;
                let pos = (*cursor).min(buf.len());
                *cursor = buf[..pos].rfind('\n').map_or(0, |idx| idx + 1);
            } else if bytes == b"\x0b" {
                let mut guard = self.state.lock().unwrap();
                let (buf, cursor) = &mut *guard;
                let pos = (*cursor).min(buf.len());
                let line_end = buf[pos..].find('\n').map_or(buf.len(), |rel| pos + rel);
                buf.drain(pos..line_end);
                *cursor = pos.min(buf.len());
                drop(guard);
                self.repaint();
            } else if bytes == b"\x15" {
                let mut guard = self.state.lock().unwrap();
                let (buf, cursor) = &mut *guard;
                let pos = (*cursor).min(buf.len());
                let line_start = buf[..pos].rfind('\n').map_or(0, |idx| idx + 1);
                buf.drain(line_start..pos);
                *cursor = line_start;
                drop(guard);
                self.repaint();
            } else if bytes == b"\x7f" {
                let mut guard = self.state.lock().unwrap();
                let (buf, cursor) = &mut *guard;
                let pos = (*cursor).min(buf.len());
                if pos > 0 {
                    if let Some((prev, _)) = buf[..pos].char_indices().next_back() {
                        buf.drain(prev..pos);
                        *cursor = prev;
                    }
                }
                drop(guard);
                self.repaint();
            }
            Ok(())
        }
    }

    let muted = "\x1b[0;38;2;154;160;166m";
    let agy_placeholder =
        format!("{muted}Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[m");

    // 1. Line-oriented cleanup of multiline payloads whose first line looks like footer/mode
    //    chrome must not stop once only the second line is removed; zero owned residual may remain
    //    before the retry delivery runs.
    for (label, strategy, append_trailing_newline, empty_placeholder, footer, payload) in [
        (
            "agy-line-oriented-esc-to-cancel-multiline",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder.clone(),
            "subagent 5m22s",
            "esc to cancel\nplease preserve",
        ),
        (
            "agy-line-oriented-mode-hint-multiline",
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder.clone(),
            "subagent 5m22s",
            "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\nplease preserve",
        ),
        (
            "claude-line-oriented-esc-to-cancel-multiline",
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            "esc to cancel\nplease preserve",
        ),
        (
            "claude-line-oriented-esc-to-interrupt-multiline",
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)",
            "esc to interrupt\nplease preserve",
        ),
    ] {
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let accepted = Arc::new(AtomicBool::new(false));
        let ignore_enter = Arc::new(AtomicBool::new(true));
        let writer = Arc::new(LineOrientedComposerWriter {
            output: output.clone(),
            strategy,
            empty_placeholder,
            footer: footer.to_string(),
            ignore_enter: ignore_enter.clone(),
            state: Mutex::new((String::new(), 0)),
            writes: Mutex::new(Vec::new()),
            submitted: Mutex::new(Vec::new()),
            accepted: accepted.clone(),
        });
        let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !strategy.prompt_rendered(&terminal.contents()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("initial composer frame rendered");

        let alive = LivenessProbeInput { alive: true };
        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let accepted_probe = accepted.clone();
        let err = headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: &alive,
                terminal: terminal.as_ref(),
                owner: &owner,
                strategy,
                append_trailing_newline,
                label,
                yields_to_operator: false,
            },
            payload,
            &headed_delivery::DeliveryEvidence {
                accepted: &|| accepted_probe.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
            },
            headed_delivery::DeliveryTiming {
                prompt_ready: Duration::from_secs(1),
                poll: Duration::from_millis(10),
                paste_settle: Duration::from_millis(5),
                paste_visible: Duration::from_millis(250),
                enter_retry: Duration::from_millis(15),
                answer_after: Duration::from_millis(40),
                restore_empty: Duration::from_millis(60),
                ..Default::default()
            },
        )
        .await
        .expect_err("ignored Enters must defer after clearing all lines");

        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "case={label} must settle as pre-entry deferred: {err}"
        );
        assert!(
            writer.state.lock().unwrap().0.is_empty(),
            "case={label} must leave zero owned residual in composer: {:?}",
            writer.state.lock().unwrap().0
        );
        assert!(
            writer.submitted.lock().unwrap().is_empty(),
            "case={label} must not submit on ignored Enters"
        );
        assert!(
            writer
                .writes
                .lock()
                .unwrap()
                .iter()
                .filter(|bytes| bytes.as_slice() == b"\x0b")
                .count()
                >= 2,
            "case={label} must issue multiple line-oriented kills to clear both lines"
        );

        ignore_enter.store(false, Ordering::SeqCst);
        let retry_payload = "clean retry after multiline cleanup";
        let accepted_probe_retry = accepted.clone();
        let retry_result = headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: &alive,
                terminal: terminal.as_ref(),
                owner: &owner,
                strategy,
                append_trailing_newline,
                label,
                yields_to_operator: false,
            },
            retry_payload,
            &headed_delivery::DeliveryEvidence {
                accepted: &|| accepted_probe_retry.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
            },
            headed_delivery::DeliveryTiming {
                prompt_ready: Duration::from_secs(1),
                poll: Duration::from_millis(10),
                paste_settle: Duration::from_millis(5),
                paste_visible: Duration::from_millis(250),
                restore_empty: Duration::from_millis(60),
                ..Default::default()
            },
        )
        .await;

        assert!(
            matches!(retry_result, Ok(headed_delivery::Delivered::Accepted)),
            "case={label} retry after clean multiline clear must succeed: {retry_result:?}"
        );
        assert_eq!(
            writer.submitted.lock().unwrap().as_slice(),
            [retry_payload],
            "case={label} retry must submit ONLY retry payload with zero leaked residual"
        );
        assert!(
            writer.state.lock().unwrap().0.is_empty(),
            "case={label} composer must be empty after retry acceptance"
        );
    }

    // 2. Displaced multiline operator draft starting with `esc to cancel` must also be fully
    //    cleared under line-oriented Ctrl+A/Ctrl+K before pasting the bus payload and restored
    //    intact afterwards.
    for (strategy, append_trailing_newline, empty_placeholder, footer) in [
        (
            TuiSubmitStrategy::Antigravity,
            false,
            agy_placeholder,
            format!("{muted}? for shortcuts   auto · Gemini 4 Neon\x1b[m"),
        ),
        (
            TuiSubmitStrategy::Claude,
            true,
            String::new(),
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)".to_string(),
        ),
    ] {
        let operator_draft = "esc to cancel\nplease preserve";
        let bus_payload = "bus payload after line-oriented draft clear";
        let (output, _keepalive) = tokio::sync::broadcast::channel(64);
        let accepted = Arc::new(AtomicBool::new(false));
        let writer = Arc::new(LineOrientedComposerWriter {
            output: output.clone(),
            strategy,
            empty_placeholder,
            footer,
            ignore_enter: Arc::new(AtomicBool::new(false)),
            state: Mutex::new((operator_draft.to_string(), operator_draft.len())),
            writes: Mutex::new(Vec::new()),
            submitted: Mutex::new(Vec::new()),
            accepted: accepted.clone(),
        });
        let terminal = ScreenModelBackend::wrap(Arc::new(NoopTerminal {
            output: output.clone(),
            writer: writer.clone(),
        }));
        writer.repaint();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !terminal.contents().contains("please preserve") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("initial multiline operator draft rendered");

        let alive = LivenessProbeInput { alive: true };
        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let accepted_probe = accepted.clone();
        let result = headed_delivery::deliver_headed_prompt(
            &headed_delivery::DeliveryTarget {
                input: &alive,
                terminal: terminal.as_ref(),
                owner: &owner,
                strategy,
                append_trailing_newline,
                label: "t665-fu2-line-oriented-draft-clear",
                yields_to_operator: false,
            },
            bus_payload,
            &headed_delivery::DeliveryEvidence {
                accepted: &|| accepted_probe.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
            },
            headed_delivery::DeliveryTiming {
                prompt_ready: Duration::from_secs(1),
                poll: Duration::from_millis(10),
                paste_settle: Duration::from_millis(5),
                restore_empty: Duration::from_millis(120),
                ..Default::default()
            },
        )
        .await;

        assert!(
            matches!(result, Ok(headed_delivery::Delivered::Accepted)),
            "strategy={strategy:?} must deliver cleanly after clearing multiline draft: {result:?}"
        );
        assert_eq!(
            writer.submitted.lock().unwrap().as_slice(),
            [bus_payload],
            "strategy={strategy:?} must submit ONLY bus payload without residual draft lines"
        );
        assert_eq!(
            writer.state.lock().unwrap().0.as_str(),
            operator_draft,
            "strategy={strategy:?} must restore multiline operator draft intact"
        );
        assert!(
            terminal.saved_drafts().is_empty(),
            "strategy={strategy:?} restored draft should not fall back to saved_drafts"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn option_a_legacy_adopted_host_delivers_headed_prompt_with_local_fence_and_refuses_ctrl_b()
{
    use nexus_mux::transport::MuxListener;
    use nexus_mux::{
        mux_socket_path, read_client_frame, write_legacy_host_frame, write_manifest, ClientFrame,
        HostFrame, MuxManifest, LEGACY_PROTOCOL_VERSION,
    };

    let dir = tempfile::tempdir().unwrap();
    let sid = "s_opt_a_v1_supervisor";
    let token = "tok-opt-a-v1-sup";
    let socket_path = mux_socket_path(dir.path(), sid);
    let manifest = MuxManifest {
        session_id: sid.to_owned(),
        pid: std::process::id(),
        child_pid: Some(4801),
        scope_unit: None,
        socket_path: socket_path.clone(),
        token: token.to_owned(),
        protocol_version: LEGACY_PROTOCOL_VERSION,
        cols: 120,
        rows: 30,
        created_at_ms: 1,
        host_exe: None,
        host_version: None,
    };
    write_manifest(dir.path(), &manifest).unwrap();

    let render_agy_frame = |buf: &str| -> Vec<u8> {
        let muted = "\x1b[0;38;2;154;160;166m";
        let caret = "\x1b[0;38;2;138;180;248m>";
        let border = "\x1b[0;38;2;60;64;67m";
        let rule = format!("{border}{}\x1b[m", "─".repeat(120));
        let composer_body = if buf.is_empty() {
            format!(
                "{caret}\x1b[m {muted}Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[m"
            )
        } else {
            format!("{caret}\x1b[m {buf}")
        };
        format!(
            "\x1b[2J\x1b[Hprevious turn\r\n{rule}\r\n{composer_body}\r\n{rule}\r\n{muted}? for shortcuts   auto · Gemini 4 Neon · high\x1b[m\x1b[3;3H"
        )
        .into_bytes()
    };

    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<()>();
    let writes = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let submitted = Arc::new(Mutex::new(Vec::<String>::new()));
    let accepted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut listener = MuxListener::bind(&socket_path).unwrap();

    let initial_frame = render_agy_frame("");
    let server_writes = writes.clone();
    let server_submitted = submitted.clone();
    let server_accepted = accepted.clone();
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        let (mut r, mut w) = tokio::io::split(stream);
        let _ = read_client_frame(&mut r).await.unwrap();
        write_legacy_host_frame(
            &mut w,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: LEGACY_PROTOCOL_VERSION,
                cols: 120,
                rows: 30,
                child_pid: Some(4801),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        let mut seq = 1u64;
        write_legacy_host_frame(
            &mut w,
            &HostFrame::Snapshot {
                seq,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 120,
                rows: 30,
                bytes: initial_frame,
            },
        )
        .await
        .unwrap();
        let mut buf = String::new();
        loop {
            tokio::select! {
                frame = read_client_frame(&mut r) => {
                    match frame {
                        Ok(ClientFrame::Input(bytes)) => {
                            server_writes.lock().unwrap().push(bytes.clone());
                            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
                                buf.push_str(&inner);
                                seq += 1;
                                let _ = write_legacy_host_frame(
                                    &mut w,
                                    &HostFrame::Output {
                                        seq,
                                        bytes: render_agy_frame(&buf),
                                    },
                                )
                                .await;
                            } else if bytes == b"\r" {
                                let sent = std::mem::take(&mut buf);
                                server_submitted.lock().unwrap().push(sent);
                                server_accepted.store(true, std::sync::atomic::Ordering::SeqCst);
                                seq += 1;
                                let _ = write_legacy_host_frame(
                                    &mut w,
                                    &HostFrame::Output {
                                        seq,
                                        bytes: render_agy_frame(""),
                                    },
                                )
                                .await;
                            }
                        }
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
                _ = &mut done_rx => break,
            }
        }
    });

    let mux = Arc::new(MuxHarness::adopt(dir.path(), sid).await.unwrap());
    assert!(!mux.supports_fenced_input());
    let terminal = ScreenModelBackend::wrap(mux.clone());
    tokio::time::timeout(Duration::from_secs(3), async {
        while !(terminal.input_screen_available() && terminal.contents().contains("? for shortcuts"))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("adopted v1 terminal must become coherent");

    let alive = LivenessProbeInput { alive: true };
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let payload = "hello over adopted v1";
    let accepted_probe = accepted.clone();
    let result = headed_delivery::deliver_headed_prompt(
        &headed_delivery::DeliveryTarget {
            input: &alive,
            terminal: terminal.as_ref(),
            owner: &owner,
            strategy: TuiSubmitStrategy::Antigravity,
            append_trailing_newline: false,
            label: "option a v1 fixture",
            yields_to_operator: false,
        },
        payload,
        &headed_delivery::DeliveryEvidence {
            accepted: &|| accepted_probe.load(std::sync::atomic::Ordering::SeqCst),
            native_queue: false,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
        },
        headed_delivery::DeliveryTiming {
            prompt_ready: Duration::from_secs(1),
            poll: Duration::from_millis(10),
            paste_settle: Duration::from_millis(5),
            restore_empty: Duration::from_millis(60),
            ..Default::default()
        },
    )
    .await;
    assert!(
        matches!(result, Ok(headed_delivery::Delivered::Accepted)),
        "deliver_headed_prompt must succeed once on adopted v1 host: {result:?}"
    );
    assert_eq!(submitted.lock().unwrap().as_slice(), [payload]);

    // Local daemon-side human typing quiet fence blocks delivery on v1 without writing to host.
    accepted.store(false, std::sync::atomic::Ordering::SeqCst);
    let writes_before_quiet = writes.lock().unwrap().len();
    terminal.record_key_input();
    let quiet_err = headed_delivery::deliver_headed_prompt(
        &headed_delivery::DeliveryTarget {
            input: &alive,
            terminal: terminal.as_ref(),
            owner: &owner,
            strategy: TuiSubmitStrategy::Antigravity,
            append_trailing_newline: false,
            label: "option a v1 quiet fixture",
            yields_to_operator: false,
        },
        "must wait behind human typing",
        &headed_delivery::DeliveryEvidence {
            accepted: &|| accepted.load(std::sync::atomic::Ordering::SeqCst),
            native_queue: false,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
        },
        headed_delivery::DeliveryTiming {
            prompt_ready: Duration::from_millis(80),
            poll: Duration::from_millis(10),
            paste_settle: Duration::from_millis(5),
            restore_empty: Duration::from_millis(20),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        quiet_err.contains("human typing remained active"),
        "expected typing-quiet deferral on v1, got {quiet_err:?}"
    );
    assert_eq!(
        writes.lock().unwrap().len(),
        writes_before_quiet,
        "typing-quiet deferral must send ZERO bytes to v1 host"
    );

    // Strictly v2-only control (T-65 Ctrl+B) MUST still fail closed on v1!
    owner.observe_hooks(
        &[native_hook("UserPromptSubmit", "turn-v1-t65", 1)],
        Some(1),
        true,
    );
    assert!(owner.has_open_turn());
    let t65_err = fenced_background_task_key(&terminal, &owner)
        .await
        .unwrap_err();
    assert!(
        t65_err.contains("legacy mux protocol v1"),
        "T-65 Ctrl+B must fail closed on v1 host, got {t65_err:?}"
    );
    tokio::time::sleep(Duration::from_millis(40)).await;
    {
        let recorded = writes.lock().unwrap();
        assert!(
            !recorded.iter().any(|bytes| bytes.as_slice() == [0x02]),
            "strict v2 T-65 Ctrl+B must write ZERO 0x02 bytes to v1 host: {recorded:?}"
        );
    }

    // Daemon-mediated Stop/interrupt (Escape) MUST succeed on adopted v1 hosts under the
    // daemon-side ownership fence, and refuse once the binding owner is invalidated.
    let esc_count_before = writes
        .lock()
        .unwrap()
        .iter()
        .filter(|bytes| bytes.as_slice() == [0x1b])
        .count();
    fenced_interrupt_key_async(&terminal, &owner)
        .await
        .expect("daemon-mediated Escape interrupt must succeed on adopted v1 host");
    tokio::time::timeout(Duration::from_secs(1), async {
        while writes
            .lock()
            .unwrap()
            .iter()
            .filter(|bytes| bytes.as_slice() == [0x1b])
            .count()
            <= esc_count_before
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("v1 host must receive Escape (0x1b) from daemon-mediated interrupt");
    let esc_count_after = writes
        .lock()
        .unwrap()
        .iter()
        .filter(|bytes| bytes.as_slice() == [0x1b])
        .count();
    assert_eq!(
        esc_count_after,
        esc_count_before + 1,
        "v1 interrupt must write exactly one 0x1b key"
    );

    // Ownership fence: once binding is invalidated/replaced, v1 interrupt MUST fail closed with zero writes.
    owner.invalidate();
    let replaced_err = fenced_interrupt_key_async(&terminal, &owner)
        .await
        .unwrap_err();
    assert!(
        replaced_err.contains("native binding was replaced"),
        "invalidated binding must refuse v1 interrupt, got {replaced_err:?}"
    );
    tokio::time::sleep(Duration::from_millis(40)).await;
    let esc_count_invalidated = writes
        .lock()
        .unwrap()
        .iter()
        .filter(|bytes| bytes.as_slice() == [0x1b])
        .count();
    assert_eq!(
        esc_count_invalidated, esc_count_after,
        "invalidated binding must write ZERO additional 0x1b bytes to v1 host"
    );

    let _ = done_tx.send(());
    mux.detach();
    let _ = server.await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn option_a_legacy_adopted_host_native_model_choice_respects_local_key_fence() {
    use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
    use nexus_harness_antigravity::native::model_selection::ModelCatalog;
    use nexus_harness_antigravity::native::transcript::parse_hook_record;
    use nexus_mux::transport::MuxListener;
    use nexus_mux::{
        mux_socket_path, read_client_frame, write_legacy_host_frame, write_manifest, ClientFrame,
        HostFrame, MuxManifest, LEGACY_PROTOCOL_VERSION,
    };

    const MODEL_ROOT: &str = "conv-v1-model-switch";
    const RULE: &str = "────────────────────────────────────────";
    const INITIAL_FOOTER: &str = "workspace · auto · Claude Sonnet 4 · medium";
    const TARGET_FOOTER: &str = "workspace · auto · Gemini 3.0 Pro · high";

    let catalog = ModelCatalog::parse("gemini-3.0-pro-high\tGemini 3.0 Pro (High)\n")
        .expect("parse model catalog");
    let choice = catalog
        .select("gemini-3.0-pro", Some("high"))
        .expect("select gemini-3.0-pro high");
    let command = choice.command();

    let render_empty = || {
        format!(
            "\x1b[2J\x1b[H● earlier reply\r\n\r\n{RULE}\r\n> \r\n{RULE}\r\n{INITIAL_FOOTER}\x1b[4;3H"
        )
        .into_bytes()
    };
    let render_command_focused = |cmd: &str| {
        let prompt_line = format!("> {cmd}");
        let cursor_col = prompt_line.len() + 1;
        format!(
            "\x1b[2J\x1b[H● earlier reply\r\n\r\n{RULE}\r\n{prompt_line}\r\n{RULE}\r\n> Gemini 3.0 Pro (High)  gemini-3.0-pro-high\r\n↑/↓ Navigate · enter Select · tab Complete\r\n{INITIAL_FOOTER}\x1b[4;{cursor_col}H"
        )
        .into_bytes()
    };
    let render_confirmed = || {
        format!(
            "\x1b[2J\x1b[H● earlier reply\r\n  ⎿  Model set to Gemini 3.0 Pro (High)\r\n\r\n{RULE}\r\n> \r\n{RULE}\r\n{TARGET_FOOTER}\x1b[5;3H"
        )
        .into_bytes()
    };

    for interrupt_after_stage in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let sid = if interrupt_after_stage {
            "s_opt_a_v1_model_interrupt"
        } else {
            "s_opt_a_v1_model_ok"
        };
        let token = "tok-opt-a-v1-model";
        let socket_path = mux_socket_path(dir.path(), sid);
        let manifest = MuxManifest {
            session_id: sid.to_owned(),
            pid: std::process::id(),
            child_pid: Some(4802),
            scope_unit: None,
            socket_path: socket_path.clone(),
            token: token.to_owned(),
            protocol_version: LEGACY_PROTOCOL_VERSION,
            cols: 120,
            rows: 38,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        };
        write_manifest(dir.path(), &manifest).unwrap();

        let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<()>();
        let writes = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let key_interrupt_target: Arc<Mutex<Option<Arc<ScreenModelBackend>>>> =
            Arc::new(Mutex::new(None));
        let mut listener = MuxListener::bind(&socket_path).unwrap();

        let initial_bytes = render_empty();
        let focused_bytes = render_command_focused(&command);
        let confirmed_bytes = render_confirmed();
        let cmd_bytes = command.as_bytes().to_vec();
        let server_writes = writes.clone();
        let server_interrupt_target = key_interrupt_target.clone();
        let server = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            let (mut r, mut w) = tokio::io::split(stream);
            let _ = read_client_frame(&mut r).await.unwrap();
            write_legacy_host_frame(
                &mut w,
                &HostFrame::Hello {
                    session_id: sid.into(),
                    protocol_version: LEGACY_PROTOCOL_VERSION,
                    cols: 120,
                    rows: 38,
                    child_pid: Some(4802),
                    child_alive: true,
                },
            )
            .await
            .unwrap();
            let mut seq = 1u64;
            write_legacy_host_frame(
                &mut w,
                &HostFrame::Snapshot {
                    seq,
                    viewer_input_seq: 0,
                    viewer_key_seq: 0,
                    cols: 120,
                    rows: 38,
                    bytes: initial_bytes,
                },
            )
            .await
            .unwrap();
            loop {
                tokio::select! {
                    frame = read_client_frame(&mut r) => {
                        match frame {
                            Ok(ClientFrame::Input(bytes)) => {
                                server_writes.lock().unwrap().push(bytes.clone());
                                if bytes == cmd_bytes {
                                    if let Some(target) =
                                        server_interrupt_target.lock().unwrap().as_ref()
                                    {
                                        // Record human keystroke strictly before painting CommandFocused.
                                        target.record_key_input();
                                    }
                                    seq += 1;
                                    let _ = write_legacy_host_frame(
                                        &mut w,
                                        &HostFrame::Output {
                                            seq,
                                            bytes: focused_bytes.clone(),
                                        },
                                    )
                                    .await;
                                } else if bytes == b"\r" {
                                    seq += 1;
                                    let _ = write_legacy_host_frame(
                                        &mut w,
                                        &HostFrame::Output {
                                            seq,
                                            bytes: confirmed_bytes.clone(),
                                        },
                                    )
                                    .await;
                                }
                            }
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                    _ = &mut done_rx => break,
                }
            }
        });

        let mux = Arc::new(MuxHarness::adopt(dir.path(), sid).await.unwrap());
        let screen = ScreenModelBackend::wrap_with_witness(
            mux.clone(),
            RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        );
        if interrupt_after_stage {
            *key_interrupt_target.lock().unwrap() = Some(screen.clone());
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while !(screen.input_screen_available() && screen.contents().contains(INITIAL_FOOTER)) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("v1 model switch composer screen must become coherent");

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

        let state = super::native_model_choice::NativeModelChoice::default();
        let authorized: Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> =
            Arc::new(|| Ok(()));
        let result = super::native_model_choice::switch_model(
            &state,
            &owner,
            &screen,
            MODEL_ROOT,
            &choice,
            &authorized,
        )
        .await;

        if interrupt_after_stage {
            assert_eq!(
                result,
                Err("native_composer_changed"),
                "human key input after staging must abort submit under local key fence on v1"
            );
            assert_eq!(
                writes.lock().unwrap().as_slice(),
                &[command.as_bytes().to_vec()],
                "aborted v1 model switch must NEVER send Enter"
            );
        } else {
            assert_eq!(
                result,
                Ok(()),
                "native_model_choice must succeed on coherent quiet adopted v1 host"
            );
            assert_eq!(
                writes.lock().unwrap().as_slice(),
                &[command.as_bytes().to_vec(), b"\r".to_vec()]
            );
        }

        let _ = done_tx.send(());
        mux.detach();
        let _ = server.await;
    }
}

/// Wait until a wrapped fake `ScreenModelBackend` has parsed `needle` into its visible screen.
async fn wait_for_screen(terminal: &ScreenModelBackend, needle: &str) {
    tokio::time::timeout(Duration::from_millis(500), async {
        while !(terminal.input_screen_available() && terminal.contents().contains(needle)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for screen containing {needle:?}; saw:\n{}",
            terminal.contents()
        )
    });
}

/// Fake headed TUI backend for T-245 subagent-view guard tests.
/// Starts in a configurable screen (subagent view or main conversation), optionally switches to
/// main on `Esc` (`0x1b`), and echoes pasted turns + clears on Enter when in main view.
struct SubagentViewFakeWriter {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    in_subagent_view: Arc<std::sync::atomic::AtomicBool>,
    exit_on_esc: bool,
    main_screen: &'static str,
    prompt_prefix: &'static str,
}

impl nexus_pty::TerminalWriter for SubagentViewFakeWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        if bytes == b"\x1b" {
            if self.exit_on_esc
                && self
                    .in_subagent_view
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                let _ = self.output.send(self.main_screen.as_bytes().to_vec());
            }
            return Ok(());
        }
        if !self
            .in_subagent_view
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
                let rendered = format!(
                    "\x1b[2J\x1b[H──────────────────────────────\r\n{} {}\r\n──────────────────────────────\r\n",
                    self.prompt_prefix, inner
                );
                let _ = self.output.send(rendered.into_bytes());
            } else if bytes == b"\r" {
                let _ = self.output.send(self.main_screen.as_bytes().to_vec());
            }
        }
        Ok(())
    }
}

struct SubagentViewFakeTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writer: Arc<SubagentViewFakeWriter>,
}

impl TerminalBackend for SubagentViewFakeTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 30))
    }
}

fn claude_profile() -> HeadedComposerProfile {
    HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Claude,
        append_trailing_newline: true,
        paste_settle: Duration::from_millis(15),
        label: "Claude raw PTY",
    }
}

fn agy_profile() -> HeadedComposerProfile {
    HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Antigravity,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(15),
        label: "Antigravity raw PTY",
    }
}

fn fast_delivery_config() -> HeadedDeliveryConfig {
    HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_millis(300),
        paste_commit_timeout: Duration::from_millis(300),
        submit_verify_timeout: Duration::from_millis(300),
        poll_interval: Duration::from_millis(15),
        submit_retry: Duration::from_millis(120),
        typing_quiet_window: Duration::from_millis(80),
        restore_empty_timeout: Duration::from_millis(200),
    }
}

#[tokio::test]
async fn claude_subagent_view_holds_without_navigation() {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let main_screen = "\x1b[2J\x1b[HMain conversation\r\n──────────────────────────────\r\n❯ \r\n──────────────────────────────\r\n● main\r\n◯ worker · completed\r\n";
    let backend = Arc::new(SubagentViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: in_subagent.clone(),
            exit_on_esc: true,
            main_screen,
            prompt_prefix: "❯",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    // Initial screen: Claude Code viewing a completed subagent transcript (dimmed placeholder + `◯ main`)
    output
        .send(
            b"\x1b[2J\x1b[HSubagent transcript\r\n\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n\xe2\x9d\xaf \x1b[2mMessage @worker\xe2\x80\xa6\x1b[0m\r\n\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\xe2\x94\x80\r\n\xe2\x97\xaf main\r\n\xe2\x97\x8f worker \xc2\xb7 completed\r\n"
                .to_vec(),
        )
        .unwrap();
    wait_for_screen(&terminal, "worker · completed").await;

    let completion = ClaudeTurnCompletion::new(Some("claude-t245".into()), None);
    let probe = LivenessProbeInput { alive: true };
    let err = write_headed_raw_prompt_with_config(
        &probe,
        &terminal,
        &completion,
        claude_profile(),
        "hello main claude",
        true,
        fast_delivery_config(),
        None,
    )
    .await
    .expect_err("ordinary mail must never navigate a completed subagent view");
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_some());
    assert!(
        writes.lock().unwrap().is_empty(),
        "no Escape, paste or Enter is allowed"
    );
    assert!(in_subagent.load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn agy_subagent_view_holds_without_navigation() {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let main_screen = "\x1b[2J\x1b[HMain conversation\r\n──────────────────────────────\r\n> \r\n──────────────────────────────\r\n";
    let backend = Arc::new(SubagentViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: in_subagent.clone(),
            exit_on_esc: true,
            main_screen,
            prompt_prefix: ">",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    // Initial screen: Antigravity CLI `SubagentDetailModel`
    output
        .send(
            "\x1b[2J\x1b[Hmain › Codebase Researcher\r\nworked 8s · 3 steps · ID: sub-42\r\n──────────────────────────────\r\nReading files...\r\n  (1–4 of 4 lines)\r\n↑/↓ navigate · esc back\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    wait_for_screen(&terminal, "esc back").await;

    let completion = AntigravityTurnCompletion::new(Some("agy-t245".into()), None);
    let probe = LivenessProbeInput { alive: true };
    let err = write_headed_raw_prompt_with_config(
        &probe,
        &terminal,
        &completion,
        agy_profile(),
        "hello main agy",
        true,
        fast_delivery_config(),
        None,
    )
    .await
    .expect_err("ordinary mail must never navigate a completed subagent view");
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_some());
    assert!(
        writes.lock().unwrap().is_empty(),
        "no Escape, paste or Enter is allowed"
    );
    assert!(in_subagent.load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn stuck_subagent_view_holds_closed_with_zero_bus_bytes_written() {
    check_stuck_details_view("Still stuck\r\n  (1–2 of 2 lines)\r\n", false).await;
    check_stuck_details_view(
        "Still stuck\r\n  (1–2 of 2 lines)\r\n↑/↓ navigate · esc back\r\n",
        true,
    )
    .await;
}

#[tokio::test]
async fn composer_example_in_details_never_receives_bus_bytes() {
    let example = "Transcript example:\r\n──────────────────────────────\r\n> \r\n──────────────────────────────\r\n(1–7 of 7 lines)\r\n";
    check_stuck_details_view(&format!("{example}↑/↓ navigate · esc back\r\n"), true).await;
    check_stuck_details_view(example, false).await;
}

async fn check_stuck_details_view(body: &str, _can_navigate: bool) {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let backend = Arc::new(SubagentViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: in_subagent,
            exit_on_esc: false, // Esc does NOT leave subagent view
            main_screen: "",
            prompt_prefix: ">",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    let screen = format!(
        "\x1b[2J\x1b[Hmain › Stuck Worker\r\nworked 3s · 1 steps · ID: sub-stuck\r\n──────────────────────────────\r\n{body}"
    );
    let last_line = body
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("sub-stuck");
    output.send(screen.into_bytes()).unwrap();
    wait_for_screen(&terminal, last_line).await;

    let completion = AntigravityTurnCompletion::new(Some("agy-stuck".into()), None);
    let probe = LivenessProbeInput { alive: true };
    let err = write_headed_raw_prompt_with_config(
        &probe,
        &terminal,
        &completion,
        agy_profile(),
        "MUST_NOT_BE_TYPED",
        true,
        fast_delivery_config(),
        None,
    )
    .await
    .expect_err("stuck subagent view must fail closed / hold");

    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
        "stuck subagent view must return a pre-entry deferred hold error, got: {err}"
    );
    assert!(
        err.contains("subagent transcript view"),
        "unexpected hold: {err}"
    );
    let recorded = writes.lock().unwrap();
    assert!(
        recorded.is_empty(),
        "ordinary mail never navigates transcript views"
    );
    assert!(
        !recorded
            .iter()
            .any(|b| String::from_utf8_lossy(b).contains("MUST_NOT_BE_TYPED")),
        "ZERO bytes of the bus message may be written when return to main is unconfirmed"
    );
}

#[tokio::test]
async fn claude_running_subagent_esc_to_stop_holds_without_sending_esc() {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let backend = Arc::new(SubagentViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: in_subagent,
            exit_on_esc: true,
            main_screen: "",
            prompt_prefix: "❯",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output
        .send(
            "\x1b[2J\x1b[HRunning subagent...\r\n────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n────────────────────\r\nesc to stop · ↓ to manage\r\n◯ main\r\n● worker · running\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    wait_for_screen(&terminal, "worker · running").await;

    let completion = ClaudeTurnCompletion::new(Some("claude-running".into()), None);
    let probe = LivenessProbeInput { alive: true };
    let err = write_headed_raw_prompt_with_config(
        &probe,
        &terminal,
        &completion,
        claude_profile(),
        "MUST_NOT_STOP_SUBAGENT",
        true,
        fast_delivery_config(),
        None,
    )
    .await
    .expect_err("running Claude subagent view with esc to stop must hold without sending Esc");

    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
        "must return pre-entry deferred hold error, got: {err}"
    );
    assert!(
        writes.lock().unwrap().is_empty(),
        "ZERO bytes (not even Esc) may be written when Esc would stop a running subagent"
    );
}

#[tokio::test]
async fn subagent_view_with_human_typing_or_draft_holds_without_sending_esc_or_losing_draft() {
    // Case A: Non-empty draft inside Claude subagent view -> MUST NOT send Esc and MUST hold.
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let backend = Arc::new(SubagentViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: in_subagent,
            exit_on_esc: true,
            main_screen: "",
            prompt_prefix: "❯",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output
        .send(
            "\x1b[2J\x1b[HSubagent transcript\r\n────────────────────\r\n❯ human draft to subagent\r\n────────────────────\r\n◯ main\r\n● worker · completed\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    wait_for_screen(&terminal, "worker · completed").await;

    let completion = ClaudeTurnCompletion::new(Some("claude-draft".into()), None);
    let probe = LivenessProbeInput { alive: true };
    let err = write_headed_raw_prompt_with_config(
        &probe,
        &terminal,
        &completion,
        claude_profile(),
        "DO_NOT_SWITCH_ON_DRAFT",
        true,
        fast_delivery_config(),
        None,
    )
    .await
    .expect_err("subagent view with active draft must hold without switching");

    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
        "must return pre-entry deferred hold error, got: {err}"
    );
    assert!(
        writes.lock().unwrap().is_empty(),
        "ZERO bytes (no Esc, no clear, no paste) may be written when subagent view has a draft"
    );
    assert!(
        terminal.contents().contains("human draft to subagent"),
        "human draft in subagent view must remain intact"
    );

    // Case B: Recent human typing in Antigravity subagent view -> MUST NOT send Esc while typing!
    let writes_b = Arc::new(Mutex::new(Vec::new()));
    let (output_b, _keepalive_b) = tokio::sync::broadcast::channel(32);
    let backend_b = Arc::new(SubagentViewFakeTerminal {
        output: output_b.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output_b.clone(),
            writes: writes_b.clone(),
            in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            exit_on_esc: true,
            main_screen: "",
            prompt_prefix: ">",
        }),
    });
    let terminal_b = ScreenModelBackend::wrap(backend_b);
    output_b
        .send(
            "\x1b[2J\x1b[Hmain › Researcher\r\nworked 2s · 1 steps · ID: sub-typing\r\n────────────────────\r\nReading...\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    wait_for_screen(&terminal_b, "Reading...").await;
    terminal_b.record_human_input();

    let mut typing_cfg = fast_delivery_config();
    typing_cfg.typing_quiet_window = Duration::from_secs(5);
    typing_cfg.prompt_ready_timeout = Duration::from_millis(120);
    let completion_b = AntigravityTurnCompletion::new(Some("agy-typing".into()), None);
    let err_b = write_headed_raw_prompt_with_config(
        &probe,
        &terminal_b,
        &completion_b,
        agy_profile(),
        "DO_NOT_SWITCH_WHILE_TYPING",
        true,
        typing_cfg,
        None,
    )
    .await
    .expect_err("subagent view with active human typing must hold without sending Esc");

    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err_b).is_some(),
        "must return pre-entry deferred hold error, got: {err_b}"
    );
    assert!(
        writes_b.lock().unwrap().is_empty(),
        "ZERO bytes (no Esc) may be written while human is actively typing"
    );
}

#[tokio::test]
async fn main_conversation_with_quoted_subagent_text_delivers_normally_with_zero_extra_keys() {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let main_screen = "\x1b[2J\x1b[HQuoted: Message @worker… and ◯ main and esc to return to team lead\r\n──────────────────────────────\r\n❯ \r\n──────────────────────────────\r\n● main\r\n◯ worker · completed\r\n";
    let backend = Arc::new(SubagentViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: in_subagent,
            exit_on_esc: true,
            main_screen,
            prompt_prefix: "❯",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output.send(main_screen.as_bytes().to_vec()).unwrap();
    wait_for_screen(&terminal, "worker · completed").await;

    let completion = ClaudeTurnCompletion::new(Some("claude-quoted".into()), None);
    let probe = LivenessProbeInput { alive: true };
    write_headed_raw_prompt_with_config(
        &probe,
        &terminal,
        &completion,
        claude_profile(),
        "normal delivery on main",
        true,
        fast_delivery_config(),
        None,
    )
    .await
    .expect("main conversation with quoted subagent text must deliver normally");

    let recorded = writes.lock().unwrap();
    assert!(
        !recorded.iter().any(|b| b.as_slice() == b"\x1b"),
        "ZERO Esc keys may be sent on a normal main conversation, got: {recorded:?}"
    );
    assert!(
        recorded
            .iter()
            .any(|b| String::from_utf8_lossy(b).contains("normal delivery on main")),
        "normal bus turn must be delivered cleanly"
    );
}

#[tokio::test]
async fn agy_main_with_literal_breadcrumb_example_never_sends_esc_idle_or_busy() {
    // R1: Main conversation response containing literal `main › <name>` + metadata right at the
    // top of the viewport while the bordered main `>` composer is rendered.
    let main_with_literal_example = "\x1b[2J\x1b[Hmain › Codebase Researcher\r\nworked 8s · 3 steps · ID: sub-42\r\n──────────────────────────────\r\n> \r\n──────────────────────────────\r\n? for shortcuts     auto · model\r\n";

    // Case A: Idle ordinary (`native_queue = false`) and idle native-queue (`native_queue = true`)
    for native_queue in [false, true] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let backend = Arc::new(SubagentViewFakeTerminal {
            output: output.clone(),
            writer: Arc::new(SubagentViewFakeWriter {
                output: output.clone(),
                writes: writes.clone(),
                in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                exit_on_esc: false,
                main_screen: main_with_literal_example,
                prompt_prefix: ">",
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output
            .send(main_with_literal_example.as_bytes().to_vec())
            .unwrap();
        wait_for_screen(&terminal, "? for shortcuts").await;

        let completion = AntigravityTurnCompletion::new(Some("agy-r1-idle".into()), None);
        let probe = LivenessProbeInput { alive: true };
        write_headed_raw_prompt_with_config(
            &probe,
            &terminal,
            &completion,
            agy_profile(),
            "hello idle main agy",
            native_queue,
            fast_delivery_config(),
            None,
        )
        .await
        .expect("R1: idle agy main with literal breadcrumb example must deliver without Esc");

        let recorded = writes.lock().unwrap();
        assert!(
            !recorded.iter().any(|b| b.as_slice() == b"\x1b"),
            "R1 (native_queue={native_queue}): ZERO Esc keys may be sent on main view, got: {recorded:?}"
        );
        assert!(
            recorded
                .iter()
                .any(|b| String::from_utf8_lossy(b).contains("hello idle main agy")),
            "R1 (native_queue={native_queue}): message must be delivered"
        );
    }

    // Case B: Busy ordinary (`native_queue = false`, `has_open_turn() == true`) must hit
    // open-turn guard BEFORE any subagent-view Esc switch — even on a real subagent panel screen!
    for (label, screen, needle) in [
        (
            "literal_example_on_main",
            main_with_literal_example,
            "? for shortcuts",
        ),
        (
            "real_subagent_panel_while_busy",
            "\x1b[2J\x1b[Hmain › Codebase Researcher\r\nworked 8s · 3 steps · ID: sub-42\r\n──────────────────────────────\r\nReading files...\r\n  (1–4 of 4 lines)\r\n↑/↓ navigate · esc back\r\n",
            "esc back",
        ),
    ] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let backend = Arc::new(SubagentViewFakeTerminal {
            output: output.clone(),
            writer: Arc::new(SubagentViewFakeWriter {
                output: output.clone(),
                writes: writes.clone(),
                in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                exit_on_esc: true,
                main_screen: "",
                prompt_prefix: ">",
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output.send(screen.as_bytes().to_vec()).unwrap();
        wait_for_screen(&terminal, needle).await;

        struct FixedBusyTurnState {
            raw_write_lane: Mutex<()>,
        }
        impl HeadedTurnState for FixedBusyTurnState {
            fn raw_write_lane(&self) -> &Mutex<()> {
                &self.raw_write_lane
            }
            fn is_current(&self) -> bool {
                true
            }
            fn has_open_turn(&self) -> bool {
                true
            }
            fn submission_snapshot(&self) -> u64 {
                0
            }
        }
        let completion = FixedBusyTurnState {
            raw_write_lane: Mutex::new(()),
        };
        assert!(completion.has_open_turn());
        let probe = LivenessProbeInput { alive: true };
        let err = write_headed_raw_prompt_with_config(
            &probe,
            &terminal,
            &completion,
            agy_profile(),
            "MUST_NOT_SEND_ESC_WHILE_BUSY",
            false,
            fast_delivery_config(),
            None,
        )
        .await
        .expect_err("R1: busy ordinary delivery must fail with open-turn guard");

        assert!(
            err.contains("native turn is already open"),
            "R1 ({label}): expected open-turn guard error, got: {err}"
        );
        assert!(
            writes.lock().unwrap().is_empty(),
            "R1 ({label}): ZERO bytes (not even Esc) may be written during busy ordinary delivery, got: {:?}",
            writes.lock().unwrap()
        );
    }
}

#[tokio::test]
async fn claude_long_footer_esc_to_stop_beyond_eight_lines_holds_without_esc() {
    // R2: Long footer (> 8 non-empty lines below composer) with `esc to stop · ↓ to manage`
    // at line 9 must still veto Escape and hold with ZERO bytes written.
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let backend = Arc::new(SubagentViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(SubagentViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            exit_on_esc: true,
            main_screen: "",
            prompt_prefix: "❯",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output
        .send(
            "\x1b[2J\x1b[HRunning subagent...\r\n────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n────────────────────\r\n◯ main\r\n● worker · running\r\nhelper row 1\r\nhelper row 2\r\nhelper row 3\r\nhelper row 4\r\nhelper row 5\r\nhelper row 6\r\nesc to stop · ↓ to manage\r\n"
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    wait_for_screen(&terminal, "esc to stop").await;

    let completion = ClaudeTurnCompletion::new(Some("claude-r2-long-footer".into()), None);
    let probe = LivenessProbeInput { alive: true };
    let err = write_headed_raw_prompt_with_config(
        &probe,
        &terminal,
        &completion,
        claude_profile(),
        "MUST_NOT_STOP_ON_LONG_FOOTER",
        true,
        fast_delivery_config(),
        None,
    )
    .await
    .expect_err("R2: long footer with esc to stop on line 9 must hold without sending Esc");

    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
        "R2: must return pre-entry deferred hold error, got: {err}"
    );
    assert!(
        writes.lock().unwrap().is_empty(),
        "R2: ZERO bytes (not even Esc) may be written when esc to stop is visible on footer row 9+, got: {:?}",
        writes.lock().unwrap()
    );
}

#[tokio::test]
async fn ambiguous_details_repaint_writes_no_keys() {
    check_stuck_details_view(
        "Transcript example:\r\n────────────────────\r\n> \r\n────────────────────\r\n",
        false,
    )
    .await;
    check_stuck_details_view("Output\r\nesc to stop\r\n", false).await;
}

/// Fake headed TUI writer for active `headed_delivery` (`ClaudeRawPtyInput` /
/// `AntigravityRawPtyInput`) T-245 production-path tests.
struct HeadedViewFakeWriter {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    in_subagent_view: Arc<std::sync::atomic::AtomicBool>,
    accepted: Arc<std::sync::atomic::AtomicBool>,
    exit_on_esc: bool,
    main_screen: &'static str,
    prompt_prefix: &'static str,
    footer_line: &'static str,
}

impl nexus_pty::TerminalWriter for HeadedViewFakeWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        if bytes == b"\x1b" {
            if self.exit_on_esc
                && self
                    .in_subagent_view
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                let _ = self.output.send(self.main_screen.as_bytes().to_vec());
            }
            return Ok(());
        }
        if !self
            .in_subagent_view
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
                let inner = String::from_utf8_lossy(&bytes[6..bytes.len() - 6]);
                let trimmed = inner.trim_end_matches('\n');
                let rendered = format!(
                    "\x1b[2J\x1b[H──────────────────────────────\r\n{} {}\r\n──────────────────────────────\r\n{}\r\n\x1b[2;3H",
                    self.prompt_prefix, trimmed, self.footer_line
                );
                let _ = self.output.send(rendered.into_bytes());
            } else if bytes == b"\r" {
                self.accepted
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = self.output.send(self.main_screen.as_bytes().to_vec());
            }
        }
        Ok(())
    }
}

struct HeadedViewFakeTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writer: Arc<HeadedViewFakeWriter>,
}

impl TerminalBackend for HeadedViewFakeTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 30))
    }
}

#[derive(Clone, Copy)]
enum Deliverylane {
    Bus,
    Operator,
}

async fn submit_via_raw_input(
    raw: &dyn HarnessInput,
    lane: Deliverylane,
    text: &str,
    accepted: &(dyn Fn() -> bool + Send + Sync),
    prewrite_budget: Duration,
) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
    headed_delivery::with_delivery_scope(
        headed_delivery::DeliveryScope {
            prewrite_deadline: Some(Instant::now() + prewrite_budget),
            held: None,
            ..Default::default()
        },
        async move {
            match lane {
                Deliverylane::Bus => raw.submit_bus_prompt_with_receipt(text, accepted).await,
                Deliverylane::Operator => raw.submit_prompt_with_receipt(text, accepted).await,
            }
        },
    )
    .await
}

#[tokio::test]
async fn headed_delivery_claude_raw_input_bus_and_operator_hold_subagent_view_without_navigation(
) {
    let subagent_screen = "\x1b[2J\x1b[HSubagent transcript\r\n──────────────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n──────────────────────────────\r\n◯ main\r\n● worker · completed\r\n";
    let main_screen = "\x1b[2J\x1b[HMain conversation\r\n──────────────────────────────\r\n❯ \r\n──────────────────────────────\r\n● main\r\n◯ worker · completed\r\n\x1b[3;3H";

    for (lane, label, payload) in [
        (
            Deliverylane::Bus,
            "bus",
            "DO_NOT_TYPE_IN_CLAUDE_SUBAGENT",
        ),
        (
            Deliverylane::Operator,
            "operator",
            "DO_NOT_TYPE_IN_CLAUDE_SUBAGENT_OPERATOR",
        ),
    ] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let accepted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let backend = Arc::new(HeadedViewFakeTerminal {
            output: output.clone(),
            writer: Arc::new(HeadedViewFakeWriter {
                output: output.clone(),
                writes: writes.clone(),
                in_subagent_view: in_subagent.clone(),
                accepted: accepted.clone(),
                exit_on_esc: true,
                main_screen,
                prompt_prefix: "❯",
                footer_line: "● main",
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output.send(subagent_screen.as_bytes().to_vec()).unwrap();
        wait_for_screen(&terminal, "worker · completed").await;

        let raw = ClaudeRawPtyInput {
            input: Arc::new(LivenessProbeInput { alive: true }),
            terminal: terminal.clone(),
            completion: Arc::new(ClaudeTurnCompletion::new(
                Some(format!("claude-t245-hd-{label}")),
                None,
            )),
        };
        let accepted_probe = accepted.clone();
        let err = submit_via_raw_input(
            &raw,
            lane,
            payload,
            &move || accepted_probe.load(std::sync::atomic::Ordering::SeqCst),
            Duration::from_secs(2),
        )
        .await
        .expect_err("ClaudeRawPtyInput must leave the subagent reader untouched");
        assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_some());
        assert!(in_subagent.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!accepted.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            writes.lock().unwrap().is_empty(),
            "{label}: no Escape, paste or Enter"
        );
    }
}

#[tokio::test]
async fn headed_delivery_agy_raw_input_bus_and_operator_hold_subagent_view_without_navigation()
{
    let details_screen = "\x1b[2J\x1b[Hmain › Codebase Researcher\r\nworked 8s · 3 steps · ID: sub-42\r\n──────────────────────────────\r\nReading files...\r\n  (1–4 of 4 lines)\r\n↑/↓ navigate · esc back\r\n";
    let main_screen = "\x1b[2J\x1b[HMain conversation\r\n──────────────────────────────\r\n> \r\n──────────────────────────────\r\n? for shortcuts\r\n\x1b[3;3H";

    for (lane, label, payload) in [
        (Deliverylane::Bus, "bus", "DO_NOT_TYPE_IN_AGY_SUBAGENT"),
        (
            Deliverylane::Operator,
            "operator",
            "DO_NOT_TYPE_IN_AGY_SUBAGENT_OPERATOR",
        ),
    ] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let in_subagent = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let accepted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let backend = Arc::new(HeadedViewFakeTerminal {
            output: output.clone(),
            writer: Arc::new(HeadedViewFakeWriter {
                output: output.clone(),
                writes: writes.clone(),
                in_subagent_view: in_subagent.clone(),
                accepted: accepted.clone(),
                exit_on_esc: true,
                main_screen,
                prompt_prefix: ">",
                footer_line: "? for shortcuts",
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output.send(details_screen.as_bytes().to_vec()).unwrap();
        wait_for_screen(&terminal, "esc back").await;

        let raw = AntigravityRawPtyInput {
            input: Arc::new(LivenessProbeInput { alive: true }),
            terminal: terminal.clone(),
            completion: Arc::new(AntigravityTurnCompletion::new(
                Some(format!("agy-t245-hd-{label}")),
                None,
            )),
        };
        let accepted_probe = accepted.clone();
        let err = submit_via_raw_input(
            &raw,
            lane,
            payload,
            &move || accepted_probe.load(std::sync::atomic::Ordering::SeqCst),
            Duration::from_secs(2),
        )
        .await
        .expect_err("AntigravityRawPtyInput must leave the subagent reader untouched");
        assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_some());
        assert!(in_subagent.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!accepted.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            writes.lock().unwrap().is_empty(),
            "{label}: no Escape, paste or Enter"
        );
    }
}

#[tokio::test]
async fn headed_delivery_persistent_non_input_view_fails_closed_without_paste_or_enter() {
    let claude_subagent = "\x1b[2J\x1b[HSubagent transcript\r\n──────────────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n──────────────────────────────\r\n◯ main\r\n● worker · completed\r\n";
    let agy_details = "\x1b[2J\x1b[Hmain › Stuck Worker\r\nworked 3s · 1 steps · ID: sub-stuck\r\n──────────────────────────────\r\nStill stuck\r\n  (1–2 of 2 lines)\r\n↑/↓ navigate · esc back\r\n";

    for lane in [Deliverylane::Bus, Deliverylane::Operator] {
        // Claude persistent subagent view
        {
            let writes = Arc::new(Mutex::new(Vec::new()));
            let (output, _keepalive) = tokio::sync::broadcast::channel(32);
            let backend = Arc::new(HeadedViewFakeTerminal {
                output: output.clone(),
                writer: Arc::new(HeadedViewFakeWriter {
                    output: output.clone(),
                    writes: writes.clone(),
                    in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                    accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    exit_on_esc: false,
                    main_screen: "",
                    prompt_prefix: "❯",
                    footer_line: "● main",
                }),
            });
            let terminal = ScreenModelBackend::wrap(backend);
            output.send(claude_subagent.as_bytes().to_vec()).unwrap();
            wait_for_screen(&terminal, "worker · completed").await;

            let raw = ClaudeRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: Arc::new(ClaudeTurnCompletion::new(
                    Some("claude-t245-stuck".into()),
                    None,
                )),
            };
            let err = submit_via_raw_input(
                &raw,
                lane,
                "MUST_NOT_PASTE_CLAUDE",
                &|| false,
                Duration::from_millis(220),
            )
            .await
            .expect_err("persistent Claude subagent view must fail closed");
            assert!(
                nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
                "must return retryable pre-entry deferred error, got: {err}"
            );
            assert!(
                err.contains("subagent transcript view"),
                "expected non-input-view reason, got: {err}"
            );
            let recorded = writes.lock().unwrap();
            assert!(
                recorded.is_empty(),
                "no navigation or payload bytes: {recorded:?}"
            );
        }

        // Antigravity persistent details view
        {
            let writes = Arc::new(Mutex::new(Vec::new()));
            let (output, _keepalive) = tokio::sync::broadcast::channel(32);
            let backend = Arc::new(HeadedViewFakeTerminal {
                output: output.clone(),
                writer: Arc::new(HeadedViewFakeWriter {
                    output: output.clone(),
                    writes: writes.clone(),
                    in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                    accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    exit_on_esc: false,
                    main_screen: "",
                    prompt_prefix: ">",
                    footer_line: "? for shortcuts",
                }),
            });
            let terminal = ScreenModelBackend::wrap(backend);
            output.send(agy_details.as_bytes().to_vec()).unwrap();
            wait_for_screen(&terminal, "esc back").await;

            let raw = AntigravityRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: Arc::new(AntigravityTurnCompletion::new(
                    Some("agy-t245-stuck".into()),
                    None,
                )),
            };
            let err = submit_via_raw_input(
                &raw,
                lane,
                "MUST_NOT_PASTE_AGY",
                &|| false,
                Duration::from_millis(220),
            )
            .await
            .expect_err("persistent AGY details view must fail closed");
            assert!(
                nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
                "must return retryable pre-entry deferred error, got: {err}"
            );
            assert!(
                err.contains("subagent transcript view"),
                "expected non-input-view reason, got: {err}"
            );
            let recorded = writes.lock().unwrap();
            assert!(
                recorded.is_empty(),
                "no navigation or payload bytes: {recorded:?}"
            );
        }
    }
}

#[tokio::test]
async fn headed_delivery_running_ambiguous_and_unknown_views_emit_zero_keys() {
    let claude_running = "\x1b[2J\x1b[HRunning subagent...\r\n────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n────────────────────\r\nesc to stop · ↓ to manage\r\n◯ main\r\n● worker · running\r\n";
    let agy_ambiguous = "\x1b[2J\x1b[Hmain › Worker\r\nworked 3s · 1 steps · ID: sub-ambig\r\n────────────────────\r\nTranscript example:\r\n────────────────────\r\n> \r\n────────────────────\r\n\x1b[6;3H";
    let unknown_overlay =
        "\x1b[2J\x1b[HKeyboard Shortcuts Overlay\r\nCtrl+C  Cancel\r\nCtrl+L  Redraw\r\n";

    for lane in [Deliverylane::Bus, Deliverylane::Operator] {
        // 1. Running Claude subagent (`esc to stop`) -> immediate pre-entry defer, 0 bytes
        {
            let writes = Arc::new(Mutex::new(Vec::new()));
            let (output, _keepalive) = tokio::sync::broadcast::channel(32);
            let backend = Arc::new(HeadedViewFakeTerminal {
                output: output.clone(),
                writer: Arc::new(HeadedViewFakeWriter {
                    output: output.clone(),
                    writes: writes.clone(),
                    in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                    accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    exit_on_esc: true,
                    main_screen: "",
                    prompt_prefix: "❯",
                    footer_line: "● main",
                }),
            });
            let terminal = ScreenModelBackend::wrap(backend);
            output.send(claude_running.as_bytes().to_vec()).unwrap();
            wait_for_screen(&terminal, "worker · running").await;

            let raw = ClaudeRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: Arc::new(ClaudeTurnCompletion::new(
                    Some("claude-t245-running".into()),
                    None,
                )),
            };
            let err = submit_via_raw_input(
                &raw,
                lane,
                "MUST_NOT_WRITE",
                &|| false,
                Duration::from_millis(200),
            )
            .await
            .expect_err("running Claude subagent must fail closed without sending Esc");
            assert!(
                nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
                "expected pre-entry deferred error, got: {err}"
            );
            assert!(
                writes.lock().unwrap().is_empty(),
                "ZERO bytes may be written to running subagent view, got: {:?}",
                writes.lock().unwrap()
            );
        }

        // 2. Ambiguous AGY details repaint (quoted bordered composer, no nav/main footer) -> 0 bytes
        {
            let writes = Arc::new(Mutex::new(Vec::new()));
            let (output, _keepalive) = tokio::sync::broadcast::channel(32);
            let backend = Arc::new(HeadedViewFakeTerminal {
                output: output.clone(),
                writer: Arc::new(HeadedViewFakeWriter {
                    output: output.clone(),
                    writes: writes.clone(),
                    in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                    accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    exit_on_esc: true,
                    main_screen: "",
                    prompt_prefix: ">",
                    footer_line: "? for shortcuts",
                }),
            });
            let terminal = ScreenModelBackend::wrap(backend);
            output.send(agy_ambiguous.as_bytes().to_vec()).unwrap();
            wait_for_screen(&terminal, "Transcript example:").await;

            let raw = AntigravityRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: Arc::new(AntigravityTurnCompletion::new(
                    Some("agy-t245-ambig".into()),
                    None,
                )),
            };
            let err = submit_via_raw_input(
                &raw,
                lane,
                "MUST_NOT_WRITE",
                &|| false,
                Duration::from_millis(200),
            )
            .await
            .expect_err("ambiguous AGY details view must fail closed without sending Esc");
            assert!(
                nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
                "expected pre-entry deferred error, got: {err}"
            );
            assert!(
                writes.lock().unwrap().is_empty(),
                "ZERO bytes may be written to ambiguous details view, got: {:?}",
                writes.lock().unwrap()
            );
        }

        // 3. Unknown non-input overlay (no composer, no subagent chrome) -> 0 bytes
        {
            let writes = Arc::new(Mutex::new(Vec::new()));
            let (output, _keepalive) = tokio::sync::broadcast::channel(32);
            let backend = Arc::new(HeadedViewFakeTerminal {
                output: output.clone(),
                writer: Arc::new(HeadedViewFakeWriter {
                    output: output.clone(),
                    writes: writes.clone(),
                    in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    exit_on_esc: true,
                    main_screen: "",
                    prompt_prefix: ">",
                    footer_line: "? for shortcuts",
                }),
            });
            let terminal = ScreenModelBackend::wrap(backend);
            output.send(unknown_overlay.as_bytes().to_vec()).unwrap();
            wait_for_screen(&terminal, "Keyboard Shortcuts Overlay").await;

            let raw = AntigravityRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: Arc::new(AntigravityTurnCompletion::new(
                    Some("agy-t245-unknown".into()),
                    None,
                )),
            };
            let err = submit_via_raw_input(
                &raw,
                lane,
                "MUST_NOT_WRITE",
                &|| false,
                Duration::from_millis(120),
            )
            .await
            .expect_err("unknown non-input overlay must fail closed");
            assert!(
                nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
                "expected pre-entry deferred error, got: {err}"
            );
            assert!(
                writes.lock().unwrap().is_empty(),
                "ZERO bytes (no Esc, no paste) may be written to unknown overlay, got: {:?}",
                writes.lock().unwrap()
            );
        }
    }
}

#[tokio::test]
async fn headed_delivery_subagent_view_with_existing_draft_leaves_draft_untouched() {
    let subagent_with_draft = "\x1b[2J\x1b[HSubagent transcript\r\n────────────────────\r\n❯ human draft to subagent\r\n────────────────────\r\n◯ main\r\n● worker · completed\r\n";

    for lane in [Deliverylane::Bus, Deliverylane::Operator] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let backend = Arc::new(HeadedViewFakeTerminal {
            output: output.clone(),
            writer: Arc::new(HeadedViewFakeWriter {
                output: output.clone(),
                writes: writes.clone(),
                in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                exit_on_esc: true,
                main_screen: "",
                prompt_prefix: "❯",
                footer_line: "● main",
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output
            .send(subagent_with_draft.as_bytes().to_vec())
            .unwrap();
        wait_for_screen(&terminal, "human draft to subagent").await;

        let raw = ClaudeRawPtyInput {
            input: Arc::new(LivenessProbeInput { alive: true }),
            terminal: terminal.clone(),
            completion: Arc::new(ClaudeTurnCompletion::new(
                Some("claude-t245-draft".into()),
                None,
            )),
        };
        let err = submit_via_raw_input(
            &raw,
            lane,
            "DO_NOT_OVERWRITE_DRAFT",
            &|| false,
            Duration::from_millis(200),
        )
        .await
        .expect_err("subagent view with active draft must hold without switching or clearing");
        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "expected pre-entry deferred error, got: {err}"
        );
        assert!(
            err.contains("active draft"),
            "error must report active draft protection, got: {err}"
        );
        assert!(
            writes.lock().unwrap().is_empty(),
            "ZERO bytes (no Esc, no clear, no paste) may be written when draft exists, got: {:?}",
            writes.lock().unwrap()
        );
        assert!(
            terminal.contents().contains("human draft to subagent"),
            "existing draft in subagent view must remain untouched"
        );
    }
}

#[tokio::test]
async fn headed_delivery_main_view_delivers_with_zero_extra_escape() {
    let claude_main_quoted = "\x1b[2J\x1b[HQuoted: Message @worker… and ◯ main and esc to return to team lead\r\n──────────────────────────────\r\n❯ \r\n──────────────────────────────\r\n● main\r\n◯ worker · completed\r\n\x1b[3;3H";
    let agy_main_literal = "\x1b[2J\x1b[Hmain › Codebase Researcher\r\nworked 8s · 3 steps · ID: sub-42\r\n──────────────────────────────\r\n> \r\n──────────────────────────────\r\n? for shortcuts     auto · model\r\n\x1b[4;3H";

    for lane in [Deliverylane::Bus, Deliverylane::Operator] {
        // Claude main view
        {
            let writes = Arc::new(Mutex::new(Vec::new()));
            let (output, _keepalive) = tokio::sync::broadcast::channel(32);
            let accepted = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let backend = Arc::new(HeadedViewFakeTerminal {
                output: output.clone(),
                writer: Arc::new(HeadedViewFakeWriter {
                    output: output.clone(),
                    writes: writes.clone(),
                    in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    accepted: accepted.clone(),
                    exit_on_esc: false,
                    main_screen: claude_main_quoted,
                    prompt_prefix: "❯",
                    footer_line: "● main",
                }),
            });
            let terminal = ScreenModelBackend::wrap(backend);
            output.send(claude_main_quoted.as_bytes().to_vec()).unwrap();
            wait_for_screen(&terminal, "worker · completed").await;

            let raw = ClaudeRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: Arc::new(ClaudeTurnCompletion::new(
                    Some("claude-t245-main".into()),
                    None,
                )),
            };
            let accepted_probe = accepted.clone();
            let admission = submit_via_raw_input(
                &raw,
                lane,
                "normal claude main delivery",
                &move || accepted_probe.load(std::sync::atomic::Ordering::SeqCst),
                Duration::from_secs(2),
            )
            .await
            .expect("Claude main view must deliver normally");
            assert_eq!(
                admission,
                nexus_contracts::OperatorPromptAdmission::Submitted
            );
            let recorded = writes.lock().unwrap();
            assert!(
                !recorded.iter().any(|b| b.as_slice() == b"\x1b"),
                "ZERO Esc keys may be sent on Claude main view, got: {recorded:?}"
            );
            assert!(
                recorded
                    .iter()
                    .any(|b| String::from_utf8_lossy(b).contains("normal claude main delivery")),
                "Claude main delivery must paste payload"
            );
        }

        // Antigravity main view with literal breadcrumb example
        {
            let writes = Arc::new(Mutex::new(Vec::new()));
            let (output, _keepalive) = tokio::sync::broadcast::channel(32);
            let accepted = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let backend = Arc::new(HeadedViewFakeTerminal {
                output: output.clone(),
                writer: Arc::new(HeadedViewFakeWriter {
                    output: output.clone(),
                    writes: writes.clone(),
                    in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    accepted: accepted.clone(),
                    exit_on_esc: false,
                    main_screen: agy_main_literal,
                    prompt_prefix: ">",
                    footer_line: "? for shortcuts     auto · model",
                }),
            });
            let terminal = ScreenModelBackend::wrap(backend);
            output.send(agy_main_literal.as_bytes().to_vec()).unwrap();
            wait_for_screen(&terminal, "? for shortcuts").await;

            let raw = AntigravityRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: Arc::new(AntigravityTurnCompletion::new(
                    Some("agy-t245-main".into()),
                    None,
                )),
            };
            let accepted_probe = accepted.clone();
            let admission = submit_via_raw_input(
                &raw,
                lane,
                "normal agy main delivery",
                &move || accepted_probe.load(std::sync::atomic::Ordering::SeqCst),
                Duration::from_secs(2),
            )
            .await
            .expect("AGY main view with literal breadcrumb must deliver normally");
            assert_eq!(
                admission,
                nexus_contracts::OperatorPromptAdmission::Submitted
            );
            let recorded = writes.lock().unwrap();
            assert!(
                !recorded.iter().any(|b| b.as_slice() == b"\x1b"),
                "ZERO Esc keys may be sent on AGY main view, got: {recorded:?}"
            );
            assert!(
                recorded
                    .iter()
                    .any(|b| String::from_utf8_lossy(b).contains("normal agy main delivery")),
                "AGY main delivery must paste payload"
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headed_delivery_subagent_view_never_reaches_mux_fenced_or_ordinary_write() {
    use nexus_mux::transport::MuxListener;
    use nexus_mux::{
        mux_socket_path, read_client_frame, write_host_frame, write_manifest, ClientFrame,
        HostFrame, MuxManifest, PROTOCOL_VERSION,
    };

    let subagent_screen = "\x1b[2J\x1b[HSubagent transcript\r\n──────────────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n──────────────────────────────\r\n◯ main\r\n● worker · completed\r\n";

    for (lane, suffix) in [
        (Deliverylane::Bus, "bus"),
        (Deliverylane::Operator, "op"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let sid = format!("s_t245_v2_reject_{suffix}");
        let token = "tok-t245-v2-reject";
        let socket_path = mux_socket_path(dir.path(), &sid);
        let manifest = MuxManifest {
            session_id: sid.clone(),
            pid: std::process::id(),
            child_pid: Some(4803),
            scope_unit: None,
            socket_path: socket_path.clone(),
            token: token.to_owned(),
            protocol_version: PROTOCOL_VERSION,
            cols: 120,
            rows: 30,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        };
        write_manifest(dir.path(), &manifest).unwrap();

        let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<()>();
        let fenced_writes = Arc::new(Mutex::new(Vec::<(u64, Vec<u8>)>::new()));
        let ordinary_writes = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let mut listener = MuxListener::bind(&socket_path).unwrap();

        let server_fenced = fenced_writes.clone();
        let server_ordinary = ordinary_writes.clone();
        let server_sid = sid.clone();
        let initial_bytes = subagent_screen.as_bytes().to_vec();
        let server = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            let (mut r, mut w) = tokio::io::split(stream);
            let _ = read_client_frame(&mut r).await.unwrap();
            write_host_frame(
                &mut w,
                &HostFrame::Hello {
                    session_id: server_sid,
                    protocol_version: PROTOCOL_VERSION,
                    cols: 120,
                    rows: 30,
                    child_pid: Some(4803),
                    child_alive: true,
                },
            )
            .await
            .unwrap();
            write_host_frame(
                &mut w,
                &HostFrame::Snapshot {
                    seq: 1,
                    viewer_input_seq: 0,
                    viewer_key_seq: 0,
                    cols: 120,
                    rows: 30,
                    bytes: initial_bytes,
                },
            )
            .await
            .unwrap();
            loop {
                tokio::select! {
                    frame = read_client_frame(&mut r) => {
                        match frame {
                            Ok(ClientFrame::FencedInput {
                                request_id,
                                expected_viewer_seq,
                                data,
                            }) => {
                                server_fenced
                                    .lock()
                                    .unwrap()
                                    .push((expected_viewer_seq, data));
                                let _ = write_host_frame(
                                    &mut w,
                                    &HostFrame::FencedInputResult {
                                        request_id,
                                        applied: false,
                                        viewer_input_seq: 1,
                                        viewer_key_seq: 1,
                                    },
                                )
                                .await;
                            }
                            Ok(ClientFrame::Input(bytes)) => {
                                server_ordinary.lock().unwrap().push(bytes);
                            }
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                    _ = &mut done_rx => break,
                }
            }
        });

        let mux = Arc::new(MuxHarness::adopt(dir.path(), &sid).await.unwrap());
        let terminal = ScreenModelBackend::wrap(mux.clone());
        wait_for_screen(&terminal, "worker · completed").await;

        let raw = ClaudeRawPtyInput {
            input: mux.clone(),
            terminal: terminal.clone(),
            completion: Arc::new(ClaudeTurnCompletion::new(
                Some(format!("claude-t245-v2-{suffix}")),
                None,
            )),
        };
        let err = submit_via_raw_input(
            &raw,
            lane,
            "MUST_NOT_FALL_THROUGH",
            &|| false,
            Duration::from_secs(2),
        )
        .await
        .expect_err("subagent view must hold before any mux write");

        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "v2 host rejection ({suffix}) must return pre-entry deferred error, got: {err}"
        );
        assert!(
            fenced_writes.lock().unwrap().is_empty(),
            "subagent view ({suffix}) must not send even a fenced Escape"
        );
        assert!(
            ordinary_writes.lock().unwrap().is_empty(),
            "v2 host rejection ({suffix}) must NEVER fall through to ordinary ClientFrame::Input, got: {:?}",
            ordinary_writes.lock().unwrap()
        );

        let _ = done_tx.send(());
        mux.detach();
        let _ = server.await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headed_delivery_native_repaint_keeps_non_input_view_untouched() {
    let completed_subagent = "\x1b[2J\x1b[HSubagent transcript\r\n──────────────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n──────────────────────────────\r\n◯ main\r\n● worker · completed\r\n";
    let running_subagent = "\x1b[2J\x1b[HRunning subagent...\r\n──────────────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n──────────────────────────────\r\nesc to stop · ↓ to manage\r\n◯ main\r\n● worker · running\r\n";

    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let backend = Arc::new(HeadedViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(HeadedViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            exit_on_esc: true,
            main_screen: "",
            prompt_prefix: "❯",
            footer_line: "● main",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output.send(completed_subagent.as_bytes().to_vec()).unwrap();
    wait_for_screen(&terminal, "worker · completed").await;

    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-t245-repaint".into()),
        None,
    ));
    let raw = Arc::new(ClaudeRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: terminal.clone(),
        completion: completion.clone(),
    });

    // View classification is read-only: even a held raw-write lane must not delay the
    // completed-view refusal. Bound the holder independently so a failing test cannot leak it.
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let completion_for_lock = completion.clone();
    let lock_holder = std::thread::spawn(move || {
        let _lane_guard = completion_for_lock.raw_write_lane.lock().unwrap();
        locked_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(3));
    });
    locked_rx.recv_timeout(Duration::from_secs(1)).unwrap();

    let raw_for_task = raw.clone();
    let mut delivery = tokio::spawn(async move {
        submit_via_raw_input(
            raw_for_task.as_ref(),
            Deliverylane::Bus,
            "MUST_NOT_NAVIGATE_COMPLETED_VIEW",
            &|| false,
            Duration::from_secs(2),
        )
        .await
    });
    let completed_result = tokio::time::timeout(Duration::from_millis(500), &mut delivery).await;
    if completed_result.is_err() {
        delivery.abort();
    }
    // Always release and join before asserting the result, including its timeout failure path.
    let _ = release_tx.send(());
    lock_holder.join().unwrap();
    if completed_result.is_err() {
        let _ = tokio::time::timeout(Duration::from_secs(1), delivery).await;
        panic!("non-input-view refusal must not wait for the raw-write lane");
    }
    let err = completed_result
        .unwrap()
        .unwrap()
        .expect_err("completed transcript must defer without navigation");
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_some());
    assert!(writes.lock().unwrap().is_empty());

    output.send(running_subagent.as_bytes().to_vec()).unwrap();
    wait_for_screen(&terminal, "esc to stop").await;
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        submit_via_raw_input(
            raw.as_ref(),
            Deliverylane::Bus,
            "MUST_NOT_NAVIGATE_RUNNING_VIEW",
            &|| false,
            Duration::from_secs(1),
        ),
    )
    .await
    .expect("running transcript refusal is bounded")
    .expect_err("native repaint to running subagent still forbids navigation");
    assert!(nexus_pty::parse_headed_pre_entry_deferred(&err).is_some());
    assert!(
        writes.lock().unwrap().is_empty(),
        "completed and running views both emit zero keys: {:?}",
        writes.lock().unwrap()
    );
}

#[tokio::test]
async fn busy_headed_claude_subagent_view_holds_without_sending_escape() {
    use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;

    let completed_subagent = "\x1b[2J\x1b[HSubagent transcript\r\n──────────────────────────────\r\n❯ \x1b[2mMessage @worker…\x1b[0m\r\n──────────────────────────────\r\n◯ main\r\n● worker · completed\r\n";

    let writes = Arc::new(Mutex::new(Vec::new()));
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let backend = Arc::new(HeadedViewFakeTerminal {
        output: output.clone(),
        writer: Arc::new(HeadedViewFakeWriter {
            output: output.clone(),
            writes: writes.clone(),
            in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            accepted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            exit_on_esc: true,
            main_screen: "",
            prompt_prefix: "❯",
            footer_line: "● main",
        }),
    });
    let terminal = ScreenModelBackend::wrap(backend);
    output.send(completed_subagent.as_bytes().to_vec()).unwrap();
    wait_for_screen(&terminal, "worker · completed").await;

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "active turn", 1)],
        Some(1),
        true,
    );
    assert!(completion.has_open_turn());

    let raw = Arc::new(ClaudeRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: terminal.clone(),
        completion: completion.clone(),
    });

    let err = submit_via_raw_input(
        raw.as_ref(),
        Deliverylane::Bus,
        "MUST_NOT_SEND_ESC_WHILE_TURN_OPEN",
        &|| false,
        Duration::from_secs(2),
    )
    .await
    .expect_err(
        "bus delivery while a headed Claude turn is open must hold instead of sending Escape",
    );
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
        "expected pre-entry deferred error, got: {err}"
    );
    assert!(
        writes.lock().unwrap().is_empty(),
        "ZERO bytes (never Escape) may be written to a busy headed Claude in a subagent view, got: {:?}",
        writes.lock().unwrap()
    );
}

/// Synthetic transport regression only; provider observation is qualified separately.
#[tokio::test]
async fn busy_headed_claude_main_composer_types_without_escape_or_turn_stop() {
    for lane in [Deliverylane::Bus, Deliverylane::Operator] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let accepted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let main_screen = "\x1b[2J\x1b[HWorking on main turn\r\n──────────────────────────────\r\n❯ \r\n──────────────────────────────\r\n  ⏵⏵ bypass permissions on · esc to interrupt · ↓ to manage\r\n\x1b[3;3H";
        let backend = Arc::new(HeadedViewFakeTerminal {
            output: output.clone(),
            writer: Arc::new(HeadedViewFakeWriter {
                output: output.clone(),
                writes: writes.clone(),
                in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                accepted: accepted.clone(),
                // An accidental Escape is recorded and cannot produce a successful test.
                exit_on_esc: false,
                main_screen,
                prompt_prefix: "❯",
                footer_line: "  ⏵⏵ bypass permissions on · esc to interrupt · ↓ to manage",
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output.send(main_screen.as_bytes().to_vec()).unwrap();
        wait_for_screen(&terminal, "esc to interrupt").await;
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        completion.observe_hooks(
            &[native_hook("UserPromptSubmit", "active main turn", 1)],
            Some(1),
            true,
        );
        assert!(completion.has_open_turn());
        let raw = ClaudeRawPtyInput {
            input: Arc::new(LivenessProbeInput { alive: true }),
            terminal,
            completion: completion.clone(),
        };
        let accepted_probe = accepted.clone();
        let admission = tokio::time::timeout(
            Duration::from_secs(2),
            submit_via_raw_input(
                &raw,
                lane,
                "T543_CLAUDE_QUEUED_WITHOUT_INTERRUPTION",
                &move || accepted_probe.load(std::sync::atomic::Ordering::SeqCst),
                Duration::from_millis(700),
            ),
        )
        .await
        .expect("main turn need not finish before the native input write")
        .expect("busy Claude main composer accepts queued input");
        assert_eq!(
            admission,
            nexus_contracts::OperatorPromptAdmission::Submitted
        );
        assert!(
            completion.has_open_turn(),
            "delivery must not close or cancel the main turn"
        );
        let recorded = writes.lock().unwrap();
        assert!(recorded.iter().any(|bytes| {
            String::from_utf8_lossy(bytes).contains("T543_CLAUDE_QUEUED_WITHOUT_INTERRUPTION")
        }));
        assert_eq!(
            recorded
                .iter()
                .filter(|bytes| bytes.as_slice() == b"\r")
                .count(),
            1
        );
        assert_eq!(
            recorded
                .iter()
                .filter(|bytes| bytes.starts_with(b"\x1b[200~"))
                .count(),
            1
        );
        assert!(!recorded.iter().any(|bytes| bytes.as_slice() == b"\x1b"));
        assert!(!recorded.iter().any(|bytes| bytes.as_slice() == b"\x03"));
    }
}

/// AGY has its own native hook and composer; no Claude turn-state inference is used.
#[tokio::test]
async fn busy_headed_agy_main_composer_types_without_escape_or_turn_stop() {
    use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
    use nexus_harness_antigravity::native::transcript::parse_hook_record as agy_hook;

    for lane in [Deliverylane::Bus, Deliverylane::Operator] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(32);
        let accepted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let main_screen = "\x1b[2J\x1b[HWorking on main turn\r\n──────────────────────────────\r\n> \r\n──────────────────────────────\r\n? for shortcuts · auto · esc to interrupt\r\n\x1b[3;3H";
        let backend = Arc::new(HeadedViewFakeTerminal {
            output: output.clone(),
            writer: Arc::new(HeadedViewFakeWriter {
                output: output.clone(),
                writes: writes.clone(),
                in_subagent_view: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                accepted: accepted.clone(),
                exit_on_esc: false,
                main_screen,
                prompt_prefix: ">",
                footer_line: "? for shortcuts · auto · esc to interrupt",
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend);
        output.send(main_screen.as_bytes().to_vec()).unwrap();
        wait_for_screen(&terminal, "esc to interrupt").await;
        let completion = Arc::new(AntigravityTurnCompletion::new(
            Some("conv-t543".into()),
            None,
        ));
        let start = agy_hook(
            &serde_json::json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": "conv-t543",
                    "invocationNum": 0,
                    "lastUserInput": "active main turn"
                }
            }),
            1,
        );
        completion.observe_hooks(&[start], Some(1), true);
        assert!(completion.has_open_turn());
        let raw = AntigravityRawPtyInput {
            input: Arc::new(LivenessProbeInput { alive: true }),
            terminal,
            completion: completion.clone(),
        };
        let accepted_probe = accepted.clone();
        let admission = tokio::time::timeout(
            Duration::from_secs(2),
            submit_via_raw_input(
                &raw,
                lane,
                "T543_AGY_QUEUED_WITHOUT_INTERRUPTION",
                &move || accepted_probe.load(std::sync::atomic::Ordering::SeqCst),
                Duration::from_millis(700),
            ),
        )
        .await
        .expect("main turn need not finish before the native input write")
        .expect("busy AGY main composer accepts queued input");
        assert_eq!(
            admission,
            nexus_contracts::OperatorPromptAdmission::Submitted
        );
        assert!(
            completion.has_open_turn(),
            "delivery must not close or cancel the main turn"
        );
        let recorded = writes.lock().unwrap();
        assert!(recorded.iter().any(|bytes| {
            String::from_utf8_lossy(bytes).contains("T543_AGY_QUEUED_WITHOUT_INTERRUPTION")
        }));
        assert_eq!(
            recorded
                .iter()
                .filter(|bytes| bytes.as_slice() == b"\r")
                .count(),
            1
        );
        assert_eq!(
            recorded
                .iter()
                .filter(|bytes| bytes.starts_with(b"\x1b[200~"))
                .count(),
            1
        );
        assert!(!recorded.iter().any(|bytes| bytes.as_slice() == b"\x1b"));
        assert!(!recorded.iter().any(|bytes| bytes.as_slice() == b"\x03"));
    }
}

#[cfg(unix)]
#[test]
fn desktop_cli_follows_verified_current_across_swaps() {
    use std::os::unix::fs::symlink;
    let home = tempfile::tempdir().unwrap();
    let base = home.path().canonicalize().unwrap();
    let current = base.join("current");
    let active = base.join("desktop-057-next-demo");
    let next = base.join("desktop-058-next-demo");
    let binary = active.join("runtime/bin/nexus");
    let alias = current.join("runtime/bin/nexus");
    for release in [&active, &next] {
        std::fs::create_dir_all(release.join("runtime/bin")).unwrap();
        std::fs::write(release.join("runtime/bin/nexus"), b"fixture").unwrap();
    }
    let exe = binary.to_str().unwrap();
    assert_eq!(launch_cli(exe), exe);
    symlink(&active, &current).unwrap();
    let env = with_nexus_cli_path(Vec::new(), exe);
    let captured = Path::new(&env.iter().find(|(key, _)| key == "NEXUS_CLI").unwrap().1);
    assert_eq!(captured, alias);
    let bus = codex_appserver_bus_mcp(exe, "demo", "sample", "test");
    assert_eq!(Path::new(&bus.command), alias);
    let path = &env.iter().find(|(key, _)| key == "PATH").unwrap().1;
    assert_eq!(
        std::env::split_paths(path).next(),
        alias.parent().map(Path::to_owned)
    );
    let stable = alias.parent().unwrap().display();
    let raw = binary.parent().unwrap().display();
    let inherited = format!("{stable}:/usr/bin:{raw}:{stable}:/bin");
    assert_eq!(
        launch_path(alias.to_str().unwrap(), exe, &inherited).unwrap(),
        format!("{stable}:/usr/bin:/bin")
    );
    for target in [&next, &active] {
        symlink(target, base.join("stage")).unwrap();
        std::fs::rename(base.join("stage"), &current).unwrap();
        assert_eq!(
            captured.canonicalize().unwrap(),
            target.join("runtime/bin/nexus")
        );
        if target == &next {
            assert_eq!(launch_cli(exe), exe);
        }
    }
    assert_eq!(launch_cli("/opt/nexus/bin/nexus"), "/opt/nexus/bin/nexus");
}

#[test]
fn identity_env_validation_requires_full_nexus_vars_and_falls_back_name_to_agent_id() {
    let sid = SessionId("s_t1864_id_env".into());
    let env = nexus_runtime_env_with_home(
        &sid,
        "a_sup_triage",
        Some("triage"),
        "default",
        "ck_secret_key",
        "claude",
        Some("/tmp/nexus-home"),
    );
    validate_nexus_identity_env(&env, &sid.0, "a_sup_triage")
        .expect("full identity env must validate cleanly");

    // When name is omitted/empty, NEXUS_NAME falls back to agent_id so it is never missing.
    let env_unnamed = nexus_runtime_env_with_home(
        &sid,
        "a_sup_triage",
        None,
        "default",
        "ck_secret_key",
        "claude",
        None,
    );
    validate_nexus_identity_env(&env_unnamed, &sid.0, "a_sup_triage")
        .expect("agent_id fallback must keep NEXUS_NAME populated");
    assert_eq!(
        env_unnamed
            .iter()
            .find(|(k, _)| k == "NEXUS_NAME")
            .map(|(_, v)| v.as_str()),
        Some("a_sup_triage")
    );

    // Dropping NEXUS_CLIENT_KEY or NEXUS_NAME must fail closed before spawn.
    let mut incomplete = env.clone();
    incomplete.retain(|(k, _)| k != "NEXUS_CLIENT_KEY");
    let err = validate_nexus_identity_env(&incomplete, &sid.0, "a_sup_triage")
        .expect_err("missing NEXUS_CLIENT_KEY must be rejected fail-closed");
    assert!(err.contains("NEXUS_CLIENT_KEY"));

    let mut wrong_session = env;
    wrong_session.retain(|(k, _)| k != "NEXUS_SESSION_ID");
    wrong_session.push(("NEXUS_SESSION_ID".into(), "s_other".into()));
    let err = validate_nexus_identity_env(&wrong_session, &sid.0, "a_sup_triage")
        .expect_err("session mismatch must be rejected fail-closed");
    assert!(err.contains("NEXUS_SESSION_ID mismatch"));
}
