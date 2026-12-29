// Integration tests for boot-time exact-session prompt waiting (event-driven, zero polling)
// and idempotent failed-prompt retry with the exact same `clientMessageId`.
#![recursion_limit = "256"]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::Config;
use nexus_contracts::ports::{AgentTurnExecutionPort, PortResult};
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, NexusBatch,
    RemoveRequest, RemoveResponse, SessionId, SpawnRequest, SpawnResponse, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{AgentRuntimes, CommandIntents};
use nexus_store::Store;
use serde_json::json;

#[cfg(unix)]
#[path = "support/shared_native_fixture.rs"]
mod native_fixture;

struct RecordingTurnExec {
    delivered: Mutex<Vec<(String, String)>>,
}

impl RecordingTurnExec {
    fn new() -> Self {
        Self {
            delivered: Mutex::new(Vec::new()),
        }
    }

    fn delivered(&self) -> Vec<(String, String)> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait]
impl AgentTurnExecutionPort for RecordingTurnExec {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unreachable!("launch not used in boot_prompt_wait_and_retry tests")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unreachable!("remove not used in boot_prompt_wait_and_retry tests")
    }

    async fn prompt(&self, recipient: &SessionId, text: String) -> PortResult<()> {
        self.delivered
            .lock()
            .unwrap()
            .push((recipient.0.clone(), text));
        Ok(())
    }
}

fn operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

async fn wired_state(exec: Arc<RecordingTurnExec>, boot_wait_window: Duration) -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_with_turn_exec(store, &Config::default(), exec)
        .with_boot_prompt_wait_window(boot_wait_window);
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

async fn seed_booting_agent(state: &AppState, agent_id: &str, session_id: &str, name: &str) {
    let ts = nexus_common::now();
    let started_at = ts.saturating_sub(1_000);
    state
        .store
        .identity_conn()
        .execute_batch(&format!(
            "INSERT INTO agents (agent_id,project,name,tier,created_at) VALUES ('{agent_id}','default','{name}','agent',{started_at});
             INSERT INTO agent_runtimes (runtime_id,agent_id,harness,active,started_at,stopped_at) VALUES ('{session_id}','{agent_id}','other',0,{started_at},{ts});"
        ))
        .await
        .unwrap();
    state
        .store
        .conn
        .execute_batch(&format!(
            "INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,created_at) VALUES ('{session_id}','{agent_id}','{name}','other','agent','agent','default',{started_at});"
        ))
        .await
        .unwrap();
}

async fn enqueue_prompt(
    state: &AppState,
    command_id: &str,
    agent_id: &str,
    expected_session_id: &str,
    name: &str,
    text: &str,
    client_message_id: &str,
    retry_failed: bool,
) -> nexus_contracts::DaemonIpcResponse {
    daemon_ipc::handle_request(
        state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: format!("req_{command_id}_{retry_failed}"),
            caller: Some(operator_caller()),
            call: DaemonIpcCall::Enqueue {
                command_id: command_id.into(),
                kind: "harness.prompt".into(),
                params: json!({
                    "name": name,
                    "agentId": agent_id,
                    "expectedSessionId": expected_session_id,
                    "text": text,
                    "clientMessageId": client_message_id,
                }),
                idempotency_key: Some(client_message_id.into()),
                retry_failed,
            },
        },
    )
    .await
}

async fn wait_for_status(
    state: &AppState,
    command_id: &str,
    expected: &str,
    timeout: Duration,
) -> nexus_store::repos::CommandIntentRow {
    let deadline = Instant::now() + timeout;
    loop {
        let row = CommandIntents::new(&state.store)
            .get(command_id)
            .await
            .unwrap()
            .unwrap();
        if row.status == expected {
            return row;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {command_id} to reach status={expected}, last status={} error={:?}",
            row.status,
            row.error_json
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn boot_time_prompt_waits_pending_and_delivers_immediately_on_runtime_ready_event() {
    let exec = Arc::new(RecordingTurnExec::new());
    // Production window is >= 30s; verify prompt stays pending (never failed) while booting
    // and wakes immediately (< 1s) when the runtime activates, with zero readiness polling.
    let state = wired_state(exec.clone(), Duration::from_secs(30)).await;
    seed_booting_agent(&state, "a_triage", "s_triage_1", "triage").await;

    let worker = command_worker::spawn(state.clone());

    let res = enqueue_prompt(
        &state,
        "cmd_boot_1",
        "a_triage",
        "s_triage_1",
        "triage",
        "hehllo",
        "lens:nexus:triage:boot-1",
        false,
    )
    .await;
    assert!(res.error.is_none(), "{:?}", res.error);

    // Wait 250ms while agent is still booting: row MUST remain `pending`, NEVER `error`,
    // and attempts MUST NOT spin (at most 1 initial pre-entry check before boot-wait hold).
    tokio::time::sleep(Duration::from_millis(250)).await;
    let during_boot = CommandIntents::new(&state.store)
        .get("cmd_boot_1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        during_boot.status, "pending",
        "boot-time prompt must stay pending while agent boots, not fail: {:?}",
        during_boot.error_json
    );
    assert!(
        during_boot.attempts <= 1,
        "boot-wait must not poll/spin while waiting for runtime activation (attempts={})",
        during_boot.attempts
    );
    assert!(exec.delivered().is_empty());

    // Now simulate the agent finishing startup and activating its runtime.
    let ready_at = Instant::now();
    AgentRuntimes::new(&state.store)
        .set_active("s_triage_1", true)
        .await
        .unwrap();

    // Prompt MUST wake via runtime_activated event and deliver promptly (well under 30s!).
    let done = wait_for_status(&state, "cmd_boot_1", "done", Duration::from_secs(3)).await;
    assert!(
        ready_at.elapsed() < Duration::from_secs(2),
        "expected event-driven delivery right after ready, took {:?}",
        ready_at.elapsed()
    );
    assert_eq!(done.status, "done");
    assert_eq!(
        exec.delivered(),
        vec![("s_triage_1".to_string(), "hehllo".to_string())]
    );

    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
}

#[tokio::test]
async fn mismatched_active_session_still_fails_immediately_without_waiting() {
    let exec = Arc::new(RecordingTurnExec::new());
    let state = wired_state(exec.clone(), Duration::from_secs(30)).await;
    state
        .store
        .identity_conn()
        .execute_batch(
            "INSERT INTO agents (agent_id,project,name,tier,created_at) VALUES ('a_triage','default','triage','agent',1);
             INSERT INTO agent_runtimes (runtime_id,agent_id,harness,active,started_at) VALUES ('s_live','a_triage','other',1,1);",
        )
        .await
        .unwrap();
    state
        .store
        .conn
        .execute_batch(
            "INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,created_at) VALUES ('s_live','a_triage','triage','other','agent','agent','default',1);",
        )
        .await
        .unwrap();

    let worker = command_worker::spawn(state.clone());
    let started = Instant::now();
    let res = enqueue_prompt(
        &state,
        "cmd_mismatch",
        "a_triage",
        "s_wrong",
        "triage",
        "wrong session",
        "lens:nexus:triage:mismatch-1",
        false,
    )
    .await;
    assert!(res.error.is_none(), "{:?}", res.error);

    let failed = wait_for_status(&state, "cmd_mismatch", "error", Duration::from_secs(2)).await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "mismatched active session must fail immediately, took {:?}",
        started.elapsed()
    );
    let err: serde_json::Value =
        serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err["code"], codes::INVALID_PARAMS);
    assert!(exec.delivered().is_empty());

    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
}

#[tokio::test]
async fn boot_wait_fails_fast_if_different_session_activates_and_fails_after_window_if_never_ready()
{
    let exec = Arc::new(RecordingTurnExec::new());
    let state = wired_state(exec.clone(), Duration::from_millis(220)).await;
    seed_booting_agent(&state, "a_triage", "s_old", "triage").await;
    seed_booting_agent(&state, "a_never", "s_never", "never").await;

    let worker = command_worker::spawn(state.clone());

    // 1. Prompt waiting for s_old wakes and fails immediately when s_replacement activates for a_triage.
    assert!(enqueue_prompt(
        &state,
        "cmd_rebound",
        "a_triage",
        "s_old",
        "triage",
        "wait for old",
        "cm_rebound",
        false,
    )
    .await
    .error
    .is_none());

    // 2. Prompt waiting for s_never stays pending until the boot wait window elapses, then fails.
    assert!(enqueue_prompt(
        &state,
        "cmd_timeout",
        "a_never",
        "s_never",
        "never",
        "never ready",
        "cm_timeout",
        false,
    )
    .await
    .error
    .is_none());

    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        CommandIntents::new(&state.store)
            .get("cmd_rebound")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    assert_eq!(
        CommandIntents::new(&state.store)
            .get("cmd_timeout")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );

    // Activate a DIFFERENT runtime for a_triage -> cmd_rebound must fail fast!
    let ts = nexus_common::now();
    state
        .store
        .conn
        .execute_batch(&format!(
            "INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,created_at) VALUES ('s_replacement','a_triage','triage-new','other','agent','agent','default',{ts});"
        ))
        .await
        .unwrap();
    AgentRuntimes::new(&state.store)
        .create(nexus_store::repos::NewAgentRuntime {
            runtime_id: "s_replacement".into(),
            agent_id: "a_triage".into(),
            harness: "other".into(),
            cwd: None,
            transport: None,
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let rebound_failed =
        wait_for_status(&state, "cmd_rebound", "error", Duration::from_secs(2)).await;
    let rebound_err: serde_json::Value =
        serde_json::from_str(rebound_failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(rebound_err["code"], codes::INVALID_PARAMS);

    // cmd_timeout fails once the 220ms boot wait window expires.
    let timed_out = wait_for_status(&state, "cmd_timeout", "error", Duration::from_secs(3)).await;
    let timeout_err: serde_json::Value =
        serde_json::from_str(timed_out.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(timeout_err["code"], codes::INVALID_PARAMS);
    assert!(exec.delivered().is_empty());

    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
}

#[tokio::test]
async fn retry_failed_prompt_reuses_exact_client_message_id_with_zero_duplicates() {
    let exec = Arc::new(RecordingTurnExec::new());
    let state = wired_state(exec.clone(), Duration::from_millis(120)).await;
    seed_booting_agent(&state, "a_triage", "s_triage_1", "triage").await;

    let worker = command_worker::spawn(state.clone());

    // Enqueue while booting; let the short 120ms boot wait expire so the row becomes `error`.
    let first = enqueue_prompt(
        &state,
        "cmd_retry_1",
        "a_triage",
        "s_triage_1",
        "triage",
        "hehllo retry",
        "lens:nexus:triage:retry-cmid",
        false,
    )
    .await;
    assert!(first.error.is_none(), "{:?}", first.error);
    let failed = wait_for_status(&state, "cmd_retry_1", "error", Duration::from_secs(2)).await;
    let failed_rev = failed.revision;

    // Without retry_failed=true, idempotent replay returns the existing failed row unchanged.
    let replay = enqueue_prompt(
        &state,
        "cmd_retry_unused_1",
        "a_triage",
        "s_triage_1",
        "triage",
        "hehllo retry",
        "lens:nexus:triage:retry-cmid",
        false,
    )
    .await;
    assert!(replay.error.is_none(), "{:?}", replay.error);
    let replay_res = replay.result.unwrap();
    assert_eq!(replay_res["commandId"], "cmd_retry_1");
    assert_eq!(replay_res["status"], "error");

    // Now bring the agent online and click Retry with the EXACT SAME clientMessageId.
    AgentRuntimes::new(&state.store)
        .set_active("s_triage_1", true)
        .await
        .unwrap();

    let retried = enqueue_prompt(
        &state,
        "cmd_retry_unused_2",
        "a_triage",
        "s_triage_1",
        "triage",
        "hehllo retry",
        "lens:nexus:triage:retry-cmid",
        true,
    )
    .await;
    assert!(retried.error.is_none(), "{:?}", retried.error);
    let retried_res = retried.result.unwrap();
    assert_eq!(retried_res["commandId"], "cmd_retry_1");
    assert!(retried_res["revision"].as_i64().unwrap() > failed_rev);

    let done = wait_for_status(&state, "cmd_retry_1", "done", Duration::from_secs(3)).await;
    assert_eq!(done.status, "done");
    assert_eq!(
        exec.delivered(),
        vec![("s_triage_1".to_string(), "hehllo retry".to_string())]
    );

    // Re-sending retry_failed=true AFTER delivery MUST NOT re-run or duplicate!
    let duplicate_retry = enqueue_prompt(
        &state,
        "cmd_retry_unused_3",
        "a_triage",
        "s_triage_1",
        "triage",
        "hehllo retry",
        "lens:nexus:triage:retry-cmid",
        true,
    )
    .await;
    assert!(
        duplicate_retry.error.is_none(),
        "{:?}",
        duplicate_retry.error
    );
    let dup_res = duplicate_retry.result.unwrap();
    assert_eq!(dup_res["commandId"], "cmd_retry_1");
    assert_eq!(dup_res["status"], "done");

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        exec.delivered().len(),
        1,
        "retry on already-delivered clientMessageId must never send a duplicate"
    );

    // Verify only ONE command_intents row exists for that clientMessageId.
    let mut rows = state
        .store
        .identity_conn()
        .query(
            "SELECT COUNT(*) FROM command_intents WHERE idempotency_key = 'lens:nexus:triage:retry-cmid'",
            (),
        )
        .await
        .unwrap();
    let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(count, 1);

    // Uncertain (-32011) failure MUST refuse retry_failed=true to prevent duplicates.
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE command_intents SET status = 'error', error_json = ?1, revision = revision + 1 WHERE command_id = 'cmd_retry_1'",
            libsql::params![json!({"code": codes::DELIVERY_UNCERTAIN, "message": "uncertain"}).to_string()],
        )
        .await
        .unwrap();
    let uncertain_retry = enqueue_prompt(
        &state,
        "cmd_retry_unused_4",
        "a_triage",
        "s_triage_1",
        "triage",
        "hehllo retry",
        "lens:nexus:triage:retry-cmid",
        true,
    )
    .await;
    assert!(
        uncertain_retry.error.is_some(),
        "uncertain (-32011) failure must refuse retry"
    );

    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
}

#[cfg(unix)]
fn start_scratch_daemon_with_env(
    env: &mut native_fixture::ScratchEnv,
    log_name: &str,
    extra_env: &[(&str, &str)],
) {
    use std::fs;
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;

    let log_path = env.root.path().join(log_name);
    let log_file = fs::File::create(&log_path).unwrap();
    let err_file = log_file.try_clone().unwrap();
    let mut cmd = env.base_cmd(env!("CARGO_BIN_EXE_nexus"));
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.args(["daemon", "run"])
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(err_file));
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = cmd.spawn().expect("spawn scratch nexus daemon");
    env.daemons.push(child);

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last_status = String::new();
    while Instant::now() < deadline {
        let out = env.cli(&["daemon", "status"]);
        let text = String::from_utf8_lossy(&out.stdout).into_owned();
        last_status = format!(
            "code={:?} out={} err={}",
            out.status.code(),
            text,
            String::from_utf8_lossy(&out.stderr)
        );
        if out.status.success()
            && text.contains("daemon: running")
            && text.contains("startup_revive:")
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let logs = fs::read_to_string(&log_path).unwrap_or_default();
    panic!(
        "scratch daemon ({log_name}) never became ready:\nlast_status: {last_status}\nlogs:\n{logs}"
    );
}

#[cfg(unix)]
fn count_request_log_matches(path: &std::path::Path, needle: &str) -> usize {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .matches(needle)
        .count()
}

#[cfg(unix)]
fn latest_event_for_command(
    env: &native_fixture::ScratchEnv,
    rt: &tokio::runtime::Runtime,
    command_id: &str,
) -> Vec<serde_json::Value> {
    let resp = env.operator_ipc(
        rt,
        DaemonIpcCall::Query {
            method: "local.sessionQueue.read".into(),
            params: json!({ "eventsAfter": 0 }),
        },
    );
    assert!(resp.error.is_none(), "queue read failed: {:?}", resp.error);
    resp.result
        .unwrap()
        .get("events")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|e| e.get("commandId").and_then(|v| v.as_str()) == Some(command_id))
        .collect()
}

/// Real-binary proof against the compiled `nexus` daemon binary (`CARGO_BIN_EXE_nexus`) in a
/// completely isolated scratch `NEXUS_HOME`:
/// 1. Send exact-session prompt while agent is booting/offline -> stays pending/queued (never
///    failed) and delivers immediately on ready inside 30s.
/// 2. Send to a mismatched active session -> still fails immediately (-32602).
/// 3. Retry a confirmed-failed prompt with the exact same `clientMessageId` -> delivers with
///    zero duplicates; re-retrying after delivery still delivers zero duplicates.
#[cfg(unix)]
#[test]
fn real_nexus_binary_boot_wait_mismatch_and_same_client_message_id_retry() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut env = native_fixture::ScratchEnv::new();
    std::fs::write(
        env.nexus_home.join("nexus.toml"),
        "revive_on_startup = false\n",
    )
    .unwrap();
    let codex_req_log = env.root.path().join("codex-requests.jsonl");

    // --- Boot real daemon #1 and register agent `triage` ---
    env.start_daemon("daemon1.log");
    let launched_raw = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "triage",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "codex",
        "resume",
        "codex-thread-e2e",
    ]);
    let launched: serde_json::Value = serde_json::from_str(&launched_raw).unwrap();
    let coordinator_sid = launched["sessionId"]
        .as_str()
        .expect("launch sessionId")
        .to_string();
    let members: serde_json::Value =
        serde_json::from_str(&env.cli_ok(&["members", "--json"])).unwrap();
    let members_list = members
        .get("members")
        .and_then(|v| v.as_array())
        .or_else(|| members.as_array())
        .unwrap_or_else(|| panic!("expected members array in: {members}"));
    let coordinator_aid = members_list
        .iter()
        .find(|m| m.get("name").and_then(|v| v.as_str()) == Some("triage"))
        .and_then(|m| {
            m.get("agentId")
                .or_else(|| m.get("agent_id"))
                .and_then(|v| v.as_str())
        })
        .unwrap_or_else(|| panic!("triage agentId missing in members --json: {members}"))
        .to_string();

    // --- Simulate reboot: stop daemon #1 & fake harness, boot daemon #2 (default 30s wait) ---
    env.stop_latest_daemon();
    env.kill_recorded_fake_children();
    let _ = std::fs::remove_file(&codex_req_log);

    env.start_daemon("daemon2.log");

    // 1. Send "hehllo" while triage is still booting/inactive -> MUST stay pending, NEVER failed.
    let boot_enq = env.operator_ipc(
        &rt,
        DaemonIpcCall::Enqueue {
            command_id: "cmd_real_boot_1".into(),
            kind: "harness.prompt".into(),
            params: json!({
                "name": "triage",
                "agentId": coordinator_aid,
                "expectedSessionId": coordinator_sid,
                "text": "hehllo-real-boot",
                "clientMessageId": "lens:real-boot:1",
            }),
            idempotency_key: Some("lens:real-boot:1".into()),
            retry_failed: false,
        },
    );
    assert!(boot_enq.error.is_none(), "{:?}", boot_enq.error);

    let wait_probe_deadline = Instant::now() + Duration::from_millis(1_200);
    while Instant::now() < wait_probe_deadline {
        let events = latest_event_for_command(&env, &rt, "cmd_real_boot_1");
        assert!(
            !events.is_empty(),
            "cmd_real_boot_1 must appear in real daemon queue events"
        );
        assert!(
            !events
                .iter()
                .any(|e| e.get("state").and_then(|v| v.as_str()) == Some("failed")),
            "boot-time prompt MUST NEVER show failed while agent is booting: {events:?}"
        );
        std::thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(
        count_request_log_matches(&codex_req_log, "hehllo-real-boot"),
        0
    );

    // Bring triage online via real `nexus resume triage` -> prompt MUST deliver promptly inside 30s.
    let ready_at = Instant::now();
    let _ = env.cli_ok(&["resume", "triage"]);
    let deliver_deadline = Instant::now() + Duration::from_secs(15);
    let mut delivered = false;
    while Instant::now() < deliver_deadline {
        let events = latest_event_for_command(&env, &rt, "cmd_real_boot_1");
        assert!(
            !events
                .iter()
                .any(|e| e.get("state").and_then(|v| v.as_str()) == Some("failed")),
            "boot-time prompt must never fail before ready delivery: {events:?}"
        );
        if events
            .iter()
            .any(|e| e.get("state").and_then(|v| v.as_str()) == Some("completed"))
            && count_request_log_matches(&codex_req_log, "hehllo-real-boot") == 1
        {
            delivered = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    assert!(
        delivered && ready_at.elapsed() < Duration::from_secs(30),
        "real binary boot-wait prompt did not deliver inside 30s (elapsed={:?}, events={:?}, log_matches={})",
        ready_at.elapsed(),
        latest_event_for_command(&env, &rt, "cmd_real_boot_1"),
        count_request_log_matches(&codex_req_log, "hehllo-real-boot")
    );

    // 2. Mismatched active session MUST still fail immediately (< 5s, NOT waiting 30s).
    let mismatch_started = Instant::now();
    let mismatch_resp = env.operator_ipc(
        &rt,
        DaemonIpcCall::Command {
            command_id: "cmd_real_mismatch_1".into(),
            kind: "harness.prompt".into(),
            params: json!({
                "name": "triage",
                "agentId": coordinator_aid,
                "expectedSessionId": "s_wrong_mismatch_session",
                "text": "wrong-session-real",
                "clientMessageId": "lens:real-mismatch:1",
            }),
            idempotency_key: Some("lens:real-mismatch:1".into()),
        },
    );
    let mismatch_err = mismatch_resp
        .error
        .expect("mismatched session must fail immediately with ContractError");
    assert!(
        mismatch_started.elapsed() < Duration::from_secs(5),
        "mismatch failure took too long: {:?}",
        mismatch_started.elapsed()
    );
    assert_eq!(mismatch_err.code, codes::INVALID_PARAMS);
    assert_eq!(
        count_request_log_matches(&codex_req_log, "wrong-session-real"),
        0
    );

    // 3. Confirmed-failed prompt Retry with exact same clientMessageId -> zero duplicates!
    env.stop_latest_daemon();
    env.kill_recorded_fake_children();
    start_scratch_daemon_with_env(
        &mut env,
        "daemon3.log",
        &[("NEXUS_BOOT_PROMPT_WAIT_MS", "500")],
    );

    let retry_enq = env.operator_ipc(
        &rt,
        DaemonIpcCall::Enqueue {
            command_id: "cmd_real_retry_1".into(),
            kind: "harness.prompt".into(),
            params: json!({
                "name": "triage",
                "agentId": coordinator_aid,
                "expectedSessionId": coordinator_sid,
                "text": "hehllo-real-retry",
                "clientMessageId": "lens:real-retry:1",
            }),
            idempotency_key: Some("lens:real-retry:1".into()),
            retry_failed: false,
        },
    );
    assert!(retry_enq.error.is_none(), "{:?}", retry_enq.error);

    let fail_deadline = Instant::now() + Duration::from_secs(5);
    let mut failed_rev = None;
    while Instant::now() < fail_deadline {
        let snap = env.operator_ipc(
            &rt,
            DaemonIpcCall::Query {
                method: "local.sessionQueue.read".into(),
                params: json!({
                    "project": "default",
                    "agentId": coordinator_aid,
                    "expectedSessionId": coordinator_sid,
                }),
            },
        );
        assert!(
            snap.error.is_none(),
            "queue snapshot failed: {:?}",
            snap.error
        );
        let commands = snap
            .result
            .unwrap()
            .get("commands")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        if let Some(cmd) = commands.into_iter().find(|c| {
            c.get("commandId").and_then(|v| v.as_str()) == Some("cmd_real_retry_1")
                && c.get("state").and_then(|v| v.as_str()) == Some("failed")
        }) {
            assert_eq!(cmd["errorCode"], codes::INVALID_PARAMS);
            failed_rev = cmd.get("revision").and_then(|v| v.as_i64());
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let failed_rev = failed_rev.expect("prompt must reach confirmed failed after 500ms boot wait");

    // Bring triage online and retry with the EXACT SAME clientMessageId.
    let _ = env.cli_ok(&["resume", "triage"]);
    let retried = env.operator_ipc(
        &rt,
        DaemonIpcCall::Enqueue {
            command_id: "cmd_real_retry_unused".into(),
            kind: "harness.prompt".into(),
            params: json!({
                "name": "triage",
                "agentId": coordinator_aid,
                "expectedSessionId": coordinator_sid,
                "text": "hehllo-real-retry",
                "clientMessageId": "lens:real-retry:1",
            }),
            idempotency_key: Some("lens:real-retry:1".into()),
            retry_failed: true,
        },
    );
    assert!(retried.error.is_none(), "{:?}", retried.error);
    let retried_res = retried.result.unwrap();
    assert_eq!(retried_res["commandId"], "cmd_real_retry_1");
    assert!(retried_res["revision"].as_i64().unwrap() > failed_rev);

    let retry_deliver_deadline = Instant::now() + Duration::from_secs(15);
    let mut retry_delivered = false;
    while Instant::now() < retry_deliver_deadline {
        let events = latest_event_for_command(&env, &rt, "cmd_real_retry_1");
        if events
            .iter()
            .any(|e| e.get("state").and_then(|v| v.as_str()) == Some("completed"))
            && count_request_log_matches(&codex_req_log, "hehllo-real-retry") == 1
        {
            retry_delivered = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    assert!(
        retry_delivered,
        "retried prompt did not deliver cleanly: events={:?}, log_matches={}",
        latest_event_for_command(&env, &rt, "cmd_real_retry_1"),
        count_request_log_matches(&codex_req_log, "hehllo-real-retry")
    );

    // Re-retrying the same clientMessageId after delivery MUST NOT send a duplicate!
    let dup_retry = env.operator_ipc(
        &rt,
        DaemonIpcCall::Enqueue {
            command_id: "cmd_real_retry_dup".into(),
            kind: "harness.prompt".into(),
            params: json!({
                "name": "triage",
                "agentId": coordinator_aid,
                "expectedSessionId": coordinator_sid,
                "text": "hehllo-real-retry",
                "clientMessageId": "lens:real-retry:1",
            }),
            idempotency_key: Some("lens:real-retry:1".into()),
            retry_failed: true,
        },
    );
    assert!(dup_retry.error.is_none(), "{:?}", dup_retry.error);
    assert_eq!(dup_retry.result.unwrap()["commandId"], "cmd_real_retry_1");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        count_request_log_matches(&codex_req_log, "hehllo-real-retry"),
        1,
        "retrying already-delivered clientMessageId must produce zero duplicates"
    );
}
