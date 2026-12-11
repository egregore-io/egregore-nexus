//! End-to-end scratch-daemon kill/restart acceptance test for T-114 startup revive.
//!
//! Spawns two real `nexus daemon run` processes against an isolated short scratch directory
//! (NO live `~/.nexus` touched, NO `tmux` on `PATH`, NO terminal opened) with hermetic fake
//! harnesses:
//!   1. `agy-e2e`     — headed PTY inside detached `nexus mux-host` (live-adopted across reboot)
//!   2. `claude-e2e`  — headed PTY inside detached `nexus mux-host` (live-adopted across reboot)
//!   3. `codex-e2e`   — structured `codex-appserver` + `nexus mux-host` viewer (respawned across reboot)
//!   4. `stopped-e2e` — intentionally stopped via `nexus admin remove --kill` before reboot
//!
//! After killing scratch daemon #1 and starting scratch daemon #2 with no terminal opened:
//! - Proves `agy-e2e` and `claude-e2e` survive daemon shutdown with their exact same PIDs and are
//!   adopted live (`adopted=2`), while `codex-e2e` is reaped on shutdown and respawned (`respawned=1`),
//! - Proves all 3 agents can **receive AND send** bus messages after daemon #2 starts,
//! - Proves `stopped-e2e` stays stopped and is never revived.
#![cfg(unix)]

use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};

#[path = "support/shared_t636_native_fixture.rs"]
mod native_fixture;
use native_fixture::{ScratchEnv, FAKE_CODEX_BIN};

fn wait_until<F>(timeout: Duration, desc: &str, mut pred: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    panic!("timed out after {timeout:?} waiting for: {desc}");
}

#[test]
fn scratch_daemon_reboot_revives_agy_claude_codex_and_keeps_stopped_agent_stopped() {
    let mut env = ScratchEnv::new();

    // --- Boot Scratch Daemon #1 ---
    env.start_daemon("daemon1.log");

    // Use the real daemon-owned local operator; its reserved name cannot be registered as an app.
    let operator: serde_json::Value =
        serde_json::from_str(&env.cli_ok(&["whoami", "--json"])).unwrap();
    assert_eq!(operator["sessionId"], "local-operator");

    // 1. Launch `agy-e2e` (headed PTY inside detached `nexus mux-host`, no tmux at all).
    let agy_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "agy-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ]);
    let agy_sid = serde_json::from_str::<serde_json::Value>(&agy_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let agy_manifest_d1 = nexus_mux::read_manifest(&env.nexus_home, &agy_sid)
        .unwrap()
        .expect("agy-e2e mux manifest must exist on daemon #1");
    let agy_pid_d1 = agy_manifest_d1
        .child_pid
        .expect("agy-e2e child_pid must be recorded in mux manifest")
        as libc::pid_t;
    assert!(
        ScratchEnv::pid_is_alive(agy_pid_d1),
        "agy-e2e child PID {agy_pid_d1} must be alive on daemon #1"
    );

    // 2. Launch `claude-e2e` (headed PTY inside detached `nexus mux-host`).
    let claude_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "claude-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "claude",
    ]);
    let claude_sid = serde_json::from_str::<serde_json::Value>(&claude_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let claude_manifest_d1 = nexus_mux::read_manifest(&env.nexus_home, &claude_sid)
        .unwrap()
        .expect("claude-e2e mux manifest must exist on daemon #1");
    let claude_pid_d1 = claude_manifest_d1
        .child_pid
        .expect("claude-e2e child_pid must be recorded in mux manifest")
        as libc::pid_t;
    assert!(
        ScratchEnv::pid_is_alive(claude_pid_d1),
        "claude-e2e child PID {claude_pid_d1} must be alive on daemon #1"
    );

    // 3. Launch `codex-e2e` (`codex-appserver` + raw PTY viewer, no tmux at all).
    let codex_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "codex-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "codex",
        "resume",
        "codex-thread-e2e",
    ]);
    let codex_sid = serde_json::from_str::<serde_json::Value>(&codex_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    // 4. Launch 4th agent (`stopped-e2e`), then intentionally stop it via `nexus admin remove --kill`.
    let stopped_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "stopped-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ]);
    let stopped_sid = serde_json::from_str::<serde_json::Value>(&stopped_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait briefly so native SessionStart hooks persist native resume keys for agy & claude.
    let db_path = env.nexus_home.join("nexus.db");
    let rt = tokio::runtime::Runtime::new().unwrap();
    wait_until(
        Duration::from_secs(10),
        "agy & claude native resume keys persisted",
        || {
            rt.block_on(async {
                let db = libsql::Builder::new_local(&db_path).build().await.ok()?;
                let conn = db.connect().ok()?;
                let mut r1 = conn
                    .query(
                        "SELECT native_resume_key FROM identity_sessions WHERE runtime_id = ?1",
                        libsql::params![agy_sid.as_str()],
                    )
                    .await
                    .ok()?;
                let k1 = r1
                    .next()
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| r.get::<String>(0).ok());
                let mut r2 = conn
                    .query(
                        "SELECT native_resume_key FROM identity_sessions WHERE runtime_id = ?1",
                        libsql::params![claude_sid.as_str()],
                    )
                    .await
                    .ok()?;
                let k2 = r2
                    .next()
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| r.get::<String>(0).ok());
                Some(k1.is_some_and(|s| !s.is_empty()) && k2.is_some_and(|s| !s.is_empty()))
            })
            .unwrap_or(false)
        },
    );

    // Intentionally stop the 4th agent on daemon #1.
    let stopped_manifest = nexus_mux::read_manifest(&env.nexus_home, &stopped_sid)
        .unwrap()
        .expect("stopped fixture must initially own its mux host");
    env.cli_ok(&["admin", "remove", "stopped-e2e", "--kill"]);
    wait_until(
        Duration::from_secs(3),
        "operator Stop releases exact native owners",
        || {
            !ScratchEnv::pid_is_alive(stopped_manifest.pid as libc::pid_t)
                && stopped_manifest
                    .child_pid
                    .is_none_or(|pid| !ScratchEnv::pid_is_alive(pid as libc::pid_t))
        },
    );

    // --- Kill Scratch Daemon #1 ---
    let daemon1_codex_pids = ScratchEnv::recorded_pids(&env.codex_pid_log);
    assert!(
        !daemon1_codex_pids.is_empty(),
        "expected fake Codex app-server PID recorded on daemon #1"
    );
    env.stop_latest_daemon();
    // Graceful daemon #1 shutdown must reap its own Codex app-server child process group,
    // while `agy-e2e` and `claude-e2e` survive inside detached `nexus mux-host` with identical PIDs.
    wait_until(
        Duration::from_secs(3),
        "daemon #1 graceful shutdown reaps fake Codex app-server",
        || {
            daemon1_codex_pids
                .iter()
                .all(|&pid| !ScratchEnv::pid_is_alive(pid))
        },
    );
    assert!(
        ScratchEnv::pid_is_alive(agy_pid_d1),
        "agy-e2e child PID {agy_pid_d1} must survive daemon #1 shutdown inside detached mux-host"
    );
    assert!(
        ScratchEnv::pid_is_alive(agy_manifest_d1.pid as libc::pid_t),
        "agy-e2e mux-host PID {} must survive daemon #1 shutdown",
        agy_manifest_d1.pid
    );
    assert!(
        ScratchEnv::pid_is_alive(claude_pid_d1),
        "claude-e2e child PID {claude_pid_d1} must survive daemon #1 shutdown inside detached mux-host"
    );
    assert!(
        ScratchEnv::pid_is_alive(claude_manifest_d1.pid as libc::pid_t),
        "claude-e2e mux-host PID {} must survive daemon #1 shutdown",
        claude_manifest_d1.pid
    );

    // --- Start Scratch Daemon #2 (NO terminal opened!) ---
    env.start_daemon("daemon2.log");

    // Wait for automatic startup revive to finish adopting agy/claude and respawning codex.
    let mut cli_status_text = String::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let out = env.cli(&["daemon", "status"]);
        cli_status_text = String::from_utf8_lossy(&out.stdout).into_owned();
        if cli_status_text.contains("adopted=2")
            && cli_status_text.contains("respawned=1")
            && cli_status_text.contains("pending=0")
            && cli_status_text.contains("in_progress=0")
            && cli_status_text.contains("failed=0")
            && cli_status_text.contains("notice_pending=0")
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    if !(cli_status_text.contains("adopted=2")
        && cli_status_text.contains("respawned=1")
        && cli_status_text.contains("pending=0")
        && cli_status_text.contains("in_progress=0")
        && cli_status_text.contains("failed=0")
        && cli_status_text.contains("notice_pending=0"))
    {
        let d2 = fs::read_to_string(env.root.path().join("daemon2.log")).unwrap_or_default();
        panic!(
            "timed out waiting for 2 adopted + 1 respawned agents on daemon #2:\nstatus:\n{cli_status_text}\ndaemon2.log:\n{d2}"
        );
    }
    let (sr, restart_obligations): (serde_json::Value, i64) = rt.block_on(async {
        let db = libsql::Builder::new_local(&db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT value FROM daemon_state WHERE key = 'startup_revive_state'",
                (),
            )
            .await
            .unwrap();
        let raw: String = rows.next().await.unwrap().unwrap().get(0).unwrap();
        let mut ob_rows = conn
            .query(
                "SELECT COUNT(*) FROM delivery_obligations WHERE dedupe_key LIKE 'daemon-restart:%' OR dedupe_key LIKE 'revive-readiness:%' OR payload_json LIKE '%Nexus daemon restarted%'",
                (),
            )
            .await
            .unwrap();
        let ob_cnt: i64 = ob_rows.next().await.unwrap().unwrap().get(0).unwrap();
        (serde_json::from_str(&raw).unwrap(), ob_cnt)
    });
    assert_eq!(
        restart_obligations, 0,
        "silent boot must record zero restart notice delivery obligations"
    );
    assert!(
        cli_status_text.contains("startup_revive:")
            && cli_status_text.contains("adopted=2")
            && cli_status_text.contains("respawned=1")
            && cli_status_text.contains("pending=0")
            && cli_status_text.contains("in_progress=0")
            && cli_status_text.contains("failed=0")
            && cli_status_text.contains("notice_pending=0"),
        "nexus daemon status must surface startup_revive:\n{cli_status_text}"
    );
    assert!(
        ScratchEnv::pid_is_alive(agy_pid_d1),
        "agy-e2e child PID {agy_pid_d1} must still be alive after daemon #2 adopts it"
    );
    assert!(
        ScratchEnv::pid_is_alive(claude_pid_d1),
        "claude-e2e child PID {claude_pid_d1} must still be alive after daemon #2 adopts it"
    );
    let agy_manifest_d2 = nexus_mux::read_manifest(&env.nexus_home, &agy_sid)
        .unwrap()
        .expect("agy-e2e mux manifest must still exist on daemon #2");
    assert_eq!(agy_manifest_d2.pid, agy_manifest_d1.pid);
    assert_eq!(agy_manifest_d2.child_pid, agy_manifest_d1.child_pid);
    let claude_manifest_d2 = nexus_mux::read_manifest(&env.nexus_home, &claude_sid)
        .unwrap()
        .expect("claude-e2e mux manifest must still exist on daemon #2");
    assert_eq!(claude_manifest_d2.pid, claude_manifest_d1.pid);
    assert_eq!(claude_manifest_d2.child_pid, claude_manifest_d1.child_pid);
    let cands = sr["candidates"].as_array().unwrap();
    assert_eq!(
        cands.len(),
        4,
        "expected 3 surviving candidates plus the retained operator-stop fence: {sr}"
    );
    // Canonical merge_candidates retains the stopped candidate as a durable negative fact;
    // its presence must never be confused with a revived owner or a charged launch attempt.
    let stopped_cand = cands
        .iter()
        .find(|c| c["runtime_id"].as_str() == Some(stopped_sid.as_str()))
        .unwrap_or_else(|| panic!("missing retained operator-stop fence: {sr}"));
    assert_eq!(stopped_cand["state"], "skipped");
    assert_eq!(stopped_cand["reason_code"], "operator_stopped");
    assert_eq!(stopped_cand["attempts"], 0);
    assert_eq!(stopped_cand["notice_status"], "none");
    assert_eq!(stopped_cand["supervision"]["desired"], "operator_stopped");
    assert_eq!(stopped_cand["supervision"]["report"]["state"], "disabled");
    assert!(!ScratchEnv::pid_is_alive(
        stopped_manifest.pid as libc::pid_t
    ));
    assert!(stopped_manifest
        .child_pid
        .is_none_or(|pid| !ScratchEnv::pid_is_alive(pid as libc::pid_t)));
    for adopted_sid in [&agy_sid, &claude_sid] {
        let c = cands
            .iter()
            .find(|c| c["runtime_id"].as_str() == Some(adopted_sid.as_str()))
            .unwrap_or_else(|| panic!("missing adopted candidate {adopted_sid} in {sr}"));
        assert_eq!(c["state"].as_str(), Some("adopted"));
        assert_eq!(c["notice_status"].as_str(), Some("none"));
    }
    let codex_cand = cands
        .iter()
        .find(|c| c["runtime_id"].as_str() == Some(codex_sid.as_str()))
        .unwrap_or_else(|| panic!("missing respawned candidate {codex_sid} in {sr}"));
    assert_eq!(codex_cand["state"].as_str(), Some("respawned"));
    assert_eq!(codex_cand["notice_status"].as_str(), Some("none"));

    // --- Prove all 3 revived agents RECEIVE and SEND messages on the bus ---
    let operator_after: serde_json::Value =
        serde_json::from_str(&env.cli_ok(&["whoami", "--json"])).unwrap();
    assert_eq!(operator_after["sessionId"], operator["sessionId"]);
    assert_eq!(operator_after["name"], "operator");
    let mut probes = Vec::new();
    for (target, sid, body) in [
        ("agy-e2e", agy_sid.as_str(), "PING_AGY"),
        ("claude-e2e", claude_sid.as_str(), "PING_CLAUDE"),
        ("codex-e2e", codex_sid.as_str(), "PING_CODEX"),
    ] {
        let out = env.cli_as_operator(&["dm", target, "-m", body, "--json"]);
        assert!(
            out.status.success(),
            "dm {target} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let ack: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let message_id = ack["messageId"].as_str().unwrap().to_owned();
        assert!(message_id.starts_with("m_"));
        probes.push((message_id, target, sid, body));
    }

    // Local-operator DMs are committed read-view rows, deliberately without an in_flight
    // runtime inbox (see command_intents_message_post's local-operator DM control). Preserve
    // all three RECEIVE+SEND assertions against that authoritative representation.
    let replies = [
        ("agy-e2e", agy_sid.as_str(), "PONG_FROM_AGY"),
        ("claude-e2e", claude_sid.as_str(), "PONG_FROM_CLAUDE"),
        ("codex-e2e", codex_sid.as_str(), "PONG_FROM_CODEX"),
    ];
    let export = |kind: &str| {
        let response = env.operator_ipc(
            &rt,
            nexus_contracts::DaemonIpcCall::Query {
                method: "local.store.export".into(),
                params: serde_json::json!({"kind":kind,"limit":100}),
            },
        );
        assert!(
            response.error.is_none(),
            "canonical transport export failed: {:?}",
            response.error
        );
        let result = response.result.unwrap();
        assert_eq!(result["authority"], "transport");
        assert!(
            result["nextCursor"].is_null(),
            "private fixture export must fit one bounded page"
        );
        result["rows"].as_array().unwrap().clone()
    };
    // IPC whoami intentionally leaves local-operator.agentId null. Resolve the durable
    // human sender from these exact committed CLI message IDs, never from an arbitrary reply.
    let ingress = export("messages");
    let mut operator_ids = Vec::new();
    for (message_id, target, sid, body) in &probes {
        let rows: Vec<_> = ingress
            .iter()
            .filter(|m| m["message_id"] == message_id.as_str())
            .collect();
        assert_eq!(rows.len(), 1, "exact committed operator probe {message_id}");
        let message = rows[0];
        let candidate = cands.iter().find(|c| c["runtime_id"] == *sid).unwrap();
        assert_eq!(message["from_name"], "operator");
        assert_eq!(message["sender_session_id"], "local-operator");
        assert_eq!(message["to_name"], *target);
        assert_eq!(message["to_agent_id"], candidate["agent_id"]);
        assert_eq!(message["kind"], "dm");
        assert_eq!(message["body"], *body);
        let human_id = message["from_agent_id"].as_str().unwrap();
        assert!(human_id.starts_with("h_"));
        operator_ids.push(human_id.to_owned());
    }
    assert_eq!(operator_ids.len(), 3);
    assert!(operator_ids.iter().all(|id| id == &operator_ids[0]));
    let operator_agent_id = operator_ids[0].as_str();
    let mut committed_counts = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let messages = export("messages");
        let deliveries = export("delivery_outcomes");
        committed_counts = replies
            .iter()
            .map(|(sender, sid, body)| {
                let candidate = cands.iter().find(|c| c["runtime_id"] == *sid).unwrap();
                let aid = &candidate["agent_id"];
                messages
                    .iter()
                    .filter(|m| {
                        m["from_name"] == *sender
                            && &m["from_agent_id"] == aid
                            && m["to_name"] == "operator"
                            && m["to_agent_id"] == operator_agent_id
                            && m["kind"] == "dm"
                            && m["body"] == *body
                            && !deliveries
                                .iter()
                                .any(|d| d["message_id"] == m["message_id"])
                    })
                    .count()
            })
            .collect::<Vec<_>>();
        if committed_counts.iter().all(|count| *count == 1) {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        committed_counts,
        vec![1, 1, 1],
        "each exact native agent must commit one operator reply"
    );
    eprintln!("T636_REBOOT_NATIVE_REPLIES exact_agent_ids=3 recipient=local-operator committed_once_each=3 runtime_inbox_rows=0");

    // Confirm the 4th intentionally stopped agent stayed offline / not active on the bus.
    let members_out = env.cli_ok(&["members", "--json"]);
    let members: serde_json::Value = serde_json::from_str(&members_out).unwrap();
    let stopped_online = members.as_array().unwrap_or(&Vec::new()).iter().any(|m| {
        m.get("name").and_then(|v| v.as_str()) == Some("stopped-e2e")
            && matches!(
                m.get("presence").and_then(|v| v.as_str()),
                Some("online" | "busy")
            )
    });
    assert!(
        !stopped_online,
        "intentionally stopped agent must stay stopped after daemon reboot: {members}"
    );

    // Stop daemon #2 and run RAII child cleanup, then verify ZERO recorded fake processes survive.
    env.stop_latest_daemon();
    env.kill_recorded_fake_children();
    let codex_pids = ScratchEnv::recorded_pids(&env.codex_pid_log);
    assert!(
        codex_pids.len() >= 2,
        "expected fake Codex app-server PIDs from both daemon boots, got {codex_pids:?}"
    );
    wait_until(
        Duration::from_secs(3),
        "all recorded fake Codex app-server child processes dead after cleanup",
        || codex_pids.iter().all(|&pid| !ScratchEnv::pid_is_alive(pid)),
    );
}

#[cfg(target_os = "linux")]
#[test]
fn owned_root_exit_is_reaped_and_conditionally_recovered() {
    let mut env = ScratchEnv::new();
    let config = env.nexus_home.join("nexus.toml");
    fs::write(&config, "heartbeat_ttl_ms = 2000\n").unwrap();
    env.start_daemon("exit.log");
    let (sid, pid) = launch_and_close_app_server(&env);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let conn = rt.block_on(async {
        libsql::Builder::new_local(env.nexus_home.join("nexus.db"))
            .build()
            .await
            .unwrap()
            .connect()
            .unwrap()
    });
    wait_until(
        Duration::from_secs(20),
        "owned exited child reaped without implicit recovery",
        || !Path::new(&format!("/proc/{pid}")).exists(),
    );
    assert_eq!(
        ScratchEnv::recorded_pids(&env.codex_pid_log).len(),
        1,
        "steady-state exit must await the external controller"
    );
    let snapshot = env.operator_ipc(
        &rt,
        nexus_contracts::DaemonIpcCall::Query {
            method: "recoverySnapshot".into(),
            params: serde_json::json!({"sessionId":sid}),
        },
    );
    assert!(snapshot.error.is_none(), "{:?}", snapshot.error);
    let snapshot = snapshot.result.unwrap();
    assert_eq!(snapshot["status"], "exited");
    let recover = env.operator_ipc(
        &rt,
        nexus_contracts::DaemonIpcCall::Command {
            command_id: "owned-root-explicit-recovery".into(),
            kind: "harness.recover".into(),
            params: serde_json::json!({"sessionId":sid,"expectedRevision":snapshot["revision"]}),
            idempotency_key: None,
        },
    );
    assert!(recover.error.is_none(), "{:?}", recover.error);
    assert_eq!(recover.result.unwrap()["sessionId"], sid);
    wait_until(
        Duration::from_secs(20),
        "owned child reaped and conditional recover restored exact runtime",
        || {
            let pids = ScratchEnv::recorded_pids(&env.codex_pid_log);
            !Path::new(&format!("/proc/{pid}")).exists()
                && pids.len() == 2
                && pids[1] != pid
                && ScratchEnv::pid_is_alive(pids[1])
                && rt.block_on(async {
                    let mut rows = conn
                        .query(
                            "SELECT 1 FROM agent_runtimes WHERE runtime_id=?1 AND active=1 AND stopped_at IS NULL AND presence='online'",
                            libsql::params![sid.as_str()],
                        )
                        .await
                        .unwrap();
                    rows.next().await.unwrap().is_some()
                })
        },
    );
}

#[cfg(target_os = "linux")]
#[test]
fn shutdown_before_heartbeat_excludes_exited_root_from_revival() {
    let mut env = ScratchEnv::new();
    fs::write(
        env.nexus_home.join("nexus.toml"),
        "heartbeat_ttl_ms = 300000\nrevive_on_startup = true\n",
    )
    .unwrap();
    env.start_daemon("before.log");
    let (sid, _) = launch_and_close_app_server(&env);
    env.stop_latest_daemon();
    env.start_daemon("after.log");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let plan: serde_json::Value = rt.block_on(async {
        let db = libsql::Builder::new_local(env.nexus_home.join("nexus.db"))
            .build()
            .await
            .unwrap();
        let mut rows = db
            .connect()
            .unwrap()
            .query(
                "SELECT value FROM daemon_state WHERE key='startup_revive_state'",
                (),
            )
            .await
            .unwrap();
        serde_json::from_str(
            &rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
        )
        .unwrap()
    });
    assert!(
        plan["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["runtime_id"] != sid),
        "{plan}"
    );
    assert_eq!(ScratchEnv::recorded_pids(&env.codex_pid_log).len(), 1);
}

#[cfg(target_os = "linux")]
fn launch_and_close_app_server(env: &ScratchEnv) -> (String, libc::pid_t) {
    let launch = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "closed",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "codex",
        "resume",
        "codex-thread-e2e",
    ]);
    let sid = serde_json::from_str::<serde_json::Value>(&launch).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let pid = ScratchEnv::recorded_pids(&env.codex_pid_log)[0];
    assert_eq!(
        fs::read_link(format!("/proc/{pid}/exe")).unwrap(),
        fs::canonicalize(FAKE_CODEX_BIN).unwrap()
    );
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    wait_until(Duration::from_secs(3), "fixture process exited", || {
        !ScratchEnv::pid_is_alive(pid)
    });
    (sid, pid)
}

#[cfg(target_os = "linux")]
#[test]
fn failed_headed_registration_and_reattach_use_only_one_live_child() {
    let mut env = ScratchEnv::new();
    fs::write(
        env.nexus_home.join("nexus.toml"),
        "heartbeat_ttl_ms = 2000\n",
    )
    .unwrap();
    // The terminal client itself is interactive. Record which descriptor the real attach
    // command execs, and separately assert the child behind it is live.
    let client = env.bin_dir.join("nexus");
    fs::write(
        &client,
        "#!/bin/sh\n[ \"$1\" = terminal-client ] && echo \"$2\"\n",
    )
    .unwrap();
    fs::set_permissions(&client, fs::Permissions::from_mode(0o755)).unwrap();
    env.start_daemon("attach.log");
    let args = [
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "blue",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ];
    let launch: serde_json::Value = serde_json::from_str(&env.cli_ok(&args)).unwrap();
    let sid = launch["sessionId"].as_str().unwrap();
    wait_until(
        Duration::from_secs(3),
        "fixture reached its entry point",
        || !ScratchEnv::recorded_pids(&env.pid_log).is_empty(),
    );
    let original = ScratchEnv::recorded_pids(&env.pid_log)[0];
    let refusal = env.cli(&args);
    assert!(!refusal.status.success());
    assert!(String::from_utf8_lossy(&refusal.stderr).contains("name already bound"));
    let live_children = || {
        ScratchEnv::recorded_pids(&env.pid_log)
            .into_iter()
            .filter(|&p| ScratchEnv::pid_is_alive(p))
            .collect::<Vec<_>>()
    };
    // A leaked process may still be initializing when the refusal is returned.
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        live_children(),
        vec![original],
        "failed registration leaked its new child"
    );
    assert_eq!(unsafe { libc::kill(original, libc::SIGTERM) }, 0);
    wait_until(Duration::from_secs(3), "original child reaped", || {
        !Path::new(&format!("/proc/{original}")).exists()
    });
    let first_attach = env.cli_ok(&["attach", "blue"]);
    assert_eq!(first_attach.trim(), sid);
    wait_until(Duration::from_secs(3), "one replacement child", || {
        live_children().len() == 1
    });
    let replacement = live_children();
    assert_ne!(replacement, vec![original]);
    assert_eq!(env.cli_ok(&["attach", "blue"]).trim(), sid);
    assert_eq!(live_children(), replacement);
}
