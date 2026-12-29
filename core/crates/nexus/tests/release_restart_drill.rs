//! Buildbox (`bq`) runner for Owner's release restart drill (`scripts/nexus-release-restart-drill.mjs`).
//! Compiles the real `nexus` binary under test and runs all restart scenarios inside an isolated
//! temp `NEXUS_HOME` (with `unshare -r -n` when supported by the kernel, or isolated loopback).

use std::path::PathBuf;
use std::process::Command;

#[test]
fn release_restart_drill_passes_against_built_nexus_binary() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .expect("repo root");
    let script = repo_root.join("scripts/nexus-release-restart-drill.mjs");
    assert!(
        script.is_file(),
        "missing drill script: {}",
        script.display()
    );

    let nexus_bin = PathBuf::from(env!("CARGO_BIN_EXE_nexus"));
    assert!(
        nexus_bin.is_file(),
        "missing built nexus binary: {}",
        nexus_bin.display()
    );

    let mut cmd = Command::new("node");
    cmd.arg(&script)
        .arg("--nexus-bin")
        .arg(&nexus_bin)
        .arg("--json");

    // Check if unshare -r -n works in this container/VM; if not (e.g. restricted userns),
    // fall back to --no-unshare while still keeping isolated temp HOME/NEXUS_HOME/ephemeral port.
    let unshare_ok = Command::new("unshare")
        .args(["-r", "-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !unshare_ok {
        cmd.arg("--no-unshare");
    }

    let output = cmd.output().expect("spawn release restart drill");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "release restart drill failed (status={:?})\n--- STDOUT ---\n{stdout}\n--- STDERR ---\n{stderr}",
        output.status.code()
    );

    let report: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap_or_else(|err| {
        panic!("drill did not emit valid JSON report: {err}\nstdout:\n{stdout}\nstderr:\n{stderr}")
    });
    assert_eq!(
        report.get("pass").and_then(|v| v.as_bool()),
        Some(true),
        "drill report did not pass: {report}"
    );
    let scenarios = report
        .get("scenarios")
        .and_then(|v| v.as_array())
        .expect("scenarios array");
    for required in [
        "daemon_restart",
        "agent_process_restart",
        "full_stack_restart",
        "binary_upgrade_restart",
        "long_lived_headed_session_restart",
        "authoritative_idle_status_read",
    ] {
        let entry = scenarios
            .iter()
            .find(|s| s.get("name").and_then(|n| n.as_str()) == Some(required))
            .unwrap_or_else(|| panic!("missing required scenario {required} in {report}"));
        assert_eq!(
            entry.get("pass").and_then(|v| v.as_bool()),
            Some(true),
            "scenario {required} failed: {entry}"
        );
    }
}

/// Stability gate requirement (T-1864 / T-1865): Codex starts in under 1s after a daemon restart
/// against a large `sessions/` directory using ONE `CODEX_HOME` (never wrapping in a second
/// `runtime/codex-sessions` layer and never mutating host `~/.codex`).
#[cfg(unix)]
#[tokio::test]
async fn codex_starts_under_1s_after_daemon_restart_with_large_sessions() {
    use nexus_agent::{Adapter as _, LaunchCtx};
    use nexus_contracts::SessionId;
    use nexus_harness_codex::rollout_trim::sync_codex_state_sqlite_into_isolated_home;
    use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
    use nexus_harness_codex::CodexAdapter;
    use nexus_store::Store;
    use std::os::unix::fs::PermissionsExt as _;
    use std::time::{Duration, Instant};

    let root =
        std::env::temp_dir().join(format!("nxdr-codex-1s-{}", uuid::Uuid::new_v4().simple()));
    let nexus_home = root.join("nx");
    let host_home = root.join("host");
    let host_codex = host_home.join(".codex");
    let cwd = root.join("ws");
    let sid = "s_drill_codex_restart";
    let thread_id = "01a273a1-f10c-7be0-a26e-474f5f489454";
    std::fs::create_dir_all(host_codex.join("sessions/2026/12/21")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::write(host_codex.join("config.toml"), "model = \"gpt-5.4\"\n").unwrap();

    // Populate 1,000 rollout files in host ~/.codex/sessions/
    for i in 0..1000 {
        std::fs::write(
            host_codex.join(format!(
                "sessions/2026/12/21/rollout-2026-12-21T00-00-00-thr-{i:04}.jsonl"
            )),
            format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"thr-{i:04}\",\"model_provider\":\"nexus_proxy\"}}}}\n"),
        )
        .unwrap();
    }

    // Seed completed state_5.sqlite in host ~/.codex
    let host_state = host_codex.join("state_5.sqlite");
    {
        let db = libsql::Builder::new_local(&host_state)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let _ = conn.execute("PRAGMA journal_mode = WAL", ()).await;
        conn.execute(
            "CREATE TABLE backfill_state (id INTEGER PRIMARY KEY, status TEXT NOT NULL, last_watermark TEXT, last_success_at INTEGER, updated_at INTEGER NOT NULL)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "CREATE TABLE threads (id TEXT PRIMARY KEY, model_provider TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO backfill_state VALUES (1, 'complete', NULL, 1777656961, 1797874488)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO threads VALUES (?1, 'nexus_proxy')",
            libsql::params![thread_id],
        )
        .await
        .unwrap();
    }

    // Provision single proxied CODEX_HOME + simulate a legacy runtime/codex-sessions DB row
    let proxied_home = nexus_home.join(format!("codex-sessions/{sid}/codex-home-proxied"));
    let legacy_synthetic = nexus_home.join(format!("runtime/codex-sessions/{sid}/codex-home"));
    std::fs::create_dir_all(&proxied_home).unwrap();
    std::fs::create_dir_all(&legacy_synthetic).unwrap();
    std::os::unix::fs::symlink(host_codex.join("sessions"), proxied_home.join("sessions")).unwrap();
    std::os::unix::fs::symlink(
        host_codex.join("config.toml"),
        proxied_home.join("config.toml"),
    )
    .unwrap();
    sync_codex_state_sqlite_into_isolated_home(&host_codex, &proxied_home, Some(thread_id))
        .await
        .unwrap();

    // Simulate daemon restart boot migration
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    let repo = CodexRuntimeStateRepo::new(&store);
    repo.upsert_launch(CodexRuntimeLaunch {
        runtime_id: SessionId(sid.into()),
        codex_thread_id: Some(thread_id.into()),
        codex_home: legacy_synthetic.clone(),
        app_server_sock: nexus_home.join(format!("codex-sessions/{sid}/app.sock")),
        app_server_pid: None,
        mcp_sidecar_pids_json: None,
        app_server_adopted: false,
    })
    .await
    .unwrap();
    assert_eq!(
        repo.migrate_legacy_synthetic_codex_homes(&nexus_home)
            .await
            .unwrap(),
        1
    );
    assert!(
        legacy_synthetic.is_dir(),
        "migration must leave old synthetic dir on disk"
    );

    // Minimal Node ACP responder that verifies one CODEX_HOME + state_5.sqlite + backfill_state='complete'
    let fake_acp = root.join("drill-codex-acp.mjs");
    let script = format!(
        r#"#!/usr/bin/env node
import fs from "node:fs";
import readline from "node:readline";
import {{ DatabaseSync }} from "node:sqlite";
const home = process.env.CODEX_HOME || "";
if (home !== {expected_home}) {{ process.stderr.write("wrong CODEX_HOME: " + home); process.exit(2); }}
const dbPath = home + "/state_5.sqlite";
const st = fs.lstatSync(dbPath);
if (!st.isFile() || st.isSymbolicLink()) {{ process.stderr.write("state_5.sqlite not regular file"); process.exit(3); }}
const db = new DatabaseSync(dbPath, {{ readOnly: true }});
const row = db.prepare("SELECT status FROM backfill_state WHERE id = 1").get();
db.close();
if (!row || row.status !== "complete") {{ process.stderr.write("backfill not complete"); process.exit(4); }}
if (!fs.existsSync(home + "/skills/nexus-bus/SKILL.md")) {{ process.stderr.write("missing nexus-bus skill"); process.exit(5); }}
const rl = readline.createInterface({{ input: process.stdin, crlfDelay: Infinity }});
rl.on("line", (line) => {{
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === "initialize") {{
    process.stdout.write(JSON.stringify({{ jsonrpc: "2.0", id: msg.id, result: {{ protocolVersion: 1, agentCapabilities: {{ loadSession: true }} }} }}) + "\n");
  }} else if (msg.method === "session/load") {{
    process.stdout.write(JSON.stringify({{
      jsonrpc: "2.0",
      id: msg.id,
      result: {{
        sessionId: {tid},
        models: {{ currentModelId: "gpt-5.4", availableModels: [{{ modelId: "gpt-5.4", name: "GPT 5.4" }}] }},
        configOptions: [{{ id: "model", name: "Model", category: "model", type: "select", currentValue: "gpt-5.4", options: [{{ value: "gpt-5.4", name: "GPT 5.4" }}] }}]
      }}
    }}) + "\n");
  }}
}});
"#,
        expected_home = serde_json::to_string(&proxied_home.to_string_lossy().to_string()).unwrap(),
        tid = serde_json::to_string(thread_id).unwrap(),
    );
    std::fs::write(&fake_acp, script).unwrap();
    std::fs::set_permissions(&fake_acp, std::fs::Permissions::from_mode(0o755)).unwrap();

    let prev_nexus_home = std::env::var_os("NEXUS_HOME");
    let prev_host_home = std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME");
    std::env::set_var("NEXUS_HOME", &nexus_home);
    std::env::set_var("NEXUS_ACCOUNTS_HOST_HOME", &host_home);

    let adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_SESSION_ID".into(), sid.into()),
            (
                "CODEX_HOME".into(),
                proxied_home.to_string_lossy().into_owned(),
            ),
            (
                "NEXUS_CODEX_ACP_CMD".into(),
                fake_acp.to_string_lossy().into_owned(),
            ),
            ("NEXUS_CODEX_BIN".into(), "/bin/true".into()),
        ],
        ..Default::default()
    });

    let started = Instant::now();
    let res = adapter.resume(thread_id).await;
    let elapsed = started.elapsed();

    if let Some(prev) = prev_nexus_home {
        std::env::set_var("NEXUS_HOME", prev);
    } else {
        std::env::remove_var("NEXUS_HOME");
    }
    if let Some(prev) = prev_host_home {
        std::env::set_var("NEXUS_ACCOUNTS_HOST_HOME", prev);
    } else {
        std::env::remove_var("NEXUS_ACCOUNTS_HOST_HOME");
    }

    res.expect("post-restart Codex resume must succeed");
    assert!(
        elapsed < Duration::from_secs(1),
        "post-restart Codex resume took {:?}, expected < 1s",
        elapsed
    );
    assert!(
        !host_codex.join("skills/nexus-bus").exists(),
        "host ~/.codex must remain untouched"
    );

    adapter.kill().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn authoritative_idle_read_answers_and_became_idle_event_fires_without_client_poll() {
    use nexus::daemon::authoritative_idle::{SESSION_IDLE_BUS_TOPIC, SESSION_IDLE_CHANGED_EVENT};
    use nexus::daemon::hook_decisions::HookDecisionBroker;
    use nexus::daemon::routing::route_request;
    use nexus::daemon::AppState;
    use nexus_common::Config;
    use nexus_contracts::{
        Caller, Locality, Request, SessionId, SteerCapability, Tier, TurnObservation,
        TurnObservationStamp, TurnState,
    };
    use nexus_store::repos::{
        consumer_bus, AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
    };
    use nexus_store::DaemonStore;
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;

    struct IdleDrillTurnExec {
        session: &'static str,
    }

    #[async_trait::async_trait]
    impl nexus_contracts::AgentTurnExecutionPort for IdleDrillTurnExec {
        async fn inject_turn(
            &self,
            _: &SessionId,
            _: &nexus_contracts::NexusBatch,
        ) -> nexus_contracts::PortResult<()> {
            unreachable!()
        }
        async fn launch(
            &self,
            _: nexus_contracts::SpawnRequest,
        ) -> nexus_contracts::PortResult<nexus_contracts::SpawnResponse> {
            unreachable!()
        }
        async fn remove(
            &self,
            _: nexus_contracts::RemoveRequest,
        ) -> nexus_contracts::PortResult<nexus_contracts::RemoveResponse> {
            unreachable!()
        }
        fn observe_turn(&self, session: &SessionId) -> TurnObservation {
            if session.0 != self.session {
                return TurnObservation::default();
            }
            TurnObservation {
                state: TurnState::VerifiedIdle,
                stamp: Some(TurnObservationStamp {
                    owner: "drill-idle-owner".into(),
                    revision: 1,
                }),
                steer_capability: SteerCapability::None,
                ..Default::default()
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let daemon_store = DaemonStore::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire_with_turn_exec(
        store.clone(),
        &cfg,
        Arc::new(IdleDrillTurnExec {
            session: "s_drill_idle_live",
        }),
    )
    .with_hook_decisions(broker);
    state.wait_for_runtime_identity_ready().await.unwrap();

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_drill_idle_live".into(),
            project: "default".into(),
            name: Some("drill-idle-worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_drill_idle_live".into(),
            agent_id: "a_drill_idle_live".into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_drill_idle_live".into()),
            kind: "agent".into(),
            name: Some("drill-idle-worker".into()),
            project: "default".into(),
            client_key: Some("ck_drill_idle_live".into()),
            agent: Some("claude".into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId("s_drill_idle_live".into()), "a_drill_idle_live")
        .await
        .unwrap();

    let caller = Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "drill-operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local-operator".into()),
        principal_id: Some("local:operator".into()),
    };

    // 1. Live session.idle_status read answers with authoritative truly_idle verdict.
    let status_req: Request = serde_json::from_value(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "session.idle_status",
        "params": {
            "sessionId": "s_drill_idle_live",
            "settleMs": 0,
        }
    }))
    .unwrap();
    let status_resp = route_request(&state, Some(caller.clone()), status_req).await;
    assert!(
        status_resp.error.is_none(),
        "session.idle_status failed: {:?}",
        status_resp.error
    );
    let status_val = status_resp.result.expect("session.idle_status result");
    assert_eq!(status_val["sessionId"], "s_drill_idle_live");
    assert_eq!(status_val["trulyIdle"], true);
    assert_eq!(status_val["verdict"], "truly_idle");
    assert_eq!(
        status_val["inputs"]["rootTurn"]["turnStamp"],
        "drill-idle-owner:1"
    );

    // 2. Subscribe with settleMs=80 and verify became-idle fires automatically with ZERO second poll.
    let mut ws_rx = state.ws.subscribe();
    let sub_req: Request = serde_json::from_value(json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "session.idle.subscribe",
        "params": {
            "sessionId": "s_drill_idle_live",
            "settleMs": 80,
        }
    }))
    .unwrap();
    let sub_resp = route_request(&state, Some(caller), sub_req).await;
    assert!(
        sub_resp.error.is_none(),
        "session.idle.subscribe failed: {:?}",
        sub_resp.error
    );

    let ws_event = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws_rx.recv().await {
                Ok(notif) if notif.method == SESSION_IDLE_CHANGED_EVENT => {
                    if let Some(params) = notif.params {
                        if params["sessionId"] == "s_drill_idle_live" && params["trulyIdle"] == true
                        {
                            break params;
                        }
                    }
                }
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(err) => panic!("ws broadcast closed before idle event: {err}"),
            }
        }
    })
    .await
    .expect("session.idle.changed must fire automatically after settleMs without a second poll");
    assert_eq!(ws_event["previousTrulyIdle"], false);
    assert_eq!(ws_event["settleMs"], 80);

    // 3. Verify sys.session.idle ephemeral bus also received the transition for service actors.
    let bus_delivery = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let service_who = consumer_bus::Principal::consumer("nx_script_donecheck", "donecheck");
            let received = consumer_bus::ConsumerBus::new(&store)
                .request(
                    service_who,
                    "receive",
                    json!({
                        "channel": SESSION_IDLE_BUS_TOPIC,
                        "cursor": 0,
                        "limit": 10,
                    }),
                    nexus_common::now(),
                )
                .await
                .unwrap();
            if let Some(arr) = received["deliveries"].as_array() {
                if let Some(hit) = arr
                    .iter()
                    .find(|d| d["key"].as_str() == Some("s_drill_idle_live"))
                {
                    break hit.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("sys.session.idle must deliver became-idle transition to service actor");
    assert_eq!(bus_delivery["key"], "s_drill_idle_live");

    state.arm_command_worker_shutdown();
}
