#![cfg(unix)]

use nexus::daemon::{dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::{Caller, HarnessId, Request, RequestId, SessionId, Tier};
use nexus_store::{
    repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions},
    Store,
};
use portable_pty::PtySize;
use serde_json::json;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[tokio::test]
async fn headed_claude_acp_state_answers_from_known_state_without_waiting_on_cli_probe() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let home = root.join("home");
    let cwd = root.join("cwd");
    let probe_entered = root.join("probe-entered");
    let probe_release = root.join("probe-release");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    let fake_claude = root.join("claude");
    let script = format!(
        r#"#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = "--version" ]; then
    printf '2.1.354 (Claude Code)\n'
    exit 0
  fi
  if [ "$arg" = "--print" ]; then
    touch "{entered}"
    IFS= read -r _req || true
    i=0
    while [ ! -f "{release}" ] && [ "$i" -lt 100 ]; do
      sleep 0.1
      i=$((i + 1))
    done
    printf '%s\n' '{{"type":"control_response","response":{{"subtype":"success","request_id":"1","response":{{"models":[{{"value":"opus","displayName":"Opus","supportsEffort":true,"supportedEffortLevels":["high"]}}]}}}}}}'
    exit 0
  fi
done
# Headed interactive stand-in: stay alive until killed.
trap 'exit 0' TERM INT
while true; do sleep 0.2; done
"#,
        entered = probe_entered.display(),
        release = probe_release.display(),
    );
    std::fs::write(&fake_claude, script).unwrap();
    std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o700)).unwrap();

    // SAFETY: single-test integration binary; no sibling tests mutate env concurrently.
    unsafe {
        std::env::set_var("NEXUS_HOME", &home);
        std::env::set_var("NEXUS_CLAUDE_BIN", &fake_claude);
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire_pty(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    let pty = state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor");

    let agent_id = "a_headed_acp_state_nonblocking";
    let session = SessionId("s_headed_acp_state_nonblocking".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some("headed-probe".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("headed-probe".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("native-sess-1".into()),
            client_key: Some("fixture-key".into()),
            cwd: Some(cwd.to_string_lossy().into_owned()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&session, agent_id)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: Some(cwd.to_string_lossy().into_owned()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let resume_args = vec!["--resume".to_string(), "native-sess-1".to_string()];
    pty.launch_headed_pty(
        &session,
        &HarnessId::new("claude").unwrap(),
        agent_id,
        Some("headed-probe"),
        "default",
        "fixture-key",
        std::env::current_exe().unwrap().to_str().unwrap(),
        cwd.to_str().unwrap(),
        PtySize::default(),
        &resume_args,
        None,
        None,
    )
    .await
    .expect("launch headed claude stand-in");

    let caller = Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };

    // Query agent.acp.state through the real daemon dispatcher while the CLI catalog probe would
    // take up to 10s. A state question MUST answer immediately from what Nexus already knows.
    let started = Instant::now();
    let resp = tokio::time::timeout(
        Duration::from_secs(2),
        dispatch(
            &state,
            Some(caller.clone()),
            Request {
                jsonrpc: "2.0".into(),
                id: Some(RequestId::Num(1)),
                method: "agent.acp.state".into(),
                params: Some(json!({
                    "agentId": agent_id,
                    "expectedSessionId": session.0,
                })),
            },
        ),
    )
    .await
    .expect("agent.acp.state must not stall behind a 10s CLI catalog probe");
    let elapsed = started.elapsed();

    assert!(
        resp.error.is_none(),
        "agent.acp.state failed: {:?}",
        resp.error
    );
    let body = resp.result.expect("agent.acp.state result");
    assert_eq!(body["backend"], "headed");
    assert!(
        elapsed < Duration::from_millis(200),
        "agent.acp.state took {:?}, expected < 200ms without waiting on CLI probe",
        elapsed
    );

    // Background discovery should have been kicked off without blocking agent.acp.state.
    let wait_probe = Instant::now();
    while !probe_entered.exists() && wait_probe.elapsed() < Duration::from_secs(2) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        probe_entered.exists(),
        "background model catalog discovery should start asynchronously"
    );

    // Release the background probe and confirm a subsequent agent.acp.state sees the cached catalog.
    std::fs::write(&probe_release, "go\n").unwrap();
    let mut saw_catalog = false;
    let wait_cat = Instant::now();
    while wait_cat.elapsed() < Duration::from_secs(3) {
        let next = dispatch(
            &state,
            Some(caller.clone()),
            Request {
                jsonrpc: "2.0".into(),
                id: Some(RequestId::Num(2)),
                method: "agent.acp.state".into(),
                params: Some(json!({
                    "agentId": agent_id,
                    "expectedSessionId": session.0,
                })),
            },
        )
        .await;
        if next
            .result
            .as_ref()
            .and_then(|v| v["modelCatalog"]["source"].as_str())
            == Some("claude.cli.initialize")
        {
            saw_catalog = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_catalog,
        "subsequent agent.acp.state should expose catalog once background probe completes"
    );

    let _ = pty.kill_and_wait(&session).await;
}
