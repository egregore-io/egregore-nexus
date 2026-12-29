//! Cross-platform integration tests for scheduled script jobs, long-running
//! supervised watcher jobs, agent job proposals, and process isolation.

use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::app::AppState;
use nexus::daemon::jobs::{execute_due_job, now_ms, spawn_job_scheduler};
use nexus::daemon::routing;
use nexus_common::Config;
use nexus_contracts::{AgentId, Caller, Locality, Request, RequestId, SessionId, Tier};
use nexus_store::repos::scheduled_jobs::ScheduledJobs;
use nexus_store::Store;
use serde_json::{json, Value};

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn agent_caller(agent_id: &str, name: &str) -> Caller {
    Caller {
        agent_id: Some(AgentId(agent_id.into())),
        session: SessionId(format!("s_{name}")),
        name: name.into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn rpc(id: i64, method: &str, params: Value) -> Request {
    Request {
        jsonrpc: "2.0".into(),
        id: Some(RequestId::Num(id)),
        method: method.into(),
        params: Some(params),
    }
}

#[cfg(unix)]
fn shell_command(script: &str) -> (&'static str, Vec<String>) {
    ("/bin/sh", vec!["-c".into(), script.into()])
}

#[cfg(windows)]
fn shell_command(script: &str) -> (&'static str, Vec<String>) {
    ("cmd.exe", vec!["/C".into(), script.into()])
}

async fn thread_messages(state: &AppState, thread_name: &str) -> Vec<String> {
    let resp = routing::route_request(
        state,
        Some(operator_caller()),
        rpc(
            999,
            "history",
            json!({ "thread": thread_name, "limit": 100 }),
        ),
    )
    .await;
    assert!(
        resp.error.is_none(),
        "history thread failed: {:?}",
        resp.error
    );
    resp.result
        .as_ref()
        .and_then(|v| v.get("entries").or_else(|| v.get("messages")))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|m| {
                    let body = m.get("body").and_then(Value::as_str).unwrap_or("");
                    let summary = m.get("summary").and_then(Value::as_str).unwrap_or("");
                    if body.is_empty() && summary.is_empty() {
                        None
                    } else if summary.is_empty() || body.contains(summary) {
                        Some(body.to_string())
                    } else {
                        Some(format!("{summary}\n{body}"))
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn script_job_delivers_tail_output_on_error_and_respects_on_change_and_clean_env() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let made = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(1, "thread.new", json!({ "name": "alerts" })),
    )
    .await;
    assert!(made.error.is_none(), "thread.new failed: {:?}", made.error);
    let thread_id = "alerts".to_string();

    // 1. Failing script producing >20 KiB of output: tail must survive in run history and bus message.
    #[cfg(unix)]
    let tail_script = r#"
        echo "BEGIN_HEADER_LINE"
        i=0
        while [ "$i" -lt 600 ]; do
            echo "padding-line-$i-0123456789abcdef0123456789abcdef"
            i=$((i + 1))
        done
        echo "FINAL_FAILURE_REASON: disk full" >&2
        exit 2
    "#;
    #[cfg(windows)]
    let tail_script = r#"
        @echo off
        echo BEGIN_HEADER_LINE
        for /L %%i in (1,1,600) do echo padding-line-%%i-0123456789abcdef0123456789abcdef
        echo FINAL_FAILURE_REASON: disk full 1>&2
        exit /b 2
    "#;
    let (prog, args) = shell_command(tail_script);
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "Disk check",
                "kind": "script",
                "program": prog,
                "args": args,
                "target": format!("thread:{thread_id}"),
                "delivery": "wake",
                "notifyWhen": "on_error",
                "timeoutSecs": 15,
                "scheduleKind": "interval",
                "intervalSecs": 3600
            }),
        ),
    )
    .await;
    assert!(
        created.error.is_none(),
        "script jobs.create failed: {:?}",
        created.error
    );
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let run_res = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(3, "jobs.runNow", json!({ "id": job_id })),
    )
    .await;
    assert!(
        run_res.error.is_none(),
        "jobs.runNow failed: {:?}",
        run_res.error
    );

    let runs_res = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(4, "jobs.runs", json!({ "id": job_id, "limit": 5 })),
    )
    .await;
    assert!(runs_res.error.is_none());
    let runs = runs_res.result.unwrap()["runs"].as_array().unwrap().clone();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["status"].as_str(), Some("failed"));
    assert_eq!(runs[0]["exitCode"].as_i64(), Some(2));
    let excerpt = runs[0]["outputExcerpt"].as_str().unwrap_or("");
    assert!(
        excerpt.contains("FINAL_FAILURE_REASON: disk full"),
        "expected tail reason in outputExcerpt, got: {excerpt}"
    );
    assert!(
        excerpt.len() <= 16_500,
        "outputExcerpt must be bounded, got {} bytes",
        excerpt.len()
    );

    let msgs = thread_messages(&state, &thread_id).await;
    assert_eq!(
        msgs.len(),
        1,
        "expected one failure message in alerts thread"
    );
    assert!(
        msgs[0].contains("FINAL_FAILURE_REASON: disk full"),
        "agent message must carry the tail of output, got: {}",
        msgs[0]
    );

    // 2. on_change script notifies only when output changes.
    let marker_file = dir.path().join("state.txt");
    std::fs::write(&marker_file, "version-1").unwrap();
    #[cfg(unix)]
    let change_script = format!("cat '{}'", marker_file.display());
    #[cfg(windows)]
    let change_script = format!("type \"{}\"", marker_file.display());
    let (c_prog, c_args) = shell_command(&change_script);

    let change_created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            5,
            "jobs.create",
            json!({
                "name": "Pending installs check",
                "kind": "script",
                "program": c_prog,
                "args": c_args,
                "target": format!("thread:{thread_id}"),
                "delivery": "quiet",
                "notifyWhen": "on_change",
                "scheduleKind": "interval",
                "intervalSecs": 3600
            }),
        ),
    )
    .await;
    assert!(change_created.error.is_none(), "{:?}", change_created.error);
    let change_id = change_created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // First run -> notifies (total 2)
    routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(6, "jobs.runNow", json!({ "id": change_id })),
    )
    .await;
    assert_eq!(thread_messages(&state, &thread_id).await.len(), 2);

    // Second run with same output -> silent (still 2)
    routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(7, "jobs.runNow", json!({ "id": change_id })),
    )
    .await;
    assert_eq!(thread_messages(&state, &thread_id).await.len(), 2);

    // Third run with changed output -> notifies (total 3)
    std::fs::write(&marker_file, "version-2").unwrap();
    routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(8, "jobs.runNow", json!({ "id": change_id })),
    )
    .await;
    let msgs_after = thread_messages(&state, &thread_id).await;
    assert_eq!(msgs_after.len(), 3);
    assert!(msgs_after[2].contains("version-2"));

    // 3. Clean environment: strips daemon tokens, exposes NEXUS_JOB_ID.
    std::env::set_var("NEXUS_TOKEN", "must-not-leak-to-job");
    #[cfg(unix)]
    let env_script = "echo LEAKED=$NEXUS_TOKEN JOB=$NEXUS_JOB_ID";
    #[cfg(windows)]
    let env_script = "echo LEAKED=%NEXUS_TOKEN% JOB=%NEXUS_JOB_ID%";
    let (e_prog, e_args) = shell_command(env_script);
    let env_created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            9,
            "jobs.create",
            json!({
                "name": "Env hygiene",
                "kind": "script",
                "program": e_prog,
                "args": e_args,
                "target": format!("thread:{thread_id}"),
                "notifyWhen": "always",
                "scheduleKind": "interval",
                "intervalSecs": 3600
            }),
        ),
    )
    .await;
    assert!(env_created.error.is_none(), "{:?}", env_created.error);
    let env_id = env_created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(10, "jobs.runNow", json!({ "id": env_id })),
    )
    .await;
    let env_runs = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(11, "jobs.runs", json!({ "id": env_id, "limit": 2 })),
    )
    .await;
    let env_out = env_runs.result.unwrap()["runs"][0]["outputExcerpt"]
        .as_str()
        .unwrap_or("")
        .to_string();
    assert!(
        !env_out.contains("must-not-leak-to-job"),
        "NEXUS_TOKEN leaked into script env: {env_out}"
    );
    assert!(
        env_out.contains(&env_id),
        "NEXUS_JOB_ID missing from script env: {env_out}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn script_job_timeout_terminates_process_tree() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let made = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(1, "thread.new", json!({ "name": "timeouts" })),
    )
    .await;
    assert!(made.error.is_none(), "thread.new failed: {:?}", made.error);
    let thread_id = "timeouts".to_string();

    #[cfg(unix)]
    let sleep_script = "sleep 30 & sleep 30";
    #[cfg(windows)]
    let sleep_script = "ping -n 30 127.0.0.1 >nul";
    let (prog, args) = shell_command(sleep_script);

    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "Hung script",
                "kind": "script",
                "program": prog,
                "args": args,
                "target": format!("thread:{thread_id}"),
                "notifyWhen": "on_error",
                "timeoutSecs": 1,
                "scheduleKind": "interval",
                "intervalSecs": 3600
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let started = std::time::Instant::now();
    let run_res = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(3, "jobs.runNow", json!({ "id": job_id })),
    )
    .await;
    assert!(run_res.error.is_none(), "{:?}", run_res.error);
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "timed-out script took too long to terminate: {:?}",
        started.elapsed()
    );

    let runs_res = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(4, "jobs.runs", json!({ "id": job_id, "limit": 2 })),
    )
    .await;
    let runs = runs_res.result.unwrap()["runs"].as_array().unwrap().clone();
    assert_eq!(runs[0]["status"].as_str(), Some("failed"));
    assert_eq!(runs[0]["timedOut"].as_bool(), Some(true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_proposed_script_job_is_disabled_until_operator_enables() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let (prog, args) = shell_command("echo proposed-ok");
    let helper = agent_caller("a_helper", "helper");

    // Agent proposes a script job requesting enabled: true -> must be stored disabled + pending approval.
    let proposed = routing::route_request(
        &state,
        Some(helper.clone()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Proposed build check",
                "kind": "script",
                "program": prog,
                "args": args,
                "target": "helper",
                "enabled": true,
                "scheduleKind": "interval",
                "intervalSecs": 60
            }),
        ),
    )
    .await;
    assert!(
        proposed.error.is_none(),
        "agent should be allowed to propose a script job: {:?}",
        proposed.error
    );
    let job = &proposed.result.as_ref().unwrap()["job"];
    let job_id = job["id"].as_str().unwrap().to_string();
    assert_eq!(
        job["enabled"].as_bool(),
        Some(false),
        "agent-proposed script job must start switched off"
    );
    assert_eq!(
        job["approvalState"].as_str(),
        Some("pending"),
        "agent-proposed script job must await operator approval"
    );

    // Agent cannot enable, edit command, or run it.
    let agent_resume = routing::route_request(
        &state,
        Some(helper.clone()),
        rpc(2, "jobs.resume", json!({ "id": job_id })),
    )
    .await;
    assert!(
        agent_resume.error.is_some(),
        "agent must not enable script job"
    );

    let agent_run = routing::route_request(
        &state,
        Some(helper.clone()),
        rpc(3, "jobs.runNow", json!({ "id": job_id })),
    )
    .await;
    assert!(agent_run.error.is_some(), "agent must not run script job");

    let agent_edit = routing::route_request(
        &state,
        Some(helper.clone()),
        rpc(4, "jobs.update", json!({ "id": job_id, "enabled": true })),
    )
    .await;
    assert!(
        agent_edit.error.is_some(),
        "agent must not update/enable script job"
    );

    // Operator switches it on -> becomes enabled + approved.
    let op_resume = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(5, "jobs.resume", json!({ "id": job_id })),
    )
    .await;
    assert!(op_resume.error.is_none(), "{:?}", op_resume.error);
    let enabled_job = &op_resume.result.as_ref().unwrap()["job"];
    assert_eq!(enabled_job["enabled"].as_bool(), Some(true));
    assert_eq!(enabled_job["approvalState"].as_str(), Some("approved"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watcher_job_stays_running_pushes_lines_and_json_rate_limits_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let made = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(1, "thread.new", json!({ "name": "watch-alerts" })),
    )
    .await;
    assert!(made.error.is_none(), "thread.new failed: {:?}", made.error);
    let thread_id = "watch-alerts".to_string();

    // Stand-in watcher modeled on lens-crash-watch: emits plain line, JSON line, burst, then exits once
    // on first boot and stays alive on second boot.
    let boot_count_file = dir.path().join("boots.txt");
    #[cfg(unix)]
    let watch_script = format!(
        r#"
        COUNT=$(cat '{0}' 2>/dev/null || echo 0)
        COUNT=$((COUNT + 1))
        echo "$COUNT" > '{0}'
        if [ "$COUNT" -eq 1 ]; then
            echo '12:00:01 LENS renderer:gone main window'
            echo '{{"title":"Window died","text":"separate window closed","delivery":"quiet"}}'
            echo 'burst-line-1'
            echo 'burst-line-2'
            echo 'burst-line-3'
            echo 'burst-line-4'
            echo 'burst-line-5'
            sleep 0.2
            exit 1
        fi
        echo '12:00:05 LENS is back'
        sleep 30
        "#,
        boot_count_file.display()
    );
    #[cfg(windows)]
    let watch_script = format!(
        r#"
        @echo off
        if not exist "{0}" (
            echo 1 > "{0}"
            echo 12:00:01 LENS renderer:gone main window
            echo {{"title":"Window died","text":"separate window closed","delivery":"quiet"}}
            echo burst-line-1
            echo burst-line-2
            echo burst-line-3
            echo burst-line-4
            echo burst-line-5
            exit /b 1
        )
        echo 12:00:05 LENS is back
        ping -n 30 127.0.0.1 >nul
        "#,
        boot_count_file.display()
    );
    let (prog, args) = shell_command(&watch_script);

    spawn_job_scheduler(Arc::new(state.clone()));

    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "Lens crash watch stand-in",
                "kind": "watcher",
                "program": prog,
                "args": args,
                "target": format!("thread:{thread_id}"),
                "delivery": "wake",
                "maxEventsPerMinute": 3,
                "restartInitialBackoffMs": 200
            }),
        ),
    )
    .await;
    assert!(
        created.error.is_none(),
        "watcher create failed: {:?}",
        created.error
    );
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait for first boot lines + crash + backoff restart + second boot line.
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        let msgs = thread_messages(&state, &thread_id).await;
        let got = routing::route_request(
            &state,
            Some(operator_caller()),
            rpc(3, "jobs.get", json!({ "id": job_id })),
        )
        .await;
        let restart_count = got
            .result
            .as_ref()
            .and_then(|v| v["job"]["restartCount"].as_i64())
            .unwrap_or(0);
        let running_since = got
            .result
            .as_ref()
            .and_then(|v| v["job"]["runningSinceMs"].as_i64());
        if restart_count >= 1 && running_since.is_some() && msgs.len() >= 4 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "watcher did not deliver & restart in time; restart_count={restart_count}, msgs={}",
            msgs.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let msgs = thread_messages(&state, &thread_id).await;
    assert!(
        msgs.iter().any(|m| m.contains("renderer:gone main window")),
        "missing plain watcher line in {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("separate window closed")),
        "missing JSON watcher line in {msgs:?}"
    );
    assert!(
        msgs.len() < 8,
        "rate limiter should have coalesced excess burst lines, got {} messages",
        msgs.len()
    );

    let got = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(4, "jobs.get", json!({ "id": job_id })),
    )
    .await;
    let job = &got.result.as_ref().unwrap()["job"];
    assert!(job["runningSinceMs"].as_i64().is_some());
    assert!(job["lastLineSeenAtMs"].as_i64().is_some());

    // Pause stops the watcher cleanly.
    let paused = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(5, "jobs.pause", json!({ "id": job_id })),
    )
    .await;
    assert!(paused.error.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn script_job_misfire_and_subscribed_placeholder_contract() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let (prog, args) = shell_command("echo should-not-run-on-skip");
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Misfire skip script",
                "kind": "script",
                "program": prog,
                "args": args,
                "target": "operator",
                "misfirePolicy": "skip",
                "scheduleKind": "interval",
                "intervalSecs": 300
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let mut job = ScheduledJobs::new(&store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();
    let now = now_ms();
    job.next_run_at_ms = Some(now - 300_000);
    ScheduledJobs::new(&store).update(&job).await.unwrap();
    let status = execute_due_job(&state, &job, now, false).await.unwrap();
    assert_eq!(status, "skipped");

    // Subscribed job placeholder is accepted disabled, refused if enabled before event triggers ship.
    let sub_created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "Build finished hook",
                "kind": "subscribed",
                "program": prog,
                "args": args,
                "target": "operator",
                "eventFilter": { "event": "build.finished" },
                "enabled": false
            }),
        ),
    )
    .await;
    assert!(
        sub_created.error.is_none(),
        "disabled subscribed placeholder should be accepted: {:?}",
        sub_created.error
    );
    assert_eq!(
        sub_created.result.unwrap()["job"]["kind"].as_str(),
        Some("subscribed")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unapproved_proposals_and_remote_admins_are_rejected_and_split_transport_migrates() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let local_admin_agent = Caller {
        agent_id: Some("a_admin_agent".into()),
        session: nexus_contracts::SessionId("s_admin_agent".into()),
        name: "admin-agent".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: Some("agent:a_admin_agent".into()),
    };
    let remote_human_admin = Caller {
        agent_id: None,
        session: nexus_contracts::SessionId("s_remote_owner".into()),
        name: "remote-owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: nexus_contracts::Locality::External,
        access: Some("remote".into()),
        principal_id: Some("remote:owner-peer".into()),
    };

    let (prog, args) = shell_command("echo executed");

    // 1) Remote human/owner peer cannot create or propose host script jobs at all.
    let remote_create = routing::route_request(
        &state,
        Some(remote_human_admin.clone()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Remote script attempt",
                "kind": "script",
                "program": prog,
                "args": args,
                "target": "operator",
                "scheduleKind": "interval",
                "intervalSecs": 300
            }),
        ),
    )
    .await;
    assert!(
        remote_create.error.is_some(),
        "remote human admin must not be able to create or propose host script jobs"
    );

    // 2) Local Tier::Admin agent proposing a script creates a disabled pending proposal.
    let proposed = routing::route_request(
        &state,
        Some(local_admin_agent.clone()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "Pending proposal",
                "kind": "script",
                "program": prog,
                "args": args,
                "target": "operator",
                "scheduleKind": "interval",
                "intervalSecs": 300,
                "enabled": true
            }),
        ),
    )
    .await;
    assert!(proposed.error.is_none(), "{:?}", proposed.error);
    let proposed_job = &proposed.result.as_ref().unwrap()["job"];
    let job_id = proposed_job["id"].as_str().unwrap().to_string();
    assert_eq!(proposed_job["enabled"].as_bool(), Some(false));
    assert_eq!(proposed_job["approvalState"].as_str(), Some("pending"));

    // 3) Pending proposal CANNOT be run via jobs.runNow OR execute_due_job before approval.
    let run_pending = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(3, "jobs.runNow", json!({ "id": job_id })),
    )
    .await;
    assert!(
        run_pending.error.is_some(),
        "jobs.runNow must refuse unapproved pending script proposals"
    );
    let pending_row = ScheduledJobs::new(&store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        execute_due_job(&state, &pending_row, now_ms(), true)
            .await
            .is_err(),
        "execute_due_job must refuse unapproved pending script proposals"
    );

    // 4) Both local Tier::Admin agent AND remote human admin are refused on update/enable/runNow/delete.
    for (label, caller) in [
        ("local_admin_agent", local_admin_agent),
        ("remote_human_admin", remote_human_admin),
    ] {
        for (method, params) in [
            ("jobs.update", json!({ "id": job_id, "name": "tampered" })),
            ("jobs.resume", json!({ "id": job_id })),
            ("jobs.runNow", json!({ "id": job_id })),
            ("jobs.delete", json!({ "id": job_id })),
        ] {
            let resp =
                routing::route_request(&state, Some(caller.clone()), rpc(4, method, params)).await;
            assert!(
                resp.error.is_some(),
                "{label} must be refused on {method} for script-family jobs"
            );
        }
    }

    // 5) Existing split transport.db (schema_migrations = v0.1.0_transport, legacy scheduled_jobs only)
    // upgrades cleanly via Store::migrate() to include scheduled_script_jobs & scheduled_script_job_runs.
    let transport_path = dir.path().join("transport.db");
    {
        let raw = Store::open(transport_path.to_str().unwrap()).await.unwrap();
        raw.conn
            .execute_batch(
                "CREATE TABLE schema_migrations (
                   version INTEGER PRIMARY KEY,
                   name TEXT NOT NULL,
                   applied_at INTEGER NOT NULL
                 );
                 INSERT INTO schema_migrations (version, name, applied_at)
                   VALUES (1, 'v0.1.0_transport', 1);
                 CREATE TABLE scheduled_jobs (
                   id TEXT PRIMARY KEY,
                   name TEXT NOT NULL,
                   kind TEXT NOT NULL DEFAULT 'reminder',
                   target TEXT NOT NULL,
                   delivery TEXT NOT NULL DEFAULT 'wake',
                   message TEXT NOT NULL,
                   schedule_kind TEXT NOT NULL,
                   interval_secs INTEGER,
                   clock_hour INTEGER,
                   clock_minute INTEGER,
                   weekdays_json TEXT NOT NULL DEFAULT '[]',
                   run_at_ms INTEGER,
                   time_zone TEXT NOT NULL DEFAULT 'UTC',
                   misfire_policy TEXT NOT NULL DEFAULT 'skip',
                   owner_actor_id TEXT NOT NULL,
                   allowed_actors_json TEXT NOT NULL DEFAULT '[]',
                   enabled INTEGER NOT NULL DEFAULT 1,
                   next_run_at_ms INTEGER,
                   last_run_at_ms INTEGER,
                   last_status TEXT,
                   last_error TEXT,
                   created_at_ms INTEGER NOT NULL,
                   updated_at_ms INTEGER NOT NULL
                 );",
            )
            .await
            .unwrap();
    }
    let upgraded = Store::open(transport_path.to_str().unwrap()).await.unwrap();
    upgraded.migrate().await.unwrap();
    assert!(
        ScheduledJobs::new(&upgraded)
            .list_pending_proposals()
            .await
            .is_ok(),
        "upgraded split transport.db must have scheduled_script_jobs table"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn on_change_retries_after_delivery_error_and_discloses_approval_schedule_and_actors() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let missing_thread = "t_missing_until_later";
    let (prog, args) = shell_command("echo steady-output");
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Change retry probe",
                "kind": "script",
                "program": prog,
                "args": args,
                "target": format!("thread:{missing_thread}"),
                "delivery": "quiet",
                "notifyWhen": "on_change",
                "scheduleKind": "interval",
                "intervalSecs": 600
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Run 1 against missing thread: must record failure and NOT advance last_output_hash.
    let run1 = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.runNow", json!({ "id": job_id })),
    )
    .await;
    assert!(run1.error.is_none());
    let row_after_fail = ScheduledJobs::new(&store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        row_after_fail.last_output_hash.is_none(),
        "last_output_hash must not advance when delivery fails"
    );
    let runs1 = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(20, "jobs.runs", json!({ "id": job_id, "limit": 5 })),
    )
    .await;
    assert_eq!(
        runs1.result.unwrap()["runs"][0]["status"].as_str(),
        Some("failed")
    );

    // Create the thread now and repeat with the EXACT same output -> must deliver!
    let made = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(21, "thread.new", json!({ "name": missing_thread })),
    )
    .await;
    assert!(made.error.is_none(), "thread.new failed: {:?}", made.error);
    let run2 = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(3, "jobs.runNow", json!({ "id": job_id })),
    )
    .await;
    assert!(run2.error.is_none());
    assert_eq!(thread_messages(&state, missing_thread).await.len(), 1);
    let row_after_ok = ScheduledJobs::new(&store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();
    assert!(row_after_ok.last_output_hash.is_some());

    // Proposal question must disclose schedule and allowedActors before approval.
    let filter = nexus::daemon::core_events::CoreEventFilter {
        events: std::collections::HashSet::from([
            nexus::daemon::core_events::EVENT_LIVE_QUESTION.to_string()
        ]),
        sessions: None,
        agents: None,
    };
    let (sub, _) = state.core_events.subscribe(filter);
    let (p_prog, p_args) = shell_command("echo proposal");
    let proposed = routing::route_request(
        &state,
        Some(Caller {
            agent_id: Some(nexus_contracts::AgentId("a_prop".into())),
            session: SessionId("s_prop".into()),
            name: "proposer".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        }),
        rpc(
            4,
            "jobs.create",
            json!({
                "name": "Disclosed proposal",
                "kind": "script",
                "program": p_prog,
                "args": p_args,
                "target": "operator",
                "scheduleKind": "interval",
                "intervalSecs": 900,
                "allowedActors": ["a_helper"]
            }),
        ),
    )
    .await;
    assert!(proposed.error.is_none(), "{:?}", proposed.error);
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
        .await
        .expect("expected job_proposal question event");
    let frame = match ev {
        nexus::daemon::core_events::SubscriberDelivery::Frame { frame, .. } => frame,
        other => panic!("expected frame, got {other:?}"),
    };
    assert_eq!(frame.data["scheduleKind"], "interval");
    assert_eq!(frame.data["schedule"]["intervalSecs"], 900);
    assert_eq!(frame.data["allowedActors"], json!(["a_helper"]));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watcher_cancel_during_wait_does_not_restart_and_queued_script_rechecks_pause() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = Arc::new(AppState::wire(store.clone(), &Config::default()));
    // It MUST NOT start a second time.
    let starts_file = dir.path().join("watcher_starts.txt");
    let cmd_str = format!(
        "echo started >> '{}'; exec 1>&-; sleep 1",
        starts_file.display()
    );
    let (w_prog, w_args) = shell_command(&cmd_str);
    let w_created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Close stdout sleeper",
                "kind": "watcher",
                "program": w_prog,
                "args": w_args,
                "target": "operator",
                "restartInitialBackoffMs": 100
            }),
        ),
    )
    .await;
    assert!(w_created.error.is_none(), "{:?}", w_created.error);
    let w_id = w_created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    state.job_exec.reconcile_watchers(&state).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let paused = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.pause", json!({ "id": w_id })),
    )
    .await;
    assert!(paused.error.is_none(), "{:?}", paused.error);
    state.job_exec.reconcile_watchers(&state).await;
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    let lines = std::fs::read_to_string(&starts_file).unwrap_or_default();
    assert_eq!(
        lines.lines().count(),
        1,
        "watcher must start exactly once when paused during child.wait, got: {lines:?}"
    );
    let w_row = ScheduledJobs::new(&store)
        .get(&w_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(w_row.last_status.as_deref(), Some("stopped"));

    // 2. Queued script job rechecks paused state after acquiring the semaphore.
    let marker = dir.path().join("should_not_exist.txt");
    let (s_prog, s_args) = shell_command(&format!("echo ran > '{}'", marker.display()));
    let s_created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            3,
            "jobs.create",
            json!({
                "name": "Paused while queued",
                "kind": "script",
                "program": s_prog,
                "args": s_args,
                "target": "operator",
                "scheduleKind": "interval",
                "intervalSecs": 3600
            }),
        ),
    )
    .await;
    assert!(s_created.error.is_none(), "{:?}", s_created.error);
    let s_id = s_created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Hold all 4 script semaphore permits.
    let sem = state.job_exec.script_semaphore();
    let permits = sem.acquire_many_owned(4).await.unwrap();
    let state_bg = state.clone();
    let s_id_bg = s_id.clone();
    let run_task = tokio::spawn(async move {
        routing::route_request(
            &state_bg,
            Some(operator_caller()),
            rpc(4, "jobs.runNow", json!({ "id": s_id_bg })),
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let _ = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(5, "jobs.pause", json!({ "id": s_id })),
    )
    .await;
    drop(permits);
    let resp = run_task.await.unwrap();
    assert!(resp.error.is_none(), "{:?}", resp.error);
    assert!(
        !marker.exists(),
        "script job paused while queued must not execute after acquiring semaphore"
    );
    let s_runs = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(6, "jobs.runs", json!({ "id": s_id, "limit": 5 })),
    )
    .await;
    assert_eq!(
        s_runs.result.unwrap()["runs"][0]["status"].as_str(),
        Some("skipped")
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn script_output_excerpt_reserves_separator_and_keeps_both_tails() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(tmp.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let (prog, args) = shell_command(
        "head -c 8192 /dev/zero | tr '\\0' 'A'; head -c 8182 /dev/zero | tr '\\0' 'B' >&2; printf 'FINALERROR' >&2",
    );
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "both-tails",
                "target": "operator",
                "kind": "script",
                "program": prog,
                "args": args,
                "notifyWhen": "always",
                "scheduleKind": "interval",
                "intervalSecs": 3600
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let run = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.runNow", json!({ "id": job_id })),
    )
    .await;
    assert!(run.error.is_none(), "{:?}", run.error);
    let runs = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(3, "jobs.runs", json!({ "id": job_id, "limit": 5 })),
    )
    .await;
    let run_row = runs.result.unwrap()["runs"][0].clone();
    let excerpt = run_row["outputExcerpt"].as_str().unwrap().to_string();
    assert!(
        excerpt.len() <= 16_384,
        "excerpt exceeded 16384 bytes: {}",
        excerpt.len()
    );
    assert!(
        excerpt.ends_with("FINALERROR"),
        "expected stderr tail FINALERROR to be preserved, run={run_row:?}"
    );
    assert!(
        excerpt.contains("\n[stderr]\n"),
        "expected stdout/stderr separator to be preserved, run={run_row:?}"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watcher_preserves_partial_line_across_burst_flush_select() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(tmp.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = Arc::new(AppState::wire(store.clone(), &Config::default()));

    let (prog, args) =
        shell_command("printf 'one\\ntwo\\nprefix'; sleep 0.9; printf 'suffix\\n'; sleep 2");
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "partial-watcher",
                "target": "operator",
                "kind": "watcher",
                "program": prog,
                "args": args,
                "maxEventsPerMinute": 1,
                "restartInitialBackoffMs": 100
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    state.job_exec.reconcile_watchers(&state).await;

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(4);
    let mut saw_joined = false;
    let mut last_job = json!(null);
    while tokio::time::Instant::now() < deadline {
        let got = routing::route_request(
            &state,
            Some(operator_caller()),
            rpc(2, "jobs.get", json!({ "id": job_id })),
        )
        .await;
        if let Some(job) = got.result.as_ref().map(|r| r["job"].clone()) {
            if let Some(last) = job["lastLineExcerpt"].as_str() {
                if last.contains("prefixsuffix") {
                    saw_joined = true;
                    break;
                }
            }
            last_job = job;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let _ = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(3, "jobs.pause", json!({ "id": job_id })),
    )
    .await;
    state.job_exec.reconcile_watchers(&state).await;
    assert!(
        saw_joined,
        "watcher dropped partial line prefix across burst flush select; last_job={last_job:?}"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watcher_terminates_process_group_before_restart_after_stdout_close_timeout() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(tmp.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = Arc::new(AppState::wire(store.clone(), &Config::default()));

    let marker = tmp.path().join("pids.txt");
    let (prog, args) = shell_command(&format!(
        "exec 1>&-; sleep 8 & echo $! >> '{}'; wait",
        marker.display()
    ));
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "orphan-watcher",
                "target": "operator",
                "kind": "watcher",
                "program": prog,
                "args": args,
                "restartInitialBackoffMs": 100
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    state.job_exec.reconcile_watchers(&state).await;

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(6);
    let mut pids: Vec<i32> = Vec::new();
    while tokio::time::Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(&marker) {
            pids = text
                .lines()
                .filter_map(|l| l.trim().parse::<i32>().ok())
                .collect();
            if pids.len() >= 2 {
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let last_job = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(9, "jobs.get", json!({ "id": job_id })),
    )
    .await
    .result
    .map(|r| r["job"].clone());
    let _ = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.pause", json!({ "id": job_id })),
    )
    .await;
    state.job_exec.reconcile_watchers(&state).await;
    assert!(
        pids.len() >= 2,
        "expected watcher to restart at least once, got {:?}; last_job={last_job:?}",
        pids
    );
    let first_alive = unsafe { libc::kill(pids[0], 0) } == 0;
    assert!(
        !first_alive,
        "first sleep descendant pid {} must be terminated before watcher restart",
        pids[0]
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watcher_terminates_children_before_restart_when_leader_exits_normally() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(tmp.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = Arc::new(AppState::wire(store.clone(), &Config::default()));

    let pid_file = tmp.path().join("first_child.pid");
    let status_file = tmp.path().join("second_start_status.txt");
    let script = format!(
        "if [ -f '{pid}' ]; then \
           first=$(cat '{pid}'); \
           if kill -0 \"$first\" 2>/dev/null && [ \"$(awk '{{print $3}}' /proc/$first/stat 2>/dev/null)\" != \"Z\" ]; then \
             echo \"ALIVE:$first\" >> '{status}'; \
           else \
             echo \"GONE:$first\" >> '{status}'; \
           fi; \
         fi; \
         sleep 8 </dev/null >/dev/null 2>&1 & \
         if [ ! -f '{pid}' ]; then echo $! > '{pid}'; fi; \
         exit 0",
        pid = pid_file.display(),
        status = status_file.display(),
    );
    let (prog, args) = shell_command(&script);
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "exiting-leader-watcher",
                "target": "operator",
                "kind": "watcher",
                "program": prog,
                "args": args,
                "restartInitialBackoffMs": 100
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    state.job_exec.reconcile_watchers(&state).await;

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(6);
    let mut observed = String::new();
    while tokio::time::Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(&status_file) {
            if !text.trim().is_empty() {
                observed = text;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let _ = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.pause", json!({ "id": job_id })),
    )
    .await;
    state.job_exec.reconcile_watchers(&state).await;

    assert!(
        observed.lines().next().is_some_and(|l| l.starts_with("GONE:")),
        "expected first child to be gone at second start after normal leader exit, got: {observed:?}"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watcher_terminates_child_inheriting_stdout_and_delivers_final_line_before_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(tmp.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = Arc::new(AppState::wire(store.clone(), &Config::default()));

    let made = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "thread.new",
            json!({ "name": "inherited-stdout-alerts" }),
        ),
    )
    .await;
    assert!(made.error.is_none(), "thread.new failed: {:?}", made.error);

    let pid_file = tmp.path().join("inherited_child.pid");
    let status_file = tmp.path().join("inherited_second_start.txt");
    // Background sleeper deliberately inherits stdout so EOF never arrives while it lives.
    let script = format!(
        "if [ -f '{pid}' ]; then \
           first=$(cat '{pid}'); \
           if kill -0 \"$first\" 2>/dev/null && [ \"$(awk '{{print $3}}' /proc/$first/stat 2>/dev/null)\" != \"Z\" ]; then \
             echo \"ALIVE:$first\" >> '{status}'; \
           else \
             echo \"GONE:$first\" >> '{status}'; \
           fi; \
           exit 0; \
         fi; \
         sleep 10 </dev/null & \
         echo $! > '{pid}'; \
         echo 'FINAL_LINE_BEFORE_EXIT'; \
         exit 0",
        pid = pid_file.display(),
        status = status_file.display(),
    );
    let (prog, args) = shell_command(&script);
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "inherited-stdout-watcher",
                "target": "thread:inherited-stdout-alerts",
                "kind": "watcher",
                "program": prog,
                "args": args,
                "restartInitialBackoffMs": 100
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    state.job_exec.reconcile_watchers(&state).await;

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(6);
    let mut observed = String::new();
    while tokio::time::Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(&status_file) {
            if !text.trim().is_empty() {
                observed = text;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let msgs = thread_messages(&state, "inherited-stdout-alerts").await;

    let _ = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.pause", json!({ "id": job_id })),
    )
    .await;
    state.job_exec.reconcile_watchers(&state).await;

    assert!(
        observed
            .lines()
            .next()
            .is_some_and(|l| l.starts_with("GONE:")),
        "expected inherited-stdout child to be gone before second start, got: {observed:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("FINAL_LINE_BEFORE_EXIT")),
        "expected final line emitted before leader exit to be delivered, got: {msgs:?}"
    );
}
