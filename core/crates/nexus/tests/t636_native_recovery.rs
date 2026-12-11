//! T-636 native-mechanism qualification through a real isolated daemon.
//!
//! This test-side controller exercises conditional recovery, not production SDK scheduling.
//! Native quota gates simulate process refusal; no provider allowance or model probe is claimed.
//! Run only in a disposable validator (private homes/PID/network; no host auth or user manager).
#![cfg(unix)]

use nexus_contracts::{DaemonIpcCall, DaemonIpcResponse};
use serde_json::{json, Value};
use std::{
    cell::Cell,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

#[path = "support/shared_t636_native_fixture.rs"]
mod native_fixture;
use native_fixture::ScratchEnv;

static REQUEST: AtomicU64 = AtomicU64::new(0);

fn records(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).expect("complete native journal record"))
        .collect()
}

fn wait_for(description: &str, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(25);
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("bounded native qualification timed out: {description}");
}

struct Controller<'a> {
    env: &'a ScratchEnv,
    rt: tokio::runtime::Runtime,
    harness: &'a str,
    sid: String,
    aid: String,
    attempts: Cell<u32>,
    headless_pid_log: Option<PathBuf>,
}

impl<'a> Controller<'a> {
    fn ipc(&self, call: DaemonIpcCall) -> DaemonIpcResponse {
        self.env.operator_ipc(&self.rt, call)
    }

    fn snapshot(&self) -> Value {
        let response = self.ipc(DaemonIpcCall::Query {
            method: "recoverySnapshot".into(),
            params: json!({"sessionId": self.sid}),
        });
        assert!(
            response.error.is_none(),
            "native recovery snapshot: {:?}",
            response.error
        );
        let result = response.result.expect("snapshot result");
        assert_eq!(result["sessionId"], self.sid);
        if !self.aid.is_empty() {
            assert_eq!(result["agentId"], self.aid);
        }
        assert!(result["revision"]
            .as_u64()
            .is_some_and(|r| r > 0 && r <= 9_007_199_254_740_991));
        result
    }

    fn recover(&self, revision: &Value) -> DaemonIpcResponse {
        let attempt = self.attempts.get() + 1;
        self.attempts.set(attempt);
        assert!(
            attempt <= 8,
            "test-side controller exceeded its explicit recovery-call budget"
        );
        eprintln!(
            "T636_TEST_CONTROLLER harness={} attempt={attempt} revision={revision}",
            self.harness
        );
        self.ipc(DaemonIpcCall::Command {
            command_id: format!("t636-recover-{}", REQUEST.fetch_add(1, Ordering::Relaxed)),
            kind: "harness.recover".into(),
            idempotency_key: None,
            params: json!({"sessionId": self.sid, "expectedRevision": revision}),
        })
    }

    fn native_pids(&self) -> Vec<i32> {
        let mut pids = if let Some(path) = &self.headless_pid_log {
            ScratchEnv::recorded_pids(path)
        } else if self.harness == "codex" {
            ScratchEnv::recorded_pids(&self.env.codex_pid_log)
        } else {
            records(&self.env.nexus_home.join("native-launches.jsonl"))
                .iter()
                .filter(|row| row["harness"] == self.harness && row["sessionId"] == self.sid)
                .filter_map(|row| row["pid"].as_i64().and_then(|pid| i32::try_from(pid).ok()))
                .collect()
        };
        pids.sort_unstable();
        pids.dedup();
        pids
    }

    fn alive(&self) -> Vec<i32> {
        self.native_pids()
            .into_iter()
            .filter(|pid| ScratchEnv::pid_is_alive(*pid))
            .collect()
    }

    fn native_identity_ready(&self) {
        wait_for("native root persisted before the deliberate crash", || {
            self.rt.block_on(async {
                let db = libsql::Builder::new_local(self.env.nexus_home.join("nexus.db"))
                    .build()
                    .await
                    .unwrap();
                let mut rows = db
                    .connect()
                    .unwrap()
                    .query(
                        "SELECT native_resume_key FROM identity_sessions WHERE runtime_id=?1",
                        libsql::params![self.sid.as_str()],
                    )
                    .await
                    .unwrap();
                rows.next()
                    .await
                    .unwrap()
                    .and_then(|row| row.get::<String>(0).ok())
                    .is_some_and(|key| !key.is_empty())
            })
        });
    }

    fn running(&self) {
        wait_for("same session has one running native owner", || {
            let snapshot = self.snapshot();
            snapshot["status"] == "running"
                && snapshot["desired"] == "running"
                && self.alive().len() == 1
        });
    }

    fn deliveries(&self) -> Vec<Value> {
        let response = self.ipc(DaemonIpcCall::Query {
            method: "local.store.export".into(),
            params: json!({"kind":"delivery_outcomes","limit":100}),
        });
        assert!(
            response.error.is_none(),
            "transport delivery projection: {:?}",
            response.error
        );
        response.result.unwrap()["rows"]
            .as_array()
            .expect("delivery rows")
            .clone()
    }

    fn assert_committed_delivery(&self, message_id: &str) {
        use nexus::daemon::gateway_stream_socket::{
            write_gateway_client_frame, GatewayStreamClientFrame, GatewayStreamEndpoint,
            GatewayStreamFrame,
        };
        use nexus_contracts::GatewayProjectionKind;
        use tokio::io::AsyncReadExt;
        // The queue's in_flight row is intentionally retired immediately after this committed
        // projection fact (event_loop::project_delivery_settlement). Observe the existing stream;
        // never turn retention of that boot-scoped row into a delivery contract or invent an ACK.
        let endpoint: GatewayStreamEndpoint = serde_json::from_str(
            &fs::read_to_string(self.env.nexus_home.join("gateway-stream-endpoint.json")).unwrap(),
        )
        .unwrap();
        let payload = self
            .rt
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(10), async {
                    let mut stream = tokio::net::UnixStream::connect(&endpoint.path)
                        .await
                        .unwrap();
                    write_gateway_client_frame(
                        &mut stream,
                        &GatewayStreamClientFrame::Hello {
                            version: endpoint.version,
                            token: endpoint.token,
                            subscriptions: vec![],
                            hooks: None,
                        },
                    )
                    .await
                    .unwrap();
                    // Reuse the production framing/schema, as in tests/gateway_stream_socket.rs.
                    // This fixture generates fewer than one 1,000-event replay batch; no persistence ACK
                    // is fabricated by this observation-only consumer.
                    for _ in 0..1024 {
                        let len = stream.read_u32().await.unwrap() as usize;
                        assert!(
                            (1..=16 * 1024 * 1024).contains(&len),
                            "bounded projection frame"
                        );
                        let mut raw = vec![0_u8; len];
                        stream.read_exact(&mut raw).await.unwrap();
                        let frame: GatewayStreamFrame = serde_json::from_slice(&raw).unwrap();
                        match frame {
                            GatewayStreamFrame::Projection { event }
                                if event.kind == GatewayProjectionKind::DeliverySettled
                                    && event.payload["messageId"] == message_id
                                    && event.payload["recipientSessionId"] == self.sid =>
                            {
                                return event.payload;
                            }
                            GatewayStreamFrame::ProjectionGap { .. } => {
                                panic!("canonical fixture delivery fact was lost")
                            }
                            GatewayStreamFrame::Error { code, message } => {
                                panic!("projection observation {code}: {message}")
                            }
                            _ => {}
                        }
                    }
                    panic!("native fixture exceeded bounded projection replay");
                })
                .await
            })
            .expect("exact message must emit a committed delivery.settled projection");
        assert!(
            matches!(payload["state"].as_str(), Some("delivered" | "acked")),
            "native receipt must settle honestly for exact SID/message: {payload}"
        );
        eprintln!(
            "T636_NATIVE_DELIVERY harness={} message={message_id} state={}",
            self.harness, payload["state"]
        );
    }

    fn silent(&self) {
        let journal = records(&self.env.nexus_home.join("native-inputs.jsonl"));
        assert!(
            !journal
                .iter()
                .any(|r| r["phase"] == "input" || r["phase"] == "completed"),
            "recovery must not create any native user/system input or completion: {journal:?}"
        );
        let codex = records(&self.env.root.path().join("codex-requests.jsonl"));
        assert!(
            !codex
                .iter()
                .any(|r| r["method"] == "turn/start" || r["method"] == "turn/steer"),
            "recovery must not start or steer a Codex model turn: {codex:?}"
        );
        assert!(
            records(&self.env.root.path().join("acp-prompts.jsonl")).is_empty(),
            "readiness must not issue an ACP model prompt"
        );
        assert!(
            self.deliveries().is_empty(),
            "recovery manufactured volatile delivery rows"
        );
        // Read-only test assertions on scratch durable artifacts; the daemon remains the writer.
        self.rt.block_on(async {
            let db = libsql::Builder::new_local(self.env.nexus_home.join("nexus.db")).build().await.unwrap();
            let conn = db.connect().unwrap();
            for sql in [
                "SELECT COUNT(*) FROM command_intents WHERE kind IN ('harness.prompt','harness.steer')",
                "SELECT COUNT(*) FROM delivery_obligations",
            ] {
                let mut rows = conn.query(sql, ()).await.unwrap();
                assert_eq!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 0,
                    "recovery manufactured delivery work: {sql}");
            }
        });
    }

    fn control(&self, file: &str, body: &str) {
        let dir = self
            .env
            .nexus_home
            .join("fixture-controls")
            .join(self.harness);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(file), body).unwrap();
    }

    fn clear(&self, file: &str) {
        fs::remove_file(
            self.env
                .nexus_home
                .join("fixture-controls")
                .join(self.harness)
                .join(file),
        )
        .unwrap();
    }

    fn exit(&self, mode: &str) {
        eprintln!(
            "T636_NATIVE_CHECKPOINT harness={} phase=exit mode={mode}",
            self.harness
        );
        let pid = self.alive();
        assert_eq!(pid.len(), 1);
        if mode == "crash" {
            // Only a PID journaled by this private fixture is signalled.
            assert_eq!(unsafe { libc::kill(pid[0], libc::SIGKILL) }, 0);
        } else {
            self.control("self-exit", mode);
        }
        wait_for(
            "native fixture exits without a daemon recovery call",
            || self.alive().is_empty(),
        );
        wait_for("snapshot observes native exit", || {
            self.snapshot()["status"] == "exited"
        });
    }

    fn unavailable_attempt(&self) {
        let reply = self.recover(&self.snapshot()["revision"]);
        let verdict = if reply.error.is_some() {
            "native-open-error"
        } else {
            assert_eq!(reply.result.unwrap()["sessionId"], self.sid);
            "native-spawn-admitted-then-exited"
        };
        // Headed PTY publication acknowledges a spawned mux/native process, not a stable future
        // process or a native SessionStart handshake (revive_headed.rs::HeadedPty publication).
        // The former direct-error-only assertion overstated that admission contract. Keep the
        // stronger readiness verdict: failed native open MUST settle Exited with zero owners
        // while the unavailable gate is still closed, before any clear/retry or Running claim.
        wait_for(
            "unavailable native attempt settles exited with zero owners",
            || self.alive().is_empty() && self.snapshot()["status"] == "exited",
        );
        eprintln!(
            "T636_NATIVE_ATTEMPT harness={} verdict={verdict} status=exited owners=0",
            self.harness
        );
    }

    fn resume(&self) {
        let snapshot = self.snapshot();
        assert_eq!(snapshot["desired"], "running");
        assert_eq!(snapshot["resumable"], true);
        let reply = self.recover(&snapshot["revision"]);
        assert!(
            reply.error.is_none(),
            "conditional native recovery failed: {:?}",
            reply.error
        );
        assert_eq!(
            reply.result.unwrap()["sessionId"],
            self.sid,
            "recovery must return exact SID"
        );
        self.running();
    }

    fn exact_native_root(&self) {
        if self.harness == "codex" {
            let viewers = ScratchEnv::recorded_pids(&self.env.pid_log)
                .into_iter()
                .filter(|pid| ScratchEnv::pid_is_alive(*pid))
                .count();
            assert_eq!(
                viewers, 1,
                "one native Codex viewer must own the conversation"
            );
            let requests = records(&self.env.root.path().join("codex-requests.jsonl"));
            let resumes: Vec<_> = requests
                .iter()
                .filter(|r| r["method"] == "thread/resume")
                .collect();
            assert!(!resumes.is_empty());
            assert!(resumes
                .iter()
                .all(|r| r["params"]["threadId"] == "codex-thread-e2e"));
            assert!(
                !requests.iter().any(|r| r["method"] == "thread/start"),
                "native recovery created a new conversation"
            );
        } else {
            let launches = records(&self.env.nexus_home.join("native-launches.jsonl"));
            let ours: Vec<_> = launches
                .iter()
                .filter(|r| r["harness"] == self.harness)
                .collect();
            assert!(!ours.is_empty());
            let first = ours[0];
            assert!(
                ours.iter().all(|r| r["nativeId"] == first["nativeId"]
                    && r["sessionId"] == self.sid
                    && r["agentId"] == self.aid),
                "recovery changed native/SID/AID ownership: {ours:?}"
            );
            if matches!(self.harness, "claude" | "agy") {
                for resumed in ours.iter().skip(1) {
                    let args = resumed["argv"].as_array().unwrap();
                    let flag = if self.harness == "agy" {
                        "--conversation"
                    } else {
                        "--resume"
                    };
                    let exact_resume = args.iter().enumerate().any(|(i, arg)| {
                        arg == flag && args.get(i + 1) == Some(&first["nativeId"])
                            || arg.as_str().is_some_and(|arg| {
                                arg == format!("{flag}={}", first["nativeId"].as_str().unwrap())
                            })
                    });
                    assert!(
                        exact_resume,
                        "successor must explicitly resume the exact native conversation: {resumed}"
                    );
                }
            }
            if self.harness == "opencode" {
                let roots = records(&self.env.home.join("native-launches.jsonl"));
                let ready: Vec<_> = roots.iter().filter(|r| !r["root"].is_null()).collect();
                assert!(ready
                    .iter()
                    .all(|r| r["root"] == "ses_fixture_exact" && r["db"] == ready[0]["db"]));
            }
        }
        assert_eq!(self.alive().len(), 1, "exactly one current native owner");
    }
}

fn qualify(harness: &str) {
    let mut env = ScratchEnv::new();
    fs::write(
        env.nexus_home.join("nexus.toml"),
        "revive_on_startup = true\nheartbeat_ttl_ms = 2000\nrevive_crash_loop_window_ms = 1000\nrevive_base_backoff_ms = 200\nrevive_max_backoff_ms = 500\n",
    )
    .unwrap();
    env.start_daemon("t636-native.log");
    let name = format!("t636-{harness}");
    let mut args = vec![
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        &name,
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        harness,
    ];
    if harness == "codex" {
        args.extend(["resume", "codex-thread-e2e"]);
    }
    let launch: Value = serde_json::from_str(&env.cli_ok(&args)).unwrap();
    eprintln!("T636_NATIVE_CHECKPOINT harness={harness} phase=launched");
    let mut controller = Controller {
        env: &env,
        rt: tokio::runtime::Runtime::new().unwrap(),
        harness,
        sid: launch["sessionId"].as_str().unwrap().into(),
        aid: String::new(),
        attempts: Cell::new(0),
        headless_pid_log: None,
    };
    controller.aid = controller.snapshot()["agentId"].as_str().unwrap().into();
    controller.running();
    eprintln!("T636_NATIVE_CHECKPOINT harness={harness} phase=running");
    controller.native_identity_ready();
    eprintln!("T636_NATIVE_CHECKPOINT harness={harness} phase=native-id-durable");
    controller.silent();
    eprintln!("T636_NATIVE_CHECKPOINT harness={harness} phase=silent");

    for mode in ["crash", "ordinary", "simulated-quota"] {
        if mode == "simulated-quota" {
            controller.control(
                "unavailable",
                "native fixture unavailable; no provider request",
            );
        }
        controller.exit(mode);
        // Outwait both the old readiness sampler and one heartbeat TTL.
        // No daemon built-in continuous controller may silently replace the owner.
        std::thread::sleep(Duration::from_millis(2200));
        assert!(controller.alive().is_empty());
        controller.silent();
        if mode == "simulated-quota" {
            controller.unavailable_attempt();
            controller.silent();
            std::thread::sleep(Duration::from_millis(250)); // external test-controller backoff
            controller.clear("unavailable");
        }
        controller.resume();
        controller.exact_native_root();
        controller.silent();
    }

    // A living but unresponsive owner is not affirmative exit evidence and grants no kill license.
    controller.control("unresponsive", "1");
    let owner = controller.alive();
    let launches = controller.native_pids();
    let live = controller.snapshot();
    assert!(matches!(
        live["status"].as_str(),
        Some("running" | "unverified")
    ));
    assert!(controller.recover(&live["revision"]).error.is_some());
    std::thread::sleep(Duration::from_millis(350));
    assert_eq!(controller.alive(), owner);
    assert_eq!(controller.native_pids(), launches);
    controller.silent();
    controller.clear("unresponsive");

    // One actual user message after recovery yields exactly one native input and completion.
    let operator: Value = serde_json::from_str(&env.cli_ok(&["whoami", "--json"])).unwrap();
    assert_eq!(operator["sessionId"], "local-operator");
    let message = format!("T636_ACTUAL_FIXTURE_MESSAGE_{harness}");
    let sent = env.cli_as_operator(&["dm", &name, "-m", &message]);
    assert!(
        sent.status.success(),
        "actual fixture message: {}",
        String::from_utf8_lossy(&sent.stderr)
    );
    wait_for("one actual native input and one completion", || {
        let journal = records(&env.nexus_home.join("native-inputs.jsonl"));
        journal.iter().filter(|r| r["phase"] == "input").count() == 1
            && journal.iter().filter(|r| r["phase"] == "completed").count() == 1
    });
    let message_id = String::from_utf8(sent.stdout).unwrap().trim().to_string();
    assert!(
        message_id.starts_with("m_"),
        "actual send must return its exact message id"
    );
    controller.assert_committed_delivery(&message_id);
    std::thread::sleep(Duration::from_millis(500));
    let journal = records(&env.nexus_home.join("native-inputs.jsonl"));
    assert_eq!(
        journal.iter().filter(|r| r["phase"] == "input").count(),
        1,
        "actual input delivered more than once: {journal:?}"
    );
    assert_eq!(
        journal.iter().filter(|r| r["phase"] == "completed").count(),
        1
    );
    if harness == "codex" {
        let requests = records(&env.root.path().join("codex-requests.jsonl"));
        let turns: Vec<_> = requests
            .iter()
            .filter(|r| r["method"] == "turn/start" || r["method"] == "turn/steer")
            .collect();
        assert_eq!(turns.len(), 1);
        assert!(turns[0].to_string().contains(&message));
    } else {
        assert!(journal
            .iter()
            .any(|r| r["phase"] == "input"
                && r["text"].as_str().is_some_and(|s| s.contains(&message))));
    }

    // Stop linearizes during test-controller failed-open backoff; an old or fresh recover loses.
    controller.control("unavailable", "1");
    controller.exit("simulated-quota");
    controller.unavailable_attempt();
    let before_stop = controller.snapshot();
    let launched = controller.native_pids();
    env.cli_ok(&["admin", "remove", &name, "--kill"]);
    let stopped = controller.snapshot();
    assert_eq!(stopped["desired"], "operator_stopped");
    assert!(stopped["revision"].as_u64().unwrap() > before_stop["revision"].as_u64().unwrap());
    controller.clear("unavailable");
    assert!(controller.recover(&before_stop["revision"]).error.is_some());
    assert!(controller.recover(&stopped["revision"]).error.is_some());
    std::thread::sleep(Duration::from_millis(500));
    assert!(controller.alive().is_empty());
    assert_eq!(controller.native_pids(), launched);
    assert_eq!(
        records(&env.nexus_home.join("native-inputs.jsonl"))
            .iter()
            .filter(|r| r["phase"] == "input")
            .count(),
        1
    );
    assert_eq!(
        controller.attempts.get(),
        8,
        "bounded explicit controller call ledger"
    );
    eprintln!("T636_NATIVE_QUALIFIED harness={harness} aid={} sid={} modes=crash,self-exit,simulated-quota,operator-stop,alive-unresponsive; test-side-controller only", controller.aid, controller.sid);
}

#[test]
fn t636_claude_native_conditional_recovery() {
    qualify("claude");
}
#[test]
fn t636_antigravity_native_conditional_recovery() {
    qualify("agy");
}
#[test]
fn t636_codex_native_conditional_recovery() {
    qualify("codex");
}
#[test]
fn t636_opencode_native_conditional_recovery() {
    qualify("opencode");
}

// One real headless ACP executable control complements the four headed/native paths above.
// This does not claim a four-harness-by-two-mode matrix, and never sends a model prompt.
#[test]
fn t636_actual_headless_acp_failed_open_resumes_exact_root_and_newer_stop_wins() {
    use std::os::unix::fs::PermissionsExt;
    const ACP_BIN: &str = env!("CARGO_BIN_EXE_nexus_model_fixture_acp");
    let mut env = ScratchEnv::new();
    let control = env.nexus_home.join("fixture-controls/agy");
    fs::create_dir_all(&control).unwrap();
    let wire = env.root.path().join("headless-acp-wire.jsonl");
    // Substitute only the provider executable; the daemon's actual ACP engine opens a real
    // subprocess and performs initialize/session-new/session-resume over its normal transport.
    // The existing raw peer handles resume; advertise that capability explicitly for AGY's
    // canonical resume route rather than bypassing the daemon's exact-resume refusal.
    let initialize = json!({"protocolVersion":1,"agentCapabilities":{
        "loadSession":true,"sessionCapabilities":{"resume":{}}
    }});
    let wrapper = format!(
        "#!/bin/sh\necho $$ >> '{}'\nif [ -f '{}' ]; then exit 42; fi\nexport FAKE_ACP_SESSION_PROTOCOL=1\nexport FAKE_ACP_PROTOCOL_INITIALIZE_RESULT='{initialize}'\nexport FAKE_ACP_PROTOCOL_WIRE_WITNESS='{}'\nexport FAKE_ACP_PROMPT_JOURNAL='{}'\nexec '{}' \"$@\"\n",
        env.pid_log.display(), control.join("unavailable").display(), wire.display(),
        env.root.path().join("acp-prompts.jsonl").display(), ACP_BIN,
    );
    fs::write(env.bin_dir.join("agy"), wrapper).unwrap();
    fs::set_permissions(env.bin_dir.join("agy"), fs::Permissions::from_mode(0o755)).unwrap();
    env.start_daemon("t636-headless-acp.log");
    let name = "t636-headless-acp";
    let launch: Value = serde_json::from_str(&env.cli_ok(&[
        "launch",
        "--headless",
        "--json",
        "--name",
        name,
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ]))
    .unwrap();
    let mut controller = Controller {
        env: &env,
        rt: tokio::runtime::Runtime::new().unwrap(),
        harness: "agy",
        sid: launch["sessionId"].as_str().unwrap().into(),
        aid: String::new(),
        attempts: Cell::new(0),
        headless_pid_log: Some(env.pid_log.clone()),
    };
    controller.aid = controller.snapshot()["agentId"].as_str().unwrap().into();
    controller.running();
    controller.native_identity_ready();
    controller.silent();
    let requests = records(&wire);
    assert_eq!(
        requests
            .iter()
            .filter(|r| r["method"] == "session/new")
            .count(),
        1
    );
    assert!(!requests.iter().any(|r| r["method"] == "session/prompt"));

    controller.control("unavailable", "confirmed fixture native-open refusal");
    let first = controller.alive();
    assert_eq!(first.len(), 1);
    assert_eq!(unsafe { libc::kill(first[0], libc::SIGTERM) }, 0);
    wait_for("real ACP native process exits", || {
        controller.alive().is_empty()
    });
    wait_for("headless native exit is affirmative", || {
        controller.snapshot()["status"] == "exited"
    });
    controller.unavailable_attempt();
    controller.silent();
    controller.clear("unavailable");
    controller.resume();
    controller.silent();
    let requests = records(&wire);
    assert_eq!(
        requests
            .iter()
            .filter(|r| r["method"] == "session/new")
            .count(),
        1,
        "headless recovery must not silently create another native conversation"
    );
    let native_roots: Vec<_> = requests
        .iter()
        .filter(|r| r["method"] == "session/load" || r["method"] == "session/resume")
        .map(|r| r["params"]["sessionId"].clone())
        .collect();
    assert_eq!(
        native_roots,
        vec![json!("fake-session-1")],
        "exact native root must be loaded once"
    );
    assert!(
        !requests.iter().any(|r| r["method"] == "session/prompt"),
        "no ACP user/system/model input"
    );
    assert_eq!(controller.alive().len(), 1);
    let before_stop = controller.snapshot();
    env.cli_ok(&["admin", "remove", name, "--kill"]);
    let stopped = controller.snapshot();
    assert_eq!(stopped["desired"], "operator_stopped");
    assert!(stopped["revision"].as_u64().unwrap() > before_stop["revision"].as_u64().unwrap());
    assert!(controller.recover(&before_stop["revision"]).error.is_some());
    assert!(controller.recover(&stopped["revision"]).error.is_some());
    std::thread::sleep(Duration::from_millis(500));
    assert!(controller.alive().is_empty());
    controller.silent();
    assert_eq!(
        controller.attempts.get(),
        4,
        "bounded headless test-controller calls"
    );
    assert!(!records(&wire)
        .iter()
        .any(|r| r["method"] == "session/prompt"));
    eprintln!("T636_HEADLESS_ACP_QUALIFIED aid={} sid={} native=fake-session-1 input=0 owner=1-before-stop; one actual executable control only", controller.aid, controller.sid);
}
