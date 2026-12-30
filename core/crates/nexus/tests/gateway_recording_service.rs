//! Regression tests for T-1701: `nexus gateway install` auto-wires bundled
//! `recording-worker/bin/python` and `<NEXUS_HOME>/recordings` into systemd/launchd definitions.

use std::ffi::OsString;
use std::path::PathBuf;

use nexus::gateway_service::{
    discover_bundled_recording_python, launchd_plist, systemd_unit, GatewayServiceSpec,
};

#[test]
fn gateway_service_wires_bundled_recording_worker_when_present_and_omits_when_absent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = dir.path().join("runtime");
    let gateway_script = runtime.join("gateway/scripts/nexus-gateway.mjs");
    std::fs::create_dir_all(gateway_script.parent().unwrap()).expect("mkdir gateway");
    std::fs::write(&gateway_script, "// stub").expect("write gateway");

    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let spec = GatewayServiceSpec {
        executable: PathBuf::from("/usr/bin/node"),
        args: vec![OsString::from(&gateway_script), OsString::from("--api-only")],
        home: nexus_home.clone(),
        log: nexus_home.join("gateway.log"),
        allow_talk_links: true,
    };

    // Absent bundled worker -> no recording env emitted.
    assert_eq!(discover_bundled_recording_python(&spec), None);
    let unit_without = systemd_unit(&spec);
    assert!(!unit_without.contains("NEXUS_RECORDING_PYTHON"));
    assert!(!unit_without.contains("NEXUS_RECORDING_ROOT"));

    // Bundled sibling recording-worker/bin/python present -> wired automatically.
    let worker_python = runtime.join("recording-worker/bin/python");
    std::fs::create_dir_all(worker_python.parent().unwrap()).expect("mkdir worker");
    std::fs::write(&worker_python, "#!/bin/sh\nexit 0\n").expect("write worker");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&worker_python, std::fs::Permissions::from_mode(0o755))
            .expect("chmod worker");
    }

    assert_eq!(
        discover_bundled_recording_python(&spec),
        Some(worker_python.clone())
    );

    let unit_with = systemd_unit(&spec);
    assert!(
        unit_with.contains(&format!("NEXUS_RECORDING_PYTHON={}", worker_python.display())),
        "systemd unit missing NEXUS_RECORDING_PYTHON:\n{unit_with}"
    );
    assert!(!unit_with.contains("NEXUS_RECORDING_ROOT"));
    let plist_with = launchd_plist(&spec);
    assert!(plist_with.contains("<key>NEXUS_RECORDING_PYTHON</key>"));
    assert!(plist_with.contains(&worker_python.to_string_lossy().to_string()));
    assert!(!plist_with.contains("NEXUS_RECORDING_ROOT"));
}

#[cfg(unix)]
mod daemon_pact_recorder_tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use nexus::daemon::core_events::{
        CoreEventFilter, CoreEventHub, SubscriberDelivery, EVENT_LIVE_PIECE,
    };
    use nexus::daemon::gateway_agent_hook::AgentHookBinding;
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus::daemon::pact_recorder::{
        resolve_pact_writer_config_with_explicit_binary, PactRecorderFeeder,
        PactRecorderSupervisor, RecorderBatchEvent, RecorderSupervisorError, RecorderWriteError,
        RootFenceHandle, LEGACY_OWNER_LOCK_FILE, MAX_TRACKED_OPEN_TURNS, ROOT_MANIFEST_FILE,
    };
    use nexus_contracts::{AgentUpdateKind, SessionId};
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
    use nexus_store::Store;
    use serde_json::json;

    fn make_private_dir(path: &Path) {
        fs::create_dir_all(path).expect("mkdir");
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
    }

    /// Executable stand-in implementing the exact `root-fence` (POSIX `fcntl.lockf` record lock)
    /// and `hook-runner` (`nexus.processing.batch/v1` + `nexus.recording.compact/v1` + stdout-only
    /// `compact.finished`) contracts of `nexus-pact-recorder`.
    fn write_fake_recorder_binary(path: &Path, event_log: &Path) {
        let script = format!(
            r#"#!/usr/bin/env python3
import errno, fcntl, json, os, sys, threading, time
from pathlib import Path

LOG_PATH = Path({log_path:?})

def log_event(tag):
    with open(LOG_PATH, "a", encoding="utf-8") as fh:
        fh.write(f"{{tag}}\n")
        fh.flush()

def run_root_fence(args):
    root = Path(args[args.index("--root") + 1])
    lock_name = args[args.index("--lock-file") + 1]
    lock_path = root / lock_name
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as err:
        os.close(fd)
        if err.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
            print("recording_root_owned_or_abandoned", flush=True)
        else:
            print("recording_root_lock_invalid", flush=True)
        sys.exit(1)
    log_event("fence_acquired")
    print("ready", flush=True)
    if (root / ".crash-fence-after-ready").exists():
        time.sleep(0.08)
        os.close(fd)
        log_event("fence_crashed")
        sys.exit(2)
    if (root / ".crash-fence-after-delay").exists():
        time.sleep(0.25)
        os.close(fd)
        log_event("fence_crashed")
        sys.exit(2)
    while os.read(0, 1):
        pass
    log_event("fence_released")
    os.close(fd)
    sys.exit(0)

def run_hook_runner(args):
    root = Path(args[args.index("--root") + 1])
    generation = args[args.index("--generation") + 1]
    log_event("runner_started")
    if (root / ".block-stdin-reader").exists():
        time.sleep(60)
        sys.exit(0)
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        req = json.loads(raw)
        proto = req.get("protocol")
        req_id = req.get("requestId")
        if proto == "nexus.processing.batch/v1":
            events = req.get("events", [])
            if (root / ".fail-all-writes").exists():
                print(json.dumps({{
                    "protocol": proto,
                    "requestId": req_id,
                    "generation": generation,
                    "error": {{"code": "unavailable"}},
                }}), flush=True)
                continue
            if req_id == "req-drop-ack":
                sys.exit(1)
            if req_id == "req-slow-timeout":
                time.sleep(0.5)
                print(json.dumps({{
                    "protocol": proto,
                    "requestId": req_id,
                    "generation": generation,
                    "result": {{"action": "continue", "count": len(events)}},
                }}), flush=True)
                continue
            if req_id == "req-bad-compact-gen":
                print(json.dumps({{
                    "protocol": "nexus.recording.compact/v1",
                    "event": "compact.finished",
                    "requestId": req_id,
                    "generation": "wrong-generation",
                    "agentId": "agent-1",
                    "recordingId": "rec-1",
                    "result": {{"status": "repacked"}},
                }}), flush=True)
                continue
            if req_id == "req-bad-count":
                print(json.dumps({{
                    "protocol": proto,
                    "requestId": req_id,
                    "generation": generation,
                    "result": {{"action": "continue", "count": len(events) + 1}},
                }}), flush=True)
                continue
            bindings = {{(ev["binding"]["agentId"], ev["binding"]["sessionId"]) for ev in events}}
            if len(bindings) != 1:
                print(json.dumps({{
                    "protocol": proto,
                    "requestId": req_id,
                    "generation": generation,
                    "error": {{"code": "binding_mismatch"}},
                }}), flush=True)
                continue
            if req_id == "req-interleaved":
                # Emit an out-of-band stdout-only compact.finished right before the batch ACK.
                print(json.dumps({{
                    "protocol": "nexus.recording.compact/v1",
                    "event": "compact.finished",
                    "requestId": "cmp-2",
                    "generation": generation,
                    "agentId": "agent-1",
                    "recordingId": "rec-1",
                    "result": {{
                        "status": "nothing_to_do",
                        "aborted": False,
                        "bytesBefore": 1024,
                        "bytesAfter": 1024,
                        "durationMs": 2,
                        "cpuMs": 1,
                        "cancelWaitMs": None,
                        "error": None,
                        "reason": "below_threshold",
                    }},
                }}), flush=True)
            log_event(f"batch:{{req_id}}:{{len(events)}}:{{req.get('checkpoint')}}")
            print(json.dumps({{
                "protocol": proto,
                "requestId": req_id,
                "generation": generation,
                "result": {{"action": "continue", "count": len(events)}},
            }}), flush=True)
        elif proto == "nexus.recording.compact/v1":
            agent_id = req["binding"]["agentId"]
            print(json.dumps({{
                "protocol": proto,
                "requestId": req_id,
                "generation": generation,
                "result": {{
                    "action": "continue",
                    "status": "accepted",
                    "agentId": agent_id,
                    "recordingId": "rec-1",
                }},
            }}), flush=True)
            print(json.dumps({{
                "protocol": proto,
                "event": "compact.finished",
                "requestId": req_id,
                "generation": generation,
                "agentId": agent_id,
                "recordingId": "rec-1",
                "result": {{
                    "status": "repacked",
                    "aborted": False,
                    "bytesBefore": 4096,
                    "bytesAfter": 2048,
                    "durationMs": 12,
                    "cpuMs": 9,
                    "cancelWaitMs": None,
                    "error": None,
                }},
            }}), flush=True)
    if (root / ".delay-flush-on-eof").exists():
        time.sleep(2.0)
        (root / "late_unfenced_write.txt").write_text("late write after fence loss", encoding="utf-8")
    log_event("runner_exited")
    sys.exit(0)

sub = sys.argv[1]
if sub == "root-fence":
    run_root_fence(sys.argv[2:])
elif sub == "hook-runner":
    run_hook_runner(sys.argv[2:])
else:
    sys.exit(2)
"#,
            log_path = event_log.to_string_lossy()
        );
        fs::write(path, script).expect("write fake recorder");
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod 0755");
    }

    fn sample_event(inv_id: &str, text: &str) -> RecorderBatchEvent {
        RecorderBatchEvent {
            invocation_id: inv_id.to_string(),
            binding: AgentHookBinding {
                agent_id: "agent-1".to_string(),
                runtime_id: "s_runtime_1".to_string(),
                session_id: "s_runtime_1".to_string(),
            },
            kind: AgentUpdateKind::Text,
            data: json!({ "text": text, "turnId": "turn-1" }),
        }
    }

    #[test]
    fn pact_recorder_config_respects_enabled_flag_and_external_root() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        // 1. [recording] enabled = false disables daemon writer cleanly.
        fs::write(nexus_home.join("nexus.toml"), "[recording]\nenabled = false\n").unwrap();
        let disabled = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin.clone()),
            None,
        )
        .expect("disabled config must succeed as None");
        assert!(disabled.is_none());

        // 2. Explicit external [recording] root that is missing must fail closed (RootMissing).
        let missing_ext = dir.path().join("external-recordings");
        fs::write(
            nexus_home.join("nexus.toml"),
            format!("[recording]\nenabled = true\nroot = {:?}\n", missing_ext),
        )
        .unwrap();
        let err = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin.clone()),
            None,
        )
        .expect_err("missing explicit external root must fail closed");
        assert!(matches!(err, RecorderSupervisorError::RootMissing(_)));

        // 3. Existing private external root outside NEXUS_HOME resolves and preserves manifest origin.
        make_private_dir(&missing_ext);
        let hooks = missing_ext.join("hooks");
        make_private_dir(&hooks);
        let manifest = hooks.join(ROOT_MANIFEST_FILE);
        fs::write(
            &manifest,
            "{\"version\":1,\"gateway\":\"http://127.0.0.1:4199\"}\n",
        )
        .unwrap();
        fs::set_permissions(&manifest, fs::Permissions::from_mode(0o600)).unwrap();

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .expect("external root must resolve")
        .expect("config must be Some");
        assert_eq!(cfg.root, missing_ext);
        assert_eq!(cfg.hooks_root, hooks);
        assert_eq!(cfg.gateway_origin, "http://127.0.0.1:4199");
    }

    #[tokio::test]
    async fn pact_recorder_root_fence_contends_with_lockf_and_releases_in_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let ext_root = dir.path().join("ext-recordings");
        make_private_dir(&ext_root);
        fs::write(
            nexus_home.join("nexus.toml"),
            format!("[recording]\nroot = {:?}\n", ext_root),
        )
        .unwrap();

        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        // Legacy .gateway-owner.lock must be refused explicitly.
        let legacy = cfg.hooks_root.join(LEGACY_OWNER_LOCK_FILE);
        fs::write(&legacy, "legacy").unwrap();
        let legacy_err = PactRecorderSupervisor::start(cfg.clone())
            .await
            .err()
            .expect("legacy lock must refuse startup");
        assert!(matches!(
            legacy_err,
            RecorderSupervisorError::LegacyLockPresent(_)
        ));
        fs::remove_file(&legacy).unwrap();

        // Start primary supervisor -> acquires POSIX lockf fence and spawns hook-runner.
        let primary = PactRecorderSupervisor::start(cfg.clone())
            .await
            .expect("primary supervisor must acquire fence and start");
        assert!(primary.is_healthy());
        assert!(cfg.hooks_root.join(ROOT_MANIFEST_FILE).is_file());

        // Second concurrent supervisor (simulating stray old Gateway or duplicate daemon) must be
        // blocked by the exact same kernel record lock.
        let contender_err = PactRecorderSupervisor::start(cfg.clone())
            .await
            .err()
            .expect("second writer must contend on .gateway-owner.fence");
        assert!(matches!(
            contender_err,
            RecorderSupervisorError::RootOwned(_)
        ));

        // Clean shutdown must join hook-runner BEFORE releasing root-fence.
        primary.shutdown().await;
        let events = fs::read_to_string(&log_path).expect("read event log");
        let lines: Vec<&str> = events.lines().collect();
        let runner_exit_pos = lines
            .iter()
            .position(|l| *l == "runner_exited")
            .expect("runner_exited logged");
        let fence_rel_pos = lines
            .iter()
            .position(|l| *l == "fence_released")
            .expect("fence_released logged");
        assert!(
            runner_exit_pos < fence_rel_pos,
            "hook-runner must exit BEFORE root-fence releases (log={lines:?})"
        );

        // Rollback / successor must cleanly acquire the released fence.
        let successor = PactRecorderSupervisor::start(cfg)
            .await
            .expect("successor must acquire released fence cleanly");
        assert!(successor.is_healthy());
        successor.shutdown().await;
    }

    #[tokio::test]
    async fn pact_recorder_batch_write_compact_interleaving_and_error_handling() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        let supervisor = PactRecorderSupervisor::start(cfg.clone())
            .await
            .expect("start supervisor");
        let mut compact_rx = supervisor.subscribe_compact_finished();

        // 1. Ordered batch write verifies exact count & checkpoint.
        let ack = supervisor
            .write_batch(
                "req-batch-1",
                &[sample_event("inv-1", "hello"), sample_event("inv-2", "world")],
                Some("cp-1"),
                Duration::from_secs(5),
            )
            .await
            .expect("batch write must succeed");
        assert_eq!(ack.count, 2);
        assert_eq!(ack.request_id, "req-batch-1");

        // 2. Compact request returns immediate accepted ACK + stdout-only compact.finished.
        let compact_ack = supervisor
            .request_compact("cmp-1", "agent-1", Duration::from_secs(5))
            .await
            .expect("compact request must succeed");
        assert_eq!(compact_ack.status, "accepted");
        let finished = tokio::time::timeout(Duration::from_secs(5), compact_rx.recv())
            .await
            .expect("compact.finished timeout")
            .expect("compact.finished recv");
        assert_eq!(finished.request_id, "cmp-1");
        assert_eq!(finished.status, "repacked");
        assert_eq!(finished.bytes_before, 4096);
        assert_eq!(finished.bytes_after, 2048);

        // 3. Out-of-band compact.finished (status=nothing_to_do) interleaved before a batch ACK
        //    must be demultiplexed cleanly without disturbing batch correlation.
        let ack2 = supervisor
            .write_batch(
                "req-interleaved",
                &[sample_event("inv-3", "during compact")],
                Some("cp-2"),
                Duration::from_secs(5),
            )
            .await
            .expect("interleaved batch write must still correlate cleanly");
        assert_eq!(ack2.count, 1);
        let finished2 = tokio::time::timeout(Duration::from_secs(5), compact_rx.recv())
            .await
            .expect("interleaved compact.finished timeout")
            .expect("interleaved compact.finished recv");
        assert_eq!(finished2.request_id, "cmp-2");
        assert_eq!(finished2.status, "nothing_to_do");
        assert_eq!(finished2.reason.as_deref(), Some("below_threshold"));

        // 4. Mismatched batch count must fail with ProtocolInvalid.
        let bad_count = supervisor
            .write_batch(
                "req-bad-count",
                &[sample_event("inv-4", "bad")],
                None,
                Duration::from_secs(5),
            )
            .await
            .expect_err("wrong count must fail");
        assert!(matches!(bad_count, RecorderWriteError::ProtocolInvalid(_)));

        // 5. Timeout must fail with Timeout, taint/tear down the wedged runner, and allow a
        //    subsequent retry to cleanly respawn hook-runner under the same held root fence.
        let timed_out = supervisor
            .write_batch(
                "req-slow-timeout",
                &[sample_event("inv-slow", "slow")],
                None,
                Duration::from_millis(80),
            )
            .await
            .expect_err("slow write must time out");
        assert_eq!(timed_out, RecorderWriteError::Timeout);
        let recovered = supervisor
            .write_batch(
                "req-after-timeout",
                &[sample_event("inv-slow", "slow")],
                Some("cp-retry"),
                Duration::from_secs(5),
            )
            .await
            .expect("retry after timeout must respawn hook-runner cleanly under held fence");
        assert_eq!(recovered.count, 1);

        // 6. Malformed/wrong-generation compact.finished must never misroute as an RPC reply.
        let bad_gen = supervisor
            .write_batch(
                "req-bad-compact-gen",
                &[sample_event("inv-badgen", "badgen")],
                None,
                Duration::from_secs(5),
            )
            .await
            .expect_err("wrong-generation compact.finished must terminate reader with LostAck");
        assert!(matches!(bad_gen, RecorderWriteError::LostAck(_)));

        // 7. Dropped ACK / child crash must fail with LostAck, and compact events still flow
        //    after the supervisor respawns hook-runner cleanly.
        let lost_ack = supervisor
            .write_batch(
                "req-drop-ack",
                &[sample_event("inv-5", "lost")],
                None,
                Duration::from_secs(5),
            )
            .await
            .expect_err("child exit before ACK must return LostAck");
        assert!(matches!(lost_ack, RecorderWriteError::LostAck(_)));

        let post_restart_compact = supervisor
            .request_compact("cmp-after-restart", "agent-1", Duration::from_secs(5))
            .await
            .expect("compact must succeed after automatic runner respawn");
        assert_eq!(post_restart_compact.status, "accepted");
        let finished_after = tokio::time::timeout(Duration::from_secs(5), compact_rx.recv())
            .await
            .expect("compact.finished after respawn timeout")
            .expect("compact.finished after respawn recv");
        assert_eq!(finished_after.request_id, "cmp-after-restart");
        assert_eq!(finished_after.status, "repacked");

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn pact_recorder_fence_loss_tears_down_hook_runner_and_rejects_writes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();
        // Instruct fake root-fence to crash shortly after signaling ready.
        fs::write(cfg.hooks_root.join(".crash-fence-after-ready"), "1").unwrap();

        let supervisor = PactRecorderSupervisor::start(cfg)
            .await
            .expect("supervisor starts before fence crashes");

        for _ in 0..40 {
            if !supervisor.is_healthy() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            !supervisor.is_healthy(),
            "supervisor must become unhealthy after unexpected root-fence loss"
        );
        let err = supervisor
            .write_batch(
                "req-after-fence-loss",
                &[sample_event("inv-lost", "must not write")],
                None,
                Duration::from_secs(2),
            )
            .await
            .expect_err("writes after fence loss must be rejected");
        assert_eq!(err, RecorderWriteError::FenceLost);

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn pact_recorder_feeder_streams_turns_without_gateway_and_emits_receipts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        let store = Arc::new(Store::open(":memory:").await.expect("open store"));
        store.migrate().await.expect("migrate store");
        let sid = SessionId("s_gw_off_feed".to_string());
        let aid = "a_gw_off_feed";
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some("gateway-off-agent".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some("gateway-off-agent".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("gw-off-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, aid)
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();

        // Register a second agent/session to verify interleaved multi-agent output is partitioned
        // cleanly into single-binding batches without tripping `binding_mismatch`.
        let sid2 = SessionId("s_gw_off_feed_2".to_string());
        let aid2 = "a_gw_off_feed_2";
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid2.into(),
                project: "default".into(),
                name: Some("gateway-off-agent-2".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid2.clone(),
                name: Some("gateway-off-agent-2".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("gw-off-key-2".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid2, aid2)
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid2.0.clone(),
                agent_id: aid2.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let publisher = GatewayStreamPublisher::new(64);
        publisher.attach_core_events(hub.clone());

        let feeder = PactRecorderFeeder::start(cfg)
            .await
            .expect("start daemon feeder");
        publisher.attach_daemon_pact_recorder(feeder.clone());

        // Turn 1 + Agent 2 interleaved with ZERO Gateway attached.
        publisher
            .observe_agent_output(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-complete-1", "pieceSeq": 1, "text": "hello" }),
                false,
            )
            .await;
        publisher
            .observe_agent_output(
                &store,
                &sid2,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-agent2-1", "pieceSeq": 1, "text": "other agent" }),
                false,
            )
            .await;
        publisher
            .observe_agent_output(
                &store,
                &sid,
                AgentUpdateKind::Text,
                &json!({ "turnId": "turn-complete-1", "pieceSeq": 2, "text": "world" }),
                false,
            )
            .await;
        publisher
            .observe_agent_output(
                &store,
                &sid2,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-agent2-1", "pieceSeq": 2, "pieceCount": 2 }),
                false,
            )
            .await;
        publisher
            .observe_agent_output(
                &store,
                &sid,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-complete-1", "pieceSeq": 3, "pieceCount": 3 }),
                false,
            )
            .await;

        let mut complete_receipts = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while complete_receipts.len() < 2 {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                    {
                        complete_receipts.push(frame.data);
                    }
                }
            }
        })
        .await
        .expect("both interleaved agents' turn_recorded receipts must arrive");
        let primary_receipt = complete_receipts
            .iter()
            .find(|r| r["turnId"] == "turn-complete-1")
            .expect("primary agent receipt");
        assert_eq!(primary_receipt["complete"], true);
        assert_eq!(primary_receipt["expectedPieces"], 3);
        assert_eq!(primary_receipt["recordedPieces"], 3);
        let secondary_receipt = complete_receipts
            .iter()
            .find(|r| r["turnId"] == "turn-agent2-1")
            .expect("secondary agent receipt");
        assert_eq!(secondary_receipt["complete"], true);
        assert_eq!(secondary_receipt["expectedPieces"], 2);
        assert_eq!(secondary_receipt["recordedPieces"], 2);

        // Turn 2: missing piece 2 -> receipt must explicitly report incomplete + missingPieces=[2].
        publisher
            .observe_agent_output(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-missing-2", "pieceSeq": 1, "text": "start" }),
                false,
            )
            .await;
        publisher
            .observe_agent_output(
                &store,
                &sid,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-missing-2", "pieceSeq": 3, "pieceCount": 3 }),
                false,
            )
            .await;

        let receipt2 = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("incomplete turn_recorded receipt must arrive");
        assert_eq!(receipt2["turnId"], "turn-missing-2");
        assert_eq!(receipt2["complete"], false);
        assert_eq!(receipt2["missingPieces"], json!([2]));

        // Clean shutdown drains queued events and joins hook-runner BEFORE releasing root-fence.
        feeder.shutdown().await;
        let events = fs::read_to_string(&log_path).expect("read event log");
        let lines: Vec<&str> = events.lines().collect();
        let runner_exit_pos = lines
            .iter()
            .position(|l| *l == "runner_exited")
            .expect("runner_exited logged");
        let fence_rel_pos = lines
            .iter()
            .position(|l| *l == "fence_released")
            .expect("fence_released logged");
        assert!(
            runner_exit_pos < fence_rel_pos,
            "hook-runner must exit BEFORE root-fence releases (log={lines:?})"
        );
    }

    #[tokio::test]
    async fn pact_recorder_retained_handle_after_shutdown_cannot_spawn_unfenced_runner() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        let original = Arc::new(
            PactRecorderSupervisor::start(cfg.clone())
                .await
                .expect("start original supervisor"),
        );
        let retained_handle = Arc::clone(&original);
        original.shutdown().await;
        assert!(!retained_handle.is_healthy());

        // A successor supervisor acquires the released root fence.
        let successor = PactRecorderSupervisor::start(cfg)
            .await
            .expect("successor supervisor acquires root");
        assert!(successor.is_healthy());

        let starts_before = fs::read_to_string(&log_path)
            .expect("read log")
            .lines()
            .filter(|l| *l == "runner_started")
            .count();

        // Retained old handle must refuse both write_batch and request_compact without spawning
        // an unfenced hook-runner alongside the successor.
        let write_err = retained_handle
            .write_batch(
                "req-retained-write",
                &[sample_event("inv-ret-1", "stale handle")],
                None,
                Duration::from_secs(2),
            )
            .await
            .expect_err("retained handle write_batch after shutdown must fail");
        assert!(matches!(write_err, RecorderWriteError::Unavailable(_)));

        let compact_err = retained_handle
            .request_compact("cmp-retained", "agent-1", Duration::from_secs(2))
            .await
            .expect_err("retained handle request_compact after shutdown must fail");
        assert!(matches!(compact_err, RecorderWriteError::Unavailable(_)));

        let starts_after = fs::read_to_string(&log_path)
            .expect("read log")
            .lines()
            .filter(|l| *l == "runner_started")
            .count();
        assert_eq!(
            starts_after, starts_before,
            "retained handle must never spawn a new hook-runner after shutdown"
        );

        // Successor continues writing cleanly.
        let ack = successor
            .write_batch(
                "req-successor-ok",
                &[sample_event("inv-succ-1", "successor ok")],
                Some("cp-succ"),
                Duration::from_secs(5),
            )
            .await
            .expect("successor write must succeed");
        assert_eq!(ack.count, 1);

        successor.shutdown().await;
    }

    #[tokio::test]
    async fn pact_recorder_blocked_pipe_times_out_and_fence_loss_kills_without_stdin_deadlock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        // 512 KiB payload easily exceeds the Linux pipe buffer (64 KiB) so a non-reading runner
        // blocks stdin.write_all().
        let oversized_pipe_payload = "x".repeat(512 * 1024);

        // 1. Blocked pipe write must respect the total RPC timeout (never hang indefinitely).
        fs::write(cfg.hooks_root.join(".block-stdin-reader"), "1").unwrap();
        let supervisor = PactRecorderSupervisor::start(cfg.clone())
            .await
            .expect("start supervisor with blocked stdin reader");
        let started = std::time::Instant::now();
        let err = supervisor
            .write_batch(
                "req-blocked-pipe-timeout",
                &[sample_event("inv-pipe-timeout", &oversized_pipe_payload)],
                None,
                Duration::from_millis(150),
            )
            .await
            .expect_err("blocked pipe write must time out");
        assert_eq!(err, RecorderWriteError::Timeout);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "blocked pipe timeout must return promptly, took {:?}",
            started.elapsed()
        );
        supervisor.shutdown().await;

        // 2. Fence loss while blocked inside stdin.write_all() must force-kill hook-runner without
        //    waiting on stdin.lock() and unblock the RPC promptly with FenceLost (not 30s timeout).
        fs::write(cfg.hooks_root.join(".crash-fence-after-delay"), "1").unwrap();
        let supervisor_loss = PactRecorderSupervisor::start(cfg.clone())
            .await
            .expect("start supervisor for blocked-pipe fence loss");
        let started_loss = std::time::Instant::now();
        let loss_err = supervisor_loss
            .write_batch(
                "req-blocked-pipe-fence-loss",
                &[sample_event("inv-pipe-loss", &oversized_pipe_payload)],
                None,
                Duration::from_secs(30),
            )
            .await
            .expect_err("fence loss during blocked pipe write must return FenceLost");
        assert_eq!(loss_err, RecorderWriteError::FenceLost);
        assert!(
            started_loss.elapsed() < Duration::from_secs(5),
            "fence loss must kill blocked runner immediately without waiting 30s (took {:?})",
            started_loss.elapsed()
        );
        supervisor_loss.shutdown().await;
    }

    #[tokio::test]
    async fn pact_recorder_feeder_caps_repeated_failures_retires_failed_turn_end_and_rejects_oversized_first_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        let store = Arc::new(Store::open(":memory:").await.expect("open store"));
        store.migrate().await.expect("migrate store");
        let sid = SessionId("s_fail_cap".to_string());
        let aid = "a_fail_cap";
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some("fail-cap-agent".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some("fail-cap-agent".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("fail-cap-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, aid)
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();

        fs::write(cfg.hooks_root.join(".fail-all-writes"), "1").unwrap();
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let feeder = PactRecorderFeeder::start(cfg.clone())
            .await
            .expect("start feeder");
        feeder.attach_core_events(hub.clone());

        // 1. Feed > MAX_TRACKED_OPEN_TURNS non-terminal failing turns: coverage map stays bounded.
        let overflow_turns = MAX_TRACKED_OPEN_TURNS + 64;
        for idx in 0..overflow_turns {
            feeder
                .observe(
                    &store,
                    &sid,
                    AgentUpdateKind::UserInput,
                    &json!({ "turnId": format!("turn-fail-open-{idx}"), "pieceSeq": 1, "text": "x" }),
                )
                .await;
        }
        // Wait for the feeder worker to process all overflow batches and assert the cap clamps
        // cleanly at MAX_TRACKED_OPEN_TURNS (never growing to overflow_turns).
        tokio::time::timeout(Duration::from_secs(10), async {
            while feeder.tracked_open_turn_count() < MAX_TRACKED_OPEN_TURNS {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("feeder must process failing turns up to cap");
        // Give any trailing batch time to settle, then assert the cap still holds.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            feeder.tracked_open_turn_count(),
            MAX_TRACKED_OPEN_TURNS,
            "failed open turn tracking must stay capped at {}",
            MAX_TRACKED_OPEN_TURNS
        );

        // 2. Send failing TurnEnd for every turn above: terminal failures must retire entries to 0.
        for idx in 0..overflow_turns {
            feeder
                .observe(
                    &store,
                    &sid,
                    AgentUpdateKind::TurnEnd,
                    &json!({ "turnId": format!("turn-fail-open-{idx}"), "pieceSeq": 2, "pieceCount": 2 }),
                )
                .await;
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while feeder.tracked_open_turn_count() > 0 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("failed TurnEnd events must retire open turn coverage to 0");
        assert_eq!(feeder.tracked_open_turn_count(), 0);

        // 3. Re-enable healthy writes, feed an oversized first event (> 8 MiB) followed by a
        //    normal turn: oversized event is dropped up front and normal turn succeeds cleanly.
        fs::remove_file(cfg.hooks_root.join(".fail-all-writes")).unwrap();
        let huge_text = "z".repeat(8 * 1024 * 1024 + 1024);
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::Text,
                &json!({ "turnId": "turn-oversized", "pieceSeq": 1, "text": huge_text }),
            )
            .await;
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-after-oversized", "pieceSeq": 1, "text": "ok" }),
            )
            .await;
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-after-oversized", "pieceSeq": 2, "pieceCount": 2 }),
            )
            .await;

        let receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data["turnId"] == "turn-after-oversized"
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("normal turn after oversized event must still record cleanly");
        assert_eq!(receipt["complete"], true);
        assert_eq!(receipt["expectedPieces"], 2);
        assert_eq!(receipt["recordedPieces"], 2);

        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn pact_recorder_feeder_handoff_covers_both_start_orders_and_saves_turns() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        let store = Arc::new(Store::open(":memory:").await.expect("open store"));
        store.migrate().await.expect("migrate store");
        let sid = SessionId("s_handoff_orders".to_string());
        let aid = "a_handoff_orders";
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some("handoff-agent".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some("handoff-agent".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("handoff-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, aid)
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();

        // Order A: Daemon starts first, acquires root fence, refuses Gateway writer attach,
        // and records a full turn.
        {
            let hub = Arc::new(CoreEventHub::new());
            let (sub, _snap) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
                ..Default::default()
            });
            let publisher = GatewayStreamPublisher::new(64);
            publisher.attach_core_events(hub.clone());
            let feeder = PactRecorderFeeder::start_or_reacquire(cfg.clone())
                .await
                .expect("daemon-first start acquires root fence");
            assert!(feeder.is_healthy());
            publisher.attach_daemon_pact_recorder(feeder.clone());

            // A Gateway arriving second sees the root fence already owned.
            let second_fence = RootFenceHandle::acquire(
                &cfg.binary,
                &cfg.hooks_root,
                &cfg.gateway_origin,
                &cfg.nexus_home,
            )
            .await;
            assert!(matches!(second_fence, Err(RecorderSupervisorError::RootOwned(_))));

            publisher
                .observe_agent_output(
                    &store,
                    &sid,
                    AgentUpdateKind::UserInput,
                    &json!({ "turnId": "turn-order-a", "pieceSeq": 1, "text": "daemon first" }),
                    false,
                )
                .await;
            publisher
                .observe_agent_output(
                    &store,
                    &sid,
                    AgentUpdateKind::TurnEnd,
                    &json!({ "turnId": "turn-order-a", "pieceSeq": 2, "pieceCount": 2 }),
                    false,
                )
                .await;
            let receipt = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                        if frame.data.get("pieceKind").and_then(|v| v.as_str())
                            == Some("turn_recorded")
                            && frame.data["turnId"] == "turn-order-a"
                        {
                            return frame.data;
                        }
                    }
                }
            })
            .await
            .expect("order-A turn_recorded receipt must arrive");
            assert_eq!(receipt["complete"], true);
            feeder.shutdown().await;
        }

        // Order B: Outgoing Gateway already holds `.gateway-owner.fence` when daemon starts.
        // Daemon starts in bounded reacquisition, buffers incoming turn pieces while Gateway
        // yields and releases the fence, then acquires the fence and saves the turn completely.
        {
            let outgoing_gateway_fence = RootFenceHandle::acquire(
                &cfg.binary,
                &cfg.hooks_root,
                &cfg.gateway_origin,
                &cfg.nexus_home,
            )
            .await
            .expect("simulate outgoing Gateway holding root fence first");

            let hub = Arc::new(CoreEventHub::new());
            let (sub, _snap) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
                ..Default::default()
            });
            let publisher = GatewayStreamPublisher::new(64);
            publisher.attach_core_events(hub.clone());

            let feeder = PactRecorderFeeder::start_or_reacquire_with_timeout(
                cfg.clone(),
                Duration::from_secs(10),
            )
            .await
            .expect("daemon start_or_reacquire must enter bounded reacquisition on RootOwned");
            assert!(
                !feeder.is_healthy(),
                "feeder must not claim healthy while outgoing Gateway still holds fence"
            );
            publisher.attach_daemon_pact_recorder(feeder.clone());

            // Buffer a full 3-piece turn while outgoing Gateway still holds the fence.
            publisher
                .observe_agent_output(
                    &store,
                    &sid,
                    AgentUpdateKind::UserInput,
                    &json!({ "turnId": "turn-order-b", "pieceSeq": 1, "text": "buffered" }),
                    false,
                )
                .await;
            publisher
                .observe_agent_output(
                    &store,
                    &sid,
                    AgentUpdateKind::Text,
                    &json!({ "turnId": "turn-order-b", "pieceSeq": 2, "text": "during handoff" }),
                    false,
                )
                .await;
            publisher
                .observe_agent_output(
                    &store,
                    &sid,
                    AgentUpdateKind::TurnEnd,
                    &json!({ "turnId": "turn-order-b", "pieceSeq": 3, "pieceCount": 3 }),
                    false,
                )
                .await;

            // Outgoing Gateway receives agent_hook_owned_by_daemon and releases its root fence.
            outgoing_gateway_fence.release().await;

            // Feeder must reacquire the fence, become healthy, drain the buffered turn, and emit
            // a complete turn_recorded receipt.
            let receipt = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                        if frame.data.get("pieceKind").and_then(|v| v.as_str())
                            == Some("turn_recorded")
                            && frame.data["turnId"] == "turn-order-b"
                        {
                            return frame.data;
                        }
                    }
                }
            })
            .await
            .expect("order-B buffered turn must commit and emit turn_recorded after fence release");
            assert_eq!(receipt["complete"], true);
            assert_eq!(receipt["expectedPieces"], 3);
            assert_eq!(receipt["recordedPieces"], 3);
            assert!(feeder.is_healthy());

            feeder.shutdown().await;
        }

        // Order C: Legacy `.gateway-owner.lock` still fails startup explicitly (no retry loop).
        let legacy = cfg.hooks_root.join(LEGACY_OWNER_LOCK_FILE);
        fs::write(&legacy, "legacy").unwrap();
        let legacy_err = PactRecorderFeeder::start_or_reacquire(cfg.clone())
            .await
            .err()
            .expect("legacy lock must fail startup explicitly");
        assert!(matches!(
            legacy_err,
            RecorderSupervisorError::LegacyLockPresent(_)
        ));
        fs::remove_file(&legacy).unwrap();
    }

    #[tokio::test]
    async fn pact_recorder_reacquire_recovers_after_timeout_and_bounds_queued_bytes_and_singleton_frames() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        let store = Arc::new(Store::open(":memory:").await.expect("open store"));
        store.migrate().await.expect("migrate store");
        let sid = SessionId("s_reacquire_recover".to_string());
        let aid = "a_reacquire_recover";
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some("reacquire-agent".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some("reacquire-agent".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("reacquire-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, aid)
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();

        // 1. Hold outgoing fence PAST the short reacquisition timeout (120ms), test queued-bytes
        //    cap enforcement while stalled, then release the fence and verify the NEXT turn
        //    reacquires the fence and commits cleanly (no permanent timeout latch).
        let outgoing = RootFenceHandle::acquire(
            &cfg.binary,
            &cfg.hooks_root,
            &cfg.gateway_origin,
            &cfg.nexus_home,
        )
        .await
        .expect("hold outgoing fence");

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let queue_cap = 8 * 1024 * 1024;
        let feeder = PactRecorderFeeder::start_or_reacquire_with_limits(
            cfg.clone(),
            Duration::from_millis(120),
            queue_cap,
        )
        .await
        .expect("start_or_reacquire with short timeout");
        feeder.attach_core_events(hub.clone());

        // Wait past the initial 120ms reacquisition window while fence is still held.
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(!feeder.is_healthy());

        // While fence is still held, send a 64 KiB burst past a small cap on a dedicated feeder
        // to prove queued_bytes never exceeds max_queued_bytes.
        let small_cap_feeder = PactRecorderFeeder::start_or_reacquire_with_limits(
            cfg.clone(),
            Duration::from_secs(5),
            96 * 1024,
        )
        .await
        .expect("small cap feeder");
        let chunk_48k = "q".repeat(48 * 1024);
        for idx in 0..5 {
            small_cap_feeder
                .observe(
                    &store,
                    &sid,
                    AgentUpdateKind::Text,
                    &json!({ "turnId": format!("turn-cap-{idx}"), "pieceSeq": 1, "text": chunk_48k }),
                )
                .await;
        }
        assert!(
            small_cap_feeder.queued_bytes() <= 96 * 1024,
            "queued_bytes must stay <= cap (got {})",
            small_cap_feeder.queued_bytes()
        );
        small_cap_feeder.shutdown().await;
        assert_eq!(small_cap_feeder.queued_bytes(), 0);

        // Now release the outgoing fence AFTER the first feeder's initial 120ms window expired.
        outgoing.release().await;

        // 2. Send a 5 MiB singleton event (between 4 MiB coalescing cap and 8 MiB wire limit)
        //    followed immediately by TurnEnd: must reacquire the fence, send the 5 MiB piece as
        //    a 1-event singleton batch (not coalesced with TurnEnd), and commit complete=true.
        let five_mib_text = "m".repeat(5 * 1024 * 1024);
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::Text,
                &json!({ "turnId": "turn-after-timeout-5m", "pieceSeq": 1, "text": five_mib_text }),
            )
            .await;
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-after-timeout-5m", "pieceSeq": 2, "pieceCount": 2 }),
            )
            .await;

        let receipt = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str())
                        == Some("turn_recorded")
                        && frame.data["turnId"] == "turn-after-timeout-5m"
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("next turn after initial reacquire timeout must acquire fence and save cleanly");
        assert_eq!(receipt["complete"], true);
        assert_eq!(receipt["expectedPieces"], 2);
        assert_eq!(receipt["recordedPieces"], 2);
        assert!(feeder.is_healthy());
        assert_eq!(feeder.queued_bytes(), 0);

        // Confirm the 5 MiB event was sent as a 1-event singleton batch (never coalesced past 4 MiB).
        let log_text = fs::read_to_string(&log_path).expect("read log");
        let batch_counts: Vec<usize> = log_text
            .lines()
            .filter_map(|l| l.strip_prefix("batch:"))
            .filter_map(|rest| rest.split(':').nth(1))
            .filter_map(|n| n.parse::<usize>().ok())
            .collect();
        assert_eq!(
            batch_counts,
            vec![1, 1],
            "5 MiB event and following TurnEnd must be sent as separate 1-event batches (log={log_text})"
        );

        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn pact_recorder_fence_loss_during_graceful_teardown_kills_runner_before_late_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();

        // hook-runner delays 2.0s after stdin EOF before writing `late_unfenced_write.txt`;
        // root-fence crashes after 0.25s. Teardown must race graceful wait against fence loss on
        // the same Child handle and kill hook-runner promptly BEFORE the late write happens.
        fs::write(cfg.hooks_root.join(".delay-flush-on-eof"), "1").unwrap();
        fs::write(cfg.hooks_root.join(".crash-fence-after-delay"), "1").unwrap();

        let supervisor = PactRecorderSupervisor::start(cfg.clone())
            .await
            .expect("start supervisor");
        let started = std::time::Instant::now();
        supervisor.shutdown().await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(1500),
            "fence loss during graceful teardown must kill runner promptly (took {elapsed:?})"
        );
        assert!(
            !cfg.hooks_root.join("late_unfenced_write.txt").exists(),
            "runner must be killed on fence loss BEFORE performing any late unfenced write"
        );
    }
}
