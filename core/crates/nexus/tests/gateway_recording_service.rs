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
        CoreEventFilter, CoreEventHub, SubscriberDelivery, EVENT_LIVE_PIECE, EVENT_LIVE_UNREAD,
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
    if (root / ".slow-fence-release").exists():
        log_event("fence_releasing")
        time.sleep(0.35)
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
                    "error": {{"code": "invalid_request"}},
                }}), flush=True)
                continue
            delay_file = root / ".delay-batch-ms"
            if delay_file.exists():
                try:
                    ms = int(delay_file.read_text(encoding="utf-8").strip())
                    if ms > 0:
                        time.sleep(ms / 1000.0)
                except Exception:
                    pass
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
            with open(root / "committed_batches.jsonl", "a", encoding="utf-8") as cb:
                cb.write(json.dumps({{
                    "requestId": req_id,
                    "checkpoint": req.get("checkpoint"),
                    "agentId": events[0]["binding"]["agentId"] if events else None,
                    "sessionId": events[0]["binding"]["sessionId"] if events else None,
                    "invocationIds": [ev["invocationId"] for ev in events],
                    "events": events,
                }}) + "\n")
                cb.flush()
            drop_ack_always = root / ".drop-ack-always"
            if drop_ack_always.exists():
                log_event(f"dropped_ack:{{req_id}}")
                sys.exit(1)
            drop_ack_file = root / ".drop-ack-once"
            if drop_ack_file.exists():
                try:
                    drop_ack_file.unlink()
                except OSError:
                    pass
                log_event(f"dropped_ack:{{req_id}}")
                sys.exit(1)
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
        // with its own isolated spool home to prove queued_bytes never exceeds max_queued_bytes
        // and fallback notice emits at most once.
        let small_cap_home = dir.path().join("small-cap-home");
        make_private_dir(&small_cap_home);
        let mut small_cap_cfg = cfg.clone();
        small_cap_cfg.nexus_home = small_cap_home;
        let small_cap_feeder = PactRecorderFeeder::start_or_reacquire_with_limits(
            small_cap_cfg,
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
        assert!(
            small_cap_feeder.queued_bytes() > 0,
            "durable spool must retain accepted pieces while stalled"
        );
        assert_eq!(
            small_cap_feeder.fallback_notice_count(),
            1,
            "cap overflow must emit at most one visible fallback notice"
        );
        small_cap_feeder.shutdown().await;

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

    async fn seed_agent_session(store: &Store, aid: &str, sid: &SessionId, name: &str) {
        let _ = Agents::new(store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await;
        Sessions::new(store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some(format!("key-{name}-{}", sid.0)),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .expect("create session");
        Sessions::new(store)
            .set_agent_id(sid, aid)
            .await
            .expect("set agent id");
        AgentRuntimes::new(store)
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
            .expect("create runtime");
    }

    fn read_committed_batches(hooks_root: &Path) -> Vec<serde_json::Value> {
        let path = hooks_root.join("committed_batches.jsonl");
        let Ok(raw) = fs::read_to_string(&path) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).expect("parse committed batch json"))
            .collect()
    }

    #[tokio::test]
    async fn pact_spool_lost_ack_retries_exact_batch_across_restart_settles_owner_and_shrinks() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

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

        let daemon_store = DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .expect("open split DaemonStore");
        let store = Arc::new(daemon_store.compatibility_store());
        let sid = SessionId("s_lost_ack_restart".to_string());
        let aid = "a_lost_ack_restart";
        seed_agent_session(&store, aid, &sid, "lost-ack-agent").await;

        // Drop ACK on every attempt while `.drop-ack-always` is present AFTER committing [A, B],
        // so [A, B] stays durably unresolved across shutdown while C is spooled behind it.
        fs::write(cfg.hooks_root.join(".drop-ack-always"), "1").unwrap();

        // Hold the fence briefly while pieces A and B enter the spool so prepare_next_batch claims
        // [A, B] together as one immutable batch, then release so the recorder commits [A, B] and
        // loses the ACK before piece C arrives.
        let hold_fence = RootFenceHandle::acquire(
            &cfg.binary,
            &cfg.hooks_root,
            &cfg.gateway_origin,
            &cfg.nexus_home,
        )
        .await
        .expect("hold fence to batch A and B");

        let hub = Arc::new(CoreEventHub::new());
        let publisher = GatewayStreamPublisher::new(64);
        publisher.attach_core_events(hub.clone());
        let feeder = PactRecorderFeeder::start_or_reacquire_with_timeout(
            cfg.clone(),
            Duration::from_secs(10),
        )
        .await
        .expect("start feeder in reacquire");
        feeder.attach_store(store.clone());
        publisher.attach_daemon_pact_recorder(feeder.clone());
        let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher.clone());
        sink.attach_core_events(hub.clone());

        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "turnId": "turn-lost-ack", "text": "piece-A" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "turnId": "turn-lost-ack", "text": "piece-B" }),
        })
        .await;

        // Verify chat_turn_owners pre-marked this PACT turn incomplete=1 before ACK.
        let pre_row = store
            .identity_conn()
            .query(
                "SELECT owner, incomplete FROM chat_turn_owners WHERE session_id = ?1 LIMIT 1",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .expect("owner row committed at seq 1");
        let turn_id_from_db: String = store
            .identity_conn()
            .query(
                "SELECT turn_id FROM chat_turn_owners WHERE session_id = ?1 LIMIT 1",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        assert_eq!(pre_row.get::<String>(0).unwrap(), "pact");
        assert_eq!(pre_row.get::<i64>(1).unwrap(), 1);

        // Release fence so [A, B] is sent, committed by hook-runner, and ACK is dropped.
        hold_fence.release().await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if fs::read_to_string(&log_path)
                    .unwrap_or_default()
                    .contains("dropped_ack:")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("first batch [A, B] must commit and lose ACK");

        // Enqueue C (TurnEnd) while [A, B] is unresolved, then shut down to simulate restart.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({ "turnId": turn_id_from_db }),
        })
        .await;
        feeder.shutdown().await;

        // Verify durable pre-restart state: [A, B] unresolved in pending_batches and [C] in pieces.
        let pre_restart_stats = feeder.spool().stats().await.expect("spool stats before restart");
        assert_eq!(pre_restart_stats.pending_batches, 1);
        assert_eq!(pre_restart_stats.pending_pieces, 1);

        // Allow ACKs again, then restart a fresh feeder with store & hub pre-attached before spawn.
        fs::remove_file(cfg.hooks_root.join(".drop-ack-always")).unwrap();
        let hub_after = Arc::new(CoreEventHub::new());
        let (sub_after, _snap) = hub_after.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let restarted = PactRecorderFeeder::start_with_sinks(
            cfg.clone(),
            Some(store.clone()),
            Some(hub_after.clone()),
        )
        .await
        .expect("restart feeder");

        let receipt = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub_after.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("restarted feeder must replay [A, B], commit [C], and emit turn_recorded");
        assert_eq!(receipt["complete"], true);
        assert_eq!(receipt["expectedPieces"], 3);
        assert_eq!(receipt["recordedPieces"], 3);

        // Verify the exact immutable batch [A, B] was retried verbatim (NOT split, NOT regrouped
        // with C), and then C committed in a separate batch.
        let committed = read_committed_batches(&cfg.hooks_root);
        assert!(
            committed.len() >= 3,
            "expected initial [A,B], exact replay [A,B], and [C]; got {committed:?}"
        );
        let first_attempt = &committed[0];
        let last_ab_idx = committed
            .iter()
            .rposition(|b| b["requestId"] == first_attempt["requestId"])
            .expect("replayed [A, B] batch");
        assert!(
            last_ab_idx >= 1,
            "lost-ACK retry must replay exact [A, B] batch after restart"
        );
        for attempt in &committed[..=last_ab_idx] {
            assert_eq!(
                first_attempt["requestId"], attempt["requestId"],
                "lost-ACK retry must reuse exact immutable requestId"
            );
            assert_eq!(
                first_attempt["checkpoint"], attempt["checkpoint"],
                "lost-ACK retry must reuse exact immutable checkpoint"
            );
            assert_eq!(
                first_attempt["invocationIds"], attempt["invocationIds"],
                "lost-ACK retry must send exact identical ordered invocationIds without splitting or regrouping C"
            );
            assert_eq!(attempt["invocationIds"].as_array().unwrap().len(), 2);
        }
        let c_batch = &committed[last_ab_idx + 1];
        assert_eq!(c_batch["invocationIds"].as_array().unwrap().len(), 1);

        // Verify chat_turn_owners.incomplete transitioned 1 -> 0 after verified ACK.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = store
                    .identity_conn()
                    .query(
                        "SELECT incomplete FROM chat_turn_owners WHERE session_id = ?1 LIMIT 1",
                        libsql::params![sid.0.as_str()],
                    )
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap();
                if row.get::<i64>(0).unwrap() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("chat_turn_owners.incomplete must clear 1 -> 0 after verified ACK");

        // Verify the way-station spool shrinks back down after a multi-MiB burst drains.
        restarted.shutdown().await;
        let spool = nexus::daemon::pact_spool::PactWaystationSpool::open(
            &nexus_home.join("pact-spool.db"),
        )
        .await
        .expect("reopen spool");
        let payload_64k = "s".repeat(64 * 1024);
        for idx in 0..24u64 {
            spool
                .enqueue(nexus::daemon::pact_spool::SpoolPieceInput {
                    source: nexus::daemon::pact_spool::RecorderPieceSource::Reported,
                    exchange_id: None,
                    step_number: None,
                    invocation_id: format!("shrink-inv-{idx}"),
                    binding: AgentHookBinding {
                        agent_id: aid.to_string(),
                        runtime_id: sid.0.clone(),
                        session_id: sid.0.clone(),
                    },
                    helper_id: None,
                    turn_id: Some(format!("turn-shrink-{idx}")),
                    client_message_id: None,
                    piece_seq: Some(1),
                    piece_count: Some(1),
                    late_after_end: false,
                    kind: AgentUpdateKind::TurnEnd,
                    data: json!({ "turnId": format!("turn-shrink-{idx}"), "pieceSeq": 1, "pieceCount": 1, "text": payload_64k }),
                    created_at: 1000 + idx as i64,
                })
                .await
                .expect("enqueue shrink burst");
        }
        let peak_bytes = fs::metadata(&nexus_home.join("pact-spool.db"))
            .map(|m| m.len())
            .unwrap_or(0)
            + fs::metadata(&nexus_home.join("pact-spool.db-wal"))
                .map(|m| m.len())
                .unwrap_or(0);
        while let Some(batch) = spool.prepare_next_batch(32, 4 * 1024 * 1024).await.unwrap() {
            spool.ack_batch(&batch).await.unwrap();
        }
        let drained_bytes = fs::metadata(&nexus_home.join("pact-spool.db"))
            .map(|m| m.len())
            .unwrap_or(0)
            + fs::metadata(&nexus_home.join("pact-spool.db-wal"))
                .map(|m| m.len())
                .unwrap_or(0);
        assert!(
            drained_bytes < peak_bytes / 2,
            "pact-spool.db must shrink after drain (peak={peak_bytes}, drained={drained_bytes})"
        );
    }

    #[tokio::test]
    async fn pact_spool_preserves_per_agent_order_across_session_rotation_and_stalled_recorder() {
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
        // Slow recorder down so >16 pieces build up cleanly in the durable spool.
        fs::write(cfg.hooks_root.join(".delay-batch-ms"), "25").unwrap();

        let store = Arc::new(Store::open(":memory:").await.expect("open store"));
        store.migrate().await.expect("migrate store");
        let aid = "a_session_rotate";
        let sid_old = SessionId("s_rotate_1".to_string());
        let sid_new = SessionId("s_rotate_2".to_string());
        seed_agent_session(&store, aid, &sid_old, "rotate-old").await;
        seed_agent_session(&store, aid, &sid_new, "rotate-new").await;

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let feeder = PactRecorderFeeder::start(cfg.clone())
            .await
            .expect("start feeder");
        feeder.attach_core_events(hub.clone());

        // Enqueue 12 pieces on session-1 then 12 pieces on session-2 (24 total > old 16-frame cap).
        let enqueue_start = std::time::Instant::now();
        for seq in 1..=12u64 {
            let kind = if seq == 12 {
                AgentUpdateKind::TurnEnd
            } else {
                AgentUpdateKind::Text
            };
            feeder
                .observe(
                    &store,
                    &sid_old,
                    kind,
                    &json!({ "turnId": "turn-s1", "pieceSeq": seq, "pieceCount": 12, "text": format!("s1-{seq}") }),
                )
                .await;
        }
        for seq in 1..=12u64 {
            let kind = if seq == 12 {
                AgentUpdateKind::TurnEnd
            } else {
                AgentUpdateKind::Text
            };
            feeder
                .observe(
                    &store,
                    &sid_new,
                    kind,
                    &json!({ "turnId": "turn-s2", "pieceSeq": seq, "pieceCount": 12, "text": format!("s2-{seq}") }),
                )
                .await;
        }
        assert!(
            enqueue_start.elapsed() < Duration::from_secs(2),
            "spooling 24 pieces against a stalled recorder must stay non-blocking"
        );

        let mut receipts: Vec<(Option<String>, serde_json::Value)> = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while receipts.len() < 2 {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                    {
                        receipts.push((frame.session_id.clone(), frame.data));
                    }
                }
            }
        })
        .await
        .expect("both session-1 and session-2 turns must commit without drops");
        assert!(receipts.iter().all(|(_, r)| r["complete"] == true));
        assert_eq!(receipts[0].0.as_deref(), Some(sid_old.0.as_str()));
        assert_eq!(receipts[1].0.as_deref(), Some(sid_new.0.as_str()));

        let committed = read_committed_batches(&cfg.hooks_root);
        let session_order: Vec<String> = committed
            .iter()
            .flat_map(|b| b["events"].as_array().into_iter().flatten())
            .map(|ev| ev["binding"]["sessionId"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(session_order.len(), 24);
        assert!(
            session_order[..12].iter().all(|s| s == &sid_old.0)
                && session_order[12..].iter().all(|s| s == &sid_new.0),
            "all session-1 pieces must commit strictly before session-2 pieces for the same agent"
        );

        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn pact_spool_two_sources_enforce_single_owner_per_turn_and_dedupe_pieces() {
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
        let aid = "a_two_sources";
        let sid = SessionId("s_two_sources".to_string());
        seed_agent_session(&store, aid, &sid, "two-sources-agent").await;

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let feeder = PactRecorderFeeder::start(cfg.clone())
            .await
            .expect("start feeder");
        feeder.attach_core_events(hub.clone());

        // Turn 1: owned by proxy ("seen", exchange_id + step_number).
        feeder
            .observe_seen(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-seen-owned", "pieceSeq": 1, "text": "from proxy" }),
                "exch-proxy-1",
                Some(42),
            )
            .await;
        // Duplicate pieceSeq=1 from "seen" AND competing pieceSeq=2 from "reported" must both be ignored.
        feeder
            .observe_seen(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-seen-owned", "pieceSeq": 1, "text": "duplicate seen" }),
                "exch-proxy-1",
                Some(42),
            )
            .await;
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::Text,
                &json!({ "turnId": "turn-seen-owned", "pieceSeq": 2, "text": "competing hook piece" }),
            )
            .await;
        feeder
            .observe_seen(
                &store,
                &sid,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-seen-owned", "pieceSeq": 2, "pieceCount": 2 }),
                "exch-proxy-1",
                Some(42),
            )
            .await;

        // Turn 2: owned by hooks ("reported"). Competing "seen" piece mid-turn must be ignored.
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-reported-owned", "pieceSeq": 1, "text": "from hook" }),
            )
            .await;
        feeder
            .observe_seen(
                &store,
                &sid,
                AgentUpdateKind::Text,
                &json!({ "turnId": "turn-reported-owned", "pieceSeq": 2, "text": "competing proxy piece" }),
                "exch-proxy-2",
                Some(43),
            )
            .await;
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-reported-owned", "pieceSeq": 2, "pieceCount": 2 }),
            )
            .await;

        let mut receipts: Vec<(Option<u64>, serde_json::Value)> = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while receipts.len() < 2 {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                    {
                        receipts.push((frame.step, frame.data));
                    }
                }
            }
        })
        .await
        .expect("both seen-owned and reported-owned turns must emit complete receipts");

        let (seen_step, seen_receipt) = receipts
            .iter()
            .find(|(_, r)| r["turnId"] == "turn-seen-owned")
            .expect("seen receipt");
        assert_eq!(seen_receipt["complete"], true);
        assert_eq!(*seen_step, Some(42));
        let (_, reported_receipt) = receipts
            .iter()
            .find(|(_, r)| r["turnId"] == "turn-reported-owned")
            .expect("reported receipt");
        assert_eq!(reported_receipt["complete"], true);

        let committed_events: Vec<serde_json::Value> = read_committed_batches(&cfg.hooks_root)
            .into_iter()
            .flat_map(|b| b["events"].as_array().cloned().unwrap_or_default())
            .collect();
        let seen_events: Vec<&serde_json::Value> = committed_events
            .iter()
            .filter(|ev| ev["document"]["data"]["turnId"] == "turn-seen-owned")
            .collect();
        assert_eq!(
            seen_events.len(),
            2,
            "seen-owned turn must contain exact 2 pieces (no duplicate, no hook hijack)"
        );
        assert!(seen_events.iter().all(|ev| {
            ev["document"]["data"]["recordingSource"] == "seen"
                && ev["document"]["data"]["exchangeId"] == "exch-proxy-1"
                && ev["document"]["data"]["stepNumber"] == 42
        }));
        let reported_events: Vec<&serde_json::Value> = committed_events
            .iter()
            .filter(|ev| ev["document"]["data"]["turnId"] == "turn-reported-owned")
            .collect();
        assert_eq!(
            reported_events.len(),
            2,
            "reported-owned turn must contain exact 2 pieces (no proxy hijack)"
        );
        assert!(reported_events
            .iter()
            .all(|ev| ev["document"]["data"]["recordingSource"] == "reported"));

        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn pact_spool_logical_cap_and_enospc_keep_active_turn_incomplete_and_route_new_turns_to_plain() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

        // Case 1: Logical spool cap (64 KiB) while stalled.
        {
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

            let daemon_store = DaemonStore::open_with_transport(
                &nexus_home.join("nexus.db").to_string_lossy(),
                &nexus_home.join("transport.db").to_string_lossy(),
            )
            .await
            .expect("open split DaemonStore");
            let store = Arc::new(daemon_store.compatibility_store());
            let aid = "a_cap_fallback";
            let sid = SessionId("s_cap_fallback".to_string());
            seed_agent_session(&store, aid, &sid, "cap-fallback").await;

            // Hold fence so spool fills to its logical 64 KiB cap without draining.
            let hold_fence = RootFenceHandle::acquire(
                &cfg.binary,
                &cfg.hooks_root,
                &cfg.gateway_origin,
                &cfg.nexus_home,
            )
            .await
            .expect("hold fence");

            let hub = Arc::new(CoreEventHub::new());
            let (notice_sub, _snap) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
                ..Default::default()
            });
            let publisher = GatewayStreamPublisher::new(64);
            publisher.attach_core_events(hub.clone());
            let feeder = PactRecorderFeeder::start_or_reacquire_with_limits(
                cfg.clone(),
                Duration::from_secs(10),
                64 * 1024,
            )
            .await
            .expect("start small-cap feeder");
            feeder.attach_store(store.clone());
            publisher.attach_daemon_pact_recorder(feeder.clone());
            let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher.clone());
            sink.attach_core_events(hub.clone());

            // Active PACT turn claims owner='pact', incomplete=1 at piece 1 (~40 KiB), then piece 2
            // (~40 KiB) overflows the 64 KiB logical cap.
            let chunk_40k = "c".repeat(40 * 1024);
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": chunk_40k }),
            })
            .await;
            assert!(feeder.accepts_new_turns());

            // Fill remaining headroom so next piece exceeds 64 KiB cap.
            let chunk_24k = "x".repeat(24 * 1024);
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": chunk_24k }),
            })
            .await;
            // Overflow active PACT turn — must stay owner='pact', incomplete=1 (never switch mid-turn).
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": chunk_40k }),
            })
            .await;
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

            assert_eq!(
                feeder.fallback_notice_count(),
                1,
                "logical cap overflow must emit exactly one visible notice"
            );
            assert!(
                !feeder.accepts_new_turns(),
                "logical cap overflow must immediately switch new turns to SQLite fallback"
            );
            // Verify one real operator-visible notice arrived on CoreEventHub (EVENT_LIVE_UNREAD)
            // and persisted in the notifications audit table, with no second notice on repeats.
            let cap_notice = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if let SubscriberDelivery::Frame { frame, .. } = notice_sub.next().await {
                        if frame.data["action"] == "recording_fallback_notice" {
                            return frame.data;
                        }
                    }
                }
            })
            .await
            .expect("logical cap must emit one operator-visible EVENT_LIVE_UNREAD notice");
            assert_eq!(cap_notice["reason"], "spool_cap_exceeded");
            assert_eq!(cap_notice["fallbackOwner"], "sqlite");
            assert!(
                tokio::time::timeout(Duration::from_millis(120), notice_sub.next())
                    .await
                    .is_err(),
                "subsequent rejected pieces in the same cap episode must not emit a duplicate notice"
            );
            // A reconnecting client subscribing after the fallback also sees the notice once in
            // its initial live snapshot (`channel_heads`).
            let (_reconnect_sub, reconnect_snap) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
                ..Default::default()
            });
            assert!(
                reconnect_snap.channel_heads.iter().any(|h| {
                    h["action"] == "recording_fallback_notice"
                        && h["reason"] == "spool_cap_exceeded"
                        && h["fallbackOwner"] == "sqlite"
                }),
                "reconnecting operator subscriber must see fallback notice in initial snapshot"
            );

            // Brand new turn after logical cap claims owner='sqlite' and writes all 3 pieces to
            // chat_plain_pieces cleanly (while active turn 1 remains owner='pact', incomplete=1).
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "cap fallback plain prompt" }),
            })
            .await;
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": "cap fallback plain reply" }),
            })
            .await;
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

            // Verify turn 1 stayed owner='pact', incomplete=1 (never switched mid-turn to SQLite)
            // and turn 2 claimed owner='sqlite', incomplete=0 with all 3 plain pieces saved.
            let mut owner_rows = store
                .identity_conn()
                .query(
                    "SELECT position, owner, incomplete FROM chat_turn_owners WHERE session_id = ?1 ORDER BY position ASC",
                    libsql::params![sid.0.as_str()],
                )
                .await
                .unwrap();
            let active_row = owner_rows.next().await.unwrap().expect("active turn row");
            let active_pos: i64 = active_row.get(0).unwrap();
            assert_eq!(active_row.get::<String>(1).unwrap(), "pact");
            assert_eq!(active_row.get::<i64>(2).unwrap(), 1);
            let fallback_row = owner_rows.next().await.unwrap().expect("fallback turn row");
            let fallback_pos: i64 = fallback_row.get(0).unwrap();
            assert_eq!(fallback_row.get::<String>(1).unwrap(), "sqlite");
            assert_eq!(fallback_row.get::<i64>(2).unwrap(), 0);
            let fallback_plain_count: i64 = store
                .identity_conn()
                .query(
                    "SELECT COUNT(*) FROM chat_plain_pieces WHERE turn_position = ?1",
                    libsql::params![fallback_pos],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(fallback_plain_count, 3);
            let active_plain_count: i64 = store
                .identity_conn()
                .query(
                    "SELECT COUNT(*) FROM chat_plain_pieces WHERE turn_position = ?1",
                    libsql::params![active_pos],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(
                active_plain_count, 0,
                "active PACT turn must never switch mid-turn to SQLite"
            );

            feeder.shutdown().await;
            hold_fence.release().await;

            // Even after releasing the fence and restarting, the dropped active turn must remain
            // durably incomplete=1 in chat_turn_owners.
            let restarted = PactRecorderFeeder::start(cfg.clone())
                .await
                .expect("restart after cap");
            restarted.attach_store(store.clone());
            tokio::time::sleep(Duration::from_millis(250)).await;
            let after_incomplete: i64 = store
                .identity_conn()
                .query(
                    "SELECT incomplete FROM chat_turn_owners WHERE position = ?1",
                    libsql::params![active_pos],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(
                after_incomplete, 1,
                "dropped active PACT turn must stay incomplete=1 across restart"
            );
            restarted.shutdown().await;
        }

        // Case 2: Real ENOSPC / SQLITE_FULL (independent of logical 256 MiB cap).
        {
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

            let daemon_store = DaemonStore::open_with_transport(
                &nexus_home.join("nexus.db").to_string_lossy(),
                &nexus_home.join("transport.db").to_string_lossy(),
            )
            .await
            .expect("open split DaemonStore");
            let store = Arc::new(daemon_store.compatibility_store());
            let aid = "a_enospc_fallback";
            let sid = SessionId("s_enospc_fallback".to_string());
            seed_agent_session(&store, aid, &sid, "enospc-fallback").await;

            let hub = Arc::new(CoreEventHub::new());
            let (notice_sub, _snap) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
                ..Default::default()
            });
            let publisher = GatewayStreamPublisher::new(64);
            publisher.attach_core_events(hub.clone());
            let feeder = PactRecorderFeeder::start(cfg.clone())
                .await
                .expect("start feeder with full 256 MiB cap");
            feeder.attach_store(store.clone());
            publisher.attach_daemon_pact_recorder(feeder.clone());
            let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher.clone());
            sink.attach_core_events(hub.clone());

            // Piece 1 enters PACT normally, then OS ENOSPC triggers mid-turn.
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "active before enospc" }),
            })
            .await;
            feeder.spool().set_simulated_enospc(true);
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": "hits enospc" }),
            })
            .await;
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

            assert!(
                !feeder.accepts_new_turns(),
                "simulated ENOSPC must mark spool degraded so new turns switch to SQLite"
            );
            assert_eq!(
                feeder.fallback_notice_count(),
                1,
                "ENOSPC episode must emit exactly one visible notice"
            );
            let enospc_notice = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if let SubscriberDelivery::Frame { frame, .. } = notice_sub.next().await {
                        if frame.data["action"] == "recording_fallback_notice" {
                            return frame.data;
                        }
                    }
                }
            })
            .await
            .expect("ENOSPC must emit one operator-visible EVENT_LIVE_UNREAD notice");
            assert_eq!(enospc_notice["reason"], "spool_disk_full");
            assert_eq!(enospc_notice["fallbackOwner"], "sqlite");
            assert!(
                tokio::time::timeout(Duration::from_millis(120), notice_sub.next())
                    .await
                    .is_err(),
                "subsequent rejected pieces in the same ENOSPC episode must not duplicate notice"
            );

            // Brand new turn claims owner='sqlite' and writes to chat_plain_pieces cleanly.
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "fallback plain prompt" }),
            })
            .await;
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": "fallback plain reply" }),
            })
            .await;
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

            let mut rows = store
                .identity_conn()
                .query(
                    "SELECT position, owner, incomplete, finished FROM chat_turn_owners WHERE session_id = ?1 ORDER BY position ASC",
                    libsql::params![sid.0.as_str()],
                )
                .await
                .unwrap();
            let first = rows.next().await.unwrap().expect("first turn");
            assert_eq!(first.get::<String>(1).unwrap(), "pact");
            assert_eq!(first.get::<i64>(2).unwrap(), 1);

            let second = rows.next().await.unwrap().expect("second fallback turn");
            let second_pos: i64 = second.get(0).unwrap();
            assert_eq!(second.get::<String>(1).unwrap(), "sqlite");
            assert_eq!(second.get::<i64>(2).unwrap(), 0);
            assert!(second.get::<Option<i64>>(3).unwrap().is_some());

            let plain_pieces: i64 = store
                .identity_conn()
                .query(
                    "SELECT COUNT(*) FROM chat_plain_pieces WHERE turn_position = ?1",
                    libsql::params![second_pos],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(
                plain_pieces, 3,
                "new turn during ENOSPC fallback must persist all 3 pieces to plain SQLite"
            );

            // Case 3: If SQLite itself cannot commit either (e.g. disk full on identity.db),
            // surface an explicit write failure (`complete=false`, `dropped=true`,
            // `reason="sqlite_write_failed"`) rather than silently claiming the turn was saved.
            let (err_sub, _snap) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
                ..Default::default()
            });
            store
                .identity_conn()
                .execute(
                    "CREATE TRIGGER fail_plain_owner_insert
                     BEFORE INSERT ON chat_turn_owners
                     BEGIN
                         SELECT RAISE(ABORT, 'database or disk is full');
                     END;",
                    (),
                )
                .await
                .expect("install sqlite full trigger");

            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "sqlite fails too prompt" }),
            })
            .await;
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

            let failed_receipt = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let SubscriberDelivery::Frame { frame, .. } = err_sub.next().await {
                        if frame.data.get("pieceKind").and_then(|v| v.as_str())
                            == Some("turn_recorded")
                        {
                            return frame.data;
                        }
                    }
                }
            })
            .await
            .expect("SQLite write failure must emit explicit failed turn_recorded receipt");
            assert_eq!(failed_receipt["complete"], false);
            assert_eq!(failed_receipt["dropped"], true);
            assert_eq!(failed_receipt["reason"], "sqlite_write_failed");

            feeder.shutdown().await;
        }
    }

    #[tokio::test]
    async fn pact_recorder_external_root_30_files_upgrade_rollback_and_stray_gateway() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let external_root = dir.path().join("external-recordings");
        let external_hooks = external_root.join("hooks");
        make_private_dir(&external_root);
        make_private_dir(&external_hooks);

        // Pre-populate 30 existing agent PACT files + manifest outside NEXUS_HOME.
        let mut expected_hashes = Vec::new();
        for idx in 0..30usize {
            let agent_dir = external_hooks.join(format!("agent-{idx:02}"));
            make_private_dir(&agent_dir);
            let pact_file = agent_dir.join("agent.pact");
            let content = format!("existing-pact-archive-file-{idx:02}\n").repeat(64);
            fs::write(&pact_file, &content).expect("write existing pact file");
            expected_hashes.push((pact_file, content));
        }
        let manifest_path = external_hooks.join(ROOT_MANIFEST_FILE);
        fs::write(
            &manifest_path,
            r#"{"version":1,"gateway":"http://127.0.0.1:4100"}"#,
        )
        .unwrap();
        fs::set_permissions(&manifest_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(
            nexus_home.join("nexus.toml"),
            format!("[recording]\nroot = \"{}\"\n", external_root.display()),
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
        assert_eq!(cfg.root, external_root);
        assert_eq!(cfg.hooks_root, external_hooks);

        let store = Arc::new(Store::open(":memory:").await.expect("open store"));
        store.migrate().await.expect("migrate store");
        let aid = "a_ext_upgrade";
        let sid = SessionId("s_ext_upgrade".to_string());
        seed_agent_session(&store, aid, &sid, "ext-upgrade").await;

        // 1. Stray old Gateway holds `.gateway-owner.fence` on the external root during upgrade.
        let stray_gateway = RootFenceHandle::acquire(
            &cfg.binary,
            &cfg.hooks_root,
            &cfg.gateway_origin,
            &cfg.nexus_home,
        )
        .await
        .expect("stray old Gateway holds fence");

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let feeder = PactRecorderFeeder::start_or_reacquire_with_timeout(
            cfg.clone(),
            Duration::from_secs(10),
        )
        .await
        .expect("daemon enters bounded reacquisition on external root");
        feeder.attach_core_events(hub.clone());
        assert!(!feeder.is_healthy());

        // Buffer a turn while stray Gateway still holds the fence, then stray Gateway yields.
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &json!({ "turnId": "turn-ext-1", "pieceSeq": 1, "text": "external upgrade" }),
            )
            .await;
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::TurnEnd,
                &json!({ "turnId": "turn-ext-1", "pieceSeq": 2, "pieceCount": 2 }),
            )
            .await;
        stray_gateway.release().await;

        let receipt = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data["turnId"] == "turn-ext-1"
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("external-root turn must commit cleanly after stray Gateway yields");
        assert_eq!(receipt["complete"], true);

        // 2. Rollback: daemon shuts down, drains spool, and releases `.gateway-owner.fence` so
        //    an older Gateway can immediately reacquire the exact same external root.
        feeder.shutdown().await;
        let rolled_back_gateway = RootFenceHandle::acquire(
            &cfg.binary,
            &cfg.hooks_root,
            &cfg.gateway_origin,
            &cfg.nexus_home,
        )
        .await
        .expect("rollback Gateway must reacquire external root cleanly after daemon shutdown");
        rolled_back_gateway.release().await;

        // 3. All 30 pre-existing archive files remain intact byte-for-byte.
        for (path, expected) in expected_hashes {
            let actual = fs::read_to_string(&path).expect("read preserved archive");
            assert_eq!(actual, expected, "archive {} must remain untouched", path.display());
        }
    }

    #[tokio::test]
    async fn pact_spool_write_cost_benchmark_1000_finished_pieces() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool_path = dir.path().join("pact-spool.db");
        let spool = nexus::daemon::pact_spool::PactWaystationSpool::open(&spool_path)
            .await
            .expect("open benchmark spool");

        let read_proc_io = || -> (u64, u64) {
            let Ok(raw) = fs::read_to_string("/proc/self/io") else {
                return (0, 0);
            };
            let mut wchar = 0u64;
            let mut write_bytes = 0u64;
            for line in raw.lines() {
                if let Some(v) = line.strip_prefix("wchar:") {
                    wchar = v.trim().parse().unwrap_or(0);
                } else if let Some(v) = line.strip_prefix("write_bytes:") {
                    write_bytes = v.trim().parse().unwrap_or(0);
                }
            }
            (wchar, write_bytes)
        };

        let pieces: u64 = 1_000;
        let payload_1k = "b".repeat(1024);
        let (wchar_before, disk_before) = read_proc_io();
        let wall_start = std::time::Instant::now();

        for idx in 1..=pieces {
            let turn_idx = (idx - 1) / 4;
            let piece_seq = ((idx - 1) % 4) + 1;
            let kind = if piece_seq == 4 {
                AgentUpdateKind::TurnEnd
            } else {
                AgentUpdateKind::Text
            };
            spool
                .enqueue(nexus::daemon::pact_spool::SpoolPieceInput {
                    source: nexus::daemon::pact_spool::RecorderPieceSource::Reported,
                    exchange_id: None,
                    step_number: None,
                    invocation_id: format!("bench-inv-{idx}"),
                    binding: AgentHookBinding {
                        agent_id: "a_bench".to_string(),
                        runtime_id: "s_bench".to_string(),
                        session_id: "s_bench".to_string(),
                    },
                    helper_id: None,
                    turn_id: Some(format!("turn-bench-{turn_idx}")),
                    client_message_id: None,
                    piece_seq: Some(piece_seq),
                    piece_count: Some(4),
                    late_after_end: false,
                    kind,
                    data: json!({
                        "turnId": format!("turn-bench-{turn_idx}"),
                        "pieceSeq": piece_seq,
                        "pieceCount": 4,
                        "text": payload_1k
                    }),
                    created_at: 10_000 + idx as i64,
                })
                .await
                .expect("benchmark enqueue");
            // Drain in realistic batches of 16 pieces.
            if idx % 16 == 0 || idx == pieces {
                while let Some(batch) = spool.prepare_next_batch(32, 4 * 1024 * 1024).await.unwrap() {
                    spool.ack_batch(&batch).await.unwrap();
                }
            }
        }

        let wall_ms = wall_start.elapsed().as_secs_f64() * 1000.0;
        let (wchar_after, disk_after) = read_proc_io();
        let wchar_delta = wchar_after.saturating_sub(wchar_before);
        let disk_delta = disk_after.saturating_sub(disk_before);
        let per_piece_ms = wall_ms / pieces as f64;
        let per_piece_wchar = wchar_delta as f64 / pieces as f64;
        let per_piece_disk = disk_delta as f64 / pieces as f64;
        let busy_day_pieces = 50_000.0;
        let day_wall_s = (per_piece_ms * busy_day_pieces) / 1000.0;
        let day_wchar_mib = (per_piece_wchar * busy_day_pieces) / (1024.0 * 1024.0);
        let day_disk_mib = (per_piece_disk * busy_day_pieces) / (1024.0 * 1024.0);
        let final_db_bytes = fs::metadata(&spool_path).map(|m| m.len()).unwrap_or(0);

        eprintln!(
            "PACT_SPOOL_BENCH|pieces={pieces}|wall_ms={wall_ms:.1}|ms_per_piece={per_piece_ms:.3}|wchar_per_piece={per_piece_wchar:.0}|disk_write_per_piece={per_piece_disk:.0}|busy_day_50k_wall_s={day_wall_s:.2}|busy_day_50k_wchar_mib={day_wchar_mib:.1}|busy_day_50k_disk_mib={day_disk_mib:.1}|final_db_bytes={final_db_bytes}"
        );
            let stats = spool.stats().await.expect("spool stats");
        assert_eq!(stats.pending_pieces, 0);
        assert_eq!(stats.pending_batches, 0);
        assert_eq!(stats.total_bytes, 0);
    }

    #[tokio::test]
    async fn pact_spool_failed_reacquire_after_fence_loss_preserves_pending_and_queued_batches_for_reopen() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin.clone()),
            None,
        )
        .unwrap()
        .unwrap();

        let daemon_store = DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .expect("open split DaemonStore");
        let store = Arc::new(daemon_store.compatibility_store());
        let sid = SessionId("s_reacquire_preserve".to_string());
        let aid = "a_reacquire_preserve";
        seed_agent_session(&store, aid, &sid, "reacquire-preserve").await;

        fs::write(cfg.hooks_root.join(".drop-ack-always"), "1").unwrap();
        let hold_fence = RootFenceHandle::acquire(
            &cfg.binary,
            &cfg.hooks_root,
            &cfg.gateway_origin,
            &cfg.nexus_home,
        )
        .await
        .expect("hold fence to batch A and B");

        let hub = Arc::new(CoreEventHub::new());
        let publisher = GatewayStreamPublisher::new(64);
        publisher.attach_core_events(hub.clone());
        let feeder = PactRecorderFeeder::start_or_reacquire_with_timeout(
            cfg.clone(),
            Duration::from_millis(200),
        )
        .await
        .expect("start feeder");
        feeder.attach_store(store.clone());
        publisher.attach_daemon_pact_recorder(feeder.clone());
        let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher.clone());
        sink.attach_core_events(hub.clone());

        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "preserve-A" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "preserve-B" }),
        })
        .await;

        // Release fence so [A, B] is claimed, committed, and loses ACK.
        hold_fence.release().await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if fs::read_to_string(&log_path)
                    .unwrap_or_default()
                    .contains("dropped_ack:")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("[A, B] must commit and lose ACK");

        // Enqueue C (TurnEnd) behind unresolved [A, B], then simulate FenceLost + broken recorder
        // binary so reacquisition fails repeatedly with a non-RootOwned error.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        })
        .await;
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o600)).unwrap();
        if let Some(sup) = feeder.supervisor() {
            sup.shutdown().await;
        }

        // Wait until failed reacquisition marks the feeder degraded (accepts_new_turns == false).
        tokio::time::timeout(Duration::from_secs(5), async {
            while feeder.accepts_new_turns() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("failed reacquire after fence loss must degrade new-turn admission");
        // Allow multiple retry ticks to prove failed reacquire NEVER discards pending/queued rows.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let preserved = feeder.spool().stats().await.expect("spool stats");
        assert_eq!(
            preserved.pending_batches, 1,
            "failed reacquire must preserve unresolved [A, B] batch"
        );
        assert_eq!(
            preserved.pending_pieces, 1,
            "failed reacquire must preserve queued piece [C]"
        );

        feeder.shutdown().await;

        // Restore executable permissions and allow ACKs, then reopen: [A, B] must replay verbatim
        // and [C] must commit cleanly, clearing chat_turn_owners.incomplete 1 -> 0.
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        fs::remove_file(cfg.hooks_root.join(".drop-ack-always")).unwrap();
        let hub_reopen = Arc::new(CoreEventHub::new());
        let (sub_reopen, _snap) = hub_reopen.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let reopened = PactRecorderFeeder::start_with_sinks(
            cfg.clone(),
            Some(store.clone()),
            Some(hub_reopen.clone()),
        )
        .await
        .expect("reopen feeder after binary repair");

        let receipt = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub_reopen.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("reopened feeder must replay preserved [A, B] and commit [C]");
        assert_eq!(receipt["complete"], true);
        assert_eq!(receipt["expectedPieces"], 3);
        assert_eq!(receipt["recordedPieces"], 3);

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let inc: i64 = store
                    .identity_conn()
                    .query(
                        "SELECT incomplete FROM chat_turn_owners WHERE session_id = ?1 LIMIT 1",
                        libsql::params![sid.0.as_str()],
                    )
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get(0)
                    .unwrap();
                if inc == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("reopened replay must settle chat_turn_owners.incomplete 1 -> 0");
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn pact_spool_explicit_incomplete_and_synthetic_turn_end_flags_never_clear_incomplete() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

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

        let daemon_store = DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .expect("open split DaemonStore");
        let store = Arc::new(daemon_store.compatibility_store());
        let sid = SessionId("s_explicit_incomplete".to_string());
        let aid = "a_explicit_incomplete";
        seed_agent_session(&store, aid, &sid, "explicit-incomplete").await;

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let publisher = GatewayStreamPublisher::new(64);
        publisher.attach_core_events(hub.clone());
        let feeder = PactRecorderFeeder::start_with_sinks(
            cfg.clone(),
            Some(store.clone()),
            Some(hub.clone()),
        )
        .await
        .expect("start feeder");
        publisher.attach_daemon_pact_recorder(feeder.clone());
        let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher.clone());
        sink.attach_core_events(hub.clone());

        // Case A: Early piece carries `incomplete: true` in batch 1, followed later by a normal
        // TurnEnd in batch 2. Full 1..=2 seq coverage must NOT clear incomplete=1.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "early incomplete piece", "incomplete": true }),
        })
        .await;
        // Wait for batch 1 to commit before sending TurnEnd so flags must persist across batches.
        tokio::time::timeout(Duration::from_secs(5), async {
            while feeder.queued_bytes() > 0 || read_committed_batches(&cfg.hooks_root).is_empty() {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("batch 1 must commit before batch 2");
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        })
        .await;

        let receipt_a = tokio::time::timeout(Duration::from_secs(5), async {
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
        .expect("turn A receipt");
        assert_eq!(receipt_a["complete"], false);
        assert_eq!(receipt_a["dropped"], true);
        assert_eq!(receipt_a["reason"], "marked_incomplete");

        // Case B: Normal piece 1, followed by a synthetic TurnEnd carrying
        // `incompleteContinuation: true`. Full 1..=2 seq coverage must NOT clear incomplete=1.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "synthetic incomplete end" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({ "incompleteContinuation": true, "status": "stopped" }),
        })
        .await;

        let receipt_b = tokio::time::timeout(Duration::from_secs(5), async {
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
        .expect("turn B receipt");
        assert_eq!(receipt_b["complete"], false);
        assert_eq!(receipt_b["dropped"], true);
        assert_eq!(receipt_b["reason"], "marked_incomplete");

        // Verify BOTH turns remain durably incomplete=1 in chat_turn_owners.
        let mut rows = store
            .identity_conn()
            .query(
                "SELECT owner, incomplete FROM chat_turn_owners WHERE session_id = ?1 ORDER BY position ASC",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap();
        let row_a = rows.next().await.unwrap().expect("turn A owner row");
        assert_eq!(row_a.get::<String>(0).unwrap(), "pact");
        assert_eq!(row_a.get::<i64>(1).unwrap(), 1);
        let row_b = rows.next().await.unwrap().expect("turn B owner row");
        assert_eq!(row_b.get::<String>(0).unwrap(), "pact");
        assert_eq!(row_b.get::<i64>(1).unwrap(), 1);

        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn pact_spool_idle_disk_recovery_probe_and_idle_outbox_retry_heal_without_new_traffic() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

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

        let daemon_store = DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .expect("open split DaemonStore");
        let store = Arc::new(daemon_store.compatibility_store());
        let sid = SessionId("s_idle_recovery".to_string());
        let aid = "a_idle_recovery";
        seed_agent_session(&store, aid, &sid, "idle-recovery").await;

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let publisher = GatewayStreamPublisher::new(64);
        publisher.attach_core_events(hub.clone());
        let feeder = PactRecorderFeeder::start_with_sinks(
            cfg.clone(),
            Some(store.clone()),
            Some(hub.clone()),
        )
        .await
        .expect("start feeder");
        publisher.attach_daemon_pact_recorder(feeder.clone());
        let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher.clone());
        sink.attach_core_events(hub.clone());

        // Part A: Independent idle disk recovery probe.
        feeder.spool().set_simulated_enospc(true);
        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::Text,
                &json!({ "turnId": "turn-idle-enospc", "pieceSeq": 1, "text": "hits enospc" }),
            )
            .await;
        assert!(
            !feeder.accepts_new_turns(),
            "disk-full error must latch accepts_new_turns=false"
        );
        // Clear simulated ENOSPC (does NOT clear disk_full_degraded directly): background probe
        // must recover accepts_new_turns=true at idle with ZERO new traffic.
        feeder.spool().set_simulated_enospc(false);
        assert!(
            !feeder.accepts_new_turns(),
            "clearing fault alone must still require real probe_disk_recovery commit"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while !feeder.accepts_new_turns() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("independent idle disk recovery probe must restore accepts_new_turns=true with zero traffic");

        // Part B: Independent idle completion-outbox settlement retry.
        // Block `UPDATE chat_turn_owners` while a full PACT turn commits and ACKs so
        // `pact_spool_completed_turns` retains an unsettled entry, then drop the trigger with ZERO
        // new traffic and verify the timed retry clears `incomplete = 0` at idle.
        store
            .identity_conn()
            .execute(
                "CREATE TRIGGER block_pact_settle
                 BEFORE UPDATE ON chat_turn_owners
                 WHEN NEW.incomplete = 0 AND OLD.incomplete = 1
                 BEGIN
                     SELECT RAISE(ABORT, 'transient identity db busy');
                 END;",
                (),
            )
            .await
            .expect("install settle blocker trigger");

        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "outbox retry prompt" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        })
        .await;

        let receipt = tokio::time::timeout(Duration::from_secs(5), async {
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
        .expect("PACT turn must ACK even while identity.db settlement is blocked");
        assert_eq!(receipt["complete"], true);
        assert_eq!(
            feeder.spool().pending_completed_turns().await.unwrap().len(),
            1,
            "failed settlement must remain in pact_spool_completed_turns outbox"
        );
        let still_incomplete: i64 = store
            .identity_conn()
            .query(
                "SELECT incomplete FROM chat_turn_owners WHERE session_id = ?1 LIMIT 1",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        assert_eq!(still_incomplete, 1);

        // Drop blocker trigger with ZERO new traffic; timed idle retry must settle identity.db.
        store
            .identity_conn()
            .execute("DROP TRIGGER block_pact_settle", ())
            .await
            .expect("drop settle blocker trigger");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let inc: i64 = store
                    .identity_conn()
                    .query(
                        "SELECT incomplete FROM chat_turn_owners WHERE session_id = ?1 LIMIT 1",
                        libsql::params![sid.0.as_str()],
                    )
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get(0)
                    .unwrap();
                let pending = feeder.spool().pending_completed_turns().await.unwrap().len();
                if inc == 0 && pending == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("idle outbox retry must clear chat_turn_owners.incomplete=0 with zero new traffic");

        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn pact_spool_active_turn_incomplete_flag_survives_1024_dropped_turns_and_restart() {
        use nexus::daemon::pact_spool::{
            PactWaystationSpool, RecorderPieceSource, SpoolEnqueueOutcome, SpoolPieceInput,
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let spool_path = dir.path().join("pact-spool.db");

        // Seed a POPULATED pre-upgrade pact-spool.db:
        //  - `pact_spool_pieces` lacks `explicit_incomplete` column and holds a legacy queued seq1
        //    piece whose `data_json` carries `{"incomplete": true}`.
        //  - `pact_spool_pending_batches` holds a legacy pending seq1 batch whose `turn_meta_json`
        //    lacks `explicit_incomplete` while `payload_json` carries `{"incompleteContinuation": true}`.
        let legacy_pending_payload = json!([
            {
                "invocationId": "legacy-inv-pending-1",
                "binding": {
                    "agentId": "a_flag_survive",
                    "runtimeId": "rt_flag_survive",
                    "sessionId": "s_flag_survive"
                },
                "kind": "user_input",
                "data": {
                    "turnId": "turn-legacy-pending",
                    "pieceSeq": 1,
                    "text": "legacy pending seq1",
                    "incompleteContinuation": true
                }
            }
        ]);
        let legacy_pending_meta = json!([
            {
                "source": "reported",
                "exchangeId": null,
                "stepNumber": 1,
                "agentId": "a_flag_survive",
                "sessionId": "s_flag_survive",
                "helperId": null,
                "turnId": "turn-legacy-pending",
                "clientMessageId": "cm-legacy-pending",
                "pieceSeq": 1,
                "pieceCount": null,
                "lateAfterEnd": false,
                "kind": "user_input"
            }
        ]);
        let legacy_queued_data = json!({
            "turnId": "turn-legacy-queued",
            "pieceSeq": 1,
            "text": "legacy queued seq1",
            "incomplete": true
        });
        {
            let legacy_db = libsql::Builder::new_local(&spool_path)
                .build()
                .await
                .expect("create legacy spool db");
            let legacy_conn = legacy_db.connect().expect("connect legacy spool db");
            legacy_conn
                .execute_batch(
                    r#"
                    CREATE TABLE pact_spool_pieces (
                        spool_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        source TEXT NOT NULL DEFAULT 'reported',
                        exchange_id TEXT,
                        step_number INTEGER,
                        agent_id TEXT NOT NULL,
                        runtime_id TEXT NOT NULL,
                        session_id TEXT NOT NULL,
                        helper_id TEXT NOT NULL,
                        turn_id TEXT,
                        client_message_id TEXT,
                        piece_seq INTEGER,
                        piece_count INTEGER,
                        late_after_end INTEGER NOT NULL DEFAULT 0,
                        invocation_id TEXT NOT NULL UNIQUE,
                        kind TEXT NOT NULL,
                        data_json TEXT NOT NULL,
                        approx_bytes INTEGER NOT NULL,
                        created_at INTEGER NOT NULL
                    );
                    CREATE TABLE pact_spool_pending_batches (
                        agent_id TEXT PRIMARY KEY,
                        request_id TEXT NOT NULL UNIQUE,
                        checkpoint TEXT NOT NULL,
                        runtime_id TEXT NOT NULL,
                        session_id TEXT NOT NULL,
                        invocation_ids_json TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        turn_meta_json TEXT NOT NULL,
                        approx_bytes INTEGER NOT NULL,
                        created_at INTEGER NOT NULL
                    );
                    "#,
                )
                .await
                .expect("seed legacy spool schema");
            legacy_conn
                .execute(
                    "INSERT INTO pact_spool_pending_batches (
                        agent_id, request_id, checkpoint, runtime_id, session_id,
                        invocation_ids_json, payload_json, turn_meta_json, approx_bytes, created_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    libsql::params![
                        "a_flag_survive",
                        "legacy-req-1",
                        "legacy-ckpt-1",
                        "rt_flag_survive",
                        "s_flag_survive",
                        r#"["legacy-inv-pending-1"]"#,
                        legacy_pending_payload.to_string(),
                        legacy_pending_meta.to_string(),
                        256i64,
                        500i64,
                    ],
                )
                .await
                .expect("seed legacy pending batch");
            legacy_conn
                .execute(
                    "INSERT INTO pact_spool_pieces (
                        source, exchange_id, step_number, agent_id, runtime_id, session_id,
                        helper_id, turn_id, client_message_id, piece_seq, piece_count,
                        late_after_end, invocation_id, kind, data_json, approx_bytes, created_at
                     ) VALUES ('reported', NULL, 1, ?1, ?2, ?3, '', ?4, ?5, 1, NULL, 0, ?6, 'user_input', ?7, 128, 600)",
                    libsql::params![
                        "a_flag_survive",
                        "rt_flag_survive",
                        "s_flag_survive",
                        "turn-legacy-queued",
                        "cm-legacy-queued",
                        "legacy-inv-queued-1",
                        legacy_queued_data.to_string(),
                    ],
                )
                .await
                .expect("seed legacy queued piece");
        }

        let spool = PactWaystationSpool::open(&spool_path)
            .await
            .expect("open and upgrade populated legacy pact-spool.db");

        let binding = AgentHookBinding {
            agent_id: "a_flag_survive".to_string(),
            runtime_id: "rt_flag_survive".to_string(),
            session_id: "s_flag_survive".to_string(),
        };

        // 1. Legacy pending batch replays with exact original request_id/checkpoint/invocation_ids
        //    and payload untouched while recovering `explicit_incomplete = true`.
        let legacy_pending = spool
            .prepare_next_batch(16, 4 * 1024 * 1024)
            .await
            .expect("prepare legacy pending batch")
            .expect("legacy pending batch present");
        let expected_legacy_events: Vec<nexus::daemon::pact_recorder::RecorderBatchEvent> =
            serde_json::from_value(legacy_pending_payload.clone())
                .expect("decode expected legacy pending events");
        assert_eq!(legacy_pending.request_id, "legacy-req-1");
        assert_eq!(legacy_pending.checkpoint, "legacy-ckpt-1");
        assert_eq!(legacy_pending.invocation_ids, vec!["legacy-inv-pending-1"]);
        assert_eq!(
            legacy_pending.events, expected_legacy_events,
            "migrated legacy pending batch must preserve exact full event payload"
        );
        assert!(legacy_pending.turn_meta[0].explicit_incomplete);
        spool
            .ack_batch(&legacy_pending)
            .await
            .expect("ack legacy pending batch");

        // 2. Legacy queued piece claims with exact original invocation_id and payload untouched
        //    while recovering `explicit_incomplete = true` from `data_json`.
        let legacy_queued = spool
            .prepare_next_batch(16, 4 * 1024 * 1024)
            .await
            .expect("prepare legacy queued batch")
            .expect("legacy queued batch present");
        assert_eq!(legacy_queued.invocation_ids, vec!["legacy-inv-queued-1"]);
        assert_eq!(legacy_queued.events[0].data, legacy_queued_data);
        assert!(legacy_queued.turn_meta[0].explicit_incomplete);
        spool
            .ack_batch(&legacy_queued)
            .await
            .expect("ack legacy queued batch");

        // 3. Normal TurnEnd 2/2 for BOTH migrated legacy turns MUST NOT certify complete or enqueue
        //    any entry into `pact_spool_completed_turns`.
        for (turn_id, inv_id) in [
            ("turn-legacy-pending", "inv-legacy-pending-2"),
            ("turn-legacy-queued", "inv-legacy-queued-2"),
        ] {
            assert!(matches!(
                spool
                    .enqueue(SpoolPieceInput {
                        source: RecorderPieceSource::Reported,
                        exchange_id: None,
                        step_number: Some(2),
                        invocation_id: inv_id.to_string(),
                        binding: binding.clone(),
                        helper_id: None,
                        turn_id: Some(turn_id.to_string()),
                        client_message_id: None,
                        piece_seq: Some(2),
                        piece_count: Some(2),
                        late_after_end: false,
                        kind: AgentUpdateKind::TurnEnd,
                        data: json!({
                            "turnId": turn_id,
                            "pieceSeq": 2,
                            "pieceCount": 2
                        }),
                        created_at: 900,
                    })
                    .await
                    .expect("enqueue legacy turn end"),
                SpoolEnqueueOutcome::Enqueued { .. }
            ));
        }
        let legacy_ends = spool
            .prepare_next_batch(16, 4 * 1024 * 1024)
            .await
            .expect("prepare legacy turn ends")
            .expect("legacy turn ends present");
        let legacy_end_ack = spool
            .ack_batch(&legacy_ends)
            .await
            .expect("ack legacy turn ends");
        assert_eq!(legacy_end_ack.receipts.len(), 2);
        for receipt in &legacy_end_ack.receipts {
            assert!(
                !receipt.complete,
                "migrated legacy incomplete turn {:?} must never certify complete",
                receipt.turn_id
            );
            assert!(receipt.dropped);
            assert_eq!(receipt.reason, "marked_incomplete");
        }
        assert!(legacy_end_ack.completed_turns.is_empty());
        assert!(spool.pending_completed_turns().await.unwrap().is_empty());

        // Turn A: seq 1 carries explicit `incomplete: true` and is ACKed in batch 1.
        assert!(matches!(
            spool
                .enqueue(SpoolPieceInput {
                    source: RecorderPieceSource::Reported,
                    exchange_id: None,
                    step_number: Some(1),
                    invocation_id: "inv-A-1".to_string(),
                    binding: binding.clone(),
                    helper_id: None,
                    turn_id: Some("turn-active-A".to_string()),
                    client_message_id: Some("cm-active-A".to_string()),
                    piece_seq: Some(1),
                    piece_count: None,
                    late_after_end: false,
                    kind: AgentUpdateKind::UserInput,
                    data: json!({
                        "turnId": "turn-active-A",
                        "pieceSeq": 1,
                        "text": "flagged first piece",
                        "incomplete": true
                    }),
                    created_at: 1_000,
                })
                .await
                .expect("enqueue A seq 1"),
            SpoolEnqueueOutcome::Enqueued { .. }
        ));
        let batch_a1 = spool
            .prepare_next_batch(16, 4 * 1024 * 1024)
            .await
            .expect("prepare batch A1")
            .expect("batch A1 present");
        let ack_a1 = spool.ack_batch(&batch_a1).await.expect("ack batch A1");
        assert!(ack_a1.receipts.is_empty());

        // Record 1,050 newer dropped turns (exceeding MAX_TRACKED_SPOOL_OPEN_TURNS = 1,024) to
        // exercise `prune_open_turn_flags`. Turn A's durable flag MUST survive because Turn A is
        // still active (present in pact_spool_turn_coverage & unsealed pact_spool_turn_source).
        for idx in 0..1_050u32 {
            spool
                .mark_turn_dropped(
                    "s_flag_survive",
                    None,
                    &format!("turn-dropped-{idx}"),
                    "spool_cap_exceeded",
                )
                .await
                .expect("mark newer turn dropped");
        }
        drop(spool);

        // Reopen the spool from disk (simulating daemon restart) and ACK Turn A's normal seq 2
        // TurnEnd (pieceCount = 2). Full 1..=2 seq coverage MUST NOT certify complete!
        let reopened = PactWaystationSpool::open(&spool_path)
            .await
            .expect("reopen pact-spool.db");
        assert!(matches!(
            reopened
                .enqueue(SpoolPieceInput {
                    source: RecorderPieceSource::Reported,
                    exchange_id: None,
                    step_number: Some(2),
                    invocation_id: "inv-A-2".to_string(),
                    binding: binding.clone(),
                    helper_id: None,
                    turn_id: Some("turn-active-A".to_string()),
                    client_message_id: Some("cm-active-A".to_string()),
                    piece_seq: Some(2),
                    piece_count: Some(2),
                    late_after_end: false,
                    kind: AgentUpdateKind::TurnEnd,
                    data: json!({
                        "turnId": "turn-active-A",
                        "pieceSeq": 2,
                        "pieceCount": 2
                    }),
                    created_at: 2_000,
                })
                .await
                .expect("enqueue A seq 2"),
            SpoolEnqueueOutcome::Enqueued { .. }
        ));
        let batch_a2 = reopened
            .prepare_next_batch(16, 4 * 1024 * 1024)
            .await
            .expect("prepare batch A2")
            .expect("batch A2 present");
        let ack_a2 = reopened.ack_batch(&batch_a2).await.expect("ack batch A2");
        assert_eq!(ack_a2.receipts.len(), 1);
        assert!(
            !ack_a2.receipts[0].complete,
            "active turn's incomplete flag must survive 1,050 newer dropped turns and restart"
        );
        assert!(ack_a2.receipts[0].dropped);
        assert_eq!(ack_a2.receipts[0].reason, "marked_incomplete");
        assert!(
            ack_a2.completed_turns.is_empty(),
            "incomplete turn must never enter pact_spool_completed_turns"
        );
    }

    #[tokio::test]
    async fn pact_recorder_startup_root_owned_then_spawn_failure_retries_at_idle_without_backlog() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);

        let cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin.clone()),
            None,
        )
        .unwrap()
        .unwrap();

        let daemon_store = DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .expect("open split DaemonStore");
        let store = Arc::new(daemon_store.compatibility_store());
        let sid = SessionId("s_idle_reacquire".to_string());
        let aid = "a_idle_reacquire";
        seed_agent_session(&store, aid, &sid, "idle-reacquire").await;

        // Hold the root fence at startup so `start_or_reacquire_with_timeout` enters background
        // reacquisition with an empty spool (zero backlog).
        let hold_fence = RootFenceHandle::acquire(
            &cfg.binary,
            &cfg.hooks_root,
            &cfg.gateway_origin,
            &cfg.nexus_home,
        )
        .await
        .expect("hold root fence at startup");

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let publisher = GatewayStreamPublisher::new(64);
        publisher.attach_core_events(hub.clone());
        let feeder = PactRecorderFeeder::start_or_reacquire_with_timeout(
            cfg.clone(),
            Duration::from_millis(120),
        )
        .await
        .expect("start feeder while root fence is held");
        feeder.attach_store(store.clone());
        feeder.attach_core_events(hub.clone());
        publisher.attach_daemon_pact_recorder(feeder.clone());
        let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(publisher.clone());
        sink.attach_core_events(hub.clone());

        // Break recorder binary permissions and release fence so the background reacquire hits a
        // spawn failure (`reacquire_terminal_failed = true`, `accepts_new_turns() == false`) with
        // ZERO backlog on the spool.
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o600)).unwrap();
        hold_fence.release().await;

        tokio::time::timeout(Duration::from_secs(5), async {
            while feeder.accepts_new_turns() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("spawn failure on empty spool must flip accepts_new_turns to false");
        assert!(!feeder.is_healthy());
        assert_eq!(feeder.queued_bytes(), 0);

        // Repair the binary with ZERO new traffic; the independent idle backoff timer MUST
        // reacquire the supervisor and restore both `is_healthy()` and `accepts_new_turns()`.
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !feeder.is_healthy() || !feeder.accepts_new_turns() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("idle backoff retry must reacquire supervisor and restore accepts_new_turns with zero traffic");

        // Now send a real turn and verify it claims owner='pact' and settles incomplete=0.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "after-idle-reacquire" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        })
        .await;

        let receipt = tokio::time::timeout(Duration::from_secs(5), async {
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
        .expect("turn after idle reacquire must record into PACT");
        assert_eq!(receipt["complete"], true);

        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn fresh_home_bundled_pact_registration_and_hot_plugin_lifecycle_records_without_restart()
    {
        use nexus::cli::plugin_registry::{
            ensure_bundled_plugins_registered, load_registry, PluginState,
            PLUGIN_MANIFEST_FILENAME, PLUGIN_REGISTRY_FILENAME,
        };
        use nexus::daemon::app::AppState;
        use nexus::daemon::lifecycle::{
            doctor_findings, DaemonPaths, DaemonStatus, DeadLetterStatus, GatewayStatus,
        };
        use nexus_common::Config;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;
        use sha2::{Digest, Sha256};
        use std::path::PathBuf;

        let write_registry = |home: &Path, reg: &nexus::cli::plugin_registry::PluginRegistryFile| {
            let path = home.join("plugins").join(PLUGIN_REGISTRY_FILENAME);
            fs::write(&path, serde_json::to_vec_pretty(reg).unwrap()).unwrap();
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("fresh-home");
        make_private_dir(&nexus_home);

        // Build a split store + real AppState wired to a GatewayStreamPublisher with Gateway OFF.
        let daemon_store = DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .expect("open split DaemonStore");
        let store = Arc::new(daemon_store.compatibility_store());

        let mut config = Config::default();
        config.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
        let publisher = GatewayStreamPublisher::new(64);
        let state = AppState::wire_with_registry_and_gateway_stream(
            store.clone(),
            &config,
            nexus_agent::AdapterRegistry::new(),
            Some(publisher.clone()),
        );
        let (sub, _snap) = state.core_events.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });

        // Seed the first agent BEFORE any recording.pact plugin exists (Gateway OFF).
        let sid = SessionId("s_fresh_home_agent".to_string());
        let aid = "a_fresh_home_agent";
        seed_agent_session(&store, aid, &sid, "fresh-agent").await;

        // Before bundled registration, reconcile reports Ok(None) reason in health status & doctor.
        let before_reg = state.reconcile_daemon_pact_recorder().await;
        assert_eq!(before_reg.state, "not_configured");
        assert_eq!(before_reg.reason.as_deref(), Some("plugin_not_registered"));
        assert!(!before_reg.acquired);
        assert_eq!(state.daemon_pact_recorder_status(), before_reg);
        let findings_before = doctor_findings(&DaemonStatus {
            paths: DaemonPaths {
                home: nexus_home.clone(),
                pid_file: nexus_home.join("daemon.pid"),
                lock_file: nexus_home.join("daemon.lock"),
                log_file: nexus_home.join("daemon.log"),
                gateway_file: nexus_home.join("gateway.json"),
                shutdown_attribution_file: nexus_home.join("shutdown.json"),
            },
            node_id: Some("node-fresh".into()),
            supervisor: "self".into(),
            running: true,
            pid: Some(1234),
            uptime_hint: None,
            restart_pending: false,
            binary_current: None,
            binary_running: None,
            gateway: GatewayStatus::Missing,
            lane_depths: vec![],
            wedged_intents: 0,
            dead_letters: DeadLetterStatus::default(),
            transport_pairs: vec![],
            startup_revive: None,
            memory: None,
            gateway_storage: None,
            gateway_retention: None,
            unlinked_agents: vec![],
            failed_plugins: vec![],
            pact_recorder: Some(before_reg.clone()),
            store_error: None,
        });
        assert!(
            findings_before
                .iter()
                .any(|line| line.contains("plugin_not_registered")),
            "doctor findings must surface plugin_not_registered reason: {findings_before:?}"
        );

        // Stage a bundled `recording.pact` plugin (no daemon restart) and register it on the fresh home.
        let bundle_dir = dir.path().join("bundled-plugins");
        let plugin_bundle_dir = bundle_dir.join("pact-recorder");
        let bin_rel = "bin/nexus-pact-recorder";
        let staged_bin = plugin_bundle_dir.join(bin_rel);
        fs::create_dir_all(staged_bin.parent().unwrap()).unwrap();
        let log_initial = dir.path().join("events-initial.log");
        write_fake_recorder_binary(&staged_bin, &log_initial);
        fs::set_permissions(&staged_bin, fs::Permissions::from_mode(0o700)).unwrap();
        let initial_bytes = fs::read(&staged_bin).unwrap();
        let initial_sha = hex::encode(Sha256::digest(&initial_bytes));
        let manifest_json = json!({
            "schemaVersion": 1,
            "id": "pact-recorder",
            "package": "nexus-pact-recorder",
            "version": "0.1.0",
            "capabilities": ["recording.pact"],
            "binary": bin_rel,
            "stateDir": "pact-recorder",
            "files": { bin_rel: initial_sha },
        });
        fs::write(
            plugin_bundle_dir.join(PLUGIN_MANIFEST_FILENAME),
            serde_json::to_vec_pretty(&manifest_json).unwrap(),
        )
        .unwrap();

        let registered =
            ensure_bundled_plugins_registered(&nexus_home, Some(&bundle_dir)).unwrap();
        assert_eq!(registered, vec!["pact-recorder".to_string()]);

        // Reconcile after bundled registration without restarting Nexus or starting Gateway.
        let active_status = state.reconcile_daemon_pact_recorder().await;
        assert_eq!(active_status.state, "running", "status={active_status:?}");
        assert!(active_status.acquired);
        assert!(publisher.daemon_pact_feeder().is_some());

        let latest_turn_id = || async {
            store
                .identity_conn()
                .query(
                    "SELECT turn_id FROM chat_turn_owners WHERE session_id = ?1 ORDER BY position DESC LIMIT 1",
                    libsql::params![sid.0.as_str()],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .expect("turn row in chat_turn_owners")
                .get::<String>(0)
                .unwrap()
        };

        // First agent's very first turn must land in PACT with Gateway OFF.
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "first-turn-fresh-home" }),
            })
            .await;
        let first_turn_id = latest_turn_id().await;
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": "first-answer-fresh-home" }),
            })
            .await;
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

        let first_receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data.get("turnId").and_then(|v| v.as_str())
                            == Some(first_turn_id.as_str())
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("first turn on fresh home must record into PACT without daemon restart");
        assert_eq!(first_receipt["complete"], true);

        let first_owner: (String, i64) = {
            let row = store
                .identity_conn()
                .query(
                    "SELECT owner, incomplete FROM chat_turn_owners WHERE session_id = ?1 AND turn_id = ?2",
                    libsql::params![sid.0.as_str(), first_turn_id.as_str()],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .expect("first turn owner row");
            (row.get(0).unwrap(), row.get(1).unwrap())
        };
        assert_eq!(first_owner, ("pact".to_string(), 0));
        let initial_log_text = fs::read_to_string(&log_initial).unwrap_or_default();
        assert!(
            initial_log_text.contains("batch:"),
            "hook-runner must have committed first turn batch: {initial_log_text}"
        );

        // Hot in-place update while a PACT turn is ALREADY IN FLIGHT (no disable first, no daemon
        // restart): hold old fence release open for 350ms, emit Text + TurnEnd DURING replacement,
        // and prove spool ingestion carries them seamlessly into the replacement hook-runner.
        let hooks_root = nexus_home.join("recordings/hooks");
        let slow_release_sentinel = hooks_root.join(".slow-fence-release");
        fs::write(&slow_release_sentinel, "1").unwrap();

        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "mid-upgrade-prompt" }),
            })
            .await;
        let mid_upgrade_turn_id = latest_turn_id().await;
        assert_ne!(mid_upgrade_turn_id, first_turn_id);

        let mut reg = load_registry(&nexus_home).unwrap();
        let log_live_upgrade = dir.path().join("events-live-upgrade.log");
        let installed_bin = PathBuf::from(&reg.plugins["pact-recorder"].install_dir).join(bin_rel);
        write_fake_recorder_binary(&installed_bin, &log_live_upgrade);
        fs::set_permissions(&installed_bin, fs::Permissions::from_mode(0o700)).unwrap();
        let live_upgrade_sha = hex::encode(Sha256::digest(fs::read(&installed_bin).unwrap()));
        {
            let rec = reg.plugins.get_mut("pact-recorder").unwrap();
            rec.manifest.version = "0.1.1".to_string();
            rec.manifest
                .files
                .insert(bin_rel.to_string(), live_upgrade_sha);
        }
        write_registry(&nexus_home, &reg);

        let reconcile_state = state.clone();
        let reconcile_task =
            tokio::spawn(async move { reconcile_state.reconcile_daemon_pact_recorder().await });

        // Wait until the outgoing root-fence has actually entered its slow shutdown window so
        // Text and TurnEnd deterministically arrive DURING replacement.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let text = fs::read_to_string(&log_initial).unwrap_or_default();
                if text.contains("fence_releasing") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("outgoing root-fence must enter slow release window");

        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": "mid-upgrade-text" }),
            })
            .await;
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

        let upgraded_status = reconcile_task.await.expect("reconcile task join");
        let _ = fs::remove_file(&slow_release_sentinel);
        assert_eq!(upgraded_status.state, "running");
        assert!(upgraded_status.acquired);

        let upgraded_receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data.get("turnId").and_then(|v| v.as_str())
                            == Some(mid_upgrade_turn_id.as_str())
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("in-flight turn during live replacement must commit into PACT");
        assert_eq!(upgraded_receipt["complete"], true);
        let mid_owner: (String, i64) = {
            let row = store
                .identity_conn()
                .query(
                    "SELECT owner, incomplete FROM chat_turn_owners WHERE session_id = ?1 AND turn_id = ?2",
                    libsql::params![sid.0.as_str(), mid_upgrade_turn_id.as_str()],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .expect("mid-upgrade turn owner row");
            (row.get(0).unwrap(), row.get(1).unwrap())
        };
        assert_eq!(mid_owner, ("pact".to_string(), 0));
        let live_upgrade_log = fs::read_to_string(&log_live_upgrade).unwrap_or_default();
        assert!(
            live_upgrade_log.contains("batch:"),
            "replacement hook-runner must commit mid-upgrade pieces from spool: {live_upgrade_log}"
        );
        let committed_after_upgrade =
            fs::read_to_string(hooks_root.join("committed_batches.jsonl")).unwrap_or_default();
        assert!(
            committed_after_upgrade.contains("mid-upgrade-text")
                && committed_after_upgrade.contains(&mid_upgrade_turn_id),
            "mid-upgrade Text and TurnEnd must be durably committed for {mid_upgrade_turn_id}"
        );

        // Root-switch deferral when the active root still has an open/pending turn in pact-spool.db:
        // switching [recording].root to a second root must defer instead of draining root A's spool
        // into root B.
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "open-turn-blocking-root-switch" }),
            })
            .await;
        let blocking_turn_id = latest_turn_id().await;
        let alt_root = dir.path().join("alt-recordings");
        make_private_dir(&alt_root);
        let nexus_toml_path = nexus_home.join("nexus.toml");
        fs::write(
            &nexus_toml_path,
            format!("[recording]\nroot = \"{}\"\n", alt_root.display()),
        )
        .unwrap();
        let deferred_status = state.reconcile_daemon_pact_recorder().await;
        assert_eq!(
            deferred_status.reason.as_deref(),
            Some("root_switch_deferred_pending_backlog"),
            "root switch with pending/open spool backlog must defer: {deferred_status:?}"
        );
        assert_eq!(
            deferred_status.root.as_deref(),
            Some(nexus_home.join("recordings").to_string_lossy().as_ref())
        );
        assert!(
            !alt_root.join("hooks").join(".gateway-owner.fence").exists(),
            "deferred alternate root must not acquire fence while previous root has backlog"
        );
        let _ = fs::remove_file(&nexus_toml_path);
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;
        let _blocking_receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data.get("turnId").and_then(|v| v.as_str())
                            == Some(blocking_turn_id.as_str())
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("blocking turn must commit cleanly to original root");

        // Hot-disable `recording.pact` without restarting daemon -> recorder stops and reports reason.
        reg.plugins.get_mut("pact-recorder").unwrap().state = PluginState::Disabled;
        write_registry(&nexus_home, &reg);
        let disabled_status = state.reconcile_daemon_pact_recorder().await;
        assert_eq!(disabled_status.state, "not_configured");
        assert_eq!(disabled_status.reason.as_deref(), Some("plugin_disabled"));
        assert!(!disabled_status.acquired);
        assert!(publisher.daemon_pact_feeder().is_none());

        // Turn emitted while disabled falls back cleanly to plain SQLite.
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "turn-while-disabled" }),
            })
            .await;
        let disabled_turn_id = latest_turn_id().await;
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;
        let disabled_receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data.get("turnId").and_then(|v| v.as_str())
                            == Some(disabled_turn_id.as_str())
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("plain SQLite fallback turn must emit turn_recorded receipt");
        assert_eq!(disabled_receipt["complete"], true);

        let disabled_owner: String = store
            .identity_conn()
            .query(
                "SELECT owner FROM chat_turn_owners WHERE session_id = ?1 AND turn_id = ?2",
                libsql::params![sid.0.as_str(), disabled_turn_id.as_str()],
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        assert_eq!(disabled_owner, "sqlite");

        // Hot re-enable + binary update without restart -> already-launched agent records to PACT via updated binary.
        let log_updated = dir.path().join("events-updated.log");
        let installed_bin = PathBuf::from(&reg.plugins["pact-recorder"].install_dir).join(bin_rel);
        write_fake_recorder_binary(&installed_bin, &log_updated);
        fs::set_permissions(&installed_bin, fs::Permissions::from_mode(0o700)).unwrap();
        let updated_sha = hex::encode(Sha256::digest(fs::read(&installed_bin).unwrap()));
        let rec = reg.plugins.get_mut("pact-recorder").unwrap();
        rec.state = PluginState::Enabled;
        rec.manifest.version = "0.2.0".to_string();
        rec.manifest.files.insert(bin_rel.to_string(), updated_sha);
        write_registry(&nexus_home, &reg);

        let reenabled_status = state.reconcile_daemon_pact_recorder().await;
        assert_eq!(reenabled_status.state, "running");
        assert!(reenabled_status.acquired);
        assert!(publisher.daemon_pact_feeder().is_some());

        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "turn-after-hot-reenable-and-update" }),
            })
            .await;
        let reenabled_turn_id = latest_turn_id().await;
        assert_ne!(reenabled_turn_id, disabled_turn_id);
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({}),
            })
            .await;

        let reenabled_receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data.get("turnId").and_then(|v| v.as_str())
                            == Some(reenabled_turn_id.as_str())
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("turn after hot re-enable and update must record into PACT");
        assert_eq!(reenabled_receipt["complete"], true);
        let reenabled_owner: (String, i64) = {
            let row = store
                .identity_conn()
                .query(
                    "SELECT owner, incomplete FROM chat_turn_owners WHERE session_id = ?1 AND turn_id = ?2",
                    libsql::params![sid.0.as_str(), reenabled_turn_id.as_str()],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .expect("reenabled turn owner row");
            (row.get(0).unwrap(), row.get(1).unwrap())
        };
        assert_eq!(reenabled_owner, ("pact".to_string(), 0));
        let updated_log_text = fs::read_to_string(&log_updated).unwrap_or_default();
        assert!(
            updated_log_text.contains("batch:"),
            "updated hook-runner binary must have committed the turn batch: {updated_log_text}"
        );
        let committed_final =
            fs::read_to_string(hooks_root.join("committed_batches.jsonl")).unwrap_or_default();
        assert!(
            committed_final.contains("turn-after-hot-reenable-and-update")
                && committed_final.contains(&reenabled_turn_id),
            "committed_batches.jsonl must contain the exact re-enabled turn {reenabled_turn_id}"
        );

        state.shutdown_daemon_pact_recorder().await;
    }
}
