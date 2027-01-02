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
            pact_records_path = root / "pact_records.jsonl"
            existing_records = {{}}
            if pact_records_path.exists():
                for rec_line in pact_records_path.read_text(encoding="utf-8").splitlines():
                    if not rec_line.strip():
                        continue
                    rec = json.loads(rec_line)
                    existing_records[rec["recordId"]] = rec["canonicalDoc"]
            staged_new = []
            conflict = False
            for ev in events:
                rec_id = f"{{ev['binding']['agentId']}}|{{ev['binding']['sessionId']}}|{{ev['invocationId']}}"
                canon_doc = json.dumps(ev["document"], sort_keys=True, separators=(",", ":"))
                if rec_id in existing_records:
                    if existing_records[rec_id] != canon_doc:
                        conflict = True
                        break
                else:
                    existing_records[rec_id] = canon_doc
                    staged_new.append({{"recordId": rec_id, "canonicalDoc": canon_doc}})
            if conflict:
                log_event(f"idempotency_conflict:{{req_id}}")
                print(json.dumps({{
                    "protocol": proto,
                    "requestId": req_id,
                    "generation": generation,
                    "error": {{"code": "idempotency_conflict"}},
                }}), flush=True)
                continue
            if staged_new:
                with open(pact_records_path, "a", encoding="utf-8") as pr:
                    for item in staged_new:
                        pr.write(json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n")
                    pr.flush()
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
        elif proto == "nexus.recording.read_auth/v1":
            print(json.dumps({{
                "protocol": proto,
                "requestId": req_id,
                "generation": generation,
                "result": {{"ok": True}},
            }}), flush=True)
            if (root / ".block-stdin-reader").exists():
                time.sleep(60)
                sys.exit(0)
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
        seed_harness_session(store, aid, sid, name, "claude").await;
    }

    async fn seed_harness_session(store: &Store, aid: &str, sid: &SessionId, name: &str, harness: &str) {
        let _ = Agents::new(store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some(harness.into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await;
        Sessions::new(store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some(name.into()),
                agent: Some(harness.into()),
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
                harness: harness.into(),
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
    async fn resumed_native_tool_keeps_prompt_and_answer_after_recorder_reopen() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        make_private_dir(&home);
        let fake = dir.path().join("nexus-pact-recorder");
        write_fake_recorder_binary(&fake, &dir.path().join("events.log"));
        let cfg = resolve_pact_writer_config_with_explicit_binary(&home, Some(fake), None)
            .unwrap()
            .unwrap();
        let db = DaemonStore::open_with_transport(
            &home.join("nexus.db").to_string_lossy(),
            &home.join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = Arc::new(db.compatibility_store());
        use nexus_contracts::AgentUpdateKind as Kind;
        let records = cfg.hooks_root.join("pact_records.jsonl");
        for round in 0..10 {
            let program = if round % 2 == 0 { "claude" } else { "codex" };
            let sid = SessionId(format!("s_resume_{round}"));
            seed_harness_session(&store, &format!("a_resume_{round}"), &sid, &format!("sample{round}"), program).await;
            let tool = format!("call_{round}");
            for part in 0..2 {
                let feeder = PactRecorderFeeder::start_with_sinks(cfg.clone(), Some(store.clone()), None).await.unwrap();
                let gw = GatewayStreamPublisher::new(64);
                gw.attach_daemon_pact_recorder(feeder.clone());
                let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(gw);
                let mut events = if part == 0 {
                    vec![
                        (Kind::UserInput, json!({"text":"work","clientMessageId":format!("open_{round}")})),
                        (Kind::Text, json!({"text":"before"})),
                        (Kind::ToolCall, json!({"id":tool,"status":"in_progress","name":"read"})),
                    ]
                } else {
                    vec![
                        (Kind::ToolCall, json!({"id":tool,"status":"completed","result":"result"})),
                        (Kind::Text, json!({"text":"after"})),
                        (Kind::UserInput, json!({"text":"steer","clientMessageId":format!("steer_{round}")})),
                        (Kind::Text, json!({"text":"answer"})),
                        (Kind::TurnEnd, json!({})),
                    ]
                };
                for (kind, data) in &mut events {
                    if program == "codex" {
                        data["producerTurnId"] = json!(format!("producer_{round}"));
                    } else if part == 1 && matches!(kind, Kind::ToolCall | Kind::Text) {
                        data["incompleteContinuation"] = json!(true);
                    }
                    sink.emit(WsEvent::AgentUpdate {
                        session_id: sid.clone(), kind: *kind, data: data.clone(),
                    }).await;
                }
                tokio::time::timeout(Duration::from_secs(15), async {
                    while feeder.spool().tracked_bytes() != 0 {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }).await.unwrap();
                drop(sink);
                feeder.shutdown().await;
            }
            let docs = fs::read_to_string(&records).unwrap().lines().filter_map(|line| {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                (row["recordId"].as_str()?.split('|').nth(1)? == sid.0.as_str())
                    .then(|| serde_json::from_str::<serde_json::Value>(row["canonicalDoc"].as_str().unwrap()).unwrap())
            }).collect::<Vec<_>>();
            assert_eq!(docs.len(), 8, "{program} round {round}");
            for (index, doc) in docs.iter().enumerate() {
                assert_eq!(doc["data"]["turnId"], docs[0]["data"]["turnId"]);
                assert_eq!(doc["data"]["pieceSeq"], index + 1);
                assert_ne!(doc["data"]["incompleteContinuation"], true);
            }
            assert_eq!(docs[5]["data"]["clientMessageId"], format!("steer_{round}"));
            assert_eq!(docs[6]["data"]["text"], "answer");
            assert_eq!(docs[7]["data"]["pieceCount"], 8);
        }
    }

    #[tokio::test]
    async fn native_open_turn_without_proxy_exchange_streams_before_restart() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        make_private_dir(&home);
        let fake = dir.path().join("nexus-pact-recorder");
        write_fake_recorder_binary(&fake, &dir.path().join("events.log"));
        let cfg = resolve_pact_writer_config_with_explicit_binary(&home, Some(fake), None)
            .unwrap()
            .unwrap();
        let db = DaemonStore::open_with_transport(
            &home.join("nexus.db").to_string_lossy(),
            &home.join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = Arc::new(db.compatibility_store());
        let programs = ["claude", "codex", "agy", "opencode"];
        for program in programs {
            let sid = SessionId(format!("s_direct_{program}"));
            seed_harness_session(
                &store,
                &format!("a_direct_{program}"),
                &sid,
                program,
                program,
            )
            .await;
        }
        let feeder = PactRecorderFeeder::start_with_sinks(cfg.clone(), Some(store.clone()), None)
            .await
            .unwrap();
        let gw = GatewayStreamPublisher::new(64);
        gw.attach_daemon_pact_recorder(feeder.clone());
        let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(gw);
        let records = cfg.hooks_root.join("pact_records.jsonl");
        let mut expected = Vec::new();
        for program in programs {
            let sid = SessionId(format!("s_direct_{program}"));
            let count = if program == "opencode" { 650 } else { 3 };
            for index in 0..count {
                let (kind, data) = if matches!(index, 0 | 321 | 548) {
                    (
                        AgentUpdateKind::UserInput,
                        json!({
                            "clientMessageId":format!("input-{program}-{index}"),
                            "text":format!("prompt-{program}-{index}")
                        }),
                    )
                } else {
                    let pad = if count > 3 { 27000 } else { 1 };
                    (
                        AgentUpdateKind::Text,
                        json!({"text":format!("{program}-{index}-{}", "x".repeat(pad))}),
                    )
                };
                expected.push((sid.0.clone(), index + 1, data.clone()));
                sink.emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(),
                    kind,
                    data,
                })
                .await;
            }
        }
        // No TurnEnd and no HTTP. The recorder must receive the open turn now.
        tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                if fs::metadata(&records).is_ok_and(|m| m.len() > 16 * 1024 * 1024)
                    && feeder.spool().tracked_bytes() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("open native pieces did not reach the recorder");
        assert_eq!(feeder.spool().open_turn_count(), 4);
        assert!(!home
            .join("runtime/proxy-backup-spool/s_direct_opencode.jsonl")
            .exists());
        // Lose the final receipt after the durable write. The restarted feeder
        // must retry the same identity without requiring a native TurnEnd.
        let lost_ack = cfg.hooks_root.join(".drop-ack-always");
        fs::write(&lost_ack, "1").unwrap();
        let sid = SessionId("s_direct_opencode".into());
        let data = json!({"text":"last before restart"});
        expected.push((sid.0.clone(), 651, data.clone()));
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid,
            kind: AgentUpdateKind::Text,
            data,
        })
        .await;
        tokio::time::timeout(Duration::from_secs(20), async {
            while !fs::read_to_string(dir.path().join("events.log"))
                .unwrap_or_default()
                .contains("dropped_ack:")
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        drop(sink);
        feeder.shutdown().await;
        assert!(feeder.spool().tracked_bytes() > 0);
        drop(feeder);
        fs::remove_file(lost_ack).unwrap();
        let restarted = PactRecorderFeeder::start_with_sinks(cfg.clone(), Some(store), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while restarted.spool().tracked_bytes() != 0 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        restarted.shutdown().await;
        let saved = fs::read_to_string(records).unwrap();
        assert_eq!(saved.lines().count(), expected.len());
        let mut turns = std::collections::HashMap::new();
        for line in saved.lines() {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            let doc: serde_json::Value =
                serde_json::from_str(row["canonicalDoc"].as_str().unwrap()).unwrap();
            let got = &doc["data"];
            let sid = row["recordId"].as_str().unwrap().split('|').nth(1).unwrap();
            let (turn, seq) = turns
                .entry(sid.to_string())
                .or_insert_with(|| (got["turnId"].clone(), 0));
            *seq += 1;
            assert!(turn.is_string());
            assert_eq!(*turn, got["turnId"]);
            assert_eq!(got["pieceSeq"], *seq);
            let (_, _, data) = expected
                .iter()
                .find(|(session, index, _)| session == sid && *index == *seq)
                .unwrap();
            if data["clientMessageId"].is_string() {
                assert_eq!(got["clientMessageId"], data["clientMessageId"]);
            }
            assert!(got["text"] == data["text"], "text mismatch at {sid} {seq}");
        }
    }

    #[tokio::test]
    async fn routed_without_exchanges_keeps_both_answers_once_after_restart() {
        use nexus::daemon::services::ws_sink::WsSink;
        use nexus_contracts::{EventSink, WsEvent};
        use nexus_store::DaemonStore;

        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("nexus-home");
        make_private_dir(&home);
        let fake = dir.path().join("nexus-pact-recorder");
        write_fake_recorder_binary(&fake, &dir.path().join("events.log"));
        let cfg = resolve_pact_writer_config_with_explicit_binary(&home, Some(fake), None)
            .unwrap()
            .unwrap();
        let sid = SessionId("s_route_unused".into());
        let aid = "a_route_unused";
        let identity = home.join("nexus.db");
        let transport = home.join("transport.db");
        let routes = home.join("runtime/claude-proxy-routes");
        make_private_dir(&routes);
        // A provisioned route with no request witness. No exchange is ever fed.
        let route = routes.join(format!("{}.json", nexus_common::sha256_hex(sid.0.as_bytes())));
        fs::write(
            &route,
            json!({
                "sessionId":sid.0,"agentId":aid,"runtimeId":sid.0,"instanceId":"instance",
                "bindingId":"binding","incarnation":1,"launchGeneration":1,
                "routeToken":uuid::Uuid::new_v4().simple().to_string(),
                "nativeInstanceDigest":"standin","coreEpoch":1,"ownershipRevision":1,
                "firstRequestWitnessId":null,"baseUrl":"http://127.0.0.1:1"
            })
            .to_string(),
        )
        .unwrap();
        let prompts = ["early", "followup"];
        {
            let db = DaemonStore::open_with_transport(
                &identity.to_string_lossy(),
                &transport.to_string_lossy(),
            )
            .await
            .unwrap();
            let store = Arc::new(db.compatibility_store());
            seed_agent_session(&store, aid, &sid, "route-unused").await;
            assert!(
                nexus::daemon::proxy_control::claude_route::has_persisted_claude_proxy_route(
                    &home.to_string_lossy(),
                    &sid.0
                )
            );
            let hub = Arc::new(CoreEventHub::new());
            let (sub, _) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
                ..Default::default()
            });
            let feeder = PactRecorderFeeder::start_with_sinks(
                cfg.clone(),
                Some(store.clone()),
                Some(hub.clone()),
            )
            .await
            .unwrap();
            let gw = GatewayStreamPublisher::new(64);
            gw.attach_core_events(hub.clone());
            gw.attach_daemon_pact_recorder(feeder.clone());
            let sink = WsSink::new(64, Some(store.clone())).with_gateway_stream(gw);
            sink.attach_core_events(hub.clone());
            for prompt in prompts {
                for (kind, data) in [
                    (
                        AgentUpdateKind::UserInput,
                        json!({"text":prompt,"clientMessageId":format!("msg_{prompt}")}),
                    ),
                    (
                        AgentUpdateKind::Text,
                        json!({"text":format!("standin-ack:{prompt}")}),
                    ),
                    (AgentUpdateKind::TurnEnd, json!({"ok":true})),
                ] {
                    sink.emit(WsEvent::AgentUpdate {
                        session_id: sid.clone(),
                        kind,
                        data,
                    })
                    .await;
                }
                let receipt = tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                            if frame.data["pieceKind"] == "turn_recorded" {
                                break frame.data;
                            }
                        }
                    }
                })
                .await
                .expect("missing durable answer");
                assert_eq!(receipt["complete"], true);
                assert_eq!(receipt["recordedPieces"], 3);
            }
            // Receipt delivery and private-file pruning use separate queues.
            tokio::time::timeout(Duration::from_secs(5), async {
                while home.join("runtime/proxy-backup-spool/s_route_unused.jsonl").exists() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            }).await.expect("both acknowledged turns should be pruned");
            // Neither an unnumbered lifecycle event nor an interrupted helper has
            // enough evidence for automatic recovery. Keep both and report counts.
            let (notice, _) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
                ..Default::default()
            });
            // Simulate unresolved rows from a previous daemon, independently
            // of the current session's routing and native recording decisions.
            let backup_dir = home.join("runtime/proxy-backup-spool");
            fs::create_dir_all(&backup_dir).unwrap();
            let backup = backup_dir.join("s_route_unused.jsonl");
            let body = format!("{}\n{}\n{}\n", json!({"version":1}),
                json!({"sessionId":sid.0,"helperId":"","kind":"Compaction","data":{"phase":"started"}}),
                json!({"sessionId":sid.0,"helperId":"helper","turnId":"open","kind":"Text","data":{"text":"interrupted"}}));
            fs::write(&backup, body).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&backup, fs::Permissions::from_mode(0o600)).unwrap();
            }
            sink.emit(WsEvent::AgentStatus {
                session_id: sid.clone(),
                presence: nexus_contracts::Presence::Offline,
                paused: false,
            })
            .await;
            let warning = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let SubscriberDelivery::Frame { frame, .. } = notice.next().await {
                        if frame.data["reason"] == "proxy_backup_pending" {
                            break frame.data;
                        }
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(warning["agentId"], aid);
            assert_eq!(warning["turnCount"], 1);
            assert_eq!(warning["unassignedPieces"], 1);
            feeder.shutdown().await;
        }
        let db =
            DaemonStore::open_with_transport(&identity.to_string_lossy(), &transport.to_string_lossy())
                .await
                .unwrap();
        let store = Arc::new(db.compatibility_store());
        let restarted = PactRecorderFeeder::start_with_sinks(cfg.clone(), Some(store.clone()), None)
            .await
            .unwrap();
        restarted.shutdown().await;
        let docs = fs::read_to_string(cfg.hooks_root.join("pact_records.jsonl"))
            .unwrap()
            .lines()
            .map(|line| {
                let record: serde_json::Value = serde_json::from_str(line).unwrap();
                serde_json::from_str::<serde_json::Value>(record["canonicalDoc"].as_str().unwrap())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(docs.len(), 6);
        for prompt in prompts {
            let cid = format!("msg_{prompt}");
            let mut rows=store.identity_conn().query("SELECT turn_id FROM chat_turn_owners WHERE session_id=? AND helper_id='' AND client=? AND owner='pact' AND finished IS NOT NULL AND incomplete=0",libsql::params![sid.0.as_str(),cid]).await.unwrap();
            let turn = rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap();
            assert!(rows.next().await.unwrap().is_none());
            let events = docs
                .iter()
                .filter(|doc| doc["data"]["turnId"] == turn)
                .collect::<Vec<_>>();
            assert_eq!(events.len(), 3);
            assert_eq!(events[0]["data"]["text"], prompt);
            assert_eq!(events[1]["data"]["text"], format!("standin-ack:{prompt}"));
            assert_eq!(events[1]["data"]["recordingSource"], "reported");
            assert_eq!(events[2]["kind"], "turn_end");
        }
        let backup =
            fs::read_to_string(home.join("runtime/proxy-backup-spool/s_route_unused.jsonl")).unwrap();
        assert!(backup.contains("interrupted") && backup.contains("Compaction"));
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
            let SubscriberDelivery::Frame { frame, .. } = tokio::time::timeout(
                Duration::from_secs(2), notice_sub.next(),
            ).await.unwrap() else { panic!("missing session recording notice") };
            assert_eq!(frame.data["sessionId"], sid.0);
            assert_eq!(frame.data["reason"], "native_recording_write_failed");
            assert_eq!(frame.data["severity"], "error");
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
            let SubscriberDelivery::Frame { frame, .. } = tokio::time::timeout(
                Duration::from_secs(2), notice_sub.next(),
            ).await.unwrap() else { panic!("missing session recording notice") };
            assert_eq!(frame.data["sessionId"], sid.0);
            assert_eq!(frame.data["reason"], "native_recording_write_failed");
            assert_eq!(frame.data["severity"], "error");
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
            owner_notice: Default::default(),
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
        let hooks_root = nexus_home.join("recordings/hooks");
        let committed_first =
            fs::read_to_string(hooks_root.join("committed_batches.jsonl")).unwrap_or_default();
        assert!(
            committed_first.contains("first-turn-fresh-home")
                && committed_first.contains(&first_turn_id),
            "committed_batches.jsonl must contain exact first turn {first_turn_id}"
        );

        // Disabling, updating, or changing the recording folder while Nexus is already running
        // must NEVER detach or replace the active recorder; instead it keeps the running recorder
        // attached, reports `restart_required`, and continues recording turns cleanly into PACT.
        let mut reg = load_registry(&nexus_home).unwrap();
        reg.plugins.get_mut("pact-recorder").unwrap().state = PluginState::Disabled;
        write_registry(&nexus_home, &reg);
        let disabled_while_running = state.reconcile_daemon_pact_recorder().await;
        assert_eq!(disabled_while_running.state, "running");
        assert!(disabled_while_running.acquired);
        assert_eq!(
            disabled_while_running.reason.as_deref(),
            Some("restart_required")
        );
        assert!(
            disabled_while_running
                .message
                .as_deref()
                .is_some_and(|m| m.contains("next Nexus restart")),
            "must report clearly that change takes effect on next restart: {disabled_while_running:?}"
        );
        assert!(
            publisher.daemon_pact_feeder().is_some(),
            "running recorder must remain attached until next restart"
        );

        // Changing [recording].root while running also keeps the active recorder on its original
        // root and reports `restart_required` without touching the new folder.
        let alt_root = dir.path().join("alt-recordings");
        make_private_dir(&alt_root);
        let nexus_toml_path = nexus_home.join("nexus.toml");
        fs::write(
            &nexus_toml_path,
            format!("[recording]\nroot = \"{}\"\n", alt_root.display()),
        )
        .unwrap();
        let root_changed_status = state.reconcile_daemon_pact_recorder().await;
        assert_eq!(root_changed_status.state, "running");
        assert_eq!(
            root_changed_status.reason.as_deref(),
            Some("restart_required")
        );
        assert_eq!(
            root_changed_status.root.as_deref(),
            Some(nexus_home.join("recordings").to_string_lossy().as_ref())
        );
        assert!(
            !alt_root.join("hooks").join(".gateway-owner.fence").exists(),
            "new recording folder must not acquire fence until next Nexus restart"
        );

        // A follow-up turn emitted while changes are pending restart continues recording cleanly
        // into the active PACT recorder with zero loss.
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "turn-after-pending-restart-change" }),
            })
            .await;
        let second_turn_id = latest_turn_id().await;
        assert_ne!(second_turn_id, first_turn_id);
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: json!({ "text": "answer-after-pending-restart-change" }),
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

        let second_receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                    if frame.data.get("pieceKind").and_then(|v| v.as_str()) == Some("turn_recorded")
                        && frame.data.get("turnId").and_then(|v| v.as_str())
                            == Some(second_turn_id.as_str())
                    {
                        return frame.data;
                    }
                }
            }
        })
        .await
        .expect("follow-up turn while restart-required must still commit cleanly into PACT");
        assert_eq!(second_receipt["complete"], true);
        let second_owner: (String, i64) = {
            let row = store
                .identity_conn()
                .query(
                    "SELECT owner, incomplete FROM chat_turn_owners WHERE session_id = ?1 AND turn_id = ?2",
                    libsql::params![sid.0.as_str(), second_turn_id.as_str()],
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .expect("second turn owner row");
            (row.get(0).unwrap(), row.get(1).unwrap())
        };
        assert_eq!(second_owner, ("pact".to_string(), 0));
        let committed_final =
            fs::read_to_string(hooks_root.join("committed_batches.jsonl")).unwrap_or_default();
        assert!(
            committed_final.contains("answer-after-pending-restart-change")
                && committed_final.contains(&second_turn_id),
            "committed_batches.jsonl must contain exact follow-up turn {second_turn_id}"
        );

        state.shutdown_daemon_pact_recorder().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn proxy_feed_claude_gzip_multi_exchange_turn_commits_to_pact_and_acks_after_commit() {
        use base64::engine::general_purpose::STANDARD as BASE64;
        use base64::Engine as _;
        use nexus::daemon::proxy_control::recorder_feed::{
            load_recorder_feed_cursor, spawn_proxy_recorder_feed_client,
            AdapterRegistryExchangeHandler, ProxyRecorderFeedClientConfig, RecorderFeedEndpoint,
            RECORDER_FEED_ENDPOINT_FILENAME,
        };
        use nexus_harness_core::wire::prompt_text_sha256;
        use nexus_store::DaemonStore;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_util::sync::CancellationToken;

        // Minimal RFC 1952 gzip encoder using deflate stored blocks (0 compression) so the test
        // exercises real `flate2::MultiGzDecoder` without adding extra test-crate dependencies.
        fn gzip_stored(data: &[u8]) -> Vec<u8> {
            let mut crc: u32 = 0xffff_ffff;
            for &b in data {
                crc ^= u32::from(b);
                for _ in 0..8 {
                    let mask = (crc & 1).wrapping_neg();
                    crc = (crc >> 1) ^ (0xedb8_8320 & mask);
                }
            }
            crc = !crc;
            let mut out = Vec::with_capacity(data.len() + 32);
            // Gzip header (ID1, ID2, CM=8, FLG=0, MTIME=0, XFL=0, OS=255)
            out.extend_from_slice(&[0x1f, 0x8b, 0x08, 0x00, 0, 0, 0, 0, 0x00, 0xff]);
            let mut pos = 0usize;
            loop {
                let remaining = data.len().saturating_sub(pos);
                let chunk_len = remaining.min(65_535);
                let is_last = pos + chunk_len >= data.len();
                out.push(if is_last { 0x01 } else { 0x00 });
                let len16 = chunk_len as u16;
                out.extend_from_slice(&len16.to_le_bytes());
                out.extend_from_slice(&(!len16).to_le_bytes());
                out.extend_from_slice(&data[pos..pos + chunk_len]);
                pos += chunk_len;
                if is_last {
                    break;
                }
            }
            out.extend_from_slice(&crc.to_le_bytes());
            out.extend_from_slice(&(data.len() as u32).to_le_bytes());
            out
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        let runtime_dir = nexus_home.join("runtime");
        make_private_dir(&nexus_home);
        make_private_dir(&runtime_dir);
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
        let sid = SessionId("s_proxy_claude_join".to_string());
        let aid = "a_proxy_claude_join";
        seed_agent_session(&store, aid, &sid, "proxy-claude-join").await;

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let feeder = PactRecorderFeeder::start_with_sinks(
            cfg.clone(),
            Some(store.clone()),
            Some(hub.clone()),
        )
        .await
        .expect("start feeder");

        let sock_path = runtime_dir.join("proxy-recorder-feed.sock");
        let token_path = runtime_dir.join("recorder-feed.token");
        let expected_token = "fedcba9876543210fedcba9876543210";
        fs::write(&token_path, expected_token).unwrap();
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();
        let endpoint = RecorderFeedEndpoint {
            version: 1,
            transport: "unix".into(),
            address: sock_path.to_string_lossy().into_owned(),
            token_path: token_path.to_string_lossy().into_owned(),
        };
        fs::write(
            runtime_dir.join(RECORDER_FEED_ENDPOINT_FILENAME),
            serde_json::to_vec(&endpoint).unwrap(),
        )
        .unwrap();

        let prompt_text = "Check Cargo.toml and report crate name.";
        let prompt_hash = prompt_text_sha256(prompt_text);

        let req1 = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "system": "You are Claude Code.",
            "max_tokens": 4096,
            "stream": true,
            "tools": [
                { "name": "Bash", "input_schema": {} },
                { "name": "Edit", "input_schema": {} }
            ],
            "messages": [
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "<system-reminder>cwd=/workspace</system-reminder>" },
                        { "type": "text", "text": prompt_text }
                    ]
                }
            ]
        }))
        .unwrap();
        let sse1 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_j1\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":200}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Reading manifest.\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_join_1\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\\\"cat Cargo.toml\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":30}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        let sse1_gz = gzip_stored(sse1.as_bytes());

        let probe_req = serde_json::to_vec(&json!({
            "model": "claude-haiku-4-5",
            "max_tokens": 1,
            "stream": false,
            "tools": [],
            "messages": [{ "role": "user", "content": "quota" }]
        }))
        .unwrap();
        let probe_resp = br#"{"type":"message","id":"msg_probe","role":"assistant","model":"claude-haiku-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}"#;

        let req2 = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "system": "You are Claude Code.",
            "max_tokens": 4096,
            "stream": true,
            "tools": [
                { "name": "Bash", "input_schema": {} },
                { "name": "Edit", "input_schema": {} }
            ],
            "messages": [
                { "role": "user", "content": prompt_text },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_join_1", "name": "Bash", "input": { "command": "cat Cargo.toml" } }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "toolu_join_1", "content": "name = \"egregore-nexus\"" }] }
            ]
        }))
        .unwrap();
        let sse2 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_j2\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":300}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Crate is egregore-nexus.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":10}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        let sse2_gz = gzip_stored(sse2.as_bytes());

        let frames = vec![
            // Exchange 1 (Claude tool_use, gzip SSE, promptRefs matched)
            json!({
                "spoolSeq": 1, "kind": "request_start", "exchangeId": "ex-join-1", "bindingId": "b-1",
                "binding": { "agentId": aid, "sessionId": sid.0, "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "beta=true",
                "headers": [["content-type", "application/json"]],
                "step": { "stepNumber": 11 },
                "promptRefs": [{ "clientMessageId": "cm_proxy_join_1", "textSha256": prompt_hash }],
                "ts": 1_798_610_000_000i64
            }),
            json!({ "spoolSeq": 2, "kind": "request_piece", "exchangeId": "ex-join-1", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&req1), "ts": 1_798_610_000_001i64 }),
            json!({ "spoolSeq": 3, "kind": "response_head", "exchangeId": "ex-join-1", "bindingId": "b-1", "attempt": 1, "status": 200, "headers": [["content-type", "text/event-stream"], ["content-encoding", "gzip"]], "ts": 1_798_610_000_002i64 }),
            json!({ "spoolSeq": 4, "kind": "response_piece", "exchangeId": "ex-join-1", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&sse1_gz), "ts": 1_798_610_000_003i64 }),
            json!({ "spoolSeq": 5, "kind": "exchange_end", "exchangeId": "ex-join-1", "bindingId": "b-1", "attempt": 1, "ok": true, "status": 200, "ts": 1_798_610_000_004i64 }),
            // Interleaved quota check (recorded separately as harness:check without disrupting active turn)
            json!({
                "spoolSeq": 6, "kind": "request_start", "exchangeId": "ex-join-probe", "bindingId": "b-1",
                "binding": { "agentId": aid, "sessionId": sid.0, "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]], "ts": 1_798_610_000_100i64
            }),
            json!({ "spoolSeq": 7, "kind": "request_piece", "exchangeId": "ex-join-probe", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&probe_req), "ts": 1_798_610_000_101i64 }),
            json!({ "spoolSeq": 8, "kind": "response_head", "exchangeId": "ex-join-probe", "bindingId": "b-1", "attempt": 1, "status": 200, "headers": [["content-type", "application/json"]], "ts": 1_798_610_000_102i64 }),
            json!({ "spoolSeq": 9, "kind": "response_piece", "exchangeId": "ex-join-probe", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(probe_resp), "ts": 1_798_610_000_103i64 }),
            json!({ "spoolSeq": 10, "kind": "exchange_end", "exchangeId": "ex-join-probe", "bindingId": "b-1", "attempt": 1, "ok": true, "status": 200, "ts": 1_798_610_000_104i64 }),
            // Exchange 2 (Claude tool_result continuation -> end_turn, gzip SSE)
            json!({
                "spoolSeq": 11, "kind": "request_start", "exchangeId": "ex-join-2", "bindingId": "b-1",
                "binding": { "agentId": aid, "sessionId": sid.0, "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "beta=true",
                "headers": [["content-type", "application/json"]],
                "step": { "stepNumber": 12 },
                "ts": 1_798_610_001_000i64
            }),
            json!({ "spoolSeq": 12, "kind": "request_piece", "exchangeId": "ex-join-2", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&req2), "ts": 1_798_610_001_001i64 }),
            json!({ "spoolSeq": 13, "kind": "response_head", "exchangeId": "ex-join-2", "bindingId": "b-1", "attempt": 1, "status": 200, "headers": [["content-type", "text/event-stream"], ["content-encoding", "gzip"]], "ts": 1_798_610_001_002i64 }),
            json!({ "spoolSeq": 14, "kind": "response_piece", "exchangeId": "ex-join-2", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&sse2_gz), "ts": 1_798_610_001_003i64 }),
            json!({ "spoolSeq": 15, "kind": "exchange_end", "exchangeId": "ex-join-2", "bindingId": "b-1", "attempt": 1, "ok": true, "status": 200, "ts": 1_798_610_001_004i64 }),
        ];

        let listener = tokio::net::UnixListener::bind(&sock_path).expect("bind unix socket");
        let max_ack = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let max_ack_srv = max_ack.clone();
        let release_exchange2 = Arc::new(tokio::sync::Notify::new());
        let release_exchange2_srv = release_exchange2.clone();
        let server_task = tokio::spawn(async move {
            // Connection 1: stream Exchange 1 + interleaved probe (spoolSeq 1..=10) until ack=10.
            let Ok((stream1, _)) = listener.accept().await else {
                return;
            };
            let (mut r1, mut w1) = tokio::io::split(stream1);
            let len1 = r1.read_u32().await.unwrap() as usize;
            let mut hs1 = vec![0u8; len1];
            r1.read_exact(&mut hs1).await.unwrap();
            let hs1_val: serde_json::Value = serde_json::from_slice(&hs1).unwrap();
            assert_eq!(hs1_val["token"], expected_token);
            assert_eq!(hs1_val["afterSeq"], 0);

            let ready1 = json!({
                "version": 1, "ok": true, "instanceId": "proxy-join-1",
                "oldestAvailableSeq": 1, "lastAckedSeq": 0
            })
            .to_string();
            w1.write_all(&(ready1.len() as u32).to_be_bytes()).await.unwrap();
            w1.write_all(ready1.as_bytes()).await.unwrap();
            for f in &frames[..10] {
                let bytes = f.to_string().into_bytes();
                w1.write_all(&(bytes.len() as u32).to_be_bytes()).await.unwrap();
                w1.write_all(&bytes).await.unwrap();
            }
            w1.flush().await.unwrap();
            while let Ok(Ok(ack_len)) =
                tokio::time::timeout(Duration::from_secs(10), r1.read_u32()).await
            {
                let mut buf = vec![0u8; ack_len as usize];
                if r1.read_exact(&mut buf).await.is_err() {
                    break;
                }
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                    if let Some(seq) = v["ack"].as_u64() {
                        max_ack_srv.fetch_max(seq, std::sync::atomic::Ordering::AcqRel);
                        if seq >= 10 {
                            break;
                        }
                    }
                }
            }
            // Keep Connection 1 open until the test cancels `client_task1` and restarts BOTH the
            // Core handler AND child hook-runner mid-turn; dropping `(r1, w1)` early lets
            // `client_task1` queue a dead reconnect on `listener` before `client_task2` connects.
            release_exchange2_srv.notified().await;
            drop((r1, w1));
            let Ok((stream2, _)) = listener.accept().await else {
                return;
            };
            let (mut r2, mut w2) = tokio::io::split(stream2);
            let len2 = r2.read_u32().await.unwrap() as usize;
            let mut hs2 = vec![0u8; len2];
            r2.read_exact(&mut hs2).await.unwrap();
            let hs2_val: serde_json::Value = serde_json::from_slice(&hs2).unwrap();
            assert_eq!(hs2_val["token"], expected_token);
            assert_eq!(hs2_val["afterSeq"], 10);

            let ready2 = json!({
                "version": 1, "ok": true, "instanceId": "proxy-join-1",
                "oldestAvailableSeq": 1, "lastAckedSeq": 10
            })
            .to_string();
            w2.write_all(&(ready2.len() as u32).to_be_bytes()).await.unwrap();
            w2.write_all(ready2.as_bytes()).await.unwrap();
            for f in &frames[10..] {
                let bytes = f.to_string().into_bytes();
                w2.write_all(&(bytes.len() as u32).to_be_bytes()).await.unwrap();
                w2.write_all(&bytes).await.unwrap();
            }
            w2.flush().await.unwrap();
            while let Ok(Ok(ack_len)) =
                tokio::time::timeout(Duration::from_secs(10), r2.read_u32()).await
            {
                let mut buf = vec![0u8; ack_len as usize];
                if r2.read_exact(&mut buf).await.is_err() {
                    break;
                }
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                    if let Some(seq) = v["ack"].as_u64() {
                        max_ack_srv.fetch_max(seq, std::sync::atomic::Ordering::AcqRel);
                        if seq >= 15 {
                            // Keep Connection 2 open until the client shuts down so `feed_ready`
                            // stays `true` while the test verifies native-hook suppression!
                            let _ = tokio::time::timeout(Duration::from_secs(5), r2.read_u32()).await;
                            break;
                        }
                    }
                }
            }
        });

        let shutdown1 = CancellationToken::new();
        let feed_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler1 = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        let client_task1 = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            native_sink: nexus::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler: handler1,
            core_events: Some(hub.clone()),
            feed_ready: Arc::clone(&feed_ready),
            shutdown: shutdown1.clone(),
        });

        // Wait for Exchange 1 (3 pieces) to commit and proxy ack to reach seq 10.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let committed: usize = read_committed_batches(&cfg.hooks_root)
                    .iter()
                    .map(|b| b["events"].as_array().map_or(0, Vec::len))
                    .sum();
                if committed >= 3 && max_ack.load(std::sync::atomic::Ordering::Acquire) >= 10 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("Exchange 1 must commit 3 pieces and ack seq 10 before mid-turn kill");

        // Simulate FULL Core restart + child recorder kill mid-turn AFTER ack=10:
        // drop the entire feed client & handler AND shut down hook-runner, then construct a
        // brand-new persistent AdapterRegistryExchangeHandler::open(&nexus_home, ...) and reconnect!
        shutdown1.cancel();
        let _ = client_task1.await;
        assert!(
            !feed_ready.load(std::sync::atomic::Ordering::Acquire),
            "feed_ready must reset to false on client shutdown"
        );
        if let Some(sup) = feeder.supervisor() {
            sup.shutdown().await;
        }
        release_exchange2.notify_one();

        let shutdown = CancellationToken::new();
        let handler2 = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        let client_task = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            native_sink: nexus::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler: handler2,
            core_events: Some(hub.clone()),
            feed_ready: Arc::clone(&feed_ready),
            shutdown: shutdown.clone(),
        });

        // Wait for the certifying `turn_recorded` receipt after recorder respawn & replay!
        let receipt = tokio::time::timeout(Duration::from_secs(10), async {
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
        .expect("stitched multi-exchange Claude turn from proxy feed must emit turn_recorded");

        assert_eq!(receipt["complete"], true);
        assert_eq!(receipt["expectedPieces"], 6);
        assert_eq!(receipt["recordedPieces"], 6);
        assert_eq!(receipt["clientMessageId"], "cm_proxy_join_1");
        let recorded_turn_id = receipt["turnId"].as_str().expect("turnId").to_string();

        // Proxy MUST have received ack=15 after durable spool commit.
        tokio::time::timeout(Duration::from_secs(5), async {
            while max_ack.load(std::sync::atomic::Ordering::Acquire) < 15 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("proxy must receive ack=15 after durable spool commit");
        assert_eq!(load_recorder_feed_cursor(&nexus_home).acked_seq, 15);

        // Secondary "reported" hook attempting to write the same turnId must be rejected cleanly
        // so the turn is NEVER written twice.
        let before_events: Vec<serde_json::Value> = read_committed_batches(&cfg.hooks_root)
            .into_iter()
            .flat_map(|b| b["events"].as_array().cloned().unwrap_or_default())
            .collect();
        let turn_events: Vec<&serde_json::Value> = before_events
            .iter()
            .filter(|ev| ev["document"]["data"]["turnId"].as_str() == Some(recorded_turn_id.as_str()))
            .collect();
        let probe_events: Vec<&serde_json::Value> = before_events
            .iter()
            .filter(|ev| ev["document"]["data"]["exchangeId"].as_str() == Some("ex-join-probe"))
            .collect();
        assert_eq!(turn_events.len(), 6, "exact 6 pieces committed for stitched Claude turn");
        assert_eq!(probe_events.len(), 2, "quota check emits 2 auxiliary pieces");
        for ev in &probe_events {
            assert_eq!(ev["document"]["data"]["turnOrigin"], "harness:check");
            assert!(ev["document"]["data"].get("turnId").is_none());
        }
        assert_eq!(before_events.len(), 8);

        // Verify `chat_turn_owners` settled cleanly (`owner='pact', incomplete=0`) via the proxy
        // "seen" path, AND emitting a competing native hook turn via `WsSink` on this
        // `ProxySlot::Generic` adapted session neither double-writes PACT nor leaves a dangling
        // `chat_turn_owners` row.
        let mut owner_rows = store
            .identity_conn()
            .query(
                "SELECT turn_id, owner, incomplete FROM chat_turn_owners WHERE session_id = ?1",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap();
        let owner_row = owner_rows.next().await.unwrap().expect("proxy seen owner row");
        assert_eq!(owner_row.get::<String>(0).unwrap(), recorded_turn_id);
        assert_eq!(owner_row.get::<String>(1).unwrap(), "pact");
        assert_eq!(owner_row.get::<i64>(2).unwrap(), 0);
        assert!(owner_rows.next().await.unwrap().is_none());

        let gw = nexus::daemon::gateway_stream_socket::GatewayStreamPublisher::new(64);
        gw.attach_core_events(hub.clone());
        gw.attach_daemon_pact_recorder(feeder.clone());
        use nexus_contracts::EventSink as _;
        let sink = nexus::daemon::services::ws_sink::WsSink::new(64, Some(store.clone()))
            .with_gateway_stream(gw);
        sink.attach_core_events(hub.clone());
        sink.emit(nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "native hook echo of same turn", "clientMessageId": "cm_proxy_join_1" }),
        })
        .await;
        sink.emit(nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "native hook reply echo" }),
        })
        .await;
        sink.emit(nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        })
        .await;

        // Tool identity alone correlates this echo even without a prompt ID.
        sink.emit(nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::ToolCall,
            data: json!({"toolCallId":"toolu_join_1","status":"completed"}),
        }).await;

        feeder
            .observe(
                &store,
                &sid,
                AgentUpdateKind::Text,
                &json!({ "turnId": recorded_turn_id, "pieceSeq": 1, "text": "duplicate reported" }),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        let after_events: usize = read_committed_batches(&cfg.hooks_root)
            .iter()
            .map(|b| b["events"].as_array().map_or(0, Vec::len))
            .sum();
        assert_eq!(
            after_events,
            before_events.len(),
            "secondary reported source must never duplicate a proxy-owned seen turn"
        );
        let owner_count: i64 = store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM chat_turn_owners WHERE session_id = ?1",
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
        assert_eq!(
            owner_count, 1,
            "native hooks on a ProxySlot::Generic adapted session must not create dangling owner rows"
        );

        // An unrelated native prompt may follow a proxy turn on this session.
        // The old tool's late update must not claim the new unlinked text.
        for (kind, data) in [
            (AgentUpdateKind::UserInput, json!({"text":"native hook echo of same turn"})),
            (AgentUpdateKind::Text, json!({"text":"native hook reply echo"})),
            (AgentUpdateKind::ToolCall, json!({"toolCallId":"toolu_join_1","status":"completed"})),
            (AgentUpdateKind::TurnEnd, json!({})),
        ] {
            sink.emit(nexus_contracts::WsEvent::AgentUpdate {
                session_id: sid.clone(), kind, data,
            }).await;
        }
        tokio::time::timeout(Duration::from_secs(15), async {
            while feeder.spool().tracked_bytes() != 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        let saved = fs::read_to_string(cfg.hooks_root.join("pact_records.jsonl")).unwrap();
        assert_eq!(saved.lines().count(), 11);
        let check_records = saved
            .lines()
            .filter(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .ok()
                    .and_then(|rec| rec["canonicalDoc"].as_str().map(str::to_owned))
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
                    .is_some_and(|doc| {
                        doc["data"]["exchangeId"] == "ex-join-probe"
                            && doc["data"]["turnOrigin"] == "harness:check"
                    })
            })
            .count();
        assert_eq!(check_records, 2);
        assert_eq!(saved.matches("native hook echo of same turn").count(), 1);
        assert_eq!(saved.matches("native hook reply echo").count(), 1);
        let mut tools = store.identity_conn().query(
            "SELECT t.turn_id FROM chat_tool_owners o JOIN chat_turn_owners t ON t.position=o.turn_position
             WHERE o.session_id=? AND o.helper_id='' AND o.tool_id='toolu_join_1'",
            libsql::params![sid.0.as_str()],
        ).await.unwrap();
        assert_eq!(tools.next().await.unwrap().unwrap().get::<String>(0).unwrap(), recorded_turn_id);
        assert!(tools.next().await.unwrap().is_none());

        shutdown.cancel();
        let _ = client_task.await;
        let _ = server_task.await;
        feeder.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn proxy_feed_handles_sqlite_fallback_incomplete_replay_helper_isolation_and_unavailable_feed()
    {
        use base64::engine::general_purpose::STANDARD as BASE64;
        use base64::Engine as _;
        use nexus::daemon::core_events::{
            CoreEventFilter, CoreEventHub, SubscriberDelivery, EVENT_LIVE_PIECE, EVENT_LIVE_UNREAD,
        };
        use nexus::daemon::proxy_control::recorder_feed::{
            load_recorder_feed_cursor, spawn_proxy_recorder_feed_client,
            AdapterRegistryExchangeHandler, CapturedProxyExchange, ProxyExchangeHandler,
            ProxyRecorderFeedClientConfig, RecorderFeedEndpoint, RECORDER_FEED_ENDPOINT_FILENAME,
        };
        use nexus_contracts::EventSink as _;
        use nexus_harness_core::wire::prompt_text_sha256;
        use std::os::unix::fs::PermissionsExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_util::sync::CancellationToken;

        // 1. Helper isolation on Codex: main tool_use -> same-session labeled helper chat ->
        //    main tool_result must keep main pending tool_call_ids and turnId intact, while
        //    isolating helper pieces under helperId with zero main prompt_refs.
        let handler_iso = AdapterRegistryExchangeHandler::new(
            nexus::harness_registry::builtin_model_exchange_adapters(),
        );
        let main_prompt = "Check repo status.";
        let main_hash = prompt_text_sha256(main_prompt);
        let main_req1 = serde_json::to_vec(&json!({
            "model": "gpt-5-codex",
            "stream": true,
            "input": [{ "role": "user", "content": main_prompt }]
        }))
        .unwrap();
        let main_resp1 = concat!(
            "event: response.created\n",
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_m1\",\"model\":\"gpt-5-codex\"}}\n\n",
            "event: response.output_item.done\n",
            "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_main_1\",\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\":\\\"git status\\\"}\"}}\n\n",
            "event: response.completed\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_m1\",\"status\":\"completed\"}}\n\n",
        );
        let ex_main1 = CapturedProxyExchange {
            first_seq: 1,
            last_seq: 3,
            exchange_id: "ex-codex-main-1".into(),
            binding_id: "b-codex".into(),
            binding: json!({ "sessionId": "s_codex_iso", "agentId": "a_codex_iso", "program": "codex" }),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/responses".into(),
            query: String::new(),
            request_headers: vec![
                ("content-type".into(), "application/json".into()),
                ("x-codex-window-id".into(), "parent-thread:0".into()),
            ],
            request_body: main_req1,
            step: Some(json!({ "stepNumber": 1 })),
            prompt_refs: json!([{ "clientMessageId": "cm_main_1", "textSha256": main_hash }]),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: Some(200),
            response_headers: vec![("content-type".into(), "text/event-stream".into())],
            response_chunks: vec![main_resp1.as_bytes().to_vec()],
            response_hook_outcomes: Vec::new(),
            ok: true,
            end_reason: None,
            stopped_by_hook: false,
            truncated: false,
            ts_ms: 1_798_600_100_000,
        };
        let plan_m1 = handler_iso.plan_exchange(&ex_main1);
        assert!(plan_m1.pieces.iter().all(|p| p.data.get("helperId").is_none()));
        let main_turn_id = plan_m1.pieces[0].data["turnId"].as_str().unwrap().to_string();
        plan_m1.commit_state.unwrap()();

        // Interleaved labeled helper chat on the SAME session!
        let helper_req = serde_json::to_vec(&json!({
            "model": "gpt-5-codex",
            "stream": true,
            "input": [{ "role": "user", "content": main_prompt }]
        }))
        .unwrap();
        let helper_resp = concat!(
            "event: response.created\n",
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_h1\",\"model\":\"gpt-5-codex\"}}\n\n",
            "event: response.output_text.delta\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"helper reply\"}\n\n",
            "event: response.completed\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_h1\",\"status\":\"completed\"}}\n\n",
        );
        let ex_helper = CapturedProxyExchange {
            first_seq: 4,
            last_seq: 6,
            exchange_id: "ex-codex-helper-1".into(),
            binding_id: "b-codex".into(),
            binding: json!({
                "sessionId": "s_codex_iso",
                "agentId": "a_codex_iso",
                "program": "codex",
                "labels": { "helperId": "helper-sub-1" }
            }),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/responses".into(),
            query: String::new(),
            request_headers: vec![("content-type".into(), "application/json".into())],
            request_body: helper_req,
            step: Some(json!({ "stepNumber": 2 })),
            prompt_refs: json!([{ "clientMessageId": "cm_main_1", "textSha256": main_hash }]),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: Some(200),
            response_headers: vec![("content-type".into(), "text/event-stream".into())],
            response_chunks: vec![helper_resp.as_bytes().to_vec()],
            response_hook_outcomes: Vec::new(),
            ok: true,
            end_reason: None,
            stopped_by_hook: false,
            truncated: false,
            ts_ms: 1_798_600_101_000,
        };
        // Header shape from Codex responses_api_proxy_headers (8a5306ff).
        // Codex shares the parent's binding. Compaction changes the window
        // generation, but both answers must stay on the same child thread.
        for (generation, text) in [(0, "child summary"), (1, "child answer")] {
            let child = CapturedProxyExchange {
                exchange_id: format!("child-{generation}"),
                binding: ex_main1.binding.clone(),
                request_headers: vec![
                    ("x-openai-subagent".into(), "collab_spawn".into()),
                    ("X-Codex-Parent-Thread-Id".into(), "parent-thread".into()),
                    ("x-codex-window-id".into(), format!("child-thread:{generation}")),
                ],
                response_chunks: vec![helper_resp.replace("helper reply", text).into_bytes()],
                ..ex_helper.clone()
            };
            let mut labeled = child.clone();
            labeled.binding = ex_helper.binding.clone();
            assert_eq!(labeled.helper_id(), Some("helper-sub-1"));
            let plan = handler_iso.plan_exchange(&child);
            assert!(plan.pieces.iter().any(|p| p.data["text"] == text));
            assert_eq!(plan.helper_id, "child-thread");
            assert!(plan.pieces.iter().all(|p| p.data["helperId"] == "child-thread"
                && p.data.get("clientMessageId").is_none()));
            plan.commit_state.unwrap()();
        }

        let plan_h = handler_iso.plan_exchange(&ex_helper);
        assert!(
            plan_h
                .pieces
                .iter()
                .all(|p| p.data["helperId"] == "helper-sub-1" && p.data.get("clientMessageId").is_none()),
            "helper chat must be isolated under helperId with zero main-session clientMessageId"
        );
        plan_h.commit_state.unwrap()();

        // Main tool_result resumes the exact original main turn!
        let main_req2 = serde_json::to_vec(&json!({
            "model": "gpt-5-codex",
            "stream": true,
            "input": [
                { "type": "function_call_output", "call_id": "call_main_1", "output": "clean" }
            ]
        }))
        .unwrap();
        let main_resp2 = concat!(
            "event: response.created\n",
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_m2\",\"model\":\"gpt-5-codex\"}}\n\n",
            "event: response.output_text.delta\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Tree is clean.\"}\n\n",
            "event: response.completed\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_m2\",\"status\":\"completed\"}}\n\n",
        );
        let ex_main2 = CapturedProxyExchange {
            first_seq: 7,
            last_seq: 9,
            exchange_id: "ex-codex-main-2".into(),
            binding_id: "b-codex".into(),
            binding: json!({ "sessionId": "s_codex_iso", "agentId": "a_codex_iso", "program": "codex" }),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/responses".into(),
            query: String::new(),
            request_headers: vec![("content-type".into(), "application/json".into())],
            request_body: main_req2,
            step: Some(json!({ "stepNumber": 3 })),
            prompt_refs: json!([]),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: Some(200),
            response_headers: vec![("content-type".into(), "text/event-stream".into())],
            response_chunks: vec![main_resp2.as_bytes().to_vec()],
            response_hook_outcomes: Vec::new(),
            ok: true,
            end_reason: None,
            stopped_by_hook: false,
            truncated: false,
            ts_ms: 1_798_600_102_000,
        };
        let plan_m2 = handler_iso.plan_exchange(&ex_main2);
        let end_m2 = plan_m2.pieces.last().expect("main TurnEnd");
        assert_eq!(end_m2.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(end_m2.data["turnId"], main_turn_id);
        assert_eq!(end_m2.data["clientMessageId"], "cm_main_1");
        assert!(end_m2.data.get("helperId").is_none());

        // 2. SQLite fallback partial replay + incomplete TurnEnd + next session drains +
        //    unavailable feed native fallback + mid-turn stability + explicit recorder_gap notice.
        let tmp = tempfile::tempdir().unwrap();
        let nexus_home = tmp.path().join("nexus-home");
        let runtime_dir = nexus_home.join("runtime");
        make_private_dir(&nexus_home);
        make_private_dir(&runtime_dir);
        let fake_bin = tmp.path().join("nexus-pact-recorder");
        let log_path = tmp.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);
        let cfg = resolve_pact_writer_config_with_explicit_binary(&nexus_home, Some(fake_bin), None)
            .unwrap()
            .unwrap();
        let db = nexus_store::DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = Arc::new(db.compatibility_store());
        let sid1 = SessionId("s_fb_1".to_string());
        let sid2 = SessionId("s_fb_2".to_string());
        seed_agent_session(&store, "a_fb_1", &sid1, "fb-1").await;
        seed_agent_session(&store, "a_fb_2", &sid2, "fb-2").await;
        let hub = Arc::new(CoreEventHub::new());
        let (piece_sub, _) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_PIECE.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let (notice_sub, _) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let feeder = PactRecorderFeeder::start_with_sinks(cfg.clone(), Some(store.clone()), Some(hub.clone()))
            .await
            .expect("start feeder");

        // Unavailable feed (`feed_ready == false`): native hook turn MUST NOT be suppressed, AND
        // flipping `feed_ready = true` mid-turn must keep the open native turn on native hooks.
        let feed_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gw = nexus::daemon::gateway_stream_socket::GatewayStreamPublisher::new(64);
        gw.attach_core_events(hub.clone());
        gw.attach_daemon_pact_recorder(feeder.clone());
        let sink = nexus::daemon::services::ws_sink::WsSink::new(64, Some(store.clone()))
            .with_gateway_stream(gw);
        sink.attach_core_events(hub.clone());
        sink.emit(nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid2.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": "native while feed down",
                "clientMessageId": "cm_native_while_down"
            }),
        })
        .await;
        // Feed becomes ready mid-turn: remaining pieces of this native turn stay on native hooks!
        feed_ready.store(true, std::sync::atomic::Ordering::Release);
        sink.emit(nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid2.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "native reply after feed up" }),
        })
        .await;
        sink.emit(nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid2.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({ "clientMessageId": "cm_native_while_down" }),
        })
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let committed: usize = read_committed_batches(&cfg.hooks_root)
                    .iter()
                    .map(|b| b["events"].as_array().map_or(0, Vec::len))
                    .sum();
                if committed >= 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("native turn started while feed unavailable must commit cleanly to PACT");
        let pact_events_after_native: usize = read_committed_batches(&cfg.hooks_root)
            .iter()
            .map(|b| b["events"].as_array().map_or(0, Vec::len))
            .sum();
        assert_eq!(pact_events_after_native, 3);
        feed_ready.store(false, std::sync::atomic::Ordering::Release);

        // Now force PACT spool into ENOSPC so proxy-seen turns fall back to SQLite plain pieces,
        // pre-insert piece 1 (simulating partial replay before disconnect), stream:
        // - explicit recorder_gap (seq 1)
        // - buffered proxy replay of `cm_native_while_down` on sid2 (seq 2..6): MUST be deduped
        //   against the durable native `chat_turn_owners` row (zero duplicate writes/receipts!)
        // - incomplete exchange on sid1 (seq 7..10)
        // - healthy exchange on sid2 (seq 11..15)
        feeder.spool().set_simulated_enospc(true);
        // Trip `disk_full_degraded` via one failing spool write so `accepts_new_turns()` flips
        // false and new turns route directly to SQLite plain fallback.
        let _ = feeder
            .observe_seen_durable(
                &store,
                &sid1,
                AgentUpdateKind::Text,
                &json!({ "turnId": "enospc-trip", "pieceSeq": 1, "text": "trip" }),
                "ex-enospc-trip",
                0,
                0,
                None,
                None,
            )
            .await;
        assert!(
            !feeder.accepts_new_turns(),
            "simulated ENOSPC write must degrade spool before fallback exchanges arrive"
        );
        let native_replay_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 1024,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [{ "role": "user", "content": "native while feed down" }]
        }))
        .unwrap();
        let native_replay_hash = nexus_harness_core::wire::prompt_text_sha256("native while feed down");
        let pre_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 1024,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [{ "role": "user", "content": "incomplete fallback prompt" }]
        }))
        .unwrap();
        let sock_path = runtime_dir.join("proxy-recorder-feed.sock");
        let token_path = runtime_dir.join("recorder-feed.token");
        fs::write(&token_path, "fallback-tok").unwrap();
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(
            runtime_dir.join(RECORDER_FEED_ENDPOINT_FILENAME),
            serde_json::to_vec(&RecorderFeedEndpoint {
                version: 1,
                transport: "unix".into(),
                address: sock_path.to_string_lossy().into_owned(),
                token_path: token_path.to_string_lossy().into_owned(),
            })
            .unwrap(),
        )
        .unwrap();

        let ok_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 1024,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [
                { "role": "user", "content": "native while feed down" },
                { "role": "assistant", "content": "native reply after feed up" },
                { "role": "user", "content": "next session drains" }
            ]
        }))
        .unwrap();
        let ok_sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_ok2\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"drained\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        let frames = vec![
            // Explicit recorder_gap frame -> must publish visible gap notice.
            json!({ "spoolSeq": 1, "kind": "recorder_gap", "reason": "queue_overflow", "droppedCount": 2, "ts": 2000 }),
            // Buffered proxy replay of the prompt already durably recorded natively while disconnected.
            json!({
                "spoolSeq": 2, "kind": "request_start", "exchangeId": "ex-replay-native",
                "bindingId": "b-2", "binding": { "sessionId": sid2.0, "agentId": "a_fb_2", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]],
                "promptRefs": [{ "clientMessageId": "cm_native_while_down", "textSha256": native_replay_hash }],
                "ts": 2001
            }),
            json!({
                "spoolSeq": 3, "kind": "request_piece", "exchangeId": "ex-replay-native",
                "bindingId": "b-2", "attempt": 1, "data": BASE64.encode(&native_replay_req), "ts": 2002
            }),
            json!({
                "spoolSeq": 4, "kind": "response_head", "exchangeId": "ex-replay-native",
                "bindingId": "b-2", "attempt": 1, "status": 200,
                "headers": [["content-type", "text/event-stream"]], "ts": 2003
            }),
            json!({
                "spoolSeq": 5, "kind": "response_piece", "exchangeId": "ex-replay-native",
                "bindingId": "b-2", "attempt": 1, "data": BASE64.encode(ok_sse.as_bytes()), "ts": 2004
            }),
            json!({
                "spoolSeq": 6, "kind": "exchange_end", "exchangeId": "ex-replay-native",
                "bindingId": "b-2", "attempt": 1, "ok": true, "status": 200, "ts": 2005
            }),
            // Incomplete exchange on sid1 (status 500 -> incomplete TurnEnd in SQLite fallback).
            json!({
                "spoolSeq": 7, "kind": "request_start", "exchangeId": "ex-fb-inc",
                "bindingId": "b-1", "binding": { "sessionId": sid1.0, "agentId": "a_fb_1", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]], "ts": 2006
            }),
            json!({
                "spoolSeq": 8, "kind": "request_piece", "exchangeId": "ex-fb-inc",
                "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&pre_req), "ts": 2007
            }),
            json!({
                "spoolSeq": 9, "kind": "response_head", "exchangeId": "ex-fb-inc",
                "bindingId": "b-1", "attempt": 1, "status": 500, "headers": [], "ts": 2008
            }),
            json!({
                "spoolSeq": 10, "kind": "exchange_end", "exchangeId": "ex-fb-inc",
                "bindingId": "b-1", "attempt": 1, "ok": false, "status": 500, "ts": 2009
            }),
            // Next session (sid2) healthy exchange -> must drain and certify complete in SQLite fallback!
            json!({
                "spoolSeq": 11, "kind": "request_start", "exchangeId": "ex-fb-ok",
                "bindingId": "b-2", "binding": { "sessionId": sid2.0, "agentId": "a_fb_2", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]], "ts": 2010
            }),
            json!({
                "spoolSeq": 12, "kind": "request_piece", "exchangeId": "ex-fb-ok",
                "bindingId": "b-2", "attempt": 1, "data": BASE64.encode(&ok_req), "ts": 2011
            }),
            json!({
                "spoolSeq": 13, "kind": "response_head", "exchangeId": "ex-fb-ok",
                "bindingId": "b-2", "attempt": 1, "status": 200,
                "headers": [["content-type", "text/event-stream"]], "ts": 2012
            }),
            json!({
                "spoolSeq": 14, "kind": "response_piece", "exchangeId": "ex-fb-ok",
                "bindingId": "b-2", "attempt": 1, "data": BASE64.encode(ok_sse.as_bytes()), "ts": 2013
            }),
            json!({
                "spoolSeq": 15, "kind": "exchange_end", "exchangeId": "ex-fb-ok",
                "bindingId": "b-2", "attempt": 1, "ok": true, "status": 200, "ts": 2014
            }),
        ];

        // Pre-seed piece 1 of `seen-turn-ex-fb-inc` in SQLite plain history to prove identical
        // partial replay does NOT fail with UNIQUE(turn_position, seq)!
        let pre_handler = AdapterRegistryExchangeHandler::new(
            nexus::harness_registry::builtin_model_exchange_adapters(),
        );
        let pre_plan = pre_handler.plan_exchange(&CapturedProxyExchange {
            first_seq: 7,
            last_seq: 10,
            exchange_id: "ex-fb-inc".into(),
            binding_id: "b-1".into(),
            binding: json!({ "sessionId": sid1.0, "agentId": "a_fb_1", "program": "claude" }),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            query: String::new(),
            request_headers: vec![("content-type".into(), "application/json".into())],
            request_body: pre_req.clone(),
            step: None,
            prompt_refs: json!([]),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: Some(500),
            response_headers: Vec::new(),
            response_chunks: Vec::new(),
            response_hook_outcomes: Vec::new(),
            ok: false,
            end_reason: None,
            stopped_by_hook: false,
            truncated: false,
            ts_ms: 2006,
        });
        let piece1 = &pre_plan.pieces[0];
        let dest1 = nexus::daemon::chat_history::record(
            &store,
            &piece1.session_id,
            piece1.kind,
            &piece1.data,
            2006,
            false,
            true,
        )
        .await
        .expect("pre-seed piece 1 in plain sqlite");
        assert_eq!(dest1, nexus::daemon::chat_history::Destination::Plain);

        let listener = tokio::net::UnixListener::bind(&sock_path).expect("bind unix socket");
        let max_ack = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let max_ack_srv = Arc::clone(&max_ack);
        let server_task = tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let (mut r, mut w) = tokio::io::split(stream);
            let len = r.read_u32().await.unwrap() as usize;
            let mut hs = vec![0u8; len];
            r.read_exact(&mut hs).await.unwrap();
            let ready = json!({
                "version": 1, "ok": true, "instanceId": "proxy-fb-1",
                "oldestAvailableSeq": 1, "lastAckedSeq": 0
            })
            .to_string();
            w.write_all(&(ready.len() as u32).to_be_bytes()).await.unwrap();
            w.write_all(ready.as_bytes()).await.unwrap();
            for f in &frames {
                let bytes = f.to_string().into_bytes();
                w.write_all(&(bytes.len() as u32).to_be_bytes()).await.unwrap();
                w.write_all(&bytes).await.unwrap();
            }
            w.flush().await.unwrap();
            while let Ok(Ok(ack_len)) =
                tokio::time::timeout(Duration::from_secs(10), r.read_u32()).await
            {
                let mut buf = vec![0u8; ack_len as usize];
                if r.read_exact(&mut buf).await.is_err() {
                    break;
                }
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                    if let Some(seq) = v["ack"].as_u64() {
                        max_ack_srv.fetch_max(seq, std::sync::atomic::Ordering::AcqRel);
                        if seq >= 15 {
                            break;
                        }
                    }
                }
            }
        });

        let shutdown = CancellationToken::new();
        let handler = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        let client_task = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            native_sink: nexus::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler,
            core_events: Some(hub.clone()),
            feed_ready: Arc::clone(&feed_ready),
            shutdown: shutdown.clone(),
        });

        // Wait for proxy ACK to reach 15 (proving native replay deduped, incomplete TurnEnd did
        // NOT disconnect forever, AND next session drained cleanly!).
        tokio::time::timeout(Duration::from_secs(10), async {
            while max_ack.load(std::sync::atomic::Ordering::Acquire) < 15 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("SQLite fallback incomplete replay must advance ACK and drain next session");
        assert_eq!(load_recorder_feed_cursor(&nexus_home).acked_seq, 15);

        // Verify buffered proxy replay of `cm_native_while_down` produced ZERO duplicate
        // `chat_turn_owners` rows (`seen-turn-ex-replay-native` was skipped!) and ZERO second
        // receipt for `cm_native_while_down`.
        let native_owner_count: i64 = store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM chat_turn_owners WHERE session_id = ?1 AND client = 'cm_native_while_down'",
                libsql::params![sid2.0.as_str()],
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
            native_owner_count, 1,
            "buffered proxy replay must not create a second owner row for native-recorded prompt"
        );
        let replay_row = store
            .identity_conn()
            .query(
                "SELECT 1 FROM chat_turn_owners WHERE session_id = ?1 AND turn_id = 'seen-turn-ex-replay-native'",
                libsql::params![sid2.0.as_str()],
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap();
        assert!(
            replay_row.is_none(),
            "seen-turn-ex-replay-native must be suppressed after native recording"
        );

        // Verify explicit recorder_gap notice was published on CoreEventHub.
        let saw_gap_notice = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = notice_sub.next().await {
                    if frame.data["reason"] == "proxy_recorder_gap" {
                        return true;
                    }
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(saw_gap_notice, "recorder_gap must emit explicit operator notice");

        // Verify receipts: sid1 incomplete TurnEnd MUST have complete=false; sid2 MUST have
        // complete=true for ex-fb-ok; and `cm_native_while_down` MUST have at most 1 receipt
        // (zero duplicate receipt from `seen-turn-ex-replay-native`).
        let mut saw_sid1_incomplete = false;
        let mut saw_sid2_complete = false;
        let mut native_prompt_receipts = 0usize;
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            while !saw_sid1_incomplete || !saw_sid2_complete {
                if let SubscriberDelivery::Frame { frame, .. } = piece_sub.next().await {
                    if frame.data["pieceKind"] == "turn_recorded" {
                        if frame.data["clientMessageId"] == "cm_native_while_down" {
                            assert_ne!(
                                frame.data["turnId"], "seen-turn-ex-replay-native",
                                "replayed proxy exchange must not emit a duplicate receipt"
                            );
                            native_prompt_receipts += 1;
                        }
                        if frame.session_id.as_deref() == Some(sid1.0.as_str())
                            && frame.data["turnId"] == "seen-turn-ex-fb-inc"
                        {
                            assert_eq!(frame.data["complete"], false);
                            saw_sid1_incomplete = true;
                        }
                        if frame.session_id.as_deref() == Some(sid2.0.as_str())
                            && frame.data["turnId"] == "seen-turn-ex-fb-ok"
                        {
                            assert_eq!(frame.data["complete"], true);
                            saw_sid2_complete = true;
                        }
                    }
                }
            }
        })
        .await;
        assert!(native_prompt_receipts <= 1);
        assert!(saw_sid1_incomplete, "incomplete SQLite fallback turn must emit non-certifying receipt");
        assert!(saw_sid2_complete, "subsequent session turn must drain and certify complete");

        // Verify sid1 row in chat_turn_owners has owner='sqlite', incomplete=1, finished IS NOT NULL.
        let row1 = store
            .identity_conn()
            .query(
                "SELECT owner, incomplete, finished FROM chat_turn_owners WHERE session_id = ?1 AND turn_id = 'seen-turn-ex-fb-inc'",
                libsql::params![sid1.0.as_str()],
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .expect("sid1 fallback row");
        assert_eq!(row1.get::<String>(0).unwrap(), "sqlite");
        assert_eq!(row1.get::<i64>(1).unwrap(), 1);
        assert!(row1.get::<Option<i64>>(2).unwrap().is_some());

        shutdown.cancel();
        let _ = client_task.await;
        let _ = server_task.await;
        feeder.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn proxy_feed_idempotent_across_rebatch_ten_thousand_exchanges_kill_and_conflict() {
        use base64::engine::general_purpose::STANDARD as BASE64;
        use base64::Engine as _;
        use nexus::daemon::core_events::{CoreEventFilter, CoreEventHub, SubscriberDelivery, EVENT_LIVE_UNREAD};
        use nexus::daemon::gateway_agent_hook::AgentHookBinding;
        use nexus::daemon::pact_recorder::{
            deterministic_piece_invocation_id, PactRecorderFeeder, PactRecorderSupervisor,
            PactWriterConfig, RecorderBatchEvent, RecorderWriteError,
        };
        use nexus::daemon::pact_spool::RecorderPieceSource;
        use nexus::daemon::proxy_control::recorder_feed::{
            load_recorder_feed_cursor, spawn_proxy_recorder_feed_client,
            AdapterRegistryExchangeHandler, CapturedProxyExchange, ProxyExchangeHandler,
            ProxyRecorderFeedClientConfig, RecorderFeedEndpoint, RECORDER_FEED_CURSOR_FILENAME,
            RECORDER_FEED_ENDPOINT_FILENAME, RECORDER_FEED_STATE_FILENAME,
        };
        use nexus_harness_core::wire::prompt_text_sha256;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_util::sync::CancellationToken;

        // 1. Shared model/client IDs produce identical invocationId across proxy ("seen") and
        //    native hooks ("reported"), while proxy-only pieces derive strictly from immutable
        //    (exchange_id, attempt, item_position, kind).
        let tool_data = json!({ "toolCallId": "toolu_shared_42", "tool": "Bash" });
        assert_eq!(
            deterministic_piece_invocation_id(
                RecorderPieceSource::Seen,
                Some("ex-1"),
                1,
                1,
                AgentUpdateKind::ToolCall,
                &tool_data
            ),
            deterministic_piece_invocation_id(
                RecorderPieceSource::Reported,
                None,
                1,
                99,
                AgentUpdateKind::ToolCall,
                &tool_data
            )
        );
        let user_data = json!({ "clientMessageId": "cm_shared_42", "text": "hello" });
        assert_eq!(
            deterministic_piece_invocation_id(
                RecorderPieceSource::Seen,
                Some("ex-1"),
                1,
                0,
                AgentUpdateKind::UserInput,
                &user_data
            ),
            deterministic_piece_invocation_id(
                RecorderPieceSource::Reported,
                None,
                1,
                5,
                AgentUpdateKind::UserInput,
                &user_data
            )
        );
        let text_data = json!({ "text": "reply" });
        let id_a = deterministic_piece_invocation_id(
            RecorderPieceSource::Seen,
            Some("ex-1"),
            1,
            2,
            AgentUpdateKind::Text,
            &text_data,
        );
        let id_a_repeat = deterministic_piece_invocation_id(
            RecorderPieceSource::Seen,
            Some("ex-1"),
            1,
            2,
            AgentUpdateKind::Text,
            &text_data,
        );
        let id_diff_attempt = deterministic_piece_invocation_id(
            RecorderPieceSource::Seen,
            Some("ex-1"),
            2,
            2,
            AgentUpdateKind::Text,
            &text_data,
        );
        assert_eq!(id_a, id_a_repeat);
        assert_ne!(id_a, id_diff_attempt);

        // 2. Replay the exact same spool 3x:
        //    (a) initial run
        //    (b) re-batched (singleton + re-grouped multi-event batches)
        //    (c) after 10,000 intervening exchanges (no bounded committed_exchanges ring!)
        //    (d) after kill between PACT commit and proxy ACK
        //    Assert `pact_records.jsonl` is byte-for-byte identical after every replay.
        let dir = tempfile::tempdir().unwrap();
        let nexus_home = dir.path().join("nexus-home");
        let runtime_dir = nexus_home.join("runtime");
        make_private_dir(&nexus_home);
        make_private_dir(&runtime_dir);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);
        let cfg = resolve_pact_writer_config_with_explicit_binary(&nexus_home, Some(fake_bin), None)
            .unwrap()
            .unwrap();
        let db = nexus_store::DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = Arc::new(db.compatibility_store());
        let sid = SessionId("s_idem_replay".to_string());
        seed_agent_session(&store, "a_idem_replay", &sid, "idem-replay").await;

        let prompt_text = "Run exact idempotency replay check.";
        let prompt_hash = prompt_text_sha256(prompt_text);
        let req1 = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 1024,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [{ "role": "user", "content": prompt_text }]
        }))
        .unwrap();
        let sse1 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_id1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_idem_1\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"cmd\\\":\\\"pwd\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let req2 = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 1024,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [
                { "role": "user", "content": prompt_text },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_idem_1", "name": "Bash", "input": {"cmd": "pwd"} }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "toolu_idem_1", "content": "/work" }] }
            ]
        }))
        .unwrap();
        let sse2 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_id2\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"All good.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let spool_frames = vec![
            json!({
                "spoolSeq": 1, "kind": "request_start", "exchangeId": "ex-idem-1", "bindingId": "b-1",
                "binding": { "sessionId": sid.0, "agentId": "a_idem_replay", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]],
                "promptRefs": [{ "clientMessageId": "cm_idem_1", "textSha256": prompt_hash }],
                "ts": 1_798_620_000_000i64
            }),
            json!({ "spoolSeq": 2, "kind": "request_piece", "exchangeId": "ex-idem-1", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&req1), "ts": 1_798_620_000_001i64 }),
            json!({ "spoolSeq": 3, "kind": "response_head", "exchangeId": "ex-idem-1", "bindingId": "b-1", "attempt": 1, "status": 200, "headers": [["content-type", "text/event-stream"]], "ts": 1_798_620_000_002i64 }),
            json!({ "spoolSeq": 4, "kind": "response_piece", "exchangeId": "ex-idem-1", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(sse1.as_bytes()), "ts": 1_798_620_000_003i64 }),
            json!({ "spoolSeq": 5, "kind": "exchange_end", "exchangeId": "ex-idem-1", "bindingId": "b-1", "attempt": 1, "ok": true, "status": 200, "ts": 1_798_620_000_004i64 }),
            json!({
                "spoolSeq": 6, "kind": "request_start", "exchangeId": "ex-idem-2", "bindingId": "b-1",
                "binding": { "sessionId": sid.0, "agentId": "a_idem_replay", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]],
                "ts": 1_798_620_000_010i64
            }),
            json!({ "spoolSeq": 7, "kind": "request_piece", "exchangeId": "ex-idem-2", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(&req2), "ts": 1_798_620_000_011i64 }),
            json!({ "spoolSeq": 8, "kind": "response_head", "exchangeId": "ex-idem-2", "bindingId": "b-1", "attempt": 1, "status": 200, "headers": [["content-type", "text/event-stream"]], "ts": 1_798_620_000_012i64 }),
            json!({ "spoolSeq": 9, "kind": "response_piece", "exchangeId": "ex-idem-2", "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(sse2.as_bytes()), "ts": 1_798_620_000_013i64 }),
            json!({ "spoolSeq": 10, "kind": "exchange_end", "exchangeId": "ex-idem-2", "bindingId": "b-1", "attempt": 1, "ok": true, "status": 200, "ts": 1_798_620_000_014i64 }),
        ];

        let sock_path = runtime_dir.join("proxy-recorder-feed.sock");
        let token_path = runtime_dir.join("recorder-feed.token");
        fs::write(&token_path, "idem-tok").unwrap();
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(
            runtime_dir.join(RECORDER_FEED_ENDPOINT_FILENAME),
            serde_json::to_vec(&RecorderFeedEndpoint {
                version: 1,
                transport: "unix".into(),
                address: sock_path.to_string_lossy().into_owned(),
                token_path: token_path.to_string_lossy().into_owned(),
            })
            .unwrap(),
        )
        .unwrap();

        async fn run_one_spool_pass(
            sock_path: &Path,
            nexus_home: &Path,
            cfg: &PactWriterConfig,
            store: &Arc<nexus_store::Store>,
            frames: &[serde_json::Value],
            handler: Arc<AdapterRegistryExchangeHandler>,
        ) {
            let _ = fs::remove_file(sock_path);
            let listener = tokio::net::UnixListener::bind(sock_path).unwrap();
            let frames_owned = frames.to_vec();
            let acked = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let acked_srv = Arc::clone(&acked);
            let srv = tokio::spawn(async move {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let (mut r, mut w) = tokio::io::split(stream);
                let len = r.read_u32().await.unwrap() as usize;
                let mut hs = vec![0u8; len];
                r.read_exact(&mut hs).await.unwrap();
                let ready = json!({
                    "version": 1, "ok": true, "instanceId": "proxy-idem",
                    "oldestAvailableSeq": 1, "lastAckedSeq": 0
                })
                .to_string();
                w.write_all(&(ready.len() as u32).to_be_bytes()).await.unwrap();
                w.write_all(ready.as_bytes()).await.unwrap();
                for f in &frames_owned {
                    let b = f.to_string().into_bytes();
                    w.write_all(&(b.len() as u32).to_be_bytes()).await.unwrap();
                    w.write_all(&b).await.unwrap();
                }
                w.flush().await.unwrap();
                while let Ok(Ok(n)) = tokio::time::timeout(Duration::from_secs(10), r.read_u32()).await {
                    let mut buf = vec![0u8; n as usize];
                    if r.read_exact(&mut buf).await.is_err() {
                        break;
                    }
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                        if let Some(seq) = v["ack"].as_u64() {
                            acked_srv.fetch_max(seq, std::sync::atomic::Ordering::AcqRel);
                            if seq >= 10 {
                                break;
                            }
                        }
                    }
                }
            });
            let feeder = PactRecorderFeeder::start_with_sinks(cfg.clone(), Some(store.clone()), None)
                .await
                .unwrap();
            let shutdown = CancellationToken::new();
            let feed_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let client = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
                native_sink: nexus::daemon::services::ws_sink::WsSink::new(64, None),
                nexus_home: nexus_home.to_path_buf(),
                store: store.clone(),
                feeder: feeder.clone(),
                handler,
                core_events: None,
                feed_ready,
                shutdown: shutdown.clone(),
            });
            tokio::time::timeout(Duration::from_secs(10), async {
                while acked.load(std::sync::atomic::Ordering::Acquire) < 10 {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("spool pass must ack seq 10");
            // Wait until PACT spool drains completely to hook-runner.
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let stats = feeder.spool().stats().await.unwrap();
                    if stats.pending_pieces == 0 && stats.pending_batches == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("spool drain");
            shutdown.cancel();
            let _ = client.await;
            let _ = srv.await;
            feeder.shutdown().await;
        }

        // Pass 1: initial spool commit.
        let handler1 = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        run_one_spool_pass(&sock_path, &nexus_home, &cfg, &store, &spool_frames, handler1).await;
        let pact_records_path = cfg.hooks_root.join("pact_records.jsonl");
        let baseline_bytes = fs::read(&pact_records_path).expect("baseline pact_records.jsonl");
        let baseline_lines: Vec<String> = String::from_utf8(baseline_bytes.clone())
            .unwrap()
            .lines()
            .map(ToOwned::to_owned)
            .collect();
        assert_eq!(baseline_lines.len(), 5, "exact 5 unique PACT records for 2-exchange Claude turn");

        // Pass 2: simulate daemon killed between PACT commit and proxy ACK (reset pre-ACK
        // watermark checkpoint + pact-spool.db so pieces hit hook-runner fresh!).
        let _ = fs::remove_file(nexus_home.join("pact-spool.db"));
        let _ = fs::remove_file(nexus_home.join("pact-spool.db-wal"));
        let _ = fs::remove_file(nexus_home.join("pact-spool.db-shm"));
        let _ = fs::remove_file(runtime_dir.join(RECORDER_FEED_STATE_FILENAME));
        let _ = fs::remove_file(runtime_dir.join(RECORDER_FEED_CURSOR_FILENAME));
        let handler2 = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        run_one_spool_pass(&sock_path, &nexus_home, &cfg, &store, &spool_frames, handler2).await;
        assert_eq!(
            fs::read(&pact_records_path).unwrap(),
            baseline_bytes,
            "replay after kill between PACT commit and proxy ACK must leave PACT byte-identical"
        );
        assert_eq!(load_recorder_feed_cursor(&nexus_home).acked_seq, 10);

        // Pass 3: replay after 10,000 intervening exchanges (zero committed_exchanges ring!).
        let _ = fs::remove_file(runtime_dir.join(RECORDER_FEED_STATE_FILENAME));
        let _ = fs::remove_file(runtime_dir.join(RECORDER_FEED_CURSOR_FILENAME));
        let handler3 = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        let tiny_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 64,
            "stream": false,
            "messages": [{ "role": "user", "content": "ping" }]
        }))
        .unwrap();
        let tiny_resp = br#"{"id":"msg_p","type":"message","role":"assistant","model":"claude-sonnet-4-6","content":[{"type":"text","text":"pong"}],"stop_reason":"end_turn"}"#.to_vec();
        for i in 0..10_000u32 {
            let ex = CapturedProxyExchange {
                first_seq: 0,
                last_seq: 0,
                exchange_id: format!("ex-bulk-{i}"),
                binding_id: "b-bulk".into(),
                binding: json!({ "sessionId": format!("s_bulk_{}", i % 64), "program": "claude" }),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                query: String::new(),
                request_headers: vec![("content-type".into(), "application/json".into())],
                request_body: tiny_req.clone(),
                step: None,
                prompt_refs: json!([]),
                hook_changes: Vec::new(),
                before_headers: None,
                before_body: None,
                failed_attempts: Vec::new(),
                status: Some(200),
                response_headers: vec![("content-type".into(), "application/json".into())],
                response_chunks: vec![tiny_resp.clone()],
                response_hook_outcomes: Vec::new(),
                ok: true,
                end_reason: None,
                stopped_by_hook: false,
                truncated: false,
                ts_ms: 1_798_620_100_000 + i as i64,
            };
            let plan = handler3.plan_exchange(&ex);
            if let Some(commit) = plan.commit_state {
                commit();
            }
        }
        let _ = fs::remove_file(nexus_home.join("pact-spool.db"));
        let _ = fs::remove_file(nexus_home.join("pact-spool.db-wal"));
        let _ = fs::remove_file(nexus_home.join("pact-spool.db-shm"));
        run_one_spool_pass(&sock_path, &nexus_home, &cfg, &store, &spool_frames, handler3).await;
        assert_eq!(
            fs::read(&pact_records_path).unwrap(),
            baseline_bytes,
            "replay after 10,000 intervening exchanges must leave PACT byte-identical"
        );

        // Pass 4: re-batched replay (different batch groupings: singleton batches + re-grouped
        // split batches) AND conflicting content for an existing invocationId.
        let committed_batches = read_committed_batches(&cfg.hooks_root);
        let original_events: Vec<RecorderBatchEvent> = committed_batches
            .iter()
            .flat_map(|b| b["events"].as_array().cloned().unwrap_or_default())
            .take(5)
            .map(|ev| RecorderBatchEvent {
                invocation_id: ev["invocationId"].as_str().unwrap().to_string(),
                binding: AgentHookBinding {
                    agent_id: ev["binding"]["agentId"].as_str().unwrap().to_string(),
                    runtime_id: "different-boot-runtime".to_string(),
                    session_id: ev["binding"]["sessionId"].as_str().unwrap().to_string(),
                },
                kind: serde_json::from_value(ev["document"]["kind"].clone()).unwrap(),
                data: ev["document"]["data"].clone(),
            })
            .collect();
        assert_eq!(original_events.len(), 5);

        let sup = PactRecorderSupervisor::start(cfg.clone()).await.unwrap();
        // Singleton batches (different grouping than initial multi-event batch!)
        for (i, ev) in original_events.iter().enumerate() {
            sup.write_batch(
                &format!("rebatch-single-{i}"),
                std::slice::from_ref(ev),
                Some(&format!("cp-single-{i}")),
                Duration::from_secs(5),
            )
            .await
            .expect("singleton re-batch of known records must succeed idempotently");
        }
        // Re-grouped [0,1] + [2,3,4]
        sup.write_batch(
            "rebatch-group-a",
            &original_events[..2],
            Some("cp-group-a"),
            Duration::from_secs(5),
        )
        .await
        .expect("re-grouped batch A must succeed idempotently");
        sup.write_batch(
            "rebatch-group-b",
            &original_events[2..],
            Some("cp-group-b"),
            Duration::from_secs(5),
        )
        .await
        .expect("re-grouped batch B must succeed idempotently");
        assert_eq!(
            fs::read(&pact_records_path).unwrap(),
            baseline_bytes,
            "re-batched replay with different batch groupings must leave PACT byte-identical"
        );

        // Same invocationId with DIFFERENT content -> MUST return IdempotencyConflict and leave
        // the original PACT record completely untouched!
        let mut tampered = original_events[0].clone();
        tampered.data["text"] = json!("TAMPERED_CONTENT");
        let conflict_err = sup
            .write_batch(
                "conflict-check",
                &[tampered],
                Some("cp-conflict"),
                Duration::from_secs(5),
            )
            .await
            .expect_err("different content for existing invocationId must fail with conflict");
        assert!(
            matches!(conflict_err, RecorderWriteError::IdempotencyConflict(_)),
            "expected IdempotencyConflict, got {conflict_err:?}"
        );
        assert_eq!(
            fs::read(&pact_records_path).unwrap(),
            baseline_bytes,
            "idempotency conflict must NEVER overwrite existing PACT record"
        );
        sup.shutdown().await;

        // Also verify PactRecorderFeeder surfaces `idempotency_conflict` as a visible operator
        // notice when a conflicting record hits the live feeder!
        let _ = fs::remove_file(nexus_home.join("pact-spool.db"));
        let _ = fs::remove_file(nexus_home.join("pact-spool.db-wal"));
        let _ = fs::remove_file(nexus_home.join("pact-spool.db-shm"));
        let hub = Arc::new(CoreEventHub::new());
        let (notice_sub, _) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let conflict_feeder =
            PactRecorderFeeder::start_with_sinks(cfg.clone(), Some(store.clone()), Some(hub.clone()))
                .await
                .unwrap();
        let mut tampered_data = original_events[0].data.clone();
        tampered_data["text"] = json!("TAMPERED_LIVE");
        conflict_feeder
            .observe_seen_durable(
                &store,
                &sid,
                AgentUpdateKind::UserInput,
                &tampered_data,
                "ex-idem-1",
                1,
                0,
                None,
                Some(1_798_620_000_000),
            )
            .await
            .unwrap();
        let saw_conflict_notice = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = notice_sub.next().await {
                    if frame.data["reason"] == "idempotency_conflict" {
                        return true;
                    }
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(
            saw_conflict_notice,
            "idempotency_conflict must publish an explicit visible operator fault notice"
        );
        assert_eq!(
            fs::read(&pact_records_path).unwrap(),
            baseline_bytes,
            "live feeder idempotency_conflict must not alter PACT"
        );
        conflict_feeder.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn proxy_feed_interleaved_watermark_replay_fail_closed_atomic_race_and_loss_isolation() {
        use base64::engine::general_purpose::STANDARD as BASE64;
        use base64::Engine as _;
        use nexus::daemon::core_events::{
            CoreEventFilter, CoreEventHub, SubscriberDelivery, EVENT_LIVE_UNREAD,
        };
        use nexus::daemon::pact_recorder::PactRecorderFeeder;
        use nexus::daemon::proxy_control::recorder_feed::{
            load_recorder_feed_cursor, save_recorder_feed_cursor, spawn_proxy_recorder_feed_client,
            AdapterRegistryExchangeHandler, CapturedProxyExchange, ProxyExchangeHandler,
            ProxyRecorderFeedClientConfig, RecorderFeedCursor, RecorderFeedEndpoint,
            RECORDER_FEED_CURSOR_FILENAME, RECORDER_FEED_ENDPOINT_FILENAME,
            RECORDER_FEED_STATE_FILENAME,
        };
        use nexus_contracts::EventSink as _;
        use nexus_harness_core::wire::prompt_text_sha256;
        use std::os::unix::fs::PermissionsExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_util::sync::CancellationToken;

        // 1. Unrelated zero-piece failed exchange while a tool turn is active must record under
        //    its own separate `seen-loss-{exchange_id}` identity and leave the active tool turn
        //    and pending tool call IDs completely intact so the tool continuation still stitches.
        let loss_handler = AdapterRegistryExchangeHandler::new(
            nexus::harness_registry::builtin_model_exchange_adapters(),
        );
        let tool_prompt = "Check files.";
        let tool_hash = prompt_text_sha256(tool_prompt);
        let tool_req1 = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 1024,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [{ "role": "user", "content": tool_prompt }]
        }))
        .unwrap();
        let tool_sse1 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_lt1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_keep_alive\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"cmd\\\":\\\"ls\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let p_t1 = loss_handler.plan_exchange(&CapturedProxyExchange {
            first_seq: 1,
            last_seq: 5,
            exchange_id: "ex-active-1".into(),
            binding_id: "b-1".into(),
            binding: json!({ "sessionId": "s_loss_iso", "agentId": "a_loss_iso", "program": "claude" }),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            query: String::new(),
            request_headers: vec![("content-type".into(), "application/json".into())],
            request_body: tool_req1.clone(),
            step: None,
            prompt_refs: json!([{ "clientMessageId": "cm_active_1", "textSha256": tool_hash }]),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: Some(200),
            response_headers: vec![("content-type".into(), "text/event-stream".into())],
            response_chunks: vec![tool_sse1.as_bytes().to_vec()],
            response_hook_outcomes: Vec::new(),
            ok: true,
            end_reason: None,
            stopped_by_hook: false,
            truncated: false,
            ts_ms: 10_000,
        });
        assert_eq!(p_t1.turn_id.as_deref(), Some("seen-turn-ex-active-1"));
        p_t1.commit_state.unwrap()();

        let p_loss = loss_handler.plan_exchange(&CapturedProxyExchange {
            first_seq: 6,
            last_seq: 6,
            exchange_id: "ex-unrelated-drop".into(),
            binding_id: "b-1".into(),
            binding: json!({ "sessionId": "s_loss_iso", "agentId": "a_loss_iso", "program": "claude" }),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            query: String::new(),
            request_headers: Vec::new(),
            request_body: Vec::new(),
            step: None,
            prompt_refs: json!([]),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: None,
            response_headers: Vec::new(),
            response_chunks: Vec::new(),
            response_hook_outcomes: Vec::new(),
            ok: false,
            end_reason: Some("upstream_reset".into()),
            stopped_by_hook: false,
            truncated: true,
            ts_ms: 10_005,
        });
        assert_eq!(p_loss.pieces.len(), 1);
        assert_eq!(p_loss.pieces[0].kind, AgentUpdateKind::TurnEnd);
        assert_eq!(p_loss.pieces[0].data["turnId"], "seen-loss-ex-unrelated-drop");
        assert_eq!(p_loss.pieces[0].data["pieceSeq"], 1);
        assert_eq!(p_loss.pieces[0].data["incomplete"], true);
        assert_eq!(p_loss.pieces[0].data["dropped"], true);
        assert!(p_loss.turn_client_message_id.is_none());
        assert!(p_loss.loss_notice.is_some());
        p_loss.commit_state.unwrap()();

        let tool_req2 = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 1024,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [
                { "role": "user", "content": tool_prompt },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_keep_alive", "name": "Bash", "input": {"cmd": "ls"} }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "toolu_keep_alive", "content": "README.md" }] }
            ]
        }))
        .unwrap();
        let tool_sse2 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_lt2\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Found README.md.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let p_t2 = loss_handler.plan_exchange(&CapturedProxyExchange {
            first_seq: 7,
            last_seq: 11,
            exchange_id: "ex-active-2".into(),
            binding_id: "b-1".into(),
            binding: json!({ "sessionId": "s_loss_iso", "agentId": "a_loss_iso", "program": "claude" }),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            query: String::new(),
            request_headers: vec![("content-type".into(), "application/json".into())],
            request_body: tool_req2.clone(),
            step: None,
            prompt_refs: json!([]),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: Some(200),
            response_headers: vec![("content-type".into(), "text/event-stream".into())],
            response_chunks: vec![tool_sse2.as_bytes().to_vec()],
            response_hook_outcomes: Vec::new(),
            ok: true,
            end_reason: None,
            stopped_by_hook: false,
            truncated: false,
            ts_ms: 10_010,
        });
        let end_t2 = p_t2.pieces.last().expect("continued TurnEnd");
        assert_eq!(end_t2.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(end_t2.data["turnId"], "seen-turn-ex-active-1");
        assert_eq!(end_t2.data["clientMessageId"], "cm_active_1");

        // 2. Interleaved replay across watermark:
        //    B1 (tool_use, seq 1..5) commits & ACKs at 5 ->
        //    A opens at seq 6 (stays open across disconnect!) ->
        //    B2 (tool_result + final answer, seq 7..11) commits while A is open ->
        //    Core disconnects & restarts fresh handler BEFORE A closes ->
        //    Proxy replays A (6, 12..15) + B2 (7..11) ->
        //    B2 MUST reuse durable staged translation (exact `seen-turn-ex-b1` pieces, zero
        //    `seen-turn-ex-b2`, zero duplicates, zero idempotency_conflict) and ACK reaches 15!
        let dir = tempfile::tempdir().unwrap();
        let nexus_home = dir.path().join("nexus-home");
        let runtime_dir = nexus_home.join("runtime");
        make_private_dir(&nexus_home);
        make_private_dir(&runtime_dir);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);
        let cfg = resolve_pact_writer_config_with_explicit_binary(&nexus_home, Some(fake_bin), None)
            .unwrap()
            .unwrap();
        let db = nexus_store::DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = Arc::new(db.compatibility_store());
        let sid_a = SessionId("s_interleave_a".to_string());
        let sid_b = SessionId("s_interleave_b".to_string());
        let sid_race = SessionId("s_atomic_race".to_string());
        seed_agent_session(&store, "a_interleave_a", &sid_a, "interleave-a").await;
        seed_agent_session(&store, "a_interleave_b", &sid_b, "interleave-b").await;
        seed_agent_session(&store, "a_atomic_race", &sid_race, "atomic-race").await;

        let a_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 512,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [{ "role": "user", "content": "slow exchange A" }]
        }))
        .unwrap();
        let a_hash = prompt_text_sha256("slow exchange A");
        let a_sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_a1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"A done.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        let frames_conn1 = vec![
            // B1 (seq 1..5): commits and ACKs at 5
            json!({
                "spoolSeq": 1, "kind": "request_start", "exchangeId": "ex-b1", "bindingId": "b-b",
                "binding": { "sessionId": sid_b.0, "agentId": "a_interleave_b", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]],
                "promptRefs": [{ "clientMessageId": "cm_b1", "textSha256": tool_hash }],
                "ts": 30_001
            }),
            json!({ "spoolSeq": 2, "kind": "request_piece", "exchangeId": "ex-b1", "bindingId": "b-b", "attempt": 1, "data": BASE64.encode(&tool_req1), "ts": 30_002 }),
            json!({ "spoolSeq": 3, "kind": "response_head", "exchangeId": "ex-b1", "bindingId": "b-b", "attempt": 1, "status": 200, "headers": [["content-type", "text/event-stream"]], "ts": 30_003 }),
            json!({ "spoolSeq": 4, "kind": "response_piece", "exchangeId": "ex-b1", "bindingId": "b-b", "attempt": 1, "data": BASE64.encode(tool_sse1.as_bytes()), "ts": 30_004 }),
            json!({ "spoolSeq": 5, "kind": "exchange_end", "exchangeId": "ex-b1", "bindingId": "b-b", "attempt": 1, "ok": true, "status": 200, "ts": 30_005 }),
            // A opens at seq 6 and stays open!
            json!({
                "spoolSeq": 6, "kind": "request_start", "exchangeId": "ex-a1", "bindingId": "b-a",
                "binding": { "sessionId": sid_a.0, "agentId": "a_interleave_a", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]],
                "promptRefs": [{ "clientMessageId": "cm_a1", "textSha256": a_hash }],
                "ts": 30_006
            }),
            // B2 (seq 7..11) commits ABOVE watermark 5 while A is still open!
            json!({
                "spoolSeq": 7, "kind": "request_start", "exchangeId": "ex-b2", "bindingId": "b-b",
                "binding": { "sessionId": sid_b.0, "agentId": "a_interleave_b", "program": "claude" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]],
                "ts": 30_007
            }),
            json!({ "spoolSeq": 8, "kind": "request_piece", "exchangeId": "ex-b2", "bindingId": "b-b", "attempt": 1, "data": BASE64.encode(&tool_req2), "ts": 30_008 }),
            json!({ "spoolSeq": 9, "kind": "response_head", "exchangeId": "ex-b2", "bindingId": "b-b", "attempt": 1, "status": 200, "headers": [["content-type", "text/event-stream"]], "ts": 30_009 }),
            json!({ "spoolSeq": 10, "kind": "response_piece", "exchangeId": "ex-b2", "bindingId": "b-b", "attempt": 1, "data": BASE64.encode(tool_sse2.as_bytes()), "ts": 30_010 }),
            json!({ "spoolSeq": 11, "kind": "exchange_end", "exchangeId": "ex-b2", "bindingId": "b-b", "attempt": 1, "ok": true, "status": 200, "ts": 30_011 }),
        ];
        let mut frames_conn2 = frames_conn1[5..].to_vec(); // replays seq 6..=11 (A start + B2)
        frames_conn2.extend([
            json!({ "spoolSeq": 12, "kind": "request_piece", "exchangeId": "ex-a1", "bindingId": "b-a", "attempt": 1, "data": BASE64.encode(&a_req), "ts": 30_012 }),
            json!({ "spoolSeq": 13, "kind": "response_head", "exchangeId": "ex-a1", "bindingId": "b-a", "attempt": 1, "status": 200, "headers": [["content-type", "text/event-stream"]], "ts": 30_013 }),
            json!({ "spoolSeq": 14, "kind": "response_piece", "exchangeId": "ex-a1", "bindingId": "b-a", "attempt": 1, "data": BASE64.encode(a_sse.as_bytes()), "ts": 30_014 }),
            json!({ "spoolSeq": 15, "kind": "exchange_end", "exchangeId": "ex-a1", "bindingId": "b-a", "attempt": 1, "ok": true, "status": 200, "ts": 30_015 }),
        ]);

        let sock_path = runtime_dir.join("proxy-recorder-feed.sock");
        let token_path = runtime_dir.join("recorder-feed.token");
        fs::write(&token_path, "interleave-tok").unwrap();
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(
            runtime_dir.join(RECORDER_FEED_ENDPOINT_FILENAME),
            serde_json::to_vec(&RecorderFeedEndpoint {
                version: 1,
                transport: "unix".into(),
                address: sock_path.to_string_lossy().into_owned(),
                token_path: token_path.to_string_lossy().into_owned(),
            })
            .unwrap(),
        )
        .unwrap();

        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let max_ack = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let max_ack_srv = Arc::clone(&max_ack);
        let release_conn2 = Arc::new(tokio::sync::Notify::new());
        let release_conn2_srv = Arc::clone(&release_conn2);
        let srv = tokio::spawn(async move {
            let Ok((s1, _)) = listener.accept().await else {
                return;
            };
            let (mut r1, mut w1) = tokio::io::split(s1);
            let n1 = r1.read_u32().await.unwrap() as usize;
            let mut hs1 = vec![0u8; n1];
            r1.read_exact(&mut hs1).await.unwrap();
            let ready1 = json!({
                "version": 1, "ok": true, "instanceId": "proxy-interleave-1",
                "oldestAvailableSeq": 1, "lastAckedSeq": 0
            })
            .to_string();
            w1.write_all(&(ready1.len() as u32).to_be_bytes()).await.unwrap();
            w1.write_all(ready1.as_bytes()).await.unwrap();
            for f in &frames_conn1 {
                let b = f.to_string().into_bytes();
                w1.write_all(&(b.len() as u32).to_be_bytes()).await.unwrap();
                w1.write_all(&b).await.unwrap();
            }
            w1.flush().await.unwrap();
            while let Ok(Ok(n)) = tokio::time::timeout(Duration::from_secs(5), r1.read_u32()).await
            {
                let mut buf = vec![0u8; n as usize];
                if r1.read_exact(&mut buf).await.is_err() {
                    break;
                }
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                    if let Some(seq) = v["ack"].as_u64() {
                        max_ack_srv.fetch_max(seq, std::sync::atomic::Ordering::AcqRel);
                        if seq >= 5 {
                            break;
                        }
                    }
                }
            }
            release_conn2_srv.notified().await;
            drop((r1, w1));

            let Ok((s2, _)) = listener.accept().await else {
                return;
            };
            let (mut r2, mut w2) = tokio::io::split(s2);
            let n2 = r2.read_u32().await.unwrap() as usize;
            let mut hs2 = vec![0u8; n2];
            r2.read_exact(&mut hs2).await.unwrap();
            let hs2_val: serde_json::Value = serde_json::from_slice(&hs2).unwrap();
            assert_eq!(hs2_val["afterSeq"], 5);
            let ready2 = json!({
                "version": 1, "ok": true, "instanceId": "proxy-interleave-1",
                "oldestAvailableSeq": 1, "lastAckedSeq": 5
            })
            .to_string();
            w2.write_all(&(ready2.len() as u32).to_be_bytes()).await.unwrap();
            w2.write_all(ready2.as_bytes()).await.unwrap();
            for f in &frames_conn2 {
                let b = f.to_string().into_bytes();
                w2.write_all(&(b.len() as u32).to_be_bytes()).await.unwrap();
                w2.write_all(&b).await.unwrap();
            }
            w2.flush().await.unwrap();
            while let Ok(Ok(n)) = tokio::time::timeout(Duration::from_secs(10), r2.read_u32()).await
            {
                let mut buf = vec![0u8; n as usize];
                if r2.read_exact(&mut buf).await.is_err() {
                    break;
                }
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                    if let Some(seq) = v["ack"].as_u64() {
                        max_ack_srv.fetch_max(seq, std::sync::atomic::Ordering::AcqRel);
                        if seq >= 15 {
                            break;
                        }
                    }
                }
            }
        });

        let hub = Arc::new(CoreEventHub::new());
        let (notice_sub, _) = hub.subscribe(CoreEventFilter {
            events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
            ..Default::default()
        });
        let feeder = PactRecorderFeeder::start_with_sinks(
            cfg.clone(),
            Some(store.clone()),
            Some(hub.clone()),
        )
        .await
        .unwrap();
        let pact_records_path = cfg.hooks_root.join("pact_records.jsonl");

        // Connection 1: B1 commits & ACKs at 5; B2 commits above watermark while A stays open.
        let shutdown1 = CancellationToken::new();
        let h1 = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        let c1 = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            native_sink: nexus::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler: h1,
            core_events: Some(hub.clone()),
            feed_ready: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown: shutdown1.clone(),
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let count = fs::read_to_string(&pact_records_path)
                    .map(|s| s.lines().count())
                    .unwrap_or(0);
                if count >= 5 && max_ack.load(std::sync::atomic::Ordering::Acquire) == 5 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("B1 + B2 must commit 5 PACT records while ACK stays at watermark 5");
        let b_records_before_disconnect = fs::read_to_string(&pact_records_path).unwrap();
        assert!(
            !b_records_before_disconnect.contains("seen-turn-ex-b2"),
            "B2 must stitch onto seen-turn-ex-b1"
        );
        // Disconnect and construct a brand-new handler BEFORE A closes!
        shutdown1.cancel();
        let _ = c1.await;
        release_conn2.notify_one();

        let shutdown2 = CancellationToken::new();
        let h2 = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        let c2 = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            native_sink: nexus::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler: h2,
            core_events: Some(hub.clone()),
            feed_ready: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown: shutdown2.clone(),
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while max_ack.load(std::sync::atomic::Ordering::Acquire) < 15 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("replay of A + B2 must advance ACK to 15 without conflict");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = feeder.spool().stats().await.unwrap();
                if stats.pending_pieces == 0 && stats.pending_batches == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("spool drain");
        let all_records = fs::read_to_string(&pact_records_path).unwrap();
        let b_lines: Vec<&str> = all_records
            .lines()
            .filter(|l| l.contains(&sid_b.0))
            .collect();
        assert_eq!(
            b_lines.len(),
            5,
            "replaying B2 after disconnect before A closes must keep exact 5 PACT records for B1"
        );
        assert!(
            !all_records.contains("seen-turn-ex-b2"),
            "replayed B2 must NEVER mint a second seen-turn-ex-b2 identity"
        );
        assert_eq!(load_recorder_feed_cursor(&nexus_home).acked_seq, 15);
        shutdown2.cancel();
        let _ = c2.await;
        let _ = srv.await;

        // 3. Fail-closed on corrupt / missing / mismatched checkpoint with nonzero cursor:
        //    corrupt `proxy-recorder-feed-state.json` + leave nonzero `cursor.json` -> live
        //    client MUST refuse to resume, withhold ACK, and publish `proxy_feed_state_mismatch`.
        fs::write(runtime_dir.join(RECORDER_FEED_STATE_FILENAME), b"{corrupt json").unwrap();
        save_recorder_feed_cursor(
            &nexus_home,
            &RecorderFeedCursor {
                version: 1,
                instance_id: "proxy-interleave-1".into(),
                acked_seq: 15,
            },
        )
        .unwrap();
        let corrupt_handler = Arc::new(AdapterRegistryExchangeHandler::open(
            &nexus_home,
            nexus::harness_registry::builtin_model_exchange_adapters(),
        ));
        assert!(
            corrupt_handler
                .verify_watermark(&load_recorder_feed_cursor(&nexus_home))
                .is_err(),
            "corrupt checkpoint must fail closed"
        );

        let _ = fs::remove_file(&sock_path);
        let listener_fc = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let fc_srv = tokio::spawn(async move {
            if let Ok((s, _)) = listener_fc.accept().await {
                let (mut r, mut w) = tokio::io::split(s);
                if let Ok(n) = r.read_u32().await {
                    let mut buf = vec![0u8; n as usize];
                    let _ = r.read_exact(&mut buf).await;
                    let ready = json!({
                        "version": 1, "ok": true, "instanceId": "proxy-interleave-1",
                        "oldestAvailableSeq": 1, "lastAckedSeq": 15
                    })
                    .to_string();
                    let _ = w.write_all(&(ready.len() as u32).to_be_bytes()).await;
                    let _ = w.write_all(ready.as_bytes()).await;
                    let _ = w.flush().await;
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        });
        let shutdown_fc = CancellationToken::new();
        let fc_client = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            native_sink: nexus::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler: corrupt_handler,
            core_events: Some(hub.clone()),
            feed_ready: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown: shutdown_fc.clone(),
        });
        let saw_mismatch_notice = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let SubscriberDelivery::Frame { frame, .. } = notice_sub.next().await {
                    if frame.data["reason"] == "proxy_feed_state_mismatch" {
                        return true;
                    }
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(
            saw_mismatch_notice,
            "corrupt checkpoint with nonzero cursor must publish proxy_feed_state_mismatch notice"
        );
        shutdown_fc.cancel();
        let _ = fc_client.await;
        let _ = fc_srv.await;
        let _ = fs::remove_file(runtime_dir.join(RECORDER_FEED_STATE_FILENAME));
        let _ = fs::remove_file(runtime_dir.join(RECORDER_FEED_CURSOR_FILENAME));

        // 4. Atomic cross-path ownership race (`tokio::join!`):
        //    concurrent native (`WsSink`) + proxy (`chat_history::record` + `observe_seen_durable`)
        //    for the exact same `(session_id, clientMessageId)` with distinct `turnId`s MUST
        //    produce strictly ONE `chat_turn_owners` row and ONE PACT turn!
        let gw = nexus::daemon::gateway_stream_socket::GatewayStreamPublisher::new(64);
        gw.attach_core_events(hub.clone());
        gw.attach_daemon_pact_recorder(feeder.clone());
        let sink = nexus::daemon::services::ws_sink::WsSink::new(64, Some(store.clone()))
            .with_gateway_stream(gw);
        sink.attach_core_events(hub.clone());

        let race_cid = "cm_atomic_race_1";
        let native_fut = async {
            sink.emit(nexus_contracts::WsEvent::AgentUpdate {
                session_id: sid_race.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({
                    "turnId": "native-turn-race",
                    "pieceSeq": 1,
                    "clientMessageId": race_cid,
                    "text": "race prompt"
                }),
            })
            .await;
            sink.emit(nexus_contracts::WsEvent::AgentUpdate {
                session_id: sid_race.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({
                    "turnId": "native-turn-race",
                    "pieceSeq": 2,
                    "pieceCount": 2,
                    "clientMessageId": race_cid
                }),
            })
            .await;
        };
        let proxy_fut = async {
            let p1 = json!({
                "turnId": "seen-turn-ex-race",
                "pieceSeq": 1,
                "clientMessageId": race_cid,
                "text": "race prompt"
            });
            let d1 = nexus::daemon::chat_history::record(
                &store,
                &sid_race,
                AgentUpdateKind::UserInput,
                &p1,
                40_000,
                true,
                true,
            )
            .await
            .unwrap();
            if d1 == nexus::daemon::chat_history::Destination::Pact {
                let _ = feeder
                    .observe_seen_durable(
                        &store,
                        &sid_race,
                        AgentUpdateKind::UserInput,
                        &p1,
                        "ex-race",
                        1,
                        0,
                        None,
                        Some(40_000),
                    )
                    .await;
                let p2 = json!({
                    "turnId": "seen-turn-ex-race",
                    "pieceSeq": 2,
                    "pieceCount": 2,
                    "clientMessageId": race_cid
                });
                let d2 = nexus::daemon::chat_history::record(
                    &store,
                    &sid_race,
                    AgentUpdateKind::TurnEnd,
                    &p2,
                    40_001,
                    true,
                    true,
                )
                .await
                .unwrap();
                if d2 == nexus::daemon::chat_history::Destination::Pact {
                    let _ = feeder
                        .observe_seen_durable(
                            &store,
                            &sid_race,
                            AgentUpdateKind::TurnEnd,
                            &p2,
                            "ex-race",
                            1,
                            1,
                            None,
                            Some(40_001),
                        )
                        .await;
                }
            }
        };
        tokio::join!(native_fut, proxy_fut);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = feeder.spool().stats().await.unwrap();
                if stats.pending_pieces == 0 && stats.pending_batches == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("race spool drain");

        let race_owner_count: i64 = store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM chat_turn_owners WHERE session_id = ?1 AND client = ?2",
                libsql::params![sid_race.0.as_str(), race_cid],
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
            race_owner_count, 1,
            "concurrent native vs proxy claim must produce strictly one chat_turn_owners row"
        );
        let race_records: Vec<serde_json::Value> = fs::read_to_string(&pact_records_path)
            .unwrap()
            .lines()
            .filter(|l| l.contains(&sid_race.0))
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let distinct_race_turns: std::collections::BTreeSet<String> = race_records
            .iter()
            .filter_map(|r| {
                let doc: serde_json::Value =
                    serde_json::from_str(r["canonicalDoc"].as_str()?).ok()?;
                doc["data"]["turnId"].as_str().map(ToOwned::to_owned)
            })
            .collect();
        assert_eq!(
            distinct_race_turns.len(),
            1,
            "concurrent native vs proxy claim must write strictly one PACT turn, got {distinct_race_turns:?}"
        );
        feeder.shutdown().await;
    }

    #[tokio::test]
    async fn bus_turns_correlate_claude_codex_and_antigravity_seen_turns_without_backup_duplicates() {
        use std::collections::{BTreeSet, VecDeque};
        use std::sync::Mutex;

        use async_trait::async_trait;
        use nexus::daemon::delivery_confirmation::DeliveryConfirmationTracker;
        use nexus::daemon::proxy_control::recorder_feed::{
            AdapterRegistryExchangeHandler, CapturedProxyExchange, ProxyExchangeHandler,
        };
        use nexus::daemon::pty_transport::PtyTransport;
        use nexus::daemon::routing_turn_exec::RoutingTurnExec;
        use nexus_contracts::batch::{BatchCounts, BatchMessage, NexusBatch};
        use nexus_contracts::{
            AgentTurnExecutionPort, ContractError, EventSink, InjectError, InjectResult, Kind,
            MessageId, PortResult, RemoveRequest, RemoveResponse, Scope, SpawnRequest,
            SpawnResponse, WsEvent,
        };
        use nexus_common::{render_identified_input_for, render_injected_turn_for};
        use nexus_harness_codex::app_server::{
            spawn_codex_forwarder_scoped, AutoApprove, CodexAppServerClient,
            CodexAppServerTransport, CodexThreadScope,
        };

        #[derive(Clone, Default)]
        struct TestAcp {
            fail_next: Arc<Mutex<VecDeque<InjectError>>>,
        }
        #[async_trait]
        impl AgentTurnExecutionPort for TestAcp {
            async fn inject_turn(&self, _r: &SessionId, _b: &NexusBatch) -> PortResult<()> {
                Ok(())
            }
            async fn inject_turn_observed(
                &self,
                _r: &SessionId,
                _b: &NexusBatch,
                _events: Arc<dyn EventSink>,
                _accepted: WsEvent,
            ) -> InjectResult<()> {
                if let Some(err) = self.fail_next.lock().unwrap().pop_front() {
                    return Err(err);
                }
                Ok(())
            }
            async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
                unimplemented!()
            }
            async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
                unimplemented!()
            }
            async fn prompt(&self, _r: &SessionId, _text: String) -> PortResult<()> {
                Ok(())
            }
        }

        struct NoopSink;
        #[async_trait]
        impl EventSink for NoopSink {
            async fn emit(&self, _event: WsEvent) {}
        }

        let dir = tempfile::tempdir().unwrap();
        let nexus_home = dir.path().join("nexus-home");
        make_private_dir(&nexus_home);
        let fake_bin = dir.path().join("nexus-pact-recorder");
        let log_path = dir.path().join("events.log");
        write_fake_recorder_binary(&fake_bin, &log_path);
        let cfg = resolve_pact_writer_config_with_explicit_binary(&nexus_home, Some(fake_bin), None)
            .unwrap()
            .unwrap();
        let db = nexus_store::DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = Arc::new(db.compatibility_store());
        let hub = Arc::new(CoreEventHub::new());
        let feeder = PactRecorderFeeder::start_with_sinks(
            cfg.clone(),
            Some(store.clone()),
            Some(hub.clone()),
        )
        .await
        .unwrap();
        let gw = GatewayStreamPublisher::new(64);
        gw.attach_core_events(hub.clone());
        gw.attach_daemon_pact_recorder(feeder.clone());
        let ws_sink = nexus::daemon::services::ws_sink::WsSink::new(64, Some(store.clone()))
            .with_gateway_stream(gw);
        ws_sink.attach_core_events(hub.clone());

        let sid_claude = SessionId("s_bus_claude".into());
        let sid_codex = SessionId("s_bus_codex".into());
        let sid_agy = SessionId("s_bus_agy".into());
        seed_agent_session(&store, "a_bus_claude", &sid_claude, "bus-claude").await;
        seed_agent_session(&store, "a_bus_codex", &sid_codex, "bus-codex").await;
        seed_agent_session(&store, "a_bus_agy", &sid_agy, "bus-agy").await;

        // Bind Codex session to a minimal fake app-server socket + rollout file so RoutingTurnExec
        // routes Codex via CodexAppServerTransport (using render_identified_input_for) and confirms
        // delivery through the real Codex forwarder rollout tailer.
        let codex_sessions = dir.path().join("codex-sessions");
        fs::create_dir_all(&codex_sessions).unwrap();
        let codex_rollout = codex_sessions.join("rollout-thread-bus-1.jsonl");
        let init_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
        fs::write(
            &codex_rollout,
            format!(
                "{}\n",
                json!({"timestamp": init_ts, "type": "session_meta", "payload": {"id": "thread-bus-1"}})
            ),
        )
        .unwrap();
        let codex_rollout_for_srv = codex_rollout.clone();
        let codex_sock = dir.path().join("codex-app-server.sock");
        let codex_listener = tokio::net::UnixListener::bind(&codex_sock).unwrap();
        let codex_server = tokio::spawn(async move {
            use futures::{SinkExt, StreamExt};
            use std::io::Write as _;
            use tokio_tungstenite::accept_async;
            use tokio_tungstenite::tungstenite::Message;
            if let Ok((stream, _)) = codex_listener.accept().await {
                if let Ok(mut ws) = accept_async(stream).await {
                    let mut turn_seq = 0u64;
                    while let Some(Ok(Message::Text(txt))) = ws.next().await {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                            let Some(id) = v.get("id").cloned() else {
                                continue;
                            };
                            let method = v.get("method").and_then(|m| m.as_str()).unwrap_or("");
                            if method == "initialize" {
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": "0.1.0",
                                        "serverInfo": {"name": "fake-codex", "version": "0.1.0"},
                                        "capabilities": {}
                                    }
                                });
                                if ws.send(Message::Text(reply.to_string().into())).await.is_err() {
                                    break;
                                }
                            } else if method == "turn/start" {
                                turn_seq += 1;
                                let turn_id = format!("turn-codex-{turn_seq}");
                                let thread_id = v["params"]["threadId"]
                                    .as_str()
                                    .unwrap_or("thread-bus-1")
                                    .to_string();
                                let input_text = v["params"]["input"]
                                    .as_array()
                                    .and_then(|a| a.first())
                                    .and_then(|item| item.get("text"))
                                    .and_then(|t| t.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "turn": { "id": turn_id } }
                                });
                                if ws.send(Message::Text(reply.to_string().into())).await.is_err() {
                                    break;
                                }
                                let row_ts = nexus_common::time::format_rfc3339_ns(
                                    nexus_common::time::now_ns(),
                                );
                                let rollout_row = json!({
                                    "timestamp": row_ts,
                                    "type": "event_msg",
                                    "payload": {
                                        "type": "user_message",
                                        "id": format!("um-{turn_seq}"),
                                        "turn_id": turn_id,
                                        "thread_id": thread_id,
                                        "message": input_text
                                    }
                                });
                                if let Ok(mut fh) = fs::OpenOptions::new()
                                    .append(true)
                                    .open(&codex_rollout_for_srv)
                                {
                                    let _ = writeln!(fh, "{rollout_row}");
                                    let _ = fh.flush();
                                }
                                tokio::time::sleep(Duration::from_millis(250)).await;
                                let completed = json!({
                                    "jsonrpc": "2.0",
                                    "method": "turn/completed",
                                    "params": {
                                        "threadId": thread_id,
                                        "turnId": turn_id
                                    }
                                });
                                if ws.send(Message::Text(completed.to_string().into())).await.is_err() {
                                    break;
                                }
                            } else {
                                let reply = json!({"jsonrpc": "2.0", "id": id, "result": serde_json::Value::Null});
                                if ws.send(Message::Text(reply.to_string().into())).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        });
        let codex_transport = CodexAppServerTransport::new();
        let codex_client = Arc::new(
            CodexAppServerClient::connect(&codex_sock, "nexus-bus-test")
                .await
                .unwrap(),
        );
        codex_transport.bind(sid_codex.clone(), codex_client.clone(), "thread-bus-1".into());
        codex_transport.turn_tracker().set_rollout_source(
            "thread-bus-1",
            Some(codex_sessions.clone()),
            Some(codex_rollout.clone()),
        );
        let codex_forwarder = spawn_codex_forwarder_scoped(
            sid_codex.clone(),
            codex_client,
            Arc::new(NoopSink),
            Arc::new(AutoApprove),
            codex_transport.turn_tracker(),
            None,
            CodexThreadScope::bound("thread-bus-1", Some(codex_sessions)),
        );

        let tracker = Arc::new(DeliveryConfirmationTracker::new());
        let acp = TestAcp::default();
        let router = RoutingTurnExec::new(
            codex_transport,
            PtyTransport::default(),
            Arc::new(acp.clone()),
        )
        .with_delivery_confirmation(tracker.clone());

        let handler = AdapterRegistryExchangeHandler::new(
            nexus::harness_registry::builtin_model_exchange_adapters(),
        );

        let make_msg = |id: &str, kind: Kind, body: &str| BatchMessage {
            id: MessageId(id.into()),
            from: if kind == Kind::Human { "operator" } else { "peer" }.into(),
            kind,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: body.into(),
            truncated: false,
            auto_reply: false,
            relay: None,
            via: None,
            node: None,
        };
        let make_batch = |msgs: Vec<BatchMessage>| {
            let ids: Vec<MessageId> = msgs.iter().map(|m| m.id.clone()).collect();
            let count = msgs.len() as u32;
            NexusBatch {
                counts: BatchCounts {
                    dms: count as u32,
                    thread: 0,
                    total: count as u32,
                },
                dms: msgs,
                threads: vec![],
                dm_message_ids: ids.clone(),
                thread_message_ids: vec![],
                message_ids: ids,
            }
        };
        let prompt_refs_json = |sid: &SessionId| -> serde_json::Value {
            json!(tracker
                .recent_prompt_refs(&sid.0)
                .into_iter()
                .map(|r| json!({
                    "clientMessageId": r.client_message_id,
                    "textSha256": r.text_sha256,
                }))
                .collect::<Vec<_>>())
        };

        let run_seen_and_backup = |sid: SessionId,
                                   aid: &'static str,
                                   program: &'static str,
                                   ex_id: &'static str,
                                   path: &'static str,
                                   req_body: Vec<u8>,
                                   sse: &'static str,
                                   expected_cid: &'static str,
                                   backup_text: String,
                                   backup_reply: &'static str,
                                   ts_ms: i64| {
            let handler = &handler;
            let store = &store;
            let feeder = &feeder;
            let ws_sink = &ws_sink;
            let p_refs = prompt_refs_json(&sid);
            async move {
                let plan = handler.plan_exchange(&CapturedProxyExchange {
                    first_seq: 1,
                    last_seq: 5,
                    exchange_id: ex_id.into(),
                    binding_id: format!("b-{aid}"),
                    binding: json!({
                        "sessionId": sid.0,
                        "agentId": aid,
                        "program": program,
                    }),
                    attempt: 1,
                    method: "POST".into(),
                    path: path.into(),
                    query: String::new(),
                    request_headers: vec![("content-type".into(), "application/json".into())],
                    request_body: req_body,
                    step: None,
                    prompt_refs: p_refs,
                    hook_changes: Vec::new(),
                    before_headers: None,
                    before_body: None,
                    failed_attempts: Vec::new(),
                    status: Some(200),
                    response_headers: vec![("content-type".into(), "text/event-stream".into())],
                    response_chunks: vec![sse.as_bytes().to_vec()],
                    response_hook_outcomes: Vec::new(),
                    ok: true,
                    end_reason: None,
                    stopped_by_hook: false,
                    truncated: false,
                    ts_ms,
                });
                let user_piece = plan
                    .pieces
                    .iter()
                    .find(|p| p.kind == AgentUpdateKind::UserInput)
                    .expect("seen UserInput piece");
                assert_eq!(
                    user_piece.data["clientMessageId"].as_str(),
                    Some(expected_cid),
                    "{ex_id}: seen UserInput must carry {expected_cid}"
                );
                for (idx, piece) in plan.pieces.iter().enumerate() {
                    let dest = nexus::daemon::chat_history::record(
                        store,
                        &sid,
                        piece.kind,
                        &piece.data,
                        ts_ms + idx as i64,
                        true,
                        true,
                    )
                    .await
                    .unwrap();
                    assert_eq!(dest, nexus::daemon::chat_history::Destination::Pact);
                    feeder
                        .observe_seen_durable(
                            store,
                            &sid,
                            piece.kind,
                            &piece.data,
                            ex_id,
                            1,
                            idx,
                            None,
                            Some(ts_ms + idx as i64),
                        )
                        .await
                        .unwrap();
                }
                if let Some(commit) = plan.commit_state {
                    commit();
                }

                // Now emit the reported/backup native turn with the same clientMessageId;
                // chat_turn_owners must suppress it so zero backup duplicate lands in PACT.
                let backup_tid = format!("backup-{ex_id}");
                ws_sink
                    .emit(WsEvent::AgentUpdate {
                        session_id: sid.clone(),
                        kind: AgentUpdateKind::UserInput,
                        data: json!({
                            "turnId": backup_tid,
                            "pieceSeq": 1,
                            "clientMessageId": expected_cid,
                            "text": backup_text,
                        }),
                    })
                    .await;
                ws_sink
                    .emit(WsEvent::AgentUpdate {
                        session_id: sid.clone(),
                        kind: AgentUpdateKind::Text,
                        data: json!({
                            "turnId": backup_tid,
                            "pieceSeq": 2,
                            "clientMessageId": expected_cid,
                            "text": backup_reply,
                        }),
                    })
                    .await;
                ws_sink
                    .emit(WsEvent::AgentUpdate {
                        session_id: sid,
                        kind: AgentUpdateKind::TurnEnd,
                        data: json!({
                            "turnId": backup_tid,
                            "pieceSeq": 3,
                            "pieceCount": 3,
                            "clientMessageId": expected_cid,
                        }),
                    })
                    .await;
            }
        };

        // 1. Claude: 1-message plain DM -> 1 turn, zero backup duplicate.
        let claude_single_batch = make_batch(vec![make_msg(
            "m_claude_single",
            Kind::Human,
            "Reply with exact text: CLAUDE_ONE_OK",
        )]);
        let claude_single_event = WsEvent::AgentUpdate {
            session_id: sid_claude.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": "Reply with exact text: CLAUDE_ONE_OK",
                "source": "bus",
                "clientMessageId": "bus:m_claude_single",
            }),
        };
        router
            .inject_turn_observed(
                &sid_claude,
                &claude_single_batch,
                Arc::new(NoopSink),
                claude_single_event,
            )
            .await
            .unwrap();
        let claude_single_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [{ "role": "user", "content": "Reply with exact text: CLAUDE_ONE_OK" }]
        }))
        .unwrap();
        let claude_single_sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_c1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"CLAUDE_ONE_OK\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        run_seen_and_backup(
            sid_claude.clone(),
            "a_bus_claude",
            "claude",
            "ex-claude-1",
            "/v1/messages",
            claude_single_req,
            claude_single_sse,
            "bus:m_claude_single",
            "Reply with exact text: CLAUDE_ONE_OK".into(),
            "CLAUDE_ONE_OK",
            100_000,
        )
        .await;

        // 2. Claude: 2 messages at once -> 1 turn (bus:m_claude_b1,m_claude_b2).
        let claude_multi_batch = make_batch(vec![
            make_msg("m_claude_b1", Kind::Agent, "First part"),
            make_msg("m_claude_b2", Kind::Agent, "Second part"),
        ]);
        let claude_multi_text = render_injected_turn_for(&claude_multi_batch, &sid_claude.0);
        let claude_batch_ev = WsEvent::AgentUpdate {
            session_id: sid_claude.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": claude_multi_text,
                "source": "bus",
                "clientMessageId": "bus:m_claude_b1,m_claude_b2",
            }),
        };
        router
            .inject_turn_observed(
                &sid_claude,
                &claude_multi_batch,
                Arc::new(NoopSink),
                claude_batch_ev,
            )
            .await
            .unwrap();
        let claude_multi_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [
                { "role": "user", "content": "Reply with exact text: CLAUDE_ONE_OK" },
                { "role": "assistant", "content": "CLAUDE_ONE_OK" },
                { "role": "user", "content": claude_multi_text }
            ]
        }))
        .unwrap();
        let claude_multi_sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_c2\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"CLAUDE_BATCH_OK\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        run_seen_and_backup(
            sid_claude.clone(),
            "a_bus_claude",
            "claude",
            "ex-claude-2",
            "/v1/messages",
            claude_multi_req,
            claude_multi_sse,
            "bus:m_claude_b1,m_claude_b2",
            claude_multi_text.clone(),
            "CLAUDE_BATCH_OK",
            101_000,
        )
        .await;

        // 3. Claude: refused plain DM A (InjectError::Contract) then identical plain DM B ->
        //    stored as bus:m_claude_b, never bus:m_claude_a.
        acp.fail_next
            .lock()
            .unwrap()
            .push_back(InjectError::Contract(ContractError {
                code: -32004,
                message: "no adapter ready for session".into(),
            }));
        let dup_body = "Reply with exact text: SAME_BODY_OK";
        let dm_refused = make_batch(vec![make_msg("m_claude_a", Kind::Human, dup_body)]);
        let ev_refused = WsEvent::AgentUpdate {
            session_id: sid_claude.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": dup_body,
                "source": "bus",
                "clientMessageId": "bus:m_claude_a",
            }),
        };
        assert!(router
            .inject_turn_observed(&sid_claude, &dm_refused, Arc::new(NoopSink), ev_refused)
            .await
            .is_err());

        let dm_delivered = make_batch(vec![make_msg("m_claude_b", Kind::Human, dup_body)]);
        let ev_delivered = WsEvent::AgentUpdate {
            session_id: sid_claude.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": dup_body,
                "source": "bus",
                "clientMessageId": "bus:m_claude_b",
            }),
        };
        router
            .inject_turn_observed(&sid_claude, &dm_delivered, Arc::new(NoopSink), ev_delivered)
            .await
            .unwrap();
        let claude_retry_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [
                { "role": "user", "content": "Reply with exact text: CLAUDE_ONE_OK" },
                { "role": "assistant", "content": "CLAUDE_ONE_OK" },
                { "role": "user", "content": claude_multi_text },
                { "role": "assistant", "content": "CLAUDE_BATCH_OK" },
                { "role": "user", "content": dup_body }
            ]
        }))
        .unwrap();
        let claude_retry_sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_c3\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"SAME_BODY_OK\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        run_seen_and_backup(
            sid_claude.clone(),
            "a_bus_claude",
            "claude",
            "ex-claude-3",
            "/v1/messages",
            claude_retry_req,
            claude_retry_sse,
            "bus:m_claude_b",
            dup_body.into(),
            "SAME_BODY_OK",
            102_000,
        )
        .await;

        // 3b. Claude: two successful identical plain DMs with different IDs ->
        //     strictly two distinct turns, one for each ID, zero backup duplicates.
        let repeated_body = "Reply with exact text: REPEAT_PLAIN_OK";
        let repeat_first_batch = make_batch(vec![make_msg(
            "m_claude_repeat_first",
            Kind::Human,
            repeated_body,
        )]);
        let repeat_first_event = WsEvent::AgentUpdate {
            session_id: sid_claude.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": repeated_body,
                "source": "bus",
                "clientMessageId": "bus:m_claude_repeat_first",
            }),
        };
        router
            .inject_turn_observed(
                &sid_claude,
                &repeat_first_batch,
                Arc::new(NoopSink),
                repeat_first_event,
            )
            .await
            .unwrap();
        let repeat_second_batch = make_batch(vec![make_msg(
            "m_claude_repeat_second",
            Kind::Human,
            repeated_body,
        )]);
        let repeat_second_event = WsEvent::AgentUpdate {
            session_id: sid_claude.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": repeated_body,
                "source": "bus",
                "clientMessageId": "bus:m_claude_repeat_second",
            }),
        };
        router
            .inject_turn_observed(
                &sid_claude,
                &repeat_second_batch,
                Arc::new(NoopSink),
                repeat_second_event,
            )
            .await
            .unwrap();

        let claude_repeat_first_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [
                { "role": "user", "content": "Reply with exact text: CLAUDE_ONE_OK" },
                { "role": "assistant", "content": "CLAUDE_ONE_OK" },
                { "role": "user", "content": claude_multi_text },
                { "role": "assistant", "content": "CLAUDE_BATCH_OK" },
                { "role": "user", "content": dup_body },
                { "role": "assistant", "content": "SAME_BODY_OK" },
                { "role": "user", "content": repeated_body }
            ]
        }))
        .unwrap();
        let claude_repeat_first_sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_c4\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"REPEAT_PLAIN_OK\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        run_seen_and_backup(
            sid_claude.clone(),
            "a_bus_claude",
            "claude",
            "ex-claude-4",
            "/v1/messages",
            claude_repeat_first_req,
            claude_repeat_first_sse,
            "bus:m_claude_repeat_first",
            repeated_body.into(),
            "REPEAT_PLAIN_OK",
            102_500,
        )
        .await;

        let claude_repeat_second_req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "stream": true,
            "tools": [{ "name": "Bash", "input_schema": {} }],
            "messages": [
                { "role": "user", "content": "Reply with exact text: CLAUDE_ONE_OK" },
                { "role": "assistant", "content": "CLAUDE_ONE_OK" },
                { "role": "user", "content": claude_multi_text },
                { "role": "assistant", "content": "CLAUDE_BATCH_OK" },
                { "role": "user", "content": dup_body },
                { "role": "assistant", "content": "SAME_BODY_OK" },
                { "role": "user", "content": repeated_body },
                { "role": "assistant", "content": "REPEAT_PLAIN_OK" },
                { "role": "user", "content": repeated_body }
            ]
        }))
        .unwrap();
        let claude_repeat_second_sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_c5\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"REPEAT_PLAIN_OK\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        run_seen_and_backup(
            sid_claude.clone(),
            "a_bus_claude",
            "claude",
            "ex-claude-5",
            "/v1/messages",
            claude_repeat_second_req,
            claude_repeat_second_sse,
            "bus:m_claude_repeat_second",
            repeated_body.into(),
            "REPEAT_PLAIN_OK",
            102_800,
        )
        .await;

        // 4. Codex app-server: 1-message DM and 2-message batch -> 1 turn each, zero backup duplicates.
        let codex_single_batch = make_batch(vec![make_msg(
            "m_codex_single",
            Kind::Human,
            "Reply with exact text: CODEX_ONE_OK",
        )]);
        let codex_single_text = render_identified_input_for(&codex_single_batch, &sid_codex.0);
        let codex_single_event = WsEvent::AgentUpdate {
            session_id: sid_codex.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": codex_single_text,
                "source": "bus",
                "clientMessageId": "bus:m_codex_single",
            }),
        };
        router
            .inject_turn_observed(
                &sid_codex,
                &codex_single_batch,
                Arc::new(NoopSink),
                codex_single_event,
            )
            .await
            .unwrap();
        let codex_single_req = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "stream": true,
            "input": [{ "role": "user", "content": codex_single_text }],
            "tools": [{ "type": "function", "name": "shell" }]
        }))
        .unwrap();
        let codex_single_sse = concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_cx1\",\"model\":\"gpt-5.4\"}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"CODEX_ONE_OK\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\",\"usage\":{\"input_tokens\":10,\"output_tokens\":4}}}\n\n",
        );
        run_seen_and_backup(
            sid_codex.clone(),
            "a_bus_codex",
            "codex",
            "ex-codex-1",
            "/backend-api/codex/responses",
            codex_single_req,
            codex_single_sse,
            "bus:m_codex_single",
            codex_single_text.clone(),
            "CODEX_ONE_OK",
            103_000,
        )
        .await;

        let codex_multi_batch = make_batch(vec![
            make_msg("m_codex_b1", Kind::Agent, "Codex first"),
            make_msg("m_codex_b2", Kind::Agent, "Codex second"),
        ]);
        let codex_multi_text = render_identified_input_for(&codex_multi_batch, &sid_codex.0);
        let codex_batch_ev = WsEvent::AgentUpdate {
            session_id: sid_codex.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": codex_multi_text,
                "source": "bus",
                "clientMessageId": "bus:m_codex_b1,m_codex_b2",
            }),
        };
        router
            .inject_turn_observed(
                &sid_codex,
                &codex_multi_batch,
                Arc::new(NoopSink),
                codex_batch_ev,
            )
            .await
            .unwrap();
        let codex_multi_req = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "stream": true,
            "input": [
                { "role": "user", "content": codex_single_text },
                { "role": "assistant", "content": "CODEX_ONE_OK" },
                { "role": "user", "content": codex_multi_text }
            ],
            "tools": [{ "type": "function", "name": "shell" }]
        }))
        .unwrap();
        let codex_multi_sse = concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_cx2\",\"model\":\"gpt-5.4\"}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"CODEX_BATCH_OK\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\",\"usage\":{\"input_tokens\":14,\"output_tokens\":4}}}\n\n",
        );
        run_seen_and_backup(
            sid_codex.clone(),
            "a_bus_codex",
            "codex",
            "ex-codex-2",
            "/backend-api/codex/responses",
            codex_multi_req,
            codex_multi_sse,
            "bus:m_codex_b1,m_codex_b2",
            codex_multi_text,
            "CODEX_BATCH_OK",
            104_000,
        )
        .await;

        // 5. Antigravity: enclosing <USER_REQUEST> wrapper matches bus ref AND preserves full
        //    sent text in PACT, zero backup duplicate.
        let agy_dm = make_batch(vec![make_msg(
            "m_agy_single",
            Kind::Human,
            "Reply with exact text: AGY_ONE_OK",
        )]);
        let agy_ev = WsEvent::AgentUpdate {
            session_id: sid_agy.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": "Reply with exact text: AGY_ONE_OK",
                "source": "bus",
                "clientMessageId": "bus:m_agy_single",
            }),
        };
        router
            .inject_turn_observed(&sid_agy, &agy_dm, Arc::new(NoopSink), agy_ev)
            .await
            .unwrap();
        let agy_wire_text = "<USER_REQUEST>\nReply with exact text: AGY_ONE_OK\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 12:00.\n</ADDITIONAL_METADATA>";
        let agy_req = serde_json::to_vec(&json!({
            "model": "gemini-2.5-pro",
            "contents": [{ "role": "user", "parts": [{ "text": agy_wire_text }] }]
        }))
        .unwrap();
        let agy_sse = concat!(
            "data: {\"response\":{\"modelVersion\":\"gemini-2.5-pro\",\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"AGY_ONE_OK\"}]},\"finishReason\":\"STOP\"}]}}\n\n"
        );
        run_seen_and_backup(
            sid_agy.clone(),
            "a_bus_agy",
            "agy",
            "ex-agy-1",
            "/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse",
            agy_req,
            agy_sse,
            "bus:m_agy_single",
            "Reply with exact text: AGY_ONE_OK".into(),
            "AGY_ONE_OK",
            105_000,
        )
        .await;

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = feeder.spool().stats().await.unwrap();
                if stats.pending_pieces == 0 && stats.pending_batches == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("spool drain");

        let pact_records_path = cfg.hooks_root.join("pact_records.jsonl");
        let all_records: Vec<serde_json::Value> = fs::read_to_string(&pact_records_path)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let turns_for = |sid: &SessionId| -> BTreeSet<String> {
            let needle = format!("|{}|", sid.0);
            all_records
                .iter()
                .filter_map(|r| {
                    if !r["recordId"].as_str()?.contains(&needle) {
                        return None;
                    }
                    let doc: serde_json::Value =
                        serde_json::from_str(r["canonicalDoc"].as_str()?).ok()?;
                    doc["data"]["turnId"].as_str().map(ToOwned::to_owned)
                })
                .collect()
        };
        assert_eq!(
            turns_for(&sid_claude),
            BTreeSet::from([
                "seen-turn-ex-claude-1".to_string(),
                "seen-turn-ex-claude-2".to_string(),
                "seen-turn-ex-claude-3".to_string(),
                "seen-turn-ex-claude-4".to_string(),
                "seen-turn-ex-claude-5".to_string(),
            ]),
            "Claude must have strictly 5 seen turns (including two identical plain DMs with distinct IDs) and zero backup duplicates"
        );
        assert_eq!(
            turns_for(&sid_codex),
            BTreeSet::from([
                "seen-turn-ex-codex-1".to_string(),
                "seen-turn-ex-codex-2".to_string(),
            ]),
            "Codex must have strictly 2 seen turns and zero backup duplicates"
        );
        assert_eq!(
            turns_for(&sid_agy),
            BTreeSet::from(["seen-turn-ex-agy-1".to_string()]),
            "Antigravity must have strictly 1 seen turn and zero backup duplicates"
        );
        let agy_needle = format!("|{}|", sid_agy.0);
        let agy_user_text = all_records
            .iter()
            .find_map(|r| {
                if !r["recordId"].as_str()?.contains(&agy_needle) {
                    return None;
                }
                let doc: serde_json::Value =
                    serde_json::from_str(r["canonicalDoc"].as_str()?).ok()?;
                if doc["kind"].as_str() == Some("user_input") {
                    doc["data"]["text"].as_str().map(ToOwned::to_owned)
                } else {
                    None
                }
            })
            .expect("Antigravity UserInput record in PACT");
        assert_eq!(
            agy_user_text, agy_wire_text,
            "Antigravity PACT UserInput must preserve full verbatim text as sent"
        );

        codex_forwarder.abort();
        codex_server.abort();
        feeder.shutdown().await;
    }
}
