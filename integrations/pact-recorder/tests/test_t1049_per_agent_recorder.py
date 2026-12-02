# SPDX-License-Identifier: Apache-2.0
"""T-1049 Parts A & B: per-agent single .pact file, no 32 MiB rotation, off-path maintenance, s-0 partial reads."""

from __future__ import annotations

import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from nexus_pact_recorder.protocol import RecorderError
from test_hook_codec import BINDING, GENERATION, event
from test_hook_runner import request as hook_request
from test_native import WriterProxy


def _binding(agent_id: str, session_id: str, gateway: str = BINDING["gateway"]) -> dict:
    return {"gateway": gateway, "agentId": agent_id, "sessionId": session_id}


def _event_for(binding: dict, invocation: str, document: dict | None = None, runtime: str | None = None) -> dict:
    return {
        "protocol": "nexus.agent-hook/v1",
        "invocationId": invocation,
        "binding": {
            "agentId": binding["agentId"],
            "runtimeId": runtime or f"rt-{binding['sessionId']}",
            "sessionId": binding["sessionId"],
        },
        "document": document or {"kind": "text", "data": {"text": f"{binding['sessionId']}:{invocation}"}},
    }


class T1049PerAgentRecorderTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "hooks"

    def test_part_a_segment_rotation_disabled_by_default(self):
        from nexus_pact_recorder import hook_storage
        from nexus_pact_recorder.hook_runner import HookLaneRecorder
        from egregore.nexus.hooks import HookEvent

        self.assertIsNone(hook_storage.DEFAULT_MAX_SEGMENT_BYTES)

        owner = HookLaneRecorder(self.root, BINDING["gateway"], GENERATION)
        self.addCleanup(owner.close)
        for i in range(6):
            blob = random.Random(i).randbytes(16_384).hex()
            ev = _event_for(BINDING, f"big-{i}", {"kind": "text", "data": {"text": blob}})
            reply = owner.observe(HookEvent.from_request(hook_request(ev)))
            self.assertEqual(reply.to_wire(), {"action": "continue"})
        owner.close()

        agent_dirs = [p for p in self.root.iterdir() if p.is_dir() and p.name.startswith("nexus_agent_")]
        self.assertEqual(len(agent_dirs), 1)
        agent_dir = agent_dirs[0]
        self.assertFalse((agent_dir / "segments.json").exists())
        self.assertFalse((agent_dir / "rotation.json").exists())
        pact_files = sorted(p.name for p in (agent_dir / "pact").glob("*.pact"))
        self.assertEqual(pact_files, ["agent.pact"])

    def test_part_b_one_pact_per_agent_isolates_interleaved_sessions_and_retries(self):
        from nexus_pact_recorder.hook_codec import agent_recording_identity
        from nexus_pact_recorder.hook_history import read_history, read_status
        from nexus_pact_recorder.hook_runner import HookLaneRecorder
        from nexus_pact_recorder.hook_storage import AgentHookRecorder
        from egregore.nexus.hooks import HookEvent

        b_a1_s1 = _binding("agent-alpha", "session-1")
        b_a1_s2 = _binding("agent-alpha", "session-2")
        b_a2_s1 = _binding("agent-beta", "session-1")

        owner = HookLaneRecorder(self.root, BINDING["gateway"], GENERATION)
        self.addCleanup(owner.close)

        ev_a1_s1_1 = _event_for(b_a1_s1, "inv-1")
        ev_a1_s2_1 = _event_for(b_a1_s2, "inv-1")  # Same invocationId in different session must not collide
        ev_a1_s1_2 = _event_for(
            b_a1_s1,
            "inv-2",
            {"kind": "tool_call", "data": {"id": "big", "output": "🦀" * 60_000}},
        )
        ev_a1_s2_2 = _event_for(b_a1_s2, "inv-2")
        ev_a2_s1_1 = _event_for(b_a2_s1, "inv-1")

        # Interleave two sessions of agent-alpha plus a second agent-beta.
        for ev, cp in (
            (ev_a1_s1_1, "cp-s1-1"),
            (ev_a1_s2_1, "cp-s2-1"),
            (ev_a1_s1_2, "cp-s1-2"),
            (ev_a2_s1_1, "cp-b1-1"),
            (ev_a1_s2_2, "cp-s2-2"),
        ):
            res = owner.observe_batch([HookEvent.from_request(hook_request(ev))], checkpoint=cp)
            self.assertEqual(res, {"action": "continue", "count": 1})

        # Two agents -> 2 open writers (NOT 3!), and 2 agent directories on disk.
        self.assertEqual(owner.open_lane_count, 2)
        agent_dirs = sorted(p.name for p in self.root.iterdir() if p.is_dir())
        self.assertEqual(
            agent_dirs,
            sorted([
                agent_recording_identity(BINDING["gateway"], "agent-alpha"),
                agent_recording_identity(BINDING["gateway"], "agent-beta"),
            ]),
        )

        # Exact retry of session-1's first event AFTER session-2 wrote in between must succeed idempotently!
        retry_res = owner.observe_batch([HookEvent.from_request(hook_request(ev_a1_s1_1))], checkpoint="cp-s1-1")
        self.assertEqual(retry_res, {"action": "continue", "count": 1})

        # Exact retry of session-1's second event (where rev-1 belonged to session-2!) must also succeed!
        retry_res2 = owner.observe_batch([HookEvent.from_request(hook_request(ev_a1_s1_2))], checkpoint="cp-s1-2")
        self.assertEqual(retry_res2, {"action": "continue", "count": 1})

        # Mutated retry must still fail closed with idempotency_conflict.
        bad = _event_for(b_a1_s1, "inv-1", {"kind": "text", "data": {"text": "tampered"}})
        with self.assertRaises(RecorderError) as caught:
            owner.observe_batch([HookEvent.from_request(hook_request(bad))], checkpoint="cp-s1-1")
        self.assertEqual(caught.exception.code, "idempotency_conflict")
        owner.close()

        # Verify manifest v5 shape on agent-alpha.
        alpha_dir = self.root / agent_recording_identity(BINDING["gateway"], "agent-alpha")
        manifest = json.loads((alpha_dir / "manifest.json").read_text())
        self.assertEqual(manifest["version"], 5)
        self.assertEqual(manifest["agent_id"], "agent-alpha")
        self.assertEqual(manifest["gateway"], BINDING["gateway"])
        self.assertEqual(manifest["branch_id"], "main")
        self.assertEqual(manifest["native_path"], str(alpha_dir / "pact" / "agent.pact"))

        # Verify per-session read_history and read_status are strictly isolated.
        s1_page = read_history(self.root, b_a1_s1, {"cursor": None, "direction": "after", "limit": 10})
        s2_page = read_history(self.root, b_a1_s2, {"cursor": None, "direction": "after", "limit": 10})
        b1_page = read_history(self.root, b_a2_s1, {"cursor": None, "direction": "after", "limit": 10})
        self.assertEqual([r.get("hook", r["record"]["payload"].get("event")) for r in s1_page["records"]], [ev_a1_s1_1, ev_a1_s1_2])
        self.assertEqual([r.get("hook", r["record"]["payload"].get("event")) for r in s2_page["records"]], [ev_a1_s2_1, ev_a1_s2_2])
        self.assertEqual([r.get("hook", r["record"]["payload"].get("event")) for r in b1_page["records"]], [ev_a2_s1_1])

        # Verify cursor pagination works within a single session without leaking other sessions.
        p1 = read_history(self.root, b_a1_s1, {"cursor": None, "direction": "before", "limit": 1})
        self.assertTrue(p1["has_before"])
        self.assertFalse(p1["has_after"])
        self.assertEqual(p1["records"][0]["hook"], ev_a1_s1_2)
        p0 = read_history(self.root, b_a1_s1, {"cursor": p1["before"], "direction": "before", "limit": 1})
        self.assertFalse(p0["has_before"])
        self.assertEqual(p0["records"][0]["record"]["payload"]["event"], ev_a1_s1_1)

        # Verify per-session read_status resolves each session's own latest receipt & checkpoint.
        st_s1 = read_status(self.root, b_a1_s1)
        st_s2 = read_status(self.root, b_a1_s2)
        st_s3 = read_status(self.root, _binding("agent-alpha", "session-never-written"))
        self.assertEqual(st_s1["receipt"]["checkpoint"], "cp-s1-2")
        self.assertEqual(st_s2["receipt"]["checkpoint"], "cp-s2-2")
        self.assertIsNone(st_s3["receipt"])

        # Reopen directly with AgentHookRecorder and verify crash-recovery pending.json for a new session.
        b_a1_s3 = _binding("agent-alpha", "session-3")
        ev_a1_s3_1 = _event_for(b_a1_s3, "inv-1")
        rec = AgentHookRecorder.open(self.root, BINDING["gateway"], "agent-alpha", GENERATION, create=False)
        self.addCleanup(rec.close)
        rec.record(b_a1_s3, ev_a1_s3_1, checkpoint="cp-s3-1")
        rec.close()
        self.assertEqual(read_status(self.root, b_a1_s3)["receipt"]["checkpoint"], "cp-s3-1")

    def test_part_b_reads_part_c_imported_branch_via_session_branches_map(self):
        import pactree
        from nexus_pact_recorder.hook_codec import agent_recording_identity, source_identity
        from nexus_pact_recorder.hook_history import read_history, read_status
        from nexus_pact_recorder.hook_storage import AgentHookRecorder, HookRecorder
        from nexus_pact_recorder.storage import atomic_json

        # Record live session s_live into agent.pact (branch "main") and a legacy session s_migrated.
        b_live = _binding("agent-gamma", "session-live")
        b_imported = _binding("agent-gamma", "session-migrated")

        agent_rec = AgentHookRecorder.open(self.root, BINDING["gateway"], "agent-gamma", GENERATION, create=True)
        ev_live = _event_for(b_live, "live-1")
        agent_rec.record(b_live, ev_live, checkpoint="cp-live")
        agent_rec.close()

        # Simulate Part C: create a separate branch in agent.pact (or use open_handle + mocked branch
        # resolution if pactree CLI isn't installed; test real branch read via manifest session_branches).
        # First create a second session in its own legacy v4 file so we have real encoded records.
        legacy_root = Path(self.temp.name) / "legacy-import-src"
        leg = HookRecorder.open(legacy_root, b_imported, GENERATION, create=True)
        ev_imp = _event_for(b_imported, "imp-1")
        leg.record(ev_imp, checkpoint="cp-imp")
        leg_path = leg.recorder.path
        leg.close()

        # Use PACT's real native Python API (or fallback test branch) — verify branch_id != "main" works.
        # In pactree, open_append_writer requires an existing branch; check if ContextTree can create a branch
        # offline (Part C runs offline!) and save a multi-branch PACTBIN2 file.
        agent_dir = self.root / agent_recording_identity(BINDING["gateway"], "agent-gamma")
        agent_pact = agent_dir / "pact" / "agent.pact"
        manifest_path = agent_dir / "manifest.json"
        manifest = json.loads(manifest_path.read_text())

        # Create a real non-'main' branch by wrapping open_handle to simulate a Part C imported branch
        # backed by the real legacy .pact file (preserving real PACTBIN2 read semantics).
        actual_open_handle = pactree.open_handle
        src_imported = source_identity(b_imported)
        manifest["session_branches"] = {src_imported: "imported_main_2"}
        atomic_json(manifest_path, manifest)

        class ImportedBranchHandle:
            def __init__(self, inner):
                self._inner = inner

            def info(self):
                d = dict(self._inner.info())
                d["branch_id"] = "imported_main_2"
                d["source_file_identity"] = manifest["file_identity"]
                return d

            def extensions(self, **kwargs):
                page = dict(self._inner.extensions(**kwargs))
                page["branch_id"] = "imported_main_2"
                new_rows = []
                for row in page["rows"]:
                    r = dict(row)
                    r["branch_id"] = "imported_main_2"
                    if r["record"].get("kind") == "pactree.append.receipt.v1":
                        rec_copy = dict(r["record"])
                        pl = dict(rec_copy["payload"])
                        pl["branch_id"] = "imported_main_2"
                        pl["file_identity"] = manifest["file_identity"]
                        rec_copy["payload"] = pl
                        r["record"] = rec_copy
                    new_rows.append(r)
                page["rows"] = new_rows
                return page

            def extension(self, record_id, **kwargs):
                row = dict(self._inner.extension(record_id, **kwargs))
                row["branch_id"] = "imported_main_2"
                return row

            def close(self):
                return self._inner.close()

        def spy_open_handle(path, branch_id=None):
            if str(path) == str(agent_pact) and branch_id == "imported_main_2":
                return ImportedBranchHandle(actual_open_handle(leg_path, "main"))
            return actual_open_handle(path, branch_id)

        with patch.object(pactree, "open_handle", side_effect=spy_open_handle):
            imp_page = read_history(self.root, b_imported, {"cursor": None, "direction": "before", "limit": 10})
            # Wire response projects branch tokens to "main" so unmodified Gateway directReader.ts
            # accepts Part C imported branches with zero Gateway changes.
            self.assertEqual(imp_page["nativeVersion"]["branchId"], "main")
            self.assertEqual(len(imp_page["records"]), 1)
            self.assertEqual(imp_page["records"][0]["branch_id"], "main")
            self.assertEqual(imp_page["records"][0]["record"]["payload"]["event"], ev_imp)

            # Cursor pagination over an imported branch also works seamlessly.
            imp_older = read_history(self.root, b_imported, {"cursor": imp_page["before"], "direction": "before", "limit": 10})
            self.assertEqual(imp_older["records"], [])
            self.assertFalse(imp_older["has_before"])

            imp_status = read_status(self.root, b_imported)
            self.assertEqual(imp_status["nativeVersion"]["branchId"], "imported_main_2")
            self.assertEqual(imp_status["receipt"]["version"]["branch_id"], "imported_main_2")
            self.assertEqual(imp_status["receipt"]["checkpoint"], "cp-imp")

            live_page = read_history(self.root, b_live, {"cursor": None, "direction": "before", "limit": 10})
            self.assertEqual(live_page["nativeVersion"]["branchId"], "main")
            self.assertEqual(live_page["records"][0]["record"]["payload"]["event"], ev_live)

        # Fail-closed guard (P2 #3): writing new events to a session mapped to a non-'main' imported
        # branch must fail closed with binding_mismatch rather than silently splitting onto 'main'.
        rec_guard = AgentHookRecorder.open(self.root, BINDING["gateway"], "agent-gamma", GENERATION, create=False)
        self.addCleanup(rec_guard.close)
        with self.assertRaises(RecorderError) as caught:
            rec_guard.record(b_imported, _event_for(b_imported, "imp-write-attempt"))
        self.assertEqual(caught.exception.code, "binding_mismatch")
        # Live sessions on 'main' in the same agent file still write cleanly.
        rec_guard.record(b_live, _event_for(b_live, "live-2"), checkpoint="cp-live-2")
        rec_guard.close()

    def test_part_b_legacy_v4_readonly_fallback_coexists_with_per_agent_v5(self):
        from nexus_pact_recorder.hook_history import read_history, read_status
        from nexus_pact_recorder.hook_storage import AgentHookRecorder, HookRecorder

        b_old = _binding("agent-delta", "session-legacy")
        b_new = _binding("agent-delta", "session-v5")

        # Write a legacy v4 recording (with explicit rotation to exercise rotated legacy fallback too!).
        leg = HookRecorder.open(self.root, b_old, GENERATION, create=True, max_segment_bytes=16_384)
        ev_old_1 = _event_for(b_old, "old-1", {"kind": "text", "data": {"text": random.Random(1).randbytes(16_384).hex()}})
        ev_old_2 = _event_for(b_old, "old-2")
        leg.record(ev_old_1, checkpoint="cp-old-1")
        leg.record(ev_old_2, checkpoint="cp-old-2")
        leg.close()

        # Write a new v5 per-agent session for the SAME agentId.
        rec = AgentHookRecorder.open(self.root, BINDING["gateway"], "agent-delta", GENERATION, create=True)
        ev_new_1 = _event_for(b_new, "new-1")
        rec.record(b_new, ev_new_1, checkpoint="cp-new-1")
        rec.close()

        # Both legacy v4 session and new v5 session read cleanly through read_history & read_status!
        old_page = read_history(self.root, b_old, {"cursor": None, "direction": "after", "limit": 10})
        self.assertEqual([r.get("hook", r["record"]["payload"].get("event")) for r in old_page["records"]], [ev_old_1, ev_old_2])
        self.assertEqual(read_status(self.root, b_old)["receipt"]["checkpoint"], "cp-old-2")

        new_page = read_history(self.root, b_new, {"cursor": None, "direction": "after", "limit": 10})
        self.assertEqual([r["record"]["payload"]["event"] for r in new_page["records"]], [ev_new_1])
        self.assertEqual(read_status(self.root, b_new)["receipt"]["checkpoint"], "cp-new-1")

    def test_part_a_off_path_maintenance_compacts_without_blocking_write_path(self):
        import pactree
        from nexus_pact_recorder.hook_codec import agent_recording_identity
        from nexus_pact_recorder.hook_history import read_history, read_status
        from nexus_pact_recorder.hook_maintenance import maintain_agent_recording
        from nexus_pact_recorder.hook_runner import HookLaneRecorder
        from egregore.nexus.hooks import HookEvent

        b1 = _binding("agent-maint", "session-1")
        b2 = _binding("agent-maint", "session-2")
        b_other = _binding("agent-other", "session-1")

        maintain_spy = Mock(side_effect=AssertionError("write path must never call maintain()"))
        actual_open = pactree.open_append_writer

        def spy_open(*args, **kwargs):
            native = actual_open(*args, **kwargs)
            return WriterProxy(native, maintain=maintain_spy)

        owner = HookLaneRecorder(self.root, BINDING["gateway"], GENERATION, maintenance_enabled=False)
        self.addCleanup(owner.close)
        with patch.object(pactree, "open_append_writer", side_effect=spy_open):
            # Write > 16 commits across 2 sessions to cross PACT's max_hot_segments=16 threshold.
            for i in range(20):
                b = b1 if i % 2 == 0 else b2
                ev = _event_for(b, f"m-{i}", {"kind": "text", "data": {"text": f"msg-{i}-" + ("a" * 512)}})
                owner.observe(HookEvent.from_request(hook_request(ev)))
            owner.observe(HookEvent.from_request(hook_request(_event_for(b_other, "other-1"))))

        maintain_spy.assert_not_called()

        # While HookLaneRecorder holds agent-maint open, off-path maintenance must return locked without blocking.
        rec_id = agent_recording_identity(BINDING["gateway"], "agent-maint")
        locked = maintain_agent_recording(self.root, rec_id)
        self.assertEqual(locked["status"], "locked")

        # Release ONLY agent-maint (agent-other stays open!).
        self.assertTrue(owner.release_agent("agent-maint"))
        self.assertEqual(owner.open_lane_count, 1)  # agent-other still open!

        # Pin a live read handle before off-path maintenance to verify atomic swap leaves pinned readers intact.
        agent_pact = self.root / rec_id / "pact" / "agent.pact"
        pinned = pactree.open_handle(agent_pact, "main")
        self.addCleanup(pinned.close)

        # Refuse maintenance if pending.json exists.
        pending_path = self.root / rec_id / "pending.json"
        pending_path.write_text('{"version":1}', encoding="utf-8")
        os.chmod(pending_path, 0o600)
        skipped_pending = maintain_agent_recording(self.root, rec_id)
        self.assertEqual(skipped_pending["status"], "pending_journal")
        pending_path.unlink()

        # Run real off-path maintenance via PACT's own writer.maintain()!
        report = maintain_agent_recording(self.root, rec_id)
        self.assertEqual(report["status"], "maintained")
        self.assertTrue(report["report"]["needed"], report)
        self.assertTrue(report["report"]["repacked"], report)
        self.assertEqual(agent_pact.stat().st_mode & 0o777, 0o600)

        # Pinned reader still reads cleanly from the old inode.
        self.assertEqual(pinned.info()["revision"], 20)
        pinned.close()

        # Both sessions' histories and statuses survive compaction intact, and live writes resume!
        self.assertEqual(len(read_history(self.root, b1, {"cursor": None, "direction": "after", "limit": 50})["records"]), 10)
        self.assertEqual(len(read_history(self.root, b2, {"cursor": None, "direction": "after", "limit": 50})["records"]), 10)
        self.assertEqual(read_status(self.root, b1)["receipt"]["version"]["revision"], "19")
        self.assertEqual(read_status(self.root, b2)["receipt"]["version"]["revision"], "20")

        # Live writes resume seamlessly on the compacted file.
        ev_post = _event_for(b1, "post-maint")
        owner.observe(HookEvent.from_request(hook_request(ev_post)))
        owner.close()
        self.assertEqual(len(read_history(self.root, b1, {"cursor": None, "direction": "after", "limit": 50})["records"]), 11)

        # Verify standalone CLI entrypoint also succeeds cleanly on idle root.
        cli = subprocess.run(
            [sys.executable, "-B", "-m", "nexus_pact_recorder.hook_maintenance", "--root", str(self.root), "--recording-id", rec_id],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(cli.returncode, 0, cli.stderr)
        cli_doc = json.loads(cli.stdout)
        self.assertEqual(cli_doc["status"], "maintained")

    def test_partial_read_s0_guard_never_calls_full_file_apis_on_write_or_history_paths(self):
        import pactree
        from pactree import file as pact_file
        from nexus_pact_recorder.hook_history import read_history, read_status
        from nexus_pact_recorder.hook_runner import HookLaneRecorder
        from egregore.nexus.hooks import HookEvent

        b1 = _binding("agent-s0", "session-1")
        b2 = _binding("agent-s0", "session-2")

        def forbidden(name):
            def _boom(*args, **kwargs):
                raise AssertionError(f"forbidden full-file read API called: {name}")
            return _boom

        with (
            patch.object(pact_file, "info", side_effect=forbidden("pactree.file.info")),
            patch.object(pactree.pactree_engine, "_pact_file_info", side_effect=forbidden("_pact_file_info")),
            patch.object(pactree, "open", side_effect=forbidden("pactree.open")),
            patch.object(pactree, "open_pact", side_effect=forbidden("pactree.open_pact")),
            patch.object(pactree, "open_head_fast", side_effect=forbidden("pactree.open_head_fast")),
            patch.object(pact_file, "open_head_fast", side_effect=forbidden("pactree.file.open_head_fast")),
        ):
            owner = HookLaneRecorder(self.root, BINDING["gateway"], GENERATION)
            self.addCleanup(owner.close)
            for i in range(6):
                b = b1 if i % 2 == 0 else b2
                owner.observe(HookEvent.from_request(hook_request(_event_for(b, f"s0-{i}"))))
            owner.close()

            # Reopen and append again.
            owner2 = HookLaneRecorder(self.root, BINDING["gateway"], GENERATION)
            self.addCleanup(owner2.close)
            owner2.observe(HookEvent.from_request(hook_request(_event_for(b1, "s0-after-reopen"))))
            owner2.close()

            agent_dirs = [p for p in self.root.iterdir() if p.is_dir() and p.name.startswith("nexus_agent_")]
            self.assertEqual(len(agent_dirs), 1)

            # Read history + paginate + read status for both sessions.
            p1 = read_history(self.root, b1, {"cursor": None, "direction": "before", "limit": 2})
            self.assertEqual(len(p1["records"]), 2)
            p1_older = read_history(self.root, b1, {"cursor": p1["before"], "direction": "before", "limit": 10})
            self.assertEqual(len(p1_older["records"]), 2)
            p2 = read_history(self.root, b2, {"cursor": None, "direction": "after", "limit": 10})
            self.assertEqual(len(p2["records"]), 3)
            self.assertIsNotNone(read_status(self.root, b1)["receipt"])
            self.assertIsNotNone(read_status(self.root, b2)["receipt"])

    def test_worker_internal_maintenance_scheduler_p2_invariants(self):
        """Worker-internal OffPathMaintenanceManager: non-blocking, P2 #1 wait on close, P2 #2 status-gated reset."""
        import io
        from nexus_pact_recorder.hook_runner import HookLaneRecorder
        from egregore.nexus.hooks import HookEvent

        now = [100.0]
        spawned_cmds: list[list[str]] = []
        fake_procs: list[FakeProc] = []

        class FakeProc:
            def __init__(self, payload: dict, returncode: int = 0, *, ignore_terminate: bool = False):
                self._payload = payload
                self._final_rc = returncode
                self._rc: int | None = None
                self._ignore_terminate = ignore_terminate
                self.terminated = False
                self.killed = False
                self.waited_after_exit = False
                self.stdout = io.BytesIO(json.dumps(payload).encode("utf-8") + b"\n")

            def finish(self):
                self._rc = self._final_rc

            def poll(self):
                return self._rc

            def terminate(self):
                self.terminated = True
                if not self._ignore_terminate:
                    self._rc = -15

            def kill(self):
                self.killed = True
                self._rc = -9

            def wait(self, timeout=None):
                if self._rc is None:
                    raise subprocess.TimeoutExpired(cmd="fake", timeout=timeout or 0)
                self.waited_after_exit = True
                return self._rc

        next_proc_factory: list = []

        def fake_spawn(cmd: list[str]):
            spawned_cmds.append(cmd)
            proc = next_proc_factory.pop(0)()
            fake_procs.append(proc)
            return proc

        owner = HookLaneRecorder(
            self.root,
            BINDING["gateway"],
            GENERATION,
            maintenance_enabled=True,
            maintenance_min_commits=2,
            maintenance_idle_secs=5.0,
            maintenance_min_interval_secs=60.0,
            maintenance_timeout_secs=300.0,
            maintenance_clock=lambda: now[0],
            maintenance_spawn=fake_spawn,
        )
        self.addCleanup(owner.close)

        b_a = _binding("agent-sched-a", "s1")
        b_b = _binding("agent-sched-b", "s1")
        owner.observe(HookEvent.from_request(hook_request(_event_for(b_a, "a-1"))))
        owner.observe(HookEvent.from_request(hook_request(_event_for(b_a, "a-2"))))
        owner.observe(HookEvent.from_request(hook_request(_event_for(b_b, "b-1"))))

        # Not idle yet -> nothing scheduled.
        self.assertIsNone(owner.maybe_schedule_maintenance())
        self.assertEqual(len(spawned_cmds), 0)

        # Advance past idle_secs; first child returns status="locked" (P2 #2: must NOT reset commits!).
        now[0] += 6.0
        next_proc_factory.append(lambda: FakeProc({"version": 1, "status": "locked", "report": None}, 0))
        scheduled = owner.maybe_schedule_maintenance()
        self.assertEqual(scheduled, "agent-sched-a")
        self.assertEqual(owner.open_lane_count, 1)  # agent-sched-a released, agent-sched-b still open!

        # While maintenance is in-flight: writes to agent-sched-a fail fast with recording_locked,
        # while writes to agent-sched-b succeed uninterrupted!
        with self.assertRaises(RecorderError) as caught:
            owner.observe(HookEvent.from_request(hook_request(_event_for(b_a, "a-while-maint"))))
        self.assertEqual(caught.exception.code, "recording_locked")
        owner.observe(HookEvent.from_request(hook_request(_event_for(b_b, "b-2"))))

        # Complete child #1 with status="locked": commits counter MUST remain >= 2 (not reset to 0).
        fake_procs[0].finish()
        outcome1 = owner.poll_maintenance()
        self.assertEqual(outcome1, {"agent_id": "agent-sched-a", "status": "locked"})
        self.assertEqual(owner._maintenance._states["agent-sched-a"].commits, 2)

        # Still inside min_interval_secs -> does not hot-loop immediately.
        self.assertIsNone(owner.maybe_schedule_maintenance())

        # Advance past min_interval_secs -> retries agent-sched-a because commits was preserved!
        now[0] += 61.0
        next_proc_factory.append(lambda: FakeProc({"version": 1, "status": "maintained", "report": {"repacked": True}}, 0))
        self.assertEqual(owner.maybe_schedule_maintenance(), "agent-sched-a")
        fake_procs[1].finish()
        outcome2 = owner.poll_maintenance()
        self.assertEqual(outcome2, {"agent_id": "agent-sched-a", "status": "maintained"})
        # Only status=="maintained" resets commits to 0.
        self.assertEqual(owner._maintenance._states["agent-sched-a"].commits, 0)

        # P2 #1: close() must escalate SIGTERM -> SIGKILL and await wait() before returning.
        next_proc_factory.append(
            lambda: FakeProc({"version": 1, "status": "maintained"}, 0, ignore_terminate=True),
        )
        # agent-sched-b has 2 commits and has been idle > 60s now.
        self.assertEqual(owner.maybe_schedule_maintenance(), "agent-sched-b")
        hung_proc = fake_procs[2]
        owner.close()
        self.assertTrue(hung_proc.terminated)
        self.assertTrue(hung_proc.killed)
        self.assertTrue(hung_proc.waited_after_exit)
        self.assertIsNone(owner._maintenance.maintaining_agent_id)

    def test_serve_loop_triggers_real_off_path_maintenance_subprocess_without_gateway_changes(self):
        """End-to-end hook_runner _serve select loop: multi-frame chunk + real off-path compaction + post-compact write."""
        import time
        from nexus_pact_recorder.hook_codec import agent_recording_identity
        from nexus_pact_recorder.hook_history import read_history

        b_live = _binding("agent-e2e-maint", "session-1")
        cmd = [
            sys.executable,
            "-B",
            "-m",
            "nexus_pact_recorder.hook_runner",
            "--root", str(self.root),
            "--gateway", BINDING["gateway"],
            "--generation", GENERATION,
            "--maintenance-min-commits", "16",
            "--maintenance-idle-secs", "0.2",
            "--maintenance-min-interval-secs", "1.0",
            "--maintenance-poll-interval", "0.05",
        ]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.addCleanup(lambda: (proc.kill(), proc.wait()) if proc.poll() is None else None)
        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None

        # Send 18 events (delivering pairs in one write to verify unbuffered bytearray framing).
        for pair in range(0, 18, 2):
            chunk = b""
            for i in (pair, pair + 1):
                ev = _event_for(b_live, f"e2e-{i}", {"kind": "text", "data": {"text": f"msg-{i}-" + ("z" * 1024)}})
                chunk += (json.dumps(hook_request(ev)) + "\n").encode("utf-8")
            proc.stdin.write(chunk)
            proc.stdin.flush()
            for _ in range(2):
                line = proc.stdout.readline()
                self.assertTrue(line, "unexpected EOF from hook_runner")
                reply = json.loads(line.decode("utf-8"))
                self.assertEqual(reply["result"], {"action": "continue"})

        rec_id = agent_recording_identity(BINDING["gateway"], "agent-e2e-maint")
        agent_pact = self.root / rec_id / "pact" / "agent.pact"
        size_before = agent_pact.stat().st_size
        inode_before = agent_pact.stat().st_ino

        # Wait up to 8s for worker-internal off-path hook_maintenance to atomically repack agent.pact.
        deadline = time.monotonic() + 8.0
        compacted = False
        while time.monotonic() < deadline:
            st = agent_pact.stat()
            if st.st_ino != inode_before or st.st_size < size_before:
                compacted = True
                break
            time.sleep(0.05)
        self.assertTrue(
            compacted,
            f"expected worker-internal off-path maintenance to repack agent.pact (size_before={size_before})",
        )
        size_after = agent_pact.stat().st_size
        self.assertLess(size_after, size_before)

        # Resume live writes right after automatic off-path compaction (retry briefly if lock still releasing).
        post_ev = _event_for(b_live, "e2e-after-maint")
        post_req = (json.dumps(hook_request(post_ev)) + "\n").encode("utf-8")
        acked = False
        for _ in range(20):
            proc.stdin.write(post_req)
            proc.stdin.flush()
            reply = json.loads(proc.stdout.readline().decode("utf-8"))
            if reply.get("result") == {"action": "continue"}:
                acked = True
                break
            time.sleep(0.05)
        self.assertTrue(acked, "expected post-maintenance write to succeed")

        proc.stdin.close()
        rc = proc.wait(timeout=10)
        stderr_text = proc.stderr.read().decode("utf-8", errors="replace")
        proc.stdout.close()
        proc.stderr.close()
        self.assertEqual(rc, 0, stderr_text)

        page = read_history(self.root, b_live, {"cursor": None, "direction": "after", "limit": 50})
        self.assertEqual(len(page["records"]), 19)


if __name__ == "__main__":
    unittest.main()
