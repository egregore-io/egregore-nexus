# SPDX-License-Identifier: Apache-2.0
import importlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from nexus_pact_recorder.native import EvidenceRecorder
from nexus_pact_recorder.protocol import RecorderError
from test_hook_codec import BINDING, GENERATION, event
from test_native import WriterProxy


class HookStorageTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec("nexus_pact_recorder.hook_storage"),
                             "Plain hook storage is not implemented")
        self.storage = importlib.import_module("nexus_pact_recorder.hook_storage")
        self.history = importlib.import_module("nexus_pact_recorder.hook_history")
        self.codec = importlib.import_module("nexus_pact_recorder.hook_codec")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "recordings"

    def open(self, *, create=True, generation=GENERATION):
        recorder = self.storage.HookRecorder.open(self.root, BINDING, generation, create=create)
        self.addCleanup(recorder.close)
        return recorder

    def read(self, **query):
        return self.history.read_history(self.root, BINDING,
            {"cursor": None, "direction": "before", "limit": 2, **query})

    def test_native_commit_reopen_exact_retry_and_no_context_rows(self):
        import pactree
        writer = self.open()
        handle = pactree.open_handle(writer.recorder.path)
        initial = handle.info()["stats"]
        handle.close()
        value = event()
        first = writer.record(value)
        self.assertEqual(first["status"], "committed")
        self.assertIsNone(first["receipt"]["checkpoint"])
        self.assertEqual(self.read()["records"][0]["record"]["payload"]["event"], value)
        self.assertEqual(json.loads((writer.recorder.directory / "manifest.json").read_text())["version"], 4)
        writer.record(event("later"))
        writer.close()
        writer = self.open(create=False)
        actual = writer.recorder.writer
        append = Mock(wraps=actual.append_extensions)
        writer.recorder.writer = WriterProxy(actual, append_extensions=append)
        before = writer.status()
        self.assertEqual(writer.record(value), {"status": "already_committed", "receipt": first["receipt"]})
        append.assert_called_once()
        self.assertEqual(writer.status(), before)
        handle = pactree.open_handle(writer.recorder.path)
        self.assertEqual(handle.info()["stats"], initial)
        handle.close()

    def test_changed_same_invocation_is_rejected_before_mutation(self):
        writer = self.open()
        value = event()
        writer.record(value)
        before = writer.status()
        for changed in (event(document={"kind": "text", "data": {"text": "changed"}}), event(runtime="other")):
            with self.assertRaises(RecorderError) as raised:
                writer.record(changed)
            self.assertEqual(raised.exception.code, "idempotency_conflict")
            self.assertEqual(writer.status(), before)
            self.assertFalse((writer.recorder.directory / "pending.json").exists())
        writer.close()
        writer = self.open(create=False, generation="hook-v2")
        with self.assertRaises(RecorderError) as raised:
            writer.record(value)
        self.assertEqual(raised.exception.code, "idempotency_conflict")
        self.assertEqual(writer.status(), before)

    def test_large_empty_null_evidence_and_snapshot_bound_pages(self):
        writer = self.open()
        values = [event(str(i)) for i in range(4)]
        values[2] = event("2", {"kind": "tool_call", "data": {"id": "", "output": None,
                            "content": "", "metadata": "🦀" * 60000}})
        for value in values[:3]:
            writer.record(value)
        first = self.read()
        expanded = first["records"][-1]
        self.assertEqual(expanded["hook"], values[2])
        self.assertNotIn("event", expanded["record"]["payload"])
        self.assertEqual(expanded["record"]["payload"]["generation"], GENERATION)
        self.assertGreater(expanded["ordinal"], 0)
        writer.record(values[3])
        older = self.read(cursor=first["before"])
        self.assertEqual(older["nativeVersion"]["revision"], 3)
        self.assertEqual(older["records"][0]["record"]["payload"]["event"], values[0])
        status = self.history.read_status(self.root, BINDING)
        self.assertEqual(status["mode"], "hook")
        self.assertEqual(status["receipt"]["version"]["revision"], "4")
        self.assertNotIn("state", status)

    def test_reads_never_create_or_acquire_writer(self):
        with patch.object(EvidenceRecorder, "open", side_effect=AssertionError("writer")):
            self.assertEqual(self.read()["records"], [])
            status = self.history.read_status(self.root, BINDING)
        self.assertIsNone(status["receipt"])
        self.assertFalse(self.root.exists())
        writer = self.open(); writer.record(event()); writer.close()
        with patch.object(EvidenceRecorder, "open", side_effect=AssertionError("writer")):
            self.assertEqual(len(self.read()["records"]), 1)
            self.assertEqual(self.history.read_status(self.root, BINDING)["receipt"]["version"]["revision"], "1")

    def test_invalid_query_binding_and_old_manifest_refusal(self):
        writer = self.open(); writer.record(event()); writer.close()
        for limit in (True, 0, 201):
            with self.assertRaises(RecorderError):
                self.read(limit=limit)
        before = {p.relative_to(self.root): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        for version in (1, 2, 3):
            manifest = writer.recorder.directory / "manifest.json"
            value = json.loads(manifest.read_text()); value["version"] = version
            # Test fixture corruption is intentionally confined to this disposable root.
            manifest.write_text(json.dumps(value))
            with self.assertRaises(RecorderError):
                self.open(create=False)
            with self.assertRaises(RecorderError):
                self.read()
        manifest.write_bytes(before[manifest.relative_to(self.root)])
        self.assertEqual(self.read()["records"][0]["record"]["payload"]["event"], event())

    def test_child_crash_before_and_after_native_commit_reconciles_exact_pending(self):
        script = '''
import json, os, sys
from pathlib import Path
from nexus_pact_recorder.hook_storage import HookRecorder
from test_native import WriterProxy
root, binding, generation, value, after = json.loads(sys.stdin.read())
p = HookRecorder.open(Path(root), binding, generation, create=False)
writer = p.recorder.writer
def crash(batch):
    if after:
        writer.append_extensions(batch)
    os._exit(73)
p.recorder.writer = WriterProxy(writer, append_extensions=crash)
p.record(value)
'''
        for after in (False, True):
            with self.subTest(after=after):
                root = self.root / str(after)
                initial = self.storage.HookRecorder.open(root, BINDING, GENERATION, create=True)
                initial.close()
                env = dict(os.environ)
                env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(Path(__file__).parent), env.get("PYTHONPATH")]))
                child = subprocess.run([sys.executable, "-B", "-c", script], env=env,
                    input=json.dumps([str(root), BINDING, GENERATION, event(), after]), text=True,
                    capture_output=True, timeout=15)
                self.assertEqual(child.returncode, 73, child.stderr)
                reopened = self.storage.HookRecorder.open(root, BINDING, GENERATION, create=False)
                self.addCleanup(reopened.close)
                result = reopened.record(event())
                self.assertEqual(result["status"], "already_committed")
                self.assertEqual(result["receipt"]["version"]["revision"], 1)
                self.assertFalse((reopened.recorder.directory / "pending.json").exists())
                reopened.close()

    def test_record_batch_with_mixed_chunked_events_checkpoints_and_exact_retry(self):
        writer = self.open()
        batch1 = [
            event("mb-0", {"kind": "text", "data": {"text": "first"}}),
            event("mb-1", {"kind": "tool_call", "data": {"id": "c1", "output": "🦀" * 60000}}),
            event("mb-2", {"kind": "text", "data": {"text": "third"}}),
            event("mb-3", {"kind": "turn_end", "data": {"status": "completed"}}),
        ]
        cp1 = json.dumps({"hotcache_epoch": 1, "chunk_id": 1, "seq": 4}, sort_keys=True, separators=(",", ":"))
        res1 = writer.record_batch(batch1, checkpoint=cp1)
        self.assertEqual(res1["status"], "committed")
        self.assertEqual(res1["receipt"]["version"]["revision"], 1)
        self.assertEqual(res1["receipt"]["checkpoint"], cp1)

        # Exact retry is idempotent even with non-None checkpoint.
        retry1 = writer.record_batch(batch1, checkpoint=cp1)
        self.assertEqual(retry1, {"status": "already_committed", "receipt": res1["receipt"]})

        # Modified batch with same invocation IDs must fail with idempotency_conflict.
        modified = list(batch1)
        modified[2] = event("mb-2", {"kind": "text", "data": {"text": "tampered"}})
        with self.assertRaises(RecorderError) as raised:
            writer.record_batch(modified, checkpoint=cp1)
        self.assertEqual(raised.exception.code, "idempotency_conflict")

        # Chained second batch with next checkpoint advances revision to 2.
        batch2 = [event("mb-4"), event("mb-5")]
        cp2 = json.dumps({"hotcache_epoch": 1, "chunk_id": 1, "seq": 6}, sort_keys=True, separators=(",", ":"))
        res2 = writer.record_batch(batch2, checkpoint=cp2)
        self.assertEqual(res2["status"], "committed")
        self.assertEqual(res2["receipt"]["version"]["revision"], 2)
        self.assertEqual(res2["receipt"]["checkpoint"], cp2)
        writer.close()

        status = self.history.read_status(self.root, BINDING)
        self.assertEqual(status["nativeVersion"]["revision"], 2)
        self.assertEqual(status["receipt"]["checkpoint"], cp2)
        page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 20})
        reconstructed = [row.get("hook", row["record"]["payload"].get("event")) for row in page["records"]]
        self.assertEqual(reconstructed, batch1 + batch2)
        # Verify strictly increasing (revision, ordinal) within shared revision 1.
        rev1_ords = [row["ordinal"] for row in page["records"] if row["revision"] == 1]
        self.assertEqual(len(rev1_ords), 4)
        self.assertEqual(rev1_ords, sorted(rev1_ords))
        self.assertEqual(len(set(rev1_ords)), 4)

    def test_record_batch_deduplicates_identical_and_rejects_conflicting_invocation_ids(self):
        writer = self.open()
        ev = event("dup-1", {"kind": "text", "data": {"text": "same"}})
        res = writer.record_batch([ev, ev, event("dup-2")])
        self.assertEqual(res["status"], "committed")
        page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 10})
        self.assertEqual(len(page["records"]), 2)
        with self.assertRaises(RecorderError) as raised:
            writer.record_batch([
                event("conflict-1", {"kind": "text", "data": {"text": "v1"}}),
                event("conflict-1", {"kind": "text", "data": {"text": "v2"}}),
            ])
        self.assertEqual(raised.exception.code, "idempotency_conflict")
        writer.close()

    def test_bounded_segment_rotation_eviction_and_cross_segment_pagination(self):
        import pactree
        set_auto_calls: list[bool] = []
        maintain_called = False
        actual_open = pactree.open_append_writer

        def spy_open(*args, **kwargs):
            native = actual_open(*args, **kwargs)
            def spy_set_auto(enabled):
                set_auto_calls.append(enabled)
                return native.set_automatic_maintenance(enabled)
            def spy_maintain(*a, **kw):
                nonlocal maintain_called
                maintain_called = True
                return native.maintain(*a, **kw)
            return WriterProxy(native, set_automatic_maintenance=spy_set_auto, maintain=spy_maintain)

        with patch.object(pactree, "open_append_writer", side_effect=spy_open):
            writer = self.storage.HookRecorder.open(
                self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096, max_segments=3,
            )
            self.addCleanup(writer.close)
            root_identity = writer.recorder.binding["file_identity"]
            written_events = []
            for i in range(18):
                ev = event(f"rot-{i:02d}", {"kind": "text", "data": {"text": f"seg-payload-{i}-" + ("A" * 2500)}})
                writer.record(ev)
                written_events.append(ev)
            writer.close()

        # Every opened segment disabled automatic maintenance and never ran maintain().
        self.assertGreater(len(set_auto_calls), 3)
        self.assertTrue(all(v is False for v in set_auto_calls))
        self.assertFalse(maintain_called)

        rec_dir = self.root / self.codec.recording_identity(BINDING)
        pact_files = sorted(p.name for p in (rec_dir / "pact").glob("*.pact"))
        self.assertLessEqual(len(pact_files), 3, pact_files)
        self.assertIn("session.pact", pact_files)
        segs_doc = json.loads((rec_dir / "segments.json").read_text())
        self.assertEqual(segs_doc["root_file_identity"], root_identity)
        self.assertLessEqual(len(segs_doc["segments"]), 2)

        # Backward pagination across all retained segments with limit=2.
        collected_back = []
        cursor = None
        seen_revs = []
        while True:
            page = self.history.read_history(self.root, BINDING, {"cursor": cursor, "direction": "before", "limit": 2})
            self.assertEqual(page["nativeVersion"]["fileIdentity"], root_identity)
            collected_back = page["records"] + collected_back
            if not page["has_before"]:
                break
            self.assertIsNotNone(page["before"])
            cursor = page["before"]
        seen_revs = [(r["revision"], r["ordinal"]) for r in collected_back]
        self.assertEqual(seen_revs, sorted(seen_revs))
        self.assertEqual(len(seen_revs), len(set(seen_revs)))
        retained_events = [r.get("hook", r["record"]["payload"].get("event")) for r in collected_back]
        # Retained tail matches the exact suffix of written_events!
        self.assertGreaterEqual(len(retained_events), 3)
        self.assertEqual(retained_events, written_events[-len(retained_events):])

        # Forward pagination from the very first retained record matches identically.
        first_page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "after", "limit": 2})
        collected_fwd = list(first_page["records"])
        cursor = first_page["after"]
        while first_page["has_after"]:
            first_page = self.history.read_history(self.root, BINDING, {"cursor": cursor, "direction": "after", "limit": 2})
            collected_fwd.extend(first_page["records"])
            cursor = first_page["after"]
        self.assertEqual(
            [r.get("hook", r["record"]["payload"].get("event")) for r in collected_fwd],
            retained_events,
        )

        # read_status succeeds and reports stable root fileIdentity + monotonic logical revision.
        status = self.history.read_status(self.root, BINDING)
        self.assertEqual(status["nativeVersion"]["fileIdentity"], root_identity)
        self.assertEqual(status["nativeVersion"]["revision"], 18)

    def test_interrupted_rotation_recovers_cleanly_on_reopen(self):
        writer = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096, max_segments=4,
        )
        ev1 = event("ir-1", {"kind": "text", "data": {"text": "X" * 3500}})
        writer.record(ev1)
        rec_dir = writer.recorder.directory

        # Simulate crash right after writing rotation.json (before _apply_rotation_files runs).
        def fail_apply(_directory, _rot):
            raise RuntimeError("simulated crash during rotation")

        ev2 = event("ir-2", {"kind": "text", "data": {"text": "Y" * 3500}})
        with patch.object(self.storage, "_apply_rotation_files", side_effect=fail_apply):
            with self.assertRaises(RuntimeError):
                writer.record(ev2)
        writer.close()
        self.assertTrue((rec_dir / "rotation.json").exists())

        # Reopen recovers interrupted rotation atomically without losing ev1.
        reopened = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=False, max_segment_bytes=4096, max_segments=4,
        )
        self.addCleanup(reopened.close)
        self.assertFalse((rec_dir / "rotation.json").exists())
        res2 = reopened.record(ev2)
        self.assertEqual(res2["status"], "committed")
        reopened.close()

        page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 10})
        reconstructed = [r.get("hook", r["record"]["payload"].get("event")) for r in page["records"]]
        self.assertEqual(reconstructed, [ev1, ev2])
        self.assertEqual([r["revision"] for r in page["records"]], [1, 2])

    def test_r1_exact_retry_and_conflict_checks_across_retained_sealed_segments_and_reopen(self):
        writer = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096, max_segments=4,
        )
        self.addCleanup(writer.close)
        batch_a = [
            event("r1-a1", {"kind": "text", "data": {"text": "A" * 2000}}),
            event("r1-a2", {"kind": "text", "data": {"text": "B" * 2000}}),
        ]
        res_a = writer.record_batch(batch_a, checkpoint="cp-a")
        self.assertEqual(res_a["status"], "committed")
        # Trigger rotation so batch_a moves into retained segment-000001.pact.
        batch_b = [event("r1-b1", {"kind": "text", "data": {"text": "C" * 3500}})]
        res_b = writer.record_batch(batch_b, checkpoint="cp-b")
        self.assertEqual(res_b["status"], "committed")
        self.assertTrue((writer.recorder.directory / "pact" / "segment-000001.pact").exists())

        for phase in ("live", "reopened"):
            if phase == "reopened":
                writer.close()
                writer = self.storage.HookRecorder.open(
                    self.root, BINDING, GENERATION, create=False, max_segment_bytes=4096, max_segments=4,
                )
                self.addCleanup(writer.close)
            before_status = self.history.read_status(self.root, BINDING)

            # 1. Exact retry of sealed batch_a returns original receipt with zero active mutation.
            retry_a = writer.record_batch(batch_a, checkpoint="cp-a")
            self.assertEqual(retry_a, {"status": "already_committed", "receipt": res_a["receipt"]})
            self.assertEqual(self.history.read_status(self.root, BINDING), before_status)

            # 2. Tampered content reusing batch_a IDs fails with idempotency_conflict.
            tampered = [batch_a[0], event("r1-a2", {"kind": "text", "data": {"text": "TAMPERED"}})]
            with self.assertRaises(RecorderError) as raised:
                writer.record_batch(tampered, checkpoint="cp-a")
            self.assertEqual(raised.exception.code, "idempotency_conflict")
            self.assertEqual(self.history.read_status(self.root, BINDING), before_status)

            # 3. Tampered checkpoint for sealed batch_a fails with idempotency_conflict.
            with self.assertRaises(RecorderError) as raised:
                writer.record_batch(batch_a, checkpoint="cp-wrong")
            self.assertEqual(raised.exception.code, "idempotency_conflict")
            self.assertEqual(self.history.read_status(self.root, BINDING), before_status)

            # 4. Regrouped reuse of an event from sealed batch_a fails with idempotency_conflict.
            with self.assertRaises(RecorderError) as raised:
                writer.record_batch([batch_a[0], event("r1-fresh")], checkpoint="cp-fresh")
            self.assertEqual(raised.exception.code, "idempotency_conflict")
            self.assertEqual(self.history.read_status(self.root, BINDING), before_status)

        page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 20})
        reconstructed = [r.get("hook", r["record"]["payload"].get("event")) for r in page["records"]]
        self.assertEqual(reconstructed, batch_a + batch_b)
        self.assertEqual(self.history.read_status(self.root, BINDING)["nativeVersion"]["revision"], 2)

    def test_r1_evicted_segment_outside_proof_horizon_fails_closed(self):
        writer = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096, max_segments=2,
        )
        ev_old = event("evict-0", {"kind": "text", "data": {"text": "O" * 3800}})
        writer.record(ev_old, checkpoint="cp-0")
        for i in range(1, 5):
            writer.record(event(f"evict-{i}", {"kind": "text", "data": {"text": "N" * 3800}}), checkpoint=f"cp-{i}")
        writer.close()

        reopened = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=False, max_segment_bytes=4096, max_segments=2,
        )
        self.addCleanup(reopened.close)
        before_status = self.history.read_status(self.root, BINDING)
        with self.assertRaises(RecorderError) as raised:
            reopened.record(ev_old, checkpoint="cp-0")
        self.assertEqual(raised.exception.code, "proof_horizon_exceeded")
        self.assertEqual(self.history.read_status(self.root, BINDING), before_status)

    def test_r1_partial_multi_sub_batch_retry_after_prefix_rotates(self):
        writer = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096, max_segments=4,
        )
        self.addCleanup(writer.close)
        ev1 = event("sub-1", {"kind": "text", "data": {"text": "P" * 3800}})
        ev2 = event("sub-2", {"kind": "text", "data": {"text": "Q" * 3800}})

        # Force _split_batches into 2 sub-batches; fail on the 2nd sub-batch's append AFTER rotation.
        orig_append = writer.recorder.append
        calls = {"count": 0}

        def fail_second_append(batch):
            calls["count"] += 1
            if calls["count"] == 2:
                raise RecorderError("native_outcome_unknown")
            return orig_append(batch)

        with patch.object(self.storage, "_BATCH_FRAME_LIMIT", 4200):
            with patch.object(writer.recorder, "append", side_effect=fail_second_append):
                with self.assertRaises(RecorderError):
                    writer.record_batch([ev1, ev2], checkpoint="cp-multi")

            # Prefix ev1 is already rotated into segment-000001.pact; active session.pact is empty.
            self.assertTrue((writer.recorder.directory / "pact" / "segment-000001.pact").exists())
            writer.close()

            # Reopen and retry the full multi-sub-batch call: prefix proves already_committed, suffix commits once.
            reopened = self.storage.HookRecorder.open(
                self.root, BINDING, GENERATION, create=False, max_segment_bytes=4096, max_segments=4,
            )
            self.addCleanup(reopened.close)
            res = reopened.record_batch([ev1, ev2], checkpoint="cp-multi")
            self.assertEqual(res["status"], "committed")
            self.assertEqual(res["receipt"]["checkpoint"], "cp-multi")
            # Retrying the entire multi-sub-batch call again is idempotent with zero new revisions!
            res_again = reopened.record_batch([ev1, ev2], checkpoint="cp-multi")
            self.assertEqual(res_again, {"status": "already_committed", "receipt": res["receipt"]})
            reopened.close()

        page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 10})
        reconstructed = [r.get("hook", r["record"]["payload"].get("event")) for r in page["records"]]
        self.assertEqual(reconstructed, [ev1, ev2])
        self.assertEqual([r["revision"] for r in page["records"]], [1, 2])
        self.assertEqual(self.history.read_status(self.root, BINDING)["nativeVersion"]["revision"], 2)

    def test_r2_one_segment_rotation_preserves_root_identity_logical_revisions_and_cursor_roundtrips(self):
        writer = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=True, max_segment_bytes=24_000, max_segments=1,
        )
        self.addCleanup(writer.close)
        root_identity = writer.recorder.binding["file_identity"]

        # First large incompressible event exceeds 24_000 bytes on disk and forces rotation on the 2nd write.
        import hashlib
        incompressible = "".join(hashlib.sha256(f"blk-{k}".encode()).hexdigest() for k in range(500))
        writer.record(event("one-1", {"kind": "text", "data": {"text": incompressible}}))
        ev2 = event("one-2", {"kind": "text", "data": {"text": "small-2"}})
        writer.record(ev2)
        rotated_identity = writer.recorder.binding["file_identity"]
        self.assertNotEqual(rotated_identity, root_identity)

        # Write 4 more small events in the rotated sole active segment (logical revisions 2..6).
        tail_events = [ev2]
        for idx in range(3, 7):
            ev = event(f"one-{idx}", {"kind": "text", "data": {"text": f"small-{idx}"}})
            writer.record(ev)
            tail_events.append(ev)
        # Ensure one-2..one-6 stayed in the same rotated active segment so multi-page cursors are exercised.
        self.assertEqual(writer.recorder.binding["file_identity"], rotated_identity)
        writer.close()

        # Verify only session.pact remains on disk (max_segments=1).
        rec_dir = self.root / self.codec.recording_identity(BINDING)
        self.assertEqual([p.name for p in (rec_dir / "pact").glob("*.pact")], ["session.pact"])

        status = self.history.read_status(self.root, BINDING)
        self.assertEqual(status["nativeVersion"], {"fileIdentity": root_identity, "branchId": "main", "revision": 6})

        # Backward cursor pagination round-trip with limit=2 across the sole rotated segment.
        back_rows = []
        cursor = None
        while True:
            page = self.history.read_history(self.root, BINDING, {"cursor": cursor, "direction": "before", "limit": 2})
            self.assertEqual(page["nativeVersion"], {"fileIdentity": root_identity, "branchId": "main", "revision": 6})
            back_rows = page["records"] + back_rows
            if not page["has_before"]:
                break
            self.assertIsNotNone(page["before"])
            cursor = page["before"]
        self.assertEqual([r["revision"] for r in back_rows], [2, 3, 4, 5, 6])
        self.assertEqual([r["record"]["payload"]["event"] for r in back_rows], tail_events)

        # Forward cursor pagination round-trip with limit=2 across the sole rotated segment.
        fwd_page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "after", "limit": 2})
        self.assertEqual(fwd_page["nativeVersion"], {"fileIdentity": root_identity, "branchId": "main", "revision": 6})
        fwd_rows = list(fwd_page["records"])
        cursor = fwd_page["after"]
        while fwd_page["has_after"]:
            fwd_page = self.history.read_history(self.root, BINDING, {"cursor": cursor, "direction": "after", "limit": 2})
            self.assertEqual(fwd_page["nativeVersion"], {"fileIdentity": root_identity, "branchId": "main", "revision": 6})
            fwd_rows.extend(fwd_page["records"])
            cursor = fwd_page["after"]
        self.assertEqual([r["revision"] for r in fwd_rows], [2, 3, 4, 5, 6])
        self.assertEqual([r["record"]["payload"]["event"] for r in fwd_rows], tail_events)

    def test_r1_tombstone_rollover_rejects_forgotten_replay_and_admits_provably_new_work(self):
        import hashlib
        big = lambda tag: "".join(hashlib.sha256(f"{tag}-{k}".encode()).hexdigest() for k in range(120))
        with patch.object(self.storage, "MAX_EVICTED_IDS", 2):
            writer = self.storage.HookRecorder.open(
                self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096, max_segments=2,
            )
            ev0 = event("roll-0", {"kind": "text", "data": {"text": big("r0")}})
            cp0 = json.dumps({"hotcache_epoch": "ep1", "seq": 1}, sort_keys=True, separators=(",", ":"))
            writer.record(ev0, checkpoint=cp0)
            for idx in range(1, 7):
                ev = event(f"roll-{idx}", {"kind": "text", "data": {"text": big(f"r{idx}")}})
                cp = json.dumps({"hotcache_epoch": "ep1", "seq": idx + 1}, sort_keys=True, separators=(",", ":"))
                writer.record(ev, checkpoint=cp)
            rec_dir = writer.recorder.directory
            writer.close()

            segs_doc = json.loads((rec_dir / "segments.json").read_text())
            self.assertTrue(segs_doc["evicted_truncated"])
            self.assertLessEqual(len(segs_doc["evicted_batch_ids"]), 2)
            # Confirm roll-0 truly rolled off the bounded tombstone list!
            ev0_batch_id = self.codec.batch_identity(BINDING, ev0)
            self.assertNotIn(ev0_batch_id, segs_doc["evicted_batch_ids"])
            self.assertIn(GENERATION, segs_doc["evicted_generations"])
            self.assertGreaterEqual(segs_doc["evicted_watermarks"]["ep1"], 1)

            # Reopen after rollover: forgotten exact & modified replays MUST fail closed with zero mutation!
            reopened = self.storage.HookRecorder.open(
                self.root, BINDING, GENERATION, create=False, max_segment_bytes=4096, max_segments=2,
            )
            self.addCleanup(reopened.close)
            before_status = self.history.read_status(self.root, BINDING)
            before_history = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 50})

            tampered_ev0 = event("roll-0", {"kind": "text", "data": {"text": "tampered-after-rollover"}})
            for candidate, cp in (
                (ev0, cp0),
                (ev0, None),
                (tampered_ev0, cp0),
                (tampered_ev0, None),
            ):
                with self.assertRaises(RecorderError) as raised:
                    reopened.record(candidate, checkpoint=cp)
                self.assertEqual(raised.exception.code, "proof_horizon_exceeded")
                self.assertEqual(self.history.read_status(self.root, BINDING), before_status)
                self.assertEqual(
                    self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 50}),
                    before_history,
                )

            # Positive 1: Provably new work with monotonic watermark strictly above evicted floor is admitted!
            ev_new_wm = event("roll-new-wm", {"kind": "text", "data": {"text": "fresh-watermark"}})
            cp_new_wm = json.dumps({"hotcache_epoch": "ep1", "seq": 100}, sort_keys=True, separators=(",", ":"))
            res_wm = reopened.record(ev_new_wm, checkpoint=cp_new_wm)
            self.assertEqual(res_wm["status"], "committed")
            reopened.close()

            # Positive 2: Provably new work under a fresh post-rollover generation is admitted even with checkpoint=None!
            reopened_new_gen = self.storage.HookRecorder.open(
                self.root, BINDING, "hook-gen-post-rollover", create=False, max_segment_bytes=4096, max_segments=2,
            )
            self.addCleanup(reopened_new_gen.close)
            ev_new_gen = event("roll-new-gen", {"kind": "text", "data": {"text": "fresh-generation"}})
            res_gen = reopened_new_gen.record(ev_new_gen, checkpoint=None)
            self.assertEqual(res_gen["status"], "committed")
            reopened_new_gen.close()

        final_status = self.history.read_status(self.root, BINDING)
        self.assertEqual(final_status["nativeVersion"]["revision"], before_status["nativeVersion"]["revision"] + 2)

    def test_metadata_budget_segments_json_stays_compact_without_retained_id_lists(self):
        import hashlib
        big = lambda tag: "".join(hashlib.sha256(f"{tag}-{k}".encode()).hexdigest() for k in range(120))
        writer = self.storage.HookRecorder.open(
            self.root, BINDING, GENERATION, create=True, max_segment_bytes=8192, max_segments=4,
        )
        self.addCleanup(writer.close)
        for seg_idx in range(5):
            # Pack multiple small events + 1 large event per segment.
            batch = [event(f"mb-{seg_idx}-{j}") for j in range(15)]
            batch.append(event(f"mb-{seg_idx}-big", {"kind": "text", "data": {"text": big(f"s{seg_idx}")}}))
            writer.record_batch(batch)
        rec_dir = writer.recorder.directory
        writer.close()

        segs_path = rec_dir / "segments.json"
        segs_raw = segs_path.read_bytes()
        segs_doc = json.loads(segs_raw)
        # Retained segment entries never embed per-segment ID lists in segments.json.
        for entry in segs_doc["segments"]:
            self.assertEqual(
                set(entry.keys()),
                {"index", "filename", "file_identity", "base_revision", "revision_count"},
            )
        # Compact well under MAX_JOURNAL_BYTES (24 MiB).
        self.assertLess(len(segs_raw), 16_384)

    def test_r1_epoch_rollover_rejects_forgotten_epoch_and_admits_strictly_newer_epoch(self):
        import hashlib
        big = lambda tag: "".join(hashlib.sha256(f"{tag}-{k}".encode()).hexdigest() for k in range(120))
        with patch.object(self.storage, "MAX_EVICTED_IDS", 2), patch.object(self.storage, "MAX_EVICTED_EPOCHS", 2):
            writer = self.storage.HookRecorder.open(
                self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096, max_segments=2,
            )
            # Evict 6 monotonically ordered epochs ("0001_ep" .. "0006_ep") so "0001_ep" rolls off BOTH
            # evicted_batch_ids AND evicted_watermarks (leaving evicted_epoch_floor >= "0001_ep").
            ev0 = event("ep-roll-0", {"kind": "text", "data": {"text": big("ep0")}})
            cp0 = json.dumps({"hotcache_epoch": "0001_ep", "seq": 1}, sort_keys=True, separators=(",", ":"))
            writer.record(ev0, checkpoint=cp0)
            for idx in range(1, 7):
                ev = event(f"ep-roll-{idx}", {"kind": "text", "data": {"text": big(f"ep{idx}")}})
                cp = json.dumps({"hotcache_epoch": f"{idx + 1:04d}_ep", "seq": 1}, sort_keys=True, separators=(",", ":"))
                writer.record(ev, checkpoint=cp)
            rec_dir = writer.recorder.directory
            writer.close()

            segs_doc = json.loads((rec_dir / "segments.json").read_text())
            self.assertTrue(segs_doc["evicted_truncated"])
            self.assertNotIn("0001_ep", segs_doc["evicted_watermarks"])
            self.assertIsNotNone(segs_doc["evicted_epoch_floor"])
            self.assertGreaterEqual(segs_doc["evicted_epoch_floor"], "0001_ep")

            # Reopen and replay the forgotten oldest epoch (both exact & modified) -> MUST fail closed!
            reopened = self.storage.HookRecorder.open(
                self.root, BINDING, GENERATION, create=False, max_segment_bytes=4096, max_segments=2,
            )
            self.addCleanup(reopened.close)
            before_status = self.history.read_status(self.root, BINDING)
            before_history = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 50})
            for candidate in (ev0, event("ep-roll-0", {"kind": "text", "data": {"text": "modified"}})):
                with self.assertRaises(RecorderError) as raised:
                    reopened.record(candidate, checkpoint=cp0)
                self.assertEqual(raised.exception.code, "proof_horizon_exceeded")
                self.assertEqual(self.history.read_status(self.root, BINDING), before_status)
                self.assertEqual(
                    self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 50}),
                    before_history,
                )

            # Positive: strictly newer monotonic epoch ("0099_ep" > evicted_epoch_floor) commits cleanly!
            fresh_ev = event("ep-roll-fresh", {"kind": "text", "data": {"text": "genuinely-new"}})
            fresh_cp = json.dumps({"hotcache_epoch": "0099_ep", "seq": 1}, sort_keys=True, separators=(",", ":"))
            res = reopened.record(fresh_ev, checkpoint=fresh_cp)
            self.assertEqual(res["status"], "committed")
            reopened.close()

        self.assertEqual(
            self.history.read_status(self.root, BINDING)["nativeVersion"]["revision"],
            before_status["nativeVersion"]["revision"] + 1,
        )

    def test_default_unlimited_max_segments_never_evicts_archive_segments(self):
        # Default max_segments is None (permanent multi-year archive): rotating >16 segments
        # MUST retain every sealed segment without auto-deleting any old .pact files.
        rec = self.storage.HookRecorder.open(self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096)
        self.assertIsNone(rec.max_segments)
        try:
            for i in range(20):
                rec.record(event(f"archive-ev-{i}", {"kind": "text", "data": {"text": f"payload-{i}-" + ("A" * 5000)}}))
        finally:
            rec.close()

        rec_dir = self.root / self.storage.recording_identity(BINDING)
        pact_dir = rec_dir / "pact"
        sealed = sorted(p.name for p in pact_dir.glob("segment-*.pact"))
        self.assertGreaterEqual(len(sealed), 18)
        seg_doc = json.loads((rec_dir / "segments.json").read_text("utf-8"))
        self.assertEqual(len(seg_doc["segments"]), len(sealed))
        self.assertEqual(seg_doc.get("evicted_batch_ids", []), [])
        self.assertEqual(seg_doc.get("evicted_record_ids", []), [])
        self.assertFalse(seg_doc.get("evicted_truncated", False))

        history = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 50})
        self.assertEqual(len(history["records"]), 20)
        self.assertEqual(history["records"][0]["record"]["payload"]["event"]["invocationId"], "archive-ev-0")
        self.assertEqual(history["records"][-1]["record"]["payload"]["event"]["invocationId"], "archive-ev-19")

    def test_open_and_rotate_avoid_per_row_extension_lookups_on_sealed_segments(self):
        # T-141 Gap 1 repro: reopening a lane with rotated segments must NEVER do per-row
        # handle.extension() random lookups on sealed segments (which blew the 30s worker timeout
        # on 70k-87k sealed revisions), and rotating a new segment must not rescan older ones.
        rec = self.storage.HookRecorder.open(self.root, BINDING, GENERATION, create=True, max_segment_bytes=4096)
        try:
            for i in range(6):
                rec.record(event(f"perf-ev-{i}", {"kind": "text", "data": {"text": f"p-{i}-" + ("X" * 4500)}}))
        finally:
            rec.close()

        native_mod = self.storage.load_native()
        real_open_handle = native_mod.open_handle
        opened_segments = []
        extension_calls = []

        class SpyHandle:
            def __init__(self, inner, path):
                self._inner = inner
                self._path = path
            def info(self):
                return self._inner.info()
            def extensions(self, *args, **kwargs):
                return self._inner.extensions(*args, **kwargs)
            def extension(self, *args, **kwargs):
                extension_calls.append((Path(self._path).name, args, kwargs))
                return self._inner.extension(*args, **kwargs)
            def close(self):
                return self._inner.close()

        class SpyNative:
            def __getattr__(self, name):
                return getattr(native_mod, name)
            def open_handle(self, path, *args, **kwargs):
                opened_segments.append(Path(path).name)
                return SpyHandle(real_open_handle(path, *args, **kwargs), path)

        with patch.object(self.storage, "load_native", return_value=SpyNative()):
            reopened = self.storage.HookRecorder.open(
                self.root, BINDING, GENERATION, create=False, max_segment_bytes=4096,
            )
            self.addCleanup(reopened.close)
            self.assertEqual(
                extension_calls,
                [],
                "HookRecorder.open() must not call per-row handle.extension() on sealed segments",
            )
            sealed_count_on_open = len(opened_segments)
            self.assertGreaterEqual(sealed_count_on_open, 3)

            # Trigger one more rotation: only the newly sealed segment should be scanned,
            # not all previously indexed sealed segments.
            opened_segments.clear()
            extension_calls.clear()
            reopened.record(event("perf-ev-6", {"kind": "text", "data": {"text": "p-6-" + ("Y" * 4500)}}))
            reopened.record(event("perf-ev-7", {"kind": "text", "data": {"text": "p-7-" + ("Z" * 4500)}}))
            self.assertEqual(
                extension_calls,
                [],
                "rotation must not call per-row handle.extension() when no segment is evicted",
            )
            self.assertLessEqual(
                len([name for name in opened_segments if name.startswith("segment-")]),
                2,
                f"rotation must scan only newly sealed segments, got {opened_segments}",
            )


if __name__ == "__main__":
    unittest.main()
