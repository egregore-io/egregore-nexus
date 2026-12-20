# SPDX-License-Identifier: Apache-2.0
"""T-1753 regression tests: coalesced replay batch deduplication, poisoned pending.json recovery, and stderr cause."""

from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest

from egregore.nexus.hooks import HookEvent
from egregore.nexus.hooks.events import PROTOCOL as HOOK_WIRE_PROTOCOL
from nexus_pact_recorder.hook_codec import (
    agent_recording_identity,
    encode_batch_records,
    multi_batch_identity,
    source_identity,
)
from nexus_pact_recorder.hook_history import read_history, read_status
from nexus_pact_recorder.hook_runner import HookLaneRecorder, _handle_batch, _handle_single
from nexus_pact_recorder.hook_storage import AgentHookRecorder
from nexus_pact_recorder.protocol import RecorderError
from nexus_pact_recorder.storage import atomic_json

GATEWAY = "http://127.0.0.1:4100"
GENERATION = "nexus-pact-hook-v1"


def _binding(agent_id: str, session_id: str) -> dict:
    return {"gateway": GATEWAY, "agentId": agent_id, "sessionId": session_id}


def _event(binding: dict, invocation_id: str, text: str = "hello") -> dict:
    return {
        "protocol": "nexus.agent-hook/v1",
        "invocationId": invocation_id,
        "binding": {
            "agentId": binding["agentId"],
            "runtimeId": binding["sessionId"],
            "sessionId": binding["sessionId"],
        },
        "document": {"kind": "text", "data": {"text": text}},
    }


def _hook_request(ev: dict, request_id: str = "req_1") -> dict:
    return {
        "protocol": HOOK_WIRE_PROTOCOL,
        "requestId": request_id,
        "invocationId": ev["invocationId"],
        "generation": GENERATION,
        "event": "agent.output",
        "binding": ev["binding"],
        "document": ev["document"],
    }


class ReplayBatchDedupeTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="t1753-unit-")
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name) / "hooks"
        self.root.mkdir(mode=0o700)

    def test_full_and_partial_overlap_coalesced_replay_dedupes_cleanly(self) -> None:
        b = _binding("a_t1753_replay", "s_t1753_replay")
        e1 = _event(b, "inv-1", "first")
        # Include a large chunked event to exercise chunk-record atomicity as well.
        e2 = _event(b, "inv-2", "L" * 40_000)
        e3 = _event(b, "inv-3", "third")
        e4 = _event(b, "inv-4", "fourth")

        owner = HookLaneRecorder(self.root, GATEWAY, GENERATION)
        self.addCleanup(owner.close)

        # Commit in small initial batches (live pre-restart pattern).
        owner.observe_batch([HookEvent.from_request(_hook_request(e1, "r1"))], checkpoint="cp-1")
        owner.observe_batch([HookEvent.from_request(_hook_request(e2, "r2"))], checkpoint="cp-2")
        before = read_status(self.root, b)
        self.assertEqual(before["nativeVersion"]["revision"], 2)

        # 1. Full-overlap coalesced replay with a new multi-event batch_id succeeds idempotently.
        res_full = owner.observe_batch(
            [HookEvent.from_request(_hook_request(e1, "r3a")), HookEvent.from_request(_hook_request(e2, "r3b"))],
            checkpoint="cp-2",
        )
        self.assertEqual(res_full, {"action": "continue", "count": 2})
        self.assertEqual(read_status(self.root, b)["nativeVersion"]["revision"], 2)

        # 2. Partial-overlap coalesced replay commits ONLY the uncommitted tail [e3, e4].
        res_partial = owner.observe_batch(
            [
                HookEvent.from_request(_hook_request(e1, "r4a")),
                HookEvent.from_request(_hook_request(e2, "r4b")),
                HookEvent.from_request(_hook_request(e3, "r4c")),
                HookEvent.from_request(_hook_request(e4, "r4d")),
            ],
            checkpoint="cp-4",
        )
        self.assertEqual(res_partial, {"action": "continue", "count": 4})
        after = read_status(self.root, b)
        self.assertEqual(after["nativeVersion"]["revision"], 3)
        self.assertEqual(after["receipt"]["checkpoint"], "cp-4")

        # 3. Replaying the entire [e1, e2, e3, e4] batch again is now 100% already_committed.
        res_again = owner.observe_batch(
            [
                HookEvent.from_request(_hook_request(e1, "r5a")),
                HookEvent.from_request(_hook_request(e2, "r5b")),
                HookEvent.from_request(_hook_request(e3, "r5c")),
                HookEvent.from_request(_hook_request(e4, "r5d")),
            ],
            checkpoint="cp-4",
        )
        self.assertEqual(res_again, {"action": "continue", "count": 4})
        self.assertEqual(read_status(self.root, b)["nativeVersion"]["revision"], 3)

        # History contains each event exactly once in order, zero duplicates, zero gaps.
        page = read_history(self.root, b, {"cursor": None, "direction": "after", "limit": 20})
        recorded = [row.get("hook", row["record"]["payload"].get("event")) for row in page["records"]]
        self.assertEqual(recorded, [e1, e2, e3, e4])

    def test_overlapping_replay_with_tampered_content_fails_closed(self) -> None:
        b = _binding("a_t1753_tamper", "s_t1753_tamper")
        e1 = _event(b, "inv-1", "original")
        e2 = _event(b, "inv-2", "second")
        e1_tampered = _event(b, "inv-1", "TAMPERED")
        e3 = _event(b, "inv-3", "fresh")

        rec = AgentHookRecorder.open(self.root, GATEWAY, b["agentId"], GENERATION, create=True)
        self.addCleanup(rec.close)
        rec.record(b, e1, checkpoint="cp-1")
        rec.record(b, e2, checkpoint="cp-2")
        before_rev = rec.status(b)["version"]["revision"]

        with self.assertRaises(RecorderError) as caught:
            rec.record_batch(b, [e1_tampered, e2, e3], checkpoint="cp-3")
        self.assertEqual(caught.exception.code, "idempotency_conflict")
        self.assertEqual(rec.status(b)["version"]["revision"], before_rev)

        page = read_history(self.root, b, {"cursor": None, "direction": "after", "limit": 10})
        recorded = [row.get("hook", row["record"]["payload"].get("event")) for row in page["records"]]
        self.assertEqual(recorded, [e1, e2])

    def test_reconcile_recovers_poisoned_pending_json_full_partial_and_fails_closed_on_mismatch(self) -> None:
        b = _binding("a_t1753_pending", "s_t1753_pending")
        e1 = _event(b, "inv-1", "one")
        e2 = _event(b, "inv-2", "two")
        e3 = _event(b, "inv-3", "three")
        e4 = _event(b, "inv-4", "four")

        rec = AgentHookRecorder.open(self.root, GATEWAY, b["agentId"], GENERATION, create=True)
        rec.record(b, e1, checkpoint="cp-1")
        rec.record(b, e2, checkpoint="cp-2")
        state = rec.status(b)
        lane_dir = self.root / agent_recording_identity(GATEWAY, b["agentId"])
        manifest = json.loads((lane_dir / "manifest.json").read_text())
        source = source_identity(b)
        rec.close()

        # Case A: poisoned pending.json with 100% already-committed records under a new batch_id.
        norm_full, recs_full = encode_batch_records(b, [e1, e2], GENERATION)
        atomic_json(
            lane_dir / "pending.json",
            {
                "version": 1,
                "binding": manifest,
                "predecessor": state["latest_receipt"],
                "batch": {
                    "source": source,
                    "batch_id": multi_batch_identity(b, norm_full),
                    "expected": state["version"],
                    "previous_checkpoint": state["latest_receipt"]["checkpoint"],
                    "checkpoint": "cp-2",
                    "records": recs_full,
                },
            },
        )
        os.chmod(lane_dir / "pending.json", 0o600)

        rec_a = AgentHookRecorder.open(self.root, GATEWAY, b["agentId"], GENERATION, create=False)
        self.assertFalse((lane_dir / "pending.json").exists())
        self.assertEqual(rec_a.status(b)["version"]["revision"], 2)
        state = rec_a.status(b)
        rec_a.close()

        # Case B: poisoned pending.json with partial overlap ([e1, e2] committed + [e3, e4] new).
        norm_partial, recs_partial = encode_batch_records(b, [e1, e2, e3, e4], GENERATION)
        atomic_json(
            lane_dir / "pending.json",
            {
                "version": 1,
                "binding": manifest,
                "predecessor": state["latest_receipt"],
                "batch": {
                    "source": source,
                    "batch_id": multi_batch_identity(b, norm_partial),
                    "expected": state["version"],
                    "previous_checkpoint": state["latest_receipt"]["checkpoint"],
                    "checkpoint": "cp-4",
                    "records": recs_partial,
                },
            },
        )
        os.chmod(lane_dir / "pending.json", 0o600)

        rec_b = AgentHookRecorder.open(self.root, GATEWAY, b["agentId"], GENERATION, create=False)
        self.assertFalse((lane_dir / "pending.json").exists())
        self.assertEqual(rec_b.status(b)["version"]["revision"], 3)
        self.assertEqual(rec_b.status(b)["latest_receipt"]["checkpoint"], "cp-4")
        state = rec_b.status(b)
        rec_b.close()

        page = read_history(self.root, b, {"cursor": None, "direction": "after", "limit": 10})
        recorded = [row.get("hook", row["record"]["payload"].get("event")) for row in page["records"]]
        self.assertEqual(recorded, [e1, e2, e3, e4])

        # Case C: poisoned pending.json with tampered existing record MUST fail closed and keep pending.json.
        e1_bad = _event(b, "inv-1", "TAMPERED-PENDING")
        e5 = _event(b, "inv-5", "five")
        norm_bad, recs_bad = encode_batch_records(b, [e1_bad, e5], GENERATION)
        atomic_json(
            lane_dir / "pending.json",
            {
                "version": 1,
                "binding": manifest,
                "predecessor": state["latest_receipt"],
                "batch": {
                    "source": source,
                    "batch_id": multi_batch_identity(b, norm_bad),
                    "expected": state["version"],
                    "previous_checkpoint": state["latest_receipt"]["checkpoint"],
                    "checkpoint": "cp-5",
                    "records": recs_bad,
                },
            },
        )
        os.chmod(lane_dir / "pending.json", 0o600)

        with self.assertRaises(RecorderError) as caught:
            AgentHookRecorder.open(self.root, GATEWAY, b["agentId"], GENERATION, create=False)
        self.assertEqual(caught.exception.code, "idempotency_conflict")
        self.assertTrue((lane_dir / "pending.json").exists())

    def test_hook_runner_emits_secret_free_stderr_cause_on_unavailable(self) -> None:
        b = _binding("a_t1753_stderr", "s_t1753_stderr")
        ev = _event(b, "inv-stderr", "secret-user-content")

        class FailingOwner:
            def observe(self, _event):
                raise RecorderError("idempotency_conflict", "private-secret-message")

            def observe_batch(self, _events, checkpoint=None):
                raise RecorderError("native_failure", "private-batch-secret")

        single_buf = io.StringIO()
        with contextlib.redirect_stderr(single_buf):
            resp_s = _handle_single(_hook_request(ev, "req_s"), GENERATION, FailingOwner())  # type: ignore[arg-type]
        self.assertEqual(resp_s["error"], {"code": "unavailable"})
        self.assertIn("op=single", single_buf.getvalue())
        self.assertIn("recorder_code=idempotency_conflict", single_buf.getvalue())
        self.assertNotIn("private-secret-message", single_buf.getvalue())
        self.assertNotIn("Traceback", single_buf.getvalue())

        batch_buf = io.StringIO()
        batch_req = {
            "protocol": "nexus.processing.batch/v1",
            "requestId": "req_b",
            "generation": GENERATION,
            "events": [_hook_request(ev, "req_b_0")],
            "checkpoint": "cp-1",
        }
        with contextlib.redirect_stderr(batch_buf):
            resp_b = _handle_batch(batch_req, GENERATION, FailingOwner())  # type: ignore[arg-type]
        self.assertEqual(resp_b["error"], {"code": "unavailable"})
        self.assertIn("op=batch", batch_buf.getvalue())
        self.assertIn("recorder_code=native_failure", batch_buf.getvalue())
        self.assertNotIn("private-batch-secret", batch_buf.getvalue())
        self.assertNotIn("Traceback", batch_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
