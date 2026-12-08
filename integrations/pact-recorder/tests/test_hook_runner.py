# SPDX-License-Identifier: Apache-2.0
"""Real SDK callback process and read-only service, using disposable native data."""

import copy
import importlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from nexus_pact_recorder.protocol import RecorderError
from test_hook_codec import BINDING, GENERATION, event


def request(value=None, *, generation=GENERATION):
    value = value or event()
    return {"protocol": "nexus.processing/v1", "requestId": "request-" + value["invocationId"],
            "invocationId": value["invocationId"], "generation": generation,
            "event": "agent.output", "binding": value["binding"], "document": value["document"]}


class HookRunnerTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec("nexus_pact_recorder.hook_runner"),
                             "SDK hook recorder runner is not implemented")
        self.runner = importlib.import_module("nexus_pact_recorder.hook_runner")
        self.history = importlib.import_module("nexus_pact_recorder.hook_history")
        self.service = importlib.import_module("nexus_pact_recorder.hook_service")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "recordings"

    def run_child(self, requests):
        return subprocess.run([sys.executable, "-B", "-m", "nexus_pact_recorder.hook_runner",
                               "--root", str(self.root), "--gateway", BINDING["gateway"], "--generation", GENERATION],
            input="".join(json.dumps(value) + "\n" for value in requests), text=True,
            capture_output=True, timeout=30)

    def test_sdk_runner_replies_only_continue_after_native_commit_and_reopen(self):
        value = event(document={"kind": "plan", "data": {"text": "", "entries": [], "meta": None}})
        for _ in range(2):
            child = self.run_child([request(value)])
            self.assertEqual(child.returncode, 0, child.stderr)
            replies = [json.loads(line) for line in child.stdout.splitlines()]
            self.assertEqual(replies, [{**{key: request(value)[key] for key in (
                "protocol", "requestId", "invocationId", "generation")}, "result": {"action": "continue"}}])
        status = self.history.read_status(self.root, BINDING)
        self.assertEqual(status["receipt"]["version"]["revision"], "1")
        page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 1})
        self.assertEqual(page["records"][0]["record"]["payload"]["event"], value)
        self.assertEqual(page["records"][0]["record"]["payload"]["generation"], GENERATION)

    def test_changed_retry_and_wrong_generation_cannot_ack_or_advance(self):
        original = request()
        changed = copy.deepcopy(original); changed["document"]["data"]["text"] = "changed"
        child = self.run_child([original, changed, request(event("next"), generation="wrong")])
        self.assertEqual(child.returncode, 0, child.stderr)
        replies = [json.loads(line) for line in child.stdout.splitlines()]
        self.assertEqual(replies[0]["result"], {"action": "continue"})
        self.assertEqual(replies[1]["error"], {"code": "unavailable"})
        self.assertEqual(replies[2]["error"], {"code": "identity_mismatch"})
        self.assertEqual(self.history.read_status(self.root, BINDING)["receipt"]["version"]["revision"], "1")

    def test_lru_pool_keeps_warm_lanes_open_and_evicts_lru_at_capacity(self):
        from egregore_nexus.hooks import HookEvent
        owner = self.runner.HookLaneRecorder(self.root, BINDING["gateway"], GENERATION, max_open_lanes=16)
        self.addCleanup(owner.close)
        from nexus_pact_recorder.hook_storage import AgentHookRecorder
        actual_open = AgentHookRecorder.open
        opened_all = []

        def checked_open(*args, **kwargs):
            live_before = sum(1 for item in opened_all if not item.recorder.closed)
            self.assertLess(live_before, 16, "must evict LRU before exceeding max_open_lanes")
            opened = actual_open(*args, **kwargs)
            opened_all.append(opened)
            return opened

        with patch.object(AgentHookRecorder, "open", side_effect=checked_open):
            # Switching between 2 warm agents keeps both open (2 opens, NOT 3); multiple sessions of the same agent share 1 writer.
            for i, (agent_id, session) in enumerate((
                ("agent-00", "session-a"),
                ("agent-01", "session-b"),
                ("agent-00", "session-c"),
            )):
                value = request(event(f"warm-{i}"))
                value["binding"]["agentId"] = agent_id
                value["binding"]["sessionId"] = session
                self.assertEqual(owner.observe(HookEvent.from_request(value)).to_wire(), {"action": "continue"})
            self.assertEqual(len(opened_all), 2)
            self.assertEqual(owner.open_lane_count, 2)

            # Fill to capacity (16 distinct agents), then touch agent-01 so agent-00 is LRU.
            for idx in range(2, 16):
                value = request(event(f"fill-{idx}"))
                value["binding"]["agentId"] = f"agent-{idx:02d}"
                value["binding"]["sessionId"] = f"session-{idx:02d}"
                self.assertEqual(owner.observe(HookEvent.from_request(value)).to_wire(), {"action": "continue"})
            self.assertEqual(owner.open_lane_count, 16)
            self.assertEqual(len(opened_all), 16)

            # Promote agent-01 (currently oldest) to MRU; agent-00 becomes LRU.
            touch_b = request(event("touch-b"))
            touch_b["binding"]["agentId"] = "agent-01"
            touch_b["binding"]["sessionId"] = "session-b"
            self.assertEqual(owner.observe(HookEvent.from_request(touch_b)).to_wire(), {"action": "continue"})
            self.assertEqual(len(opened_all), 16)

            # Opening a 17th agent evicts agent-00 (index 0), NOT agent-01 (index 1).
            extra = request(event("extra-16"))
            extra["binding"]["agentId"] = "agent-16"
            extra["binding"]["sessionId"] = "session-16"
            self.assertEqual(owner.observe(HookEvent.from_request(extra)).to_wire(), {"action": "continue"})
            self.assertEqual(owner.open_lane_count, 16)
            self.assertTrue(opened_all[0].recorder.closed)
            self.assertFalse(opened_all[1].recorder.closed)

        owner.close()
        self.assertEqual(owner.open_lane_count, 0)
        self.assertTrue(all(item.recorder.closed for item in opened_all))

    def test_single_lane_error_evicts_only_failed_lane_preserving_healthy_open_lanes(self):
        from egregore_nexus.hooks import HookEvent
        owner = self.runner.HookLaneRecorder(self.root, BINDING["gateway"], GENERATION, max_open_lanes=16)
        self.addCleanup(owner.close)
        req_a = request(event("a-1")); req_a["binding"]["agentId"] = "agent-a"; req_a["binding"]["sessionId"] = "session-a"
        req_b = request(event("b-1")); req_b["binding"]["agentId"] = "agent-b"; req_b["binding"]["sessionId"] = "session-b"
        self.assertEqual(owner.observe(HookEvent.from_request(req_a)).to_wire(), {"action": "continue"})
        self.assertEqual(owner.observe(HookEvent.from_request(req_b)).to_wire(), {"action": "continue"})
        writer_a = owner._lanes["agent-a"]
        writer_b = owner._lanes["agent-b"]
        with patch.object(writer_b, "record", side_effect=RecorderError("native_outcome_unknown")):
            req_b2 = request(event("b-2")); req_b2["binding"]["agentId"] = "agent-b"; req_b2["binding"]["sessionId"] = "session-b"
            with self.assertRaises(RecorderError):
                owner.observe(HookEvent.from_request(req_b2))
        self.assertTrue(writer_b.recorder.closed)
        self.assertFalse(writer_a.recorder.closed)
        self.assertEqual(owner.open_lane_count, 1)
        owner.close()

    def test_batch_protocol_commits_multiple_events_in_one_native_transaction_and_reconciles(self):
        events = [event(f"b-{i}", {"kind": "text", "data": {"text": f"msg-{i}"}}) for i in range(10)]
        events[4] = event("b-4", {"kind": "tool_call", "data": {"id": "big", "output": "🦀" * 60000}})
        batch_req = {
            "protocol": "nexus.processing.batch/v1",
            "requestId": "batch-req-1",
            "generation": GENERATION,
            "events": [request(ev) for ev in events],
        }
        wrong_gen = copy.deepcopy(batch_req); wrong_gen["requestId"] = "batch-req-2"; wrong_gen["generation"] = "wrong"
        mixed_events = [request(event("m-1")), request(event("m-2"))]
        mixed_events[1]["binding"]["sessionId"] = "other-session"
        mixed_req = {
            "protocol": "nexus.processing.batch/v1",
            "requestId": "batch-req-3",
            "generation": GENERATION,
            "events": mixed_events,
        }
        # Exact retry of batch_req must succeed idempotently without advancing revision.
        retry_req = copy.deepcopy(batch_req); retry_req["requestId"] = "batch-req-4"
        child = self.run_child([batch_req, retry_req, wrong_gen, mixed_req])
        self.assertEqual(child.returncode, 0, child.stderr)
        replies = [json.loads(line) for line in child.stdout.splitlines()]
        self.assertEqual(replies[0], {
            "protocol": "nexus.processing.batch/v1", "requestId": "batch-req-1",
            "generation": GENERATION, "result": {"action": "continue", "count": 10},
        })
        self.assertEqual(replies[1], {
            "protocol": "nexus.processing.batch/v1", "requestId": "batch-req-4",
            "generation": GENERATION, "result": {"action": "continue", "count": 10},
        })
        self.assertEqual(replies[2]["error"], {"code": "identity_mismatch"})
        self.assertEqual(replies[3]["error"], {"code": "unavailable"})

        # All 10 events committed in ONE single native revision!
        status = self.history.read_status(self.root, BINDING)
        self.assertEqual(status["receipt"]["version"]["revision"], "1")
        page = self.history.read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 20})
        self.assertEqual(len(page["records"]), 10)
        reconstructed = [row.get("hook", row["record"]["payload"].get("event")) for row in page["records"]]
        self.assertEqual(reconstructed, events)

    def test_cli_validates_max_open_lanes_bounds(self):
        for bad in ("15", "33", "0"):
            child = subprocess.run(
                [sys.executable, "-B", "-m", "nexus_pact_recorder.hook_runner",
                 "--root", str(self.root), "--gateway", BINDING["gateway"],
                 "--generation", GENERATION, "--max-open-lanes", bad],
                input="", text=True, capture_output=True, timeout=10,
            )
            self.assertNotEqual(child.returncode, 0)
        for good in ("16", "24", "32"):
            child = subprocess.run(
                [sys.executable, "-B", "-m", "nexus_pact_recorder.hook_runner",
                 "--root", str(self.root), "--gateway", BINDING["gateway"],
                 "--generation", GENERATION, "--max-open-lanes", good],
                input="", text=True, capture_output=True, timeout=10,
            )
            self.assertEqual(child.returncode, 0, child.stderr)

    def test_failed_native_callback_is_not_implicit_continue(self):
        from egregore_nexus.hooks import HookEvent
        from nexus_pact_recorder.hook_storage import AgentHookRecorder
        owner = self.runner.HookLaneRecorder(self.root, BINDING["gateway"], GENERATION)
        self.addCleanup(owner.close)
        with patch.object(AgentHookRecorder, "record", side_effect=RecorderError("native_outcome_unknown")):
            with self.assertRaises(RecorderError):
                owner.observe(HookEvent.from_request(request()))
        self.assertIsNone(owner.lane)

    def test_readonly_service_schema_denies_mutations_and_emits_exact_status(self):
        reader = self.service.HookService(self.root)
        for op in ("open", "process", "record", "start"):
            with self.assertRaises(RecorderError):
                reader.request({"version": 1, "request_id": "read", "op": op, "binding": BINDING})
        self.assertFalse(self.root.exists())
        child = self.run_child([request()])
        self.assertEqual(child.returncode, 0, child.stderr)
        command = {"version": 1, "request_id": "read", "op": "status", "binding": BINDING}
        completed = subprocess.run([sys.executable, "-B", "-m", "nexus_pact_recorder.hook_service",
            "--root", str(self.root), "--read-only"], input=json.dumps(command) + "\n", text=True,
            capture_output=True, timeout=15)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        response = json.loads(completed.stdout)
        self.assertTrue(response["ok"], response)
        self.assertEqual(response["result"], self.history.read_status(self.root, BINDING))

    def test_runner_imports_no_sdk_reader_or_stream_subscriber(self):
        script = '''
import importlib.abc, sys
class NoReaders(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname in ('egregore_nexus.reader', 'nexus_pact_recorder.consumer', 'nexus_pact_recorder.service'):
            raise AssertionError('forbidden subscriber')
sys.meta_path.insert(0, NoReaders())
import nexus_pact_recorder.hook_runner, nexus_pact_recorder.hook_service
from egregore_nexus.hooks import HookEvent
'''
        child = subprocess.run([sys.executable, "-B", "-c", script], capture_output=True, text=True, timeout=10)
        self.assertEqual(child.returncode, 0, child.stderr)

    def test_shutdown_failure_remains_secret_free_and_nonzero(self):
        script = '''
import sys
from nexus_pact_recorder import hook_runner
def fail(self):
    raise RuntimeError('private-shutdown-detail')
hook_runner.HookLaneRecorder.close = fail
sys.argv = ['hook', '--root', sys.argv[1], '--gateway', sys.argv[2], '--generation', sys.argv[3]]
raise SystemExit(hook_runner.main())
'''
        child = subprocess.run([sys.executable, "-B", "-c", script, str(self.root), BINDING["gateway"], GENERATION],
            input="", capture_output=True, text=True, timeout=10)
        self.assertEqual(child.returncode, 1)
        self.assertEqual(child.stdout, "")
        self.assertNotIn("private-shutdown-detail", child.stderr)
        self.assertNotIn("Traceback", child.stderr)
        self.assertIn("hook recorder unavailable", child.stderr)

    def test_handle_single_and_batch_compaction_events_via_sdk_parse_request(self):
        from nexus_pact_recorder import hook_codec

        observed_single = []
        observed_batches = []

        class RecordingOwner:
            def observe(self, hook_event):
                wire = self._to_wire(hook_event)
                hook_codec.encode_records(BINDING, wire, GENERATION)
                observed_single.append(wire)
                return hook_event.continue_()

            def observe_batch(self, hook_events, checkpoint=None):
                wires = [self._to_wire(item) for item in hook_events]
                normalized, _ = hook_codec.encode_batch_records(BINDING, wires, GENERATION)
                observed_batches.append((normalized, checkpoint))
                return {"action": "continue", "count": len(normalized)}

            @staticmethod
            def _to_wire(hook_event):
                return {
                    "protocol": "nexus.agent-hook/v1",
                    "invocationId": hook_event.invocation_id,
                    "binding": {k: v for k, v in hook_event.binding.items()},
                    "document": {
                        "kind": hook_event.document["kind"],
                        "data": {k: v for k, v in hook_event.document["data"].items()},
                    },
                }

        owner = RecordingOwner()
        compaction_events = [
            event(f"cmp-{phase}", {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": phase}})
            for phase in ("started", "ended", "cleared")
        ]

        # Single-event protocol accepts all three compaction phases.
        for item in compaction_events:
            req = request(item)
            reply = self.runner._handle_single(req, GENERATION, owner)
            self.assertEqual(reply, {
                "protocol": "nexus.processing/v1",
                "requestId": req["requestId"],
                "invocationId": req["invocationId"],
                "generation": GENERATION,
                "result": {"action": "continue"},
            })
        self.assertEqual(len(observed_single), 3)

        # Batch protocol accepts mixed text + all three compaction phases in one batch.
        batch_items = [event("txt-1", {"kind": "text", "data": {"text": "hello"}}), *compaction_events]
        batch_req = {
            "protocol": "nexus.processing.batch/v1",
            "requestId": "batch-compaction-1",
            "generation": GENERATION,
            "events": [request(item) for item in batch_items],
        }
        batch_reply = self.runner._handle_batch(batch_req, GENERATION, owner)
        self.assertEqual(batch_reply, {
            "protocol": "nexus.processing.batch/v1",
            "requestId": "batch-compaction-1",
            "generation": GENERATION,
            "result": {"action": "continue", "count": 4},
        })
        self.assertEqual(len(observed_batches), 1)
        self.assertEqual(len(observed_batches[0][0]), 4)

        # Invalid compaction shapes fail closed with invalid_request before calling owner.
        invalid_requests = []
        for bad_doc in (
            {"kind": "compaction", "data": {"phase": "started"}},
            {"kind": "compaction", "data": {"operationId": "", "phase": "started"}},
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": "running"}},
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": "started"}, "purpose": "prompt"},
        ):
            invalid_requests.append(request(event("cmp-bad", bad_doc)))
        bad_input = request(event("cmp-input", {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": "started"}, "purpose": "prompt"}))
        bad_input["event"] = "agent.input"
        invalid_requests.append(bad_input)

        for bad_req in invalid_requests:
            single_err = self.runner._handle_single(bad_req, GENERATION, owner)
            self.assertEqual(single_err["error"], {"code": "invalid_request"})
            batch_err = self.runner._handle_batch({
                "protocol": "nexus.processing.batch/v1",
                "requestId": "batch-bad",
                "generation": GENERATION,
                "events": [request(compaction_events[0]), bad_req],
            }, GENERATION, owner)
            self.assertEqual(batch_err["error"], {"code": "invalid_request"})
        self.assertEqual(len(observed_single), 3)
        self.assertEqual(len(observed_batches), 1)

    def test_lru_eviction_reopens_single_per_agent_file_with_zero_segment_scans(self):
        # T-1049: HookLaneRecorder writes a single per-agent .pact file with no segment rotation,
        # so reopening an agent after LRU eviction never invokes sealed-segment scans.
        from unittest.mock import patch
        from nexus_pact_recorder import hook_storage
        from nexus_pact_recorder.hook_codec import agent_recording_identity

        owner = self.runner.HookLaneRecorder(
            self.root,
            BINDING["gateway"],
            GENERATION,
            max_open_lanes=1,
        )
        self.addCleanup(owner.close)

        import random
        for i in range(4):
            blob = random.Random(i).randbytes(16384).hex()
            ev = event(f"lane-a-{i}", {"kind": "text", "data": {"text": blob}})
            reply = self.runner._handle_single(request(ev), GENERATION, owner)
            self.assertEqual(reply["result"], {"action": "continue"})

        agent_dir = self.root / agent_recording_identity(BINDING["gateway"], BINDING["agentId"])
        self.assertFalse((agent_dir / "segments.json").exists())
        self.assertEqual(sorted(p.name for p in (agent_dir / "pact").glob("*.pact")), ["agent.pact"])

        # Evict agent A by opening agent B (max_open_lanes=1).
        ev_b = event("lane-b-0", {"kind": "text", "data": {"text": "other lane"}})
        ev_b["binding"] = {"agentId": "a_other", "runtimeId": "s_other", "sessionId": "s_other"}
        reply_b = self.runner._handle_single(request(ev_b), GENERATION, owner)
        self.assertEqual(reply_b["result"], {"action": "continue"})

        # Reopen agent A: single per-agent file requires zero segment scans.
        with patch.object(hook_storage, "_scan_segment_index", side_effect=AssertionError("unexpected rescan")):
            ev_a_again = event("lane-a-4", {"kind": "text", "data": {"text": "after lru reopen"}})
            reply_again = self.runner._handle_single(request(ev_a_again), GENERATION, owner)
            self.assertEqual(reply_again["result"], {"action": "continue"})


if __name__ == "__main__":
    unittest.main()
