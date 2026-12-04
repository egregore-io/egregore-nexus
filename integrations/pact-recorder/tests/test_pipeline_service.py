# SPDX-License-Identifier: Apache-2.0
"""Direct worker requests on new disposable targets; no stream client or Lens."""

import importlib.abc
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from nexus_pact_recorder.pipeline_service import PipelineService, wire_receipt
from nexus_pact_recorder.protocol import RecorderError
from test_pipeline import BINDING, DESTINATION, handoff


class PipelineServiceTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name) / "recordings"
        self.service = PipelineService(self.root)
        self.addCleanup(self.temporary.cleanup)
        self.addCleanup(self.service.close)
        self.binding = {"gateway": "http://127.0.0.1:4111", "agentId": "agent", "sessionId": "session"}
        self.destination = {"identity": "pact", "generation": "pact-v1"}

    def request(self, op, **fields):
        return self.service.request({"version": 1, "request_id": "r1", "op": op, **fields})

    def test_open_binds_without_creating_any_network_client(self):
        self.assertEqual(self.request("open", binding=self.binding, destination=self.destination),
                         {"binding": self.binding, "destination": self.destination})
        status = self.request("status")
        self.assertEqual(status["state"], "recording")
        self.assertIsNone(status["error"])
        self.assertIsNone(status["receipt"])
        self.assertFalse(hasattr(self.service, "client"))
        self.assertFalse(hasattr(self.service, "intake"))

    def test_closed_or_readonly_service_cannot_open_writer(self):
        reader = PipelineService(self.root, read_only=True)
        with self.assertRaises(RecorderError):
            reader.request({"version": 1, "request_id": "r", "op": "open",
                            "binding": self.binding, "destination": self.destination})
        self.assertFalse(self.root.exists())
        self.service.close()
        with self.assertRaises(RecorderError):
            self.request("open", binding=self.binding, destination=self.destination)
        self.assertFalse(self.root.exists())

    def test_open_rejects_credentials_and_strict_version_before_any_target(self):
        for version in (True, 1.0):
            with self.assertRaises(RecorderError):
                self.service.request({"version": version, "request_id": "r", "op": "open",
                                      "binding": self.binding, "destination": self.destination})
        with self.assertRaises(RecorderError):
            self.request("open", binding=self.binding, destination=self.destination, token="forbidden")
        self.assertFalse(self.root.exists())

    def test_gateway_rejected_origins_cannot_create_native_targets(self):
        for index, origin in enumerate(("http://host?", "http://host#", "http://host/a b", "http://host/a\\b")):
            with self.subTest(origin=origin):
                root = Path(self.temporary.name) / str(index)
                service = PipelineService(root)
                self.addCleanup(service.close)
                with self.assertRaises(RecorderError):
                    service.request({"version": 1, "request_id": "open", "op": "open",
                                     "binding": {**self.binding, "gateway": origin}, "destination": self.destination})
                self.assertFalse(root.exists())

    def test_service_import_does_not_import_sdk_client(self):
        script = '''
import importlib.abc, sys
class NoSDK(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'egregore_nexus' or fullname.startswith('egregore_nexus.'):
            raise AssertionError('direct worker attempted SDK import')
sys.meta_path.insert(0, NoSDK())
import nexus_pact_recorder.pipeline_service
'''
        completed = subprocess.run([sys.executable, "-B", "-c", script],
                                   capture_output=True, timeout=10, env=os.environ.copy())
        self.assertEqual(completed.returncode, 0, completed.stderr.decode())

    def test_direct_process_ack_follows_commit_and_history_read_has_no_second_write(self):
        self.request("open", binding=BINDING, destination=DESTINATION)
        value = handoff()
        self.assertEqual(self.request("process", handoff=value), {"handoffId": value["handoffId"], "committed": True})
        status = self.request("status")
        self.assertEqual(status["receipt"]["version"]["revision"], "1")
        self.assertIsNone(status["receipt"]["checkpoint"])
        reader = PipelineService(self.root, read_only=True)
        self.addCleanup(reader.close)
        page = reader.request({"version": 1, "request_id": "read", "op": "history", "binding": BINDING,
                               "destination": DESTINATION, "query": {"cursor": None, "direction": "before", "limit": 1}})
        self.assertEqual(page["records"][0]["record"]["payload"]["handoff"], value)
        self.assertEqual(self.request("status"), status)
        self.assertEqual(self.request("process", handoff=value), {"handoffId": value["handoffId"], "committed": True})
        self.assertEqual(self.request("status"), status)

    def test_native_integer_coordinates_are_not_rounded_for_javascript(self):
        self.request("open", binding=BINDING, destination=DESTINATION)
        self.request("process", handoff=handoff())
        native = self.service.pipeline.status()["latest_receipt"]
        native["version"]["revision"] = 2**64 - 1
        native["version"]["generation"] = 2**53 + 1
        encoded = wire_receipt(native)
        self.assertEqual(encoded["version"]["revision"], "18446744073709551615")
        self.assertEqual(encoded["version"]["generation"], "9007199254740993")
        self.assertIs(type(native["version"]["revision"]), int)

    def test_process_rejection_is_not_acknowledged_or_allowed_to_poison_followup(self):
        self.request("open", binding=BINDING, destination=DESTINATION)
        value = handoff()
        value["binding"]["sessionId"] = "foreign"
        with self.assertRaises(RecorderError):
            self.request("process", handoff=value)
        self.assertEqual(self.service.pipeline.status()["version"]["revision"], 0)
        self.assertEqual(self.request("status")["state"], "error")
        with self.assertRaises(RecorderError) as failure:
            self.request("process", handoff=handoff())
        self.assertEqual(failure.exception.code, "reopen_required")

    def test_actual_jsonl_entry_uses_direct_open_process_close(self):
        commands = [
            {"version": 1, "request_id": "open", "op": "open", "binding": BINDING, "destination": DESTINATION},
            {"version": 1, "request_id": "process", "op": "process", "handoff": handoff()},
            {"version": 1, "request_id": "close", "op": "close"},
        ]
        run = subprocess.run([sys.executable, "-B", "-m", "nexus_pact_recorder.pipeline_service", "--root", str(self.root)],
                             input="".join(json.dumps(command) + "\n" for command in commands),
                             capture_output=True, text=True, timeout=20)
        self.assertEqual(run.returncode, 0, run.stderr)
        replies = [json.loads(line) for line in run.stdout.splitlines()]
        self.assertEqual(len(replies), 3)
        self.assertTrue(all(row["ok"] is True for row in replies), replies)
        self.assertEqual(replies[1]["result"], {"handoffId": "handoff-invocation-a", "committed": True})


if __name__ == "__main__":
    unittest.main()
