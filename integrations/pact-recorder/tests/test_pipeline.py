# SPDX-License-Identifier: Apache-2.0
"""Direct worker qualification: private temporary targets, actual native extension."""

import copy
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

from nexus_pact_recorder.native import EvidenceRecorder, Recorder
from nexus_pact_recorder.protocol import RecorderError, encode_response
from test_native import WriterProxy


BINDING = {"gateway": "http://localhost:19200", "agentId": "agent-a", "sessionId": "session-a"}
DESTINATION = {"identity": "pact-recorder", "generation": "destination-v1"}


def handoff(invocation="invocation-a", *, kind="text", data=None, event="agent.output"):
    if data is None:
        data = {"text": "", "empty": "", "nullable": None, "unicode": "你好 🪷",
                "image": {"type": "image", "url": "data:image/png;base64,AA=="},
                "metadata": {"nested": [True, False, 1, 1.25, [], {}]}}
    binding = {"agentId": BINDING["agentId"], "runtimeId": "runtime-a", "sessionId": BINDING["sessionId"]}
    document = {"kind": kind, "data": data}
    if event == "agent.input":
        document["purpose"] = "prompt"
    prepared = {"protocol": "nexus.processing/v1", "invocationId": invocation,
                "generation": "program-v1", "event": event, "binding": binding,
                "originalDocument": document, "handlerApplied": False,
                "resolution": {"action": "continue", "document": copy.deepcopy(document)},
                # Opaque Gateway digest fixture: Python must not pretend to reauthenticate JS JSON.
                "preparedDigest": "a" * 64}
    return {"protocol": "nexus.processing.handoff/v1", "handoffId": "handoff-" + invocation,
            "invocationId": invocation, "generation": prepared["generation"], "event": event,
            "binding": copy.deepcopy(binding), "preparedDigest": prepared["preparedDigest"],
            "prepared": prepared, "core": {"kind": "stored" if event == "agent.output" else "native_accepted",
                                          "receipt": {"identity": "core-owned", "nil": None}},
            "destination": copy.deepcopy(DESTINATION)}


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec("nexus_pact_recorder.pipeline"),
                             "Direct ProcessingHandoff pipeline is not implemented")
        self.Pipeline = importlib.import_module("nexus_pact_recorder.pipeline").Pipeline
        self.codec = importlib.import_module("nexus_pact_recorder.pipeline_codec")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "recordings"

    def open(self, *, create=True, binding=None, destination=None):
        pipeline = self.Pipeline.open(self.root, binding or BINDING, destination or DESTINATION, create=create)
        self.addCleanup(pipeline.close)
        return pipeline

    def records(self, pipeline, receipt):
        import pactree
        handle = pactree.open_handle(pipeline.recorder.path)
        try:
            return [handle.extension(row_id, at_revision=receipt["version"]["revision"])["record"]
                    for row_id in receipt["row_ids"]]
        finally:
            handle.close()

    def test_import_does_not_load_sdk_client_or_subscriber(self):
        code = """
import importlib.abc, sys
class RefuseSDK(importlib.abc.MetaPathFinder):
 def find_spec(self, fullname, path=None, target=None):
  if fullname in ('nexus', 'egregore_nexus') or fullname.startswith(('nexus.', 'nexus_sdk', 'egregore_nexus.')):
   raise AssertionError('SDK must not be imported')
sys.meta_path.insert(0, RefuseSDK())
import nexus_pact_recorder.pipeline
assert 'nexus_pact_recorder.consumer' not in sys.modules
"""
        completed = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_full_handoff_roundtrip_null_checkpoint_and_no_context_rows(self):
        import pactree
        pipeline = self.open()
        handle = pactree.open_handle(pipeline.recorder.path)
        initial = handle.info()["stats"]
        handle.close()
        value = handoff()
        result = pipeline.process(value)
        self.assertEqual(result["status"], "committed")
        self.assertIsNone(result["receipt"]["checkpoint"])
        self.assertNotEqual(result["receipt"]["request_digest"], value["preparedDigest"])
        records = self.records(pipeline, result["receipt"])
        self.assertEqual(records[0]["payload"]["handoff"], value)
        self.assertEqual(self.codec.decode_records(records, BINDING), value)
        self.assertEqual(json.loads((pipeline.recorder.directory / "manifest.json").read_text())["version"], 3)
        self.assertTrue(result["receipt"]["source"].startswith("nexus-pipeline:"))
        handle = pactree.open_handle(pipeline.recorder.path)
        self.assertEqual(handle.info()["stats"], initial)
        handle.close()

    def test_every_document_kind_preserves_full_payload(self):
        pipeline = self.open()
        examples = {"text": {"text": ""}, "thinking": {"text": "private 💭"},
                    "user_input": {"text": ""}, "tool_call": {"id": "tool-1", "tool": "shell",
                    "input": {"cmd": "pwd"}, "output": None, "title": ""},
                    "plan": {"entries": [{"text": "one", "status": "pending"}]},
                    "commands": {"commands": []}, "turn_end": {}}
        for kind, data in examples.items():
            value = handoff(kind, kind=kind, data=data)
            result = pipeline.process(value)
            self.assertEqual(self.codec.decode_records(self.records(pipeline, result["receipt"]), BINDING), value)

    def test_reopen_retry_after_later_commit_resubmits_native_batch(self):
        pipeline = self.open()
        value = handoff()
        first = pipeline.process(value)
        pipeline.process(handoff("second"))
        pipeline.close()
        pipeline = self.open(create=False)
        native = pipeline.recorder.writer
        append = Mock(wraps=native.append_extensions)
        pipeline.recorder.writer = WriterProxy(native, append_extensions=append)
        before = pipeline.status()
        result = pipeline.process(value)
        self.assertEqual(result, {"status": "already_committed", "receipt": first["receipt"]})
        append.assert_called_once()
        batch = append.call_args.args[0]
        self.assertEqual(batch["expected"], before["version"])
        self.assertIsNone(batch["previous_checkpoint"])
        self.assertIsNone(batch["checkpoint"])
        self.assertEqual(pipeline.status(), before)
        self.assertFalse((pipeline.recorder.directory / "pending.json").exists())
        pipeline.close()  # SQLite's active ownership lock may have a transient rollback journal.
        self.assertEqual({p.name for p in pipeline.recorder.directory.iterdir()},
                         {"pact", "manifest.json", "ownership.sqlite3"})

    def test_same_invocation_changes_reject_before_append_or_journal(self):
        pipeline = self.open()
        original = handoff()
        pipeline.process(original)
        native = pipeline.recorder.writer
        append = Mock(wraps=native.append_extensions)
        pipeline.recorder.writer = WriterProxy(native, append_extensions=append)
        before = pipeline.status()
        variants = []
        value = copy.deepcopy(original); value["handoffId"] += "-changed"; variants.append(value)
        value = copy.deepcopy(original)
        value["generation"] = value["prepared"]["generation"] = "program-v2"; variants.append(value)
        value = copy.deepcopy(original)
        value["binding"]["runtimeId"] = value["prepared"]["binding"]["runtimeId"] = "runtime-b"; variants.append(value)
        value = copy.deepcopy(original); value["core"]["receipt"]["extra"] = 1; variants.append(value)
        value = copy.deepcopy(original)
        for doc in (value["prepared"]["originalDocument"], value["prepared"]["resolution"]["document"]):
            doc["data"]["text"] = "changed"
        variants.append(value)
        for value in variants:
            with self.subTest(value=value["handoffId"]):
                with self.assertRaises(RecorderError) as caught:
                    pipeline.process(value)
                self.assertEqual(caught.exception.code, "idempotency_conflict")
                self.assertEqual(pipeline.status(), before)
        append.assert_not_called()
        self.assertFalse((pipeline.recorder.directory / "pending.json").exists())

    def test_destination_generation_is_not_a_new_target_or_invocation(self):
        pipeline = self.open()
        pipeline.process(handoff())
        path = pipeline.recorder.path
        pipeline.close()
        destination = {**DESTINATION, "generation": "destination-v2"}
        pipeline = self.open(create=False, destination=destination)
        self.assertEqual(pipeline.recorder.path, path)
        value = handoff(); value["destination"] = destination
        with self.assertRaises(RecorderError) as caught:
            pipeline.process(value)
        self.assertEqual(caught.exception.code, "idempotency_conflict")
        self.assertEqual(pipeline.status()["version"]["revision"], 1)

    def test_large_handoff_is_losslessly_chunked_in_one_native_commit(self):
        pipeline = self.open()
        value = handoff(data={"text": "🪷" * 70_000})
        self.assertGreater(len(encode_response(value)), 512 * 1024)
        result = pipeline.process(value)
        records = self.records(pipeline, result["receipt"])
        self.assertGreater(len(records), 1)
        self.assertEqual(records[-1]["kind"], self.codec.KIND)
        for record in records:
            self.assertLessEqual(len(encode_response(record)), 1024 * 1024)
        self.assertEqual(self.codec.decode_records(records, BINDING), value)
        self.assertEqual(result["receipt"]["version"]["revision"], 1)
        pipeline.process(handoff("later"))
        self.assertEqual(pipeline.process(value)["status"], "already_committed")

    def test_oversized_handoff_or_encoded_batch_never_appends(self):
        pipeline = self.open()
        native = pipeline.recorder.writer
        append = Mock(wraps=native.append_extensions)
        pipeline.recorder.writer = WriterProxy(native, append_extensions=append)
        before = pipeline.status()
        # First exceeds only the escaped JSON-text batch limit; second also exceeds input limit.
        for text in ("\\" * 1_600_000, "x" * 4_300_000):
            with self.subTest(length=len(text)), self.assertRaises(RecorderError) as caught:
                pipeline.process(handoff(data={"text": text}))
            self.assertEqual(caught.exception.code, "frame_too_large")
            self.assertEqual(pipeline.status(), before)
            self.assertFalse((pipeline.recorder.directory / "pending.json").exists())
        append.assert_not_called()

    def test_old_manifests_are_rejected_before_native_open_without_mutation(self):
        import pactree
        for cls in (Recorder, EvidenceRecorder):
            root = self.root / str(cls.manifest_version)
            recording_id = self.codec.recording_identity(BINDING, DESTINATION["identity"])
            source = self.codec.source_identity(BINDING, DESTINATION["identity"])
            old = cls.open(root, recording_id, source, create=True)
            path = old.path
            old.close()
            before = {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}
            with patch.object(pactree, "open_append_writer", wraps=pactree.open_append_writer) as opened:
                with self.assertRaises(RecorderError):
                    self.Pipeline.open(root, BINDING, DESTINATION, create=False)
                opened.assert_not_called()
            self.assertEqual({p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}, before)
            self.assertTrue(path.exists())

    def test_invalid_closed_schema_portability_and_core_disposition_preflight(self):
        pipeline = self.open()
        invalid = []
        for path, replacement in [(("protocol",), "wrong"), (("unexpected",), 1),
                (("generation",), True), (("binding", "agentId"), "other"),
                (("prepared", "handlerApplied"), 1), (("prepared", "handlerApplied"), 1.0),
                (("prepared", "preparedDigest"), "b" * 64),
                (("prepared", "original"), {}), (("prepared", "resolution", "action"), "replace"),
                (("core", "kind"), "native_accepted"), (("core", "receipt"), {}),
                (("destination", "generation"), "wrong"),
                (("prepared", "originalDocument", "data", "bad"), float("nan")),
                (("prepared", "originalDocument", "data", "bad"), -0.0),
                (("prepared", "originalDocument", "data", "bad"), 2**53),
                (("prepared", "originalDocument", "data", "bad"), (1, 2)),
                (("prepared", "originalDocument", "data", "bad"), "\ud800"),
                (("prepared", "originalDocument", "data", "bad"), {1: "non-string key"}),
                (("prepared", "originalDocument", "purpose"), "prompt"),
                (("prepared", "resolution", "document", "data", "text"), "unapproved")]:
            value = handoff(); node = value
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = replacement
            invalid.append(value)
        for index, value in enumerate(invalid):
            with self.subTest(index=index), self.assertRaises(RecorderError):
                pipeline.process(value)
        self.assertEqual(pipeline.status()["version"]["revision"], 0)
        self.assertFalse((pipeline.recorder.directory / "pending.json").exists())

    def test_rejected_input_and_content_only_replacement(self):
        pipeline = self.open()
        rejected = handoff("reject", event="agent.input")
        rejected["prepared"]["handlerApplied"] = True
        rejected["prepared"]["resolution"].update(action="reject_input", rejectionReason="policy")
        rejected["core"]["kind"] = "rejected"
        self.assertEqual(pipeline.process(rejected)["status"], "committed")
        replacement = handoff("replace")
        replacement["prepared"]["handlerApplied"] = True
        replacement["prepared"]["resolution"]["document"]["data"]["text"] = "derived"
        self.assertEqual(pipeline.process(replacement)["status"], "committed")
        changed = handoff("illegal")
        changed["prepared"]["handlerApplied"] = True
        changed["prepared"]["resolution"]["document"]["data"]["image"]["url"] = "changed"
        with self.assertRaises(RecorderError):
            pipeline.process(changed)

    def test_deep_valid_handoff_roundtrips_without_wrapper_depth_penalty(self):
        nested = "leaf"
        for _ in range(60):
            nested = [nested]
        value = handoff(data={"text": "", "nested": nested})
        pipeline = self.open()
        result = pipeline.process(value)
        self.assertEqual(self.codec.decode_records(self.records(pipeline, result["receipt"]), BINDING), value)

    def test_tampered_indexed_receipt_and_rows_are_refused_before_append(self):
        import pactree
        pipeline = self.open()
        value = handoff()
        pipeline.process(value)
        native = pipeline.recorder.writer
        append = Mock(wraps=native.append_extensions)
        pipeline.recorder.writer = WriterProxy(native, append_extensions=append)
        original_open = pactree.open_handle
        for target, key, replacement in (("payload", "generation", True), ("payload", "revision", 1.0),
                ("payload", "previous_checkpoint", "fake"), ("payload", "transaction_id", "wrong"),
                ("payload", "request_digest", "f" * 64), ("row", "ordinal", True),
                ("row", "revision", True), ("row", "transaction_id", "wrong"),
                ("row", "transaction_id", None),
                ("extension", "ordinal", False), ("extension", "transaction_id", "wrong")):
            def opened(*args, **kwargs):
                handle = original_open(*args, **kwargs)
                def page(**query):
                    result = handle.extensions(**query)
                    if target in ("row", "payload"):
                        node = result["rows"][0]
                        if target == "payload":
                            node = node["record"]["payload"]
                        if replacement is None:
                            node.pop(key)
                        else:
                            node[key] = replacement
                    return result
                def extension(*args, **kwargs):
                    result = handle.extension(*args, **kwargs)
                    if target == "extension":
                        result[key] = replacement
                    return result
                return WriterProxy(handle, extensions=page, extension=extension)
            with self.subTest(target=target, key=key), patch.object(pactree, "open_handle", side_effect=opened):
                with self.assertRaises(RecorderError):
                    pipeline.process(value)
            self.assertEqual(pipeline.status()["version"]["revision"], 1)
            self.assertFalse((pipeline.recorder.directory / "pending.json").exists())
        append.assert_not_called()

    def test_child_native_commit_then_exit_73_reconciles_exact_retry(self):
        pipeline = self.open(); pipeline.close()
        code = """
import json, os, sys
from pathlib import Path
from nexus_pact_recorder.pipeline import Pipeline
from test_native import WriterProxy
root, binding, destination, value = json.loads(sys.stdin.read())
p = Pipeline.open(Path(root), binding, destination, create=False)
writer = p.recorder.writer
def crash(batch):
 writer.append_extensions(batch)
 os._exit(73)
p.recorder.writer = WriterProxy(writer, append_extensions=crash)
p.process(value)
"""
        env = dict(os.environ)
        # Installed-wheel qualification deliberately has no source PYTHONPATH.
        # Only this fixture module is needed by the disposable crash child.
        env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(Path(__file__).parent), env.get("PYTHONPATH")]))
        child = subprocess.run([sys.executable, "-c", code],
            input=json.dumps([str(self.root), BINDING, DESTINATION, handoff()]),
            text=True, capture_output=True, env=env)
        self.assertEqual(child.returncode, 73, child.stderr)
        pipeline = self.open(create=False)
        result = pipeline.process(handoff())
        self.assertEqual(result["status"], "already_committed")
        self.assertEqual(result["receipt"]["version"]["revision"], 1)
        self.assertFalse((pipeline.recorder.directory / "pending.json").exists())


if __name__ == "__main__":
    unittest.main()
