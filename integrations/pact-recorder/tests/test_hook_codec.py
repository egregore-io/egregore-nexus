# SPDX-License-Identifier: Apache-2.0
"""Plain observed output is evidence, never a fabricated processing receipt."""

import copy
import importlib
import importlib.util
import json
from pathlib import Path
import unittest

from nexus_pact_recorder.protocol import RecorderError, encode_response

BINDING = {"gateway": "http://localhost:19200", "agentId": "agent-a", "sessionId": "session-a"}
GENERATION = "hook-v1"


def event(invocation="observed-a", document=None, *, runtime="runtime-a"):
    return {"protocol": "nexus.agent-hook/v1", "invocationId": invocation,
            "binding": {"agentId": BINDING["agentId"], "runtimeId": runtime, "sessionId": BINDING["sessionId"]},
            "document": copy.deepcopy(document if document is not None else {
                "kind": "text", "data": {"text": "", "null": None, "metadata": [True, 1, "🦀"]}})}


class HookCodecTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec("nexus_pact_recorder.hook_codec"),
                             "Plain hook evidence codec is not implemented")
        self.codec = importlib.import_module("nexus_pact_recorder.hook_codec")

    def test_all_producers_roundtrip_without_processing_or_cursor_fiction(self):
        cases = json.loads((Path(__file__).with_name("fixtures") / "processing.producers.v1.json").read_text())
        for case in cases["valid"]:
            with self.subTest(name=case["name"]):
                value = event(case["name"], case["document"])
                frozen = self.codec.validate_event(value, BINDING)
                self.assertEqual(encode_response(frozen), encode_response(value))
                self.assertIsNot(frozen, value)
                records = self.codec.encode_records(BINDING, frozen, GENERATION)
                self.assertEqual(records[-1]["kind"], "nexus.recording.hook.v1")
                self.assertEqual(records[-1]["payload"]["generation"], GENERATION)
                self.assertEqual(self.codec.decode_records(records, BINDING), value)
                self.assertFalse({"core", "prepared", "sourceSeq", "cursor", "epoch", "generation"} & value.keys())

    def test_invalid_closed_envelope_and_producers_are_rejected(self):
        variants = []
        for key, value in (("protocol", "nexus.processing.handoff/v1"), ("invocationId", True),
                           ("invocationId", ""), ("generation", GENERATION), ("core", {}), ("prepared", {})):
            item = event(); item[key] = value; variants.append(item)
        for key in ("agentId", "runtimeId", "sessionId"):
            item = event(); item["binding"][key] = "\n"; variants.append(item)
        item = event(); item["binding"]["agentId"] = "foreign"; variants.append(item)
        item = event(); item["document"]["purpose"] = "prompt"; variants.append(item)
        cases = json.loads((Path(__file__).with_name("fixtures") / "processing.producers.v1.json").read_text())
        variants.extend(event(document=document) for document in cases["invalidDocuments"])
        for invalid in (float("nan"), -0.0, 2**53, "\ud800", (1,), {1: "bad"}):
            variants.append(event(document={"kind": "turn_end", "data": {"metadata": invalid}}))
        for item in variants:
            with self.subTest(item=repr(item)[:120]), self.assertRaises(RecorderError):
                self.codec.validate_event(item, BINDING)

    def test_large_and_deep_events_use_verified_neutral_chunks(self):
        deep = None
        for _ in range(61):
            deep = [deep]
        values = [event(document={"kind": "plan", "data": {"text": "🦀" * 60000, "entries": []}}),
                  event(document={"kind": "turn_end", "data": {"metadata": deep}})]
        for value in values:
            with self.subTest(kind=value["document"]["kind"]):
                records = self.codec.encode_records(BINDING, self.codec.validate_event(value, BINDING), GENERATION)
                self.assertGreater(len(records), 1)
                self.assertTrue(all(row["index_keys"] == [] for row in records[:-1]))
                self.assertEqual(self.codec.decode_records(records, BINDING), value)
                tampered = copy.deepcopy(records)
                tampered[0]["payload"]["index"] = True
                with self.assertRaises(RecorderError):
                    self.codec.decode_records(tampered, BINDING)
                tampered = copy.deepcopy(records)
                tampered[0]["payload"]["data"] += " "
                with self.assertRaises(RecorderError):
                    self.codec.decode_records(tampered, BINDING)

    def test_generation_does_not_change_target_or_invocation_identity(self):
        value = event()
        first = self.codec.encode_records(BINDING, value, "hook-v1")
        second = self.codec.encode_records(BINDING, value, "hook-v2")
        self.assertEqual(first[-1]["record_id"], second[-1]["record_id"])
        self.assertNotEqual(encode_response(first), encode_response(second))
        self.assertTrue(self.codec.source_identity(BINDING).startswith("nexus-hook:"))
        self.assertTrue(self.codec.recording_identity(BINDING).startswith("nexus_hook_"))
        self.assertNotIn(BINDING["sessionId"], self.codec.recording_identity(BINDING))

    def test_compaction_events_roundtrip_and_invalid_shapes_are_rejected(self):
        valid_docs = [
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": "started", "trigger": "auto"}},
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": "ended",
                                            "durationMs": 412, "detail": None}},
            {"kind": "compaction", "data": {"operationId": "cmp-2", "phase": "cleared"}},
        ]
        events = []
        for index, doc in enumerate(valid_docs):
            with self.subTest(phase=doc["data"]["phase"]):
                value = event(f"compaction-{index}", doc)
                events.append(value)
                frozen = self.codec.validate_event(value, BINDING)
                self.assertEqual(encode_response(frozen), encode_response(value))
                records = self.codec.encode_records(BINDING, frozen, GENERATION)
                self.assertEqual(records[-1]["kind"], "nexus.recording.hook.v1")
                self.assertEqual(self.codec.decode_records(records, BINDING), value)

        normalized, batch_records = self.codec.encode_batch_records(BINDING, events, GENERATION)
        self.assertEqual(normalized, events)
        self.assertEqual(len(batch_records), len(events))

        invalid_docs = [
            {"kind": "compaction", "data": {"phase": "started"}},
            {"kind": "compaction", "data": {"operationId": "", "phase": "started"}},
            {"kind": "compaction", "data": {"operationId": 123, "phase": "started"}},
            {"kind": "compaction", "data": {"operationId": True, "phase": "started"}},
            {"kind": "compaction", "data": {"operationId": "cmp-1"}},
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": ""}},
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": "running"}},
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": None}},
            {"kind": "compaction", "data": {"operationId": "cmp-1", "phase": "started"}, "purpose": "prompt"},
        ]
        for doc in invalid_docs:
            with self.subTest(invalid=doc), self.assertRaises(RecorderError):
                self.codec.validate_event(event("compaction-bad", doc), BINDING)


if __name__ == "__main__":
    unittest.main()
