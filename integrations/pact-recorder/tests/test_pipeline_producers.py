# SPDX-License-Identifier: Apache-2.0
"""Frozen producer compatibility at both direct handoff and evidence read gates."""

import copy
import hashlib
import json
from pathlib import Path
import unittest

from nexus_pact_recorder import pipeline_codec as codec
from nexus_pact_recorder.protocol import RecorderError, encode_response


# Exact generic contract c61d407849225b6345a680ad43b34febdecf326e; no mutable checkout dependency.
FIXTURE = Path(__file__).with_name("fixtures") / "processing.producers.v1.json"
FIXTURE_SHA256 = "27502f6f928576ff226be0c7b807237daaf01a7cc0e96297ce68a7350f034c33"
CASES = json.loads(FIXTURE.read_bytes())
BINDING = {"gateway": "http://localhost:19200", "agentId": "agent-a", "sessionId": "session-a"}
DESTINATION = {"identity": "pact-recorder", "generation": "destination-v1"}


def producer_handoff(document, replacement=None, *, handler_applied=False):
    lane = {"agentId": BINDING["agentId"], "runtimeId": "runtime-a", "sessionId": BINDING["sessionId"]}
    prepared = {"protocol": "nexus.processing/v1", "invocationId": "producer-work",
                "generation": "program-v1", "event": "agent.output", "binding": copy.deepcopy(lane),
                "originalDocument": copy.deepcopy(document), "handlerApplied": handler_applied,
                "resolution": {"action": "continue", "document": copy.deepcopy(
                    document if replacement is None else replacement)}, "preparedDigest": "a" * 64}
    return {"protocol": "nexus.processing.handoff/v1", "handoffId": "producer-handoff",
            "invocationId": prepared["invocationId"], "generation": prepared["generation"],
            "event": prepared["event"], "binding": lane, "preparedDigest": prepared["preparedDigest"],
            "prepared": prepared, "core": {"kind": "stored", "receipt": {"workId": "producer-work"}},
            "destination": copy.deepcopy(DESTINATION)}


class PipelineProducerTests(unittest.TestCase):
    def assert_roundtrip(self, value, *, chunked=False):
        frozen = copy.deepcopy(value)
        try:
            validated = codec.validate_handoff(value, BINDING, DESTINATION)
        except RecorderError as error:
            self.fail(f"Valid producer handoff rejected: {error.code}")
        self.assertEqual(encode_response(validated), encode_response(frozen))
        records = codec.encode_records(BINDING, validated)
        self.assertEqual(len(records) > 1, chunked)
        self.assertEqual(encode_response(codec.decode_records(records, BINDING)), encode_response(frozen))
        self.assertEqual(encode_response(value), encode_response(frozen))

    def assert_rejected(self, value):
        with self.assertRaises(RecorderError):
            codec.validate_handoff(value, BINDING, DESTINATION)
        # encode_records is lowering only; a reconstructed read must independently gate the handoff.
        with self.assertRaises(RecorderError):
            codec.decode_records(codec.encode_records(BINDING, value), BINDING)

    def test_frozen_fixture_hash_and_inventory(self):
        self.assertEqual(hashlib.sha256(FIXTURE.read_bytes()).hexdigest(), FIXTURE_SHA256)
        self.assertEqual(CASES["protocol"], "nexus.processing/v1")
        self.assertEqual(len(CASES["valid"]), 13)
        self.assertEqual(sum("replacement" in case for case in CASES["valid"]), 5)
        self.assertEqual(len(CASES["invalidDocuments"]), 10)
        self.assertEqual(len(CASES["invalidReplacements"]), 19)

    def test_every_producer_document_roundtrips_with_or_without_handler(self):
        for case in CASES["valid"]:
            for applied in (False, True):
                with self.subTest(name=case["name"], handler_applied=applied):
                    self.assert_roundtrip(producer_handoff(case["document"], handler_applied=applied))

    def test_every_permitted_producer_replacement_roundtrips(self):
        for case in CASES["valid"]:
            if "replacement" in case:
                with self.subTest(name=case["name"]):
                    self.assert_roundtrip(producer_handoff(case["document"], case["replacement"],
                                                           handler_applied=True))

    def test_every_invalid_document_is_rejected_on_each_side(self):
        valid = {"kind": "text", "data": {"text": ""}}
        for index, document in enumerate(CASES["invalidDocuments"]):
            for original, resolved in ((document, valid), (valid, document), (document, document)):
                with self.subTest(index=index, original=original, resolved=resolved):
                    self.assert_rejected(producer_handoff(original, resolved, handler_applied=True))

    def test_every_readonly_or_presence_changing_replacement_is_rejected(self):
        for index, case in enumerate(CASES["invalidReplacements"]):
            with self.subTest(index=index):
                self.assert_rejected(producer_handoff(case["original"], case["replacement"], handler_applied=True))

    def test_no_handler_cannot_change_even_editable_content(self):
        for case in CASES["valid"]:
            if "replacement" in case:
                with self.subTest(name=case["name"]):
                    self.assert_rejected(producer_handoff(case["document"], case["replacement"]))

    def test_tool_provider_strings_are_not_authority_tokens(self):
        for value in ("", " \n\t\x00\x7f\u0085", "x" * 4097):
            with self.subTest(value=repr(value[:20])):
                self.assert_roundtrip(producer_handoff({"kind": "tool_call", "data": {"id": value, "tool": value}}))

    def test_tool_editable_presence_and_other_metadata_stay_readonly(self):
        for key in ("title", "input", "output"):
            before = {"kind": "tool_call", "data": {"id": ""}}
            after = copy.deepcopy(before)
            after["data"][key] = None
            for original, resolved in ((before, after), (after, before)):
                with self.subTest(key=key, original=original):
                    self.assert_rejected(producer_handoff(original, resolved, handler_applied=True))
        for kind, data in (("plan", {"text": "", "entries": []}), ("tool_call", {"id": ""}),
                           ("turn_end", {"reason": None})):
            for before, after in (({}, {"metadata": None}), ({"metadata": None}, {}),
                                  ({"metadata": True}, {"metadata": 1})):
                with self.subTest(kind=kind, before=before, after=after):
                    self.assert_rejected(producer_handoff({"kind": kind, "data": {**data, **before}},
                        {"kind": kind, "data": {**data, **after}}, handler_applied=True))

    def test_authority_tokens_and_exact_bindings_remain_strict(self):
        paths = [("handoffId",), ("invocationId",), ("generation",),
                 *(("binding", key) for key in ("agentId", "runtimeId", "sessionId")),
                 ("destination", "identity"), ("destination", "generation")]
        for path in paths:
            for invalid in ("", " ", "source\n", True):
                value = producer_handoff({"kind": "plan", "data": {"text": ""}})
                node = value
                for key in path[:-1]:
                    node = node[key]
                node[path[-1]] = invalid
                if path[0] in ("invocationId", "generation", "binding"):
                    value["prepared"][path[0]] = copy.deepcopy(value[path[0]])
                with self.subTest(path=path, invalid=invalid):
                    self.assert_rejected(value)
        for key in ("agentId", "sessionId"):
            value = producer_handoff({"kind": "turn_end", "data": {"reason": None}})
            value["binding"][key] = value["prepared"]["binding"][key] = "foreign"
            with self.subTest(foreign=key):
                self.assert_rejected(value)

    def test_handler_applied_requires_boolean(self):
        for invalid in (0, 1, "false", None):
            with self.subTest(invalid=invalid):
                self.assert_rejected(producer_handoff({"kind": "plan", "data": {"text": ""}},
                                                      handler_applied=invalid))

    def test_portable_json_number_and_unicode_limits_remain(self):
        for invalid in (float("nan"), float("inf"), -float("inf"), -0.0, 2**53, -(2**53), "\ud800"):
            with self.subTest(invalid=repr(invalid)):
                self.assert_rejected(producer_handoff({"kind": "turn_end", "data": {"metadata": invalid}}))

    def test_depth_boundary_remains_66_and_deep_valid_records_use_chunks(self):
        # resolution.document.data.metadata starts at depth 5 (one below the original).
        for levels in (61, 62):
            nested = None
            for _ in range(levels):
                nested = [nested]
            value = producer_handoff({"kind": "turn_end", "data": {"metadata": nested}})
            with self.subTest(levels=levels):
                if levels == 61:
                    self.assert_roundtrip(value, chunked=True)
                else:
                    self.assert_rejected(value)

    def test_large_producer_records_keep_existing_chunk_encoding(self):
        for kind, data in (("plan", {"text": "", "entries": []}), ("tool_call", {"id": ""}),
                           ("turn_end", {"reason": None})):
            with self.subTest(kind=kind):
                value = producer_handoff({"kind": kind, "data": {**data, "metadata": "🦀" * 30_000}})
                self.assert_roundtrip(value, chunked=True)
                records = codec.encode_records(BINDING, value)
                self.assertEqual(records[-1]["payload"]["encoding"], "json-text")
                self.assertTrue(all(row["index_keys"] == [] for row in records[:-1]))


if __name__ == "__main__":
    unittest.main()
