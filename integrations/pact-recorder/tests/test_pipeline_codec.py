# SPDX-License-Identifier: Apache-2.0
import copy
import hashlib
import unittest

from nexus_pact_recorder import pipeline_codec as codec
from nexus_pact_recorder.protocol import RecorderError, encode_response
from test_pipeline import BINDING, DESTINATION, handoff


class PipelineCodecTests(unittest.TestCase):
    def test_identity_uses_exact_lane_and_destination_but_no_generation_or_runtime(self):
        source = codec.source_identity(BINDING, DESTINATION["identity"])
        for key in BINDING:
            changed = {**BINDING, key: "http://other:19200" if key == "gateway" else BINDING[key] + "-changed"}
            self.assertNotEqual(codec.source_identity(changed, DESTINATION["identity"]), source)
        self.assertNotEqual(codec.source_identity(BINDING, "other"), source)
        self.assertNotEqual(codec.source_identity({**BINDING, "gateway": "http://LOCALHOST:19200"},
                                                  DESTINATION["identity"]), source)
        first, second = handoff(), handoff()
        second["destination"]["generation"] = "next"
        second["binding"]["runtimeId"] = "next"
        second["generation"] = "next"
        self.assertEqual(codec.batch_identity(BINDING, first), codec.batch_identity(BINDING, second))

    def test_configuration_is_closed_strict_and_rejects_unsafe_or_ambiguous_values(self):
        for value in ({**BINDING, "runtimeId": "unexpected"}, {**BINDING, "agentId": True},
                {**BINDING, "sessionId": " "}, {**BINDING, "gateway": "http://user:secret@host"},
                {**BINDING, "gateway": "http://localhost:bad"}, {**BINDING, "gateway": "http://host/"},
                {**BINDING, "gateway": "http://host?secret=hidden"}):
            with self.subTest(value=value), self.assertRaises(RecorderError):
                codec.validate_binding(value)
        for value in ({**DESTINATION, "version": 1}, {**DESTINATION, "generation": True},
                {**DESTINATION, "identity": ""}, {**DESTINATION, "generation": "\ud800"}):
            with self.subTest(value=value), self.assertRaises(RecorderError):
                codec.validate_destination(value)

    def test_chunks_are_json_text_with_exact_order_count_hash_and_no_base64(self):
        value = handoff(data={"text": "你好\\\"" * 30_000})
        records = codec.encode_records(BINDING, value)
        self.assertGreater(len(records), 2)
        payload = records[-1]["payload"]
        chunks = records[:-1]
        self.assertEqual(payload["encoding"], "json-text")
        raw = "".join(row["payload"]["data"] for row in chunks).encode("ascii")
        self.assertEqual(raw, encode_response(value))
        self.assertEqual(payload["byteLength"], len(raw))
        self.assertEqual(payload["sha256"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(payload["chunkIds"], [row["record_id"] for row in chunks])
        for index, chunk in enumerate(chunks):
            self.assertEqual(chunk["payload"]["index"], index)
            self.assertEqual(chunk["index_keys"], [])
            self.assertEqual(chunk["content_refs"], [])
            self.assertEqual(chunk["external_refs"], [])
            self.assertLessEqual(len(encode_response(chunk)), 1024 * 1024)
        self.assertEqual(codec.decode_records(records, BINDING), value)

    def test_decoder_refuses_extra_missing_reordered_or_tampered_chunks(self):
        value = handoff(data={"text": "x" * 300_000})
        records = codec.encode_records(BINDING, value)
        variants = [records[1:], records[:-1], [*records[:-1], records[0], records[-1]],
                    [*reversed(records[:-1]), records[-1]]]
        for position, path, replacement in [(-1, ("payload", "version"), True),
                (-1, ("payload", "byteLength"), True), (-1, ("payload", "sha256"), "f" * 64),
                (-1, ("payload", "unexpected"), 1), (0, ("payload", "version"), 1.0),
                (0, ("payload", "index"), False), (0, ("payload", "data"), "changed"),
                (0, ("schema",), codec.KIND), (0, ("index_keys",), ["fake"]),
                (0, ("content_refs",), ["fake"])]:
            changed = copy.deepcopy(records)
            node = changed[position]
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = replacement
            variants.append(changed)
        for index, changed in enumerate(variants):
            with self.subTest(index=index), self.assertRaises(RecorderError):
                codec.decode_records(changed, BINDING)

    def test_decoder_refuses_noncanonical_small_record_and_binding(self):
        records = codec.encode_records(BINDING, handoff())
        for key, replacement in (("version", True), ("version", 1.0), ("extra", None),
                ("binding", {**BINDING, "gateway": "http://other"})):
            changed = copy.deepcopy(records)
            changed[0]["payload"][key] = replacement
            with self.subTest(key=key), self.assertRaises(RecorderError):
                codec.decode_records(changed, BINDING)

    def test_deep_domain_and_cycles_fail_explicitly_before_encoding(self):
        nested = []
        nested.append(nested)
        value = handoff(data={"text": "", "recursive": nested})
        with self.assertRaises(RecorderError):
            codec.validate_handoff(value, BINDING, DESTINATION)
        value = handoff()
        node = value["prepared"]["originalDocument"]["data"]
        for _ in range(70):
            node["next"] = {}
            node = node["next"]
        with self.assertRaises(RecorderError):
            codec.validate_handoff(value, BINDING, DESTINATION)

    def test_reject_input_requires_input_handler_reason_and_original_document(self):
        original = handoff(event="agent.input")
        original["prepared"]["handlerApplied"] = True
        original["prepared"]["resolution"].update(action="reject_input", rejectionReason="policy")
        original["core"]["kind"] = "rejected"
        for path, replacement in [(("prepared", "handlerApplied"), False),
                (("prepared", "resolution", "rejectionReason"), "x" * 257),
                (("prepared", "resolution", "document", "data", "text"), "replacement"),
                (("core", "kind"), "native_accepted")]:
            changed = copy.deepcopy(original); node = changed
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = replacement
            with self.subTest(path=path), self.assertRaises(RecorderError):
                codec.validate_handoff(changed, BINDING, DESTINATION)

    def test_tool_replacement_cannot_add_editable_fields_or_change_tool_identity(self):
        original = handoff(kind="tool_call", data={"id": "call", "tool": "shell", "input": None})
        original["prepared"]["handlerApplied"] = True
        for key, replacement in (("id", "other"), ("tool", "other"), ("output", None)):
            changed = copy.deepcopy(original)
            changed["prepared"]["resolution"]["document"]["data"][key] = replacement
            with self.subTest(key=key), self.assertRaises(RecorderError):
                codec.validate_handoff(changed, BINDING, DESTINATION)
        original["prepared"]["resolution"]["document"]["data"]["input"] = {"cmd": "pwd"}
        self.assertEqual(codec.validate_handoff(original, BINDING, DESTINATION), original)

    def test_compaction_handoff_roundtrips_and_remains_readonly_output_only(self):
        for phase in ("started", "ended", "cleared"):
            value = handoff(kind="compaction", data={"operationId": "cmp-1", "phase": phase, "source": "claude"})
            with self.subTest(phase=phase):
                frozen = codec.validate_handoff(value, BINDING, DESTINATION)
                self.assertEqual(frozen, value)
                records = codec.encode_records(BINDING, frozen)
                self.assertEqual(codec.decode_records(records, BINDING), value)

        # Unchanged handlerApplied replacement is permitted; any mutation is rejected.
        unchanged = handoff(kind="compaction", data={"operationId": "cmp-1", "phase": "started"})
        unchanged["prepared"]["handlerApplied"] = True
        self.assertEqual(codec.validate_handoff(unchanged, BINDING, DESTINATION), unchanged)
        for mutation in (
            {"operationId": "cmp-2", "phase": "started"},
            {"operationId": "cmp-1", "phase": "ended"},
            {"operationId": "cmp-1", "phase": "started", "extra": "mutated"},
        ):
            mutated = copy.deepcopy(unchanged)
            mutated["prepared"]["resolution"]["document"]["data"] = mutation
            with self.subTest(mutation=mutation), self.assertRaises(RecorderError):
                codec.validate_handoff(mutated, BINDING, DESTINATION)

        # Compaction is agent.output-only and rejects invalid operationId/phase.
        bad_input = handoff(event="agent.input", kind="compaction",
                            data={"operationId": "cmp-1", "phase": "started"})
        with self.assertRaises(RecorderError):
            codec.validate_handoff(bad_input, BINDING, DESTINATION)
        for bad_data in (
            {"phase": "started"},
            {"operationId": "", "phase": "started"},
            {"operationId": "cmp-1", "phase": "finished"},
        ):
            with self.subTest(bad_data=bad_data), self.assertRaises(RecorderError):
                codec.validate_handoff(handoff(kind="compaction", data=bad_data), BINDING, DESTINATION)

    def test_created_at_ns_u64_decodes_and_payload_keeps_safe_int_bound(self):
        stamp_ns = 1_797_552_352_586_952_924  # ~1.8e18 (> 2**53 - 1)
        value = handoff(kind="text", data={"text": "pipeline ok"})
        frozen = codec.validate_handoff(value, BINDING, DESTINATION)
        records = codec.encode_records(BINDING, frozen)
        stamped = [{**row, "created_at_ns": stamp_ns} for row in records]
        self.assertEqual(codec.decode_records(stamped, BINDING), value)

        for bad_ts in (-1, 2**64, False, 12.5, str(stamp_ns)):
            with self.subTest(bad_ts=bad_ts), self.assertRaises(RecorderError) as ctx:
                codec.decode_records([{**records[0], "created_at_ns": bad_ts}], BINDING)
            self.assertEqual(ctx.exception.code, "corrupt_evidence")

        unsafe_payload = copy.deepcopy(records[0])
        unsafe_payload["payload"]["handoff"]["prepared"]["originalDocument"]["data"]["unsafeInt"] = stamp_ns
        with self.assertRaises(RecorderError) as ctx:
            codec.decode_records([unsafe_payload], BINDING)
        self.assertEqual(ctx.exception.code, "invalid_request")


if __name__ == "__main__":
    unittest.main()
