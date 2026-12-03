# SPDX-License-Identifier: Apache-2.0
import copy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from nexus_pact_recorder.pipeline import Pipeline
from nexus_pact_recorder.pipeline_history import read_history
from nexus_pact_recorder.protocol import RecorderError
from test_pipeline import BINDING, DESTINATION, handoff


class PipelineHistoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "recordings"

    def open(self):
        writer = Pipeline.open(self.root, BINDING, DESTINATION, create=True)
        self.addCleanup(writer.close)
        return writer

    def read(self, **query):
        return read_history(self.root, BINDING, DESTINATION,
                            {"cursor": None, "direction": "before", "limit": 2, **query})

    def test_missing_target_read_has_no_creation_or_writer(self):
        with patch("nexus_pact_recorder.native.EvidenceRecorder.open", side_effect=AssertionError("writer")):
            page = self.read()
        self.assertEqual(page["records"], [])
        self.assertIsNone(page["nativeVersion"])
        self.assertFalse(self.root.exists())

    def test_pages_are_snapshot_bound_and_retain_original_native_entries(self):
        writer = self.open()
        values = [handoff(str(i)) for i in range(4)]
        for value in values[:3]:
            writer.process(value)
        first = self.read()
        self.assertEqual([row["record"]["payload"]["handoff"] for row in first["records"]], values[1:3])
        self.assertTrue(first["has_before"])
        writer.process(values[3])
        older = self.read(cursor=first["before"])
        self.assertEqual([row["record"]["payload"]["handoff"] for row in older["records"]], values[:1])
        self.assertEqual(older["nativeVersion"]["revision"], 3)
        self.assertFalse(older["has_before"])
        self.assertEqual(len(self.read()["records"]), 2)

    def test_large_record_reconstruction_preserves_native_manifest_and_payload(self):
        writer = self.open()
        value = handoff(data={"text": "🪷" * 40000 + "X" * 600000, "output": "", "nullable": None})
        result = writer.process(value)
        page = self.read(limit=1)
        self.assertEqual(len(page["records"]), 1)
        entry = page["records"][0]
        self.assertEqual(entry["processing"], value)
        self.assertEqual(entry["record"]["payload"]["encoding"], "json-text")
        self.assertNotIn("handoff", entry["record"]["payload"])
        self.assertEqual(entry["record"]["record_id"], result["receipt"]["row_ids"][-1])
        self.assertGreater(entry["ordinal"], 0)

    def test_foreign_cursor_and_bad_query_are_rejected(self):
        writer = self.open()
        writer.process(handoff())
        page = self.read()
        foreign = copy.deepcopy(BINDING)
        foreign["sessionId"] = "another"
        with self.assertRaises(RecorderError):
            read_history(self.root, foreign, DESTINATION,
                         {"cursor": page["before"], "direction": "before", "limit": 1})
        for limit in (True, 0, 201):
            with self.assertRaises(RecorderError):
                self.read(limit=limit)

    def test_missing_null_or_boolean_transaction_metadata_cannot_prove_chunk_identity(self):
        from nexus_pact_recorder import pipeline_history
        writer = self.open()
        writer.process(handoff(data={"text": "X" * 600000}))
        actual = pipeline_history.native_call
        missing = object()
        for value in (missing, None, True):
            def without_transaction(method, *args, **kwargs):
                result = actual(method, *args, **kwargs)
                if getattr(method, "__name__", "") in ("extension", "extensions"):
                    result = copy.deepcopy(result)
                    rows = result.get("rows", [result])
                    for row in rows:
                        if value is missing:
                            row.pop("transaction_id", None)
                        else:
                            row["transaction_id"] = value
                return result
            with self.subTest(value=str(value)), patch.object(pipeline_history, "native_call", without_transaction):
                with self.assertRaises(RecorderError):
                    self.read(limit=1)


if __name__ == "__main__":
    unittest.main()
