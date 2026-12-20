# SPDX-License-Identifier: Apache-2.0
"""Optional direct ProcessingHandoff -> neutral PACT evidence worker.

No Client, stream, subscriber, provider row, or invented source cursor. Run only
in a dedicated process: the native boundary's stdout/umask isolation is global.
The bounded native journal owns crash recovery; there is no duplicate sidecar
history. Exact retries are reconstructed from indexed native transaction facts.
"""

from __future__ import annotations

from pathlib import Path

from .native import EvidenceRecorder, load_native, native_call
from .pipeline_codec import (batch_identity, recording_identity, encode_records, source_identity,
                             strip_record_timestamps, validate_binding, validate_destination,
                             validate_handoff)
from .protocol import (decode_json, encode_response, fields, require, validate_batch,
                       validate_receipt)

RECEIPT_KIND = "pactree.append.receipt.v1"


class PipelineRecorder(EvidenceRecorder):
    """Manifest v3 cannot adopt retained-stream v2 or message-recorder v1 state."""

    manifest_version = 3


class Pipeline:
    def __init__(self, recorder: PipelineRecorder, binding: dict, destination: dict):
        self.recorder = recorder
        self.binding = binding
        self.destination = destination

    @classmethod
    def open(cls, root: Path, binding: dict, destination: dict, *, create: bool) -> Pipeline:
        validate_binding(binding)
        validate_destination(destination)
        require(type(create) is bool)
        binding = decode_json(encode_response(binding))
        destination = decode_json(encode_response(destination))
        recorder = PipelineRecorder.open(root, recording_identity(binding, destination["identity"]),
                                         source_identity(binding, destination["identity"]), create=create)
        return cls(recorder, binding, destination)

    def status(self) -> dict:
        return self.recorder.status()

    def close(self) -> None:
        self.recorder.close()

    def _indexed_receipt(self, handle, revision: int) -> tuple[dict, dict]:
        page = native_call(handle.extensions, kind=RECEIPT_KIND, direction="before", limit=1,
                           at_revision=revision)
        require(type(page) is dict and page.get("schema") == "pact.extension.page.v1"
                and page.get("branch_id") == "main" and page.get("kind") == RECEIPT_KIND
                and type(page.get("rows")) is list and len(page["rows"]) == 1, "receipt_mismatch")
        row = page["rows"][0]
        require(type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
                and row.get("branch_id") == "main" and type(row.get("ordinal")) is int,
                "receipt_mismatch")
        record = row.get("record")
        require(type(record) is dict and record.get("schema") == RECEIPT_KIND
                and record.get("kind") == RECEIPT_KIND, "receipt_mismatch")
        payload = record.get("payload")
        fields(payload, {"schema", "file_identity", "generation", "branch_id", "revision", "transaction_id",
                         "source", "batch_id", "request_digest", "previous_checkpoint", "checkpoint", "row_ids"})
        require(payload["schema"] == RECEIPT_KIND, "receipt_mismatch")
        receipt = {"version": {key: payload[key] for key in ("file_identity", "generation", "branch_id", "revision")},
                   **{key: payload[key] for key in ("transaction_id", "source", "batch_id", "request_digest",
                                                   "checkpoint", "row_ids")}}
        validate_receipt(receipt)
        require(receipt["version"]["revision"] == revision and row.get("transaction_id") == receipt["transaction_id"]
                and row["ordinal"] == len(receipt["row_ids"])
                and payload["previous_checkpoint"] is None and receipt["checkpoint"] is None, "receipt_mismatch")
        self.recorder._receipt(receipt)
        return receipt, payload

    def _retry_records(self, receipt: dict, expected_records: list[dict]) -> list[dict]:
        """Prove committed content and predecessor before accepting an exact retry."""
        self.recorder._receipt(receipt)
        revision = receipt["version"]["revision"]
        require(revision > 0, "receipt_mismatch")
        native = load_native()
        handle = native_call(native.open_handle, self.recorder.path, "main")
        try:
            info = native_call(handle.info)
            require(info.get("source_file_identity") == receipt["version"]["file_identity"]
                    and info.get("branch_id") == "main" and type(info.get("revision")) is int
                    and info["revision"] >= revision, "receipt_mismatch")
            indexed, payload = self._indexed_receipt(handle, revision)
            require(encode_response(indexed) == encode_response(receipt), "receipt_mismatch")
            if revision > 1:
                predecessor, _ = self._indexed_receipt(handle, revision - 1)
                require(payload["previous_checkpoint"] == predecessor["checkpoint"], "receipt_mismatch")
            else:
                require(payload["previous_checkpoint"] is None, "receipt_mismatch")
            records = []
            for ordinal, row_id in enumerate(receipt["row_ids"]):
                row = native_call(handle.extension, row_id, at_revision=revision)
                require(type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
                        and type(row.get("ordinal")) is int and row["ordinal"] == ordinal
                        and row.get("branch_id") == receipt["version"]["branch_id"]
                        and row.get("transaction_id") == receipt["transaction_id"]
                        and type(row.get("record")) is dict and row["record"].get("record_id") == row_id,
                        "receipt_mismatch")
                records.append(row["record"])
            canonical = strip_record_timestamps(records)
            require(encode_response(canonical) == encode_response(expected_records),
                    "idempotency_conflict")
            return canonical
        finally:
            native_call(handle.close)

    def process(self, handoff: dict) -> dict:
        handoff = validate_handoff(handoff, self.binding, self.destination)
        records = encode_records(self.binding, handoff)
        state = self.recorder.status()
        latest = state["latest_receipt"]
        require(latest is None or latest["checkpoint"] is None, "receipt_mismatch")
        batch = {"source": self.recorder.source, "batch_id": batch_identity(self.binding, handoff),
                 "expected": state["version"], "previous_checkpoint": None, "checkpoint": None,
                 "records": records}
        # Validate the complete encoded transaction before journal/native mutation.
        validate_batch(batch)
        encode_response(batch)
        receipt = native_call(self.recorder.writer.lookup, self.recorder.source, batch["batch_id"])
        if receipt is not None:
            batch["records"] = self._retry_records(receipt, records)
        # Never acknowledge lookup alone. Native exact resubmission verifies its
        # full semantic digest; expected version is intentionally excluded there.
        return self.recorder.append(batch)
