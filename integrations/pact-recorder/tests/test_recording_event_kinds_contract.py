# SPDX-License-Identifier: Apache-2.0
"""T-1657 cross-component contract parity tests for recording event kinds."""

from __future__ import annotations

import base64
import copy
import json
from pathlib import Path
import sys
import unittest

REPO_ROOT = Path(__file__).resolve().parents[3]
SDK_SRC = REPO_ROOT / "sdk" / "python" / "src"
RECORDER_SRC = REPO_ROOT / "integrations" / "pact-recorder" / "src"
for path in (str(SDK_SRC), str(RECORDER_SRC)):
    if path not in sys.path:
        sys.path.insert(0, path)

from egregore.nexus.hooks.events import HookEvent, RECORDING_EVENT_KINDS as SDK_KINDS, parse_request
from nexus_pact_recorder import evidence, hook_codec, pipeline_codec
from nexus_pact_recorder.protocol import RecorderError

CANONICAL_CONTRACT = REPO_ROOT / "core" / "crates" / "nexus-contracts" / "contracts" / "recording_event_kinds.v1.json"
SDK_CONTRACT = SDK_SRC / "egregore" / "nexus" / "hooks" / "recording_event_kinds.v1.json"
RECORDER_CONTRACT = RECORDER_SRC / "nexus_pact_recorder" / "recording_event_kinds.v1.json"

BINDING = {
    "gateway": "http://127.0.0.1:4100",
    "agentId": "a_contract",
    "sessionId": "s_contract",
}
LANE_BINDING = {
    "agentId": BINDING["agentId"],
    "runtimeId": "r_contract",
    "sessionId": BINDING["sessionId"],
}
DESTINATION = {"identity": "pact", "generation": "gen_contract"}
SOURCE = {
    "type": "CUSTOM",
    "name": "nexus.recording.source",
    "value": {
        "version": 1,
        "mode": "retained-agent",
        "sessionId": BINDING["sessionId"],
        "daemonBootId": "boot_1",
    },
}


def _make_cursor(stream_event_id: int) -> str:
    raw = json.dumps(
        {"v": 1, "daemonBootId": "boot_1", "id": stream_event_id},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _make_handoff(document: dict, resolved_document: dict | None = None, *, handler_applied: bool = False) -> dict:
    resolved = copy.deepcopy(document if resolved_document is None else resolved_document)
    prepared = {
        "protocol": "nexus.processing/v1",
        "invocationId": f"inv_{document['kind']}",
        "generation": "gen_contract",
        "event": "agent.output",
        "binding": copy.deepcopy(LANE_BINDING),
        "originalDocument": copy.deepcopy(document),
        "resolution": {"action": "continue", "document": resolved},
        "handlerApplied": handler_applied,
        "preparedDigest": "a" * 64,
    }
    return {
        "protocol": "nexus.processing.handoff/v1",
        "handoffId": f"handoff_{document['kind']}",
        "invocationId": f"inv_{document['kind']}",
        "generation": "gen_contract",
        "event": "agent.output",
        "binding": copy.deepcopy(LANE_BINDING),
        "preparedDigest": "a" * 64,
        "prepared": prepared,
        "core": {"kind": "stored", "receipt": {"workId": "work_1"}},
        "destination": copy.deepcopy(DESTINATION),
    }


class RecordingEventKindsContractTests(unittest.TestCase):
    def test_contract_files_are_byte_identical_across_nexus_components(self) -> None:
        canonical_bytes = CANONICAL_CONTRACT.read_bytes()
        self.assertEqual(SDK_CONTRACT.read_bytes(), canonical_bytes)
        self.assertEqual(RECORDER_CONTRACT.read_bytes(), canonical_bytes)

        contract = json.loads(canonical_bytes.decode("utf-8"))
        self.assertEqual(contract["schema"], "nexus.recording.event-kinds/v1")
        self.assertEqual(contract["version"], 1)
        expected_kinds = frozenset(contract["kinds"].keys())
        self.assertEqual(expected_kinds, frozenset(contract["samples"].keys()))
        self.assertEqual(SDK_KINDS, expected_kinds)
        self.assertEqual(evidence.KINDS, expected_kinds)
        self.assertEqual(pipeline_codec.RECORDING_EVENT_KINDS, expected_kinds)

    def test_every_contract_sample_passes_sdk_evidence_pipeline_and_hook_codecs(self) -> None:
        contract = json.loads(CANONICAL_CONTRACT.read_text(encoding="utf-8"))
        for kind, sample in contract["samples"].items():
            self.assertEqual(sample["kind"], kind)

            # 1. Python SDK hooks.events
            sdk_req = {
                "protocol": "nexus.processing/v1",
                "requestId": f"req_{kind}",
                "invocationId": f"inv_{kind}",
                "generation": "gen_contract",
                "event": "agent.output",
                "binding": copy.deepcopy(LANE_BINDING),
                "document": copy.deepcopy(sample),
            }
            self.assertEqual(parse_request(sdk_req)["document"]["kind"], kind)
            self.assertEqual(HookEvent.from_request(sdk_req).document["kind"], kind)

            # 2. PACT recorder evidence.py
            event_data = copy.deepcopy(sample["data"])
            event_data["streamEventId"] = 7
            envelope = {
                "epoch": "boot_1",
                "cursor": _make_cursor(7),
                "event": {
                    "type": "agent.update",
                    "sessionId": BINDING["sessionId"],
                    "kind": kind,
                    "data": event_data,
                },
            }
            record = evidence.occurrence_record(BINDING, SOURCE, envelope, 1)
            evidence.validate_evidence(record, BINDING, 1)

            # 3. PACT recorder pipeline_codec.py
            handoff = _make_handoff(sample)
            validated_handoff = pipeline_codec.validate_handoff(handoff, BINDING, DESTINATION)
            self.assertEqual(validated_handoff["prepared"]["originalDocument"]["kind"], kind)

            # Mutating an undeclared field must fail on every kind (including readonly kinds).
            mutated = copy.deepcopy(sample)
            mutated["data"]["undeclaredContractField"] = "bad"
            with self.assertRaises(RecorderError):
                pipeline_codec.validate_handoff(
                    _make_handoff(sample, mutated, handler_applied=True),
                    BINDING,
                    DESTINATION,
                )

            # 4. PACT recorder hook_codec.py
            hook_event = {
                "protocol": "nexus.agent-hook/v1",
                "invocationId": f"hook_{kind}",
                "binding": copy.deepcopy(LANE_BINDING),
                "document": copy.deepcopy(sample),
            }
            records = hook_codec.encode_records(BINDING, hook_event, "gen_contract")
            decoded = hook_codec.decode_records(records, BINDING)
            self.assertEqual(decoded["document"]["kind"], kind)

    def test_unknown_event_kind_is_rejected_everywhere(self) -> None:
        unknown_doc = {"kind": "unregistered_future_kind", "data": {}}

        with self.assertRaises(ValueError):
            parse_request({
                "protocol": "nexus.processing/v1",
                "requestId": "req_bad",
                "invocationId": "inv_bad",
                "generation": "gen_contract",
                "event": "agent.output",
                "binding": copy.deepcopy(LANE_BINDING),
                "document": copy.deepcopy(unknown_doc),
            })

        with self.assertRaises(RecorderError):
            evidence.occurrence_record(
                BINDING,
                SOURCE,
                {
                    "epoch": "boot_1",
                    "cursor": _make_cursor(9),
                    "event": {
                        "type": "agent.update",
                        "sessionId": BINDING["sessionId"],
                        "kind": unknown_doc["kind"],
                        "data": {"streamEventId": 9},
                    },
                },
                1,
            )

        with self.assertRaises(RecorderError):
            pipeline_codec.validate_handoff(_make_handoff(unknown_doc), BINDING, DESTINATION)

        with self.assertRaises(RecorderError):
            hook_codec.validate_event(
                {
                    "protocol": "nexus.agent-hook/v1",
                    "invocationId": "hook_bad",
                    "binding": copy.deepcopy(LANE_BINDING),
                    "document": copy.deepcopy(unknown_doc),
                },
                BINDING,
            )


if __name__ == "__main__":
    unittest.main()
