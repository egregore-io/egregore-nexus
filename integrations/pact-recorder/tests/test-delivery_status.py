# SPDX-License-Identifier: Apache-2.0
"""T-1653 regression tests: delivery_status accepted across Python hook SDK & PACT recorder."""

from __future__ import annotations

from pathlib import Path

from egregore.nexus.hooks.events import parse_request
from nexus_pact_recorder.evidence import KINDS
from nexus_pact_recorder.hook_runner import HookLaneRecorder, _handle_batch
from nexus_pact_recorder.pipeline_codec import _document


def test_delivery_status_accepted_by_sdk_and_pact_recorder(tmp_path: Path) -> None:
    assert "delivery_status" in KINDS

    p_turn_error = {
        "protocol": "nexus.processing/v1",
        "requestId": "nexus_t1653_1",
        "invocationId": "aea6a046-de9a-4abe-9c5e-f286436f93a7",
        "generation": "nexus-pact-hook-v1",
        "event": "agent.output",
        "binding": {
            "agentId": "a_s_01234567df76a4f5cc73f44fdd220519",
            "runtimeId": "s_012345670bf7d4719ce6f1f28175c574",
            "sessionId": "s_012345670bf7d4719ce6f1f28175c574",
        },
        "document": {
            "kind": "delivery_status",
            "data": {
                "kind": "turn_error",
                "tier": "acp",
                "state": "failed",
                "sessionId": "s_012345670bf7d4719ce6f1f28175c574",
                "reason": "usageLimitExceeded",
            },
        },
    }
    p_turn_end = {
        "protocol": "nexus.processing/v1",
        "requestId": "nexus_t1653_2",
        "invocationId": "6cc8aab5-552d-433e-93b3-d8a93c4c7d33",
        "generation": "nexus-pact-hook-v1",
        "event": "agent.output",
        "binding": {
            "agentId": "a_s_01234567df76a4f5cc73f44fdd220519",
            "runtimeId": "s_012345670bf7d4719ce6f1f28175c574",
            "sessionId": "s_012345670bf7d4719ce6f1f28175c574",
        },
        "document": {
            "kind": "turn_end",
            "data": {"outcome": "error", "message": "usageLimitExceeded"},
        },
    }
    p_proxy_seen = {
        "protocol": "nexus.processing/v1",
        "requestId": "nexus_t1653_3",
        "invocationId": "0e447277-a8aa-4e69-b9e5-7593470a52c0",
        "generation": "nexus-pact-hook-v1",
        "event": "agent.output",
        "binding": {
            "agentId": "a_s_01234567c6b4f606c677d51d987be4aa",
            "runtimeId": "s_01234567e9213978536828b79b06f70c",
            "sessionId": "s_01234567e9213978536828b79b06f70c",
        },
        "document": {
            "kind": "delivery_status",
            "data": {
                "kind": "input_seen",
                "tier": "proxy",
                "state": "sent",
                "sessionId": "s_01234567e9213978536828b79b06f70c",
                "ts": 1797424601119,
                "agentId": "a_s_01234567c6b4f606c677d51d987be4aa",
                "provider": "google",
            },
        },
    }

    for ev in (p_turn_error, p_turn_end, p_proxy_seen):
        parse_request(ev)
        _document(ev["document"], ev["event"])

    root = tmp_path / "rec"
    root.mkdir(mode=0o700)
    owner = HookLaneRecorder(root, "http://127.0.0.1:4100", "nexus-pact-hook-v1")
    res1 = _handle_batch(
        {
            "protocol": "nexus.processing.batch/v1",
            "requestId": "nexus_batch_1",
            "generation": "nexus-pact-hook-v1",
            "events": [p_turn_error, p_turn_end],
        },
        "nexus-pact-hook-v1",
        owner,
    )
    assert res1["result"] == {"action": "continue", "count": 2}

    res2 = _handle_batch(
        {
            "protocol": "nexus.processing.batch/v1",
            "requestId": "nexus_batch_2",
            "generation": "nexus-pact-hook-v1",
            "events": [p_proxy_seen],
        },
        "nexus-pact-hook-v1",
        owner,
    )
    assert res2["result"] == {"action": "continue", "count": 1}
