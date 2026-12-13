# SPDX-License-Identifier: Apache-2.0
"""Focused tests for idempotent native transcript backfill (T-1084)."""

from __future__ import annotations

import json
from pathlib import Path
import pytest

from nexus_pact_recorder.backfill import backfill_transcript
from nexus_pact_recorder.hook_codec import PROTOCOL as HOOK_PROTOCOL, validate_event
from nexus_pact_recorder.hook_history import read_history
from nexus_pact_recorder.hook_storage import AgentHookRecorder


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")


def test_codex_backfill_is_idempotent_and_incremental(tmp_path: Path) -> None:
    root = tmp_path / "hooks"
    transcript = tmp_path / "rollout.jsonl"
    rows = [
        {"type": "session_meta", "timestamp": "2026-12-11T13:22:43.000Z", "payload": {"id": "codex-thread-1"}},
        {
            "type": "response_item",
            "timestamp": "2026-12-11T13:22:55.000Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "# AGENTS.md instructions\nbootstrap"}],
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-12-11T13:22:56.000Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "Review the 8.3.8 build."}],
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-12-11T13:23:04.000Z",
            "payload": {
                "type": "message",
                "role": "assistant",
                "phase": "final_answer",
                "content": [{"type": "output_text", "text": "PASS on 8.3.8."}],
            },
        },
    ]
    _write_jsonl(transcript, rows)

    binding = {
        "gateway": "http://127.0.0.1:4397",
        "agentId": "a_codex",
        "sessionId": "s_codex",
    }

    first = backfill_transcript(
        root=root,
        gateway=binding["gateway"],
        agent_id=binding["agentId"],
        session_id=binding["sessionId"],
        harness="codex",
        transcript_path=transcript,
        expected_native_session="codex-thread-1",
    )
    assert first["committed"] is True
    assert first["nativeSessionId"] == "codex-thread-1"
    assert first["messagesExtracted"] == 2
    assert first["eventsImported"] == 3  # user_input + assistant text + turn_end
    assert first["eventsSkipped"] == 0

    page1 = read_history(root, binding, {"cursor": None, "direction": "before", "limit": 50})
    kinds = [r["record"]["payload"]["event"]["document"]["kind"] for r in page1["records"]]
    assert kinds == ["user_input", "text", "turn_end"]
    assert page1["records"][0]["record"]["payload"]["event"]["document"]["data"]["text"] == "Review the 8.3.8 build."
    assert page1["records"][1]["record"]["payload"]["event"]["document"]["data"]["text"] == "PASS on 8.3.8."

    # Re-running on the same transcript is a strict no-op (no duplicate records, same revision).
    second = backfill_transcript(
        root=root,
        gateway=binding["gateway"],
        agent_id=binding["agentId"],
        session_id=binding["sessionId"],
        harness="codex",
        transcript_path=transcript,
        expected_native_session="codex-thread-1",
    )
    assert second["committed"] is False
    assert second["status"] == "noop"
    assert second["eventsImported"] == 0
    assert second["eventsSkipped"] == 3

    page2 = read_history(root, binding, {"cursor": None, "direction": "before", "limit": 50})
    assert page2["nativeVersion"] == page1["nativeVersion"]
    assert len(page2["records"]) == 3

    # Appending a newer turn imports ONLY the new turn.
    rows.append(
        {
            "type": "response_item",
            "timestamp": "2026-12-11T13:25:00.000Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "One more check."}],
            },
        }
    )
    _write_jsonl(transcript, rows)
    third = backfill_transcript(
        root=root,
        gateway=binding["gateway"],
        agent_id=binding["agentId"],
        session_id=binding["sessionId"],
        harness="codex",
        transcript_path=transcript,
        expected_native_session="codex-thread-1",
    )
    assert third["committed"] is True
    assert third["eventsImported"] == 1
    assert third["eventsSkipped"] == 3
    page3 = read_history(root, binding, {"cursor": None, "direction": "before", "limit": 50})
    assert len(page3["records"]) == 4


def test_claude_backfill_is_idempotent(tmp_path: Path) -> None:
    root = tmp_path / "hooks"
    transcript = tmp_path / "claude.jsonl"
    rows = [
        {
            "type": "user",
            "uuid": "u-1",
            "sessionId": "claude-sess-1",
            "timestamp": "2026-12-11T10:00:00.000Z",
            "message": {"role": "user", "content": "Hello Vertex"},
        },
        {
            "type": "assistant",
            "uuid": "a-1",
            "sessionId": "claude-sess-1",
            "timestamp": "2026-12-11T10:00:05.000Z",
            "message": {
                "id": "msg_1",
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "Online on agent-box."}],
            },
        },
    ]
    _write_jsonl(transcript, rows)

    binding = {
        "gateway": "http://127.0.0.1:4100",
        "agentId": "a_vertex",
        "sessionId": "s_vertex",
    }

    first = backfill_transcript(
        root=root,
        gateway=binding["gateway"],
        agent_id=binding["agentId"],
        session_id=binding["sessionId"],
        harness="claude",
        transcript_path=transcript,
        expected_native_session="claude-sess-1",
    )
    assert first["committed"] is True
    assert first["nativeSessionId"] == "claude-sess-1"
    assert first["messagesExtracted"] == 2
    assert first["eventsImported"] == 3

    second = backfill_transcript(
        root=root,
        gateway=binding["gateway"],
        agent_id=binding["agentId"],
        session_id=binding["sessionId"],
        harness="claude",
        transcript_path=transcript,
        expected_native_session="claude-sess-1",
    )
    assert second["committed"] is False
    assert second["eventsImported"] == 0
    assert second["eventsSkipped"] == 3

    page = read_history(root, binding, {"cursor": None, "direction": "before", "limit": 50})
    assert [r["record"]["payload"]["event"]["document"]["kind"] for r in page["records"]] == [
        "user_input",
        "text",
        "turn_end",
    ]


def test_refuses_backfill_when_live_hook_records_exist(tmp_path: Path) -> None:
    root = tmp_path / "hooks"
    binding = {
        "gateway": "http://127.0.0.1:4100",
        "agentId": "a_alice",
        "sessionId": "s_alice",
    }
    recorder = AgentHookRecorder.open(root, binding["gateway"], binding["agentId"], "live_gen", create=True)
    try:
        live_ev = validate_event(
            {
                "protocol": HOOK_PROTOCOL,
                "invocationId": "live_hook_turn2",
                "binding": {
                    "agentId": "a_alice",
                    "runtimeId": "s_alice",
                    "sessionId": "s_alice",
                },
                "document": {
                    "kind": "user_input",
                    "data": {"text": "Turn 2 live", "ts": 1796983500000},
                },
            },
            binding,
        )
        recorder.record_batch(binding, [live_ev])
    finally:
        recorder.close()

    transcript = tmp_path / "claude.jsonl"
    _write_jsonl(
        transcript,
        [
            {
                "type": "user",
                "uuid": "u-1",
                "sessionId": "native-alice",
                "timestamp": "2026-12-11T10:00:00.000Z",
                "message": {"role": "user", "content": "Turn 1 older"},
            },
            {
                "type": "user",
                "uuid": "u-2",
                "sessionId": "native-alice",
                "timestamp": "2026-12-11T10:05:00.000Z",
                "message": {"role": "user", "content": "Turn 2 live"},
            },
        ],
    )

    with pytest.raises(ValueError, match="live hook records already exist"):
        backfill_transcript(
            root=root,
            gateway=binding["gateway"],
            agent_id=binding["agentId"],
            session_id=binding["sessionId"],
            harness="claude",
            transcript_path=transcript,
            expected_native_session="native-alice",
        )

    # Recording remains untouched (only the 1 live record, no duplicates, no reordering).
    page = read_history(root, binding, {"cursor": None, "direction": "before", "limit": 50})
    assert len(page["records"]) == 1
    assert page["records"][0]["record"]["payload"]["event"]["invocationId"] == "live_hook_turn2"


def test_refuses_wrong_or_mixed_native_session_id(tmp_path: Path) -> None:
    root = tmp_path / "hooks"
    codex_tx = tmp_path / "codex.jsonl"
    _write_jsonl(
        codex_tx,
        [
            {"type": "session_meta", "timestamp": "2026-12-11T13:00:00.000Z", "payload": {"id": "other-thread"}},
            {
                "type": "response_item",
                "timestamp": "2026-12-11T13:00:01.000Z",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "Foreign message"}],
                },
            },
        ],
    )
    with pytest.raises(ValueError, match="session_meta.payload.id mismatch"):
        backfill_transcript(
            root=root,
            gateway="http://127.0.0.1:4397",
            agent_id="a_codex",
            session_id="s_codex",
            harness="codex",
            transcript_path=codex_tx,
            expected_native_session="expected-thread",
        )

    claude_tx = tmp_path / "claude_mixed.jsonl"
    _write_jsonl(
        claude_tx,
        [
            {
                "type": "user",
                "uuid": "u-1",
                "sessionId": "sess-a",
                "timestamp": "2026-12-11T10:00:00.000Z",
                "message": {"role": "user", "content": "Msg A"},
            },
            {
                "type": "user",
                "uuid": "u-2",
                "sessionId": "sess-b",
                "timestamp": "2026-12-11T10:01:00.000Z",
                "message": {"role": "user", "content": "Msg B"},
            },
        ],
    )
    with pytest.raises(ValueError, match="mixed Claude native sessions"):
        backfill_transcript(
            root=root,
            gateway="http://127.0.0.1:4100",
            agent_id="a_vertex",
            session_id="s_vertex",
            harness="claude",
            transcript_path=claude_tx,
            expected_native_session="sess-a",
        )
