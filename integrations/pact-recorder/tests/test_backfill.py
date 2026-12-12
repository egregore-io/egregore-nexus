# SPDX-License-Identifier: Apache-2.0
"""Focused tests for idempotent native transcript backfill (T-1084)."""

from __future__ import annotations

import json
from pathlib import Path

from nexus_pact_recorder.backfill import backfill_transcript
from nexus_pact_recorder.hook_history import read_history


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")


def test_codex_backfill_is_idempotent_and_incremental(tmp_path: Path) -> None:
    root = tmp_path / "hooks"
    transcript = tmp_path / "rollout.jsonl"
    rows = [
        {"type": "session_meta", "timestamp": "2026-12-11T13:22:43.000Z", "payload": {"id": "t1"}},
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
    )
    assert first["committed"] is True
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
    )
    assert second["committed"] is False
    assert second["status"] == "noop"
    assert second["eventsImported"] == 0
    assert second["eventsSkipped"] == 3

    page2 = read_history(root, binding, {"cursor": None, "direction": "before", "limit": 50})
    assert page2["nativeVersion"] == page1["nativeVersion"]
    assert len(page2["records"]) == 3

    # Appending a new turn imports ONLY the new turn.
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
            "timestamp": "2026-12-11T10:00:00.000Z",
            "message": {"role": "user", "content": "Hello Vox"},
        },
        {
            "type": "assistant",
            "uuid": "a-1",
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
        "agentId": "a_vox",
        "sessionId": "s_vox",
    }

    first = backfill_transcript(
        root=root,
        gateway=binding["gateway"],
        agent_id=binding["agentId"],
        session_id=binding["sessionId"],
        harness="claude",
        transcript_path=transcript,
    )
    assert first["committed"] is True
    assert first["messagesExtracted"] == 2
    assert first["eventsImported"] == 3

    second = backfill_transcript(
        root=root,
        gateway=binding["gateway"],
        agent_id=binding["agentId"],
        session_id=binding["sessionId"],
        harness="claude",
        transcript_path=transcript,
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
