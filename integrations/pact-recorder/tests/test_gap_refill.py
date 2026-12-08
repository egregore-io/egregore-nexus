# SPDX-License-Identifier: Apache-2.0
"""RED/GREEN tests for T-223 (C8): gap markers and Claude transcript refill."""

from __future__ import annotations

import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest

from nexus_pact_recorder.hook_codec import validate_event
from nexus_pact_recorder.hook_history import read_history, read_status
from nexus_pact_recorder.hook_storage import HookRecorder
from nexus_pact_recorder.protocol import RecorderError
from test_hook_codec import BINDING, GENERATION, event


def _write_claude_transcript(path: Path, lines: list[dict | str]) -> Path:
    rows: list[str] = []
    for item in lines:
        if isinstance(item, str):
            rows.append(item)
        else:
            rows.append(json.dumps(item, separators=(",", ":")))
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    return path


def _gap_spec(
    gap_id: str = "gap-1",
    *,
    from_seq: int = 10,
    to_seq: int = 25,
    missed_count: int = 16,
    from_ms: int = 1_765_178_160_000,  # 2025-12-08T07:16:00.000Z
    to_ms: int = 1_765_178_220_000,    # 2025-12-08T07:17:00.000Z
    reason: str = "rolled_off",
) -> dict:
    return {
        "gapId": gap_id,
        "fromSeq": from_seq,
        "toSeq": to_seq,
        "missedCount": missed_count,
        "fromMs": from_ms,
        "toMs": to_ms,
        "reason": reason,
    }


class GapRefillTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "recordings"
        self.transcript_dir = Path(self.temp.name) / "claude-transcripts"
        self.transcript_dir.mkdir(mode=0o700)

    def _open(self, *, create=True, max_segment_bytes=32 * 1024 * 1024):
        rec = HookRecorder.open(
            self.root,
            BINDING,
            GENERATION,
            create=create,
            max_segment_bytes=max_segment_bytes,
        )
        self.addCleanup(rec.close)
        return rec

    def test_record_gap_and_refill_from_claude_transcript_shows_gap_refilled(self):
        from nexus_pact_recorder.hook_history import read_gaps

        transcript = _write_claude_transcript(
            self.transcript_dir / "session-1.jsonl",
            [
                # Before gap window -> must be excluded.
                {
                    "type": "user",
                    "sessionId": "claude-root-1",
                    "uuid": "u-before",
                    "timestamp": "2025-12-08T07:15:59.000Z",
                    "isSidechain": False,
                    "message": {"role": "user", "content": "too early"},
                },
                # Bookkeeping api-request snapshot inside window -> must be excluded (T-1008).
                {
                    "type": "api-request-blob",
                    "sessionId": "claude-root-1",
                    "timestamp": "2025-12-08T07:16:05.000Z",
                    "message": {"role": "assistant", "content": "stale replay"},
                },
                # Foreign sessionId inside window -> must be excluded.
                {
                    "type": "user",
                    "sessionId": "claude-foreign",
                    "uuid": "u-foreign",
                    "timestamp": "2025-12-08T07:16:06.000Z",
                    "isSidechain": False,
                    "message": {"role": "user", "content": "wrong session"},
                },
                # Sidechain subagent message inside window -> must be excluded.
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-sidechain",
                    "isSidechain": True,
                    "agentId": "subagent-1",
                    "timestamp": "2025-12-08T07:16:07.000Z",
                    "message": {
                        "id": "msg_sub",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "subagent only"}],
                    },
                },
                # Meta and compact-summary user wrappers -> must be excluded.
                {
                    "type": "user",
                    "sessionId": "claude-root-1",
                    "uuid": "u-meta",
                    "isMeta": True,
                    "timestamp": "2025-12-08T07:16:08.000Z",
                    "message": {"role": "user", "content": "meta wrapper"},
                },
                {
                    "type": "user",
                    "sessionId": "claude-root-1",
                    "uuid": "u-compact",
                    "isCompactSummary": True,
                    "timestamp": "2025-12-08T07:16:09.000Z",
                    "message": {"role": "user", "content": "compact summary"},
                },
                # Real finished user prompt #1 (plain string).
                {
                    "type": "user",
                    "sessionId": "claude-root-1",
                    "uuid": "u-1",
                    "timestamp": "2025-12-08T07:16:10.000Z",
                    "isSidechain": False,
                    "message": {"role": "user", "content": "Please check the cache bug."},
                },
                # Tool-use + thinking assistant lines (no text) -> excluded.
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-think-1",
                    "timestamp": "2025-12-08T07:16:12.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_tool",
                        "role": "assistant",
                        "stop_reason": "tool_use",
                        "content": [{"type": "thinking", "thinking": "internal thought"}],
                    },
                },
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-tool-1",
                    "timestamp": "2025-12-08T07:16:13.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_tool",
                        "role": "assistant",
                        "stop_reason": "tool_use",
                        "content": [{"type": "tool_use", "id": "tu_1", "name": "Read", "input": {}}],
                    },
                },
                # Tool-result-only user line -> excluded.
                {
                    "type": "user",
                    "sessionId": "claude-root-1",
                    "uuid": "u-tool-res",
                    "timestamp": "2025-12-08T07:16:14.000Z",
                    "isSidechain": False,
                    "message": {
                        "role": "user",
                        "content": [{"type": "tool_result", "tool_use_id": "tu_1", "content": "file body"}],
                    },
                },
                # Unfinished / streaming assistant fragment (stop_reason=None) -> excluded.
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-partial",
                    "timestamp": "2025-12-08T07:16:15.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_partial",
                        "role": "assistant",
                        "stop_reason": None,
                        "content": [{"type": "text", "text": "half-written delta"}],
                    },
                },
                # Finished assistant message split across thinking + two text lines sharing message.id -> coalesced.
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-fin-1a",
                    "timestamp": "2025-12-08T07:16:20.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_fin_1",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "thinking", "thinking": "private"}],
                    },
                },
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-fin-1b",
                    "timestamp": "2025-12-08T07:16:21.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_fin_1",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "Found it: "}],
                    },
                },
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-fin-1c",
                    "timestamp": "2025-12-08T07:16:22.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_fin_1",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "the segment scan was O(N)."}],
                    },
                },
                # Real finished user prompt #2 (text-block list).
                {
                    "type": "user",
                    "sessionId": "claude-root-1",
                    "uuid": "u-2",
                    "timestamp": "2025-12-08T07:16:30.000Z",
                    "isSidechain": False,
                    "message": {
                        "role": "user",
                        "content": [{"type": "text", "text": "Ship the fix."}],
                    },
                },
                # Finished assistant commentary alongside tool_use -> included.
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-fin-2",
                    "timestamp": "2025-12-08T07:16:35.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_fin_2",
                        "role": "assistant",
                        "stop_reason": "tool_use",
                        "content": [
                            {"type": "text", "text": "Running tests now."},
                            {"type": "tool_use", "id": "tu_2", "name": "Bash", "input": {}},
                        ],
                    },
                },
                # After gap window -> excluded.
                {
                    "type": "assistant",
                    "sessionId": "claude-root-1",
                    "uuid": "a-after",
                    "timestamp": "2025-12-08T07:17:01.000Z",
                    "isSidechain": False,
                    "message": {
                        "id": "msg_after",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "too late"}],
                    },
                },
                # Trailing partial JSON line -> safely ignored.
                '{"type":"assistant","timestamp":"2025-12-08T07:16:40.000Z"',
            ],
        )

        writer = self._open()
        writer.record(event("before-gap", {"kind": "text", "data": {"text": "before"}}))
        gap = _gap_spec("gap-1")
        gap_res = writer.record_gap(gap)
        self.assertEqual(gap_res["status"], "committed")

        # Gap is explicitly marked open before refill.
        before_gaps = read_gaps(self.root, BINDING)
        self.assertEqual(before_gaps["openGapCount"], 1)
        self.assertEqual(before_gaps["refilledGapCount"], 0)
        self.assertEqual(len(before_gaps["gaps"]), 1)
        self.assertEqual(before_gaps["gaps"][0]["gapId"], "gap-1")
        self.assertEqual(before_gaps["gaps"][0]["status"], "open")
        self.assertIsNone(before_gaps["gaps"][0]["refill"])

        # Refill from Claude transcript.
        refill_res = writer.refill_gap(
            "gap-1",
            harness="claude",
            transcript_path=transcript,
            native_session_id="claude-root-1",
        )
        self.assertEqual(refill_res["status"], "committed")
        self.assertTrue(refill_res["refilled"])
        self.assertEqual(refill_res["messageCount"], 4)
        self.assertEqual(refill_res["skippedAlreadyRecorded"], 0)

        # Recording now shows the gap as refilled with full provenance.
        after_gaps = read_gaps(self.root, BINDING)
        self.assertEqual(after_gaps["openGapCount"], 0)
        self.assertEqual(after_gaps["refilledGapCount"], 1)
        entry = after_gaps["gaps"][0]
        self.assertEqual(entry["status"], "refilled")
        self.assertEqual(entry["refill"]["harness"], "claude")
        self.assertEqual(entry["refill"]["nativeSessionId"], "claude-root-1")
        self.assertEqual(entry["refill"]["messageCount"], 4)
        self.assertEqual(len(entry["refill"]["restoredRecordIds"]), 4)

        # History contains live event + 4 restored finished messages, all valid hook events.
        page = read_history(self.root, BINDING, {"cursor": None, "direction": "after", "limit": 20})
        self.assertEqual(len(page["records"]), 5)
        restored_docs = []
        for row in page["records"][1:]:
            ev = row["record"]["payload"]["event"]
            validate_event(ev, BINDING)
            restored_docs.append((ev["document"]["kind"], ev["document"]["data"]["text"], ev["document"]["data"]["refill"]))
        self.assertEqual(
            [(k, t) for k, t, _ in restored_docs],
            [
                ("user_input", "Please check the cache bug."),
                ("text", "Found it: the segment scan was O(N)."),
                ("user_input", "Ship the fix."),
                ("text", "Running tests now."),
            ],
        )
        for _, _, meta in restored_docs:
            self.assertEqual(meta["gapId"], "gap-1")
            self.assertEqual(meta["harness"], "claude")

        # read_status verifies the latest gap_refill receipt without receipt_mismatch.
        status = read_status(self.root, BINDING)
        self.assertEqual(status["receipt"]["batch_id"], refill_res["receipt"]["batch_id"])

    def test_refill_rejects_unsupported_harness_and_unreadable_transcript_leaving_gap_open(self):
        from nexus_pact_recorder.hook_history import read_gaps

        transcript = _write_claude_transcript(
            self.transcript_dir / "session-2.jsonl",
            [
                {
                    "type": "user",
                    "sessionId": "claude-root-2",
                    "uuid": "u-1",
                    "timestamp": "2025-12-08T07:16:10.000Z",
                    "message": {"role": "user", "content": "hello"},
                }
            ],
        )
        symlink_path = self.transcript_dir / "link.jsonl"
        symlink_path.symlink_to(transcript)

        writer = self._open()
        writer.record_gap(_gap_spec("gap-unsupported"))

        # Unknown gap raises gap_not_found.
        with self.assertRaises(RecorderError) as raised:
            writer.refill_gap("no-such-gap", harness="claude", transcript_path=transcript)
        self.assertEqual(raised.exception.code, "gap_not_found")

        # Non-Claude harnesses must refuse refill and leave gap open.
        for harness in ("codex", "antigravity", "opencode", "hermes", "unknown"):
            res = writer.refill_gap("gap-unsupported", harness=harness, transcript_path=transcript)
            self.assertEqual(res["status"], "unsupported_harness")
            self.assertFalse(res["refilled"])

        # Missing or symlinked transcript must refuse refill and leave gap open.
        missing = writer.refill_gap(
            "gap-unsupported",
            harness="claude",
            transcript_path=self.transcript_dir / "does-not-exist.jsonl",
        )
        self.assertEqual(missing["status"], "transcript_unavailable")
        self.assertFalse(missing["refilled"])

        linked = writer.refill_gap("gap-unsupported", harness="claude", transcript_path=symlink_path)
        self.assertEqual(linked["status"], "transcript_unavailable")
        self.assertFalse(linked["refilled"])

        # Named pipe (FIFO) must fail closed without blocking and leave gap open.
        fifo_path = self.transcript_dir / "pipe.jsonl"
        os.mkfifo(fifo_path, 0o600)
        fifo_res = writer.refill_gap("gap-unsupported", harness="claude", transcript_path=fifo_path)
        self.assertEqual(fifo_res["status"], "transcript_unavailable")
        self.assertFalse(fifo_res["refilled"])

        gaps = read_gaps(self.root, BINDING)
        self.assertEqual(gaps["openGapCount"], 1)
        self.assertEqual(gaps["refilledGapCount"], 0)
        self.assertEqual(gaps["gaps"][0]["status"], "open")

    def test_refill_deduplicates_already_recorded_messages_and_is_idempotent_on_retry(self):
        from nexus_pact_recorder.hook_history import read_gaps

        transcript = _write_claude_transcript(
            self.transcript_dir / "session-3.jsonl",
            [
                {
                    "type": "assistant",
                    "sessionId": "claude-root-3",
                    "uuid": "a-dup",
                    "timestamp": "2025-12-08T07:16:10.000Z",
                    "message": {
                        "id": "msg_already_recorded",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "Already in PACT"}],
                    },
                },
                {
                    "type": "assistant",
                    "sessionId": "claude-root-3",
                    "uuid": "a-missed",
                    "timestamp": "2025-12-08T07:16:20.000Z",
                    "message": {
                        "id": "msg_missed",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "Missed during gap"}],
                    },
                },
            ],
        )

        writer = self._open()
        writer.record(
            event(
                "live-1",
                {"kind": "text", "data": {"text": "Already in PACT", "messageId": "msg_already_recorded"}},
            )
        )
        writer.record_gap(_gap_spec("gap-dedup"))

        first = writer.refill_gap(
            "gap-dedup",
            harness="claude",
            transcript_path=transcript,
            native_session_id="claude-root-3",
        )
        self.assertEqual(first["status"], "committed")
        self.assertTrue(first["refilled"])
        self.assertEqual(first["messageCount"], 1)
        self.assertEqual(first["skippedAlreadyRecorded"], 1)

        # Exact retry is idempotent (already_committed, identical receipt, zero duplicate records).
        retry = writer.refill_gap(
            "gap-dedup",
            harness="claude",
            transcript_path=transcript,
            native_session_id="claude-root-3",
        )
        self.assertEqual(retry["status"], "already_committed")
        self.assertTrue(retry["refilled"])
        self.assertEqual(retry["receipt"], first["receipt"])

        page = read_history(self.root, BINDING, {"cursor": None, "direction": "after", "limit": 20})
        self.assertEqual(len(page["records"]), 2)
        self.assertEqual(page["records"][1]["record"]["payload"]["event"]["document"]["data"]["text"], "Missed during gap")

        # Mutating transcript after refill for the same gap_id must fail closed with idempotency_conflict.
        _write_claude_transcript(
            transcript,
            [
                {
                    "type": "assistant",
                    "sessionId": "claude-root-3",
                    "uuid": "a-missed-changed",
                    "timestamp": "2025-12-08T07:16:20.000Z",
                    "message": {
                        "id": "msg_missed",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "Tampered message"}],
                    },
                }
            ],
        )
        with self.assertRaises(RecorderError) as raised:
            writer.refill_gap(
                "gap-dedup",
                harness="claude",
                transcript_path=transcript,
                native_session_id="claude-root-3",
            )
        self.assertEqual(raised.exception.code, "idempotency_conflict")
        self.assertEqual(read_gaps(self.root, BINDING)["refilledGapCount"], 1)

    def test_gap_and_refill_survive_segment_rotation_and_reopen(self):
        from nexus_pact_recorder.hook_history import read_gaps

        transcript = _write_claude_transcript(
            self.transcript_dir / "session-rot.jsonl",
            [
                {
                    "type": "user",
                    "sessionId": "claude-rot",
                    "uuid": "u-rot",
                    "timestamp": "2025-12-08T07:16:15.000Z",
                    "message": {"role": "user", "content": "Across rotation"},
                }
            ],
        )

        writer = self._open(max_segment_bytes=4096)
        writer.record_gap(_gap_spec("gap-rotated"))
        # Push incompressible payloads to force rotation into segment-000001.pact.
        for idx in range(3):
            blob = random.Random(idx).randbytes(6144).hex()
            writer.record(event(f"rot-{idx}", {"kind": "text", "data": {"text": blob}}))
        writer.close()

        # Reopen fresh after rotation; refill gap whose marker now lives in a sealed segment.
        reopened = self._open(create=False, max_segment_bytes=4096)
        res = reopened.refill_gap(
            "gap-rotated",
            harness="claude",
            transcript_path=transcript,
            native_session_id="claude-rot",
        )
        self.assertEqual(res["status"], "committed")
        self.assertTrue(res["refilled"])
        self.assertEqual(res["messageCount"], 1)

        gaps = read_gaps(self.root, BINDING)
        self.assertEqual(gaps["openGapCount"], 0)
        self.assertEqual(gaps["refilledGapCount"], 1)
        self.assertEqual(gaps["gaps"][0]["gapId"], "gap-rotated")
        self.assertEqual(gaps["gaps"][0]["status"], "refilled")
        self.assertGreater(gaps["gaps"][0]["refill"]["refilledRevision"], gaps["gaps"][0]["recordedRevision"])

        # History pagination across rotated segments (including gap-containing segments) stays exact.
        hist_after = read_history(self.root, BINDING, {"cursor": None, "direction": "after", "limit": 10})
        self.assertEqual(len(hist_after["records"]), 4)
        self.assertFalse(hist_after["has_before"])
        self.assertFalse(hist_after["has_after"])
        hist_before = read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 10})
        self.assertEqual(len(hist_before["records"]), 4)
        self.assertFalse(hist_before["has_before"])
        self.assertFalse(hist_before["has_after"])

    def test_hook_runner_and_hook_service_wire_roundtrip_for_gap_and_refill(self):
        from nexus_pact_recorder.hook_runner import GAP_PROTOCOL, GAP_REFILL_PROTOCOL

        transcript = _write_claude_transcript(
            self.transcript_dir / "session-wire.jsonl",
            [
                {
                    "type": "assistant",
                    "sessionId": "claude-wire",
                    "uuid": "a-wire",
                    "timestamp": "2025-12-08T07:16:25.000Z",
                    "message": {
                        "id": "msg_wire",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "Wire restored reply"}],
                    },
                }
            ],
        )

        # 1. Drive hook_runner over stdin/stdout JSONL with gap + gap_refill frames.
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        env = dict(os.environ)
        repo_root = Path(__file__).resolve().parents[3]
        env["PYTHONPATH"] = os.pathsep.join([
            str(repo_root / "integrations/pact-recorder/src"),
            str(repo_root / "sdk/python/src"),
        ])
        gap_req = {
            "protocol": GAP_PROTOCOL,
            "requestId": "req-gap-1",
            "generation": GENERATION,
            "binding": {
                "agentId": BINDING["agentId"],
                "sessionId": BINDING["sessionId"],
            },
            "gap": _gap_spec("gap-wire"),
        }
        refill_req = {
            "protocol": GAP_REFILL_PROTOCOL,
            "requestId": "req-refill-1",
            "generation": GENERATION,
            "binding": {
                "agentId": BINDING["agentId"],
                "sessionId": BINDING["sessionId"],
            },
            "gapId": "gap-wire",
            "harness": "claude",
            "transcriptPath": str(transcript),
            "nativeSessionId": "claude-wire",
        }
        child = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "nexus_pact_recorder.hook_runner",
                "--root",
                str(self.root),
                "--gateway",
                BINDING["gateway"],
                "--generation",
                GENERATION,
            ],
            input="".join(json.dumps(req) + "\n" for req in (gap_req, refill_req)),
            text=True,
            capture_output=True,
            env=env,
            timeout=15,
            check=False,
        )
        self.assertEqual(child.returncode, 0, child.stderr)
        replies = [json.loads(line) for line in child.stdout.splitlines()]
        self.assertEqual(len(replies), 2)
        gap_resp, refill_resp = replies
        self.assertEqual(gap_resp["requestId"], "req-gap-1")
        self.assertEqual(gap_resp["result"]["action"], "continue")
        self.assertEqual(gap_resp["result"]["status"], "committed")
        self.assertEqual(refill_resp["requestId"], "req-refill-1")
        self.assertEqual(refill_resp["result"]["action"], "continue")
        self.assertTrue(refill_resp["result"]["refilled"])
        self.assertEqual(refill_resp["result"]["messageCount"], 1)

        # 2. Query read-only hook_service with op="gaps".
        svc_req = {
            "version": 1,
            "request_id": "req-gaps-read",
            "op": "gaps",
            "binding": BINDING,
        }
        svc = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "nexus_pact_recorder.hook_service",
                "--root",
                str(self.root),
                "--read-only",
            ],
            input=(json.dumps(svc_req) + "\n").encode("utf-8"),
            capture_output=True,
            env=env,
            timeout=10,
            check=False,
        )
        self.assertEqual(svc.returncode, 0, svc.stderr.decode("utf-8", errors="replace"))
        svc_resp = json.loads(svc.stdout.decode("utf-8"))
        self.assertTrue(svc_resp["ok"])
        self.assertEqual(svc_resp["result"]["openGapCount"], 0)
        self.assertEqual(svc_resp["result"]["refilledGapCount"], 1)
        self.assertEqual(svc_resp["result"]["gaps"][0]["status"], "refilled")
        self.assertEqual(svc_resp["result"]["gaps"][0]["refill"]["messageCount"], 1)

    def test_refill_handles_missing_recording_empty_window_chunked_message_and_status_after_gap(self):
        from nexus_pact_recorder.hook_history import read_gaps

        # Missing recording returns empty gap summary cleanly.
        empty = read_gaps(self.root, BINDING)
        self.assertIsNone(empty["nativeVersion"])
        self.assertEqual(empty["gaps"], [])
        self.assertEqual(empty["openGapCount"], 0)
        self.assertEqual(empty["refilledGapCount"], 0)

        empty_transcript = _write_claude_transcript(
            self.transcript_dir / "empty.jsonl",
            [
                {
                    "type": "user",
                    "sessionId": "claude-empty",
                    "uuid": "u-out",
                    "timestamp": "2025-12-08T07:10:00.000Z",
                    "message": {"role": "user", "content": "outside window"},
                }
            ],
        )
        huge_text = "A" * 600_000
        chunked_transcript = _write_claude_transcript(
            self.transcript_dir / "chunked.jsonl",
            [
                {
                    "type": "assistant",
                    "sessionId": "claude-chunked",
                    "uuid": "a-huge",
                    "timestamp": "2025-12-08T07:16:25.000Z",
                    "message": {
                        "id": "msg_huge",
                        "role": "assistant",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": huge_text}],
                    },
                }
            ],
        )

        writer = self._open()
        gap_empty_res = writer.record_gap(_gap_spec("gap-empty"))
        # read_status right after record_gap verifies GAP_KIND receipt cleanly.
        status_after_gap = read_status(self.root, BINDING)
        self.assertEqual(status_after_gap["receipt"]["batch_id"], gap_empty_res["receipt"]["batch_id"])

        # Refill with readable transcript containing 0 messages in window -> 0-message refill manifest.
        refill_empty = writer.refill_gap(
            "gap-empty",
            harness="claude",
            transcript_path=empty_transcript,
            native_session_id="claude-empty",
        )
        self.assertEqual(refill_empty["status"], "committed")
        self.assertTrue(refill_empty["refilled"])
        self.assertEqual(refill_empty["messageCount"], 0)
        status_after_empty = read_status(self.root, BINDING)
        self.assertEqual(status_after_empty["receipt"]["batch_id"], refill_empty["receipt"]["batch_id"])

        # Refill with oversized message (> SMALL_RECORD_BYTES -> CHUNK_KIND + KIND + GAP_REFILL_KIND).
        writer.record_gap(_gap_spec("gap-chunked"))
        refill_chunked = writer.refill_gap(
            "gap-chunked",
            harness="claude",
            transcript_path=chunked_transcript,
            native_session_id="claude-chunked",
        )
        self.assertEqual(refill_chunked["status"], "committed")
        self.assertTrue(refill_chunked["refilled"])
        self.assertEqual(refill_chunked["messageCount"], 1)

        status_after_chunked = read_status(self.root, BINDING)
        self.assertEqual(status_after_chunked["receipt"]["batch_id"], refill_chunked["receipt"]["batch_id"])

        page = read_history(self.root, BINDING, {"cursor": None, "direction": "after", "limit": 10})
        self.assertEqual(len(page["records"]), 1)
        restored_event = page["records"][0]["hook"]
        self.assertEqual(restored_event["document"]["data"]["text"], huge_text)

        # Retrying refill_gap with a chunked already-recorded message deduplicates properly.
        writer.record_gap(_gap_spec("gap-chunked-dup"))
        refill_dup = writer.refill_gap(
            "gap-chunked-dup",
            harness="claude",
            transcript_path=chunked_transcript,
            native_session_id="claude-chunked",
        )
        self.assertEqual(refill_dup["messageCount"], 0)
        self.assertEqual(refill_dup["skippedAlreadyRecorded"], 1)

    def test_hook_runner_wire_unsupported_harness_and_missing_gap_stay_healthy(self):
        from nexus_pact_recorder.hook_history import read_gaps
        from nexus_pact_recorder.hook_runner import GAP_PROTOCOL, GAP_REFILL_PROTOCOL

        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        env = dict(os.environ)
        repo_root = Path(__file__).resolve().parents[3]
        env["PYTHONPATH"] = os.pathsep.join([
            str(repo_root / "integrations/pact-recorder/src"),
            str(repo_root / "sdk/python/src"),
        ])
        reqs = [
            {
                "protocol": GAP_REFILL_PROTOCOL,
                "requestId": "req-missing-gap",
                "generation": GENERATION,
                "binding": {"agentId": BINDING["agentId"], "sessionId": BINDING["sessionId"]},
                "gapId": "unknown-gap",
                "harness": "claude",
                "transcriptPath": str(self.transcript_dir / "x.jsonl"),
            },
            {
                "protocol": GAP_PROTOCOL,
                "requestId": "req-gap-open",
                "generation": GENERATION,
                "binding": {"agentId": BINDING["agentId"], "sessionId": BINDING["sessionId"]},
                "gap": _gap_spec("gap-codex"),
            },
            {
                "protocol": GAP_REFILL_PROTOCOL,
                "requestId": "req-codex-refuse",
                "generation": GENERATION,
                "binding": {"agentId": BINDING["agentId"], "sessionId": BINDING["sessionId"]},
                "gapId": "gap-codex",
                "harness": "codex",
                "transcriptPath": str(self.transcript_dir / "x.jsonl"),
            },
        ]
        child = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "nexus_pact_recorder.hook_runner",
                "--root",
                str(self.root),
                "--gateway",
                BINDING["gateway"],
                "--generation",
                GENERATION,
            ],
            input="".join(json.dumps(req) + "\n" for req in reqs),
            text=True,
            capture_output=True,
            env=env,
            timeout=15,
            check=False,
        )
        self.assertEqual(child.returncode, 0, child.stderr)
        replies = [json.loads(line) for line in child.stdout.splitlines()]
        self.assertEqual(replies[0]["error"], {"code": "gap_not_found"})
        self.assertEqual(replies[1]["result"]["status"], "committed")
        self.assertEqual(replies[2]["result"]["status"], "unsupported_harness")
        self.assertFalse(replies[2]["result"]["refilled"])
        gaps = read_gaps(self.root, BINDING)
        self.assertEqual(gaps["openGapCount"], 1)
        self.assertEqual(gaps["refilledGapCount"], 0)

        # Missing-lane refill on a brand-new session must return gap_not_found WITHOUT creating any directory.
        missing_binding = {
            "gateway": BINDING["gateway"],
            "agentId": BINDING["agentId"],
            "sessionId": "session-never-created",
        }
        missing_child = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "nexus_pact_recorder.hook_runner",
                "--root",
                str(self.root),
                "--gateway",
                BINDING["gateway"],
                "--generation",
                GENERATION,
            ],
            input=json.dumps({
                "protocol": GAP_REFILL_PROTOCOL,
                "requestId": "req-never-created",
                "generation": GENERATION,
                "binding": {
                    "agentId": missing_binding["agentId"],
                    "sessionId": missing_binding["sessionId"],
                },
                "gapId": "gap-none",
                "harness": "claude",
                "transcriptPath": str(self.transcript_dir / "x.jsonl"),
            }) + "\n",
            text=True,
            capture_output=True,
            env=env,
            timeout=15,
            check=False,
        )
        self.assertEqual(missing_child.returncode, 0, missing_child.stderr)
        missing_reply = json.loads(missing_child.stdout.strip())
        self.assertEqual(missing_reply["error"], {"code": "gap_not_found"})
        self.assertIsNone(read_gaps(self.root, missing_binding)["nativeVersion"])


if __name__ == "__main__":
    unittest.main()
