# SPDX-License-Identifier: Apache-2.0
"""Idempotent one-time backfill of native harness transcripts into PACT hook recordings (T-1084)."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys
from typing import Any

from .claude_transcript import _parse_iso_ms, _read_regular_file_bytes, read_claude_finished_messages
from .hook_codec import PROTOCOL as HOOK_PROTOCOL, source_identity, validate_event
from .hook_history import read_history
from .hook_storage import AgentHookRecorder
from .pipeline_codec import validate_binding
from .protocol import RecorderError, encode_response

_CODEX_BOOTSTRAP_PREFIXES = (
    "# AGENTS.md instructions",
    "<environment_context>",
    "<permissions instructions>",
    "<collaboration_mode>",
)
_MAX_TEXT_BYTES = 512 * 1024  # keep individual backfilled events well under MAX_FRAME_BYTES
_BACKFILL_INVOCATION_PREFIX = "backfill_"


def _truncate_utf8(text: str, max_bytes: int = _MAX_TEXT_BYTES) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    suffix = "\n[backfill truncated]"
    budget = max(0, max_bytes - len(suffix.encode("utf-8")))
    return raw[:budget].decode("utf-8", errors="ignore") + suffix


def _extract_codex_text(content: Any) -> str:
    if type(content) is str:
        return content
    if type(content) is list:
        parts: list[str] = []
        for block in content:
            if type(block) is not dict:
                continue
            btype = block.get("type")
            text = block.get("text")
            if btype in ("input_text", "output_text", "text") and type(text) is str:
                parts.append(text)
        return "\n".join(part for part in parts if part)
    return ""


def _inspect_claude_native_session_ids(transcript_path: Path) -> set[str]:
    raw = _read_regular_file_bytes(transcript_path)
    if raw is None:
        raise FileNotFoundError(f"transcript unavailable or unsafe: {transcript_path}")
    ids: set[str] = set()
    for raw_line in raw.splitlines():
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            obj = json.loads(stripped.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if type(obj) is dict:
            sid = obj.get("sessionId")
            if type(sid) is str and sid.strip():
                ids.add(sid.strip())
    return ids


def read_codex_finished_messages(
    transcript_path: Path | str,
    *,
    expected_native_session: str | None = None,
) -> tuple[list[dict[str, Any]], str | None] | None:
    """Extract chronological user/assistant text messages and session_meta.payload.id from a Codex rollout JSONL."""
    path = Path(transcript_path) if isinstance(transcript_path, (str, Path)) else None
    if path is None:
        return None
    raw = _read_regular_file_bytes(path)
    if raw is None:
        return None

    session_ids: set[str] = set()
    messages: list[dict[str, Any]] = []
    for line_no, raw_line in enumerate(raw.splitlines()):
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            obj = json.loads(stripped.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if type(obj) is not dict:
            continue
        obj_type = obj.get("type")
        payload = obj.get("payload")
        if obj_type == "session_meta" and type(payload) is dict:
            sid = payload.get("id")
            if type(sid) is str and sid.strip():
                session_ids.add(sid.strip())
            continue
        if obj_type != "response_item":
            continue
        if type(payload) is not dict or payload.get("type") != "message":
            continue
        role = payload.get("role")
        if role not in ("user", "assistant"):
            continue
        text = _extract_codex_text(payload.get("content")).strip()
        if not text:
            continue
        if role == "user" and any(text.startswith(prefix) for prefix in _CODEX_BOOTSTRAP_PREFIXES):
            continue
        ts_ms = _parse_iso_ms(obj.get("timestamp"))
        entry: dict[str, Any] = {
            "role": role,
            "text": _truncate_utf8(text),
            "timestampMs": ts_ms if ts_ms is not None else 0,
            "lineIndex": line_no,
        }
        phase = payload.get("phase")
        if type(phase) is str and phase.strip():
            entry["phase"] = phase.strip()
        messages.append(entry)

    if len(session_ids) > 1:
        raise ValueError(f"mixed Codex native sessions in transcript: {sorted(session_ids)}")
    detected_session = next(iter(session_ids), None)
    if expected_native_session is not None:
        expected = expected_native_session.strip()
        if not detected_session or detected_session != expected:
            raise ValueError(
                f"Codex transcript session_meta.payload.id mismatch: expected {expected!r}, got {detected_session!r}"
            )
    return messages, detected_session


def _inspect_existing_recording(root: Path, binding: dict[str, str]) -> tuple[set[str], int, int]:
    """Return (backfill_invocation_ids, live_record_count, max_backfill_ts_ms)."""
    backfill_ids: set[str] = set()
    live_count = 0
    max_backfill_ts = 0
    cursor: str | None = None
    while True:
        page = read_history(root, binding, {"cursor": cursor, "direction": "before", "limit": 200})
        for entry in page.get("records", []):
            event = entry.get("hook")
            if type(event) is not dict:
                payload = entry.get("record", {}).get("payload", {})
                event = payload.get("event") if type(payload) is dict else None
            if type(event) is not dict:
                live_count += 1
                continue
            inv_id = event.get("invocationId")
            if type(inv_id) is str and inv_id.startswith(_BACKFILL_INVOCATION_PREFIX):
                backfill_ids.add(inv_id)
                doc = event.get("document")
                if type(doc) is dict and type(doc.get("data")) is dict:
                    ts = doc["data"].get("ts")
                    if type(ts) is int and ts > max_backfill_ts:
                        max_backfill_ts = ts
            else:
                live_count += 1
        if not page.get("has_before") or not page.get("before"):
            break
        cursor = page["before"]
    return backfill_ids, live_count, max_backfill_ts


def _build_backfill_events(
    binding: dict[str, str],
    harness: str,
    messages: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    source = source_identity(binding)
    events: list[dict[str, Any]] = []
    for index, msg in enumerate(messages):
        role = msg["role"]
        text = _truncate_utf8(msg["text"])
        ts_ms = int(msg.get("timestampMs", 0))
        stable_key = [
            source,
            harness,
            role,
            ts_ms,
            msg.get("transcriptUuid") or msg.get("messageId") or msg.get("lineIndex") or index,
            hashlib.sha256(text.encode("utf-8")).hexdigest(),
        ]
        digest = hashlib.sha256(encode_response(stable_key)).hexdigest()[:48]
        meta: dict[str, Any] = {
            "harness": harness,
            "role": role,
            "timestampMs": ts_ms,
        }
        for opt in ("messageId", "transcriptUuid", "stopReason", "phase"):
            if opt in msg and type(msg[opt]) is str and msg[opt]:
                meta[opt] = msg[opt]
        data: dict[str, Any] = {
            "text": text,
            "ts": ts_ms,
            "backfill": meta,
        }
        if "messageId" in msg and type(msg["messageId"]) is str:
            data["messageId"] = msg["messageId"]
        event = validate_event(
            {
                "protocol": HOOK_PROTOCOL,
                "invocationId": f"{_BACKFILL_INVOCATION_PREFIX}{digest}",
                "binding": {
                    "agentId": binding["agentId"],
                    "runtimeId": binding["sessionId"],
                    "sessionId": binding["sessionId"],
                },
                "document": {
                    "kind": "user_input" if role == "user" else "text",
                    "data": data,
                },
            },
            binding,
        )
        events.append(event)
        if role == "assistant":
            end_event = validate_event(
                {
                    "protocol": HOOK_PROTOCOL,
                    "invocationId": f"{_BACKFILL_INVOCATION_PREFIX}end_{digest}",
                    "binding": {
                        "agentId": binding["agentId"],
                        "runtimeId": binding["sessionId"],
                        "sessionId": binding["sessionId"],
                    },
                    "document": {
                        "kind": "turn_end",
                        "data": {"status": "completed", "ts": ts_ms},
                    },
                },
                binding,
            )
            events.append(end_event)
    return events


def backfill_transcript(
    *,
    root: Path | str,
    gateway: str,
    agent_id: str,
    session_id: str,
    harness: str,
    transcript_path: Path | str,
    expected_native_session: str | None = None,
    dry_run: bool = False,
    batch_size: int = 100,
    generation: str = "backfill_v1",
) -> dict[str, Any]:
    """Idempotently import finished messages from a native harness transcript into PACT.

    Fails closed if:
    - the target session recording already contains non-backfill (live) hook records,
    - the transcript mixes multiple native session IDs or mismatches ``expected_native_session``, or
    - appending would place an older timestamp after an already-committed backfill record.
    """
    binding = {"gateway": gateway, "agentId": agent_id, "sessionId": session_id}
    validate_binding(binding)
    root_path = Path(root)
    tx_path = Path(transcript_path)

    detected_native_session: str | None = None
    if harness == "claude":
        claude_sids = _inspect_claude_native_session_ids(tx_path)
        if len(claude_sids) > 1:
            raise ValueError(f"mixed Claude native sessions in transcript: {sorted(claude_sids)}")
        detected_native_session = next(iter(claude_sids), None)
        if expected_native_session is not None:
            expected = expected_native_session.strip()
            if not detected_native_session or detected_native_session != expected:
                raise ValueError(
                    f"Claude transcript sessionId mismatch: expected {expected!r}, got {detected_native_session!r}"
                )
        extracted = read_claude_finished_messages(
            tx_path,
            from_ms=0,
            to_ms=2**52,
            native_session_id=expected_native_session.strip() if expected_native_session else None,
        )
    elif harness == "codex":
        codex_res = read_codex_finished_messages(
            tx_path,
            expected_native_session=expected_native_session,
        )
        if codex_res is None:
            extracted = None
        else:
            extracted, detected_native_session = codex_res
    else:
        raise ValueError(f"unsupported harness: {harness}")

    if extracted is None:
        raise FileNotFoundError(f"transcript unavailable or unsafe: {transcript_path}")

    existing_ids: set[str] = set()
    live_count = 0
    max_backfill_ts = 0
    if root_path.exists():
        existing_ids, live_count, max_backfill_ts = _inspect_existing_recording(root_path, binding)
    if live_count > 0:
        raise ValueError(
            f"refusing to backfill into session {session_id}: {live_count} live hook records already exist"
        )

    all_events = _build_backfill_events(binding, harness, extracted)
    pending = [ev for ev in all_events if ev["invocationId"] not in existing_ids]
    skipped = len(all_events) - len(pending)

    if max_backfill_ts > 0:
        for ev in pending:
            ts = ev["document"]["data"].get("ts")
            if type(ts) is int and ts > 0 and ts < max_backfill_ts:
                raise ValueError(
                    f"refusing to append out-of-order backfill event (ts={ts} < max_existing_ts={max_backfill_ts})"
                )

    if dry_run or not pending:
        return {
            "status": "dry_run" if dry_run else "noop",
            "harness": harness,
            "nativeSessionId": detected_native_session,
            "messagesExtracted": len(extracted),
            "eventsTotal": len(all_events),
            "eventsImported": 0,
            "eventsPending": len(pending),
            "eventsSkipped": skipped,
            "committed": False,
        }

    root_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        recorder = AgentHookRecorder.open(root_path, gateway, agent_id, generation, create=True)
    except RecorderError as err:
        if err.code != "recording_exists":
            raise
        recorder = AgentHookRecorder.open(root_path, gateway, agent_id, generation, create=False)
    try:
        imported = 0
        for start in range(0, len(pending), max(1, batch_size)):
            chunk = pending[start : start + max(1, batch_size)]
            recorder.record_batch(binding, chunk)
            imported += len(chunk)
    finally:
        recorder.close()

    return {
        "status": "ok",
        "harness": harness,
        "nativeSessionId": detected_native_session,
        "messagesExtracted": len(extracted),
        "eventsTotal": len(all_events),
        "eventsImported": imported,
        "eventsPending": 0,
        "eventsSkipped": skipped,
        "committed": True,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Idempotently backfill a native Claude/Codex transcript into Nexus PACT recordings."
    )
    parser.add_argument("--root", required=True, help="Recording hooks root (e.g. ~/.local/state/nexus/recordings/hooks)")
    parser.add_argument("--gateway", required=True, help="Local Gateway URL matching binding.gateway")
    parser.add_argument("--agent-id", required=True, help="Durable Nexus agentId")
    parser.add_argument("--session-id", required=True, help="Nexus sessionId")
    parser.add_argument("--harness", required=True, choices=("claude", "codex"), help="Native harness type")
    parser.add_argument("--transcript", required=True, help="Absolute path to native JSONL transcript")
    parser.add_argument(
        "--expected-native-session",
        required=True,
        help="Expected native session/thread ID (Codex session_meta.payload.id or Claude sessionId)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Inspect and report counts without writing")
    parser.add_argument("--batch-size", type=int, default=100, help="Events per PACT batch commit")
    args = parser.parse_args(argv)

    result = backfill_transcript(
        root=Path(args.root),
        gateway=args.gateway,
        agent_id=args.agent_id,
        session_id=args.session_id,
        harness=args.harness,
        transcript_path=Path(args.transcript),
        expected_native_session=args.expected_native_session,
        dry_run=args.dry_run,
        batch_size=args.batch_size,
    )
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
