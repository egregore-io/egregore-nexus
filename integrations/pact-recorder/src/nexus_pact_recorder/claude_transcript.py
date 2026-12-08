# SPDX-License-Identifier: Apache-2.0
"""Read-only finished-message extractor for Claude Code JSONL transcripts (T-223)."""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import stat
from typing import Any

SUPPORTED_REFILL_HARNESSES = frozenset({"claude"})
MAX_TRANSCRIPT_BYTES = 128 * 1024 * 1024  # 128 MiB bounded read ceiling


def is_supported_harness(harness: Any) -> bool:
    """Return True only for harnesses with a readable transcript extractor (Claude first)."""
    return type(harness) is str and harness in SUPPORTED_REFILL_HARNESSES


def _parse_iso_ms(value: Any) -> int | None:
    if type(value) is not str or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    ms = int(round(parsed.timestamp() * 1000))
    return ms if 0 <= ms < 2**53 else None


def _read_regular_file_bytes(path: Path) -> bytes | None:
    if not isinstance(path, Path):
        return None
    if not path.is_absolute() or ".." in path.parts:
        return None
    try:
        # Reject any symlink on the transcript leaf (and check parents via lstat).
        current = path
        while True:
            st = os.lstat(current)
            if stat.S_ISLNK(st.st_mode):
                return None
            if current.parent == current:
                break
            current = current.parent
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        fd = os.open(path, flags)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > MAX_TRANSCRIPT_BYTES:
            return None
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_TRANSCRIPT_BYTES:
                return None
            chunks.append(chunk)
        return b"".join(chunks)
    except OSError:
        return None
    finally:
        os.close(fd)


def _extract_text_blocks(content: Any) -> str:
    if type(content) is str:
        return content
    if type(content) is list:
        parts: list[str] = []
        for block in content:
            if type(block) is dict and block.get("type") == "text" and type(block.get("text")) is str:
                parts.append(block["text"])
        return "".join(parts)
    return ""


def _safe_optional_token(value: Any) -> str | None:
    if type(value) is not str:
        return None
    stripped = value.strip()
    if not stripped or len(stripped.encode("utf-8")) > 4096:
        return None
    if any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in stripped):
        return None
    return stripped


def read_claude_finished_messages(
    transcript_path: Path | str,
    *,
    from_ms: int,
    to_ms: int,
    native_session_id: str | None = None,
) -> list[dict] | None:
    """Extract finished root user/assistant text messages in [from_ms, to_ms].

    Returns ``None`` if the transcript path is unsafe, missing, symlinked, or unreadable.
    Returns a chronological list (possibly empty) of validated finished messages otherwise.
    """
    path = Path(transcript_path) if isinstance(transcript_path, (str, Path)) else None
    if path is None:
        return None
    raw = _read_regular_file_bytes(path)
    if raw is None:
        return None

    entries: list[dict] = []
    assistant_by_msg_id: dict[str, int] = {}
    seen_user_uuids: set[str] = set()

    for raw_line in raw.splitlines():
        if not raw_line.strip():
            continue
        try:
            obj = json.loads(raw_line.decode("utf-8", errors="strict"))
        except (UnicodeDecodeError, ValueError):
            # Tolerate a partial trailing line or corrupted JSONL row without failing the whole transcript.
            continue
        if type(obj) is not dict:
            continue

        record_type = obj.get("type")
        if type(record_type) is not str:
            continue
        # Exclude api-request* bookkeeping snapshots (T-1008 / T-984).
        if record_type == "api-request" or record_type.startswith("api-request-"):
            continue
        # Exclude sidechain subagent traffic.
        if obj.get("isSidechain") is True:
            continue
        agent_id = obj.get("agentId")
        if type(agent_id) is str and agent_id.strip():
            continue

        # Enforce exact native Claude session match when specified.
        if native_session_id is not None:
            row_session = obj.get("sessionId") if type(obj.get("sessionId")) is str else obj.get("session_id")
            if row_session != native_session_id:
                continue

        ts_ms = _parse_iso_ms(obj.get("timestamp"))
        if ts_ms is None:
            continue

        msg = obj.get("message")
        if type(msg) is not dict:
            continue
        uuid_token = _safe_optional_token(obj.get("uuid"))

        if record_type == "user":
            if msg.get("role") != "user":
                continue
            if (
                obj.get("isMeta") is True
                or obj.get("isCompactSummary") is True
                or obj.get("isVisibleInTranscriptOnly") is True
            ):
                continue
            text = _extract_text_blocks(msg.get("content"))
            if not text:
                continue
            if uuid_token is not None:
                if uuid_token in seen_user_uuids:
                    continue
                seen_user_uuids.add(uuid_token)
            entry: dict[str, Any] = {
                "role": "user",
                "text": text,
                "timestampMs": ts_ms,
            }
            if uuid_token is not None:
                entry["transcriptUuid"] = uuid_token
            entries.append(entry)
        elif record_type == "assistant":
            if msg.get("role") != "assistant":
                continue
            stop_reason = _safe_optional_token(msg.get("stop_reason"))
            if stop_reason is None:
                # Unfinished / streaming fragment: only finished messages belong in refill.
                continue
            text = _extract_text_blocks(msg.get("content"))
            if not text:
                # Thinking-only or tool_use-only assistant line: no finished text message.
                continue
            msg_id = _safe_optional_token(msg.get("id"))
            if msg_id is not None and msg_id in assistant_by_msg_id:
                existing = entries[assistant_by_msg_id[msg_id]]
                existing["text"] = existing["text"] + text
                existing["timestampMs"] = max(existing["timestampMs"], ts_ms)
                existing["stopReason"] = stop_reason
            else:
                entry = {
                    "role": "assistant",
                    "text": text,
                    "timestampMs": ts_ms,
                    "stopReason": stop_reason,
                }
                if msg_id is not None:
                    entry["messageId"] = msg_id
                    assistant_by_msg_id[msg_id] = len(entries)
                if uuid_token is not None:
                    entry["transcriptUuid"] = uuid_token
                entries.append(entry)

    return [entry for entry in entries if from_ms <= entry["timestampMs"] <= to_ms]
