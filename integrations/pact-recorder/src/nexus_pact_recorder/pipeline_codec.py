# SPDX-License-Identifier: Apache-2.0
"""Lossless, bounded ProcessingHandoff evidence; no SDK or native dependency.

preparedDigest remains Gateway evidence, never a native receipt or a Python
recalculation of JavaScript's canonical JSON digest. The local chunk SHA only
authenticates the deterministic JSON-text representation below.
"""

from __future__ import annotations

from copy import deepcopy
import hashlib
import json
import math
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlsplit

from .protocol import MAX_FRAME_BYTES, RecorderError, decode_json, encode_response, fields, require

_EVENT_KINDS_CONTRACT = json.loads(
    Path(__file__).with_name("recording_event_kinds.json").read_text(encoding="utf-8")
)
_KIND_SPECS = _EVENT_KINDS_CONTRACT["kinds"]
RECORDING_EVENT_KINDS = frozenset(_KIND_SPECS.keys())
_EDITABLE_FIELDS = {
    kind: frozenset(spec["editableFields"])
    for kind, spec in _KIND_SPECS.items()
}

KIND = "nexus.recording.processing.v1"
CHUNK_KIND = "nexus.recording.processing.chunk.v1"
CHUNK_BYTES = 256 * 1024
SMALL_RECORD_BYTES = 512 * 1024
MAX_RECORD_BYTES = 1024 * 1024
MAX_JSON_DEPTH = 66  # Gateway prepared document depth plus the handoff envelope.
_DIGEST = re.compile(r"[a-f0-9]{64}\Z")


def _validate_created_at_ns(value: Any, *, code: str = "corrupt_evidence") -> int | None:
    if value is None:
        return None
    require(type(value) is int and 0 <= value < 2**64, code)
    return value


def strip_record_timestamp(record: Any, *, code: str = "corrupt_evidence") -> dict:
    """Validate optional native created_at_ns in [0, 2^64) and return record without it."""
    require(type(record) is dict, code)
    if "created_at_ns" not in record:
        return record
    _validate_created_at_ns(record["created_at_ns"], code=code)
    return {key: value for key, value in record.items() if key != "created_at_ns"}


def strip_record_timestamps(records: Any, *, code: str = "corrupt_evidence") -> list[dict]:
    require(type(records) is list, code)
    return [strip_record_timestamp(record, code=code) for record in records]


def _normalize_timestamp_fields(target: dict, *, code: str = "corrupt_evidence") -> None:
    if "created_at_ns" not in target:
        return
    ts_ns = _validate_created_at_ns(target["created_at_ns"], code=code)
    if ts_ns is None:
        target["created_at_ns"] = None
        target.pop("created_at_ms", None)
    else:
        target["created_at_ns"] = str(ts_ns)
        target["created_at_ms"] = ts_ns // 1_000_000


def normalize_wire_row(row: dict, *, code: str = "corrupt_evidence") -> dict:
    """Return a wire-safe copy of a native extension row (no >2^53-1 JSON numbers)."""
    result = deepcopy(row)
    _normalize_timestamp_fields(result, code=code)
    record = result.get("record")
    if type(record) is dict:
        _normalize_timestamp_fields(record, code=code)
    return result


def _portable(value: Any, depth: int = 0) -> None:
    require(depth <= MAX_JSON_DEPTH)
    kind = type(value)
    if value is None or kind is bool:
        return
    if kind is str:
        try:
            require(len(value.encode("utf-8")) <= MAX_FRAME_BYTES, "frame_too_large")
        except UnicodeError:
            raise RecorderError("invalid_request") from None
    elif kind in (int, float):
        require(abs(value) <= 2**53 - 1)
        if kind is float:
            require(math.isfinite(value) and not (value == 0 and math.copysign(1, value) < 0))
    elif kind is list:
        require(len(value) <= MAX_FRAME_BYTES, "frame_too_large")
        for entry in value:
            _portable(entry, depth + 1)
    elif kind is dict:
        require(len(value) <= MAX_FRAME_BYTES, "frame_too_large")
        for key, entry in value.items():
            require(type(key) is str)
            _portable(key, depth)
            _portable(entry, depth + 1)
    else:
        require(False)


def _token(value: Any) -> None:
    require(type(value) is str and bool(value.strip()))
    try:
        require(len(value.encode("utf-8")) <= 4096)
    except UnicodeError:
        raise RecorderError("invalid_request") from None
    require(not any(ord(char) < 32 or 127 <= ord(char) <= 159 for char in value))


def validate_binding(binding: dict) -> None:
    fields(binding, {"gateway", "agentId", "sessionId"})
    for value in binding.values():
        _token(value)
    # urlsplit discards literal empty query/fragment delimiters. Reject raw
    # ambiguous bytes before parsing, matching the configured Gateway boundary.
    require(not any(ord(char) <= 32 or char in "\\?#" for char in binding["gateway"]))
    try:
        parsed = urlsplit(binding["gateway"])
        require(parsed.scheme in ("http", "https") and bool(parsed.hostname)
                and parsed.username is None and parsed.password is None
                and not parsed.query and not parsed.fragment and not binding["gateway"].endswith("/"))
        parsed.port  # Reject malformed ports, without normalizing the configured origin.
    except ValueError:
        raise RecorderError("invalid_request") from None


def validate_destination(destination: dict) -> None:
    fields(destination, {"identity", "generation"})
    for value in destination.values():
        _token(value)


def _same(left: Any, right: Any) -> bool:
    return encode_response(left) == encode_response(right)


def _document(document: Any, event: str) -> None:
    require(type(document) is dict)
    fields(document, {"kind", "data", "purpose"} if event == "agent.input" else {"kind", "data"})
    data, kind = document["data"], document["kind"]
    require(type(data) is dict and type(kind) is str)
    spec = _KIND_SPECS.get(kind)
    require(spec is not None)
    if event == "agent.input":
        require(bool(spec["allowedInInput"]) and type(document["purpose"]) is str
                and document["purpose"] in ("prompt", "bus_delivery", "initial_prompt"))
    shape = spec["shape"]
    if shape == "text":
        require(type(data.get("text")) is str)
    elif shape == "tool_call":
        # Provider strings are source content, not Nexus authority tokens.
        require(type(data.get("id")) is str)
        require("tool" not in data or type(data["tool"]) is str)
    elif shape == "plan":
        require("text" in data or "entries" in data)
        require("text" not in data or type(data["text"]) is str)
        require("entries" not in data or type(data["entries"]) is list)
    elif shape == "commands":
        require(type(data.get("commands")) is list)
    elif shape == "compaction":
        # T-395 keyed compaction lifecycle, read-only like turn_end.
        require(type(data.get("operationId")) is str and bool(data["operationId"]))
        require(type(data.get("phase")) is str and data["phase"] in ("started", "ended", "cleared"))
    elif shape != "readonly_freeform":
        # Read-only freeform kinds (turn_end, delivery_status) are portable-validated evidence.
        require(False)


def validate_handoff(value: Any, binding: dict, destination: dict) -> dict:
    """Freeze the exact Gateway handoff and validate its authority and producer shapes."""
    validate_binding(binding)
    validate_destination(destination)
    _portable(value)
    value = decode_json(encode_response(value))
    fields(value, {"protocol", "handoffId", "invocationId", "generation", "event", "binding",
                   "preparedDigest", "prepared", "core", "destination"})
    require(value["protocol"] == "nexus.processing.handoff/v1")
    for key in ("handoffId", "invocationId", "generation"):
        _token(value[key])
    event = value["event"]
    require(type(event) is str and event in ("agent.input", "agent.output"))
    fields(value["binding"], {"agentId", "runtimeId", "sessionId"})
    for token in value["binding"].values():
        _token(token)
    require(all(value["binding"][key] == binding[key] for key in ("agentId", "sessionId")),
            "binding_mismatch")
    validate_destination(value["destination"])
    require(value["destination"] == destination, "binding_mismatch")
    require(type(value["preparedDigest"]) is str and _DIGEST.fullmatch(value["preparedDigest"]) is not None)
    prepared = value["prepared"]
    fields(prepared, {"protocol", "invocationId", "generation", "event", "binding", "originalDocument",
                      "resolution", "handlerApplied", "preparedDigest"})
    require(prepared["protocol"] == "nexus.processing/v1" and type(prepared["handlerApplied"]) is bool)
    for key in ("invocationId", "generation", "event", "binding", "preparedDigest"):
        require(_same(prepared[key], value[key]), "binding_mismatch")
    original = prepared["originalDocument"]
    resolved = prepared["resolution"]
    require(type(resolved) is dict)
    rejected = resolved.get("action") == "reject_input"
    fields(resolved, {"action", "document", "rejectionReason"} if rejected else {"action", "document"})
    require(type(resolved["action"]) is str and resolved["action"] in ("continue", "reject_input"))
    _document(original, event)
    _document(resolved["document"], event)
    if rejected:
        _token(resolved["rejectionReason"])
        require(event == "agent.input" and prepared["handlerApplied"]
                and len(resolved["rejectionReason"].encode("utf-8")) <= 256
                and _same(original, resolved["document"]))
    elif not prepared["handlerApplied"]:
        require(_same(original, resolved["document"]))
    else:
        replacement = resolved["document"]
        require(original["kind"] == replacement["kind"]
                and original.get("purpose") == replacement.get("purpose"))
        editable = _EDITABLE_FIELDS.get(original["kind"], frozenset())
        before, after = dict(original["data"]), dict(replacement["data"])
        for key in editable:
            require((key in before) == (key in after))
            before.pop(key, None)
            after.pop(key, None)
        require(_same(before, after))
    fields(value["core"], {"kind", "receipt"})
    expected = "rejected" if rejected else "stored" if event == "agent.output" else "native_accepted"
    require(value["core"]["kind"] == expected and type(value["core"]["receipt"]) is dict
            and bool(value["core"]["receipt"]))
    return value


def _digest(value: Any) -> str:
    return hashlib.sha256(encode_response(value)).hexdigest()


def source_identity(binding: dict, destination_identity: str) -> str:
    validate_binding(binding)
    _token(destination_identity)
    return "nexus-pipeline:" + _digest([binding, destination_identity])


def recording_identity(binding: dict, destination_identity: str) -> str:
    return "nexus_pipeline_" + source_identity(binding, destination_identity).split(":", 1)[1]


def batch_identity(binding: dict, handoff: dict) -> str:
    return "processing_" + _digest([source_identity(binding, handoff["destination"]["identity"]),
                                     handoff["invocationId"]])


def _depth(value: Any) -> int:
    children = value.values() if type(value) is dict else value if type(value) is list else ()
    return max((1 + _depth(child) for child in children), default=0)


def encode_records(binding: dict, handoff: dict) -> list[dict]:
    """One deterministic batch; chunks are neutral, unindexed, and never messages."""
    source = source_identity(binding, handoff["destination"]["identity"])
    identity = batch_identity(binding, handoff)

    def record(kind: str, record_id: str, payload: dict, index_keys: list[str]) -> dict:
        return {"schema": kind, "kind": kind, "record_id": record_id, "payload": payload,
                "content_refs": [], "external_refs": [], "index_keys": index_keys}

    small = record(KIND, identity, {"version": 1, "binding": binding, "handoff": handoff}, [source])
    # Native extension JSON has its own 64-level bound. Text chunks also preserve
    # valid deep handoffs whose enclosing neutral record would cross that bound.
    if len(encode_response(small)) <= SMALL_RECORD_BYTES and _depth(small) <= 64:
        return [small]
    raw = encode_response(handoff)
    chunks = []
    for index, start in enumerate(range(0, len(raw), CHUNK_BYTES)):
        chunks.append(record(CHUNK_KIND, identity + "_" + str(index),
                             {"version": 1, "encoding": "json-text", "index": index,
                              "data": raw[start:start + CHUNK_BYTES].decode("ascii")}, []))
    chunks.append(record(KIND, identity, {"version": 1, "binding": binding, "encoding": "json-text",
                  "byteLength": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                  "chunkIds": [row["record_id"] for row in chunks]}, [source]))
    for row in chunks:
        encode_response(row, limit=MAX_RECORD_BYTES)
    encode_response(chunks)
    return chunks


def decode_records(records: list[dict], binding: dict) -> dict:
    """Verify full ordered records; history must hydrate every manifest chunk first."""
    require(type(records) is list and 0 < len(records) <= MAX_FRAME_BYTES // CHUNK_BYTES + 1,
            "corrupt_evidence")
    canonical = strip_record_timestamps(records)
    _portable(canonical)
    encode_response(canonical)
    require(type(canonical[-1]) is dict and type(canonical[-1].get("payload")) is dict, "corrupt_evidence")
    payload = canonical[-1]["payload"]
    require(type(payload.get("version")) is int and payload["version"] == 1
            and _same(payload.get("binding"), binding), "corrupt_evidence")
    if "handoff" in payload:
        fields(payload, {"version", "binding", "handoff"})
        require(len(canonical) == 1, "corrupt_evidence")
        handoff = payload["handoff"]
    else:
        fields(payload, {"version", "binding", "encoding", "byteLength", "sha256", "chunkIds"})
        require(payload["encoding"] == "json-text" and type(payload["byteLength"]) is int
                and 0 < payload["byteLength"] <= MAX_FRAME_BYTES
                and type(payload["sha256"]) is str and _DIGEST.fullmatch(payload["sha256"]) is not None
                and type(payload["chunkIds"]) is list and len(payload["chunkIds"]) == len(canonical) - 1,
                "corrupt_evidence")
        fragments = []
        for index, record in enumerate(canonical[:-1]):
            require(type(record) is dict and type(record.get("payload")) is dict, "corrupt_evidence")
            chunk = record["payload"]
            fields(chunk, {"version", "encoding", "index", "data"})
            require(type(chunk["version"]) is int and chunk["version"] == 1
                    and chunk["encoding"] == "json-text" and type(chunk["index"]) is int
                    and chunk["index"] == index and type(chunk["data"]) is str
                    and 0 < len(chunk["data"]) <= CHUNK_BYTES and chunk["data"].isascii()
                    and record.get("record_id") == payload["chunkIds"][index], "corrupt_evidence")
            fragments.append(chunk["data"])
        raw = "".join(fragments).encode("ascii")
        require(len(raw) == payload["byteLength"] and hashlib.sha256(raw).hexdigest() == payload["sha256"],
                "corrupt_evidence")
        handoff = decode_json(raw)
    require(type(handoff) is dict and "destination" in handoff, "corrupt_evidence")
    handoff = validate_handoff(handoff, binding, handoff["destination"])
    require(_same(encode_records(binding, handoff), canonical), "corrupt_evidence")
    return handoff
