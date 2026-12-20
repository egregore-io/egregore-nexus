# SPDX-License-Identifier: Apache-2.0
"""Lossless, immutable gap markers and gap-refill records for PACT hook recordings (T-223)."""

from __future__ import annotations

import hashlib
from typing import Any

from .hook_codec import PROTOCOL as HOOK_PROTOCOL, encode_records as encode_hook_records, source_identity, validate_event
from .pipeline_codec import (MAX_RECORD_BYTES, _depth, _portable, _same, _token,
                             strip_record_timestamp, validate_binding)
from .protocol import decode_json, encode_response, fields, identifier, require

GAP_KIND = "nexus.recording.gap.v1"
GAP_REFILL_KIND = "nexus.recording.gap_refill.v1"
GAP_REASONS = frozenset({
    "rolled_off",
    "partial_batch_rolled_off",
    "window_rolled_off",
    "source_gap",
})


def _nonneg_safe_int(value: Any) -> int:
    require(type(value) is int and 0 <= value < 2**53)
    return value


def validate_gap(value: Any) -> dict:
    """Validate and freeze a recording gap marker descriptor."""
    require(type(value) is dict)
    _portable(value)
    require(_depth(value) <= 64)
    normalized = decode_json(encode_response(value))
    fields(normalized, {"gapId", "fromSeq", "toSeq", "missedCount", "fromMs", "toMs", "reason"})
    identifier(normalized["gapId"])
    from_seq = _nonneg_safe_int(normalized["fromSeq"])
    to_seq = _nonneg_safe_int(normalized["toSeq"])
    missed = _nonneg_safe_int(normalized["missedCount"])
    from_ms = _nonneg_safe_int(normalized["fromMs"])
    to_ms = _nonneg_safe_int(normalized["toMs"])
    require(from_seq <= to_seq and missed >= 1 and from_ms <= to_ms)
    require(type(normalized["reason"]) is str and normalized["reason"] in GAP_REASONS)
    return normalized


def gap_record_identity(binding: dict, gap_id: str) -> str:
    validate_binding(binding)
    identifier(gap_id)
    return "gap_" + hashlib.sha256(encode_response([source_identity(binding), gap_id])).hexdigest()


def gap_batch_identity(binding: dict, gap_id: str) -> str:
    validate_binding(binding)
    identifier(gap_id)
    return "gapb_" + hashlib.sha256(encode_response([source_identity(binding), gap_id])).hexdigest()


def gap_refill_record_identity(binding: dict, gap_id: str) -> str:
    validate_binding(binding)
    identifier(gap_id)
    return "gapr_" + hashlib.sha256(encode_response([source_identity(binding), gap_id])).hexdigest()


def gap_refill_batch_identity(binding: dict, gap_id: str) -> str:
    validate_binding(binding)
    identifier(gap_id)
    return "gaprb_" + hashlib.sha256(encode_response([source_identity(binding), gap_id])).hexdigest()


def encode_gap_record(binding: dict, gap: dict, generation: str) -> dict:
    """Encode one immutable, source-indexed gap marker record."""
    validate_binding(binding)
    _token(generation)
    normalized = validate_gap(gap)
    record = {
        "schema": GAP_KIND,
        "kind": GAP_KIND,
        "record_id": gap_record_identity(binding, normalized["gapId"]),
        "payload": {
            "version": 1,
            "binding": binding,
            "generation": generation,
            "gap": normalized,
        },
        "content_refs": [],
        "external_refs": [],
        "index_keys": [source_identity(binding)],
    }
    encode_response(record, limit=MAX_RECORD_BYTES)
    return record


def decode_gap_record(record: Any, binding: dict) -> dict:
    """Verify and return the gap descriptor from a stored GAP_KIND record."""
    validate_binding(binding)
    require(type(record) is dict and record.get("schema") == GAP_KIND and record.get("kind") == GAP_KIND,
            "corrupt_evidence")
    payload = record.get("payload")
    require(type(payload) is dict, "corrupt_evidence")
    fields(payload, {"version", "binding", "generation", "gap"})
    require(type(payload["version"]) is int and payload["version"] == 1
            and _same(payload["binding"], binding), "corrupt_evidence")
    _token(payload["generation"])
    canonical = strip_record_timestamp(record)
    gap = validate_gap(payload["gap"])
    require(_same(encode_gap_record(binding, gap, payload["generation"]), canonical), "corrupt_evidence")
    return gap


def validate_refill_message(message: Any) -> dict:
    """Validate one finished transcript message extracted for gap refill."""
    require(type(message) is dict)
    _portable(message)
    normalized = decode_json(encode_response(message))
    required = {"role", "text", "timestampMs"}
    optional = {"messageId", "transcriptUuid", "stopReason"}
    keys = set(normalized.keys())
    require(required.issubset(keys) and keys.issubset(required | optional))
    require(type(normalized["role"]) is str and normalized["role"] in ("user", "assistant"))
    require(type(normalized["text"]) is str and len(normalized["text"]) > 0)
    _nonneg_safe_int(normalized["timestampMs"])
    for opt in optional:
        if opt in normalized:
            _token(normalized[opt])
    return normalized


def refill_event_from_message(
    binding: dict,
    gap_id: str,
    harness: str,
    index: int,
    message: dict,
) -> dict:
    """Build a standard validated nexus.agent-hook/v1 event for one restored finished message."""
    validate_binding(binding)
    identifier(gap_id)
    _token(harness)
    require(type(index) is int and index >= 0)
    msg = validate_refill_message(message)
    inv_digest = hashlib.sha256(
        encode_response([source_identity(binding), gap_id, harness, index, msg])
    ).hexdigest()[:48]
    refill_meta: dict[str, Any] = {
        "gapId": gap_id,
        "harness": harness,
        "role": msg["role"],
        "timestampMs": msg["timestampMs"],
    }
    for key in ("messageId", "transcriptUuid", "stopReason"):
        if key in msg:
            refill_meta[key] = msg[key]
    data: dict[str, Any] = {
        "text": msg["text"],
        "refill": refill_meta,
    }
    if "messageId" in msg:
        data["messageId"] = msg["messageId"]
    event = {
        "protocol": HOOK_PROTOCOL,
        "invocationId": f"refill_{inv_digest}",
        "binding": {
            "agentId": binding["agentId"],
            "runtimeId": binding["sessionId"],
            "sessionId": binding["sessionId"],
        },
        "document": {
            "kind": "user_input" if msg["role"] == "user" else "text",
            "data": data,
        },
    }
    return validate_event(event, binding)


def encode_gap_refill_manifest(
    binding: dict,
    refill: dict,
    generation: str,
) -> dict:
    """Encode the GAP_REFILL_KIND manifest record linking a gapId to its restored records."""
    validate_binding(binding)
    _token(generation)
    normalized = validate_gap_refill(refill)
    record = {
        "schema": GAP_REFILL_KIND,
        "kind": GAP_REFILL_KIND,
        "record_id": gap_refill_record_identity(binding, normalized["gapId"]),
        "payload": {
            "version": 1,
            "binding": binding,
            "generation": generation,
            "refill": normalized,
        },
        "content_refs": [],
        "external_refs": [],
        "index_keys": [source_identity(binding)],
    }
    encode_response(record, limit=MAX_RECORD_BYTES)
    return record


def validate_gap_refill(value: Any) -> dict:
    require(type(value) is dict)
    _portable(value)
    normalized = decode_json(encode_response(value))
    fields(normalized, {
        "gapId",
        "status",
        "harness",
        "nativeSessionId",
        "fromMs",
        "toMs",
        "messageCount",
        "skippedAlreadyRecorded",
        "restoredRecordIds",
    })
    identifier(normalized["gapId"])
    require(normalized["status"] == "refilled")
    _token(normalized["harness"])
    if normalized["nativeSessionId"] is not None:
        _token(normalized["nativeSessionId"])
    from_ms = _nonneg_safe_int(normalized["fromMs"])
    to_ms = _nonneg_safe_int(normalized["toMs"])
    require(from_ms <= to_ms)
    msg_count = _nonneg_safe_int(normalized["messageCount"])
    _nonneg_safe_int(normalized["skippedAlreadyRecorded"])
    rids = normalized["restoredRecordIds"]
    require(type(rids) is list and len(rids) == msg_count and len(set(rids)) == len(rids))
    for rid in rids:
        identifier(rid)
    return normalized


def decode_gap_refill_record(record: Any, binding: dict) -> dict:
    validate_binding(binding)
    require(type(record) is dict and record.get("schema") == GAP_REFILL_KIND
            and record.get("kind") == GAP_REFILL_KIND, "corrupt_evidence")
    payload = record.get("payload")
    require(type(payload) is dict, "corrupt_evidence")
    fields(payload, {"version", "binding", "generation", "refill"})
    require(type(payload["version"]) is int and payload["version"] == 1
            and _same(payload["binding"], binding), "corrupt_evidence")
    _token(payload["generation"])
    canonical = strip_record_timestamp(record)
    refill = validate_gap_refill(payload["refill"])
    require(_same(encode_gap_refill_manifest(binding, refill, payload["generation"]), canonical), "corrupt_evidence")
    return refill


def encode_gap_refill_records(
    binding: dict,
    gap: dict,
    harness: str,
    messages: list[dict],
    generation: str,
    *,
    native_session_id: str | None = None,
    skipped_already_recorded: int = 0,
) -> tuple[list[dict], list[dict]]:
    """Encode restored finished messages + one GAP_REFILL_KIND manifest for a single atomic commit."""
    validate_binding(binding)
    normalized_gap = validate_gap(gap)
    _token(harness)
    _token(generation)
    if native_session_id is not None:
        _token(native_session_id)
    _nonneg_safe_int(skipped_already_recorded)
    require(type(messages) is list)

    restored_events: list[dict] = []
    all_records: list[dict] = []
    restored_record_ids: list[str] = []
    for index, raw_msg in enumerate(messages):
        ev = refill_event_from_message(binding, normalized_gap["gapId"], harness, index, raw_msg)
        ev_records = encode_hook_records(binding, ev, generation)
        restored_events.append(ev)
        all_records.extend(ev_records)
        restored_record_ids.append(ev_records[-1]["record_id"])

    manifest = encode_gap_refill_manifest(
        binding,
        {
            "gapId": normalized_gap["gapId"],
            "status": "refilled",
            "harness": harness,
            "nativeSessionId": native_session_id,
            "fromMs": normalized_gap["fromMs"],
            "toMs": normalized_gap["toMs"],
            "messageCount": len(restored_events),
            "skippedAlreadyRecorded": skipped_already_recorded,
            "restoredRecordIds": restored_record_ids,
        },
        generation,
    )
    all_records.append(manifest)
    encode_response(all_records)
    return restored_events, all_records
