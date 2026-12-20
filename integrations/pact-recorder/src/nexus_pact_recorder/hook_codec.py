# SPDX-License-Identifier: Apache-2.0
"""Lossless evidence for an observed output hook, not a Core storage disposition."""

from __future__ import annotations

import hashlib

from .pipeline_codec import (CHUNK_BYTES, MAX_RECORD_BYTES, SMALL_RECORD_BYTES,
                             _depth, _document, _portable, _same, _token,
                             strip_record_timestamps, validate_binding)
from .protocol import MAX_FRAME_BYTES, decode_json, encode_response, fields, require

PROTOCOL = "nexus.agent-hook/v1"
KIND = "nexus.recording.hook.v1"
CHUNK_KIND = "nexus.recording.hook.chunk.v1"


def validate_event(value: dict, binding: dict) -> dict:
    validate_binding(binding)
    _portable(value)
    require(_depth(value) <= 64)
    value = decode_json(encode_response(value))
    fields(value, {"protocol", "invocationId", "binding", "document"})
    require(value["protocol"] == PROTOCOL)
    _token(value["invocationId"])
    fields(value["binding"], {"agentId", "runtimeId", "sessionId"})
    for identity in value["binding"].values():
        _token(identity)
    require(all(value["binding"][key] == binding[key] for key in ("agentId", "sessionId")), "binding_mismatch")
    _document(value["document"], "agent.output")
    return value


def source_identity(binding: dict) -> str:
    validate_binding(binding)
    return "nexus-hook:" + hashlib.sha256(encode_response(binding)).hexdigest()


def recording_identity(binding: dict) -> str:
    return "nexus_hook_" + source_identity(binding).split(":", 1)[1]


def agent_recording_identity(gateway: str, agent_id: str) -> str:
    validate_binding({"gateway": gateway, "agentId": agent_id, "sessionId": "configuration"})
    digest = hashlib.sha256(encode_response({"gateway": gateway, "agentId": agent_id})).hexdigest()
    return "nexus_agent_" + digest


def batch_identity(binding: dict, event: dict) -> str:
    return "hook_" + hashlib.sha256(encode_response([source_identity(binding), event["invocationId"]])).hexdigest()


def multi_batch_identity(binding: dict, events: list[dict]) -> str:
    require(type(events) is list and len(events) > 0)
    if len(events) == 1:
        return batch_identity(binding, events[0])
    ids = [event["invocationId"] for event in events]
    return "hookb_" + hashlib.sha256(encode_response([source_identity(binding), ids])).hexdigest()


def encode_batch_records(binding: dict, events: list[dict], generation: str) -> tuple[list[dict], list[dict]]:
    """Encode 1..N same-lane events into a single native transaction's flat record list."""
    require(type(events) is list and len(events) > 0)
    _token(generation)
    normalized: list[dict] = []
    seen: dict[str, dict] = {}
    records: list[dict] = []
    for raw in events:
        event = validate_event(raw, binding)
        inv_id = event["invocationId"]
        prior = seen.get(inv_id)
        if prior is not None:
            require(_same(prior, event), "idempotency_conflict")
            continue
        seen[inv_id] = event
        normalized.append(event)
        records.extend(encode_records(binding, event, generation))
    return normalized, records


def encode_records(binding: dict, event: dict, generation: str) -> list[dict]:
    """One native transaction; only its manifest is indexed or presented."""
    event = validate_event(event, binding)
    _token(generation)
    source, identity = source_identity(binding), batch_identity(binding, event)

    def record(kind: str, record_id: str, payload: dict, indexes: list[str]) -> dict:
        return {"schema": kind, "kind": kind, "record_id": record_id, "payload": payload,
                "content_refs": [], "external_refs": [], "index_keys": indexes}

    small = record(KIND, identity, {"version": 1, "binding": binding, "generation": generation,
                                    "event": event}, [source])
    if len(encode_response(small)) <= SMALL_RECORD_BYTES and _depth(small) <= 64:
        return [small]
    raw = encode_response(event)
    chunks = [record(CHUNK_KIND, identity + "_" + str(index),
                     {"version": 1, "encoding": "json-text", "index": index,
                      "data": raw[start:start + CHUNK_BYTES].decode("ascii")}, [])
              for index, start in enumerate(range(0, len(raw), CHUNK_BYTES))]
    chunks.append(record(KIND, identity, {"version": 1, "binding": binding, "generation": generation,
        "encoding": "json-text", "byteLength": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
        "chunkIds": [row["record_id"] for row in chunks]}, [source]))
    for row in chunks:
        encode_response(row, limit=MAX_RECORD_BYTES)
    encode_response(chunks)
    return chunks


def decode_records(records: list[dict], binding: dict) -> dict:
    require(type(records) is list and 0 < len(records) <= MAX_FRAME_BYTES // CHUNK_BYTES + 1,
            "corrupt_evidence")
    canonical = strip_record_timestamps(records)
    _portable(canonical)
    encode_response(canonical)
    require(type(canonical[-1]) is dict and type(canonical[-1].get("payload")) is dict, "corrupt_evidence")
    payload = canonical[-1]["payload"]
    require(type(payload.get("version")) is int and payload["version"] == 1
            and _same(payload.get("binding"), binding), "corrupt_evidence")
    _token(payload.get("generation"))
    common = {"version", "binding", "generation"}
    if "event" in payload:
        fields(payload, common | {"event"})
        require(len(canonical) == 1, "corrupt_evidence")
        event = payload["event"]
    else:
        fields(payload, common | {"encoding", "byteLength", "sha256", "chunkIds"})
        require(payload["encoding"] == "json-text" and type(payload["byteLength"]) is int
                and 0 < payload["byteLength"] <= MAX_FRAME_BYTES and type(payload["sha256"]) is str
                and type(payload["chunkIds"]) is list and len(payload["chunkIds"]) == len(canonical) - 1,
                "corrupt_evidence")
        fragments = []
        for index, record in enumerate(canonical[:-1]):
            require(type(record) is dict and type(record.get("payload")) is dict, "corrupt_evidence")
            chunk = record["payload"]
            fields(chunk, {"version", "encoding", "index", "data"})
            require(type(chunk["version"]) is int and chunk["version"] == 1 and chunk["encoding"] == "json-text"
                    and type(chunk["index"]) is int and chunk["index"] == index
                    and type(chunk["data"]) is str and 0 < len(chunk["data"]) <= CHUNK_BYTES
                    and chunk["data"].isascii() and record.get("record_id") == payload["chunkIds"][index],
                    "corrupt_evidence")
            fragments.append(chunk["data"])
        raw = "".join(fragments).encode("ascii")
        require(len(raw) == payload["byteLength"] and hashlib.sha256(raw).hexdigest() == payload["sha256"],
                "corrupt_evidence")
        event = decode_json(raw)
    event = validate_event(event, binding)
    require(_same(encode_records(binding, event, payload["generation"]), canonical), "corrupt_evidence")
    return event
