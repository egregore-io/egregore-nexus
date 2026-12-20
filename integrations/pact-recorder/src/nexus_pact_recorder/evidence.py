# SPDX-License-Identifier: Apache-2.0
"""Neutral canonical source evidence. No provider roles or message assembly."""

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from .pipeline_codec import strip_record_timestamp
from .protocol import decode_json, encode_response, fields, identifier, require, validate_receipt

_EVENT_KINDS_CONTRACT = json.loads(
    Path(__file__).with_name("recording_event_kinds.json").read_text(encoding="utf-8")
)

KIND = "nexus.recording.evidence.v1"
KINDS = frozenset(_EVENT_KINDS_CONTRACT["kinds"].keys())


def validate_binding(binding: dict) -> None:
    fields(binding, {"gateway", "agentId", "sessionId"})
    url = binding["gateway"]
    require(type(url) is str and len(url) <= 4096)
    parsed = urlsplit(url)
    require(parsed.scheme in ("http", "https") and bool(parsed.hostname)
            and parsed.username is None and parsed.password is None
            and not parsed.query and not parsed.fragment and not url.endswith("/"))
    identifier(binding["agentId"])
    identifier(binding["sessionId"])


def digest(value: Any) -> str:
    return hashlib.sha256(encode_response(value)).hexdigest()


def source_identity(binding: dict) -> str:
    validate_binding(binding)
    return "nexus-sdk:" + digest(binding)


def recording_identity(binding: dict) -> str:
    return "nexus_" + source_identity(binding).split(":", 1)[1]


def _record(binding: dict, identity: str, payload: dict, ordinal: int) -> dict:
    require(type(ordinal) is int and 0 < ordinal < 2**53)
    # Preserve the source occurrence without a second, smaller payload ceiling.
    # Batch admission still validates the full native record and protocol bounds.
    payload = decode_json(encode_response({"version": 1, "binding": binding,
                                         "ordinal": ordinal, **payload}))
    return {"schema": KIND, "kind": KIND, "record_id": identity, "payload": payload,
            "content_refs": [], "external_refs": [], "index_keys": [source_identity(binding)]}


def occurrence_record(binding: dict, source: dict, envelope: dict, ordinal: int) -> dict:
    validate_binding(binding)
    require(type(source) is dict and source.get("type") == "CUSTOM"
            and source.get("name") == "nexus.recording.source")
    value = source.get("value")
    require(type(value) is dict and type(value.get("version")) is int and value["version"] == 1
            and value.get("mode") == "retained-agent" and value.get("sessionId") == binding["sessionId"])
    boot = value.get("daemonBootId")
    require(type(boot) is str and bool(boot))
    require(type(envelope) is dict and envelope.get("epoch") == boot)
    cursor = envelope.get("cursor")
    require(type(cursor) is str and 0 < len(cursor) <= 4096)
    try:
        cursor_value = decode_json(base64.b64decode(cursor + '=' * (-len(cursor) % 4), altchars=b'-_', validate=True))
    except Exception:
        require(False)
    require(type(cursor_value) is dict and type(cursor_value.get("v")) is int and cursor_value["v"] == 1
            and cursor_value.get("daemonBootId") == boot)
    event = envelope.get("event")
    require(type(event) is dict and event.get("type") == "agent.update"
            and event.get("sessionId") == binding["sessionId"] and event.get("kind") in KINDS)
    data = event.get("data")
    require(type(data) is dict and type(data.get("streamEventId")) is int
            and 0 < data["streamEventId"] < 2**53
            and type(cursor_value.get("id")) is int and cursor_value["id"] == data["streamEventId"])
    identity = "event_" + digest([source_identity(binding), boot, cursor])
    return _record(binding, identity, {"type": "occurrence", "source": source, "envelope": envelope}, ordinal)


def gap_record(binding: dict, envelope: dict, predecessor: dict | None, ordinal: int) -> dict:
    validate_binding(binding)
    require(type(envelope) is dict)
    event = envelope.get("event")
    require(type(event) is dict and event.get("type") == "resync"
            and type(event.get("reason")) is str and bool(event["reason"]))
    if predecessor is not None:
        validate_receipt(predecessor)
        require(predecessor["source"] == source_identity(binding), "binding_mismatch")
    identity = "gap_" + digest([source_identity(binding), predecessor, envelope])
    return _record(binding, identity, {"type": "gap", "source": None,
                                      "envelope": envelope, "predecessor": predecessor}, ordinal)


def batch_for_record(recorder: Any, record: dict, checkpoint: str | None) -> dict:
    state = recorder.status()
    previous = state["latest_receipt"]
    require(record["payload"]["ordinal"] == state["version"]["revision"] + 1)
    return {"source": recorder.source, "batch_id": record["record_id"], "expected": state["version"],
            "previous_checkpoint": None if previous is None else previous["checkpoint"],
            "checkpoint": checkpoint, "records": [record]}


def validate_evidence(record: dict, binding: dict, revision: int) -> None:
    require(type(record) is dict and record.get("kind") == KIND and record.get("schema") == KIND,
            "corrupt_evidence")
    payload = record.get("payload")
    require(type(payload) is dict and type(payload.get("version")) is int and payload["version"] == 1
            and payload.get("binding") == binding and type(payload.get("ordinal")) is int
            and payload["ordinal"] == revision, "corrupt_evidence")
    kind = payload.get("type")
    if kind == "occurrence":
        expected = occurrence_record(binding, payload.get("source"), payload.get("envelope"), revision)
    elif kind == "gap":
        expected = gap_record(binding, payload.get("envelope"), payload.get("predecessor"), revision)
    else:
        require(False, "corrupt_evidence")
    # Optional native created_at_ns is not a source event timestamp; still fail closed if malformed.
    canonical = strip_record_timestamp(record)
    require(all(canonical.get(key) == value for key, value in expected.items()), "corrupt_evidence")
