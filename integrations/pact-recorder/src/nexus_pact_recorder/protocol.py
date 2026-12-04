# SPDX-License-Identifier: Apache-2.0
"""Closed, bounded JSONL vocabulary. No filesystem or native dependencies."""

from __future__ import annotations

import json
import math
import re
from typing import Any, BinaryIO

MAX_FRAME_BYTES = 8 * 1024 * 1024
MAX_ID_BYTES = 128
MAX_CHECKPOINT_BYTES = 4096
# The native receipt index has two fixed keys in its 16,384-key budget.
MAX_ROWS = 16_382
VERSION_FIELDS = {"file_identity", "generation", "branch_id", "revision"}
RECEIPT_FIELDS = {"version", "transaction_id", "source", "batch_id", "request_digest", "checkpoint", "row_ids"}
BATCH_FIELDS = {"source", "batch_id", "expected", "previous_checkpoint", "checkpoint", "messages"}
_HEX = re.compile(r"[0-9a-f]{64}\Z")
_RECORDING = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}\Z")
_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(10)), *(f"LPT{i}" for i in range(10))}


class RecorderError(Exception):
    """Only constant, non-payload diagnostics belong in this exception."""

    def __init__(self, code: str, message: str = "Recorder request refused."):
        super().__init__(message)
        self.code = code
        self.message = message


def require(condition: bool, code: str = "invalid_request") -> None:
    if not condition:
        raise RecorderError(code)


def fields(value: Any, expected: set[str]) -> None:
    require(type(value) is dict and set(value) == expected)


def identifier(value: Any, *, recording: bool = False) -> str:
    require(type(value) is str)
    try:
        size = len(value.encode("utf-8"))
    except UnicodeError:
        raise RecorderError("invalid_request") from None
    require(0 < size <= MAX_ID_BYTES and value not in (".", ".."))
    require(not any(ord(char) < 32 or ord(char) == 127 or char in "/\\" for char in value))
    if recording:
        require(_RECORDING.fullmatch(value) is not None and value.upper() not in _RESERVED)
    return value


def checkpoint(value: Any) -> None:
    if value is not None:
        require(type(value) is str)
        try:
            require(len(value.encode("utf-8")) <= MAX_CHECKPOINT_BYTES)
        except UnicodeError:
            raise RecorderError("invalid_request") from None


def validate_version(value: Any) -> None:
    fields(value, VERSION_FIELDS)
    require(type(value["file_identity"]) is str and _HEX.fullmatch(value["file_identity"]) is not None)
    identifier(value["branch_id"])
    for key in ("generation", "revision"):
        require(type(value[key]) is int and 0 <= value[key] < 2 ** 64)


def validate_receipt(value: Any) -> None:
    fields(value, RECEIPT_FIELDS)
    validate_version(value["version"])
    for key in ("transaction_id", "source", "batch_id"):
        identifier(value[key])
    require(type(value["request_digest"]) is str and _HEX.fullmatch(value["request_digest"]) is not None)
    checkpoint(value["checkpoint"])
    require(type(value["row_ids"]) is list and 0 < len(value["row_ids"]) <= MAX_ROWS)
    for row_id in value["row_ids"]:
        identifier(row_id)
    require(len(set(value["row_ids"])) == len(value["row_ids"]))


def validate_batch(value: Any) -> None:
    neutral = type(value) is dict and "records" in value
    fields(value, (BATCH_FIELDS - {"messages"} | {"records"}) if neutral else BATCH_FIELDS)
    identifier(value["source"])
    identifier(value["batch_id"])
    validate_version(value["expected"])
    checkpoint(value["previous_checkpoint"])
    checkpoint(value["checkpoint"])
    if neutral:
        records = value["records"]
        require(type(records) is list and 0 < len(records) <= MAX_ROWS)
        ids = []
        for record in records:
            fields(record, {"schema", "kind", "record_id", "payload", "content_refs", "external_refs", "index_keys"})
            ids.append(identifier(record["record_id"]))
            for key in ("schema", "kind"):
                identifier(record[key])
                require(not record[key].startswith("pactree."))
            # The integration does not dereference external/content pointers.
            require(record["content_refs"] == [] and record["external_refs"] == [])
            require(type(record["index_keys"]) is list and len(record["index_keys"]) <= 8)
            for key in record["index_keys"]:
                identifier(key)
            encode_response(record, limit=1024 * 1024)
        require(len(set(ids)) == len(ids))
        return
    require(type(value["messages"]) is list and 0 < len(value["messages"]) <= MAX_ROWS)
    row_ids = []
    for message in value["messages"]:
        fields(message, {"row_id", "role", "parts", "aux"})
        row_ids.append(identifier(message["row_id"]))
        require(type(message["role"]) is str and message["role"] in ("user", "assistant", "system"))
        require(type(message["parts"]) is list and bool(message["parts"]) and type(message["aux"]) is dict)
    require(len(set(row_ids)) == len(row_ids))


def _pairs(pairs: list[tuple[str, Any]]) -> dict:
    result = {}
    for key, value in pairs:
        require(key not in result)
        result[key] = value
    return result


def _integer(text: str) -> int:
    value = int(text)
    require(-(2 ** 63) <= value < 2 ** 64)
    return value


def _float(text: str) -> float:
    value = float(text)
    require(math.isfinite(value))
    return value


def _constant(_: str) -> None:
    raise RecorderError("invalid_request")


def decode_json(raw: bytes, *, limit: int = MAX_FRAME_BYTES) -> Any:
    require(len(raw) <= limit, "frame_too_large")
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs,
                           parse_int=_integer, parse_float=_float, parse_constant=_constant)
        # JSON escapes must not smuggle lone UTF-16 surrogates into native strings.
        pending = [value]
        while pending:
            item = pending.pop()
            if type(item) is str:
                item.encode("utf-8")
            elif type(item) is dict:
                pending.extend(item.keys())
                pending.extend(item.values())
            elif type(item) is list:
                pending.extend(item)
        return value
    except (UnicodeError, ValueError, RecursionError):
        raise RecorderError("invalid_request") from None


def encode_response(value: Any, *, limit: int = MAX_FRAME_BYTES) -> bytes:
    try:
        raw = json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    except (TypeError, ValueError, RecursionError):
        raise RecorderError("invalid_request") from None
    require(len(raw) <= limit, "frame_too_large")
    return raw


def read_frame(stream: BinaryIO) -> bytes:
    # The explicit cap includes the newline. An oversized frame terminates the process,
    # so no unbounded draining or accidental interpretation of its tail is necessary.
    raw = stream.readline(MAX_FRAME_BYTES + 1)
    require(len(raw) <= MAX_FRAME_BYTES, "frame_too_large")
    return raw


def parse_request(raw: bytes) -> dict:
    request = decode_json(raw)
    require(type(request) is dict)
    require(type(request.get("version")) is int and request["version"] == 1)
    identifier(request.get("request_id"))
    op = request.get("op")
    require(type(op) is str and op in ("open", "append", "status", "close"))
    extra = {"open": {"recording_id", "source", "create"}, "append": {"batch"}}.get(op, set())
    fields(request, {"version", "request_id", "op"} | extra)
    if op == "open":
        identifier(request["recording_id"], recording=True)
        identifier(request["source"])
        require(type(request["create"]) is bool)
    elif op == "append":
        validate_batch(request["batch"])
    return request


def response(request_id: str | None, *, result: Any = None, error: RecorderError | None = None) -> dict:
    if error is not None:
        return {"version": 1, "request_id": request_id, "ok": False,
                "error": {"code": error.code, "message": error.message}}
    return {"version": 1, "request_id": request_id, "ok": True, "result": result}
