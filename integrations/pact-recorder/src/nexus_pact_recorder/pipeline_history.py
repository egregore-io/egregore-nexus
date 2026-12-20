# SPDX-License-Identifier: Apache-2.0
"""Read-only indexed direct-handoff pages; native manifests remain unchanged."""

from copy import deepcopy
from pathlib import Path

from .history import cursor_decode, cursor_encode
from .native import load_native, native_call
from .pipeline import PipelineRecorder
from .pipeline_codec import (
    KIND, decode_records, normalize_wire_row, recording_identity, source_identity,
    validate_binding, validate_destination,
)
from .protocol import encode_response, fields, identifier, require
from .storage import check_ancestors, check_path, read_json


def _complete_entry(handle, row: dict, binding: dict, source: str, revision: int) -> dict:
    require(type(row) is dict and row.get("branch_id") == "main"
            and type(row.get("revision")) is int and 0 < row["revision"] <= revision
            and type(row.get("ordinal")) is int and 0 <= row["ordinal"] < 16384,
            "corrupt_evidence")
    identifier(row.get("transaction_id"))
    record = row.get("record")
    require(type(record) is dict and record.get("kind") == KIND and record.get("schema") == KIND
            and record.get("index_keys") == [source], "corrupt_evidence")
    identifier(record.get("record_id"))
    payload = record.get("payload")
    require(type(payload) is dict, "corrupt_evidence")
    chunks = payload.get("chunkIds")
    records = []
    if chunks is not None:
        require(type(chunks) is list and 0 < len(chunks) <= 64
                and all(type(value) is str for value in chunks)
                and len(set(chunks)) == len(chunks) and row["ordinal"] == len(chunks), "corrupt_evidence")
        for ordinal, record_id in enumerate(chunks):
            identifier(record_id)
            part = native_call(handle.extension, record_id, at_revision=row["revision"])
            require(type(part) is dict and part.get("branch_id") == "main"
                    and type(part.get("revision")) is int and part["revision"] == row["revision"]
                    and type(part.get("ordinal")) is int and part["ordinal"] == ordinal
                    and part.get("transaction_id") == row.get("transaction_id")
                    and type(part.get("record")) is dict
                    and part["record"].get("record_id") == record_id, "corrupt_evidence")
            records.append(part["record"])
    else:
        require(row["ordinal"] == 0, "corrupt_evidence")
    records.append(record)
    handoff = decode_records(records, binding)
    result = normalize_wire_row(row)
    if chunks is not None:
        # This is a verified reconstruction, not a replacement native record.
        # Keep the actual manifest and its stable position/identity inspectable.
        result["processing"] = handoff
    return result


def read_history(root: Path, binding: dict, destination: dict, query: dict) -> dict:
    validate_binding(binding)
    validate_destination(destination)
    fields(query, {"cursor", "direction", "limit"})
    require(type(query["direction"]) is str and query["direction"] in ("before", "after")
            and type(query["limit"]) is int and 1 <= query["limit"] <= 200)
    require(query["cursor"] is None or type(query["cursor"]) is str)
    require(root.is_absolute() and ".." not in root.parts, "unsafe_path")
    source = source_identity(binding, destination["identity"])
    recording_id = recording_identity(binding, destination["identity"])
    directory = root / recording_id
    page = {"version": 1, "binding": deepcopy(binding), "recordingId": recording_id,
            "nativeVersion": None, "records": [], "before": None, "after": None,
            "has_before": False, "has_after": False}
    if not directory.exists() and not directory.is_symlink():
        require(query["cursor"] is None, "invalid_cursor")
        for parent in (root, *root.parents):
            if parent.exists() or parent.is_symlink():
                check_path(parent, directory=True, private=parent == root)
        return page
    check_ancestors(directory)
    for path in (root, directory, directory / "pact"):
        check_path(path, directory=True)
    path = directory / "pact/session.pact"
    check_path(path)
    manifest = read_json(directory / "manifest.json", limit=16384)
    PipelineRecorder._validate_manifest(manifest, directory, recording_id, source)
    native = load_native()
    handle = native_call(native.open_handle, path, "main")
    try:
        info = native_call(handle.info)
        identity, revision = info["source_file_identity"], info["revision"]
        require(identity == manifest["file_identity"] and info["branch_id"] == "main"
                and type(revision) is int and 0 <= revision < 2**53, "binding_mismatch")
        cursor = None
        if query["cursor"] is not None:
            cursor, snapshot = cursor_decode(query["cursor"], source, identity)
            require(snapshot <= revision, "invalid_cursor")
            revision = snapshot
            anchor = native_call(handle.extension, cursor["record_id"], at_revision=revision)
            require(type(anchor) is dict and type(anchor.get("revision")) is int
                    and type(anchor.get("ordinal")) is int and anchor["revision"] == cursor["revision"]
                    and anchor["ordinal"] == cursor["ordinal"], "invalid_cursor")
            _complete_entry(handle, anchor, binding, source, revision)
        result = native_call(handle.extensions, kind=KIND, index_key=source, cursor=cursor,
                             direction=query["direction"], limit=query["limit"], at_revision=revision)
        require(result.get("schema") == "pact.extension.page.v1" and result.get("branch_id") == "main"
                and type(result.get("rows")) is list and len(result["rows"]) <= query["limit"], "corrupt_evidence")
        rows, last = [], None
        for row in result["rows"]:
            complete = _complete_entry(handle, row, binding, source, revision)
            position = (complete["revision"], complete["ordinal"])
            require(last is None or position > last, "corrupt_evidence")
            last = position
            rows.append(complete)
        for key in ("has_before", "has_after"):
            require(type(result.get(key)) is bool, "corrupt_evidence")
        page.update(nativeVersion={"fileIdentity": identity, "branchId": "main", "revision": revision},
                    records=rows, before=cursor_encode(source, identity, result.get("before_cursor"), revision),
                    after=cursor_encode(source, identity, result.get("after_cursor"), revision),
                    has_before=result["has_before"], has_after=result["has_after"])
        encode_response(page)
        return page
    finally:
        native_call(handle.close)
