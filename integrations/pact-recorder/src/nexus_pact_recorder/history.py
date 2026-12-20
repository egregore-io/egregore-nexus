# SPDX-License-Identifier: Apache-2.0
"""Bounded read-only indexed evidence pages; never opens an append writer."""

from __future__ import annotations

import base64
from pathlib import Path

from .evidence import KIND, recording_identity, source_identity, validate_binding, validate_evidence
from .native import EvidenceRecorder, load_native, native_call
from .pipeline_codec import normalize_wire_row
from .protocol import decode_json, encode_response, fields, identifier, require
from .storage import check_ancestors, check_path, read_json


def cursor_encode(source: str, identity: str, cursor: dict | None, snapshot: int) -> str | None:
    if cursor is None:
        return None
    return base64.urlsafe_b64encode(encode_response({"version": 1, "source": source,
                                                    "identity": identity, "snapshot": snapshot,
                                                    "cursor": cursor})).decode().rstrip('=')


def cursor_decode(cursor: str, source: str, identity: str) -> tuple[dict, int]:
    require(type(cursor) is str and 0 < len(cursor) <= 4096, "invalid_cursor")
    try:
        value = decode_json(base64.b64decode(cursor + '=' * (-len(cursor) % 4), altchars=b'-_', validate=True))
    except Exception:
        require(False, "invalid_cursor")
    fields(value, {"version", "source", "identity", "snapshot", "cursor"})
    require(type(value["version"]) is int and value["version"] == 1
            and value["source"] == source and value["identity"] == identity, "invalid_cursor")
    native = value["cursor"]
    snapshot = value['snapshot']
    require(type(snapshot) is int and 0 < snapshot < 2**53, 'invalid_cursor')
    fields(native, {"revision", "ordinal", "record_id"})
    require(type(native["revision"]) is int and 0 < native["revision"] <= snapshot
            and type(native["ordinal"]) is int and 0 <= native["ordinal"] < 16384, "invalid_cursor")
    identifier(native["record_id"])
    return native, snapshot


def read_history(root: Path, binding: dict, query: dict) -> dict:
    validate_binding(binding)
    fields(query, {"cursor", "direction", "limit"})
    require(query["direction"] in ("before", "after") and type(query["limit"]) is int
            and 1 <= query["limit"] <= 200)
    require(query["cursor"] is None or type(query["cursor"]) is str)
    require(root.is_absolute() and '..' not in root.parts, "unsafe_path")
    source = source_identity(binding)
    recording_id = recording_identity(binding)
    directory = root / recording_id
    page = {"version": 1, "binding": binding, "recordingId": recording_id,
            "nativeVersion": None, "records": [], "before": None, "after": None,
            "has_before": False, "has_after": False}
    if not directory.exists() and not directory.is_symlink():
        require(query["cursor"] is None, "invalid_cursor")
        # Check existing parents, but never create a directory just to read.
        for parent in (root, *root.parents):
            if parent.exists() or parent.is_symlink():
                check_path(parent, directory=True, private=parent == root)
        return page
    check_ancestors(directory)
    check_path(root, directory=True)
    check_path(directory, directory=True)
    check_path(directory / 'pact', directory=True)
    path = directory / 'pact/session.pact'
    check_path(path)
    manifest = read_json(directory / 'manifest.json', limit=16384)
    EvidenceRecorder._validate_manifest(manifest, directory, recording_id, source)
    native = load_native()
    handle = native_call(native.open_handle, path, 'main')
    try:
        info = native_call(handle.info)
        identity = info['source_file_identity']
        revision = info['revision']
        require(identity == manifest['file_identity'] and info['branch_id'] == 'main'
                and type(revision) is int and 0 <= revision < 2**53, 'binding_mismatch')
        cursor = None
        if query['cursor'] is not None:
            cursor, snapshot = cursor_decode(query['cursor'], source, identity)
            require(snapshot <= revision, 'invalid_cursor')
            revision = snapshot
        if cursor is not None:
            anchor = native_call(handle.extension, cursor['record_id'], at_revision=revision)
            require(type(anchor) is dict and anchor.get('revision') == cursor['revision']
                    and anchor.get('ordinal') == cursor['ordinal'], 'invalid_cursor')
            validate_evidence(anchor['record'], binding, anchor['revision'])
        result = native_call(handle.extensions, kind=KIND, index_key=source, cursor=cursor,
                             direction=query['direction'], limit=query['limit'], at_revision=revision)
        require(result.get('schema') == 'pact.extension.page.v1' and result.get('branch_id') == 'main'
                and type(result.get('rows')) is list and len(result['rows']) <= query['limit'], 'corrupt_evidence')
        last = None
        for row in result['rows']:
            require(type(row.get('revision')) is int and type(row.get('ordinal')) is int
                    and row['branch_id'] == 'main' and 0 < row['revision'] <= revision, 'corrupt_evidence')
            order = (row['revision'], row['ordinal'])
            require(last is None or order > last, 'corrupt_evidence')
            last = order
            validate_evidence(row['record'], binding, row['revision'])
        for key in ('has_before', 'has_after'):
            require(type(result.get(key)) is bool, 'corrupt_evidence')
        page.update(nativeVersion={"fileIdentity": identity, "branchId": 'main', "revision": revision},
                    records=[normalize_wire_row(row) for row in result['rows']],
                    before=cursor_encode(source, identity, result.get('before_cursor'), revision),
                    after=cursor_encode(source, identity, result.get('after_cursor'), revision),
                    has_before=result['has_before'], has_after=result['has_after'])
        encode_response(page)  # Fail rather than silently truncate a large page.
        return page
    finally:
        native_call(handle.close)
