# SPDX-License-Identifier: Apache-2.0
"""Read-only neutral hook pages and native receipts across batches & rotated segments."""

from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path

from .gap_codec import (
    GAP_KIND,
    GAP_REFILL_KIND,
    decode_gap_record,
    decode_gap_refill_record,
    gap_batch_identity,
    gap_record_identity,
    gap_refill_batch_identity,
    gap_refill_record_identity,
)
from .history import cursor_decode, cursor_encode
from .hook_codec import (CHUNK_KIND, KIND, agent_recording_identity, decode_records,
                         multi_batch_identity, recording_identity, source_identity)
from .hook_storage import (AGENT_PACT_FILENAME, HookEvidenceRecorder, SEGMENTS_FILENAME,
                           validate_agent_manifest, validate_segments_manifest)
from .native import load_native, native_call
from .pipeline import RECEIPT_KIND
from .pipeline_codec import normalize_wire_row, validate_binding
from .pipeline_service import wire_receipt
from .protocol import (RecorderError, checkpoint as validate_checkpoint, encode_response, fields,
                       identifier, require, validate_receipt)
from .storage import MAX_JOURNAL_BYTES, check_ancestors, check_path, read_json


@dataclass(frozen=True)
class _SegmentSpec:
    path: Path
    file_identity: str
    base_revision: int
    revision_count: int | None  # None for active segment until opened
    branch_id: str = "main"


def _load_agent_layout(root: Path, binding: dict) -> tuple[str, _SegmentSpec, bool] | None:
    validate_binding(binding)
    require(root.is_absolute() and ".." not in root.parts, "unsafe_path")
    source = source_identity(binding)
    agent_rec_id = agent_recording_identity(binding["gateway"], binding["agentId"])
    directory = root / agent_rec_id
    if not directory.exists() and not directory.is_symlink():
        return None
    check_ancestors(directory)
    for path in (root, directory, directory / "pact"):
        check_path(path, directory=True)
    agent_pact = directory / "pact" / AGENT_PACT_FILENAME
    check_path(agent_pact)
    manifest = read_json(directory / "manifest.json", limit=16_384)
    validate_agent_manifest(manifest, directory, agent_rec_id, binding["gateway"], binding["agentId"])
    session_branches = manifest.get("session_branches") or {}
    explicit_branch = source in session_branches
    branch_id = session_branches.get(source, manifest["branch_id"])
    return (
        manifest["file_identity"],
        _SegmentSpec(
            path=agent_pact,
            file_identity=manifest["file_identity"],
            base_revision=0,
            revision_count=None,
            branch_id=branch_id,
        ),
        explicit_branch,
    )


def _load_layout(root: Path, binding: dict) -> tuple[str, list[_SegmentSpec]] | None:
    validate_binding(binding)
    require(root.is_absolute() and ".." not in root.parts, "unsafe_path")
    source, recording_id = source_identity(binding), recording_identity(binding)
    directory = root / recording_id
    if not directory.exists() and not directory.is_symlink():
        for parent in (root, *root.parents):
            if parent.exists() or parent.is_symlink():
                check_path(parent, directory=True, private=parent == root)
        return None
    check_ancestors(directory)
    for path in (root, directory, directory / "pact"):
        check_path(path, directory=True)
    active_path = directory / "pact/session.pact"
    check_path(active_path)
    manifest = read_json(directory / "manifest.json", limit=16_384)
    HookEvidenceRecorder._validate_manifest(manifest, directory, recording_id, source)

    segments_path = directory / SEGMENTS_FILENAME
    if not segments_path.exists() and not segments_path.is_symlink():
        return manifest["file_identity"], [
            _SegmentSpec(path=active_path, file_identity=manifest["file_identity"],
                         base_revision=0, revision_count=None, branch_id="main")
        ]

    segs = read_json(segments_path, limit=MAX_JOURNAL_BYTES)
    validate_segments_manifest(segs, directory, recording_id, source, manifest, check_files=True)
    specs = [
        _SegmentSpec(
            path=directory / "pact" / entry["filename"],
            file_identity=entry["file_identity"],
            base_revision=entry["base_revision"],
            revision_count=entry["revision_count"],
            branch_id="main",
        )
        for entry in segs["segments"]
    ]
    specs.append(
        _SegmentSpec(
            path=active_path,
            file_identity=manifest["file_identity"],
            base_revision=segs["active_base_revision"],
            revision_count=None,
            branch_id="main",
        )
    )
    return segs["root_file_identity"], specs


@contextmanager
def _open_segment(spec: _SegmentSpec):
    native = load_native()
    handle = native_call(native.open_handle, spec.path, spec.branch_id)
    try:
        info = native_call(handle.info)
        require(info.get("source_file_identity") == spec.file_identity
                and info.get("branch_id") == spec.branch_id
                and type(info.get("revision")) is int and 0 <= info["revision"] < 2**53, "binding_mismatch")
        if spec.revision_count is not None:
            require(info["revision"] == spec.revision_count, "binding_mismatch")
        yield handle, info
    finally:
        native_call(handle.close)


def _complete_entry(handle, row: dict, binding: dict, source: str, revision: int, *, branch_id: str = "main") -> dict:
    require(type(row) is dict and row.get("branch_id") == branch_id and type(row.get("revision")) is int
            and 0 < row["revision"] <= revision and type(row.get("ordinal")) is int
            and 0 <= row["ordinal"] < 16384, "corrupt_evidence")
    identifier(row.get("transaction_id"))
    record = row.get("record")
    require(type(record) is dict and record.get("kind") == KIND and record.get("schema") == KIND
            and record.get("index_keys") == [source], "corrupt_evidence")
    identifier(record.get("record_id"))
    payload = record.get("payload")
    require(type(payload) is dict, "corrupt_evidence")
    chunks, records = payload.get("chunkIds"), []
    if chunks is not None:
        require(type(chunks) is list and 0 < len(chunks) <= 64 and all(type(value) is str for value in chunks)
                and len(set(chunks)) == len(chunks) and row["ordinal"] >= len(chunks), "corrupt_evidence")
        start_ordinal = row["ordinal"] - len(chunks)
        for offset, identity in enumerate(chunks):
            identifier(identity)
            part = native_call(handle.extension, identity, at_revision=row["revision"])
            require(type(part) is dict and part.get("branch_id") == branch_id
                    and type(part.get("revision")) is int and part["revision"] == row["revision"]
                    and type(part.get("ordinal")) is int and part["ordinal"] == start_ordinal + offset
                    and part.get("transaction_id") == row["transaction_id"] and type(part.get("record")) is dict
                    and part["record"].get("record_id") == identity, "corrupt_evidence")
            records.append(part["record"])
    records.append(record)
    event = decode_records(records, binding)
    result = normalize_wire_row(row)
    if chunks is not None:
        result["hook"] = event
    return result


def _row_cursor(row: dict) -> dict:
    return {"revision": row["revision"], "ordinal": row["ordinal"], "record_id": row["record"]["record_id"]}


def _shift_row(row: dict, base_revision: int) -> dict:
    if base_revision == 0:
        return row
    shifted = deepcopy(row)
    shifted["revision"] = row["revision"] + base_revision
    return shifted


def _query_segment(handle, spec: _SegmentSpec, binding: dict, source: str,
                   *, local_cursor: dict | None, direction: str, limit: int,
                   local_snapshot: int) -> tuple[list[dict], bool, bool]:
    result = native_call(handle.extensions, kind=KIND, index_key=source, cursor=local_cursor,
                         direction=direction, limit=limit, at_revision=local_snapshot)
    require(result.get("schema") == "pact.extension.page.v1" and result.get("branch_id") == spec.branch_id
            and type(result.get("rows")) is list and len(result["rows"]) <= limit, "corrupt_evidence")
    rows, previous = [], None
    for row in result["rows"]:
        complete = _complete_entry(handle, row, binding, source, local_snapshot, branch_id=spec.branch_id)
        position = (complete["revision"], complete["ordinal"])
        require(previous is None or previous < position, "corrupt_evidence")
        previous = position
        rows.append(_shift_row(complete, spec.base_revision))
    for key in ("has_before", "has_after"):
        require(type(result.get(key)) is bool, "corrupt_evidence")
    return rows, result["has_before"], result["has_after"]


def _segment_has_hook_rows(spec: _SegmentSpec, source: str, local_snapshot: int) -> bool:
    if local_snapshot <= 0:
        return False
    with _open_segment(spec) as (handle, _):
        result = native_call(
            handle.extensions,
            kind=KIND,
            index_key=source,
            direction="after",
            limit=1,
            at_revision=local_snapshot,
        )
        require(
            result.get("schema") == "pact.extension.page.v1"
            and result.get("branch_id") == spec.branch_id
            and type(result.get("rows")) is list,
            "corrupt_evidence",
        )
        return len(result["rows"]) > 0


def _read_single_spec_history(spec: _SegmentSpec, binding: dict, source: str, query: dict, page: dict) -> dict:
    with _open_segment(spec) as (handle, info):
        identity, revision = info["source_file_identity"], info["revision"]
        cursor = None
        if query["cursor"] is not None:
            cursor, snapshot = cursor_decode(query["cursor"], source, identity)
            require(snapshot <= revision, "invalid_cursor")
            revision = snapshot
            anchor = native_call(handle.extension, cursor["record_id"], at_revision=revision)
            require(type(anchor) is dict and type(anchor.get("revision")) is int
                    and type(anchor.get("ordinal")) is int
                    and anchor["revision"] == cursor["revision"]
                    and anchor["ordinal"] == cursor["ordinal"], "invalid_cursor")
            _complete_entry(handle, anchor, binding, source, revision, branch_id=spec.branch_id)
        rows, has_before, has_after = _query_segment(
            handle, spec, binding, source,
            local_cursor=cursor, direction=query["direction"], limit=query["limit"],
            local_snapshot=revision,
        )
        # Native rows, chunks, and cursor anchors have already been strictly verified
        # against spec.branch_id (e.g. a Part C imported branch). Project the wire branch
        # token to "main" so unmodified Gateway directReader.ts accepts imported branches
        # with zero Gateway changes.
        wire_rows = rows if spec.branch_id == "main" else [{**row, "branch_id": "main"} for row in rows]
        page.update(
            nativeVersion={"fileIdentity": identity, "branchId": "main", "revision": revision},
            records=wire_rows,
            before=cursor_encode(source, identity, _row_cursor(rows[0]) if rows else None, revision),
            after=cursor_encode(source, identity, _row_cursor(rows[-1]) if rows else None, revision),
            has_before=has_before,
            has_after=has_after,
        )
        encode_response(page)
        return page


def read_history(root: Path, binding: dict, query: dict) -> dict:
    validate_binding(binding)
    fields(query, {"cursor", "direction", "limit"})
    require(type(query["direction"]) is str and query["direction"] in ("before", "after")
            and type(query["limit"]) is int and 1 <= query["limit"] <= 200)
    require(query["cursor"] is None or type(query["cursor"]) is str)
    source = source_identity(binding)
    page = {"version": 1, "binding": deepcopy(binding), "recordingId": recording_identity(binding),
            "nativeVersion": None, "records": [], "before": None, "after": None,
            "has_before": False, "has_after": False}

    agent_layout = _load_agent_layout(root, binding)
    if agent_layout is not None:
        _, agent_spec, explicit_branch = agent_layout
        legacy_dir = root / recording_identity(binding)
        has_legacy = legacy_dir.exists() or legacy_dir.is_symlink()
        if query["cursor"] is not None:
            try:
                return _read_single_spec_history(agent_spec, binding, source, query, deepcopy(page))
            except RecorderError as error:
                if error.code != "invalid_cursor" or explicit_branch or not has_legacy:
                    raise
        else:
            agent_page = _read_single_spec_history(agent_spec, binding, source, query, deepcopy(page))
            if agent_page["records"] or explicit_branch or not has_legacy:
                return agent_page

    layout = _load_layout(root, binding)
    if layout is None:
        require(query["cursor"] is None, "invalid_cursor")
        return page
    root_identity, specs = layout

    # Fast path ONLY for genuinely unrotated single-segment recordings (base_revision == 0).
    if len(specs) == 1 and specs[0].base_revision == 0 and specs[0].file_identity == root_identity:
        return _read_single_spec_history(specs[0], binding, source, query, page)

    # Multi-segment path: resolve active revision first to establish head logical revision.
    with _open_segment(specs[-1]) as (_, active_info):
        active_revision = active_info["revision"]
    resolved_specs: list[tuple[_SegmentSpec, int]] = [
        (spec, spec.revision_count if spec.revision_count is not None else active_revision)
        for spec in specs
    ]
    head_revision = specs[-1].base_revision + active_revision
    snapshot = head_revision
    cursor_seg_idx: int | None = None
    local_cursor: dict | None = None

    if query["cursor"] is not None:
        cursor, snapshot = cursor_decode(query["cursor"], source, root_identity)
        require(snapshot <= head_revision, "invalid_cursor")
        for idx, (spec, rev_count) in enumerate(resolved_specs):
            if rev_count > 0 and spec.base_revision < cursor["revision"] <= spec.base_revision + rev_count:
                cursor_seg_idx = idx
                local_rev = cursor["revision"] - spec.base_revision
                local_snap = min(rev_count, snapshot - spec.base_revision)
                require(local_rev <= local_snap, "invalid_cursor")
                with _open_segment(spec) as (handle, _):
                    anchor = native_call(handle.extension, cursor["record_id"], at_revision=local_snap)
                    require(type(anchor) is dict and type(anchor.get("revision")) is int
                            and type(anchor.get("ordinal")) is int
                            and anchor["revision"] == local_rev
                            and anchor["ordinal"] == cursor["ordinal"], "invalid_cursor")
                    _complete_entry(handle, anchor, binding, source, local_snap)
                local_cursor = {
                    "revision": local_rev,
                    "ordinal": cursor["ordinal"],
                    "record_id": cursor["record_id"],
                }
                break
        require(cursor_seg_idx is not None, "invalid_cursor")

    # Eligible segments up to snapshot (non-empty within snapshot).
    eligible: list[tuple[int, _SegmentSpec, int]] = []
    for idx, (spec, rev_count) in enumerate(resolved_specs):
        local_snap = min(rev_count, snapshot - spec.base_revision)
        if local_snap > 0:
            eligible.append((idx, spec, local_snap))

    collected: list[dict] = []
    has_before = False
    has_after = False
    direction = query["direction"]
    limit = query["limit"]

    if direction == "before":
        segments_desc = list(reversed(eligible))
        if cursor_seg_idx is not None:
            segments_desc = [item for item in segments_desc if item[0] <= cursor_seg_idx]
        first_seg_idx: int | None = None
        last_seg_idx: int | None = None
        first_has_after = False
        last_has_before = False
        empty_scanned: set[int] = set()
        remaining = limit
        for pos, (idx, spec, local_snap) in enumerate(segments_desc):
            if remaining <= 0:
                break
            cur = local_cursor if idx == cursor_seg_idx else None
            with _open_segment(spec) as (handle, _):
                seg_rows, seg_has_before, seg_has_after = _query_segment(
                    handle, spec, binding, source,
                    local_cursor=cur, direction="before", limit=remaining,
                    local_snapshot=local_snap,
                )
            if seg_rows:
                if first_seg_idx is None:
                    first_seg_idx = idx
                    first_has_after = seg_has_after
                last_seg_idx = idx
                last_has_before = seg_has_before
                collected = seg_rows + collected
                remaining -= len(seg_rows)
            elif cur is None:
                empty_scanned.add(idx)
        if collected:
            assert first_seg_idx is not None and last_seg_idx is not None
            has_before = last_has_before or any(
                item[0] < last_seg_idx
                and item[0] not in empty_scanned
                and _segment_has_hook_rows(item[1], source, item[2])
                for item in eligible
            )
            has_after = first_has_after or any(
                item[0] > first_seg_idx
                and item[0] not in empty_scanned
                and _segment_has_hook_rows(item[1], source, item[2])
                for item in eligible
            )
        elif cursor_seg_idx is not None:
            has_after = any(
                item[0] >= cursor_seg_idx
                and item[0] not in empty_scanned
                and _segment_has_hook_rows(item[1], source, item[2])
                for item in eligible
            )
    else:
        segments_asc = list(eligible)
        if cursor_seg_idx is not None:
            segments_asc = [item for item in segments_asc if item[0] >= cursor_seg_idx]
        first_seg_idx = None
        last_seg_idx = None
        first_has_before = False
        last_has_after = False
        empty_scanned = set()
        remaining = limit
        for idx, spec, local_snap in segments_asc:
            if remaining <= 0:
                break
            cur = local_cursor if idx == cursor_seg_idx else None
            with _open_segment(spec) as (handle, _):
                seg_rows, seg_has_before, seg_has_after = _query_segment(
                    handle, spec, binding, source,
                    local_cursor=cur, direction="after", limit=remaining,
                    local_snapshot=local_snap,
                )
            if seg_rows:
                if first_seg_idx is None:
                    first_seg_idx = idx
                    first_has_before = seg_has_before
                last_seg_idx = idx
                last_has_after = seg_has_after
                collected.extend(seg_rows)
                remaining -= len(seg_rows)
            elif cur is None:
                empty_scanned.add(idx)
        if collected:
            assert first_seg_idx is not None and last_seg_idx is not None
            has_before = first_has_before or any(
                item[0] < first_seg_idx
                and item[0] not in empty_scanned
                and _segment_has_hook_rows(item[1], source, item[2])
                for item in eligible
            )
            has_after = last_has_after or any(
                item[0] > last_seg_idx
                and item[0] not in empty_scanned
                and _segment_has_hook_rows(item[1], source, item[2])
                for item in eligible
            )
        elif cursor_seg_idx is not None:
            has_before = any(
                item[0] <= cursor_seg_idx
                and item[0] not in empty_scanned
                and _segment_has_hook_rows(item[1], source, item[2])
                for item in eligible
            )

    # Verify strict ascending (revision, ordinal) across segment boundaries.
    prev_pos: tuple[int, int] | None = None
    for row in collected:
        pos = (row["revision"], row["ordinal"])
        require(prev_pos is None or prev_pos < pos, "corrupt_evidence")
        prev_pos = pos

    page.update(
        nativeVersion={"fileIdentity": root_identity, "branchId": "main", "revision": snapshot},
        records=collected,
        before=cursor_encode(source, root_identity, _row_cursor(collected[0]) if collected else None, snapshot),
        after=cursor_encode(source, root_identity, _row_cursor(collected[-1]) if collected else None, snapshot),
        has_before=has_before,
        has_after=has_after,
    )
    encode_response(page)
    return page


def _verify_receipt_batch(
    handle,
    receipt: dict,
    binding: dict,
    source: str,
    revision: int,
    *,
    branch_id: str = "main",
) -> None:
    """Reconstruct and verify all rows committed in a hook, gap, or gap_refill transaction."""
    row_ids = receipt["row_ids"]
    require(len(row_ids) > 0, "receipt_mismatch")
    events: list[dict] = []
    restored_ids: list[str] = []
    pending_chunk_ids: list[str] = []
    gap_record: dict | None = None
    refill_record: dict | None = None
    for ordinal, row_id in enumerate(row_ids):
        row = native_call(handle.extension, row_id, at_revision=revision)
        require(type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
                and type(row.get("ordinal")) is int and row["ordinal"] == ordinal
                and row.get("branch_id") == branch_id
                and row.get("transaction_id") == receipt["transaction_id"]
                and type(row.get("record")) is dict and row["record"].get("record_id") == row_id,
                "receipt_mismatch")
        kind = row["record"].get("kind")
        if kind == CHUNK_KIND:
            require(gap_record is None and refill_record is None, "receipt_mismatch")
            pending_chunk_ids.append(row_id)
        elif kind == KIND:
            require(gap_record is None and refill_record is None, "receipt_mismatch")
            complete = _complete_entry(handle, row, binding, source, revision, branch_id=branch_id)
            evidence = complete["record"]["payload"]
            expected_chunks = evidence.get("chunkIds", [])
            require(pending_chunk_ids == expected_chunks, "receipt_mismatch")
            pending_chunk_ids = []
            events.append(complete.get("hook", evidence.get("event")))
            restored_ids.append(row_id)
        elif kind == GAP_KIND:
            require(
                not pending_chunk_ids
                and not events
                and gap_record is None
                and refill_record is None
                and ordinal == 0
                and len(row_ids) == 1,
                "receipt_mismatch",
            )
            gap_record = decode_gap_record(row["record"], binding)
            require(row_id == gap_record_identity(binding, gap_record["gapId"]), "receipt_mismatch")
        elif kind == GAP_REFILL_KIND:
            require(
                not pending_chunk_ids
                and gap_record is None
                and refill_record is None
                and ordinal == len(row_ids) - 1,
                "receipt_mismatch",
            )
            refill_record = decode_gap_refill_record(row["record"], binding)
            require(row_id == gap_refill_record_identity(binding, refill_record["gapId"]), "receipt_mismatch")
        else:
            require(False, "receipt_mismatch")
    require(not pending_chunk_ids, "receipt_mismatch")
    if gap_record is not None:
        require(receipt["batch_id"] == gap_batch_identity(binding, gap_record["gapId"]), "receipt_mismatch")
    elif refill_record is not None:
        require(
            restored_ids == refill_record["restoredRecordIds"]
            and len(events) == refill_record["messageCount"]
            and receipt["batch_id"] == gap_refill_batch_identity(binding, refill_record["gapId"]),
            "receipt_mismatch",
        )
    else:
        require(len(events) > 0, "receipt_mismatch")
        require(receipt["batch_id"] == multi_batch_identity(binding, events), "receipt_mismatch")


def _scan_kind_rows(
    handle,
    kind: str,
    source: str,
    local_revision: int,
    *,
    branch_id: str = "main",
) -> list[dict]:
    rows_out: list[dict] = []
    cursor = None
    while True:
        page = native_call(
            handle.extensions,
            kind=kind,
            index_key=source,
            cursor=cursor,
            direction="after",
            limit=200,
            at_revision=local_revision,
        )
        require(
            type(page) is dict
            and page.get("schema") == "pact.extension.page.v1"
            and page.get("branch_id") == branch_id
            and type(page.get("rows")) is list,
            "corrupt_evidence",
        )
        rows = page["rows"]
        if not rows:
            break
        for row in rows:
            require(
                type(row) is dict
                and row.get("branch_id") == branch_id
                and type(row.get("revision")) is int
                and 0 < row["revision"] <= local_revision
                and type(row.get("record")) is dict
                and row["record"].get("kind") == kind
                and row["record"].get("schema") == kind
                and row["record"].get("index_keys") == [source],
                "corrupt_evidence",
            )
            rows_out.append(row)
        if not page.get("has_after"):
            break
        cursor = page.get("after_cursor")
        require(cursor is not None, "corrupt_evidence")
    return rows_out


def _collect_gaps_from_specs(root_identity: str, specs: list[_SegmentSpec], binding: dict, source: str) -> tuple[int, list[dict], int, int]:
    gap_entries: list[tuple[dict, int]] = []
    seen_gaps: set[str] = set()
    refill_by_gap: dict[str, tuple[dict, int]] = {}
    head_revision = 0

    for spec in specs:
        with _open_segment(spec) as (handle, info):
            local_rev = info["revision"]
            head_revision = spec.base_revision + local_rev
            if local_rev == 0:
                continue
            for row in _scan_kind_rows(handle, GAP_KIND, source, local_rev, branch_id=spec.branch_id):
                gap = decode_gap_record(row["record"], binding)
                require(gap["gapId"] not in seen_gaps, "corrupt_evidence")
                seen_gaps.add(gap["gapId"])
                gap_entries.append((gap, spec.base_revision + row["revision"]))
            for row in _scan_kind_rows(handle, GAP_REFILL_KIND, source, local_rev, branch_id=spec.branch_id):
                refill = decode_gap_refill_record(row["record"], binding)
                require(refill["gapId"] not in refill_by_gap, "corrupt_evidence")
                refill_by_gap[refill["gapId"]] = (refill, spec.base_revision + row["revision"])

    gaps_out: list[dict] = []
    open_count = 0
    refilled_count = 0
    for gap, recorded_rev in gap_entries:
        refill_pair = refill_by_gap.get(gap["gapId"])
        if refill_pair is None:
            open_count += 1
            status = "open"
            refill_view = None
        else:
            refill_doc, refilled_rev = refill_pair
            require(refilled_rev > recorded_rev, "corrupt_evidence")
            refilled_count += 1
            status = "refilled"
            refill_view = {
                "harness": refill_doc["harness"],
                "nativeSessionId": refill_doc["nativeSessionId"],
                "messageCount": refill_doc["messageCount"],
                "skippedAlreadyRecorded": refill_doc["skippedAlreadyRecorded"],
                "restoredRecordIds": list(refill_doc["restoredRecordIds"]),
                "refilledRevision": refilled_rev,
            }
        gaps_out.append({
            **gap,
            "recordedRevision": recorded_rev,
            "status": status,
            "refill": refill_view,
        })
    return head_revision, gaps_out, open_count, refilled_count


def read_gaps(root: Path, binding: dict) -> dict:
    """Read all recorded gaps and their open/refilled status across v5 per-agent or v4 segments."""
    validate_binding(binding)
    source = source_identity(binding)
    result = {
        "version": 1,
        "binding": deepcopy(binding),
        "recordingId": recording_identity(binding),
        "nativeVersion": None,
        "gaps": [],
        "openGapCount": 0,
        "refilledGapCount": 0,
    }
    agent_layout = _load_agent_layout(root, binding)
    if agent_layout is not None:
        agent_identity, agent_spec, explicit_branch = agent_layout
        legacy_dir = root / recording_identity(binding)
        has_legacy = legacy_dir.exists() or legacy_dir.is_symlink()
        head_rev, gaps_out, open_count, refilled_count = _collect_gaps_from_specs(
            agent_identity, [agent_spec], binding, source,
        )
        has_session_rows = bool(gaps_out) or _segment_has_hook_rows(agent_spec, source, head_rev)
        if has_session_rows:
            result.update(
                nativeVersion={"fileIdentity": agent_identity, "branchId": "main", "revision": head_rev},
                gaps=gaps_out,
                openGapCount=open_count,
                refilledGapCount=refilled_count,
            )
            encode_response(result)
            return result
        if explicit_branch or not has_legacy:
            encode_response(result)
            return result

    layout = _load_layout(root, binding)
    if layout is None:
        encode_response(result)
        return result
    root_identity, specs = layout
    head_revision, gaps_out, open_count, refilled_count = _collect_gaps_from_specs(
        root_identity, specs, binding, source,
    )
    result.update(
        nativeVersion={"fileIdentity": root_identity, "branchId": "main", "revision": head_revision},
        gaps=gaps_out,
        openGapCount=open_count,
        refilledGapCount=refilled_count,
    )
    encode_response(result)
    return result


def read_status(root: Path, binding: dict) -> dict:
    validate_binding(binding)
    result = {"version": 1, "mode": "hook", "binding": deepcopy(binding), "recordingId": recording_identity(binding),
              "nativeVersion": None, "receiptEncoding": "native-u64-decimal/v1", "receipt": None}
    source = source_identity(binding)
    agent_layout = _load_agent_layout(root, binding)
    if agent_layout is not None:
        root_identity, agent_spec, explicit_branch = agent_layout
        legacy_dir = root / recording_identity(binding)
        has_legacy = legacy_dir.exists() or legacy_dir.is_symlink()
        with _open_segment(agent_spec) as (handle, info):
            head_revision = info["revision"]
            result["nativeVersion"] = {
                "fileIdentity": root_identity,
                "branchId": agent_spec.branch_id,
                "revision": head_revision,
            }
            if head_revision > 0:
                latest_rev = 0
                for scan_kind in (KIND, GAP_KIND, GAP_REFILL_KIND):
                    latest_ev = native_call(
                        handle.extensions,
                        kind=scan_kind,
                        index_key=source,
                        direction="before",
                        limit=1,
                        at_revision=head_revision,
                    )
                    require(
                        type(latest_ev) is dict and latest_ev.get("schema") == "pact.extension.page.v1"
                        and latest_ev.get("branch_id") == agent_spec.branch_id
                        and type(latest_ev.get("rows")) is list,
                        "corrupt_evidence",
                    )
                    if latest_ev["rows"]:
                        rev = latest_ev["rows"][0].get("revision")
                        require(type(rev) is int and 0 < rev <= head_revision, "corrupt_evidence")
                        if rev > latest_rev:
                            latest_rev = rev
                if latest_rev > 0:
                    return _populate_receipt_status(
                        result, handle, info, binding, latest_rev, branch_id=agent_spec.branch_id,
                    )
        if explicit_branch or not has_legacy:
            encode_response(result)
            return result
        result["nativeVersion"] = None

    layout = _load_layout(root, binding)
    if layout is None:
        return result
    root_identity, specs = layout

    with _open_segment(specs[-1]) as (active_handle, active_info):
        active_revision = active_info["revision"]
        head_revision = specs[-1].base_revision + active_revision
        result["nativeVersion"] = {"fileIdentity": root_identity, "branchId": "main", "revision": head_revision}
        if head_revision == 0:
            return result
        if active_revision > 0:
            return _populate_receipt_status(result, active_handle, active_info, binding, active_revision)

    # Active segment is fresh (revision 0 right after rotation); inspect latest sealed segment if retained.
    if len(specs) < 2:
        return result
    sealed_spec = specs[-2]
    with _open_segment(sealed_spec) as (sealed_handle, sealed_info):
        return _populate_receipt_status(result, sealed_handle, sealed_info, binding, sealed_info["revision"])


def _populate_receipt_status(
    result: dict,
    handle,
    info: dict,
    binding: dict,
    revision: int,
    *,
    branch_id: str = "main",
) -> dict:
    identity = info["source_file_identity"]
    page = native_call(handle.extensions, kind=RECEIPT_KIND, direction="before", limit=1, at_revision=revision)
    require(type(page) is dict and page.get("schema") == "pact.extension.page.v1"
            and page.get("branch_id") == branch_id and page.get("kind") == RECEIPT_KIND
            and type(page.get("rows")) is list and len(page["rows"]) == 1, "receipt_mismatch")
    row = page["rows"][0]
    require(type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
            and row.get("branch_id") == branch_id and type(row.get("ordinal")) is int, "receipt_mismatch")
    record = row.get("record")
    require(type(record) is dict and record.get("schema") == RECEIPT_KIND
            and record.get("kind") == RECEIPT_KIND, "receipt_mismatch")
    payload = record.get("payload")
    fields(payload, {"schema", "file_identity", "generation", "branch_id", "revision", "transaction_id",
                     "source", "batch_id", "request_digest", "previous_checkpoint", "checkpoint", "row_ids"})
    validate_checkpoint(payload["previous_checkpoint"])
    receipt = {"version": {key: payload[key] for key in ("file_identity", "generation", "branch_id", "revision")},
               **{key: payload[key] for key in ("transaction_id", "source", "batch_id", "request_digest",
                                                "checkpoint", "row_ids")}}
    validate_receipt(receipt)
    source = source_identity(binding)
    require(payload["schema"] == RECEIPT_KIND and receipt["version"]["file_identity"] == identity
            and receipt["version"]["revision"] == revision and receipt["version"]["branch_id"] == branch_id
            and receipt["source"] == source and row["transaction_id"] == receipt["transaction_id"]
            and row["ordinal"] == len(receipt["row_ids"]), "receipt_mismatch")
    _verify_receipt_batch(handle, receipt, binding, source, revision, branch_id=branch_id)
    result["receipt"] = wire_receipt(receipt)
    encode_response(result)
    return result
