# SPDX-License-Identifier: Apache-2.0
"""Dedicated-process hook evidence; manifest v4 with batched commits & bounded segment rotation."""

from __future__ import annotations

from collections import OrderedDict
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Any

from .claude_transcript import is_supported_harness, read_claude_finished_messages
from .gap_codec import (
    GAP_KIND,
    GAP_REFILL_KIND,
    decode_gap_record,
    encode_gap_record,
    encode_gap_refill_records,
    gap_batch_identity,
    gap_record_identity,
    gap_refill_batch_identity,
    validate_gap,
)
from .hook_codec import (CHUNK_KIND, KIND, agent_recording_identity, batch_identity, decode_records,
                         encode_batch_records, multi_batch_identity, recording_identity,
                         source_identity)
from .native import CAPABILITY, EvidenceRecorder, frozen_batch, load_native, native_call
from .pipeline import Pipeline, RECEIPT_KIND
from .pipeline_codec import _token, strip_record_timestamp, strip_record_timestamps, validate_binding
from .protocol import (MAX_FRAME_BYTES, MAX_ROWS, RecorderError, checkpoint as validate_checkpoint,
                       decode_json, encode_response, fields, identifier, require, validate_batch,
                       validate_receipt, validate_version)
from .storage import (Journal, MAX_JOURNAL_BYTES, Ownership, atomic_json, check_ancestors,
                      check_path, prepare_root, read_json, sync_directory)

DEFAULT_MAX_SEGMENT_BYTES: int | None = None  # T-1049 Part A: no 32 MiB segment rotation; single .pact per agent + off-path maintenance
DEFAULT_MAX_SEGMENTS: int | None = None  # Permanent archive by default: never auto-delete .pact segments unless explicitly configured
DEFAULT_MEMORY_OPTIONS: dict[str, int] = {
    "page_cache_bytes": 8 * 1024 * 1024,
    "component_cache_bytes": 8 * 1024 * 1024,
    "scratch_cache_bytes": 8 * 1024 * 1024,
    "io_chunk_bytes": 256 * 1024,
    "in_flight_bytes": 8 * 1024 * 1024,
}
AGENT_MANIFEST_VERSION = 5
AGENT_PACT_FILENAME = "agent.pact"
_AGENT_MANIFEST_REQUIRED = {
    "version",
    "recording_id",
    "gateway",
    "agent_id",
    "native_path",
    "file_identity",
    "branch_id",
}
_AGENT_MANIFEST_OPTIONAL = {"session_branches"}
MAX_EVICTED_IDS = 16_384  # Strictly bounds segments.json well under MAX_JOURNAL_BYTES (~2.4 MiB worst case)
MAX_EVICTED_EPOCHS = 256
MAX_EVICTED_GENERATIONS = 256
MAX_SEGMENT_INDEX_CACHE_ENTRIES = 256
_SEGMENT_SCAN_PAGE_LIMIT = 1000
SEGMENTS_FILENAME = "segments.json"
ROTATION_FILENAME = "rotation.json"
NEXT_SEGMENT_NAME = "session.next.pact"
_SEGMENT_RE = re.compile(r"segment-([0-9]{6})\.pact\Z")
_SEGMENTS_REQUIRED_FIELDS = {"version", "recording_id", "source", "root_file_identity",
                             "active_file_identity", "active_base_revision", "next_segment_index", "segments"}
_SEGMENTS_OPTIONAL_FIELDS = {"evicted_batch_ids", "evicted_record_ids", "evicted_truncated",
                             "evicted_watermarks", "evicted_epoch_floor",
                             "evicted_generations", "evicted_generations_truncated"}
_SEGMENT_REQUIRED_FIELDS = {"index", "filename", "file_identity", "base_revision", "revision_count"}
_SEGMENT_OPTIONAL_FIELDS = {"batch_revisions", "record_ids"}
_ROTATION_REQUIRED_FIELDS = {"version", "recording_id", "source", "root_file_identity",
                             "old_file_identity", "old_revision", "old_base_revision",
                             "sealed_index", "sealed_filename", "new_file_identity",
                             "new_base_revision", "prior_segments", "max_segments"}
_ROTATION_OPTIONAL_FIELDS = {"old_generation"}
_BATCH_FRAME_LIMIT = MAX_FRAME_BYTES - 512 * 1024  # Headroom for batch envelope + pending.json


def _valid_file_identity(value: Any) -> None:
    validate_version({"file_identity": value, "branch_id": "main", "generation": 0, "revision": 0})


def _is_manifest_record_id(row_id: str) -> bool:
    # Event, gap, and gap-refill manifests are "hook_<hex>", "gap_<hex>", or "gapr_<hex>"; chunk rows append "_<index>".
    for prefix in ("hook_", "gap_", "gapr_"):
        if row_id.startswith(prefix) and "_" not in row_id[len(prefix):]:
            return True
    return False


def _extract_monotonic_watermark(checkpoint: str | None) -> tuple[str, int] | None:
    """Parse a structured monotonic consumer watermark {'hotcache_epoch': str, 'seq': int}."""
    if checkpoint is None:
        return None
    try:
        parsed = json.loads(checkpoint)
    except Exception:
        return None
    if type(parsed) is not dict:
        return None
    epoch = parsed.get("hotcache_epoch")
    seq = parsed.get("seq")
    if type(epoch) is str and 0 < len(epoch) <= 128 and type(seq) is int and seq > 0:
        return epoch, seq
    return None


def _scan_segment_index(
    path: Path,
    expected_file_identity: str,
    expected_source: str,
    expected_revision: int,
    *,
    include_generations: bool = False,
) -> tuple[dict[str, int], list[str], dict[str, int], set[str]]:
    """Scan RECEIPT_KIND rows of a segment read-only once to build in-memory & eviction metadata.

    Runs the entire read-only scan inside a single native stdout-isolation guard and skips
    per-row `handle.extension()` generation lookups unless the caller is actively evicting
    the segment (`include_generations=True`).
    """
    native = load_native()

    def _scan() -> tuple[dict[str, int], list[str], dict[str, int], set[str]]:
        handle = native.open_handle(path, "main")
        try:
            info = handle.info()
            require(info.get("source_file_identity") == expected_file_identity
                    and info.get("branch_id") == "main"
                    and info.get("revision") == expected_revision, "binding_mismatch")
            batch_revisions: dict[str, int] = {}
            record_ids: list[str] = []
            seen_records: set[str] = set()
            watermarks: dict[str, int] = {}
            generations: set[str] = set()
            cursor = None
            while True:
                page = handle.extensions(kind=RECEIPT_KIND, cursor=cursor,
                                         direction="after", limit=_SEGMENT_SCAN_PAGE_LIMIT,
                                         at_revision=expected_revision)
                require(type(page) is dict and page.get("schema") == "pact.extension.page.v1"
                        and type(page.get("rows")) is list, "receipt_mismatch")
                rows = page["rows"]
                if not rows:
                    break
                for row in rows:
                    payload = row.get("record", {}).get("payload", {})
                    if payload.get("source") != expected_source:
                        continue
                    bid = payload.get("batch_id")
                    rev = payload.get("revision")
                    rids = payload.get("row_ids")
                    identifier(bid)
                    require(type(rev) is int and 0 < rev <= expected_revision, "receipt_mismatch")
                    require(type(rids) is list and len(rids) > 0, "receipt_mismatch")
                    batch_revisions[bid] = rev
                    wm = _extract_monotonic_watermark(payload.get("checkpoint"))
                    if wm is not None:
                        ep, seq = wm
                        if seq > watermarks.get(ep, 0):
                            watermarks[ep] = seq
                    first_manifest = None
                    for rid in rids:
                        identifier(rid)
                        if _is_manifest_record_id(rid):
                            if first_manifest is None:
                                first_manifest = rid
                            if rid not in seen_records:
                                seen_records.add(rid)
                                record_ids.append(rid)
                    if include_generations and first_manifest is not None:
                        ext = handle.extension(first_manifest, at_revision=rev)
                        gen = ext.get("record", {}).get("payload", {}).get("generation") if type(ext) is dict else None
                        if type(gen) is str and gen:
                            generations.add(gen)
                if not page.get("has_after"):
                    break
                cursor = page.get("after_cursor")
                require(cursor is not None, "receipt_mismatch")
            return batch_revisions, record_ids, watermarks, generations
        finally:
            handle.close()

    return native_call(_scan)


def _check_fields_with_optional(value: Any, required: set[str], optional: set[str]) -> None:
    require(type(value) is dict, "corrupt_state")
    keys = set(value.keys())
    require(required.issubset(keys) and keys.issubset(required | optional), "corrupt_state")


def validate_segment_entry(entry: Any, *, directory: Path | None = None) -> dict:
    _check_fields_with_optional(entry, _SEGMENT_REQUIRED_FIELDS, _SEGMENT_OPTIONAL_FIELDS)
    require(type(entry["index"]) is int and entry["index"] >= 1, "corrupt_state")
    expected_name = f"segment-{entry['index']:06d}.pact"
    require(entry["filename"] == expected_name, "corrupt_state")
    _valid_file_identity(entry["file_identity"])
    require(type(entry["base_revision"]) is int and 0 <= entry["base_revision"] < 2**53, "corrupt_state")
    require(type(entry["revision_count"]) is int and 0 < entry["revision_count"] < 2**53, "corrupt_state")
    if "batch_revisions" in entry:
        br = entry["batch_revisions"]
        require(type(br) is dict, "corrupt_state")
        for bid, rev in br.items():
            identifier(bid)
            require(type(rev) is int and 0 < rev <= entry["revision_count"], "corrupt_state")
    if "record_ids" in entry:
        rids = entry["record_ids"]
        require(type(rids) is list, "corrupt_state")
        for rid in rids:
            identifier(rid)
    if directory is not None:
        check_path(directory / "pact" / expected_name)
    return entry


def validate_segments_manifest(
    value: Any,
    directory: Path,
    recording_id: str,
    source: str,
    active_manifest: dict,
    *,
    check_files: bool = True,
) -> dict:
    _check_fields_with_optional(value, _SEGMENTS_REQUIRED_FIELDS, _SEGMENTS_OPTIONAL_FIELDS)
    require(type(value["version"]) is int and value["version"] == 1, "corrupt_state")
    require(value["recording_id"] == recording_id and value["source"] == source, "binding_mismatch")
    _valid_file_identity(value["root_file_identity"])
    _valid_file_identity(value["active_file_identity"])
    require(value["active_file_identity"] == active_manifest["file_identity"], "binding_mismatch")
    require(type(value["active_base_revision"]) is int and 0 <= value["active_base_revision"] < 2**53,
            "corrupt_state")
    require(type(value["next_segment_index"]) is int and value["next_segment_index"] >= 1, "corrupt_state")
    for list_key in ("evicted_batch_ids", "evicted_record_ids"):
        if list_key in value:
            items = value[list_key]
            require(type(items) is list and len(items) <= MAX_EVICTED_IDS, "corrupt_state")
            for item in items:
                identifier(item)
    if "evicted_truncated" in value:
        require(type(value["evicted_truncated"]) is bool, "corrupt_state")
    if "evicted_watermarks" in value:
        wm = value["evicted_watermarks"]
        require(type(wm) is dict and len(wm) <= MAX_EVICTED_EPOCHS, "corrupt_state")
        for ep, seq in wm.items():
            require(type(ep) is str and 0 < len(ep) <= 128 and type(seq) is int and seq > 0, "corrupt_state")
    if "evicted_epoch_floor" in value and value["evicted_epoch_floor"] is not None:
        floor = value["evicted_epoch_floor"]
        require(type(floor) is str and 0 < len(floor) <= 128, "corrupt_state")
    if "evicted_generations" in value:
        gens = value["evicted_generations"]
        require(type(gens) is list and len(gens) <= MAX_EVICTED_GENERATIONS, "corrupt_state")
        for g in gens:
            _token(g)
    if "evicted_generations_truncated" in value:
        require(type(value["evicted_generations_truncated"]) is bool, "corrupt_state")
    segments = value["segments"]
    require(type(segments) is list, "corrupt_state")
    prev_index = 0
    prev_end: int | None = None
    for entry in segments:
        validate_segment_entry(entry, directory=directory if check_files else None)
        require(entry["index"] > prev_index and entry["index"] < value["next_segment_index"], "corrupt_state")
        if prev_end is not None:
            require(entry["base_revision"] == prev_end, "corrupt_state")
        prev_index = entry["index"]
        prev_end = entry["base_revision"] + entry["revision_count"]
    if segments:
        require(prev_end == value["active_base_revision"], "corrupt_state")
    else:
        require(value["active_base_revision"] >= 0, "corrupt_state")
    return value


def _cleanup_orphan_segments(pact_dir: Path, keep_filenames: set[str]) -> None:
    removed = False
    for child in pact_dir.iterdir():
        if _SEGMENT_RE.fullmatch(child.name) and child.name not in keep_filenames:
            try:
                check_path(child)
                child.unlink()
                removed = True
            except FileNotFoundError:
                pass
    if removed:
        sync_directory(pact_dir)


def _append_bounded_ids(existing: list[str], additions: list[str], *, cap: int | None = None) -> tuple[list[str], bool]:
    limit = MAX_EVICTED_IDS if cap is None else cap
    seen = set(existing)
    combined = list(existing)
    for item in additions:
        if item not in seen:
            seen.add(item)
            combined.append(item)
    if len(combined) > limit:
        return combined[-limit:], True
    return combined, False


def _strip_segment_metadata(entry: dict) -> dict:
    """Keep segments.json/rotation.json strictly O(max_segments) with zero per-segment ID bloat."""
    return {
        "index": entry["index"],
        "filename": entry["filename"],
        "file_identity": entry["file_identity"],
        "base_revision": entry["base_revision"],
        "revision_count": entry["revision_count"],
    }


def _apply_rotation_files(directory: Path, rot: dict) -> None:
    """Idempotently finish file renames + bounded manifest/segments commits from rotation.json."""
    pact_dir = directory / "pact"
    session_path = pact_dir / "session.pact"
    next_path = pact_dir / NEXT_SEGMENT_NAME
    sealed_path = pact_dir / rot["sealed_filename"]
    if next_path.exists() or next_path.is_symlink():
        check_path(next_path)
        if not sealed_path.exists() and not sealed_path.is_symlink():
            check_path(session_path)
            os.replace(session_path, sealed_path)
            sync_directory(pact_dir)
        os.replace(next_path, session_path)
        sync_directory(pact_dir)
    check_path(session_path)

    segments_path = directory / SEGMENTS_FILENAME
    already_committed_segments = False
    prior_evicted_batches: list[str] = []
    prior_evicted_records: list[str] = []
    prior_evicted_truncated = False
    prior_evicted_watermarks: dict[str, int] = {}
    prior_evicted_epoch_floor: str | None = None
    prior_evicted_generations: list[str] = []
    prior_evicted_generations_truncated = False

    if segments_path.exists() and not segments_path.is_symlink():
        existing_segs = read_json(segments_path, limit=MAX_JOURNAL_BYTES)
        if (
            type(existing_segs) is dict
            and existing_segs.get("next_segment_index") == rot["sealed_index"] + 1
            and existing_segs.get("active_file_identity") == rot["new_file_identity"]
        ):
            already_committed_segments = True
            kept_segments = [_strip_segment_metadata(seg) for seg in existing_segs.get("segments", [])]
        else:
            prior_evicted_batches = list(existing_segs.get("evicted_batch_ids", []))
            prior_evicted_records = list(existing_segs.get("evicted_record_ids", []))
            prior_evicted_truncated = bool(existing_segs.get("evicted_truncated", False))
            prior_evicted_watermarks = dict(existing_segs.get("evicted_watermarks", {}))
            prior_evicted_epoch_floor = existing_segs.get("evicted_epoch_floor")
            prior_evicted_generations = list(existing_segs.get("evicted_generations", []))
            prior_evicted_generations_truncated = bool(existing_segs.get("evicted_generations_truncated", False))

    if not already_committed_segments:
        check_path(sealed_path)
        sealed_entry = {
            "index": rot["sealed_index"],
            "filename": rot["sealed_filename"],
            "file_identity": rot["old_file_identity"],
            "base_revision": rot["old_base_revision"],
            "revision_count": rot["old_revision"],
        }
        all_segments = [*[_strip_segment_metadata(s) for s in rot["prior_segments"]], sealed_entry]
        max_segments_cfg = rot["max_segments"]
        if max_segments_cfg is None:
            kept_segments = all_segments
            evicted_segments = []
        else:
            max_sealed = max(0, max_segments_cfg - 1)
            kept_segments = all_segments[-max_sealed:] if max_sealed > 0 else []
            evicted_segments = all_segments[:len(all_segments) - len(kept_segments)]

        evicted_batches = prior_evicted_batches
        evicted_records = prior_evicted_records
        evicted_truncated = prior_evicted_truncated
        evicted_watermarks = dict(prior_evicted_watermarks)
        evicted_epoch_floor = prior_evicted_epoch_floor
        evicted_generations = prior_evicted_generations
        evicted_generations_truncated = prior_evicted_generations_truncated

        for seg in evicted_segments:
            seg_file = pact_dir / seg["filename"]
            if seg_file.exists():
                br, rids, wms, gens = _scan_segment_index(
                    seg_file, seg["file_identity"], rot["source"], seg["revision_count"],
                    include_generations=True,
                )
                evicted_batches, trunc_b = _append_bounded_ids(evicted_batches, list(br.keys()))
                evicted_records, trunc_r = _append_bounded_ids(evicted_records, rids)
                evicted_truncated = evicted_truncated or trunc_b or trunc_r
                for ep, seq in wms.items():
                    if seq > evicted_watermarks.get(ep, 0):
                        evicted_watermarks[ep] = seq
                if len(evicted_watermarks) > MAX_EVICTED_EPOCHS:
                    ordered = sorted(evicted_watermarks.keys())
                    dropped = ordered[:-MAX_EVICTED_EPOCHS]
                    keep_keys = ordered[-MAX_EVICTED_EPOCHS:]
                    max_dropped = dropped[-1]
                    if evicted_epoch_floor is None or max_dropped > evicted_epoch_floor:
                        evicted_epoch_floor = max_dropped
                    evicted_watermarks = {k: evicted_watermarks[k] for k in keep_keys}
                    evicted_truncated = True
                if not gens and type(rot.get("old_generation")) is str:
                    gens = {rot["old_generation"]}
                evicted_generations, trunc_g = _append_bounded_ids(
                    evicted_generations, sorted(gens), cap=MAX_EVICTED_GENERATIONS,
                )
                evicted_generations_truncated = evicted_generations_truncated or trunc_g

        segments_doc = {
            "version": 1,
            "recording_id": rot["recording_id"],
            "source": rot["source"],
            "root_file_identity": rot["root_file_identity"],
            "active_file_identity": rot["new_file_identity"],
            "active_base_revision": rot["new_base_revision"],
            "next_segment_index": rot["sealed_index"] + 1,
            "segments": kept_segments,
            "evicted_batch_ids": evicted_batches,
            "evicted_record_ids": evicted_records,
            "evicted_truncated": evicted_truncated,
            "evicted_watermarks": evicted_watermarks,
            "evicted_epoch_floor": evicted_epoch_floor,
            "evicted_generations": evicted_generations,
            "evicted_generations_truncated": evicted_generations_truncated,
        }
        atomic_json(segments_path, segments_doc)

    new_manifest = {
        "version": HookEvidenceRecorder.manifest_version,
        "recording_id": rot["recording_id"],
        "source": rot["source"],
        "native_path": str(session_path),
        "file_identity": rot["new_file_identity"],
        "branch_id": "main",
    }
    atomic_json(directory / "manifest.json", new_manifest)
    rotation_path = directory / ROTATION_FILENAME
    if rotation_path.exists():
        rotation_path.unlink()
        sync_directory(directory)
    _cleanup_orphan_segments(pact_dir, {seg["filename"] for seg in kept_segments})


def _recover_interrupted_rotation(directory: Path, recording_id: str, source: str) -> None:
    """Finish any crash-interrupted rotation before HookEvidenceRecorder opens."""
    if not directory.exists() or directory.is_symlink():
        return
    rotation_path = directory / ROTATION_FILENAME
    next_path = directory / "pact" / NEXT_SEGMENT_NAME
    has_rotation = rotation_path.exists() or rotation_path.is_symlink()
    has_next = next_path.exists() or next_path.is_symlink()
    if not has_rotation and not has_next:
        return
    check_ancestors(directory)
    check_path(directory, directory=True)
    check_path(directory / "pact", directory=True)
    ownership = Ownership(directory)
    try:
        if has_rotation:
            rot = read_json(rotation_path, limit=MAX_JOURNAL_BYTES)
            _check_fields_with_optional(rot, _ROTATION_REQUIRED_FIELDS, _ROTATION_OPTIONAL_FIELDS)
            require(type(rot["version"]) is int and rot["version"] == 1
                    and rot["recording_id"] == recording_id and rot["source"] == source, "corrupt_state")
            _valid_file_identity(rot["root_file_identity"])
            _valid_file_identity(rot["old_file_identity"])
            _valid_file_identity(rot["new_file_identity"])
            require(type(rot["old_revision"]) is int and rot["old_revision"] > 0
                    and type(rot["old_base_revision"]) is int and rot["old_base_revision"] >= 0
                    and type(rot["sealed_index"]) is int and rot["sealed_index"] >= 1
                    and rot["sealed_filename"] == f"segment-{rot['sealed_index']:06d}.pact"
                    and type(rot["new_base_revision"]) is int
                    and rot["new_base_revision"] == rot["old_base_revision"] + rot["old_revision"]
                    and (rot["max_segments"] is None or (type(rot["max_segments"]) is int and rot["max_segments"] >= 1))
                    and type(rot["prior_segments"]) is list, "corrupt_state")
            for seg in rot["prior_segments"]:
                validate_segment_entry(seg, directory=None)
            _apply_rotation_files(directory, rot)
        elif has_next:
            check_path(next_path)
            next_path.unlink()
            sync_directory(directory / "pact")
    finally:
        ownership.close()


class HookEvidenceRecorder(EvidenceRecorder):
    manifest_version = 4
    automatic_maintenance = False


class HookRecorder(Pipeline):
    """Hook evidence writer with multi-event batches, optional checkpoints, and bounded rotation."""

    def __init__(
        self,
        recorder: HookEvidenceRecorder,
        binding: dict,
        generation: str,
        *,
        max_segment_bytes: int | None = DEFAULT_MAX_SEGMENT_BYTES,
        max_segments: int | None = DEFAULT_MAX_SEGMENTS,
        segment_index_cache: OrderedDict[tuple[str, str, str, int], tuple[dict[str, int], list[str]]] | None = None,
    ):
        require(max_segment_bytes is None or (type(max_segment_bytes) is int and max_segment_bytes >= 1024))
        require(max_segments is None or (type(max_segments) is int and max_segments >= 1))
        self.recorder = recorder
        self.binding = binding
        self.generation = generation
        self.max_segment_bytes = max_segment_bytes
        self.max_segments = max_segments
        self._segment_index_cache = segment_index_cache
        self._indexed_segment_keys: set[tuple[str, str, str, int]] = set()
        self._sealed_batches: dict[str, tuple[dict, int]] = {}
        self._sealed_records: set[str] = set()
        self._evicted_batches: set[str] = set()
        self._evicted_records: set[str] = set()
        self._evicted_truncated: bool = False
        self._evicted_watermarks: dict[str, int] = {}
        self._evicted_epoch_floor: str | None = None
        self._evicted_generations: set[str] = set()
        self._evicted_generations_truncated: bool = False
        self._refresh_segment_index()

    @classmethod
    def open(
        cls,
        root: Path,
        binding: dict,
        generation: str,
        *,
        create: bool,
        max_segment_bytes: int | None = DEFAULT_MAX_SEGMENT_BYTES,
        max_segments: int | None = DEFAULT_MAX_SEGMENTS,
        segment_index_cache: OrderedDict[tuple[str, str, str, int], tuple[dict[str, int], list[str]]] | None = None,
    ):
        validate_binding(binding)
        _token(generation)
        require(type(create) is bool)
        require(max_segment_bytes is None or (type(max_segment_bytes) is int and max_segment_bytes >= 1024))
        require(max_segments is None or (type(max_segments) is int and max_segments >= 1))
        binding = decode_json(encode_response(binding))
        rec_id = recording_identity(binding)
        src_id = source_identity(binding)
        if not create:
            _recover_interrupted_rotation(Path(root) / rec_id, rec_id, src_id)
        recorder = HookEvidenceRecorder.open(root, rec_id, src_id, create=create)
        return cls(
            recorder,
            binding,
            generation,
            max_segment_bytes=max_segment_bytes,
            max_segments=max_segments,
            segment_index_cache=segment_index_cache,
        )

    def _indexed_receipt(
        self,
        handle,
        revision: int,
        *,
        expected_file_identity: str | None = None,
    ) -> tuple[dict, dict]:
        """Verify indexed receipt while permitting consumer checkpoints (str | None)."""
        page = native_call(handle.extensions, kind=RECEIPT_KIND, direction="before", limit=1,
                           at_revision=revision)
        require(type(page) is dict and page.get("schema") == "pact.extension.page.v1"
                and page.get("branch_id") == "main" and page.get("kind") == RECEIPT_KIND
                and type(page.get("rows")) is list and len(page["rows"]) == 1, "receipt_mismatch")
        row = page["rows"][0]
        require(type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
                and row.get("branch_id") == "main" and type(row.get("ordinal")) is int,
                "receipt_mismatch")
        record = row.get("record")
        require(type(record) is dict and record.get("schema") == RECEIPT_KIND
                and record.get("kind") == RECEIPT_KIND, "receipt_mismatch")
        payload = record.get("payload")
        fields(payload, {"schema", "file_identity", "generation", "branch_id", "revision", "transaction_id",
                         "source", "batch_id", "request_digest", "previous_checkpoint", "checkpoint", "row_ids"})
        require(payload["schema"] == RECEIPT_KIND, "receipt_mismatch")
        validate_checkpoint(payload["previous_checkpoint"])
        receipt = {"version": {key: payload[key] for key in ("file_identity", "generation", "branch_id", "revision")},
                   **{key: payload[key] for key in ("transaction_id", "source", "batch_id", "request_digest",
                                                    "checkpoint", "row_ids")}}
        validate_receipt(receipt)
        require(receipt["version"]["revision"] == revision and row.get("transaction_id") == receipt["transaction_id"]
                and row["ordinal"] == len(receipt["row_ids"]), "receipt_mismatch")
        if expected_file_identity is None:
            self.recorder._receipt(receipt)
        else:
            require(receipt["version"]["file_identity"] == expected_file_identity
                    and receipt["version"]["branch_id"] == "main"
                    and receipt["source"] == self.recorder.source, "native_binding_mismatch")
        return receipt, payload

    def _load_segments_state(self) -> tuple[str, int, int, list[dict], dict[str, Any]]:
        directory = self.recorder.directory
        segments_path = directory / SEGMENTS_FILENAME
        if not segments_path.exists() and not segments_path.is_symlink():
            return self.recorder.binding["file_identity"], 0, 1, [], {}
        segs = read_json(segments_path, limit=MAX_JOURNAL_BYTES)
        validate_segments_manifest(segs, directory, directory.name, self.recorder.source, self.recorder.binding)
        return (
            segs["root_file_identity"],
            segs["active_base_revision"],
            segs["next_segment_index"],
            list(segs["segments"]),
            segs,
        )

    def _refresh_segment_index(self) -> None:
        self._evicted_batches.clear()
        self._evicted_records.clear()
        self._evicted_truncated = False
        self._evicted_watermarks.clear()
        self._evicted_epoch_floor = None
        self._evicted_generations.clear()
        self._evicted_generations_truncated = False
        directory = self.recorder.directory
        segments_path = directory / SEGMENTS_FILENAME
        if not segments_path.exists() and not segments_path.is_symlink():
            self._sealed_batches.clear()
            self._sealed_records.clear()
            self._indexed_segment_keys.clear()
            return
        _, _, _, segments, segs = self._load_segments_state()
        self._evicted_batches.update(segs.get("evicted_batch_ids", []))
        self._evicted_records.update(segs.get("evicted_record_ids", []))
        self._evicted_truncated = bool(segs.get("evicted_truncated", False))
        self._evicted_watermarks.update(segs.get("evicted_watermarks", {}))
        self._evicted_epoch_floor = segs.get("evicted_epoch_floor")
        self._evicted_generations.update(segs.get("evicted_generations", []))
        self._evicted_generations_truncated = bool(segs.get("evicted_generations_truncated", False))

        rec_id = directory.name
        desired_entries = [
            ((rec_id, seg["filename"], seg["file_identity"], seg["revision_count"]), seg)
            for seg in segments
        ]
        desired_keys = {key for key, _ in desired_entries}
        # Sealed segments are immutable once finalized: if every previously indexed segment is
        # still retained (ordinary append-only rotation), scan only newly sealed segments.
        if not self._indexed_segment_keys.issubset(desired_keys):
            self._sealed_batches.clear()
            self._sealed_records.clear()
            self._indexed_segment_keys.clear()

        for key, seg in desired_entries:
            if key in self._indexed_segment_keys:
                continue
            cached = self._segment_index_cache.get(key) if self._segment_index_cache is not None else None
            if cached is not None:
                if self._segment_index_cache is not None:
                    self._segment_index_cache.move_to_end(key)
                br, rids = cached
            else:
                br, rids, _, _ = _scan_segment_index(
                    directory / "pact" / seg["filename"],
                    seg["file_identity"],
                    self.recorder.source,
                    seg["revision_count"],
                    include_generations=False,
                )
                if self._segment_index_cache is not None:
                    self._segment_index_cache[key] = (br, rids)
                    self._segment_index_cache.move_to_end(key)
                    while len(self._segment_index_cache) > MAX_SEGMENT_INDEX_CACHE_ENTRIES:
                        self._segment_index_cache.popitem(last=False)
            for bid, rev in br.items():
                self._sealed_batches[bid] = (seg, rev)
            self._sealed_records.update(rids)
            self._indexed_segment_keys.add(key)

    def _prove_sealed_batch(
        self,
        seg: dict,
        local_rev: int,
        batch_id: str,
        expected_records: list[dict],
        checkpoint: str | None,
    ) -> dict:
        """Prove exact payload, checkpoint, and predecessor against a retained sealed segment."""
        seg_path = self.recorder.directory / "pact" / seg["filename"]
        check_path(seg_path)
        native = load_native()
        handle = native_call(native.open_handle, seg_path, "main")
        try:
            info = native_call(handle.info)
            require(info.get("source_file_identity") == seg["file_identity"]
                    and info.get("branch_id") == "main"
                    and info.get("revision") == seg["revision_count"]
                    and 0 < local_rev <= info["revision"], "receipt_mismatch")
            indexed, payload = self._indexed_receipt(
                handle, local_rev, expected_file_identity=seg["file_identity"],
            )
            require(indexed["batch_id"] == batch_id, "receipt_mismatch")
            if local_rev > 1:
                predecessor, _ = self._indexed_receipt(
                    handle, local_rev - 1, expected_file_identity=seg["file_identity"],
                )
                require(payload["previous_checkpoint"] == predecessor["checkpoint"], "receipt_mismatch")
            else:
                require(payload["previous_checkpoint"] is None, "receipt_mismatch")
            records = []
            for ordinal, row_id in enumerate(indexed["row_ids"]):
                row = native_call(handle.extension, row_id, at_revision=local_rev)
                require(type(row) is dict and type(row.get("revision")) is int and row["revision"] == local_rev
                        and type(row.get("ordinal")) is int and row["ordinal"] == ordinal
                        and row.get("branch_id") == indexed["version"]["branch_id"]
                        and row.get("transaction_id") == indexed["transaction_id"]
                        and type(row.get("record")) is dict and row["record"].get("record_id") == row_id,
                        "receipt_mismatch")
                records.append(row["record"])
            require(encode_response(strip_record_timestamps(records)) == encode_response(expected_records),
                    "idempotency_conflict")
            require(indexed["checkpoint"] == checkpoint, "idempotency_conflict")
            return {"status": "already_committed", "receipt": indexed}
        finally:
            native_call(handle.close)

    def _maybe_rotate(self, state: dict) -> bool:
        if self.max_segment_bytes is None:
            return False
        old_revision = state["version"]["revision"]
        if old_revision <= 0:
            return False
        if self.recorder.journal is not None and self.recorder.journal.read() is not None:
            return False
        size = check_path(self.recorder.path).st_size
        if size < self.max_segment_bytes:
            return False

        directory = self.recorder.directory
        pact_dir = directory / "pact"
        next_path = pact_dir / NEXT_SEGMENT_NAME
        root_identity, old_base_rev, next_index, prior_segments, _ = self._load_segments_state()
        sealed_filename = f"segment-{next_index:06d}.pact"

        if next_path.exists() or next_path.is_symlink():
            check_path(next_path)
            next_path.unlink()
            sync_directory(pact_dir)

        native = load_native()
        new_writer = native_call(native.open_append_writer, next_path, branch_id="main", derived_depth=True)
        try:
            require(callable(getattr(new_writer, "set_automatic_maintenance", None)), "native_unavailable")
            native_call(new_writer.set_automatic_maintenance, False)
            os.chmod(next_path, 0o600)
            sync_directory(pact_dir)
            new_version = native_call(new_writer.version)
            validate_version(new_version)
            require(new_version["branch_id"] == "main" and new_version["revision"] == 0,
                    "native_binding_mismatch")
            new_file_identity = new_version["file_identity"]
        finally:
            native_call(new_writer.close)

        rot = {
            "version": 1,
            "recording_id": directory.name,
            "source": self.recorder.source,
            "root_file_identity": root_identity,
            "old_file_identity": self.recorder.binding["file_identity"],
            "old_revision": old_revision,
            "old_base_revision": old_base_rev,
            "old_generation": self.generation,
            "sealed_index": next_index,
            "sealed_filename": sealed_filename,
            "new_file_identity": new_file_identity,
            "new_base_revision": old_base_rev + old_revision,
            "prior_segments": [_strip_segment_metadata(s) for s in prior_segments],
            "max_segments": self.max_segments,
        }
        atomic_json(directory / ROTATION_FILENAME, rot)

        # Keep ownership lock held across writer swap so no competing writer can enter.
        old_writer, self.recorder.writer = self.recorder.writer, None
        native_call(old_writer.close)

        _apply_rotation_files(directory, rot)

        reopened = native_call(native.open_append_writer, self.recorder.path, branch_id="main", derived_depth=True)
        try:
            require(callable(getattr(reopened, "set_automatic_maintenance", None)), "native_unavailable")
            native_call(reopened.set_automatic_maintenance, False)
            require(str(reopened.path) == str(self.recorder.path), "native_binding_mismatch")
            reopened_version = native_call(reopened.version)
            validate_version(reopened_version)
            require(reopened_version["file_identity"] == new_file_identity
                    and reopened_version["branch_id"] == "main"
                    and reopened_version["revision"] == 0, "native_binding_mismatch")
        except Exception:
            try:
                native_call(reopened.close)
            except Exception:
                pass
            raise

        info = check_path(self.recorder.path)
        new_manifest = read_json(directory / "manifest.json", limit=16_384)
        self.recorder._validate_manifest(new_manifest, directory, directory.name, self.recorder.source)
        self.recorder.writer = reopened
        self.recorder.binding = new_manifest
        self.recorder.journal = Journal(directory, new_manifest)
        self.recorder.file_stat = (info.st_dev, info.st_ino)
        self.recorder.status()
        self._refresh_segment_index()
        return True

    def _split_batches(self, events: list[dict]) -> list[tuple[list[dict], list[dict]]]:
        """Split oversized batches cleanly so every native transaction fits MAX_ROWS and frame cap."""
        normalized, all_records = encode_batch_records(self.binding, events, self.generation)
        if len(all_records) <= MAX_ROWS:
            try:
                encode_response(all_records, limit=_BATCH_FRAME_LIMIT)
                return [(normalized, all_records)]
            except RecorderError:
                if len(normalized) == 1:
                    # Single event still validated against full MAX_FRAME_BYTES below.
                    return [(normalized, all_records)]
        chunks: list[tuple[list[dict], list[dict]]] = []
        cur_events: list[dict] = []
        cur_records: list[dict] = []
        cur_bytes = 2
        for ev in normalized:
            ev_events, ev_records = encode_batch_records(self.binding, [ev], self.generation)
            ev_bytes = len(encode_response(ev_records))
            if cur_events and (len(cur_records) + len(ev_records) > MAX_ROWS
                               or cur_bytes + ev_bytes > _BATCH_FRAME_LIMIT):
                chunks.append((cur_events, cur_records))
                cur_events, cur_records, cur_bytes = [], [], 2
            cur_events.extend(ev_events)
            cur_records.extend(ev_records)
            cur_bytes += ev_bytes + 1
        if cur_events:
            chunks.append((cur_events, cur_records))
        return chunks

    def _retry_batch_proof(self, receipt: dict, expected_records: list[dict]) -> tuple[list[dict], str | None]:
        """Prove committed content and capture original previous_checkpoint for exact retry."""
        self.recorder._receipt(receipt)
        revision = receipt["version"]["revision"]
        require(revision > 0, "receipt_mismatch")
        native = load_native()
        handle = native_call(native.open_handle, self.recorder.path, "main")
        try:
            info = native_call(handle.info)
            require(info.get("source_file_identity") == receipt["version"]["file_identity"]
                    and info.get("branch_id") == "main" and type(info.get("revision")) is int
                    and info["revision"] >= revision, "receipt_mismatch")
            indexed, payload = self._indexed_receipt(handle, revision)
            require(encode_response(indexed) == encode_response(receipt), "receipt_mismatch")
            if revision > 1:
                predecessor, _ = self._indexed_receipt(handle, revision - 1)
                require(payload["previous_checkpoint"] == predecessor["checkpoint"], "receipt_mismatch")
            else:
                require(payload["previous_checkpoint"] is None, "receipt_mismatch")
            records = []
            for ordinal, row_id in enumerate(receipt["row_ids"]):
                row = native_call(handle.extension, row_id, at_revision=revision)
                require(type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
                        and type(row.get("ordinal")) is int and row["ordinal"] == ordinal
                        and row.get("branch_id") == receipt["version"]["branch_id"]
                        and row.get("transaction_id") == receipt["transaction_id"]
                        and type(row.get("record")) is dict and row["record"].get("record_id") == row_id,
                        "receipt_mismatch")
                records.append(row["record"])
            canonical = strip_record_timestamps(records)
            require(encode_response(canonical) == encode_response(expected_records),
                    "idempotency_conflict")
            return canonical, payload["previous_checkpoint"]
        finally:
            native_call(handle.close)

    def _assert_provably_new_after_rollover(self, admission_checkpoint: str | None) -> None:
        """Fail-closed admission rule once bounded evicted tombstones have rolled over.

        When self._evicted_truncated is True, an identity missing from active, retained sealed,
        and remembered tombstones cannot be distinguished from a forgotten evicted identity
        unless it carries either:
          1. A structured monotonic watermark {'hotcache_epoch': E, 'seq': S} with S strictly
             greater than the highest evicted seq for E (or a brand-new epoch E), OR
          2. A fresh writer generation not present in self._evicted_generations (when generation
             tracking has not truncated).
        """
        if not self._evicted_truncated:
            return
        watermark = _extract_monotonic_watermark(admission_checkpoint)
        if watermark is not None:
            epoch, seq = watermark
            if self._evicted_epoch_floor is not None and epoch <= self._evicted_epoch_floor:
                raise RecorderError(
                    "proof_horizon_exceeded",
                    "Batch epoch falls at or below the evicted epoch floor.",
                )
            evicted_floor = self._evicted_watermarks.get(epoch)
            if evicted_floor is None or seq > evicted_floor:
                return
            raise RecorderError(
                "proof_horizon_exceeded",
                "Batch watermark falls at or below the evicted proof horizon.",
            )
        if not self._evicted_generations_truncated and self.generation not in self._evicted_generations:
            return
        raise RecorderError(
            "proof_horizon_exceeded",
            "Evicted tombstone horizon rolled over; unverifiable replay refused without newer watermark or generation.",
        )

    def _commit_records_batch(
        self,
        batch_id: str,
        records: list[dict],
        checkpoint: str | None,
        *,
        admission_checkpoint: str | None = None,
    ) -> dict:
        state = self.recorder.status()
        manifest_ids = [
            row["record_id"]
            for row in records
            if row.get("kind") in (KIND, GAP_KIND, GAP_REFILL_KIND)
        ]

        # 1. Active segment lookup (exact retry / conflict inside current session.pact).
        receipt = native_call(self.recorder.writer.lookup, self.recorder.source, batch_id)
        if receipt is None:
            # 2. Retained sealed segments lookup & exact proof (zero mutation to active head).
            sealed_hit = self._sealed_batches.get(batch_id)
            if sealed_hit is not None:
                seg_entry, local_rev = sealed_hit
                return self._prove_sealed_batch(seg_entry, local_rev, batch_id, records, checkpoint)
            # 3. Fail closed when identity is in remembered evicted tombstones.
            if batch_id in self._evicted_batches or any(rid in self._evicted_records for rid in manifest_ids):
                raise RecorderError(
                    "proof_horizon_exceeded",
                    "Batch identity falls outside the retained segment proof horizon.",
                )
            # 4. Refuse regrouped reuse of a manifest identity already committed in a sealed segment.
            if any(rid in self._sealed_records for rid in manifest_ids):
                raise RecorderError(
                    "idempotency_conflict",
                    "Event identity already committed in a retained sealed segment.",
                )
            # 5. Enforce fail-closed rollover admission rule once bounded tombstones have truncated.
            self._assert_provably_new_after_rollover(
                checkpoint if checkpoint is not None else admission_checkpoint,
            )
            # 6. Fresh batch: rotate before appending if active segment crossed threshold.
            if self._maybe_rotate(state):
                state = self.recorder.status()
                receipt = native_call(self.recorder.writer.lookup, self.recorder.source, batch_id)

        previous_checkpoint = state["latest_receipt"]["checkpoint"] if state["latest_receipt"] is not None else None
        if receipt is not None:
            records, previous_checkpoint = self._retry_batch_proof(receipt, records)
            require(receipt["checkpoint"] == checkpoint, "idempotency_conflict")
        batch = {
            "source": self.recorder.source,
            "batch_id": batch_id,
            "expected": state["version"],
            "previous_checkpoint": previous_checkpoint,
            "checkpoint": checkpoint,
            "records": records,
        }
        validate_batch(batch)
        encode_response(batch)
        return self.recorder.append(batch)

    def _commit_single_batch(
        self,
        normalized: list[dict],
        records: list[dict],
        checkpoint: str | None,
        *,
        admission_checkpoint: str | None = None,
    ) -> dict:
        batch_id = multi_batch_identity(self.binding, normalized)
        return self._commit_records_batch(
            batch_id,
            records,
            checkpoint,
            admission_checkpoint=admission_checkpoint,
        )

    def _find_gap(self, gap_id: str) -> dict | None:
        identifier(gap_id)
        batch_id = gap_batch_identity(self.binding, gap_id)
        record_id = gap_record_identity(self.binding, gap_id)
        native = load_native()

        # 1. Active segment lookup.
        receipt = native_call(self.recorder.writer.lookup, self.recorder.source, batch_id)
        if receipt is not None:
            self.recorder._receipt(receipt)
            rev = receipt["version"]["revision"]
            handle = native_call(native.open_handle, self.recorder.path, "main")
            try:
                row = native_call(handle.extension, record_id, at_revision=rev)
                require(type(row) is dict and type(row.get("record")) is dict, "corrupt_evidence")
                return decode_gap_record(row["record"], self.binding)
            finally:
                native_call(handle.close)

        # 2. Retained sealed segment lookup.
        sealed_hit = self._sealed_batches.get(batch_id)
        if sealed_hit is not None:
            seg, local_rev = sealed_hit
            seg_path = self.recorder.directory / "pact" / seg["filename"]
            check_path(seg_path)
            handle = native_call(native.open_handle, seg_path, "main")
            try:
                info = native_call(handle.info)
                require(
                    info.get("source_file_identity") == seg["file_identity"]
                    and info.get("branch_id") == "main"
                    and info.get("revision") == seg["revision_count"],
                    "binding_mismatch",
                )
                row = native_call(handle.extension, record_id, at_revision=local_rev)
                require(type(row) is dict and type(row.get("record")) is dict, "corrupt_evidence")
                return decode_gap_record(row["record"], self.binding)
            finally:
                native_call(handle.close)
        return None

    def _decode_hook_row(self, handle, row: dict) -> dict:
        record = row.get("record")
        require(type(record) is dict and record.get("kind") == KIND, "corrupt_evidence")
        payload = record.get("payload")
        require(type(payload) is dict, "corrupt_evidence")
        chunks = payload.get("chunkIds")
        records: list[dict] = []
        if chunks is not None:
            require(type(chunks) is list and len(chunks) > 0, "corrupt_evidence")
            for cid in chunks:
                part = native_call(handle.extension, cid, at_revision=row["revision"])
                require(type(part) is dict and type(part.get("record")) is dict, "corrupt_evidence")
                records.append(part["record"])
        records.append(record)
        return decode_records(records, self.binding)

    def _existing_message_keys(self, *, exclude_gap_id: str) -> tuple[set[str], set[str]]:
        """Collect already-recorded messageId/transcriptUuid values across retained + active segments."""
        state = self.recorder.status()
        _, _, _, segments, _ = self._load_segments_state()
        targets: list[tuple[Path, str, int]] = [
            (self.recorder.directory / "pact" / seg["filename"], seg["file_identity"], seg["revision_count"])
            for seg in segments
        ]
        active_rev = state["version"]["revision"]
        if active_rev > 0:
            targets.append((self.recorder.path, self.recorder.binding["file_identity"], active_rev))

        existing_message_ids: set[str] = set()
        existing_uuids: set[str] = set()
        native = load_native()
        for seg_path, expected_file_identity, expected_rev in targets:
            if expected_rev <= 0:
                continue
            check_path(seg_path)
            handle = native_call(native.open_handle, seg_path, "main")
            try:
                info = native_call(handle.info)
                require(
                    info.get("source_file_identity") == expected_file_identity
                    and info.get("branch_id") == "main"
                    and type(info.get("revision")) is int
                    and info["revision"] >= expected_rev,
                    "binding_mismatch",
                )
                cursor = None
                while True:
                    page = native_call(
                        handle.extensions,
                        kind=KIND,
                        index_key=self.recorder.source,
                        cursor=cursor,
                        direction="after",
                        limit=200,
                        at_revision=expected_rev,
                    )
                    require(
                        type(page) is dict
                        and page.get("schema") == "pact.extension.page.v1"
                        and type(page.get("rows")) is list,
                        "corrupt_evidence",
                    )
                    rows = page["rows"]
                    if not rows:
                        break
                    for row in rows:
                        ev = self._decode_hook_row(handle, row)
                        doc = ev.get("document")
                        data = doc.get("data") if type(doc) is dict else None
                        if type(data) is not dict:
                            continue
                        refill_meta = data.get("refill")
                        if type(refill_meta) is dict and refill_meta.get("gapId") == exclude_gap_id:
                            # Skip this gap's own prior refill rows so exact retry proves already_committed.
                            continue
                        for key_val in (
                            data.get("messageId"),
                            refill_meta.get("messageId") if type(refill_meta) is dict else None,
                        ):
                            if type(key_val) is str and key_val:
                                existing_message_ids.add(key_val)
                        for uuid_val in (
                            data.get("transcriptUuid"),
                            refill_meta.get("transcriptUuid") if type(refill_meta) is dict else None,
                        ):
                            if type(uuid_val) is str and uuid_val:
                                existing_uuids.add(uuid_val)
                    if not page.get("has_after"):
                        break
                    cursor = page.get("after_cursor")
                    require(cursor is not None, "corrupt_evidence")
            finally:
                native_call(handle.close)
        return existing_message_ids, existing_uuids

    def record_gap(self, gap: dict, *, checkpoint: str | None = None) -> dict:
        """Record an immutable gap marker into PACT so gaps are never silently hidden."""
        validate_checkpoint(checkpoint)
        normalized = validate_gap(gap)
        record = encode_gap_record(self.binding, normalized, self.generation)
        batch_id = gap_batch_identity(self.binding, normalized["gapId"])
        result = self._commit_records_batch(batch_id, [record], checkpoint)
        return {"status": result["status"], "receipt": result["receipt"], "gap": normalized}

    def refill_gap(
        self,
        gap_id: str,
        *,
        harness: str,
        transcript_path: Path | str | None,
        native_session_id: str | None = None,
        checkpoint: str | None = None,
    ) -> dict:
        """Refill a recorded gap from a readable harness transcript (Claude first)."""
        identifier(gap_id)
        require(type(harness) is str and len(harness) > 0)
        if native_session_id is not None:
            _token(native_session_id)
        validate_checkpoint(checkpoint)

        gap = self._find_gap(gap_id)
        if gap is None:
            raise RecorderError("gap_not_found")

        if not is_supported_harness(harness):
            return {
                "status": "unsupported_harness",
                "refilled": False,
                "gapId": gap_id,
                "harness": harness,
                "messageCount": 0,
                "skippedAlreadyRecorded": 0,
                "receipt": None,
            }

        if transcript_path is None:
            return {
                "status": "transcript_unavailable",
                "refilled": False,
                "gapId": gap_id,
                "harness": harness,
                "messageCount": 0,
                "skippedAlreadyRecorded": 0,
                "receipt": None,
            }

        extracted = read_claude_finished_messages(
            transcript_path,
            from_ms=gap["fromMs"],
            to_ms=gap["toMs"],
            native_session_id=native_session_id,
        )
        if extracted is None:
            return {
                "status": "transcript_unavailable",
                "refilled": False,
                "gapId": gap_id,
                "harness": harness,
                "messageCount": 0,
                "skippedAlreadyRecorded": 0,
                "receipt": None,
            }

        existing_msg_ids, existing_uuids = self._existing_message_keys(exclude_gap_id=gap_id)
        to_restore: list[dict] = []
        skipped = 0
        for msg in extracted:
            msg_id = msg.get("messageId")
            tx_uuid = msg.get("transcriptUuid")
            if (msg_id is not None and msg_id in existing_msg_ids) or (
                tx_uuid is not None and tx_uuid in existing_uuids
            ):
                skipped += 1
                continue
            to_restore.append(msg)

        restored_events, all_records = encode_gap_refill_records(
            self.binding,
            gap,
            harness,
            to_restore,
            self.generation,
            native_session_id=native_session_id,
            skipped_already_recorded=skipped,
        )
        batch_id = gap_refill_batch_identity(self.binding, gap_id)
        result = self._commit_records_batch(batch_id, all_records, checkpoint)
        return {
            "status": result["status"],
            "refilled": True,
            "gapId": gap_id,
            "harness": harness,
            "messageCount": len(restored_events),
            "skippedAlreadyRecorded": skipped,
            "receipt": result["receipt"],
        }

    def record_batch(self, events: list[dict], *, checkpoint: str | None = None) -> dict:
        require(type(events) is list and len(events) > 0)
        validate_checkpoint(checkpoint)
        sub_batches = self._split_batches(events)
        result = None
        for index, (sub_events, sub_records) in enumerate(sub_batches):
            sub_checkpoint = checkpoint if index == len(sub_batches) - 1 else None
            result = self._commit_single_batch(
                sub_events,
                sub_records,
                sub_checkpoint,
                admission_checkpoint=checkpoint,
            )
        return result  # type: ignore[return-value]

    def record(self, event: dict, *, checkpoint: str | None = None) -> dict:
        return self.record_batch([event], checkpoint=checkpoint)


def validate_agent_manifest(
    value: Any,
    directory: Path,
    recording_id: str,
    gateway: str | None = None,
    agent_id: str | None = None,
) -> dict:
    _check_fields_with_optional(value, _AGENT_MANIFEST_REQUIRED, _AGENT_MANIFEST_OPTIONAL)
    require(type(value["version"]) is int and value["version"] == AGENT_MANIFEST_VERSION, "corrupt_state")
    require(value["recording_id"] == recording_id, "binding_mismatch")
    validate_binding({"gateway": value["gateway"], "agentId": value["agent_id"], "sessionId": "configuration"})
    if gateway is not None:
        require(value["gateway"] == gateway, "binding_mismatch")
    if agent_id is not None:
        require(value["agent_id"] == agent_id, "binding_mismatch")
    require(agent_recording_identity(value["gateway"], value["agent_id"]) == recording_id, "binding_mismatch")
    require(
        value["native_path"] == str(directory / "pact" / AGENT_PACT_FILENAME)
        and value["branch_id"] == "main",
        "binding_mismatch",
    )
    validate_version({
        "file_identity": value["file_identity"],
        "branch_id": value["branch_id"],
        "generation": 0,
        "revision": 0,
    })
    if "session_branches" in value:
        sb = value["session_branches"]
        require(type(sb) is dict, "corrupt_state")
        for src_key, branch_val in sb.items():
            identifier(src_key)
            identifier(branch_val)
    return value


class AgentEvidenceRecorder:
    """Single per-agent .pact append writer (manifest v5), supporting multiple session sources."""

    manifest_version = AGENT_MANIFEST_VERSION
    batch_field = "records"
    append_method = "append_extensions"
    automatic_maintenance = False

    def __init__(
        self,
        directory: Path,
        gateway: str,
        agent_id: str,
        ownership: Ownership,
        *,
        automatic_maintenance: bool = False,
        memory_options: dict[str, int] | None = None,
    ):
        self.directory = directory
        self.gateway = gateway
        self.agent_id = agent_id
        self.ownership = ownership
        self.automatic_maintenance = automatic_maintenance
        self.memory_options = dict(DEFAULT_MEMORY_OPTIONS if memory_options is None else memory_options)
        self.path = directory / "pact" / AGENT_PACT_FILENAME
        self.writer: Any = None
        self.binding: dict = {}
        self.journal: Journal | None = None
        self.file_stat: tuple[int, int] = (0, 0)
        self.closed = False

    @classmethod
    def open(
        cls,
        root: Path,
        gateway: str,
        agent_id: str,
        *,
        create: bool,
        automatic_maintenance: bool = False,
        memory_options: dict[str, int] | None = None,
    ) -> AgentEvidenceRecorder:
        recording_id = agent_recording_identity(gateway, agent_id)
        identifier(recording_id, recording=True)
        require(type(create) is bool)
        require(type(automatic_maintenance) is bool)
        native = load_native()
        require(
            getattr(native, "PACT_APPEND_EXTENSIONS_CAPABILITY", None) == "pact.append.extensions.v1",
            "native_unavailable",
        )
        recorder = None
        ownership = None
        try:
            root = prepare_root(root, create=create)
            directory = root / recording_id
            if create:
                try:
                    directory.mkdir(mode=0o700)
                except FileExistsError:
                    raise RecorderError("recording_exists") from None
                sync_directory(root)
            check_path(directory, directory=True)
            manifest = None if create else read_json(directory / "manifest.json", limit=16_384)
            if not create:
                validate_agent_manifest(manifest, directory, recording_id, gateway, agent_id)
                check_path(directory / "pact", directory=True)
                check_path(directory / "pact" / AGENT_PACT_FILENAME)
                Journal(directory, manifest).read()
            ownership = Ownership(directory)
            recorder = cls(
                directory,
                gateway,
                agent_id,
                ownership,
                automatic_maintenance=automatic_maintenance,
                memory_options=memory_options,
            )
            if create:
                (directory / "pact").mkdir(mode=0o700)
                sync_directory(directory)
            recorder.writer = native_call(
                native.open_append_writer,
                recorder.path,
                branch_id="main",
                memory_options=recorder.memory_options,
                derived_depth=True,
            )
            require(getattr(recorder.writer, "capability", None) == CAPABILITY, "native_unavailable")
            required_methods = ["version", "lookup", "latest_receipt", cls.append_method, "close"]
            if not automatic_maintenance:
                required_methods.append("set_automatic_maintenance")
            for method in required_methods:
                require(callable(getattr(recorder.writer, method, None)), "native_unavailable")
            require(str(recorder.writer.path) == str(recorder.path), "native_binding_mismatch")
            if not automatic_maintenance:
                native_call(recorder.writer.set_automatic_maintenance, False)
            if create:
                os.chmod(recorder.path, 0o600)
                sync_directory(recorder.path.parent)
            info = check_path(recorder.path)
            recorder.file_stat = (info.st_dev, info.st_ino)
            version = native_call(recorder.writer.version)
            validate_version(version)
            require(version["branch_id"] == "main", "native_binding_mismatch")
            if create:
                require(version["revision"] == 0, "native_binding_mismatch")
                manifest = {
                    "version": cls.manifest_version,
                    "recording_id": recording_id,
                    "gateway": gateway,
                    "agent_id": agent_id,
                    "native_path": str(recorder.path),
                    "file_identity": version["file_identity"],
                    "branch_id": version["branch_id"],
                    "session_branches": {},
                }
                atomic_json(directory / "manifest.json", manifest)
            require(version["file_identity"] == manifest["file_identity"], "native_binding_mismatch")
            recorder.binding = manifest
            recorder.journal = Journal(directory, manifest)
            recorder.status()
            if recorder.journal.read() is not None:
                recorder.reconcile()
            return recorder
        except Exception as error:
            if recorder is not None:
                try:
                    recorder.close()
                except Exception:
                    pass
            elif ownership is not None:
                ownership.close()
            if isinstance(error, RecorderError):
                raise
            raise RecorderError("storage_failure", "Recording storage is unavailable or unprovable.") from None

    def _check(self) -> None:
        require(not self.closed and self.writer is not None, "closed")
        check_ancestors(self.directory)
        check_path(self.directory.parent, directory=True)
        check_path(self.directory, directory=True)
        check_path(self.path.parent, directory=True)
        info = check_path(self.path)
        require((info.st_dev, info.st_ino) == self.file_stat, "native_binding_mismatch")
        self.ownership.check()
        manifest = read_json(self.directory / "manifest.json", limit=16_384)
        validate_agent_manifest(manifest, self.directory, self.directory.name, self.gateway, self.agent_id)
        require(manifest == self.binding, "binding_mismatch")
        require(str(self.writer.path) == str(self.path), "native_binding_mismatch")

    def _version(self, version: dict) -> None:
        validate_version(version)
        require(
            version["file_identity"] == self.binding["file_identity"]
            and version["branch_id"] == self.binding["branch_id"],
            "native_binding_mismatch",
        )

    def _receipt(self, receipt: dict, *, source: str, batch: dict | None = None) -> None:
        validate_receipt(receipt)
        self._version(receipt["version"])
        require(receipt["source"] == source, "native_binding_mismatch")
        if batch is not None:
            require(
                receipt["batch_id"] == batch["batch_id"]
                and receipt["checkpoint"] == batch["checkpoint"]
                and receipt["row_ids"] == [row["record_id"] for row in batch[self.batch_field]],
                "receipt_mismatch",
            )
        looked_up = native_call(self.writer.lookup, source, receipt["batch_id"])
        validate_receipt(looked_up)
        require(looked_up == receipt, "receipt_mismatch")

    def status(self, source: str | None = None) -> dict:
        self._check()
        version = native_call(self.writer.version)
        self._version(version)
        receipt = None
        if source is not None:
            identifier(source)
            receipt = native_call(self.writer.latest_receipt, source)
            if receipt is not None:
                self._receipt(receipt, source=source)
                require(receipt["version"]["revision"] <= version["revision"], "receipt_mismatch")
        return {"version": version, "latest_receipt": receipt}

    def _pending(self) -> dict | None:
        assert self.journal is not None
        pending = self.journal.read()
        if pending is None:
            return None
        fields(pending, {"version", "binding", "batch", "predecessor"})
        validate_agent_manifest(pending["binding"], self.directory, self.directory.name, self.gateway, self.agent_id)
        require(
            type(pending["version"]) is int and pending["version"] == 1
            and pending["binding"] == self.binding,
            "corrupt_state",
        )
        validate_batch(pending["batch"])
        require(self.batch_field in pending["batch"], "binding_mismatch")
        source = pending["batch"]["source"]
        self._version(pending["batch"]["expected"])
        if pending["predecessor"] is not None:
            self._receipt(pending["predecessor"], source=source)
        return pending

    def prepare(self, batch: dict) -> None:
        assert self.journal is not None
        require(not self.journal.uncertain, "storage_failure")
        batch = frozen_batch(batch)
        require(self.batch_field in batch, "binding_mismatch")
        self._version(batch["expected"])
        pending = self._pending()
        state = self.status(batch["source"])
        if pending is not None:
            require(encode_response(pending["batch"]) == encode_response(batch), "pending_conflict")
            return
        self.journal.save(batch, state["latest_receipt"])

    def filter_uncommitted_records(
        self,
        records: list[dict],
        *,
        active_revision: int,
    ) -> tuple[list[dict], list[dict]]:
        """Partition records into (already_committed, uncommitted) against agent.pact.

        Every record_id already present in agent.pact at active_revision must match
        the candidate record byte-for-byte in canonical JSON. Any content mismatch or
        half-present chunked event fails closed with idempotency_conflict.
        """
        if active_revision <= 0 or not records:
            return [], list(records)
        check_path(self.path)
        native = load_native()
        not_found_exc = getattr(native, "PactNotFound", None)
        require(isinstance(not_found_exc, type) and issubclass(not_found_exc, BaseException), "native_unavailable")
        handle = native_call(native.open_handle, self.path, "main")
        try:
            info = native_call(handle.info)
            require(
                info.get("source_file_identity") == self.binding["file_identity"]
                and info.get("branch_id") == "main"
                and type(info.get("revision")) is int
                and info["revision"] >= active_revision,
                "binding_mismatch",
            )
            already_committed: list[dict] = []
            uncommitted: list[dict] = []
            for rec in records:
                rid = rec["record_id"]

                def _probe(record_id: str = rid) -> Any:
                    try:
                        return handle.extension(record_id, at_revision=active_revision)
                    except not_found_exc:
                        return None

                row = native_call(_probe)
                if row is None:
                    uncommitted.append(rec)
                    continue
                require(type(row) is dict and type(row.get("record")) is dict, "corrupt_evidence")
                require(
                    encode_response(strip_record_timestamp(row["record"])) == encode_response(rec),
                    "idempotency_conflict",
                )
                already_committed.append(rec)
        finally:
            native_call(handle.close)
        if already_committed and uncommitted:
            committed_ids = {rec["record_id"] for rec in already_committed}
            uncommitted_ids = {rec["record_id"] for rec in uncommitted}
            for rec in records:
                payload = rec.get("payload")
                chunk_ids = payload.get("chunkIds") if type(payload) is dict else None
                if type(chunk_ids) is list:
                    if rec["record_id"] in committed_ids:
                        require(all(cid in committed_ids for cid in chunk_ids), "idempotency_conflict")
                    elif rec["record_id"] in uncommitted_ids:
                        require(all(cid in uncommitted_ids for cid in chunk_ids), "idempotency_conflict")
        return already_committed, uncommitted

    def _replace_pending(self, batch: dict, predecessor: dict | None) -> None:
        assert self.journal is not None
        try:
            atomic_json(
                self.journal.path,
                {
                    "version": 1,
                    "binding": self.binding,
                    "batch": batch,
                    "predecessor": predecessor,
                },
            )
        except Exception:
            self.journal.uncertain = True
            raise RecorderError("storage_failure", "Journal persistence is uncertain; reopen required.") from None

    @staticmethod
    def _derive_reconcile_tail_batch_id(source: str, uncommitted: list[dict]) -> str:
        kind_records = [rec for rec in uncommitted if rec.get("kind") == KIND]
        if len(kind_records) == 1 and all(
            rec.get("kind") in (KIND, CHUNK_KIND) for rec in uncommitted
        ):
            return kind_records[0]["record_id"]
        if kind_records and len(kind_records) == len(uncommitted):
            inv_ids: list[str] = []
            for rec in kind_records:
                payload = rec.get("payload")
                event = payload.get("event") if type(payload) is dict else None
                inv_id = event.get("invocationId") if type(event) is dict else None
                if type(inv_id) is str:
                    inv_ids.append(inv_id)
                else:
                    inv_ids = []
                    break
            if len(inv_ids) == len(kind_records):
                return "hookb_" + hashlib.sha256(encode_response([source, inv_ids])).hexdigest()
        tail_ids = [rec["record_id"] for rec in uncommitted]
        return "hookb_" + hashlib.sha256(encode_response([source, tail_ids])).hexdigest()

    def reconcile(self) -> dict:
        assert self.journal is not None
        require(not self.journal.uncertain, "storage_failure")
        pending = self._pending()
        require(pending is not None, "no_pending")
        batch = pending["batch"]
        source = batch["source"]
        state = self.status(source)
        found = native_call(self.writer.lookup, source, batch["batch_id"])
        if found is None:
            require(
                state["version"] == batch["expected"]
                and state["latest_receipt"] == pending["predecessor"],
                "predecessor_mismatch",
            )
            predecessor = pending["predecessor"]
            checkpoint = predecessor["checkpoint"] if predecessor is not None else None
            require(batch["previous_checkpoint"] == checkpoint, "predecessor_mismatch")
            already_committed, uncommitted = self.filter_uncommitted_records(
                batch[self.batch_field],
                active_revision=state["version"]["revision"],
            )
            if already_committed:
                if not uncommitted:
                    require(state["latest_receipt"] is not None, "receipt_mismatch")
                    self.journal.clear()
                    return {"status": "already_committed", "receipt": state["latest_receipt"]}
                tail_batch_id = self._derive_reconcile_tail_batch_id(source, uncommitted)
                batch = frozen_batch({
                    "source": source,
                    "batch_id": tail_batch_id,
                    "expected": state["version"],
                    "previous_checkpoint": checkpoint,
                    "checkpoint": batch["checkpoint"],
                    self.batch_field: uncommitted,
                })
                self._replace_pending(batch, state["latest_receipt"])
                found = native_call(self.writer.lookup, source, batch["batch_id"])
                if found is not None:
                    self._receipt(found, source=source, batch=batch)
        else:
            self._receipt(found, source=source, batch=batch)
        result = native_call(getattr(self.writer, self.append_method), batch)
        target = check_path(self.path, private=False)
        if os.name == "posix":
            require(target.st_uid == os.getuid(), "unsafe_path")
        self._version(native_call(self.writer.version))
        require(str(self.writer.path) == str(self.path), "native_binding_mismatch")
        os.chmod(self.path, 0o600)
        info = check_path(self.path)
        self.file_stat = (info.st_dev, info.st_ino)
        fields(result, {"status", "receipt"})
        require(
            type(result["status"]) is str and result["status"] in ("committed", "already_committed"),
            "receipt_mismatch",
        )
        require(
            (found is None and result["status"] == "committed")
            or (found is not None and result["status"] == "already_committed"),
            "receipt_mismatch",
        )
        receipt = result["receipt"]
        self._receipt(receipt, source=source, batch=batch)
        if found is not None:
            require(receipt == found, "receipt_mismatch")
        after = self.status(source)
        if result["status"] == "committed":
            require(
                after["latest_receipt"] == receipt
                and after["version"]["revision"] == receipt["version"]["revision"],
                "receipt_mismatch",
            )
            require(receipt["version"]["revision"] == batch["expected"]["revision"] + 1, "receipt_mismatch")
        else:
            require(after == state, "receipt_mismatch")
        encode_response({"version": 1, "request_id": "x" * 128, "ok": True, "result": result})
        self.journal.clear()
        return result

    def append(self, batch: dict) -> dict:
        self.prepare(batch)
        return self.reconcile()

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            if self.writer is not None:
                native_call(self.writer.close)
        finally:
            self.ownership.close()


class AgentHookRecorder:
    """Per-agent hook evidence writer: one .pact per durable agent_id, all sessions isolated by source."""

    def __init__(self, recorder: AgentEvidenceRecorder, gateway: str, agent_id: str, generation: str):
        self.recorder = recorder
        self.gateway = gateway
        self.agent_id = agent_id
        self.generation = generation

    @classmethod
    def open(
        cls,
        root: Path,
        gateway: str,
        agent_id: str,
        generation: str,
        *,
        create: bool,
        memory_options: dict[str, int] | None = None,
    ) -> AgentHookRecorder:
        validate_binding({"gateway": gateway, "agentId": agent_id, "sessionId": "configuration"})
        _token(generation)
        require(type(create) is bool)
        recorder = AgentEvidenceRecorder.open(
            root,
            gateway,
            agent_id,
            create=create,
            automatic_maintenance=False,
            memory_options=memory_options,
        )
        return cls(recorder, gateway, agent_id, generation)

    def status(self, binding: dict | None = None) -> dict:
        if binding is None:
            return self.recorder.status()
        validate_binding(binding)
        require(binding["gateway"] == self.gateway and binding["agentId"] == self.agent_id, "binding_mismatch")
        return self.recorder.status(source_identity(binding))

    def close(self) -> None:
        self.recorder.close()

    def _indexed_receipt(self, handle, revision: int, *, source: str) -> tuple[dict, dict, str | None]:
        page = native_call(
            handle.extensions,
            kind=RECEIPT_KIND,
            direction="before",
            limit=1,
            at_revision=revision,
        )
        require(
            type(page) is dict and page.get("schema") == "pact.extension.page.v1"
            and page.get("branch_id") == "main" and page.get("kind") == RECEIPT_KIND
            and type(page.get("rows")) is list and len(page["rows"]) == 1,
            "receipt_mismatch",
        )
        row = page["rows"][0]
        require(
            type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
            and row.get("branch_id") == "main" and type(row.get("ordinal")) is int,
            "receipt_mismatch",
        )
        record = row.get("record")
        require(
            type(record) is dict and record.get("schema") == RECEIPT_KIND
            and record.get("kind") == RECEIPT_KIND,
            "receipt_mismatch",
        )
        payload = record.get("payload")
        fields(payload, {
            "schema", "file_identity", "generation", "branch_id", "revision", "transaction_id",
            "source", "batch_id", "request_digest", "previous_checkpoint", "checkpoint", "row_ids",
        })
        require(payload["schema"] == RECEIPT_KIND, "receipt_mismatch")
        validate_checkpoint(payload["previous_checkpoint"])
        receipt = {
            "version": {key: payload[key] for key in ("file_identity", "generation", "branch_id", "revision")},
            **{key: payload[key] for key in (
                "transaction_id", "source", "batch_id", "request_digest", "checkpoint", "row_ids",
            )},
        }
        validate_receipt(receipt)
        require(
            receipt["version"]["revision"] == revision
            and row.get("transaction_id") == receipt["transaction_id"]
            and row["ordinal"] == len(receipt["row_ids"]),
            "receipt_mismatch",
        )
        self.recorder._receipt(receipt, source=source)
        index_keys = record.get("index_keys")
        source_idx_key = None
        if type(index_keys) is list:
            for key in index_keys:
                if type(key) is str and key.startswith("source:"):
                    source_idx_key = key
                    break
        return receipt, payload, source_idx_key

    def _retry_batch_proof(
        self,
        receipt: dict,
        source: str,
        expected_records: list[dict],
    ) -> tuple[list[dict], str | None]:
        self.recorder._receipt(receipt, source=source)
        revision = receipt["version"]["revision"]
        require(revision > 0, "receipt_mismatch")
        native = load_native()
        handle = native_call(native.open_handle, self.recorder.path, "main")
        try:
            info = native_call(handle.info)
            require(
                info.get("source_file_identity") == receipt["version"]["file_identity"]
                and info.get("branch_id") == "main"
                and type(info.get("revision")) is int
                and info["revision"] >= revision,
                "receipt_mismatch",
            )
            indexed, payload, source_idx_key = self._indexed_receipt(handle, revision, source=source)
            require(encode_response(indexed) == encode_response(receipt), "receipt_mismatch")
            if revision > 1:
                require(source_idx_key is not None, "receipt_mismatch")
                pred_page = native_call(
                    handle.extensions,
                    kind=RECEIPT_KIND,
                    index_key=source_idx_key,
                    direction="before",
                    limit=1,
                    at_revision=revision - 1,
                )
                require(
                    type(pred_page) is dict and pred_page.get("schema") == "pact.extension.page.v1"
                    and pred_page.get("branch_id") == "main" and pred_page.get("kind") == RECEIPT_KIND
                    and type(pred_page.get("rows")) is list,
                    "receipt_mismatch",
                )
                if pred_page["rows"]:
                    pred_rev = pred_page["rows"][0].get("revision")
                    require(type(pred_rev) is int and 0 < pred_rev < revision, "receipt_mismatch")
                    predecessor, _, _ = self._indexed_receipt(handle, pred_rev, source=source)
                    require(payload["previous_checkpoint"] == predecessor["checkpoint"], "receipt_mismatch")
                else:
                    require(payload["previous_checkpoint"] is None, "receipt_mismatch")
            else:
                require(payload["previous_checkpoint"] is None, "receipt_mismatch")
            records = []
            for ordinal, row_id in enumerate(receipt["row_ids"]):
                row = native_call(handle.extension, row_id, at_revision=revision)
                require(
                    type(row) is dict and type(row.get("revision")) is int and row["revision"] == revision
                    and type(row.get("ordinal")) is int and row["ordinal"] == ordinal
                    and row.get("branch_id") == receipt["version"]["branch_id"]
                    and row.get("transaction_id") == receipt["transaction_id"]
                    and type(row.get("record")) is dict and row["record"].get("record_id") == row_id,
                    "receipt_mismatch",
                )
                records.append(row["record"])
            canonical = strip_record_timestamps(records)
            require(encode_response(canonical) == encode_response(expected_records),
                    "idempotency_conflict")
            return canonical, payload["previous_checkpoint"]
        finally:
            native_call(handle.close)

    def _split_batches(self, binding: dict, events: list[dict]) -> list[tuple[list[dict], list[dict]]]:
        normalized, all_records = encode_batch_records(binding, events, self.generation)
        if len(all_records) <= MAX_ROWS:
            try:
                encode_response(all_records, limit=_BATCH_FRAME_LIMIT)
                return [(normalized, all_records)]
            except RecorderError:
                if len(normalized) == 1:
                    return [(normalized, all_records)]
        chunks: list[tuple[list[dict], list[dict]]] = []
        cur_events: list[dict] = []
        cur_records: list[dict] = []
        cur_bytes = 2
        for ev in normalized:
            ev_events, ev_records = encode_batch_records(binding, [ev], self.generation)
            ev_bytes = len(encode_response(ev_records))
            if cur_events and (len(cur_records) + len(ev_records) > MAX_ROWS
                               or cur_bytes + ev_bytes > _BATCH_FRAME_LIMIT):
                chunks.append((cur_events, cur_records))
                cur_events, cur_records, cur_bytes = [], [], 2
            cur_events.extend(ev_events)
            cur_records.extend(ev_records)
            cur_bytes += ev_bytes + 1
        if cur_events:
            chunks.append((cur_events, cur_records))
        return chunks

    def _validated_session_binding(self, binding: dict) -> tuple[dict, str]:
        validate_binding(binding)
        require(binding["gateway"] == self.gateway and binding["agentId"] == self.agent_id, "binding_mismatch")
        normalized = decode_json(encode_response(binding))
        source = source_identity(normalized)
        session_branches = self.recorder.binding.get("session_branches") or {}
        if source in session_branches:
            require(session_branches[source] == "main", "binding_mismatch")
        return normalized, source

    def _commit_records_batch(
        self,
        binding: dict,
        batch_id: str,
        records: list[dict],
        checkpoint: str | None,
    ) -> dict:
        source = source_identity(binding)
        state = self.recorder.status(source)
        receipt = native_call(self.recorder.writer.lookup, source, batch_id)
        previous_checkpoint = state["latest_receipt"]["checkpoint"] if state["latest_receipt"] is not None else None
        if receipt is not None:
            records, previous_checkpoint = self._retry_batch_proof(receipt, source, records)
            require(receipt["checkpoint"] == checkpoint, "idempotency_conflict")
        batch = {
            "source": source,
            "batch_id": batch_id,
            "expected": state["version"],
            "previous_checkpoint": previous_checkpoint,
            "checkpoint": checkpoint,
            "records": records,
        }
        validate_batch(batch)
        encode_response(batch)
        return self.recorder.append(batch)

    def _commit_single_batch(
        self,
        binding: dict,
        normalized: list[dict],
        records: list[dict],
        checkpoint: str | None,
    ) -> dict:
        batch_id = multi_batch_identity(binding, normalized)
        source = source_identity(binding)
        state = self.recorder.status(source)
        receipt = native_call(self.recorder.writer.lookup, source, batch_id)
        if receipt is None and state["version"]["revision"] > 0:
            already_committed, uncommitted = self.recorder.filter_uncommitted_records(
                records,
                active_revision=state["version"]["revision"],
            )
            if already_committed:
                if not uncommitted:
                    require(state["latest_receipt"] is not None, "receipt_mismatch")
                    return {"status": "already_committed", "receipt": state["latest_receipt"]}
                uncommitted_ids = {rec["record_id"] for rec in uncommitted}
                remaining_events = [
                    ev for ev in normalized
                    if batch_identity(binding, ev) in uncommitted_ids
                ]
                require(len(remaining_events) > 0, "idempotency_conflict")
                _, remaining_records = encode_batch_records(binding, remaining_events, self.generation)
                require(
                    encode_response(remaining_records) == encode_response(uncommitted),
                    "idempotency_conflict",
                )
                batch_id = multi_batch_identity(binding, remaining_events)
                records = remaining_records
        return self._commit_records_batch(binding, batch_id, records, checkpoint)

    def _find_gap(self, binding: dict, gap_id: str) -> dict | None:
        identifier(gap_id)
        source = source_identity(binding)
        batch_id = gap_batch_identity(binding, gap_id)
        record_id = gap_record_identity(binding, gap_id)
        receipt = native_call(self.recorder.writer.lookup, source, batch_id)
        if receipt is None:
            return None
        self.recorder._receipt(receipt, source=source)
        rev = receipt["version"]["revision"]
        native = load_native()
        handle = native_call(native.open_handle, self.recorder.path, "main")
        try:
            row = native_call(handle.extension, record_id, at_revision=rev)
            require(type(row) is dict and type(row.get("record")) is dict, "corrupt_evidence")
            return decode_gap_record(row["record"], binding)
        finally:
            native_call(handle.close)

    def _decode_hook_row(self, handle, binding: dict, row: dict) -> dict:
        record = row.get("record")
        require(type(record) is dict and record.get("kind") == KIND, "corrupt_evidence")
        payload = record.get("payload")
        require(type(payload) is dict, "corrupt_evidence")
        chunks = payload.get("chunkIds")
        records: list[dict] = []
        if chunks is not None:
            require(type(chunks) is list and len(chunks) > 0, "corrupt_evidence")
            for cid in chunks:
                part = native_call(handle.extension, cid, at_revision=row["revision"])
                require(type(part) is dict and type(part.get("record")) is dict, "corrupt_evidence")
                records.append(part["record"])
        records.append(record)
        return decode_records(records, binding)

    def _existing_message_keys(self, binding: dict, *, exclude_gap_id: str) -> tuple[set[str], set[str]]:
        source = source_identity(binding)
        state = self.recorder.status(source)
        active_rev = state["version"]["revision"]
        existing_message_ids: set[str] = set()
        existing_uuids: set[str] = set()
        if active_rev <= 0:
            return existing_message_ids, existing_uuids
        check_path(self.recorder.path)
        native = load_native()
        handle = native_call(native.open_handle, self.recorder.path, "main")
        try:
            info = native_call(handle.info)
            require(
                info.get("source_file_identity") == self.recorder.binding["file_identity"]
                and info.get("branch_id") == "main"
                and type(info.get("revision")) is int
                and info["revision"] >= active_rev,
                "binding_mismatch",
            )
            cursor = None
            while True:
                page = native_call(
                    handle.extensions,
                    kind=KIND,
                    index_key=source,
                    cursor=cursor,
                    direction="after",
                    limit=200,
                    at_revision=active_rev,
                )
                require(
                    type(page) is dict
                    and page.get("schema") == "pact.extension.page.v1"
                    and type(page.get("rows")) is list,
                    "corrupt_evidence",
                )
                rows = page["rows"]
                if not rows:
                    break
                for row in rows:
                    ev = self._decode_hook_row(handle, binding, row)
                    doc = ev.get("document")
                    data = doc.get("data") if type(doc) is dict else None
                    if type(data) is not dict:
                        continue
                    refill_meta = data.get("refill")
                    if type(refill_meta) is dict and refill_meta.get("gapId") == exclude_gap_id:
                        continue
                    for key_val in (
                        data.get("messageId"),
                        refill_meta.get("messageId") if type(refill_meta) is dict else None,
                    ):
                        if type(key_val) is str and key_val:
                            existing_message_ids.add(key_val)
                    for uuid_val in (
                        data.get("transcriptUuid"),
                        refill_meta.get("transcriptUuid") if type(refill_meta) is dict else None,
                    ):
                        if type(uuid_val) is str and uuid_val:
                            existing_uuids.add(uuid_val)
                if not page.get("has_after"):
                    break
                cursor = page.get("after_cursor")
                require(cursor is not None, "corrupt_evidence")
        finally:
            native_call(handle.close)
        return existing_message_ids, existing_uuids

    def record_gap(self, binding: dict, gap: dict, *, checkpoint: str | None = None) -> dict:
        """Record an immutable gap marker into this agent's v5 PACT recording."""
        validate_checkpoint(checkpoint)
        binding, _ = self._validated_session_binding(binding)
        normalized = validate_gap(gap)
        record = encode_gap_record(binding, normalized, self.generation)
        batch_id = gap_batch_identity(binding, normalized["gapId"])
        result = self._commit_records_batch(binding, batch_id, [record], checkpoint)
        return {"status": result["status"], "receipt": result["receipt"], "gap": normalized}

    def refill_gap(
        self,
        binding: dict,
        gap_id: str,
        *,
        harness: str,
        transcript_path: Path | str | None,
        native_session_id: str | None = None,
        checkpoint: str | None = None,
    ) -> dict:
        """Refill a recorded gap from a readable harness transcript into this agent's v5 recording."""
        identifier(gap_id)
        require(type(harness) is str and len(harness) > 0)
        if native_session_id is not None:
            _token(native_session_id)
        validate_checkpoint(checkpoint)
        binding, _ = self._validated_session_binding(binding)

        gap = self._find_gap(binding, gap_id)
        if gap is None:
            raise RecorderError("gap_not_found")

        if not is_supported_harness(harness):
            return {
                "status": "unsupported_harness",
                "refilled": False,
                "gapId": gap_id,
                "harness": harness,
                "messageCount": 0,
                "skippedAlreadyRecorded": 0,
                "receipt": None,
            }

        if transcript_path is None:
            return {
                "status": "transcript_unavailable",
                "refilled": False,
                "gapId": gap_id,
                "harness": harness,
                "messageCount": 0,
                "skippedAlreadyRecorded": 0,
                "receipt": None,
            }

        extracted = read_claude_finished_messages(
            transcript_path,
            from_ms=gap["fromMs"],
            to_ms=gap["toMs"],
            native_session_id=native_session_id,
        )
        if extracted is None:
            return {
                "status": "transcript_unavailable",
                "refilled": False,
                "gapId": gap_id,
                "harness": harness,
                "messageCount": 0,
                "skippedAlreadyRecorded": 0,
                "receipt": None,
            }

        existing_msg_ids, existing_uuids = self._existing_message_keys(binding, exclude_gap_id=gap_id)
        to_restore: list[dict] = []
        skipped = 0
        for msg in extracted:
            msg_id = msg.get("messageId")
            tx_uuid = msg.get("transcriptUuid")
            if (msg_id is not None and msg_id in existing_msg_ids) or (
                tx_uuid is not None and tx_uuid in existing_uuids
            ):
                skipped += 1
                continue
            to_restore.append(msg)

        restored_events, all_records = encode_gap_refill_records(
            binding,
            gap,
            harness,
            to_restore,
            self.generation,
            native_session_id=native_session_id,
            skipped_already_recorded=skipped,
        )
        batch_id = gap_refill_batch_identity(binding, gap_id)
        result = self._commit_records_batch(binding, batch_id, all_records, checkpoint)
        return {
            "status": result["status"],
            "refilled": True,
            "gapId": gap_id,
            "harness": harness,
            "messageCount": len(restored_events),
            "skippedAlreadyRecorded": skipped,
            "receipt": result["receipt"],
        }

    def record_batch(self, binding: dict, events: list[dict], *, checkpoint: str | None = None) -> dict:
        require(type(events) is list and len(events) > 0)
        validate_checkpoint(checkpoint)
        binding, _ = self._validated_session_binding(binding)
        sub_batches = self._split_batches(binding, events)
        result = None
        for index, (sub_events, sub_records) in enumerate(sub_batches):
            sub_checkpoint = checkpoint if index == len(sub_batches) - 1 else None
            result = self._commit_single_batch(binding, sub_events, sub_records, sub_checkpoint)
        return result  # type: ignore[return-value]

    def record(self, binding: dict, event: dict, *, checkpoint: str | None = None) -> dict:
        return self.record_batch(binding, [event], checkpoint=checkpoint)
