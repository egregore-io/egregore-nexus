# SPDX-License-Identifier: Apache-2.0
"""T-1049 Part C: Migrate legacy v4 per-session recordings into v5 per-agent .pact files.

Uses PACT's own bounded-memory s-0 APIs (`open_handle`, `open_append_writer`,
`append_extensions`, `AppendWriter.maintain()`, and `pactree.file.validate()`)
to consolidate legacy `nexus_hook_*` recordings (including rotated multi-segment
sessions) into `<output_root>/nexus_agent_<hash>/pact/agent.pact` (manifest v5,
`branch_id="main"`).

Strictly read-only on `source_root` and refuses writing into live Nexus/Lens
runtime directories by construction.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
from typing import Any

from .hook_codec import CHUNK_KIND, KIND, agent_recording_identity, decode_records, recording_identity, source_identity
from .hook_history import _load_layout, _open_segment, read_history, read_status
from .hook_maintenance import maintain_agent_recording
from .hook_storage import (
    AGENT_MANIFEST_VERSION,
    AGENT_PACT_FILENAME,
    AgentHookRecorder,
    DEFAULT_MEMORY_OPTIONS,
    SEGMENTS_FILENAME,
    validate_agent_manifest,
)
from .native import load_native, native_call
from .protocol import RecorderError, encode_response, require
from .storage import atomic_json, check_ancestors, check_path, prepare_root, read_json

MIGRATION_REPORT_SCHEMA = "nexus.recording.migration.v5.report.v1"
PACTBIN2_MAGIC = b"PACTBIN2"
DEFAULT_BATCH_SIZE = 200
DEFAULT_MAINTAIN_EVERY = 0
_FORBIDDEN_LIVE_SUBPATHS = (
    (".nexus",),
    (".local", "share", "nexus", "recordings-sdk-20261006"),
    (".local", "state", "lens-projects-dev"),
    (".local", "share", "nexus", "hook-runtime"),
)


@dataclass(frozen=True)
class LegacySessionSource:
    recording_id: str
    directory: Path
    gateway: str
    agent_id: str
    session_id: str
    source: str
    segment_count: int
    total_bytes: int
    earliest_mtime: float

    @property
    def binding(self) -> dict[str, str]:
        return {
            "gateway": self.gateway,
            "agentId": self.agent_id,
            "sessionId": self.session_id,
        }


def guard_isolated_output(output_root: Path, source_root: Path) -> None:
    """Fail closed if `output_root` overlaps `source_root` or any live Nexus/Lens path."""
    output_root = Path(output_root)
    source_root = Path(source_root)
    require(output_root.is_absolute() and ".." not in output_root.parts, "unsafe_path")
    require(source_root.is_absolute() and ".." not in source_root.parts, "unsafe_path")

    out_real = Path(os.path.realpath(output_root))
    src_real = Path(os.path.realpath(source_root))
    if out_real == src_real or out_real in src_real.parents or src_real in out_real.parents:
        raise RecorderError("unsafe_path", "output_root must not overlap source_root")

    home = Path.home()
    for parts in _FORBIDDEN_LIVE_SUBPATHS:
        forbidden = Path(os.path.realpath(home.joinpath(*parts)))
        if out_real == forbidden or forbidden in out_real.parents:
            raise RecorderError("unsafe_path", f"output_root overlaps forbidden live path {forbidden}")


def _extract_binding_from_legacy_dir(directory: Path, manifest: dict[str, Any]) -> dict[str, str] | None:
    """Read authoritative `{gateway, agentId, sessionId}` via s-0 `open_handle` (read-only)."""
    pact_dir = directory / "pact"
    if not pact_dir.is_dir() or pact_dir.is_symlink():
        return None
    candidates: list[Path] = []
    active = pact_dir / "session.pact"
    if active.is_file() and not active.is_symlink():
        candidates.append(active)
    segs_path = directory / SEGMENTS_FILENAME
    if segs_path.is_file() and not segs_path.is_symlink():
        segs = read_json(segs_path, limit=4 * 1024 * 1024)
        for entry in reversed(segs.get("segments", [])):
            seg_file = pact_dir / entry["filename"]
            if seg_file.is_file() and not seg_file.is_symlink():
                candidates.append(seg_file)
    native = load_native()
    for pf in candidates:
        handle = native_call(native.open_handle, pf, "main")
        try:
            info = native_call(handle.info)
            rev = info.get("revision", 0)
            if type(rev) is int and rev > 0:
                page = native_call(
                    handle.extensions,
                    kind=KIND,
                    direction="before",
                    limit=1,
                    at_revision=rev,
                )
                rows = page.get("rows", []) if type(page) is dict else []
                if rows:
                    binding = rows[0]["record"]["payload"]["binding"]
                    if (
                        type(binding) is dict
                        and recording_identity(binding) == directory.name
                        and source_identity(binding) == manifest.get("source")
                    ):
                        return {
                            "gateway": binding["gateway"],
                            "agentId": binding["agentId"],
                            "sessionId": binding["sessionId"],
                        }
        finally:
            native_call(handle.close)
    return None


def discover_legacy_recordings(
    source_root: Path,
    *,
    agent_filter: str | None = None,
) -> tuple[dict[tuple[str, str], list[LegacySessionSource]], list[dict[str, Any]]]:
    """Read-only discovery of all v4 `nexus_hook_*` recordings grouped by `(gateway, agentId)`."""
    source_root = Path(source_root)
    require(source_root.is_absolute() and ".." not in source_root.parts, "unsafe_path")
    check_ancestors(source_root)
    check_path(source_root, directory=True)

    grouped: dict[tuple[str, str], list[LegacySessionSource]] = {}
    skipped: list[dict[str, Any]] = []

    for entry in sorted(source_root.iterdir(), key=lambda p: p.name):
        if entry.is_symlink() or not entry.is_dir():
            continue
        if not entry.name.startswith("nexus_hook_"):
            continue
        manifest_path = entry / "manifest.json"
        if not manifest_path.is_file() or manifest_path.is_symlink():
            skipped.append({"recording_id": entry.name, "reason": "missing_manifest"})
            continue
        manifest = read_json(manifest_path, limit=16_384)
        if manifest.get("version") != 4:
            skipped.append({"recording_id": entry.name, "reason": f"unsupported_version_{manifest.get('version')}"})
            continue
        pact_dir = entry / "pact"
        pact_files = sorted(
            p for p in pact_dir.iterdir()
            if p.is_file() and not p.is_symlink() and p.name.endswith(".pact")
        ) if pact_dir.is_dir() and not pact_dir.is_symlink() else []
        total_bytes = sum(p.stat().st_size for p in pact_files)
        earliest_mtime = min((p.stat().st_mtime for p in pact_files), default=manifest_path.stat().st_mtime)
        binding = _extract_binding_from_legacy_dir(entry, manifest)
        if binding is None:
            skipped.append({"recording_id": entry.name, "reason": "empty_or_unmapped", "bytes": total_bytes})
            continue
        if agent_filter is not None and binding["agentId"] != agent_filter:
            continue
        item = LegacySessionSource(
            recording_id=entry.name,
            directory=entry,
            gateway=binding["gateway"],
            agent_id=binding["agentId"],
            session_id=binding["sessionId"],
            source=manifest["source"],
            segment_count=len(pact_files),
            total_bytes=total_bytes,
            earliest_mtime=earliest_mtime,
        )
        grouped.setdefault((item.gateway, item.agent_id), []).append(item)

    for key in grouped:
        grouped[key].sort(key=lambda item: (item.earliest_mtime, item.session_id))
    return grouped, skipped


def _reconstruct_row_event(handle, row: dict[str, Any], binding: dict[str, str]) -> tuple[str, dict[str, Any]]:
    """Decode one `KIND` row (inline or chunked) using an already-open `ReadHandle`."""
    record = row["record"]
    payload = record["payload"]
    generation = payload["generation"]
    if "event" in payload:
        return generation, payload["event"]
    chunk_ids = payload["chunkIds"]
    rev = row["revision"]
    chunks = []
    for cid in chunk_ids:
        crow = native_call(handle.extension, cid, at_revision=rev)
        require(type(crow) is dict and type(crow.get("record")) is dict, "corrupt_evidence")
        chunks.append(crow["record"])
    event = decode_records([*chunks, record], binding)
    return generation, event


def _iter_legacy_records_forward(
    source_root: Path,
    binding: dict[str, str],
    *,
    page_limit: int = 500,
):
    """Stream `(generation, event_dict)` in exact forward order keeping one `open_handle` per segment."""
    layout = _load_layout(source_root, binding)
    if layout is None:
        return
    _, specs = layout
    source = source_identity(binding)
    for spec in specs:
        with _open_segment(spec) as (handle, info):
            head_rev = info["revision"]
            if head_rev <= 0:
                continue
            cursor = None
            while True:
                page = native_call(
                    handle.extensions,
                    kind=KIND,
                    index_key=source,
                    cursor=cursor,
                    direction="after",
                    limit=page_limit,
                    at_revision=head_rev,
                )
                rows = page["rows"]
                for row in rows:
                    yield _reconstruct_row_event(handle, row, binding)
                if not page.get("has_after"):
                    break
                cursor = page.get("after_cursor")
                require(cursor is not None, "corrupt_evidence")


def _verify_session_parity(
    output_root: Path,
    binding: dict[str, str],
    *,
    expected_count: int,
    expected_first: dict[str, Any],
    expected_last: dict[str, Any],
    expected_file_identity: str,
) -> dict[str, Any]:
    """Verify exact count, first/last record via `read_history`, and `read_status()` in migrated v5 output."""
    status = read_status(output_root, binding)
    nv = status.get("nativeVersion")
    require(
        type(nv) is dict
        and nv.get("fileIdentity") == expected_file_identity
        and nv.get("branchId") == "main"
        and type(nv.get("revision")) is int
        and nv["revision"] > 0,
        "migration_verify_failed",
    )
    require(status.get("receipt") is not None, "migration_verify_failed")

    # Verify exact first & last pages through Gateway's own `read_history()` path.
    first_page = read_history(output_root, binding, {"cursor": None, "direction": "after", "limit": 1})
    require(len(first_page["records"]) == 1, "migration_first_record_mismatch")
    fp = first_page["records"][0]
    first_ev = fp["record"]["payload"]["event"] if "event" in fp["record"]["payload"] else fp["hook"]
    require(encode_response(first_ev) == encode_response(expected_first), "migration_first_record_mismatch")

    last_page = read_history(output_root, binding, {"cursor": None, "direction": "before", "limit": 1})
    require(len(last_page["records"]) == 1, "migration_last_record_mismatch")
    lp = last_page["records"][0]
    last_ev = lp["record"]["payload"]["event"] if "event" in lp["record"]["payload"] else lp["hook"]
    require(encode_response(last_ev) == encode_response(expected_last), "migration_last_record_mismatch")

    # Verify exact total record count across the full session stream with one handle open.
    agent_rec_id = agent_recording_identity(binding["gateway"], binding["agentId"])
    agent_pact = output_root / agent_rec_id / "pact" / AGENT_PACT_FILENAME
    source = source_identity(binding)
    native = load_native()
    handle = native_call(native.open_handle, agent_pact, "main")
    migrated_count = 0
    try:
        head_rev = native_call(handle.info)["revision"]
        cursor = None
        while True:
            page = native_call(
                handle.extensions,
                kind=KIND,
                index_key=source,
                cursor=cursor,
                direction="after",
                limit=1000,
                at_revision=head_rev,
            )
            rows = page["rows"]
            migrated_count += len(rows)
            if not page.get("has_after"):
                break
            cursor = page.get("after_cursor")
            require(cursor is not None, "migration_verify_failed")
    finally:
        native_call(handle.close)

    require(migrated_count == expected_count, "migration_count_mismatch")
    return {
        "session_id": binding["sessionId"],
        "verified_records": migrated_count,
        "head_revision": nv["revision"],
        "status_ok": True,
    }


def _check_pactbin2_magic(path: Path) -> None:
    with open(path, "rb") as handle:
        magic = handle.read(len(PACTBIN2_MAGIC))
    require(magic == PACTBIN2_MAGIC, "invalid_pactbin2_magic")


def migrate_agent_sessions(
    source_root: Path,
    output_root: Path,
    gateway: str,
    agent_id: str,
    sessions: list[LegacySessionSource],
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    maintain_every: int = DEFAULT_MAINTAIN_EVERY,
    validate_file: bool = True,
    validate_max_bytes: int | None = None,
    memory_options: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Migrate all legacy v4 sessions of one agent into `<output_root>/nexus_agent_<hash>/pact/agent.pact`."""
    require(batch_size >= 1 and batch_size <= 200, "invalid_request")
    require(maintain_every >= 0, "invalid_request")
    guard_isolated_output(output_root, source_root)
    prepare_root(output_root, create=True)

    t0 = time.monotonic()
    agent_rec_id = agent_recording_identity(gateway, agent_id)
    agent_dir = output_root / agent_rec_id
    if agent_dir.exists():
        shutil.rmtree(agent_dir)

    mem_opts = dict(DEFAULT_MEMORY_OPTIONS if memory_options is None else memory_options)
    source_total_bytes = sum(s.total_bytes for s in sessions)
    source_total_files = sum(s.segment_count for s in sessions)
    commits_since_maintain = 0
    total_commits = 0
    total_events = 0
    duplicate_events_skipped = 0
    session_summaries: list[dict[str, Any]] = []

    def _run_maintain_if_needed(force: bool = False) -> dict[str, Any] | None:
        nonlocal commits_since_maintain
        if not force and (maintain_every == 0 or commits_since_maintain < maintain_every):
            return None
        res = maintain_agent_recording(output_root, agent_rec_id, memory_options=mem_opts)
        require(res.get("status") == "maintained", "maintain_failed")
        commits_since_maintain = 0
        return res

    writer: AgentHookRecorder | None = None
    current_generation: str | None = None

    def _ensure_writer(generation: str) -> AgentHookRecorder:
        nonlocal writer, current_generation
        if writer is not None and current_generation == generation:
            return writer
        if writer is not None:
            writer.close()
            writer = None
        create = not agent_dir.exists()
        writer = AgentHookRecorder.open(
            output_root,
            gateway,
            agent_id,
            generation,
            create=create,
            memory_options=mem_opts,
        )
        current_generation = generation
        return writer

    def _flush_batch(
        binding: dict[str, str],
        generation: str,
        batch_events: list[dict[str, Any]],
        checkpoint: str | None,
    ) -> None:
        nonlocal commits_since_maintain, total_commits, writer, current_generation
        if not batch_events:
            return
        w = _ensure_writer(generation)
        w.record_batch(binding, batch_events, checkpoint=checkpoint)
        total_commits += 1
        commits_since_maintain += 1
        if maintain_every > 0 and commits_since_maintain >= maintain_every:
            w.close()
            writer = None
            current_generation = None
            _run_maintain_if_needed(force=True)

    try:
        for session in sessions:
            binding = session.binding
            src_status = read_status(source_root, binding)
            final_checkpoint = (
                src_status["receipt"].get("checkpoint")
                if type(src_status.get("receipt")) is dict
                else None
            )

            seen_invocations: dict[str, bytes] = {}
            session_events: list[tuple[str, dict[str, Any]]] = []
            first_ev: dict[str, Any] | None = None
            last_ev: dict[str, Any] | None = None
            session_count = 0

            def _drain_pending(is_final: bool = False) -> None:
                nonlocal session_events
                if not session_events:
                    return
                # Split by generation runs so every record keeps its original generation token.
                idx = 0
                n = len(session_events)
                while idx < n:
                    gen = session_events[idx][0]
                    run_events = [session_events[idx][1]]
                    idx += 1
                    while idx < n and session_events[idx][0] == gen and len(run_events) < batch_size:
                        run_events.append(session_events[idx][1])
                        idx += 1
                    cp = final_checkpoint if (is_final and idx == n) else None
                    _flush_batch(binding, gen, run_events, cp)
                session_events = []

            for gen, ev in _iter_legacy_records_forward(source_root, binding):
                inv_id = ev["invocationId"]
                ev_digest = hashlib.sha256(encode_response(ev)).digest()
                prev = seen_invocations.get(inv_id)
                if prev is not None:
                    require(prev == ev_digest, "idempotency_conflict")
                    duplicate_events_skipped += 1
                    continue
                seen_invocations[inv_id] = ev_digest
                if first_ev is None:
                    first_ev = ev
                last_ev = ev
                session_count += 1
                total_events += 1
                session_events.append((gen, ev))
                if len(session_events) >= batch_size * 2:
                    # Keep at least 1 event buffered so final_checkpoint attaches to the true final batch.
                    tail = session_events.pop()
                    _drain_pending(is_final=False)
                    session_events = [tail]

            _drain_pending(is_final=True)
            if session_count > 0:
                require(first_ev is not None and last_ev is not None, "migration_verify_failed")
                session_summaries.append({
                    "session_id": session.session_id,
                    "legacy_recording_id": session.recording_id,
                    "source_segments": session.segment_count,
                    "source_bytes": session.total_bytes,
                    "records": session_count,
                    "_first": first_ev,
                    "_last": last_ev,
                    "_binding": binding,
                })
    finally:
        if writer is not None:
            writer.close()
            writer = None

    if not session_summaries:
        return {
            "agent_id": agent_id,
            "recording_id": agent_rec_id,
            "status": "skipped_empty",
            "sessions": [],
        }

    # Final PACT native maintain() for maximum compaction & clean state.
    pre_final_bytes = (agent_dir / "pact" / AGENT_PACT_FILENAME).stat().st_size
    maintain_report = _run_maintain_if_needed(force=True)
    agent_pact = agent_dir / "pact" / AGENT_PACT_FILENAME
    post_maintain_bytes = agent_pact.stat().st_size

    # Verify PACTBIN2 magic, manifest v5, optional pactree.file.validate(), and per-session parity.
    _check_pactbin2_magic(agent_pact)
    manifest = read_json(agent_dir / "manifest.json", limit=16_384)
    validate_agent_manifest(manifest, agent_dir, agent_rec_id, gateway, agent_id)
    require(manifest["version"] == AGENT_MANIFEST_VERSION, "corrupt_state")

    file_validate_ok: bool | str | None = None
    if validate_file:
        if validate_max_bytes is not None and post_maintain_bytes > validate_max_bytes:
            file_validate_ok = "skipped_size_cap"
        else:
            native = load_native()
            val = native_call(native.file.validate, str(agent_pact))
            file_validate_ok = bool(val.get("ok")) if type(val) is dict else bool(val)
            require(file_validate_ok, "pact_validate_failed")

    verified_sessions: list[dict[str, Any]] = []
    for summary in session_summaries:
        parity = _verify_session_parity(
            output_root,
            summary["_binding"],
            expected_count=summary["records"],
            expected_first=summary["_first"],
            expected_last=summary["_last"],
            expected_file_identity=manifest["file_identity"],
        )
        verified_sessions.append({
            "session_id": summary["session_id"],
            "legacy_recording_id": summary["legacy_recording_id"],
            "source_segments": summary["source_segments"],
            "source_bytes": summary["source_bytes"],
            "records": summary["records"],
            "head_revision": parity["head_revision"],
            "status_ok": parity["status_ok"],
        })

    # Clean scratch ownership SQLite files so the output copy dir contains only manifest.json + pact/agent.pact.
    for scratch in (
        "ownership.sqlite3",
        "ownership.sqlite3-journal",
        "ownership.sqlite3-wal",
        "ownership.sqlite3-shm",
    ):
        sp = agent_dir / scratch
        if sp.exists() and not sp.is_symlink():
            sp.unlink()

    elapsed_s = round(time.monotonic() - t0, 3)
    ratio = round(source_total_bytes / post_maintain_bytes, 2) if post_maintain_bytes > 0 else 0.0
    return {
        "agent_id": agent_id,
        "gateway": gateway,
        "recording_id": agent_rec_id,
        "status": "migrated",
        "file_identity": manifest["file_identity"],
        "source_sessions": len(verified_sessions),
        "source_files": source_total_files,
        "source_bytes": source_total_bytes,
        "pre_final_maintain_bytes": pre_final_bytes,
        "migrated_bytes": post_maintain_bytes,
        "reduction_ratio": ratio,
        "total_records": total_events,
        "duplicate_events_skipped": duplicate_events_skipped,
        "total_commits": total_commits,
        "pactbin2": True,
        "file_validated": file_validate_ok,
        "maintain_status": maintain_report.get("status") if maintain_report else None,
        "elapsed_seconds": elapsed_s,
        "sessions": verified_sessions,
    }


def migrate_root(
    source_root: Path,
    output_root: Path,
    *,
    agent_filter: str | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    maintain_every: int = DEFAULT_MAINTAIN_EVERY,
    validate_file: bool = True,
    validate_max_bytes: int | None = None,
    skip_existing: bool = False,
    memory_options: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Migrate all (or one filtered) legacy v4 agents from `source_root` into isolated `output_root`."""
    guard_isolated_output(output_root, source_root)
    prepare_root(output_root, create=True)

    t0 = time.monotonic()
    grouped, skipped = discover_legacy_recordings(source_root, agent_filter=agent_filter)
    agents: list[dict[str, Any]] = []

    # Sort smallest -> largest so quick smoke verification happens first and progress is steady.
    ordered_groups = sorted(
        grouped.items(),
        key=lambda item: (sum(s.total_bytes for s in item[1]), item[0][1]),
    )
    for (gateway, agent_id), sessions in ordered_groups:
        agent_rec_id = agent_recording_identity(gateway, agent_id)
        existing_manifest = output_root / agent_rec_id / "manifest.json"
        if skip_existing and existing_manifest.is_file():
            agent_pact = output_root / agent_rec_id / "pact" / AGENT_PACT_FILENAME
            agents.append({
                "agent_id": agent_id,
                "gateway": gateway,
                "recording_id": agent_rec_id,
                "status": "skipped_existing",
                "source_sessions": len(sessions),
                "source_files": sum(s.segment_count for s in sessions),
                "source_bytes": sum(s.total_bytes for s in sessions),
                "migrated_bytes": agent_pact.stat().st_size if agent_pact.is_file() else 0,
            })
            continue
        res = migrate_agent_sessions(
            source_root,
            output_root,
            gateway,
            agent_id,
            sessions,
            batch_size=batch_size,
            maintain_every=maintain_every,
            validate_file=validate_file,
            validate_max_bytes=validate_max_bytes,
            memory_options=memory_options,
        )
        agents.append(res)

    total_source_bytes = sum(a.get("source_bytes", 0) for a in agents)
    total_migrated_bytes = sum(a.get("migrated_bytes", 0) for a in agents)
    total_records = sum(a.get("total_records", 0) for a in agents)
    return {
        "schema": MIGRATION_REPORT_SCHEMA,
        "source_root": str(source_root),
        "output_root": str(output_root),
        "generated_at_ms": int(time.time() * 1000),
        "elapsed_seconds": round(time.monotonic() - t0, 3),
        "agent_count": len(agents),
        "session_count": sum(a.get("source_sessions", 0) for a in agents),
        "source_file_count": sum(a.get("source_files", 0) for a in agents),
        "source_total_bytes": total_source_bytes,
        "migrated_total_bytes": total_migrated_bytes,
        "overall_reduction_ratio": (
            round(total_source_bytes / total_migrated_bytes, 2) if total_migrated_bytes > 0 else 0.0
        ),
        "total_records": total_records,
        "skipped_legacy_dirs": skipped,
        "agents": agents,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path, help="Read-only source legacy hooks directory")
    parser.add_argument("--output", required=True, type=Path, help="Isolated output directory for v5 nexus_agent_* dirs")
    parser.add_argument("--agent-id", default=None, help="Migrate only one agentId")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--maintain-every", type=int, default=DEFAULT_MAINTAIN_EVERY)
    parser.add_argument("--no-validate", action="store_true", help="Skip full-file pactree.file.validate() check")
    parser.add_argument("--validate-max-mib", type=int, default=None, help="Skip full-file validate() above this MiB")
    parser.add_argument("--skip-existing", action="store_true", help="Skip agents already present in output dir")
    parser.add_argument("--report-out", type=Path, default=None, help="Write JSON report atomically to this path")
    args = parser.parse_args(argv)

    report = migrate_root(
        args.source,
        args.output,
        agent_filter=args.agent_id,
        batch_size=args.batch_size,
        maintain_every=args.maintain_every,
        validate_file=not args.no_validate,
        validate_max_bytes=(args.validate_max_mib * 1024 * 1024) if args.validate_max_mib is not None else None,
        skip_existing=args.skip_existing,
    )
    if args.report_out is not None:
        args.report_out.parent.mkdir(parents=True, exist_ok=True)
        atomic_json(args.report_out, report)
    sys.stdout.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
