# SPDX-License-Identifier: Apache-2.0
"""Off-path PACT maintenance for per-agent (v5) and legacy (v4) hook recordings.

Runs PACT's own bounded streaming `AppendWriter.maintain()` strictly off the
live write path so a repack never blocks recording or trips the 30 s runner timeout.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys
from typing import Any

from .hook_storage import (
    AGENT_MANIFEST_VERSION,
    AGENT_PACT_FILENAME,
    DEFAULT_MEMORY_OPTIONS,
    HookEvidenceRecorder,
    ROTATION_FILENAME,
    validate_agent_manifest,
)
from .native import CAPABILITY, load_native, native_call
from .protocol import RecorderError, encode_response, identifier, require, validate_version
from .storage import Journal, Ownership, check_ancestors, check_path, read_json


def _validate_recording_manifest(directory: Path, recording_id: str) -> tuple[dict, Path]:
    manifest = read_json(directory / "manifest.json", limit=16_384)
    require(type(manifest) is dict and type(manifest.get("version")) is int, "corrupt_state")
    version = manifest["version"]
    if version == AGENT_MANIFEST_VERSION:
        validate_agent_manifest(manifest, directory, recording_id)
        pact_path = directory / "pact" / AGENT_PACT_FILENAME
    elif version == HookEvidenceRecorder.manifest_version:
        source = manifest.get("source")
        identifier(source)
        HookEvidenceRecorder._validate_manifest(manifest, directory, recording_id, source)
        pact_path = directory / "pact" / "session.pact"
    else:
        raise RecorderError("corrupt_state")
    check_path(directory / "pact", directory=True)
    check_path(pact_path)
    return manifest, pact_path


def maintain_agent_recording(
    root: Path,
    recording_id: str,
    *,
    memory_options: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Run PACT's own `AppendWriter.maintain()` off-path on one recording directory.

    Non-blocking on lock contention: returns `status="locked"` if a live writer holds
    `ownership.sqlite3`, and `status="pending_journal"` if crash recovery (`pending.json`
    or `rotation.json`) is present.
    """
    root = Path(root)
    require(root.is_absolute() and ".." not in root.parts, "unsafe_path")
    identifier(recording_id, recording=True)
    directory = root / recording_id
    if not directory.exists() and not directory.is_symlink():
        return {"version": 1, "recording_id": recording_id, "status": "missing", "report": None}
    check_ancestors(directory)
    check_path(root, directory=True)
    check_path(directory, directory=True)
    manifest, pact_path = _validate_recording_manifest(directory, recording_id)

    try:
        ownership = Ownership(directory)
    except RecorderError as error:
        if error.code == "recording_locked":
            return {"version": 1, "recording_id": recording_id, "status": "locked", "report": None}
        raise

    writer = None
    try:
        # Never run maintenance across an uncommitted pending journal or interrupted rotation.
        pending_path = directory / "pending.json"
        rotation_path = directory / ROTATION_FILENAME
        if (
            pending_path.exists()
            or pending_path.is_symlink()
            or rotation_path.exists()
            or rotation_path.is_symlink()
        ):
            return {"version": 1, "recording_id": recording_id, "status": "pending_journal", "report": None}
        if Journal(directory, manifest).read() is not None:
            return {"version": 1, "recording_id": recording_id, "status": "pending_journal", "report": None}

        native = load_native()
        mem_opts = dict(DEFAULT_MEMORY_OPTIONS if memory_options is None else memory_options)
        writer = native_call(
            native.open_append_writer,
            pact_path,
            branch_id=manifest["branch_id"],
            memory_options=mem_opts,
            derived_depth=True,
        )
        require(getattr(writer, "capability", None) == CAPABILITY, "native_unavailable")
        for method in ("version", "maintain", "set_automatic_maintenance", "close"):
            require(callable(getattr(writer, method, None)), "native_unavailable")
        require(str(writer.path) == str(pact_path), "native_binding_mismatch")
        native_call(writer.set_automatic_maintenance, False)

        before_version = native_call(writer.version)
        validate_version(before_version)
        require(
            before_version["file_identity"] == manifest["file_identity"]
            and before_version["branch_id"] == manifest["branch_id"],
            "native_binding_mismatch",
        )

        report = native_call(writer.maintain)

        target = check_path(pact_path, private=False)
        if os.name == "posix":
            require(target.st_uid == os.getuid(), "unsafe_path")
        os.chmod(pact_path, 0o600)
        check_path(pact_path)

        after_version = native_call(writer.version)
        validate_version(after_version)
        require(
            after_version["file_identity"] == manifest["file_identity"]
            and after_version["branch_id"] == manifest["branch_id"]
            and after_version["revision"] == before_version["revision"],
            "native_binding_mismatch",
        )
        return {"version": 1, "recording_id": recording_id, "status": "maintained", "report": report}
    finally:
        if writer is not None:
            try:
                native_call(writer.close)
            finally:
                ownership.close()
        else:
            ownership.close()


def maintain_root(
    root: Path,
    *,
    memory_options: dict[str, int] | None = None,
) -> list[dict[str, Any]]:
    """Run off-path maintenance across all idle v5/v4 recording directories under `root`."""
    root = Path(root)
    require(root.is_absolute() and ".." not in root.parts, "unsafe_path")
    if not root.exists() and not root.is_symlink():
        return []
    check_ancestors(root)
    check_path(root, directory=True)
    results: list[dict[str, Any]] = []
    for entry in sorted(root.iterdir(), key=lambda p: p.name):
        if entry.is_symlink() or not entry.is_dir():
            continue
        if not (entry.name.startswith("nexus_agent_") or entry.name.startswith("nexus_hook_")):
            continue
        if not (entry / "manifest.json").exists():
            continue
        results.append(maintain_agent_recording(root, entry.name, memory_options=memory_options))
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--recording-id")
    group.add_argument("--all", action="store_true")
    args = parser.parse_args()
    if not args.root.is_absolute() or ".." in args.root.parts:
        parser.error("--root must be an absolute private directory")

    protocol_fd = os.dup(1)
    os.set_inheritable(protocol_fd, False)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    try:
        if args.all:
            payload: Any = {"version": 1, "results": maintain_root(args.root)}
        else:
            payload = maintain_agent_recording(args.root, args.recording_id)
        raw = encode_response(payload)
        view = memoryview(raw)
        while view:
            written = os.write(protocol_fd, view)
            view = view[written:]
        return 0
    except RecorderError as error:
        raw = encode_response({"version": 1, "status": "error", "error": {"code": error.code}})
        view = memoryview(raw)
        while view:
            written = os.write(protocol_fd, view)
            view = view[written:]
        return 1
    except Exception:
        sys.stderr.write("hook maintenance unavailable\n")
        return 1
    finally:
        os.close(protocol_fd)


if __name__ == "__main__":
    raise SystemExit(main())
