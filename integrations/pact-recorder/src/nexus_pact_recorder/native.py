# SPDX-License-Identifier: Apache-2.0
"""Dedicated worker implementation: one file, full receipts, frozen retries.

Never embed in Gateway/Lens hosts or multithreaded applications: stdout descriptor
and umask guards are process-global. Direct use is only for isolated test fixtures.
"""

from __future__ import annotations

import importlib
import ctypes
import os
from pathlib import Path
from contextlib import contextmanager, redirect_stdout
import sys
import threading
from typing import Any

from .protocol import (
    RecorderError, decode_json, encode_response, fields, identifier, require,
    validate_batch, validate_receipt, validate_version,
)
from .storage import (
    Journal, Ownership, atomic_json, check_ancestors, check_path, prepare_root,
    read_json, sync_directory,
)

CAPABILITY = "pact.append.v1"
MANIFEST_FIELDS = {"version", "recording_id", "source", "native_path", "file_identity", "branch_id"}
NATIVE_ERRORS = {"invalid_input", "unsupported_semantics", "idempotency_conflict", "conflict",
                 "corrupt", "format_limit", "resource_unavailable", "rejected_io", "outcome_unknown"}


class _DiscardOutput:
    """Retain one bit, never native text or bytes."""

    encoding = "utf-8"
    errors = "strict"

    def __init__(self):
        self.dirty = threading.Event()
        self.buffer = self

    def write(self, value: Any) -> int:
        if value:
            self.dirty.set()
        return len(value)

    def flush(self) -> None:
        pass

    def fileno(self) -> int:
        return 1


def _runtime_stdout_flush():
    """Resolve the qualified process C runtime, or refuse native execution.

    This flushes/purges its stdout FILE*, not every C output stream. The qualified
    Linux runtime must expose purge as well: fflush can fail on a full nonblocking
    pipe, and deferred bytes must not survive descriptor restoration.
    """
    try:
        require(sys.platform.startswith("linux"), "native_stdout_unavailable")
        runtime = ctypes.CDLL(None)
        stdout = ctypes.c_void_p.in_dll(runtime, "stdout")
        require(bool(stdout.value), "native_stdout_unavailable")
        flush = runtime.fflush
        flush.argtypes = [ctypes.c_void_p]
        flush.restype = ctypes.c_int
        fileno = runtime.fileno
        fileno.argtypes = [ctypes.c_void_p]
        fileno.restype = ctypes.c_int
        require(fileno(stdout) == 1, "native_stdout_unavailable")
        purge = runtime.__fpurge
        purge.argtypes = [ctypes.c_void_p]
        purge.restype = None
        error = runtime.ferror
        error.argtypes = [ctypes.c_void_p]
        error.restype = ctypes.c_int
        clear_error = runtime.clearerr
        clear_error.argtypes = [ctypes.c_void_p]
        clear_error.restype = None
    except Exception:
        raise RecorderError("native_stdout_unavailable", "Supported native stdout flush capability is unavailable.") from None

    def flush_stdout():
        contaminated = bool(error(stdout))
        try:
            contaminated = flush(stdout) != 0 or contaminated
        finally:
            # Never retry/spool rejected output or leave it for process exit.
            purge(stdout)
            clear_error(stdout)
        return contaminated
    return flush_stdout


@contextmanager
def _isolate_stdout():
    """Single-threaded worker boundary, including direct native fd-1 writes.

    Both pipe ends are nonblocking: a native diagnostic write holding the GIL must
    not wait on the Python drainer. Fixed-size chunks retain no payload. The drainer
    is stopped/joined at every exit without waiting on unowned duplicate writers.
    """
    sink = _DiscardOutput()
    flush_runtime = _runtime_stdout_flush()
    stop = threading.Event()
    failed = threading.Event()
    saved = read_fd = write_fd = None
    thread = None
    original = sys.stdout

    def drain() -> None:
        try:
            while True:
                stopping = stop.is_set()
                try:
                    chunk = os.read(read_fd, 65_536)
                    if not chunk:
                        return
                    sink.dirty.set()
                except BlockingIOError:
                    if not stopping:
                        stop.wait(0.001)
                if stopping:
                    return
        except OSError:
            failed.set()
        finally:
            os.close(read_fd)

    try:
        original.flush()
        saved = os.dup(1)
        read_fd, write_fd = os.pipe()
        os.set_blocking(read_fd, False)
        # Native diagnostics may retain the GIL, preventing the Python drainer
        # from running. Such writes must short-write/EAGAIN, never block.
        os.set_blocking(write_fd, False)
        thread = threading.Thread(target=drain, name="pact-recorder-stdout")
        thread.start()
        os.dup2(write_fd, 1)
        os.close(write_fd)
        write_fd = None
        with redirect_stdout(sink):
            try:
                yield sink
            finally:
                # Also flush Python code retaining the original stdout object.
                try:
                    try:
                        original.flush()
                    except BlockingIOError:
                        # A retained CPython stdout reference can have an unwritten
                        # buffer after EAGAIN. Discard it before restoring fd 1;
                        # /dev/null cannot depend on the Python drainer running.
                        sink.dirty.set()
                        null_fd = os.open(os.devnull, os.O_WRONLY)
                        try:
                            os.dup2(null_fd, 1)
                            original.flush()
                        finally:
                            os.close(null_fd)
                finally:
                    # libc can defer printf until process exit. Force publication
                    # while fd 1 is still isolated and continuously drained.
                    if flush_runtime():
                        sink.dirty.set()
    finally:
        try:
            if saved is not None:
                os.dup2(saved, 1)
        finally:
            if saved is not None:
                os.close(saved)
            if write_fd is not None:
                os.close(write_fd)
            stop.set()
            if thread is not None and thread.ident is not None:
                thread.join()
            elif read_fd is not None:
                os.close(read_fd)
    require(not failed.is_set(), "native_stdout")


def _isolated_call(method: Any, *args: Any, **kwargs: Any) -> Any:
    result = None
    failure = None
    with _isolate_stdout() as sink:
        previous_umask = os.umask(0o077) if os.name == "posix" else None
        try:
            result = method(*args, **kwargs)
        except Exception as error:
            failure = error
        finally:
            if previous_umask is not None:
                os.umask(previous_umask)
    if sink.dirty.is_set():
        # An open can have returned a live native handle before emitting noise.
        # Release that handle under isolation too, rather than losing it on error.
        close = getattr(result, "close", None)
        if callable(close):
            try:
                with _isolate_stdout():
                    close()
            except Exception:
                pass
        raise RecorderError("native_stdout", "Native stdout contamination; operation unacknowledged.")
    if failure is not None:
        raise failure
    return result


def load_native() -> Any:
    def load():
        module = importlib.import_module("pactree")
        require(getattr(module, "PACT_APPEND_CAPABILITY", None) == CAPABILITY, "native_unavailable")
        require(callable(getattr(module, "open_append_writer", None)), "native_unavailable")
        return module
    try:
        return _isolated_call(load)
    except RecorderError:
        raise
    except Exception:
        raise RecorderError("native_unavailable", "Native pact.append.v1 capability is unavailable.") from None


def native_call(method: Any, *args: Any, **kwargs: Any) -> Any:
    try:
        return _isolated_call(method, *args, **kwargs)
    except RecorderError:
        raise
    except Exception as error:
        category = getattr(error, "category", None)
        if type(category) is str and category in NATIVE_ERRORS:
            raise RecorderError("native_" + category, "Native append operation refused or uncertain.") from None
        raise RecorderError("native_failure", "Native append operation failed.") from None


def frozen_batch(batch: dict) -> dict:
    # Round-tripping copies every nested value, validates finite JSON, and prevents
    # a caller from changing the accepted request after journal persistence.
    frozen = decode_json(encode_response(batch))
    validate_batch(frozen)
    return frozen


class Recorder:
    """Internal subprocess-only recorder, not an embeddable Gateway/SDK client."""

    manifest_version = 1
    batch_field = "messages"
    append_method = "append_batch"
    automatic_maintenance = True

    @classmethod
    def _require_capability(cls, native: Any) -> None:
        pass  # load_native already verifies pact.append.v1.

    def __init__(self, directory: Path, source: str, ownership: Ownership, *, automatic_maintenance: bool = True):
        self.directory = directory
        self.source = source
        self.ownership = ownership
        self.automatic_maintenance = automatic_maintenance
        self.path = directory / "pact" / "session.pact"
        self.writer: Any = None
        self.binding: dict = {}
        self.journal: Journal | None = None
        self.closed = False

    @classmethod
    def open(
        cls,
        root: Path,
        recording_id: str,
        source: str,
        *,
        create: bool,
        automatic_maintenance: bool | None = None,
    ) -> Recorder:
        identifier(recording_id, recording=True)
        identifier(source)
        require(type(create) is bool)
        auto_maint = cls.automatic_maintenance if automatic_maintenance is None else automatic_maintenance
        require(type(auto_maint) is bool)
        native = load_native()  # Missing capability must not mutate the data root.
        cls._require_capability(native)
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
            # Never create even a lock in an unmanifested pre-existing recording.
            manifest = None if create else read_json(directory / "manifest.json", limit=16_384)
            if not create:
                cls._validate_manifest(manifest, directory, recording_id, source)
                check_path(directory / "pact", directory=True)
                check_path(directory / "pact/session.pact")
                Journal(directory, manifest).read()  # Refuse non-object state before native open.
            ownership = Ownership(directory)
            recorder = cls(directory, source, ownership, automatic_maintenance=auto_maint)
            if create:
                (directory / "pact").mkdir(mode=0o700)
                sync_directory(directory)
            recorder.writer = native_call(native.open_append_writer, recorder.path,
                                          branch_id="main", derived_depth=True)
            require(getattr(recorder.writer, "capability", None) == CAPABILITY, "native_unavailable")
            required_methods = ["version", "lookup", "latest_receipt", cls.append_method, "close"]
            if not auto_maint:
                required_methods.append("set_automatic_maintenance")
            for method in required_methods:
                require(callable(getattr(recorder.writer, method, None)), "native_unavailable")
            require(str(recorder.writer.path) == str(recorder.path), "native_binding_mismatch")
            if not auto_maint:
                # Disable automatic maintenance strictly before any version/reconcile/append call.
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
                require(version["revision"] == 0 and native_call(recorder.writer.latest_receipt, source) is None,
                        "native_binding_mismatch")
                manifest = {"version": cls.manifest_version, "recording_id": recording_id, "source": source,
                            "native_path": str(recorder.path), "file_identity": version["file_identity"],
                            "branch_id": version["branch_id"]}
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

    @classmethod
    def _validate_manifest(cls, value: Any, directory: Path, recording_id: str, source: str) -> None:
        fields(value, MANIFEST_FIELDS)
        require(type(value["version"]) is int and value["version"] == cls.manifest_version, "corrupt_state")
        require(value["recording_id"] == recording_id and value["source"] == source
                and value["native_path"] == str(directory / "pact/session.pact")
                and value["branch_id"] == "main", "binding_mismatch")
        validate_version({"file_identity": value["file_identity"], "branch_id": value["branch_id"],
                          "generation": 0, "revision": 0})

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
        self._validate_manifest(manifest, self.directory, self.directory.name, self.source)
        require(manifest == self.binding, "binding_mismatch")
        require(str(self.writer.path) == str(self.path), "native_binding_mismatch")

    def _version(self, version: dict) -> None:
        validate_version(version)
        require(version["file_identity"] == self.binding["file_identity"]
                and version["branch_id"] == self.binding["branch_id"], "native_binding_mismatch")

    def _receipt(self, receipt: dict, batch: dict | None = None) -> None:
        validate_receipt(receipt)
        self._version(receipt["version"])
        require(receipt["source"] == self.source, "native_binding_mismatch")
        if batch is not None:
            require(receipt["batch_id"] == batch["batch_id"]
                    and receipt["checkpoint"] == batch["checkpoint"]
                    and receipt["row_ids"] == [row["row_id" if self.batch_field == "messages" else "record_id"]
                                               for row in batch[self.batch_field]],
                    "receipt_mismatch")
        looked_up = native_call(self.writer.lookup, self.source, receipt["batch_id"])
        validate_receipt(looked_up)
        require(looked_up == receipt, "receipt_mismatch")

    def status(self) -> dict:
        self._check()
        version = native_call(self.writer.version)
        self._version(version)
        receipt = native_call(self.writer.latest_receipt, self.source)
        if receipt is not None:
            self._receipt(receipt)
            # Receipt generation is a native transaction fact, not necessarily the
            # current file generation (the native genesis path can rewrite it).
            require(receipt["version"]["revision"] == version["revision"], "receipt_mismatch")
        else:
            # This integration owns a fresh, single-source file. A non-genesis
            # revision without its source receipt cannot establish an empty history.
            require(version["revision"] == 0, "receipt_mismatch")
        return {"version": version, "latest_receipt": receipt}

    def _pending(self) -> dict | None:
        pending = self.journal.read()
        if pending is None:
            return None
        fields(pending, {"version", "binding", "batch", "predecessor"})
        self._validate_manifest(pending["binding"], self.directory, self.directory.name, self.source)
        require(type(pending["version"]) is int and pending["version"] == 1
                and pending["binding"] == self.binding, "corrupt_state")
        validate_batch(pending["batch"])
        require(self.batch_field in pending["batch"], "binding_mismatch")
        require(pending["batch"]["source"] == self.source, "binding_mismatch")
        self._version(pending["batch"]["expected"])
        if pending["predecessor"] is not None:
            self._receipt(pending["predecessor"])
        else:
            require(pending["batch"]["expected"]["revision"] == 0, "predecessor_mismatch")
        return pending

    def prepare(self, batch: dict) -> None:
        require(not self.journal.uncertain, "storage_failure")
        batch = frozen_batch(batch)
        require(self.batch_field in batch, "binding_mismatch")
        require(batch["source"] == self.source, "binding_mismatch")
        self._version(batch["expected"])
        pending = self._pending()
        state = self.status()
        if pending is not None:
            require(encode_response(pending["batch"]) == encode_response(batch), "pending_conflict")
            return
        self.journal.save(batch, state["latest_receipt"])

    def reconcile(self) -> dict:
        require(not self.journal.uncertain, "storage_failure")
        pending = self._pending()
        require(pending is not None, "no_pending")
        state = self.status()
        batch = pending["batch"]
        found = native_call(self.writer.lookup, self.source, batch["batch_id"])
        if found is None:
            require(state["version"] == batch["expected"]
                    and state["latest_receipt"] == pending["predecessor"], "predecessor_mismatch")
            predecessor = pending["predecessor"]
            checkpoint = predecessor["checkpoint"] if predecessor is not None else None
            require(batch["previous_checkpoint"] == checkpoint, "predecessor_mismatch")
        else:
            self._receipt(found, batch)
        # Lookup alone cannot prove the frozen payload. Only native exact resubmit
        # compares its request digest, including all parts, aux, and ordered rows.
        result = native_call(getattr(self.writer, self.append_method), batch)
        # A successful native append may replace its own file (genesis/maintenance).
        # Refuse outside replacement before the call; capture native's target after.
        target = check_path(self.path, private=False)
        if os.name == "posix":
            require(target.st_uid == os.getuid(), "unsafe_path")
        self._version(native_call(self.writer.version))
        require(str(self.writer.path) == str(self.path), "native_binding_mismatch")
        # Native replacement can reset mode bits; this is our already-owned target,
        # with type/link/file binding checked before restoring private permissions.
        os.chmod(self.path, 0o600)
        info = check_path(self.path)
        self.file_stat = (info.st_dev, info.st_ino)
        fields(result, {"status", "receipt"})
        require(type(result["status"]) is str and result["status"] in ("committed", "already_committed"),
                "receipt_mismatch")
        require((found is None and result["status"] == "committed")
                or (found is not None and result["status"] == "already_committed"), "receipt_mismatch")
        receipt = result["receipt"]
        self._receipt(receipt, batch)
        if found is not None:
            require(receipt == found, "receipt_mismatch")
        after = self.status()
        if result["status"] == "committed":
            require(after["latest_receipt"] == receipt
                    and after["version"]["revision"] == receipt["version"]["revision"], "receipt_mismatch")
            require(receipt["version"]["revision"] == batch["expected"]["revision"] + 1, "receipt_mismatch")
        else:
            require(after == state, "receipt_mismatch")
        # Check the bounded response before removing the only pending recovery fact.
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


class EvidenceRecorder(Recorder):
    """Neutral evidence only; never adopts a message recorder's manifest."""

    manifest_version = 2
    batch_field = "records"
    append_method = "append_extensions"

    @classmethod
    def _require_capability(cls, native: Any) -> None:
        require(getattr(native, "PACT_APPEND_EXTENSIONS_CAPABILITY", None)
                == "pact.append.extensions.v1", "native_unavailable")
