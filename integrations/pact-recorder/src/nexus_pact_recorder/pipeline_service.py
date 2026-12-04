# SPDX-License-Identifier: Apache-2.0
"""Direct optional destination. Private requests only; no SDK stream or agent control."""

from __future__ import annotations

import argparse
from copy import deepcopy
from pathlib import Path
import sys

from .protocol import (
    MAX_FRAME_BYTES, RecorderError, decode_json, encode_response, fields,
    identifier, require, response, validate_receipt,
)


def wire_receipt(receipt: dict | None) -> dict | None:
    """Keep native u64 version coordinates exact across JSON/JavaScript."""
    if receipt is None:
        return None
    validate_receipt(receipt)
    result = deepcopy(receipt)
    for field in ("generation", "revision"):
        result["version"][field] = str(result["version"][field])
    return result


class PipelineService:
    def __init__(self, root: Path, *, read_only: bool = False):
        self.root = root
        self.read_only = read_only
        self.pipeline = None
        self.binding = None
        self.destination = None
        self.closed = False
        self.error = None

    def request(self, request: dict) -> dict:
        require(not self.closed and type(request) is dict)
        require(type(request.get("version")) is int and request["version"] == 1)
        identifier(request.get("request_id"))
        op = request.get("op")
        common = {"version", "request_id", "op"}
        if op == "history" and self.read_only:
            fields(request, common | {"binding", "destination", "query"})
            from .pipeline_history import read_history
            return read_history(self.root, request["binding"], request["destination"], request["query"])
        require(not self.read_only, "read_only")
        if op == "open":
            fields(request, common | {"binding", "destination"})
            require(self.pipeline is None, "already_started")
            from .pipeline import Pipeline
            from .pipeline_codec import recording_identity
            binding, destination = deepcopy(request["binding"]), deepcopy(request["destination"])
            target = self.root / recording_identity(binding, destination["identity"])
            pipeline = Pipeline.open(self.root, binding, destination,
                                     create=not target.exists() and not target.is_symlink())
            self.pipeline, self.binding, self.destination = pipeline, binding, destination
            return {"binding": deepcopy(binding), "destination": deepcopy(destination)}
        if op == "close":
            fields(request, common)
            self.close()
            return {"closed": True}
        require(self.pipeline is not None, "not_started")
        if op == "status":
            fields(request, common)
            durable = self.pipeline.status()
            return {"version": 1, "binding": deepcopy(self.binding),
                    "destination": deepcopy(self.destination),
                    "state": "error" if self.error else "recording", "error": self.error,
                    "receiptEncoding": "native-u64-decimal/v1",
                    "receipt": wire_receipt(durable["latest_receipt"])}
        if op == "history":
            fields(request, common | {"query"})
            from .pipeline_history import read_history
            return read_history(self.root, self.binding, self.destination, request["query"])
        if op == "process":
            fields(request, common | {"handoff"})
            # The supervisor closes/joins a failed worker before delivering its
            # unchanged owned handoff again. Never guess whether a write happened.
            require(self.error is None, "reopen_required")
            try:
                result = self.pipeline.process(request["handoff"])
                validate_receipt(result["receipt"])
                require(result["status"] in ("committed", "already_committed"), "receipt_mismatch")
            except RecorderError as error:
                self.error = error.code
                raise
            # PACT evidence stays integration-internal. This reply is only the
            # optional executor's completion; it never gates a Core write.
            return {"handoffId": request["handoff"]["handoffId"], "committed": True}
        raise RecorderError("invalid_request")

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if self.pipeline is not None:
            self.pipeline.close()


def serve(root: Path, read_only: bool) -> int:
    service = PipelineService(root, read_only=read_only)
    try:
        while not service.closed:
            raw = sys.stdin.buffer.readline(MAX_FRAME_BYTES + 1)
            if not raw:
                break
            if len(raw) > MAX_FRAME_BYTES or not raw.endswith(b"\n"):
                return 2
            request_id = None
            try:
                request = decode_json(raw)
                if type(request) is dict:
                    identifier(request.get("request_id"))
                    request_id = request["request_id"]
                value = response(request_id, result=service.request(request))
                wire = encode_response(value)
            except RecorderError as error:
                wire = encode_response(response(request_id, error=error))
            except Exception:
                wire = encode_response(response(request_id, error=RecorderError("recorder_failure")))
            sys.stdout.buffer.write(wire)
            sys.stdout.buffer.flush()
            if read_only:
                break
        return 0
    finally:
        service.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--read-only", action="store_true")
    args = parser.parse_args()
    if not args.root.is_absolute() or ".." in args.root.parts:
        parser.error("--root must be an absolute private directory")
    if args.read_only and sys.platform.startswith("linux"):
        import resource
        import signal
        resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
        resource.setrlimit(resource.RLIMIT_CPU, (30, 30))
        signal.alarm(35)
    return serve(args.root, args.read_only)


if __name__ == "__main__":
    raise SystemExit(main())
