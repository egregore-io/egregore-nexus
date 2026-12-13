# SPDX-License-Identifier: Apache-2.0
"""One bounded read-only hook history/status request; no SDK or writer startup."""

import argparse
from pathlib import Path
import sys

from .hook_history import read_gaps, read_history, read_status
from .protocol import MAX_FRAME_BYTES, RecorderError, decode_json, encode_response, fields, identifier, require, response


class HookService:
    def __init__(self, root: Path):
        self.root = root

    def request(self, request: dict) -> dict:
        require(type(request) is dict and type(request.get("version")) is int and request["version"] == 1)
        identifier(request.get("request_id"))
        op = request.get("op")
        require(type(op) is str and op in ("history", "status", "gaps"), "read_only")
        fields(request, {"version", "request_id", "op", "binding"} | ({"query"} if op == "history" else set()))
        if op == "history":
            return read_history(self.root, request["binding"], request["query"])
        if op == "gaps":
            return read_gaps(self.root, request["binding"])
        return read_status(self.root, request["binding"])


def serve(root: Path) -> int:
    raw = sys.stdin.buffer.readline(MAX_FRAME_BYTES + 1)
    if not raw:
        return 0
    if len(raw) > MAX_FRAME_BYTES or not raw.endswith(b"\n"):
        return 2
    identity = None
    try:
        request = decode_json(raw)
        if type(request) is dict:
            identifier(request.get("request_id"))
            identity = request["request_id"]
        wire = encode_response(response(identity, result=HookService(root).request(request)))
    except RecorderError as error:
        wire = encode_response(response(identity, error=error))
    except Exception:
        wire = encode_response(response(identity, error=RecorderError("recorder_failure")))
    sys.stdout.buffer.write(wire)
    sys.stdout.buffer.flush()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--read-only", action="store_true", required=True)
    args = parser.parse_args()
    if not args.root.is_absolute() or ".." in args.root.parts:
        parser.error("--root must be an absolute private directory")
    if sys.platform.startswith("linux"):
        import resource
        import signal
        resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
        resource.setrlimit(resource.RLIMIT_CPU, (30, 30))
        signal.alarm(35)
    return serve(args.root)


if __name__ == "__main__":
    raise SystemExit(main())
