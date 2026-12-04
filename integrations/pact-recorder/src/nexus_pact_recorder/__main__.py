# SPDX-License-Identifier: Apache-2.0
"""Supervisor-owned JSONL subprocess; stdout is exclusively protocol output."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

from .protocol import RecorderError, encode_response, parse_request, read_frame, require, response


def main() -> int:
    parser = argparse.ArgumentParser(description="Optional Gateway PACT batch recorder")
    parser.add_argument("--root", required=True, type=Path, help="Trusted absolute recording directory")
    args = parser.parse_args()
    # No native import, directories, or locks until after argument/help processing.
    from .native import Recorder

    recorder = None
    opened = False
    try:
        while True:
            request_id = None
            terminate = False
            try:
                raw = read_frame(sys.stdin.buffer)
                if not raw:
                    break
                request = parse_request(raw)
                request_id = request["request_id"]
                op = request["op"]
                if op == "open":
                    require(not opened, "already_opened")
                    recorder = Recorder.open(args.root, request["recording_id"], request["source"], create=request["create"])
                    opened = True
                    result = recorder.status()
                else:
                    require(recorder is not None, "not_open")
                    if op == "append":
                        result = recorder.append(request["batch"])
                    elif op == "status":
                        result = recorder.status()
                    else:
                        recorder.close()
                        result = None
                        terminate = True
                output = encode_response(response(request_id, result=result))
            except RecorderError as error:
                output = encode_response(response(request_id, error=error))
                terminate = error.code == "frame_too_large"
            except Exception:
                output = encode_response(response(request_id, error=RecorderError("recorder_failure", "Recorder operation failed.")))
            sys.stdout.buffer.write(output)
            sys.stdout.buffer.flush()
            if terminate:
                break
    except (BrokenPipeError, OSError):
        return 1
    finally:
        if recorder is not None:
            try:
                recorder.close()
            except Exception:
                pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
