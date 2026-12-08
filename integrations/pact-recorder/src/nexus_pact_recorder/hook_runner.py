# SPDX-License-Identifier: Apache-2.0
"""SDK output-hook callback in a dedicated, Gateway-owned native process.

Only this process imports the native writer. Core never waits on its receipt;
the SDK callback's continue result means this observation (or batch) was
recorded, not that Core stored it or a provider/tool succeeded.
"""

from __future__ import annotations

import argparse
from collections import OrderedDict
from collections.abc import Mapping
import json
import os
from pathlib import Path
import sys
from typing import Any

# Absolute imports also support the SDK's runpy-loaded packaged callback script.
from nexus_pact_recorder.hook_codec import (
    PROTOCOL, agent_recording_identity, validate_event,
)
from nexus_pact_recorder.hook_storage import (
    AgentHookRecorder, DEFAULT_MAX_SEGMENT_BYTES, DEFAULT_MAX_SEGMENTS,
)
from nexus_pact_recorder.pipeline_codec import _token, validate_binding
from nexus_pact_recorder.protocol import checkpoint as validate_checkpoint, require, validate_receipt

BATCH_PROTOCOL = "nexus.processing.batch/v1"
CONTROL_PROTOCOL = "nexus.processing.control/v1"
DEFAULT_MAX_OPEN_LANES = 24
MIN_CLI_OPEN_LANES = 16
MAX_CLI_OPEN_LANES = 32


def _plain(value):
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if type(value) is tuple:
        return [_plain(item) for item in value]
    return value


class HookLaneRecorder:
    """Single-threaded LRU pool of open per-agent AgentHookRecorders (default 24, bounded 16-32)."""

    def __init__(
        self,
        root: Path,
        gateway: str,
        generation: str,
        *,
        max_open_lanes: int = DEFAULT_MAX_OPEN_LANES,
        max_segment_bytes: int | None = DEFAULT_MAX_SEGMENT_BYTES,
        max_segments: int | None = DEFAULT_MAX_SEGMENTS,
    ):
        require(root.is_absolute() and ".." not in root.parts, "unsafe_path")
        validate_binding({"gateway": gateway, "agentId": "configuration", "sessionId": "configuration"})
        _token(generation)
        require(type(max_open_lanes) is int and 1 <= max_open_lanes <= MAX_CLI_OPEN_LANES)
        require(max_segment_bytes is None or (type(max_segment_bytes) is int and max_segment_bytes >= 1024))
        require(max_segments is None or (type(max_segments) is int and max_segments >= 1))
        self.root, self.gateway, self.generation = root, gateway, generation
        self.max_open_lanes = max_open_lanes
        self.max_segment_bytes = max_segment_bytes
        self.max_segments = max_segments
        self._lanes: OrderedDict[str, AgentHookRecorder] = OrderedDict()
        self.closed = False

    @property
    def lane(self) -> AgentHookRecorder | None:
        """Most recently used open agent writer, or None when no agents are open."""
        if not self._lanes:
            return None
        return next(reversed(self._lanes.values()))

    @property
    def open_lane_count(self) -> int:
        return len(self._lanes)

    def _lane_key(self, binding: dict) -> str:
        return binding["agentId"]

    def _close_writer(self, writer: AgentHookRecorder) -> None:
        try:
            writer.close()
        except BaseException:
            self.closed = True  # An unjoined writer can never authorize another lane.
            raise

    def _release_lane(self, key: str) -> None:
        writer = self._lanes.pop(key, None)
        if writer is not None:
            self._close_writer(writer)

    def release_agent(self, agent_id: str) -> bool:
        """Close and release one open per-agent writer so off-path maintenance can run."""
        require(not self.closed, "closed")
        _token(agent_id)
        writer = self._lanes.pop(agent_id, None)
        if writer is None:
            return False
        self._close_writer(writer)
        return True

    def _release_all(self) -> None:
        first_error: BaseException | None = None
        while self._lanes:
            _, writer = self._lanes.popitem(last=False)
            try:
                writer.close()
            except BaseException as error:
                self.closed = True
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error

    def _acquire(self, binding: dict) -> tuple[str, AgentHookRecorder]:
        key = self._lane_key(binding)
        cached = self._lanes.get(key)
        if cached is not None:
            self._lanes.move_to_end(key)
            return key, cached
        if len(self._lanes) >= self.max_open_lanes:
            _, evicted = self._lanes.popitem(last=False)
            self._close_writer(evicted)
        target = self.root / agent_recording_identity(self.gateway, binding["agentId"])
        # AgentEvidenceRecorder reconciles its own frozen pending batch before
        # admitting this event. No external cursor, queue or replay exists.
        writer = AgentHookRecorder.open(
            self.root,
            self.gateway,
            binding["agentId"],
            self.generation,
            create=not target.exists() and not target.is_symlink(),
        )
        self._lanes[key] = writer
        return key, writer

    def _observed_from_hook(self, hook) -> tuple[dict, dict]:
        require(hook.protocol == "nexus.processing/v1" and hook.event == "agent.output"
                and hook.generation == self.generation, "binding_mismatch")
        observed = {"protocol": PROTOCOL, "invocationId": hook.invocation_id,
                    "binding": _plain(hook.binding), "document": _plain(hook.document)}
        binding = {"gateway": self.gateway, "agentId": observed["binding"]["agentId"],
                   "sessionId": observed["binding"]["sessionId"]}
        observed = validate_event(observed, binding)
        return binding, observed

    def observe(self, hook):
        require(not self.closed, "closed")
        binding, observed = self._observed_from_hook(hook)
        key = self._lane_key(binding)
        try:
            _, writer = self._acquire(binding)
            result = writer.record(binding, observed)
            validate_receipt(result["receipt"])
            require(result["status"] in ("committed", "already_committed"), "receipt_mismatch")
        except BaseException:
            self._release_lane(key)
            raise  # SDK returns a bounded failure, never an implicit continue.
        return hook.continue_()

    def observe_batch(self, hooks: list, *, checkpoint: str | None = None) -> dict:
        require(not self.closed, "closed")
        require(type(hooks) is list and len(hooks) > 0)
        validate_checkpoint(checkpoint)
        binding: dict | None = None
        observed_events: list[dict] = []
        for hook in hooks:
            item_binding, observed = self._observed_from_hook(hook)
            if binding is None:
                binding = item_binding
            else:
                require(item_binding == binding, "binding_mismatch")
            observed_events.append(observed)
        assert binding is not None
        key = self._lane_key(binding)
        try:
            _, writer = self._acquire(binding)
            result = writer.record_batch(binding, observed_events, checkpoint=checkpoint)
            validate_receipt(result["receipt"])
            require(result["status"] in ("committed", "already_committed"), "receipt_mismatch")
        except BaseException:
            self._release_lane(key)
            raise
        return {"action": "continue", "count": len(hooks)}

    def close(self):
        self.closed = True
        self._release_all()


_owner: HookLaneRecorder | None = None


def _register():
    from egregore_nexus.hooks import output_hook
    require(_owner is not None, "not_started")
    output_hook(_owner.observe)


def _write_all(protocol_fd: int, output: bytes) -> None:
    view = memoryview(output)
    while view:
        written = os.write(protocol_fd, view)
        view = view[written:]


def _handle_single(request: dict, generation: str, owner: HookLaneRecorder) -> dict:
    from egregore_nexus.hooks.events import HookEvent, encode_frame, parse_request
    from egregore_nexus.hooks.runner import _validate_result

    identity = {key: request.get(key) for key in ("protocol", "requestId", "invocationId", "generation")}
    try:
        parse_request(request)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_request"}}
    if request["generation"] != generation:
        return {**identity, "error": {"code": "identity_mismatch"}}
    event = HookEvent.from_request(request)
    try:
        result = owner.observe(event)
    except BaseException:
        return {**identity, "error": {"code": "unavailable"}}
    try:
        value = _validate_result(event, result)
        response = {**identity, "result": value}
        encode_frame(response)
        return response
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_result"}}


def _handle_batch(request: dict, generation: str, owner: HookLaneRecorder) -> dict:
    from egregore_nexus.hooks.events import HookEvent, encode_frame, parse_request, _token as sdk_token

    identity = {key: request.get(key) for key in ("protocol", "requestId", "generation")}
    allowed_keys = {"protocol", "requestId", "generation", "events"}
    optional_keys = {"checkpoint"}
    req_keys = set(request.keys())
    if not allowed_keys.issubset(req_keys) or not req_keys.issubset(allowed_keys | optional_keys):
        return {**identity, "error": {"code": "invalid_request"}}
    try:
        sdk_token(request["requestId"])
        sdk_token(request["generation"])
    except (ValueError, TypeError):
        return {**identity, "error": {"code": "invalid_request"}}
    if request["generation"] != generation:
        return {**identity, "error": {"code": "identity_mismatch"}}
    checkpoint = request.get("checkpoint")
    if checkpoint is not None:
        try:
            validate_checkpoint(checkpoint)
        except Exception:
            return {**identity, "error": {"code": "invalid_request"}}
    events = request.get("events")
    if type(events) is not list or len(events) == 0:
        return {**identity, "error": {"code": "invalid_request"}}
    hook_events: list[Any] = []
    for item in events:
        if type(item) is not dict:
            return {**identity, "error": {"code": "invalid_request"}}
        try:
            parse_request(item)
        except (ValueError, TypeError, OverflowError, RecursionError):
            return {**identity, "error": {"code": "invalid_request"}}
        if item["generation"] != generation:
            return {**identity, "error": {"code": "identity_mismatch"}}
        hook_events.append(HookEvent.from_request(item))
    try:
        result = owner.observe_batch(hook_events, checkpoint=checkpoint)
    except BaseException:
        return {**identity, "error": {"code": "unavailable"}}
    response = {**identity, "result": result}
    try:
        encode_frame(response)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_result"}}
    return response


def _handle_control(request: dict, generation: str, owner: HookLaneRecorder) -> dict:
    from egregore_nexus.hooks.events import encode_frame, _token as sdk_token

    identity = {key: request.get(key) for key in ("protocol", "requestId", "generation")}
    if set(request.keys()) != {"protocol", "requestId", "generation", "op", "agentId"}:
        return {**identity, "error": {"code": "invalid_request"}}
    try:
        sdk_token(request["requestId"])
        sdk_token(request["generation"])
        _token(request["agentId"])
    except (ValueError, TypeError, Exception):
        return {**identity, "error": {"code": "invalid_request"}}
    if request["generation"] != generation:
        return {**identity, "error": {"code": "identity_mismatch"}}
    if request["op"] != "release_agent":
        return {**identity, "error": {"code": "invalid_request"}}
    try:
        released = owner.release_agent(request["agentId"])
    except BaseException:
        return {**identity, "error": {"code": "unavailable"}}
    response = {**identity, "result": {"action": "continue", "released": released}}
    try:
        encode_frame(response)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_result"}}
    return response


def _serve(generation: str, protocol_fd: int, owner: HookLaneRecorder) -> int:
    from egregore_nexus.hooks.events import MAX_FRAME_BYTES, encode_frame
    from egregore_nexus.hooks.runner import _integer, _pairs

    while True:
        frame = sys.stdin.buffer.readline(MAX_FRAME_BYTES + 1)
        if not frame:
            return 0
        if len(frame) > MAX_FRAME_BYTES or not frame.endswith(b"\n"):
            return 1
        try:
            request = json.loads(
                frame.decode("utf-8", errors="strict"),
                object_pairs_hook=_pairs,
                parse_int=_integer,
                parse_constant=lambda _: (_ for _ in ()).throw(ValueError("invalid JSON")),
            )
            if type(request) is not dict:
                return 1
            proto = request.get("protocol")
            if proto == BATCH_PROTOCOL:
                response = _handle_batch(request, generation, owner)
            elif proto == CONTROL_PROTOCOL:
                response = _handle_control(request, generation, owner)
            else:
                response = _handle_single(request, generation, owner)
            output = encode_frame(response)
        except (ValueError, TypeError, OverflowError, RecursionError):
            return 1
        _write_all(protocol_fd, output)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--gateway", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--max-open-lanes", type=int, default=DEFAULT_MAX_OPEN_LANES)
    parser.add_argument("--max-segment-bytes", type=int, default=DEFAULT_MAX_SEGMENT_BYTES)
    parser.add_argument("--max-segments", type=int, default=DEFAULT_MAX_SEGMENTS)
    args = parser.parse_args()
    if not (MIN_CLI_OPEN_LANES <= args.max_open_lanes <= MAX_CLI_OPEN_LANES):
        parser.error(f"--max-open-lanes must be between {MIN_CLI_OPEN_LANES} and {MAX_CLI_OPEN_LANES}")
    if args.max_segment_bytes is not None and args.max_segment_bytes < 1024:
        parser.error("--max-segment-bytes must be >= 1024")
    if args.max_segments is not None and args.max_segments < 1:
        parser.error("--max-segments must be >= 1")

    from nexus_pact_recorder import hook_runner as configured
    # Preserve an independent protocol fd before any native code runs.
    protocol_fd = os.dup(1)
    os.set_inheritable(protocol_fd, False)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    exit_code = 1
    try:
        configured._owner = HookLaneRecorder(
            args.root,
            args.gateway,
            args.generation,
            max_open_lanes=args.max_open_lanes,
            max_segment_bytes=args.max_segment_bytes,
            max_segments=args.max_segments,
        )
        exit_code = _serve(args.generation, protocol_fd, configured._owner)
    except BaseException:
        sys.stderr.write("hook recorder unavailable\n")
        exit_code = 1
    finally:
        if configured._owner is not None:
            try:
                configured._owner.close()
            except BaseException:
                sys.stderr.write("hook recorder unavailable\n")
                exit_code = 1
            finally:
                configured._owner = None
        os.close(protocol_fd)
    return exit_code


if __name__ == "__nexus_hook__":
    from nexus_pact_recorder.hook_runner import _register
    _register()
elif __name__ == "__main__":
    raise SystemExit(main())
