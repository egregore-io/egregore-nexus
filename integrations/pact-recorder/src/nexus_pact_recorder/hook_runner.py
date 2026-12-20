# SPDX-License-Identifier: Apache-2.0
"""SDK output-hook callback in a dedicated, Gateway-owned native process.

Only this process imports the native writer. Core never waits on its receipt;
the SDK callback's continue result means this observation (or batch) was
recorded, not that Core stored it or a provider/tool succeeded.
"""

from __future__ import annotations

import argparse
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time
from typing import Any

# Absolute imports also support the SDK's runpy-loaded packaged callback script.
from nexus_pact_recorder.delivery_notify import (
    PactDeliveryNotifier,
    extract_user_input_notifications,
)
from nexus_pact_recorder.gap_codec import validate_gap
from nexus_pact_recorder.hook_codec import (
    PROTOCOL, agent_recording_identity, validate_event,
)
from nexus_pact_recorder.hook_storage import (
    AgentHookRecorder, DEFAULT_MAX_SEGMENT_BYTES, DEFAULT_MAX_SEGMENTS,
)
from nexus_pact_recorder.pipeline_codec import _token, validate_binding
from nexus_pact_recorder.protocol import (
    RecorderError, checkpoint as validate_checkpoint, identifier, require, validate_receipt,
)

BATCH_PROTOCOL = "nexus.processing.batch/v1"
GAP_PROTOCOL = "nexus.recording.gap/v1"
GAP_REFILL_PROTOCOL = "nexus.recording.gap_refill/v1"
DEFAULT_MAX_OPEN_LANES = 24
MIN_CLI_OPEN_LANES = 16
MAX_CLI_OPEN_LANES = 32

DEFAULT_MAINTENANCE_ENABLED = True
DEFAULT_MAINTENANCE_MIN_COMMITS = 64
DEFAULT_MAINTENANCE_IDLE_SECS = 30.0
DEFAULT_MAINTENANCE_MIN_INTERVAL_SECS = 60.0
DEFAULT_MAINTENANCE_TIMEOUT_SECS = 300.0
DEFAULT_MAINTENANCE_POLL_INTERVAL_SECS = 1.0
DEFAULT_MAINTENANCE_PREEMPT_WAIT_SECS = 0.25
_MAX_TRACKED_MAINTENANCE_AGENTS = 4096
_MAX_MAINTENANCE_STDOUT_BYTES = 65_536


def _plain(value):
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if type(value) is tuple:
        return [_plain(item) for item in value]
    return value


def _terminate_and_wait(proc: Any, *, grace_secs: float = 0.5) -> None:
    """Stop an off-path maintenance subprocess and await its exit before returning."""
    try:
        if proc.poll() is None:
            try:
                proc.terminate()
            except OSError:
                pass
            try:
                proc.wait(timeout=grace_secs)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                except OSError:
                    pass
                proc.wait()
        else:
            proc.wait()
    finally:
        stdout = getattr(proc, "stdout", None)
        if stdout is not None:
            try:
                stdout.close()
            except OSError:
                pass


@dataclass
class _AgentMaintenanceState:
    commits: int = 0
    last_write_ts: float = 0.0
    last_run_ts: float | None = None


@dataclass
class _ActiveMaintenance:
    agent_id: str
    recording_id: str
    proc: Any
    started_ts: float


def _default_spawn_maintenance(cmd: list[str]) -> subprocess.Popen[bytes]:
    # Stay in hook_runner's process group (no start_new_session) so Gateway's
    # group-kill shutdown also reaps any in-flight maintenance subprocess.
    return subprocess.Popen(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        close_fds=True,
    )


class OffPathMaintenanceManager:
    """Worker-internal scheduler that runs PACT `maintain()` in a separate child process.

    Never executes compaction synchronously on the live write path and never blocks
    `hook_runner`'s stdin loop. Tracks per-agent commits in memory, releases only the
    selected idle agent's writer, spawns `nexus_pact_recorder.hook_maintenance` with
    global concurrency 1, and only resets the agent's commit counter when the child
    exits 0 with `status == "maintained"`.
    """

    def __init__(
        self,
        root: Path,
        gateway: str,
        *,
        enabled: bool = DEFAULT_MAINTENANCE_ENABLED,
        min_commits: int = DEFAULT_MAINTENANCE_MIN_COMMITS,
        idle_secs: float = DEFAULT_MAINTENANCE_IDLE_SECS,
        min_interval_secs: float = DEFAULT_MAINTENANCE_MIN_INTERVAL_SECS,
        timeout_secs: float = DEFAULT_MAINTENANCE_TIMEOUT_SECS,
        clock: Callable[[], float] = time.monotonic,
        spawn: Callable[[list[str]], Any] = _default_spawn_maintenance,
    ):
        require(type(enabled) is bool)
        require(type(min_commits) is int and min_commits >= 1)
        require(isinstance(idle_secs, (int, float)) and not isinstance(idle_secs, bool) and idle_secs >= 0)
        require(
            isinstance(min_interval_secs, (int, float))
            and not isinstance(min_interval_secs, bool)
            and min_interval_secs >= 0
        )
        require(isinstance(timeout_secs, (int, float)) and not isinstance(timeout_secs, bool) and timeout_secs > 0)
        self.root = root
        self.gateway = gateway
        self.enabled = enabled
        self.min_commits = min_commits
        self.idle_secs = float(idle_secs)
        self.min_interval_secs = float(min_interval_secs)
        self.timeout_secs = float(timeout_secs)
        self._clock = clock
        self._spawn = spawn
        self._states: dict[str, _AgentMaintenanceState] = {}
        self._active: _ActiveMaintenance | None = None
        self._closed = False

    @property
    def maintaining_agent_id(self) -> str | None:
        return self._active.agent_id if self._active is not None else None

    def note_commit(self, agent_id: str) -> None:
        now = self._clock()
        state = self._states.get(agent_id)
        if state is None:
            if len(self._states) >= _MAX_TRACKED_MAINTENANCE_AGENTS:
                evict_key = min(self._states, key=lambda key: (self._states[key].commits > 0, self._states[key].last_write_ts))
                if self._active is None or evict_key != self._active.agent_id:
                    self._states.pop(evict_key, None)
            state = _AgentMaintenanceState()
            self._states[agent_id] = state
        state.commits += 1
        state.last_write_ts = now

    def note_activity(self, agent_id: str) -> None:
        state = self._states.get(agent_id)
        if state is not None:
            state.last_write_ts = self._clock()

    def _read_child_status(self, proc: Any, returncode: int) -> str | None:
        raw = b""
        stdout = getattr(proc, "stdout", None)
        if stdout is not None:
            try:
                raw = stdout.read(_MAX_MAINTENANCE_STDOUT_BYTES) or b""
            except OSError:
                raw = b""
            finally:
                try:
                    stdout.close()
                except OSError:
                    pass
        if returncode != 0 or not raw:
            return None
        try:
            parsed = json.loads(raw.decode("utf-8", errors="strict"))
        except (UnicodeDecodeError, ValueError):
            return None
        if type(parsed) is not dict:
            return None
        status = parsed.get("status")
        return status if type(status) is str else None

    def poll(self) -> dict[str, str] | None:
        active = self._active
        if active is None:
            return None
        returncode = active.proc.poll()
        now = self._clock()
        if returncode is None:
            if now - active.started_ts >= self.timeout_secs:
                _terminate_and_wait(active.proc)
                state = self._states.get(active.agent_id)
                if state is not None:
                    state.last_run_ts = self._clock()
                self._active = None
                return {"agent_id": active.agent_id, "status": "timeout"}
            return None
        active.proc.wait()
        status = self._read_child_status(active.proc, returncode)
        state = self._states.get(active.agent_id)
        if state is not None:
            state.last_run_ts = now
            if returncode == 0 and status == "maintained":
                state.commits = 0
        self._active = None
        return {"agent_id": active.agent_id, "status": status or "error"}

    def maybe_schedule(self, release_agent: Callable[[str], bool]) -> str | None:
        if not self.enabled or self._closed:
            return None
        self.poll()
        if self._active is not None:
            return None
        now = self._clock()
        eligible: list[tuple[float, str]] = []
        for agent_id, state in self._states.items():
            if state.commits < self.min_commits:
                continue
            if now - state.last_write_ts < self.idle_secs:
                continue
            if state.last_run_ts is not None and (now - state.last_run_ts) < self.min_interval_secs:
                continue
            eligible.append((state.last_write_ts, agent_id))
        if not eligible:
            return None
        eligible.sort()
        agent_id = eligible[0][1]
        recording_id = agent_recording_identity(self.gateway, agent_id)
        release_agent(agent_id)
        py_flag = "-I" if sys.flags.isolated else "-B"
        cmd = [
            sys.executable,
            py_flag,
            "-m",
            "nexus_pact_recorder.hook_maintenance",
            "--root",
            str(self.root),
            "--recording-id",
            recording_id,
        ]
        try:
            proc = self._spawn(cmd)
        except OSError:
            state = self._states.get(agent_id)
            if state is not None:
                state.last_run_ts = now
            return None
        self._active = _ActiveMaintenance(
            agent_id=agent_id,
            recording_id=recording_id,
            proc=proc,
            started_ts=now,
        )
        return agent_id

    def preempt(
        self,
        agent_id: str,
        *,
        wait_secs: float = DEFAULT_MAINTENANCE_PREEMPT_WAIT_SECS,
    ) -> dict[str, str] | None:
        """Yield an in-flight off-path maintenance child when live writes resume for `agent_id`.

        Gives a nearly-finished child a brief bounded wait so completed work is not
        wasted, then terminates and reaps it cleanly so `ownership.sqlite3` is
        released without failing the live write. Preserves the agent's commit
        counter and updates `last_run_ts` so maintenance retries later when idle.
        """
        self.poll()
        active = self._active
        if active is None or active.agent_id != agent_id:
            return None
        if wait_secs > 0:
            try:
                active.proc.wait(timeout=wait_secs)
            except subprocess.TimeoutExpired:
                pass
            except OSError:
                pass
            else:
                outcome = self.poll()
                if outcome is not None:
                    return outcome
        active = self._active
        if active is None or active.agent_id != agent_id:
            return None
        _terminate_and_wait(active.proc)
        state = self._states.get(active.agent_id)
        if state is not None:
            state.last_run_ts = self._clock()
        self._active = None
        return {"agent_id": active.agent_id, "status": "preempted"}

    def close(self) -> None:
        self._closed = True
        active, self._active = self._active, None
        if active is not None:
            _terminate_and_wait(active.proc)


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
        maintenance_enabled: bool = DEFAULT_MAINTENANCE_ENABLED,
        maintenance_min_commits: int = DEFAULT_MAINTENANCE_MIN_COMMITS,
        maintenance_idle_secs: float = DEFAULT_MAINTENANCE_IDLE_SECS,
        maintenance_min_interval_secs: float = DEFAULT_MAINTENANCE_MIN_INTERVAL_SECS,
        maintenance_timeout_secs: float = DEFAULT_MAINTENANCE_TIMEOUT_SECS,
        maintenance_clock: Callable[[], float] = time.monotonic,
        maintenance_spawn: Callable[[list[str]], Any] = _default_spawn_maintenance,
        delivery_notifier: PactDeliveryNotifier | None = None,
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
        self._maintenance = OffPathMaintenanceManager(
            root,
            gateway,
            enabled=maintenance_enabled,
            min_commits=maintenance_min_commits,
            idle_secs=maintenance_idle_secs,
            min_interval_secs=maintenance_min_interval_secs,
            timeout_secs=maintenance_timeout_secs,
            clock=maintenance_clock,
            spawn=maintenance_spawn,
        )
        self._delivery_notifier = (
            delivery_notifier if delivery_notifier is not None else PactDeliveryNotifier()
        )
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

    def poll_maintenance(self) -> dict[str, str] | None:
        return self._maintenance.poll()

    def maybe_schedule_maintenance(self) -> str | None:
        if self.closed:
            return None
        return self._maintenance.maybe_schedule(self.release_agent)

    def preempt_maintenance(
        self,
        agent_id: str,
        *,
        wait_secs: float = DEFAULT_MAINTENANCE_PREEMPT_WAIT_SECS,
    ) -> dict[str, str] | None:
        if self.closed:
            return None
        return self._maintenance.preempt(agent_id, wait_secs=wait_secs)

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
        self._maintenance.poll()
        if self._maintenance.maintaining_agent_id == key:
            raise RecorderError("recording_locked")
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

    def _notify_committed_user_inputs(self, binding: dict, observed_events: list[dict]) -> None:
        try:
            notifications = extract_user_input_notifications(binding, observed_events)
            for payload in notifications:
                self._delivery_notifier.notify(payload)
        except BaseException:
            # Delivery confirmation notification is best-effort and must never affect recording.
            pass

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
        self._notify_committed_user_inputs(binding, [observed])
        if result["status"] == "committed":
            self._maintenance.note_commit(key)
        else:
            self._maintenance.note_activity(key)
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
        self._notify_committed_user_inputs(binding, observed_events)
        if result["status"] == "committed":
            self._maintenance.note_commit(key)
        else:
            self._maintenance.note_activity(key)
        return {"action": "continue", "count": len(hooks)}

    def record_gap(self, binding: dict, gap: dict, *, checkpoint: str | None = None) -> dict:
        require(not self.closed, "closed")
        validate_checkpoint(checkpoint)
        require(type(binding) is dict and set(binding.keys()) == {"agentId", "sessionId"})
        full_binding = {
            "gateway": self.gateway,
            "agentId": binding["agentId"],
            "sessionId": binding["sessionId"],
        }
        validate_binding(full_binding)
        normalized_gap = validate_gap(gap)
        key = self._lane_key(full_binding)
        try:
            _, writer = self._acquire(full_binding)
            result = writer.record_gap(full_binding, normalized_gap, checkpoint=checkpoint)
            validate_receipt(result["receipt"])
            require(result["status"] in ("committed", "already_committed"), "receipt_mismatch")
        except BaseException:
            self._release_lane(key)
            raise
        if result["status"] == "committed":
            self._maintenance.note_commit(key)
        else:
            self._maintenance.note_activity(key)
        return {
            "action": "continue",
            "status": result["status"],
            "gapId": normalized_gap["gapId"],
        }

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
        require(not self.closed, "closed")
        validate_checkpoint(checkpoint)
        require(type(binding) is dict and set(binding.keys()) == {"agentId", "sessionId"})
        full_binding = {
            "gateway": self.gateway,
            "agentId": binding["agentId"],
            "sessionId": binding["sessionId"],
        }
        validate_binding(full_binding)
        identifier(gap_id)
        require(type(harness) is str and len(harness) > 0)
        if native_session_id is not None:
            _token(native_session_id)
        key = self._lane_key(full_binding)
        if key not in self._lanes:
            target = self.root / agent_recording_identity(self.gateway, full_binding["agentId"])
            if not target.exists() and not target.is_symlink():
                raise RecorderError("gap_not_found")
        try:
            _, writer = self._acquire(full_binding)
            result = writer.refill_gap(
                full_binding,
                gap_id,
                harness=harness,
                transcript_path=transcript_path,
                native_session_id=native_session_id,
                checkpoint=checkpoint,
            )
            if result["refilled"]:
                validate_receipt(result["receipt"])
                require(result["status"] in ("committed", "already_committed"), "receipt_mismatch")
        except BaseException:
            self._release_lane(key)
            raise
        if result["refilled"] and result["status"] == "committed":
            self._maintenance.note_commit(key)
        else:
            self._maintenance.note_activity(key)
        return {
            "action": "continue",
            "status": result["status"],
            "refilled": result["refilled"],
            "gapId": result["gapId"],
            "harness": result["harness"],
            "messageCount": result["messageCount"],
            "skippedAlreadyRecorded": result["skippedAlreadyRecorded"],
        }

    def close(self):
        self.closed = True
        maint_error: BaseException | None = None
        try:
            self._delivery_notifier.close()
        except BaseException:
            pass
        try:
            self._maintenance.close()
        except BaseException as error:
            maint_error = error
        try:
            self._release_all()
        finally:
            if maint_error is not None:
                raise maint_error


_owner: HookLaneRecorder | None = None


def _register():
    from egregore.nexus.hooks import output_hook
    require(_owner is not None, "not_started")
    output_hook(_owner.observe)


def _write_all(protocol_fd: int, output: bytes) -> None:
    view = memoryview(output)
    while view:
        written = os.write(protocol_fd, view)
        view = view[written:]


def _emit_stderr_cause(op: str, mapped_code: str, error: BaseException) -> None:
    """Emit one bounded, secret-free diagnostic line on stderr for Gateway logs.db."""
    exc_name = type(error).__name__
    recorder_code = error.code if isinstance(error, RecorderError) and isinstance(error.code, str) else None
    code_part = f" recorder_code={recorder_code}" if recorder_code else ""
    try:
        sys.stderr.write(
            f"nexus_pact_recorder.hook_runner: op={op} mapped={mapped_code}{code_part} exc={exc_name}\n"
        )
        sys.stderr.flush()
    except OSError:
        return


def _handle_single(request: dict, generation: str, owner: HookLaneRecorder) -> dict:
    from egregore.nexus.hooks.events import HookEvent, encode_frame, parse_request
    from egregore.nexus.hooks.runner import _validate_result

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
    except RecorderError as error:
        if error.code == "recording_locked":
            preempt = getattr(owner, "preempt_maintenance", None)
            agent_id = event.binding.get("agentId") if isinstance(event.binding, Mapping) else None
            if callable(preempt) and isinstance(agent_id, str) and preempt(agent_id) is not None:
                try:
                    result = owner.observe(event)
                except RecorderError as retry_error:
                    if retry_error.code == "recording_locked":
                        return {**identity, "error": {"code": "backpressure"}}
                    _emit_stderr_cause("single", "unavailable", retry_error)
                    return {**identity, "error": {"code": "unavailable"}}
                except BaseException as retry_error:
                    _emit_stderr_cause("single", "unavailable", retry_error)
                    return {**identity, "error": {"code": "unavailable"}}
            else:
                return {**identity, "error": {"code": "backpressure"}}
        else:
            _emit_stderr_cause("single", "unavailable", error)
            return {**identity, "error": {"code": "unavailable"}}
    except BaseException as error:
        _emit_stderr_cause("single", "unavailable", error)
        return {**identity, "error": {"code": "unavailable"}}
    try:
        value = _validate_result(event, result)
        response = {**identity, "result": value}
        encode_frame(response)
        return response
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_result"}}


def _handle_batch(request: dict, generation: str, owner: HookLaneRecorder) -> dict:
    from egregore.nexus.hooks.events import HookEvent, encode_frame, parse_request, _token as sdk_token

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
    except RecorderError as error:
        if error.code == "recording_locked":
            preempt = getattr(owner, "preempt_maintenance", None)
            first_binding = hook_events[0].binding if hook_events else None
            agent_id = first_binding.get("agentId") if isinstance(first_binding, Mapping) else None
            if callable(preempt) and isinstance(agent_id, str) and preempt(agent_id) is not None:
                try:
                    result = owner.observe_batch(hook_events, checkpoint=checkpoint)
                except RecorderError as retry_error:
                    if retry_error.code == "recording_locked":
                        return {**identity, "error": {"code": "backpressure"}}
                    _emit_stderr_cause("batch", "unavailable", retry_error)
                    return {**identity, "error": {"code": "unavailable"}}
                except BaseException as retry_error:
                    _emit_stderr_cause("batch", "unavailable", retry_error)
                    return {**identity, "error": {"code": "unavailable"}}
            else:
                return {**identity, "error": {"code": "backpressure"}}
        else:
            _emit_stderr_cause("batch", "unavailable", error)
            return {**identity, "error": {"code": "unavailable"}}
    except BaseException as error:
        _emit_stderr_cause("batch", "unavailable", error)
        return {**identity, "error": {"code": "unavailable"}}
    response = {**identity, "result": result}
    try:
        encode_frame(response)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_result"}}
    return response


def _handle_gap(request: dict, generation: str, owner: HookLaneRecorder) -> dict:
    from egregore.nexus.hooks.events import encode_frame, _token as sdk_token

    identity = {key: request.get(key) for key in ("protocol", "requestId", "generation")}
    required_keys = {"protocol", "requestId", "generation", "binding", "gap"}
    optional_keys = {"checkpoint"}
    req_keys = set(request.keys())
    if not required_keys.issubset(req_keys) or not req_keys.issubset(required_keys | optional_keys):
        return {**identity, "error": {"code": "invalid_request"}}
    try:
        sdk_token(request["requestId"])
        sdk_token(request["generation"])
    except (ValueError, TypeError):
        return {**identity, "error": {"code": "invalid_request"}}
    if request["generation"] != generation:
        return {**identity, "error": {"code": "identity_mismatch"}}
    checkpoint = request.get("checkpoint")
    try:
        validate_checkpoint(checkpoint)
        try:
            result = owner.record_gap(request["binding"], request["gap"], checkpoint=checkpoint)
        except RecorderError as error:
            if error.code == "recording_locked":
                preempt = getattr(owner, "preempt_maintenance", None)
                binding = request.get("binding")
                agent_id = binding.get("agentId") if isinstance(binding, Mapping) else None
                if callable(preempt) and isinstance(agent_id, str) and preempt(agent_id) is not None:
                    result = owner.record_gap(request["binding"], request["gap"], checkpoint=checkpoint)
                else:
                    raise
            else:
                raise
    except RecorderError as error:
        _emit_stderr_cause("gap", error.code, error)
        return {**identity, "error": {"code": error.code}}
    except BaseException as error:
        _emit_stderr_cause("gap", "unavailable", error)
        return {**identity, "error": {"code": "unavailable"}}
    response = {**identity, "result": result}
    try:
        encode_frame(response)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_result"}}
    return response


def _handle_gap_refill(request: dict, generation: str, owner: HookLaneRecorder) -> dict:
    from egregore.nexus.hooks.events import encode_frame, _token as sdk_token

    identity = {key: request.get(key) for key in ("protocol", "requestId", "generation")}
    required_keys = {"protocol", "requestId", "generation", "binding", "gapId", "harness"}
    optional_keys = {"transcriptPath", "nativeSessionId", "checkpoint"}
    req_keys = set(request.keys())
    if not required_keys.issubset(req_keys) or not req_keys.issubset(required_keys | optional_keys):
        return {**identity, "error": {"code": "invalid_request"}}
    try:
        sdk_token(request["requestId"])
        sdk_token(request["generation"])
    except (ValueError, TypeError):
        return {**identity, "error": {"code": "invalid_request"}}
    if request["generation"] != generation:
        return {**identity, "error": {"code": "identity_mismatch"}}
    transcript_path = request.get("transcriptPath")
    if transcript_path is not None and type(transcript_path) is not str:
        return {**identity, "error": {"code": "invalid_request"}}
    native_session_id = request.get("nativeSessionId")
    checkpoint = request.get("checkpoint")
    try:
        validate_checkpoint(checkpoint)
        try:
            result = owner.refill_gap(
                request["binding"],
                request["gapId"],
                harness=request["harness"],
                transcript_path=transcript_path,
                native_session_id=native_session_id,
                checkpoint=checkpoint,
            )
        except RecorderError as error:
            if error.code == "recording_locked":
                preempt = getattr(owner, "preempt_maintenance", None)
                binding = request.get("binding")
                agent_id = binding.get("agentId") if isinstance(binding, Mapping) else None
                if callable(preempt) and isinstance(agent_id, str) and preempt(agent_id) is not None:
                    result = owner.refill_gap(
                        request["binding"],
                        request["gapId"],
                        harness=request["harness"],
                        transcript_path=transcript_path,
                        native_session_id=native_session_id,
                        checkpoint=checkpoint,
                    )
                else:
                    raise
            else:
                raise
    except RecorderError as error:
        _emit_stderr_cause("gap_refill", error.code, error)
        return {**identity, "error": {"code": error.code}}
    except BaseException as error:
        _emit_stderr_cause("gap_refill", "unavailable", error)
        return {**identity, "error": {"code": "unavailable"}}
    response = {**identity, "result": result}
    try:
        encode_frame(response)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, "error": {"code": "invalid_result"}}
    return response


def _serve(
    generation: str,
    protocol_fd: int,
    owner: HookLaneRecorder,
    *,
    stdin_fd: int | None = None,
    poll_interval: float = DEFAULT_MAINTENANCE_POLL_INTERVAL_SECS,
) -> int:
    from egregore.nexus.hooks.events import MAX_FRAME_BYTES, encode_frame
    from egregore.nexus.hooks.runner import _integer, _pairs

    fd = sys.stdin.fileno() if stdin_fd is None else stdin_fd
    buf = bytearray()
    last_maint_check = time.monotonic()

    while True:
        newline = buf.find(b"\n")
        if newline != -1:
            frame = bytes(buf[:newline + 1])
            del buf[:newline + 1]
            if len(frame) > MAX_FRAME_BYTES:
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
                elif proto == GAP_PROTOCOL:
                    response = _handle_gap(request, generation, owner)
                elif proto == GAP_REFILL_PROTOCOL:
                    response = _handle_gap_refill(request, generation, owner)
                else:
                    response = _handle_single(request, generation, owner)
                output = encode_frame(response)
            except (ValueError, TypeError, OverflowError, RecursionError):
                return 1
            _write_all(protocol_fd, output)
            now = time.monotonic()
            if now - last_maint_check >= poll_interval:
                owner.maybe_schedule_maintenance()
                last_maint_check = now
            continue

        if len(buf) > MAX_FRAME_BYTES:
            return 1
        try:
            readable, _, _ = select.select([fd], [], [], poll_interval)
        except InterruptedError:
            continue
        if not readable:
            owner.maybe_schedule_maintenance()
            last_maint_check = time.monotonic()
            continue
        try:
            chunk = os.read(fd, 65_536)
        except InterruptedError:
            continue
        if not chunk:
            return 1 if buf else 0
        buf.extend(chunk)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--gateway", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--max-open-lanes", type=int, default=DEFAULT_MAX_OPEN_LANES)
    parser.add_argument("--max-segment-bytes", type=int, default=DEFAULT_MAX_SEGMENT_BYTES)
    parser.add_argument("--max-segments", type=int, default=DEFAULT_MAX_SEGMENTS)
    parser.add_argument("--no-maintenance", action="store_true")
    parser.add_argument("--maintenance-min-commits", type=int, default=DEFAULT_MAINTENANCE_MIN_COMMITS)
    parser.add_argument("--maintenance-idle-secs", type=float, default=DEFAULT_MAINTENANCE_IDLE_SECS)
    parser.add_argument("--maintenance-min-interval-secs", type=float, default=DEFAULT_MAINTENANCE_MIN_INTERVAL_SECS)
    parser.add_argument("--maintenance-timeout-secs", type=float, default=DEFAULT_MAINTENANCE_TIMEOUT_SECS)
    parser.add_argument("--maintenance-poll-interval", type=float, default=DEFAULT_MAINTENANCE_POLL_INTERVAL_SECS)
    args = parser.parse_args()
    if not (MIN_CLI_OPEN_LANES <= args.max_open_lanes <= MAX_CLI_OPEN_LANES):
        parser.error(f"--max-open-lanes must be between {MIN_CLI_OPEN_LANES} and {MAX_CLI_OPEN_LANES}")
    if args.max_segment_bytes is not None and args.max_segment_bytes < 1024:
        parser.error("--max-segment-bytes must be >= 1024")
    if args.max_segments is not None and args.max_segments < 1:
        parser.error("--max-segments must be >= 1")
    if args.maintenance_min_commits < 1:
        parser.error("--maintenance-min-commits must be >= 1")
    if args.maintenance_idle_secs < 0 or args.maintenance_min_interval_secs < 0:
        parser.error("--maintenance-idle-secs and --maintenance-min-interval-secs must be >= 0")
    if args.maintenance_timeout_secs <= 0 or args.maintenance_poll_interval <= 0:
        parser.error("--maintenance-timeout-secs and --maintenance-poll-interval must be > 0")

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
            maintenance_enabled=not args.no_maintenance,
            maintenance_min_commits=args.maintenance_min_commits,
            maintenance_idle_secs=args.maintenance_idle_secs,
            maintenance_min_interval_secs=args.maintenance_min_interval_secs,
            maintenance_timeout_secs=args.maintenance_timeout_secs,
        )
        exit_code = _serve(
            args.generation,
            protocol_fd,
            configured._owner,
            poll_interval=args.maintenance_poll_interval,
        )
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
