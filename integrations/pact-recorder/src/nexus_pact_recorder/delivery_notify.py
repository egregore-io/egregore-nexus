# SPDX-License-Identifier: Apache-2.0
"""Non-blocking daemon IPC notifier for committed PACT user_input records (T-1456).

Emits `proxy.event` (`kind: "pact_recorded"`, `tier: "pact"`) directly from the
PACT recorder write loop using the 4-byte big-endian `DaemonIpcRequest` wire
protocol. All socket I/O runs on a single daemon background thread fed by a
bounded queue so PACT recording latency and durability are never affected.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import json
import os
from pathlib import Path
import queue
import socket
import struct
import threading
import time
from typing import Any
import uuid

_MAX_QUEUE_SIZE = 256
_DEFAULT_SOCKET_TIMEOUT_SECS = 0.5
_MAX_FRAME_LEN = 16 * 1024 * 1024
_STOP = object()


def default_daemon_endpoint_path() -> Path:
    explicit = os.environ.get("NEXUS_DAEMON_IPC_ENDPOINT", "").strip()
    if explicit:
        return Path(explicit)
    nexus_home = os.environ.get("NEXUS_HOME", "").strip()
    base = Path(nexus_home) if nexus_home else (Path.home() / ".nexus")
    return base / "daemon-ipc-endpoint.json"


def load_daemon_endpoint(endpoint_path: Path) -> tuple[str, str] | None:
    try:
        raw = endpoint_path.read_text(encoding="utf-8")
        parsed = json.loads(raw)
    except (OSError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    sock_path = parsed.get("path")
    token = parsed.get("token")
    if not isinstance(sock_path, str) or not sock_path.strip():
        return None
    if not isinstance(token, str) or not token.strip():
        return None
    return sock_path.strip(), token.strip()


def encode_daemon_ipc_request(token: str, event: Mapping[str, Any]) -> bytes:
    request = {
        "version": 1,
        "token": token,
        "requestId": f"pact-{uuid.uuid4().hex}",
        "caller": {
            "name": "pact-recorder",
            "project": "default",
            "kind": "human",
            "locality": "local",
            "sessionId": "local-operator",
            "access": "local-operator",
            "tier": "admin",
        },
        "call": {
            "mode": "query",
            "method": "proxy.event",
            "params": dict(event),
        },
    }
    payload = json.dumps(request, separators=(",", ":")).encode("utf-8")
    if len(payload) > _MAX_FRAME_LEN:
        raise ValueError("daemon ipc frame exceeds maximum length")
    return struct.pack(">I", len(payload)) + payload


def send_daemon_ipc_event(
    event: Mapping[str, Any],
    *,
    endpoint_path: Path | None = None,
    timeout_secs: float = _DEFAULT_SOCKET_TIMEOUT_SECS,
) -> bool:
    manifest = endpoint_path if endpoint_path is not None else default_daemon_endpoint_path()
    loaded = load_daemon_endpoint(manifest)
    if loaded is None:
        return False
    sock_path, token = loaded
    try:
        frame = encode_daemon_ipc_request(token, event)
    except (TypeError, ValueError):
        return False
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.settimeout(timeout_secs)
        sock.connect(sock_path)
        sock.sendall(frame)
        try:
            sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        return True
    except OSError:
        return False
    finally:
        try:
            sock.close()
        except OSError:
            pass


def extract_user_input_notifications(
    binding: Mapping[str, Any],
    events: list[Mapping[str, Any]],
    *,
    now_ms: Callable[[], int] | None = None,
) -> list[dict[str, Any]]:
    agent_id = binding.get("agentId")
    session_id = binding.get("sessionId")
    if not isinstance(agent_id, str) or not agent_id.strip():
        return []
    if not isinstance(session_id, str) or not session_id.strip():
        return []
    clock = now_ms if now_ms is not None else (lambda: int(time.time() * 1000))
    out: list[dict[str, Any]] = []
    for event in events:
        if not isinstance(event, Mapping):
            continue
        doc = event.get("document")
        if not isinstance(doc, Mapping) or doc.get("kind") != "user_input":
            continue
        data = doc.get("data")
        if not isinstance(data, Mapping):
            continue
        raw_cid = data.get("clientMessageId")
        if not isinstance(raw_cid, str) or not raw_cid.strip():
            raw_cid = data.get("client_message_id")
        if not isinstance(raw_cid, str) or not raw_cid.strip():
            continue
        out.append(
            {
                "kind": "pact_recorded",
                "tier": "pact",
                "agentId": agent_id.strip(),
                "sessionId": session_id.strip(),
                "clientMessageId": raw_cid.strip(),
                "ts": int(clock()),
            }
        )
    return out


class PactDeliveryNotifier:
    """Fire-and-forget bounded background emitter for PACT `in_context` events."""

    def __init__(
        self,
        *,
        endpoint_path: Path | None = None,
        timeout_secs: float = _DEFAULT_SOCKET_TIMEOUT_SECS,
        max_queue_size: int = _MAX_QUEUE_SIZE,
        sender: Callable[[Mapping[str, Any]], bool] | None = None,
    ):
        self._endpoint_path = endpoint_path
        self._timeout_secs = timeout_secs
        self._sender = sender
        self._queue: queue.Queue[Any] = queue.Queue(maxsize=max(1, max_queue_size))
        self._closed = False
        self._thread = threading.Thread(
            target=self._drain_loop,
            name="pact-delivery-notifier",
            daemon=True,
        )
        self._thread.start()

    def notify(self, event: Mapping[str, Any]) -> bool:
        if self._closed:
            return False
        try:
            self._queue.put_nowait(dict(event))
            return True
        except queue.Full:
            return False

    def _deliver(self, event: Mapping[str, Any]) -> None:
        try:
            if self._sender is not None:
                self._sender(event)
            else:
                send_daemon_ipc_event(
                    event,
                    endpoint_path=self._endpoint_path,
                    timeout_secs=self._timeout_secs,
                )
        except BaseException:
            # Never let delivery notification disrupt the recorder process.
            pass

    def _drain_loop(self) -> None:
        while True:
            item = self._queue.get()
            if item is _STOP:
                return
            self._deliver(item)

    def close(self, *, join_timeout_secs: float = 0.5) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._queue.put_nowait(_STOP)
        except queue.Full:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self._queue.put_nowait(_STOP)
            except queue.Full:
                pass
        self._thread.join(timeout=join_timeout_secs)
