# SPDX-License-Identifier: Apache-2.0
"""T-1456: single-loop PACT recorder emission of `in_context` delivery status."""

from __future__ import annotations

import json
from pathlib import Path
import socket
import struct
import threading
from types import SimpleNamespace

from nexus_pact_recorder.delivery_notify import (
    PactDeliveryNotifier,
    extract_user_input_notifications,
)
from nexus_pact_recorder.hook_runner import HookLaneRecorder


def _recv_exact(conn: socket.socket, count: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < count:
        chunk = conn.recv(count - len(chunks))
        if not chunk:
            break
        chunks.extend(chunk)
    return bytes(chunks)


def _fake_hook(invocation_id: str, document: dict, *, generation: str = "gen-1"):
    return SimpleNamespace(
        protocol="nexus.processing/v1",
        event="agent.output",
        generation=generation,
        invocation_id=invocation_id,
        binding={"agentId": "a_1", "runtimeId": "rt_1", "sessionId": "s_1"},
        document=document,
        continue_=lambda: {"action": "continue"},
    )


def test_extract_user_input_notifications_filters_non_user_and_missing_id():
    binding = {"gateway": "http://127.0.0.1:4100", "agentId": "a_1", "sessionId": "s_1"}
    events = [
        {"document": {"kind": "text", "data": {"text": "assistant reply"}}},
        {"document": {"kind": "user_input", "data": {"text": "no id"}}},
        {"document": {"kind": "user_input", "data": {"text": "hi", "clientMessageId": "cm-1"}}},
        {"document": {"kind": "user_input", "data": {"text": "hi2", "client_message_id": "cm-2"}}},
    ]
    out = extract_user_input_notifications(binding, events, now_ms=lambda: 123456)
    assert out == [
        {
            "kind": "pact_recorded",
            "tier": "pact",
            "agentId": "a_1",
            "sessionId": "s_1",
            "clientMessageId": "cm-1",
            "ts": 123456,
        },
        {
            "kind": "pact_recorded",
            "tier": "pact",
            "agentId": "a_1",
            "sessionId": "s_1",
            "clientMessageId": "cm-2",
            "ts": 123456,
        },
    ]


def test_notifier_sends_u32be_daemon_ipc_request_frame(tmp_path: Path):
    sock_path = tmp_path / "daemon.sock"
    endpoint_path = tmp_path / "daemon-ipc-endpoint.json"
    endpoint_path.write_text(
        json.dumps({"version": 1, "path": str(sock_path), "token": "boot-secret-1"}),
        encoding="utf-8",
    )

    received: list[dict] = []
    ready = threading.Event()
    got_frame = threading.Event()

    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(sock_path))
    server.listen(4)

    def _accept_one() -> None:
        ready.set()
        conn, _ = server.accept()
        try:
            header = _recv_exact(conn, 4)
            assert len(header) == 4
            (length,) = struct.unpack(">I", header)
            body = _recv_exact(conn, length)
            received.append(json.loads(body.decode("utf-8")))
            got_frame.set()
        finally:
            conn.close()
            server.close()

    t = threading.Thread(target=_accept_one, daemon=True)
    t.start()
    assert ready.wait(timeout=2.0)

    notifier = PactDeliveryNotifier(endpoint_path=endpoint_path)
    try:
        assert notifier.notify(
            {
                "kind": "pact_recorded",
                "tier": "pact",
                "agentId": "a_1",
                "sessionId": "s_1",
                "clientMessageId": "cm-wire-1",
                "ts": 9999,
            }
        )
        assert got_frame.wait(timeout=2.0)
    finally:
        notifier.close()
        t.join(timeout=2.0)

    assert len(received) == 1
    req = received[0]
    assert req["version"] == 1
    assert req["token"] == "boot-secret-1"
    assert req["caller"]["sessionId"] == "local-operator"
    assert req["caller"]["access"] == "local-operator"
    assert req["caller"]["tier"] == "admin"
    assert req["call"]["mode"] == "query"
    assert req["call"]["method"] == "proxy.event"
    assert req["call"]["params"] == {
        "kind": "pact_recorded",
        "tier": "pact",
        "agentId": "a_1",
        "sessionId": "s_1",
        "clientMessageId": "cm-wire-1",
        "ts": 9999,
    }


def _fake_receipt() -> dict:
    return {
        "version": {
            "file_identity": "a" * 64,
            "branch_id": "main",
            "generation": 1,
            "revision": 1,
        },
        "transaction_id": "tx-1",
        "source": "src-1",
        "batch_id": "batch-1",
        "request_digest": "b" * 64,
        "checkpoint": None,
        "row_ids": ["row-1"],
    }


class _FakeWriter:
    def record(self, binding: dict, observed: dict) -> dict:
        return {"status": "committed", "receipt": _fake_receipt()}

    def record_batch(self, binding: dict, observed_events: list[dict], *, checkpoint=None) -> dict:
        return {"status": "committed", "receipt": _fake_receipt()}

    def close(self) -> None:
        pass


def test_hook_lane_recorder_emits_pact_recorded_on_commit_and_never_fails_when_daemon_absent(
    tmp_path: Path,
):
    sent: list[dict] = []
    done = threading.Event()

    def _capture(ev: dict) -> bool:
        sent.append(dict(ev))
        if len(sent) >= 2:
            done.set()
        return True

    notifier = PactDeliveryNotifier(sender=_capture)
    recorder = HookLaneRecorder(
        tmp_path / "recordings",
        "http://127.0.0.1:4100",
        "gen-1",
        maintenance_enabled=False,
        delivery_notifier=notifier,
    )
    recorder._lanes["a_1"] = _FakeWriter()  # type: ignore[assignment]
    try:
        recorder.observe(
            _fake_hook(
                "inv-1",
                {"kind": "user_input", "data": {"text": "hello", "clientMessageId": "cm-obs-1"}},
            )
        )
        recorder.observe_batch(
            [
                _fake_hook(
                    "inv-2",
                    {"kind": "text", "data": {"text": "reply"}},
                ),
                _fake_hook(
                    "inv-3",
                    {"kind": "user_input", "data": {"text": "next", "clientMessageId": "cm-obs-2"}},
                ),
            ]
        )
        assert done.wait(timeout=2.0)
    finally:
        recorder.close()

    assert [item["clientMessageId"] for item in sent] == ["cm-obs-1", "cm-obs-2"]
    assert all(item["kind"] == "pact_recorded" and item["tier"] == "pact" for item in sent)

    # Even with a missing daemon endpoint, recording still commits cleanly.
    unwired = HookLaneRecorder(
        tmp_path / "recordings-no-daemon",
        "http://127.0.0.1:4100",
        "gen-1",
        maintenance_enabled=False,
        delivery_notifier=PactDeliveryNotifier(endpoint_path=tmp_path / "missing.json"),
    )
    unwired._lanes["a_1"] = _FakeWriter()  # type: ignore[assignment]
    try:
        res = unwired.observe(
            _fake_hook(
                "inv-4",
                {"kind": "user_input", "data": {"text": "still commits", "clientMessageId": "cm-4"}},
            )
        )
        assert res == {"action": "continue"}
    finally:
        unwired.close()
