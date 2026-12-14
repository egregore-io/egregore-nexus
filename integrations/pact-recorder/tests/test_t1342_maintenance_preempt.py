# SPDX-License-Identifier: Apache-2.0
"""T-1342: hook_runner maintenance-lock preemption and backpressure classification tests."""

from __future__ import annotations

import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from nexus_pact_recorder.hook_runner import (
    DEFAULT_MAINTENANCE_IDLE_SECS,
    DEFAULT_MAINTENANCE_MIN_COMMITS,
    OffPathMaintenanceManager,
    _handle_batch,
    _handle_single,
)
from nexus_pact_recorder.protocol import RecorderError


class _FakeProc:
    def __init__(self, payload: dict, returncode: int = 0, *, finish_on_wait: bool = False):
        self._payload = payload
        self._final_rc = returncode
        self._rc: int | None = None
        self._finish_on_wait = finish_on_wait
        self.terminated = False
        self.killed = False
        self.waited = False
        self.stdout = io.BytesIO(json.dumps(payload).encode("utf-8") + b"\n")

    def poll(self):
        return self._rc

    def terminate(self):
        self.terminated = True
        self._rc = -15

    def kill(self):
        self.killed = True
        self._rc = -9

    def wait(self, timeout=None):
        if self._rc is None:
            if self._finish_on_wait:
                self._rc = self._final_rc
            else:
                raise subprocess.TimeoutExpired(cmd="fake", timeout=timeout or 0)
        self.waited = True
        return self._rc


def _sample_single_request(generation: str = "gen-1", agent_id: str = "a_trisha") -> dict:
    return {
        "protocol": "nexus.processing/v1",
        "requestId": "req-1",
        "invocationId": "inv-1",
        "generation": generation,
        "event": "agent.output",
        "binding": {
            "agentId": agent_id,
            "runtimeId": "s_trisha",
            "sessionId": "s_trisha",
        },
        "document": {
            "kind": "user_input",
            "data": {"text": "hello", "clientMessageId": "cm-1"},
        },
    }


def _sample_batch_request(generation: str = "gen-1", agent_id: str = "a_trisha") -> dict:
    return {
        "protocol": "nexus.processing.batch/v1",
        "requestId": "batch-1",
        "generation": generation,
        "events": [_sample_single_request(generation=generation, agent_id=agent_id)],
    }


class T1342MaintenancePreemptTests(unittest.TestCase):
    def test_default_maintenance_thresholds_avoid_mid_turn_collisions(self):
        self.assertGreaterEqual(DEFAULT_MAINTENANCE_IDLE_SECS, 30.0)
        self.assertGreaterEqual(DEFAULT_MAINTENANCE_MIN_COMMITS, 64)

    def test_preempt_terminates_active_maintenance_and_preserves_commits(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = [100.0]
            procs: list[_FakeProc] = []

            def fake_spawn(_cmd):
                proc = _FakeProc({"version": 1, "status": "maintained"}, 0, finish_on_wait=False)
                procs.append(proc)
                return proc

            mgr = OffPathMaintenanceManager(
                Path(tmp) / "hooks",
                "http://127.0.0.1:4100",
                enabled=True,
                min_commits=2,
                idle_secs=5.0,
                min_interval_secs=60.0,
                clock=lambda: now[0],
                spawn=fake_spawn,
            )
            mgr.note_commit("a_trisha")
            mgr.note_commit("a_trisha")
            now[0] += 6.0
            self.assertEqual(mgr.maybe_schedule(lambda _aid: True), "a_trisha")
            self.assertEqual(mgr.maintaining_agent_id, "a_trisha")

            # Unrelated agent does not preempt a_trisha.
            self.assertIsNone(mgr.preempt("a_other", wait_secs=0.0))
            self.assertEqual(mgr.maintaining_agent_id, "a_trisha")

            # Active write for a_trisha preempts cleanly, preserves commits, sets cooldown.
            outcome = mgr.preempt("a_trisha", wait_secs=0.01)
            self.assertEqual(outcome, {"agent_id": "a_trisha", "status": "preempted"})
            self.assertIsNone(mgr.maintaining_agent_id)
            self.assertTrue(procs[0].terminated)
            self.assertTrue(procs[0].waited)
            self.assertEqual(mgr._states["a_trisha"].commits, 2)
            # Inside min_interval_secs -> won't hot-loop immediately.
            self.assertIsNone(mgr.maybe_schedule(lambda _aid: True))

    def test_preempt_lets_nearly_finished_maintenance_complete_and_reset_commits(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = [100.0]
            procs: list[_FakeProc] = []

            def fake_spawn(_cmd):
                proc = _FakeProc({"version": 1, "status": "maintained"}, 0, finish_on_wait=True)
                procs.append(proc)
                return proc

            mgr = OffPathMaintenanceManager(
                Path(tmp) / "hooks",
                "http://127.0.0.1:4100",
                enabled=True,
                min_commits=1,
                idle_secs=5.0,
                min_interval_secs=60.0,
                clock=lambda: now[0],
                spawn=fake_spawn,
            )
            mgr.note_commit("a_trisha")
            now[0] += 6.0
            self.assertEqual(mgr.maybe_schedule(lambda _aid: True), "a_trisha")

            outcome = mgr.preempt("a_trisha", wait_secs=0.1)
            self.assertEqual(outcome, {"agent_id": "a_trisha", "status": "maintained"})
            self.assertFalse(procs[0].terminated)
            self.assertEqual(mgr._states["a_trisha"].commits, 0)

    def test_handle_single_and_batch_preempt_maintenance_and_commit_without_unavailable(self):
        for kind in ("single", "batch"):
            with self.subTest(kind=kind):
                preempted: list[str] = []
                locked = [True]

                class _FakeOwner:
                    def preempt_maintenance(self, agent_id: str):
                        preempted.append(agent_id)
                        locked[0] = False
                        return {"agent_id": agent_id, "status": "preempted"}

                    def observe(self, event):
                        if locked[0]:
                            raise RecorderError("recording_locked")
                        return event.continue_()

                    def observe_batch(self, events, checkpoint=None):
                        if locked[0]:
                            raise RecorderError("recording_locked")
                        return {"action": "continue", "count": len(events)}

                owner = _FakeOwner()
                if kind == "single":
                    reply = _handle_single(_sample_single_request(), "gen-1", owner)
                    self.assertEqual(reply["result"], {"action": "continue"})
                else:
                    reply = _handle_batch(_sample_batch_request(), "gen-1", owner)
                    self.assertEqual(reply["result"], {"action": "continue", "count": 1})
                self.assertEqual(preempted, ["a_trisha"])

    def test_handle_single_and_batch_return_backpressure_for_external_lock(self):
        for kind in ("single", "batch"):
            with self.subTest(kind=kind):
                owner = MagicMock()
                owner.preempt_maintenance.return_value = None
                owner.observe.side_effect = RecorderError("recording_locked")
                owner.observe_batch.side_effect = RecorderError("recording_locked")

                if kind == "single":
                    reply = _handle_single(_sample_single_request(), "gen-1", owner)
                else:
                    reply = _handle_batch(_sample_batch_request(), "gen-1", owner)
                self.assertEqual(reply["error"], {"code": "backpressure"})


if __name__ == "__main__":
    unittest.main()
