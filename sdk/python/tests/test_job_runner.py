"""Tests for the shared Python SDK job runner."""
from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from egregore.nexus import (
    DEFAULT_BACKOFF_MS,
    FileJobStateStore,
    MemoryJobStateStore,
    create_job_runner,
    define_job,
)


class _FakeNotifications:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[dict] = []

    async def send(self, target, body, *, source=None, idempotency_key=None):
        payload = {"target": target, "body": body, "source": source, "idempotencyKey": idempotency_key}
        self.calls.append(payload)
        return await self._handler(payload)


class _FakeClient:
    def __init__(self, handler) -> None:
        self.notifications = _FakeNotifications(handler)


class _NexusError(Exception):
    def __init__(self, remote_message: str) -> None:
        super().__init__("wrapper")
        self.remote_message = remote_message


class JobRunnerTests(unittest.IsolatedAsyncioTestCase):
    async def test_single_catchup_after_sleep_and_quiet_skip(self) -> None:
        now = 1_000_000
        runs = 0
        sent = []

        async def _send(p):
            sent.append(p)
            return {"messageId": f"m_{len(sent)}"}

        runner = create_job_runner(
            client=_FakeClient(_send),
            state_store=MemoryJobStateStore(),
            clock=lambda: now,
        )

        async def _quiet(ctx):
            nonlocal runs
            runs += 1
            return {"skip": True}

        runner.register(define_job(id="quiet-watch", interval_ms=60_000, owner={"kind": "name", "name": "pm"}, run=_quiet))
        await runner.tick()  # schedules initial slot without running
        self.assertEqual(runs, 0)

        # Simulate 3 hours of sleep -> collapses to ONE catch-up run, zero messages sent.
        now += 3 * 3_600_000
        await runner.tick()
        self.assertEqual(runs, 1)
        self.assertEqual(sent, [])
        self.assertEqual(runner.statuses()[0]["state"], "skipped")

    async def test_retries_with_backoff_same_key_then_alerts_owner_once_verbatim(self) -> None:
        now = 10_000
        fail = True

        async def _send(p):
            if p["body"].startswith("Job '"):
                return {"messageId": "m_owner"}
            if fail:
                raise _NexusError("not found: agent id a_s_dead")
            return {"messageId": "m_ok"}

        client = _FakeClient(_send)
        runner = create_job_runner(client=client, state_store=MemoryJobStateStore(), clock=lambda: now)

        async def _produce(_ctx):
            return {"target": {"kind": "name", "name": "pm"}, "body": "Summary ready"}

        runner.register(define_job(id="pm-watch", interval_ms=60_000, owner={"kind": "name", "name": "owner"}, run=_produce))
        await runner.tick()
        now += 60_000

        # Attempt 1 fails -> backoff 30s, keeps same idempotencyKey.
        await runner.tick()
        st = runner.statuses()[0]
        self.assertEqual(st["state"], "retrying")
        self.assertEqual(st["consecutiveFailures"], 1)
        self.assertEqual(st["lastError"], "not found: agent id a_s_dead")
        key1 = client.notifications.calls[0]["idempotencyKey"]

        # Too early -> does not retry yet.
        now += 10_000
        await runner.tick()
        self.assertEqual(len(client.notifications.calls), 1)

        # Attempt 2 at +30s -> backoff 120s, exact same idempotencyKey.
        now += 20_000
        await runner.tick()
        self.assertEqual(runner.statuses()[0]["consecutiveFailures"], 2)
        self.assertEqual(client.notifications.calls[1]["idempotencyKey"], key1)

        # Attempt 3 at +120s -> fails permanently, alerts owner ONCE with verbatim error text.
        now += DEFAULT_BACKOFF_MS[1]
        await runner.tick()
        st = runner.statuses()[0]
        self.assertEqual(st["state"], "failed")
        self.assertTrue(st["ownerNotified"])
        self.assertEqual(client.notifications.calls[2]["idempotencyKey"], key1)
        owner_alerts = [c for c in client.notifications.calls if c["target"] == {"kind": "name", "name": "owner"}]
        self.assertEqual(len(owner_alerts), 1)
        self.assertIn("not found: agent id a_s_dead", owner_alerts[0]["body"])

        # Further ticks stay quiet and do not re-alert owner.
        now += 600_000
        await runner.tick()
        self.assertEqual(len(client.notifications.calls), 4)

    async def test_restart_replays_pending_body_and_never_doubles(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "runner-state.json"
            now = 50_000
            fail_send = True
            sent = []

            async def _send(p):
                sent.append(p)
                if fail_send:
                    raise _NexusError("gateway offline")
                return {"messageId": f"m_{len(sent)}"}

            produced = ["Report A"]

            async def _produce(_ctx):
                return {"body": produced[0]}

            first_runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            first_runner.register(define_job(id="summary", interval_ms=60_000, owner={"kind": "name", "name": "pm"}, run=_produce))
            await first_runner.tick()
            now += 60_000
            await first_runner.tick()
            self.assertEqual(sent[0]["body"], "Report A")
            first_key = sent[0]["idempotencyKey"]

            # Restart with updated snapshot; retry MUST replay exact "Report A" with same key.
            produced[0] = "Report B"
            fail_send = False
            now += DEFAULT_BACKOFF_MS[0]
            restarted_runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            restarted_runner.register(define_job(id="summary", interval_ms=60_000, owner={"kind": "name", "name": "pm"}, run=_produce))
            await restarted_runner.tick()
            self.assertEqual(len(sent), 2)
            self.assertEqual(sent[1]["body"], "Report A")
            self.assertEqual(sent[1]["idempotencyKey"], first_key)
            self.assertEqual(restarted_runner.statuses()[0]["state"], "ok")

            # Next slot sends Report B under a brand-new key.
            now += 60_000
            await restarted_runner.tick()
            self.assertEqual(len(sent), 3)
            self.assertEqual(sent[2]["body"], "Report B")
            self.assertNotEqual(sent[2]["idempotencyKey"], first_key)

    async def test_muted_ack_recorded_without_retry_or_false_ok(self) -> None:
        now = 100_000
        calls = 0

        async def _send(_p):
            nonlocal calls
            calls += 1
            return {}

        runner = create_job_runner(client=_FakeClient(_send), state_store=MemoryJobStateStore(), clock=lambda: now)
        runner.register(define_job(id="muted-job", interval_ms=60_000, owner={"kind": "name", "name": "pm"}, run=lambda _c: asyncio.sleep(0, result={"body": "hi"})))
        await runner.tick()
        now += 60_000
        await runner.tick()
        st = runner.statuses()[0]
        self.assertEqual(calls, 1)
        self.assertEqual(st["state"], "suppressed")
        self.assertEqual(st["suppressedCount"], 1)
        self.assertEqual(st["consecutiveFailures"], 0)

    async def test_one_shot_task_failure_surfaces_alongside_pending_and_handler_stop_is_safe(self) -> None:
        now = 1_000
        alerts = []

        async def _send(p):
            alerts.append(p)
            return {"messageId": f"m_{len(alerts)}"}

        runner = create_job_runner(client=_FakeClient(_send), state_store=MemoryJobStateStore(), clock=lambda: now)

        async def _run_task(ctx):
            if ctx.task and ctx.task["taskId"] == "bad":
                raise _NexusError("boom")
            ctx.request_stop()
            return None

        runner.register(define_job(id="revive", owner={"kind": "name", "name": "owner"}, run=_run_task, backoff_ms=(10, 10, 10)))
        await runner.schedule_task("revive", "bad", due_at_ms=1_000)
        await runner.schedule_task("revive", "good", due_at_ms=5_000)

        for _ in range(3):
            await runner.tick()
            now += 20

        st = runner.statuses()[0]
        self.assertEqual(st["state"], "failed")
        self.assertEqual(st["pendingTasks"], 1)
        self.assertEqual(len(st["failedTasks"]), 1)
        self.assertEqual(st["failedTasks"][0]["lastError"], "boom")
        self.assertEqual(len(alerts), 1)
        self.assertIn("boom", alerts[0]["body"])

        # Background start/stop with request_stop() inside handler completes without deadlock.
        now = 5_000
        runner.start()
        await asyncio.sleep(0.05)
        await runner.stop()
        self.assertEqual(runner.statuses()[0]["pendingTasks"], 0)

    async def test_concurrent_ticks_serialize_and_never_double_dispatch(self) -> None:
        now = 1_000
        runs = 0

        async def _send(_p):
            return {"messageId": "m_1"}

        runner = create_job_runner(client=_FakeClient(_send), state_store=MemoryJobStateStore(), clock=lambda: now)

        async def _slow(_ctx):
            nonlocal runs
            runs += 1
            await asyncio.sleep(0.03)
            return {"skip": True}

        runner.register(define_job(id="serial-job", interval_ms=60_000, owner={"kind": "name", "name": "pm"}, run=_slow))
        await runner.tick()
        now += 60_000
        await asyncio.gather(runner.tick(), runner.tick(), runner.tick())
        self.assertEqual(runs, 1)

    async def test_task_self_reschedule_survives_with_distinct_delivery_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "chain-state.json"
            now = 1_000
            fail_first = True
            sent = []
            handler_calls = []

            async def _send(p):
                sent.append(p)
                if p["body"] == "first run" and fail_first:
                    raise _NexusError("lost ack for first run")
                return {"messageId": f"m_{len(sent)}"}

            rescheduled = False

            async def _handler(ctx):
                nonlocal rescheduled
                step = ctx.task["payload"]["step"]
                handler_calls.append(step)
                if not rescheduled:
                    rescheduled = True
                    await runner.schedule_task("chain", "same-id", due_at_ms=2_000, payload={"step": 2})
                    return {"body": "first run"}
                return {"body": "second run"}

            runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            runner.register(
                define_job(id="chain", owner={"kind": "name", "name": "pm"}, backoff_ms=(500,), run=_handler)
            )
            await runner.schedule_task("chain", "same-id", due_at_ms=1_000, payload={"step": 1})
            await runner.tick()
            self.assertEqual(handler_calls, [1])
            self.assertEqual([c["body"] for c in sent], ["first run"])
            first_key = sent[0]["idempotencyKey"]
            # Both the failed original delivery and the scheduled replacement persist.
            self.assertEqual(runner.statuses()[0]["pendingTasks"], 2)

            # Restart, recover send, and run at t=2000 -> both instances delivered with distinct keys.
            fail_first = False
            now = 2_000
            restarted = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            restarted.register(
                define_job(id="chain", owner={"kind": "name", "name": "pm"}, backoff_ms=(500,), run=_handler)
            )
            await restarted.tick()
            self.assertEqual(handler_calls, [1, 2])
            self.assertEqual([c["body"] for c in sent], ["first run", "first run", "second run"])
            self.assertEqual(sent[1]["idempotencyKey"], first_key)
            self.assertNotEqual(sent[2]["idempotencyKey"], first_key)
            self.assertEqual(restarted.statuses()[0]["pendingTasks"], 0)

    async def test_muted_owner_alert_keeps_failed_terminal_across_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "runner-state.json"
            now = 1_000
            attempts = 0

            async def _send(p):
                nonlocal attempts
                if p["body"].startswith("Job '"):
                    return {}  # muted owner alert
                attempts += 1
                raise _NexusError("permanent failure")

            runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            runner.register(
                define_job(
                    id="muted-alert-job",
                    interval_ms=60_000,
                    owner={"kind": "name", "name": "owner"},
                    backoff_ms=(10_000, 10_000, 10_000),
                    run=lambda _c: asyncio.sleep(0, result={"target": {"kind": "name", "name": "pm"}, "body": "hi"}),
                )
            )
            await runner.tick()
            for _ in range(3):
                now += 60_000
                await runner.tick()

            self.assertEqual(attempts, 3)
            st = runner.statuses()[0]
            self.assertEqual(st["state"], "failed")
            self.assertEqual(st["lastError"], "permanent failure")
            self.assertIsNone(st["nextRunAtMs"])
            self.assertGreaterEqual(st["suppressedCount"], 1)
            self.assertFalse(st["ownerNotified"])
            self.assertTrue(st["ownerAlertSuppressed"])

            # Restarting must NOT restart the exhausted job, hide 'failed', or set nextRunAtMs.
            restarted = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            restarted.register(
                define_job(
                    id="muted-alert-job",
                    interval_ms=60_000,
                    owner={"kind": "name", "name": "owner"},
                    backoff_ms=(10_000, 10_000, 10_000),
                    run=lambda _c: asyncio.sleep(0, result={"target": {"kind": "name", "name": "pm"}, "body": "hi"}),
                )
            )
            await restarted.load()
            now += 600_000
            await restarted.tick()
            self.assertEqual(attempts, 3)
            restarted_st = restarted.statuses()[0]
            self.assertEqual(restarted_st["state"], "failed")
            self.assertEqual(restarted_st["lastError"], "permanent failure")
            self.assertIsNone(restarted_st["nextRunAtMs"])
            self.assertFalse(restarted_st["ownerNotified"])
            self.assertTrue(restarted_st["ownerAlertSuppressed"])

    async def test_two_sends_in_one_slot_use_distinct_stable_keys_across_retries(self) -> None:
        now = 1_000
        fail_second = True
        sent = []

        async def _send(p):
            sent.append(p)
            if p["body"] == "second" and fail_second:
                raise _NexusError("transient")
            return {"messageId": f"m_{len(sent)}"}

        runner = create_job_runner(client=_FakeClient(_send), state_store=MemoryJobStateStore(), clock=lambda: now)

        async def _two_sends(ctx):
            await ctx.send({"kind": "name", "name": "pm"}, "first")
            await ctx.send({"kind": "name", "name": "pm"}, "second")
            return {"skip": True}

        runner.register(define_job(id="multi", interval_ms=60_000, owner={"kind": "name", "name": "owner"}, run=_two_sends))
        await runner.tick()
        now += 60_000
        await runner.tick()
        self.assertEqual(len(sent), 2)
        self.assertNotEqual(sent[0]["idempotencyKey"], sent[1]["idempotencyKey"])
        first_key, second_key = sent[0]["idempotencyKey"], sent[1]["idempotencyKey"]

        fail_second = False
        now += DEFAULT_BACKOFF_MS[0]
        await runner.tick()
        self.assertEqual(len(sent), 4)
        self.assertEqual(sent[2]["idempotencyKey"], first_key)
        self.assertEqual(sent[3]["idempotencyKey"], second_key)

    async def test_pending_return_body_preserves_exact_send_key_after_ctx_send_and_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "runner-state.json"
            now = 1_000
            fail_returned = True
            sent = []

            async def _send(p):
                sent.append(p)
                if p["body"] == "B" and fail_returned:
                    raise _NexusError("lost ack for B")
                return {"messageId": f"m_{len(sent)}"}

            async def _send_then_return(ctx):
                await ctx.send({"kind": "name", "name": "pm"}, "A")
                return {"target": {"kind": "name", "name": "pm"}, "body": "B"}

            first_runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            first_runner.register(
                define_job(id="combo", interval_ms=60_000, owner={"kind": "name", "name": "owner"}, run=_send_then_return)
            )
            await first_runner.tick()
            now += 60_000
            await first_runner.tick()
            self.assertEqual([c["body"] for c in sent], ["A", "B"])
            key_a, key_b = sent[0]["idempotencyKey"], sent[1]["idempotencyKey"]
            self.assertNotEqual(key_a, key_b)

            # Restart and replay B -> MUST reuse key_b, NEVER key_a.
            fail_returned = False
            now += DEFAULT_BACKOFF_MS[0]
            restarted_runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            restarted_runner.register(
                define_job(id="combo", interval_ms=60_000, owner={"kind": "name", "name": "owner"}, run=_send_then_return)
            )
            await restarted_runner.tick()
            self.assertEqual([c["body"] for c in sent], ["A", "B", "B"])
            self.assertEqual(sent[2]["idempotencyKey"], key_b)
            self.assertNotEqual(sent[2]["idempotencyKey"], key_a)
            self.assertEqual(restarted_runner.statuses()[0]["state"], "ok")

    async def test_failed_owner_alert_retries_with_same_key_and_exposes_error(self) -> None:
        now = 1_000
        alert_attempts = []
        fail_alert = True

        async def _send(p):
            if p["body"].startswith("Job '"):
                alert_attempts.append(p)
                if fail_alert:
                    raise _NexusError("gateway down during alert")
                return {"messageId": "m_alert_ok"}
            raise _NexusError("job boom")

        runner = create_job_runner(
            client=_FakeClient(_send),
            state_store=MemoryJobStateStore(),
            clock=lambda: now,
        )
        async def _always_fail(_ctx):
            raise _NexusError("job boom")

        runner.register(
            define_job(
                id="alert-retry",
                interval_ms=60_000,
                backoff_ms=(10_000,),
                owner={"kind": "name", "name": "owner"},
                run=_always_fail,
            )
        )
        await runner.tick()
        for _ in range(3):
            now += 60_000
            await runner.tick()

        st = runner.statuses()[0]
        self.assertEqual(st["state"], "failed")
        self.assertFalse(st["ownerNotified"])
        self.assertEqual(st["ownerAlertError"], "gateway down during alert")
        self.assertEqual(st["ownerAlertNextRetryAtMs"], now + 10_000)
        self.assertEqual(len(alert_attempts), 1)
        self.assertEqual(runner._next_delay_s(now), 10.0)

        # Before retry window elapses, alert is not resent.
        now += 5_000
        await runner.tick()
        self.assertEqual(len(alert_attempts), 1)

        # Once retry window arrives and Nexus recovers, alert retries with exact same key.
        fail_alert = False
        now += 5_000
        await runner.tick()
        self.assertEqual(len(alert_attempts), 2)
        self.assertEqual(alert_attempts[0]["idempotencyKey"], alert_attempts[1]["idempotencyKey"])
        st_after = runner.statuses()[0]
        self.assertTrue(st_after["ownerNotified"])
        self.assertIsNone(st_after["ownerAlertError"])
        self.assertIsNone(st_after["ownerAlertNextRetryAtMs"])

    async def test_task_persists_pending_return_body_and_key_across_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "task-state.json"
            now = 1_000
            fail_returned = True
            sent = []
            handler_runs = 0

            async def _send(p):
                sent.append(p)
                if p["body"] == "task-B" and fail_returned:
                    raise _NexusError("lost ack")
                return {"messageId": f"m_{len(sent)}"}

            async def _task_handler(ctx):
                nonlocal handler_runs
                handler_runs += 1
                await ctx.send({"kind": "name", "name": "pm"}, "task-A")
                return {"target": {"kind": "name", "name": "pm"}, "body": "task-B"}

            runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            runner.register(
                define_job(id="task-combo", owner={"kind": "name", "name": "owner"}, backoff_ms=(5_000,), run=_task_handler)
            )
            await runner.schedule_task("task-combo", "t1", due_at_ms=now)
            await runner.tick()
            self.assertEqual(handler_runs, 1)
            self.assertEqual([c["body"] for c in sent], ["task-A", "task-B"])
            key_a, key_b = sent[0]["idempotencyKey"], sent[1]["idempotencyKey"]
            self.assertNotEqual(key_a, key_b)

            # Restart and retry replays task-B directly with key_b without rerunning handler.
            fail_returned = False
            now += 5_000
            restarted = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            restarted.register(
                define_job(id="task-combo", owner={"kind": "name", "name": "owner"}, backoff_ms=(5_000,), run=_task_handler)
            )
            await restarted.tick()
            self.assertEqual(handler_runs, 1)
            self.assertEqual([c["body"] for c in sent], ["task-A", "task-B", "task-B"])
            self.assertEqual(sent[2]["idempotencyKey"], key_b)
            self.assertEqual(restarted.statuses()[0]["pendingTasks"], 0)

    async def test_timeout_does_not_starve_other_jobs_and_reset_job_recovers(self) -> None:
        now = 1_000
        fast_runs = 0
        slow_should_hang = True

        async def _send(_p):
            return {"messageId": "m_ok"}

        async def _slow(_ctx):
            if slow_should_hang:
                await asyncio.sleep(5)
            return {"skip": True}

        async def _fast(_ctx):
            nonlocal fast_runs
            fast_runs += 1
            return {"skip": True}

        runner = create_job_runner(client=_FakeClient(_send), state_store=MemoryJobStateStore(), clock=lambda: now)
        runner.register(
            define_job(
                id="slow",
                interval_ms=60_000,
                max_failures=1,
                timeout_ms=20,
                run_on_start=True,
                owner={"kind": "name", "name": "owner"},
                run=_slow,
            )
        )
        runner.register(define_job(id="fast", interval_ms=60_000, run_on_start=True, run=_fast))

        await runner.tick()
        self.assertEqual(fast_runs, 1)
        by_id = {row["id"]: row for row in runner.statuses()}
        self.assertEqual(by_id["slow"]["state"], "failed")
        self.assertTrue(by_id["slow"]["ownerNotified"])
        self.assertEqual(by_id["fast"]["state"], "skipped")

        slow_should_hang = False
        await runner.reset_job("slow", run_now=True)
        await runner.tick()
        by_id = {row["id"]: row for row in runner.statuses()}
        self.assertEqual(by_id["slow"]["state"], "skipped")
        self.assertEqual(by_id["slow"]["consecutiveFailures"], 0)
        self.assertFalse(by_id["slow"]["ownerNotified"])

    async def test_corrupt_state_file_alerts_owner_and_reports_startup_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "corrupt.json"
            state_path.write_text("{not-json", encoding="utf-8")
            sent = []
            errors = []

            async def _send(p):
                sent.append(p)
                return {"messageId": "m_startup"}

            runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                on_startup_error=errors.append,
            )
            runner.register(
                define_job(
                    id="watch",
                    interval_ms=60_000,
                    owner={"kind": "name", "name": "owner"},
                    run=lambda _ctx: asyncio.sleep(0, result={"skip": True}),
                )
            )
            with self.assertRaises(ValueError) as ctx:
                await runner.load()
            self.assertIn("Corrupt job state file", str(ctx.exception))
            self.assertEqual(len(errors), 1)
            self.assertEqual(len(sent), 1)
            self.assertIn("did not start (startup error)", sent[0]["body"])
            self.assertIn("Corrupt job state file", sent[0]["body"])
            self.assertEqual(runner.statuses()[0]["lastStartupError"], str(ctx.exception))
            # Corrupt file is preserved for inspection rather than silently overwritten.
            self.assertEqual(state_path.read_text(encoding="utf-8"), "{not-json")

    async def test_cancel_during_first_owner_alert_persists_terminal_and_retries_alert_on_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "cancel-alert.json"
            now = 1_000
            job_runs = 0
            task_runs = 0
            alerts = []
            cancel_keys = set()

            async def _send(p):
                alerts.append(p)
                if p["idempotencyKey"] not in cancel_keys:
                    cancel_keys.add(p["idempotencyKey"])
                    raise asyncio.CancelledError()
                return {"messageId": f"m_{len(alerts)}"}

            async def _fail_job(_ctx):
                nonlocal job_runs
                job_runs += 1
                raise _NexusError("fatal job")

            async def _fail_task(_ctx):
                nonlocal task_runs
                task_runs += 1
                raise _NexusError("fatal task")

            runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            runner.register(
                define_job(
                    id="j-cancel",
                    interval_ms=60_000,
                    max_failures=1,
                    run_on_start=True,
                    owner={"kind": "name", "name": "owner"},
                    run=_fail_job,
                )
            )
            runner.register(
                define_job(
                    id="t-cancel",
                    max_failures=1,
                    owner={"kind": "name", "name": "owner"},
                    run=_fail_task,
                )
            )
            await runner.schedule_task("t-cancel", "one", due_at_ms=now)

            # 1) Cancelled during j-cancel's first owner alert.
            with self.assertRaises(asyncio.CancelledError):
                await runner.tick()
            self.assertEqual(job_runs, 1)
            self.assertEqual(task_runs, 0)
            self.assertEqual(len(alerts), 1)
            job_alert_key = alerts[0]["idempotencyKey"]

            # 2) Restart: j-cancel does NOT rerun, retries alert (same key -> succeeds),
            #    then t-cancel runs once and is cancelled during its first owner alert.
            restarted = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            restarted.register(
                define_job(
                    id="j-cancel",
                    interval_ms=60_000,
                    max_failures=1,
                    run_on_start=True,
                    owner={"kind": "name", "name": "owner"},
                    run=_fail_job,
                )
            )
            restarted.register(
                define_job(
                    id="t-cancel",
                    max_failures=1,
                    owner={"kind": "name", "name": "owner"},
                    run=_fail_task,
                )
            )
            with self.assertRaises(asyncio.CancelledError):
                await restarted.tick()
            self.assertEqual(job_runs, 1)
            self.assertEqual(task_runs, 1)
            self.assertEqual(alerts[1]["idempotencyKey"], job_alert_key)
            task_alert_key = alerts[2]["idempotencyKey"]

            # 3) Second restart: neither job nor task reruns, t-cancel's alert retries (same key -> succeeds).
            final_runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            final_runner.register(
                define_job(
                    id="j-cancel",
                    interval_ms=60_000,
                    max_failures=1,
                    run_on_start=True,
                    owner={"kind": "name", "name": "owner"},
                    run=_fail_job,
                )
            )
            final_runner.register(
                define_job(
                    id="t-cancel",
                    max_failures=1,
                    owner={"kind": "name", "name": "owner"},
                    run=_fail_task,
                )
            )
            await final_runner.tick()
            self.assertEqual(job_runs, 1)
            self.assertEqual(task_runs, 1)
            self.assertEqual(alerts[3]["idempotencyKey"], task_alert_key)
            by_id = {row["id"]: row for row in final_runner.statuses()}
            self.assertTrue(by_id["j-cancel"]["ownerNotified"])
            self.assertTrue(by_id["t-cancel"]["failedTasks"][0]["ownerNotified"])

    async def test_replacement_during_send_preserves_original_delivery_and_both_keys(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "mid-send-replace.json"
            now = 1_000
            sent = []
            replaced = False
            handler_calls = []

            async def _send(p):
                nonlocal replaced
                sent.append(p)
                if not replaced and p["body"] == "first":
                    replaced = True
                    await runner.schedule_task("mid", "same-id", due_at_ms=2_000, payload={"step": 2})
                    raise _NexusError("offline")
                return {"messageId": f"m_{len(sent)}"}

            async def _handler(ctx):
                step = ctx.task["payload"]["step"]
                handler_calls.append(step)
                return {"body": "first" if step == 1 else "second"}

            runner = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            runner.register(
                define_job(id="mid", owner={"kind": "name", "name": "pm"}, backoff_ms=(500,), run=_handler)
            )
            await runner.schedule_task("mid", "same-id", due_at_ms=1_000, payload={"step": 1})
            await runner.tick()

            self.assertEqual(handler_calls, [1])
            self.assertEqual([c["body"] for c in sent], ["first"])
            original_key = sent[0]["idempotencyKey"]
            self.assertEqual(runner.statuses()[0]["pendingTasks"], 2)

            now = 2_000
            restarted = create_job_runner(
                client=_FakeClient(_send),
                state_store=FileJobStateStore(state_path),
                clock=lambda: now,
            )
            restarted.register(
                define_job(id="mid", owner={"kind": "name", "name": "pm"}, backoff_ms=(500,), run=_handler)
            )
            await restarted.tick()

            self.assertEqual(handler_calls, [1, 2])
            self.assertEqual([c["body"] for c in sent], ["first", "first", "second"])
            self.assertEqual(sent[1]["idempotencyKey"], original_key)
            self.assertNotEqual(sent[2]["idempotencyKey"], original_key)
            self.assertEqual(restarted.statuses()[0]["pendingTasks"], 0)


if __name__ == "__main__":
    unittest.main()
