"""Shared async job runner for the Nexus Python SDK.

Provides retry with exponential backoff, single owner failure notification with
verbatim Nexus error text after ``max_failures`` attempts, single catch-up after
sleep, quiet skip when there is nothing to say, atomic persisted state across
restarts (including pending replay and completed-key deduplication), muted
delivery tracking, durable one-shot tasks, and status snapshots for UI display.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

_LOG = logging.getLogger(__name__)

DEFAULT_BACKOFF_MS: tuple[int, ...] = (30_000, 120_000, 300_000)
DEFAULT_MAX_FAILURES: int = 3
_SAFE_KEY_CHARS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-")


def verbatim_error_text(error: Any) -> str:
    """Extract the most specific verbatim error text without obscuring Nexus messages."""
    for attr in ("remote_message", "remoteMessage", "message"):
        val = getattr(error, attr, None)
        if isinstance(val, str) and val.strip():
            return val.strip()
    if isinstance(error, dict):
        for key in ("remote_message", "remoteMessage", "message"):
            val = error.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    text = str(error or "").strip()
    return text or type(error).__name__


def make_job_idempotency_key(job_id: str, run_slot: str | int) -> str:
    """Build a deterministic, Gateway-safe idempotency key for a job run slot."""
    clean_job = "".join(c if c in _SAFE_KEY_CHARS else "_" for c in str(job_id or "").strip()) or "job"
    digest = hashlib.sha256(f"{job_id}|{run_slot}".encode("utf-8")).hexdigest()[:24]
    return f"job:{clean_job}:{digest}"


def _empty_store_state() -> dict[str, Any]:
    return {"version": 1, "jobs": {}, "tasks": {}, "pendingTaskDeliveries": {}}


class MemoryJobStateStore:
    """In-memory state store for tests and ephemeral jobs."""

    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self._state = json.loads(json.dumps(initial)) if initial is not None else _empty_store_state()

    async def load(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._state))

    async def save(self, state: dict[str, Any]) -> None:
        self._state = json.loads(json.dumps(state))


class FileJobStateStore:
    """Atomic JSON state store (0700 dir, 0600 file) persisted across restarts."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    async def load(self) -> dict[str, Any]:
        if not self.path.exists():
            return _empty_store_state()
        raw = self.path.read_text(encoding="utf-8")
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Corrupt job state file {self.path}: {exc}") from exc
        if not isinstance(parsed, dict):
            return _empty_store_state()
        parsed.setdefault("version", 1)
        if not isinstance(parsed.get("jobs"), dict):
            parsed["jobs"] = {}
        if not isinstance(parsed.get("tasks"), dict):
            parsed["tasks"] = {}
        if not isinstance(parsed.get("pendingTaskDeliveries"), dict):
            parsed["pendingTaskDeliveries"] = {}
        return parsed

    async def save(self, state: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            os.chmod(self.path.parent, 0o700)
        except OSError:
            pass
        payload = json.dumps(state, sort_keys=True, ensure_ascii=False) + "\n"
        fd, tmp_name = tempfile.mkstemp(prefix=f".{self.path.name}.", dir=str(self.path.parent))
        try:
            os.fchmod(fd, 0o600)
            os.write(fd, payload.encode("utf-8"))
            os.fsync(fd)
            os.close(fd)
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.close(fd)
            except OSError:
                pass
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise


def _normalize_target(target: dict[str, str] | None) -> dict[str, str] | None:
    if target is None:
        return None
    if not isinstance(target, dict):
        raise TypeError("target must be a dict like {'kind': 'name', 'name': 'pm'}")
    kind = str(target.get("kind") or "").strip()
    if kind == "name" and str(target.get("name") or "").strip():
        return {"kind": "name", "name": str(target["name"]).strip()}
    if kind == "agent" and str(target.get("agentId") or target.get("id") or "").strip():
        return {"kind": "agent", "agentId": str(target.get("agentId") or target.get("id")).strip()}
    if kind == "thread" and str(target.get("threadId") or target.get("id") or "").strip():
        return {"kind": "thread", "threadId": str(target.get("threadId") or target.get("id")).strip()}
    raise ValueError(f"Unsupported notification target: {target!r}")


def _is_muted_ack(response: Any) -> bool:
    if not isinstance(response, dict):
        return False
    if response.get("suppressed") is True or response.get("muted") is True:
        return True
    return len(response) == 0


@dataclass(frozen=True)
class JobSpec:
    """Declarative specification for one SDK-managed job."""

    id: str
    run: Callable[["JobContext"], Awaitable[Any]]
    interval_ms: int | None = None
    owner: dict[str, str] | None = None
    source: str | None = None
    backoff_ms: tuple[int, ...] = DEFAULT_BACKOFF_MS
    max_failures: int = DEFAULT_MAX_FAILURES
    timeout_ms: int | None = None
    run_on_start: bool = False


def define_job(
    *,
    id: str,
    run: Callable[["JobContext"], Awaitable[Any]],
    interval_ms: int | None = None,
    owner: dict[str, str] | None = None,
    source: str | None = None,
    backoff_ms: tuple[int, ...] = DEFAULT_BACKOFF_MS,
    max_failures: int = DEFAULT_MAX_FAILURES,
    timeout_ms: int | None = None,
    run_on_start: bool = False,
) -> JobSpec:
    """Validate and construct a :class:`JobSpec`."""
    clean_id = str(id or "").strip()
    if not clean_id:
        raise ValueError("job id must be a nonempty string")
    if not callable(run):
        raise TypeError("job run must be an async callable")
    if interval_ms is not None and (not isinstance(interval_ms, int) or isinstance(interval_ms, bool) or interval_ms <= 0):
        raise ValueError("interval_ms must be a positive integer")
    if timeout_ms is not None and (not isinstance(timeout_ms, int) or isinstance(timeout_ms, bool) or timeout_ms <= 0):
        raise ValueError("timeout_ms must be a positive integer")
    norm_owner = _normalize_target(owner)
    if max_failures < 1:
        raise ValueError("max_failures must be >= 1")
    clean_backoff = tuple(int(ms) for ms in backoff_ms if int(ms) >= 0) or DEFAULT_BACKOFF_MS
    return JobSpec(
        id=clean_id,
        run=run,
        interval_ms=interval_ms,
        owner=norm_owner,
        source=str(source).strip() if isinstance(source, str) and source.strip() else None,
        backoff_ms=clean_backoff,
        max_failures=int(max_failures),
        timeout_ms=timeout_ms,
        run_on_start=bool(run_on_start),
    )


class JobContext:
    """Execution context passed to a job handler for one run slot or task."""

    def __init__(
        self,
        runner: "JobRunner",
        job: JobSpec,
        *,
        now_ms: int,
        idempotency_key: str,
        task: dict[str, Any] | None = None,
    ) -> None:
        self._runner = runner
        self._job = job
        self.now_ms = now_ms
        self.idempotency_key = idempotency_key
        self.task = task
        self.suppressed = False
        self.sent_count = 0
        self._send_seq = 0

    def next_send_key(self) -> str:
        """Reserve and return the next deterministic per-send idempotency key for this slot."""
        send_key = make_job_idempotency_key(self._job.id, f"{self.idempotency_key}:send:{self._send_seq}")
        self._send_seq += 1
        return send_key

    async def send(
        self,
        target: dict[str, str],
        body: str,
        *,
        source: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Deliver one notification using a deterministic per-send key for this slot."""
        norm = _normalize_target(target)
        assert norm is not None
        send_key = idempotency_key if isinstance(idempotency_key, str) and idempotency_key else self.next_send_key()
        resp = await self._runner._deliver(
            norm,
            body,
            source=source or self._job.source or self._job.id,
            idempotency_key=send_key,
        )
        if _is_muted_ack(resp):
            self.suppressed = True
        else:
            self.sent_count += 1
        return resp

    def request_stop(self) -> None:
        """Ask the runner's background loop to stop cleanly after this tick finishes."""
        self._runner.request_stop()


class JobRunner:
    """Coordinates interval jobs and durable one-shot tasks over the Nexus Python SDK."""

    def __init__(
        self,
        *,
        client: Any,
        state_store: MemoryJobStateStore | FileJobStateStore | None = None,
        clock: Callable[[], int] | None = None,
        on_startup_error: Callable[[str], Any] | None = None,
    ) -> None:
        self._client = client
        self._store = state_store if state_store is not None else MemoryJobStateStore()
        self._clock = clock if clock is not None else lambda: int(time.time() * 1000)
        self._on_startup_error = on_startup_error
        self._jobs: dict[str, JobSpec] = {}
        self._state: dict[str, Any] = _empty_store_state()
        self._loaded = False
        self._last_startup_error: str | None = None
        self._last_loop_error: str | None = None
        self._startup_alerted_jobs: set[str] = set()
        self._stop_requested = False
        self._loop_task: asyncio.Task[None] | None = None
        self._active_tick: asyncio.Task[None] | None = None
        self._tick_lock: asyncio.Lock | None = None
        self._wake_event: asyncio.Event | None = None

    def _get_tick_lock(self) -> asyncio.Lock:
        if self._tick_lock is None:
            self._tick_lock = asyncio.Lock()
        return self._tick_lock

    def register(self, job: JobSpec) -> None:
        if not isinstance(job, JobSpec):
            raise TypeError("register expects a JobSpec from define_job()")
        self._jobs[job.id] = job

    async def _report_runner_error(self, kind: str, error_text: str) -> None:
        _LOG.error("JobRunner %s failure: %s", kind, error_text)
        if kind == "startup":
            self._last_startup_error = error_text
        else:
            self._last_loop_error = error_text
        if self._on_startup_error is not None:
            try:
                res = self._on_startup_error(error_text)
                if asyncio.iscoroutine(res):
                    await res
            except Exception as cb_exc:  # noqa: BLE001
                _LOG.warning("JobRunner on_startup_error callback failed: %s", verbatim_error_text(cb_exc))
        for job in list(self._jobs.values()):
            if job.owner is None or job.id in self._startup_alerted_jobs:
                continue
            try:
                await self._deliver(
                    job.owner,
                    f"Job '{job.id}' did not start ({kind} error). Reason: {error_text}",
                    source=job.source or job.id,
                    idempotency_key=make_job_idempotency_key(job.id, f"{kind}-failure:{job.id}"),
                )
                self._startup_alerted_jobs.add(job.id)
            except Exception as notify_exc:  # noqa: BLE001
                _LOG.warning(
                    "JobRunner could not notify owner of %s failure for '%s': %s",
                    kind,
                    job.id,
                    verbatim_error_text(notify_exc),
                )

    async def load(self) -> None:
        try:
            self._state = await self._store.load()
        except Exception as exc:
            await self._report_runner_error("startup", verbatim_error_text(exc))
            raise
        self._state.setdefault("version", 1)
        if not isinstance(self._state.get("jobs"), dict):
            self._state["jobs"] = {}
        if not isinstance(self._state.get("tasks"), dict):
            self._state["tasks"] = {}
        if not isinstance(self._state.get("pendingTaskDeliveries"), dict):
            self._state["pendingTaskDeliveries"] = {}
        self._last_startup_error = None
        self._startup_alerted_jobs.clear()
        self._loaded = True

    async def _ensure_loaded(self) -> None:
        if not self._loaded:
            await self.load()

    def _job_state(self, job_id: str) -> dict[str, Any]:
        jobs = self._state.setdefault("jobs", {})
        entry = jobs.get(job_id)
        if not isinstance(entry, dict):
            entry = {
                "lastRunAtMs": None,
                "nextRunAtMs": None,
                "consecutiveFailures": 0,
                "lastError": None,
                "lastOutcome": None,
                "ownerNotified": False,
                "ownerAlertSuppressed": False,
                "ownerAlertError": None,
                "ownerAlertNextRetryAtMs": None,
                "activeKey": None,
                "activeSlot": None,
                "pendingBody": None,
                "pendingTarget": None,
                "pendingKey": None,
                "lastCompletedKey": None,
                "suppressedCount": 0,
            }
            jobs[job_id] = entry
        return entry

    async def _deliver(
        self,
        target: dict[str, str],
        body: str,
        *,
        source: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        notifications = getattr(self._client, "notifications", None)
        if notifications is None or not callable(getattr(notifications, "send", None)):
            raise RuntimeError("Nexus client has no notifications.send() method")
        return await notifications.send(
            target,
            body,
            source=source,
            idempotency_key=idempotency_key,
        )

    async def _invoke_handler(self, job: JobSpec, ctx: JobContext) -> Any:
        coro = job.run(ctx)
        if job.timeout_ms is not None:
            return await asyncio.wait_for(coro, timeout=job.timeout_ms / 1000.0)
        return await coro

    async def _notify_owner_once(
        self,
        job: JobSpec,
        state: dict[str, Any],
        error_text: str,
        slot_id: str,
        *,
        now_ms: int,
    ) -> None:
        if state.get("ownerNotified") or state.get("ownerAlertSuppressed") or job.owner is None:
            return
        body = (
            f"Job '{job.id}' failed {job.max_failures} times in a row and stopped retrying. "
            f"Reason: {error_text}"
        )
        idem_key = make_job_idempotency_key(job.id, f"owner-alert:{slot_id}")
        try:
            resp = await self._deliver(
                job.owner,
                body,
                source=job.source or job.id,
                idempotency_key=idem_key,
            )
        except Exception as alert_exc:  # noqa: BLE001 - persist error and schedule alert retry
            alert_err = verbatim_error_text(alert_exc)
            state["ownerAlertError"] = alert_err
            state["ownerAlertNextRetryAtMs"] = now_ms + job.backoff_ms[0]
            _LOG.warning(
                "JobRunner failed to notify owner for exhausted job '%s' (will retry): %s",
                job.id,
                alert_err,
            )
            return
        state["ownerAlertError"] = None
        state["ownerAlertNextRetryAtMs"] = None
        if _is_muted_ack(resp):
            # Record suppression separately without claiming delivery or clearing terminal 'failed'.
            state["suppressedCount"] = int(state.get("suppressedCount") or 0) + 1
            state["ownerAlertSuppressed"] = True
            state["ownerNotified"] = False
            return
        state["ownerNotified"] = True
        state["ownerAlertSuppressed"] = False

    async def reset_job(self, job_id: str, *, run_now: bool = False) -> dict[str, Any]:
        """Clear terminal failure state so an exhausted interval job can run again."""
        await self._ensure_loaded()
        job = self._jobs.get(job_id)
        if job is None:
            raise ValueError(f"Unknown job id: {job_id}")
        now_ms = int(self._clock())
        st = self._job_state(job.id)
        st["consecutiveFailures"] = 0
        st["lastError"] = None
        st["lastOutcome"] = None
        st["ownerNotified"] = False
        st["ownerAlertSuppressed"] = False
        st["ownerAlertError"] = None
        st["ownerAlertNextRetryAtMs"] = None
        st["activeKey"] = None
        st["activeSlot"] = None
        st["pendingBody"] = None
        st["pendingTarget"] = None
        st["pendingKey"] = None
        if job.interval_ms is not None:
            st["nextRunAtMs"] = now_ms if run_now else now_ms + job.interval_ms
        await self._store.save(self._state)
        self._wake()
        return dict(st)

    async def schedule_task(
        self,
        job_id: str,
        task_id: str,
        *,
        due_at_ms: int,
        payload: dict[str, Any] | None = None,
        owner: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Persist a durable one-shot task for ``job_id``."""
        await self._ensure_loaded()
        if job_id not in self._jobs:
            raise ValueError(f"Unknown job id: {job_id}")
        clean_task = str(task_id or "").strip()
        if not clean_task:
            raise ValueError("task_id must be a nonempty string")
        key = f"{job_id}:{clean_task}"
        tasks = self._state.setdefault("tasks", {})
        existing = tasks.get(key)
        if (
            isinstance(existing, dict)
            and isinstance(existing.get("pendingBody"), str)
            and isinstance(existing.get("pendingTarget"), dict)
            and isinstance(existing.get("instanceId"), str)
        ):
            old_id = existing["instanceId"]
            deliveries = self._state.setdefault("pendingTaskDeliveries", {})
            if old_id not in deliveries:
                deliveries[old_id] = {
                    "jobId": job_id,
                    "taskId": clean_task,
                    "instanceId": old_id,
                    "target": existing["pendingTarget"],
                    "body": existing["pendingBody"],
                    "idempotencyKey": existing.get("pendingKey"),
                    "owner": existing.get("owner"),
                    "status": "pending",
                    "consecutiveFailures": int(existing.get("consecutiveFailures") or 0),
                    "lastError": existing.get("lastError"),
                    "nextRetryAtMs": int(self._clock()),
                    "ownerNotified": bool(existing.get("ownerNotified")),
                    "ownerAlertSuppressed": bool(existing.get("ownerAlertSuppressed")),
                    "ownerAlertError": existing.get("ownerAlertError"),
                    "ownerAlertNextRetryAtMs": existing.get("ownerAlertNextRetryAtMs"),
                    "suppressedCount": int(existing.get("suppressedCount") or 0),
                }
        entry: dict[str, Any] = {
            "jobId": job_id,
            "taskId": clean_task,
            "instanceId": uuid.uuid4().hex,
            "dueAtMs": int(due_at_ms),
            "payload": payload if isinstance(payload, dict) else {},
            "owner": _normalize_target(owner),
            "status": "pending",
            "consecutiveFailures": 0,
            "lastError": None,
            "ownerNotified": False,
            "ownerAlertSuppressed": False,
            "ownerAlertError": None,
            "ownerAlertNextRetryAtMs": None,
            "activeKey": None,
            "pendingBody": None,
            "pendingTarget": None,
            "pendingKey": None,
            "suppressedCount": 0,
        }
        tasks[key] = entry
        await self._store.save(self._state)
        self._wake()
        return dict(entry)

    async def cancel_task(self, job_id: str, task_id: str) -> bool:
        """Cancel and remove a pending one-shot task."""
        await self._ensure_loaded()
        key = f"{job_id}:{task_id}"
        tasks = self._state.setdefault("tasks", {})
        if key not in tasks:
            return False
        del tasks[key]
        await self._store.save(self._state)
        return True

    def _wake(self) -> None:
        if self._wake_event is not None:
            self._wake_event.set()

    def request_stop(self) -> None:
        """Signal the background loop to exit cleanly after the current tick."""
        self._stop_requested = True
        self._wake()

    async def tick(self) -> None:
        """Execute all currently due interval jobs (single catch-up) and one-shot tasks.

        Serialized with a lock so overlapping ticks never dispatch a due handler twice.
        """
        async with self._get_tick_lock():
            await self._ensure_loaded()
            now_ms = int(self._clock())

            for job in list(self._jobs.values()):
                if job.interval_ms is not None:
                    await self._run_interval_job(job, now_ms)

            deliveries = self._state.setdefault("pendingTaskDeliveries", {})
            for delivery_id in list(deliveries.keys()):
                entry = deliveries.get(delivery_id)
                if not isinstance(entry, dict):
                    continue
                job = self._jobs.get(str(entry.get("jobId") or ""))
                if job is None:
                    continue
                status = entry.get("status")
                if status == "pending" and int(entry.get("nextRetryAtMs") or 0) <= now_ms:
                    await self._run_pending_task_delivery(job, delivery_id, entry, now_ms)
                elif status == "failed":
                    retry_at = entry.get("ownerAlertNextRetryAtMs")
                    if (
                        not entry.get("ownerNotified")
                        and not entry.get("ownerAlertSuppressed")
                        and isinstance(retry_at, int)
                        and now_ms >= retry_at
                    ):
                        await self._retry_delivery_owner_alert(job, delivery_id, entry, now_ms)

            tasks = self._state.setdefault("tasks", {})
            for key in list(tasks.keys()):
                task = tasks.get(key)
                if not isinstance(task, dict):
                    continue
                job = self._jobs.get(str(task.get("jobId") or ""))
                if job is None:
                    continue
                status = task.get("status")
                if status == "pending" and int(task.get("dueAtMs") or 0) <= now_ms:
                    await self._run_task(job, key, task, now_ms)
                elif status == "failed":
                    retry_at = task.get("ownerAlertNextRetryAtMs")
                    if (
                        not task.get("ownerNotified")
                        and not task.get("ownerAlertSuppressed")
                        and isinstance(retry_at, int)
                        and now_ms >= retry_at
                    ):
                        await self._retry_task_owner_alert(job, key, task, now_ms)

    async def _run_interval_job(self, job: JobSpec, now_ms: int) -> None:
        assert job.interval_ms is not None
        st = self._job_state(job.id)
        if st.get("lastOutcome") == "failed" and int(st.get("consecutiveFailures") or 0) >= job.max_failures:
            retry_at = st.get("ownerAlertNextRetryAtMs")
            if (
                not st.get("ownerNotified")
                and not st.get("ownerAlertSuppressed")
                and isinstance(retry_at, int)
                and now_ms >= retry_at
            ):
                await self._notify_owner_once(
                    job,
                    st,
                    str(st.get("lastError") or "unknown error"),
                    str(st.get("activeSlot") or now_ms),
                    now_ms=now_ms,
                )
                await self._store.save(self._state)
            return
        if st.get("nextRunAtMs") is None:
            if not job.run_on_start:
                st["nextRunAtMs"] = now_ms + job.interval_ms
                await self._store.save(self._state)
                return
            st["nextRunAtMs"] = now_ms
        if int(st["nextRunAtMs"]) > now_ms:
            return

        slot_key = st.get("activeKey")
        slot_id = st.get("activeSlot")
        if not isinstance(slot_key, str) or not slot_key:
            # Single catch-up slot: collapse any missed intervals into one run.
            slot_id = str(now_ms // job.interval_ms)
            slot_key = make_job_idempotency_key(job.id, slot_id)
            st["activeKey"] = slot_key
            st["activeSlot"] = slot_id
            await self._store.save(self._state)

        if st.get("lastCompletedKey") == slot_key:
            st["activeKey"] = None
            st["activeSlot"] = None
            st["pendingBody"] = None
            st["pendingTarget"] = None
            st["pendingKey"] = None
            st["nextRunAtMs"] = now_ms + job.interval_ms
            await self._store.save(self._state)
            return

        ctx = JobContext(self, job, now_ms=now_ms, idempotency_key=slot_key)
        try:
            if isinstance(st.get("pendingBody"), str) and isinstance(st.get("pendingTarget"), dict):
                await ctx.send(
                    st["pendingTarget"],
                    st["pendingBody"],
                    idempotency_key=st.get("pendingKey") if isinstance(st.get("pendingKey"), str) else None,
                )
            else:
                result = await self._invoke_handler(job, ctx)
                if isinstance(result, dict) and not result.get("skip") and isinstance(result.get("body"), str):
                    target = _normalize_target(result.get("target")) or job.owner
                    if target is None:
                        raise ValueError(f"Job '{job.id}' returned a body with no target or owner")
                    pending_key = ctx.next_send_key()
                    st["pendingBody"] = result["body"]
                    st["pendingTarget"] = target
                    st["pendingKey"] = pending_key
                    await self._store.save(self._state)
                    await ctx.send(target, result["body"], idempotency_key=pending_key)
        except Exception as exc:  # noqa: BLE001 - capture verbatim failure for retry + owner notice
            err_text = verbatim_error_text(exc)
            failures = int(st.get("consecutiveFailures") or 0) + 1
            st["consecutiveFailures"] = failures
            st["lastError"] = err_text
            st["lastRunAtMs"] = now_ms
            if failures >= job.max_failures:
                st["lastOutcome"] = "failed"
                st["nextRunAtMs"] = None
                if job.owner is not None and not st.get("ownerNotified") and not st.get("ownerAlertSuppressed"):
                    st["ownerAlertNextRetryAtMs"] = now_ms
                await self._store.save(self._state)
                _LOG.error(
                    "JobRunner job '%s' exhausted after %d failures: %s",
                    job.id,
                    failures,
                    err_text,
                )
                await self._notify_owner_once(job, st, err_text, str(slot_id or now_ms), now_ms=now_ms)
                await self._store.save(self._state)
                return
            else:
                st["lastOutcome"] = "retrying"
                backoff = job.backoff_ms[min(failures - 1, len(job.backoff_ms) - 1)]
                st["nextRunAtMs"] = now_ms + backoff
                _LOG.warning(
                    "JobRunner job '%s' failed (%d/%d), retrying in %dms: %s",
                    job.id,
                    failures,
                    job.max_failures,
                    backoff,
                    err_text,
                )
            await self._store.save(self._state)
            return

        st["lastRunAtMs"] = now_ms
        st["consecutiveFailures"] = 0
        st["lastError"] = None
        st["ownerNotified"] = False
        st["ownerAlertError"] = None
        st["ownerAlertNextRetryAtMs"] = None
        st["lastCompletedKey"] = slot_key
        st["activeKey"] = None
        st["activeSlot"] = None
        st["pendingBody"] = None
        st["pendingTarget"] = None
        st["pendingKey"] = None
        st["nextRunAtMs"] = now_ms + job.interval_ms
        if ctx.suppressed:
            st["suppressedCount"] = int(st.get("suppressedCount") or 0) + 1
            st["lastOutcome"] = "suppressed"
        elif ctx.sent_count == 0:
            st["lastOutcome"] = "skipped"
        else:
            st["lastOutcome"] = "ok"
        await self._store.save(self._state)

    async def _retry_task_owner_alert(self, job: JobSpec, key: str, task: dict[str, Any], now_ms: int) -> None:
        current = self._state.setdefault("tasks", {}).get(key)
        if not isinstance(current, dict) or current.get("instanceId") != task.get("instanceId"):
            return
        owner = current.get("owner") or job.owner
        if owner is None or current.get("ownerNotified") or current.get("ownerAlertSuppressed"):
            return
        err_text = str(current.get("lastError") or "unknown error")
        instance_id = str(current.get("instanceId") or "")
        try:
            resp = await self._deliver(
                owner,
                f"Job '{job.id}' task '{current['taskId']}' failed {job.max_failures} times. Reason: {err_text}",
                source=job.source or job.id,
                idempotency_key=make_job_idempotency_key(job.id, f"task-alert:{current['taskId']}:{instance_id}"),
            )
        except Exception as alert_exc:  # noqa: BLE001 - persist error and schedule alert retry
            alert_err = verbatim_error_text(alert_exc)
            current["ownerAlertError"] = alert_err
            current["ownerAlertNextRetryAtMs"] = now_ms + job.backoff_ms[0]
            _LOG.warning(
                "JobRunner failed to notify owner for exhausted task '%s' (will retry): %s",
                key,
                alert_err,
            )
            await self._store.save(self._state)
            return
        current["ownerAlertError"] = None
        current["ownerAlertNextRetryAtMs"] = None
        if _is_muted_ack(resp):
            current["suppressedCount"] = int(current.get("suppressedCount") or 0) + 1
            current["ownerAlertSuppressed"] = True
            current["ownerNotified"] = False
        else:
            current["ownerNotified"] = True
            current["ownerAlertSuppressed"] = False
        await self._store.save(self._state)

    async def _retry_delivery_owner_alert(
        self,
        job: JobSpec,
        delivery_id: str,
        entry: dict[str, Any],
        now_ms: int,
    ) -> None:
        current = self._state.setdefault("pendingTaskDeliveries", {}).get(delivery_id)
        if not isinstance(current, dict):
            return
        owner = current.get("owner") or job.owner
        if owner is None or current.get("ownerNotified") or current.get("ownerAlertSuppressed"):
            return
        err_text = str(current.get("lastError") or "unknown error")
        try:
            resp = await self._deliver(
                owner,
                f"Job '{job.id}' task '{current['taskId']}' failed {job.max_failures} times. Reason: {err_text}",
                source=job.source or job.id,
                idempotency_key=make_job_idempotency_key(job.id, f"task-alert:{current['taskId']}:{delivery_id}"),
            )
        except Exception as alert_exc:  # noqa: BLE001 - persist error and schedule alert retry
            alert_err = verbatim_error_text(alert_exc)
            current["ownerAlertError"] = alert_err
            current["ownerAlertNextRetryAtMs"] = now_ms + job.backoff_ms[0]
            _LOG.warning(
                "JobRunner failed to notify owner for exhausted delivery '%s' (will retry): %s",
                delivery_id,
                alert_err,
            )
            await self._store.save(self._state)
            return
        current["ownerAlertError"] = None
        current["ownerAlertNextRetryAtMs"] = None
        if _is_muted_ack(resp):
            current["suppressedCount"] = int(current.get("suppressedCount") or 0) + 1
            current["ownerAlertSuppressed"] = True
            current["ownerNotified"] = False
        else:
            current["ownerNotified"] = True
            current["ownerAlertSuppressed"] = False
        await self._store.save(self._state)

    async def _run_pending_task_delivery(
        self,
        job: JobSpec,
        delivery_id: str,
        entry: dict[str, Any],
        now_ms: int,
    ) -> None:
        ctx = JobContext(self, job, now_ms=now_ms, idempotency_key=str(entry.get("idempotencyKey") or ""))
        try:
            await ctx.send(
                entry["target"],
                entry["body"],
                idempotency_key=entry.get("idempotencyKey"),
            )
        except Exception as exc:  # noqa: BLE001
            current = self._state.setdefault("pendingTaskDeliveries", {}).get(delivery_id)
            if not isinstance(current, dict):
                return
            err_text = verbatim_error_text(exc)
            failures = int(current.get("consecutiveFailures") or 0) + 1
            current["consecutiveFailures"] = failures
            current["lastError"] = err_text
            if failures >= job.max_failures:
                current["status"] = "failed"
                owner = current.get("owner") or job.owner
                if owner is not None and not current.get("ownerNotified") and not current.get("ownerAlertSuppressed"):
                    current["ownerAlertNextRetryAtMs"] = now_ms
                await self._store.save(self._state)
                _LOG.error("JobRunner task delivery '%s' exhausted after %d failures: %s", delivery_id, failures, err_text)
                await self._retry_delivery_owner_alert(job, delivery_id, current, now_ms)
                return
            backoff = job.backoff_ms[min(failures - 1, len(job.backoff_ms) - 1)]
            current["nextRetryAtMs"] = now_ms + backoff
            _LOG.warning(
                "JobRunner task delivery '%s' failed (%d/%d), retrying in %dms: %s",
                delivery_id,
                failures,
                job.max_failures,
                backoff,
                err_text,
            )
            await self._store.save(self._state)
            return

        self._state.setdefault("pendingTaskDeliveries", {}).pop(delivery_id, None)
        await self._store.save(self._state)

    async def _run_task(self, job: JobSpec, key: str, task: dict[str, Any], now_ms: int) -> None:
        instance_id = task.get("instanceId")
        if not isinstance(instance_id, str) or not instance_id:
            instance_id = uuid.uuid4().hex
            task["instanceId"] = instance_id
        slot_key = task.get("activeKey")
        if not isinstance(slot_key, str) or not slot_key:
            slot_key = make_job_idempotency_key(job.id, f"task:{task['taskId']}:{instance_id}")
            task["activeKey"] = slot_key
            await self._store.save(self._state)

        ctx = JobContext(self, job, now_ms=now_ms, idempotency_key=slot_key, task=dict(task))
        try:
            if isinstance(task.get("pendingBody"), str) and isinstance(task.get("pendingTarget"), dict):
                await ctx.send(
                    task["pendingTarget"],
                    task["pendingBody"],
                    idempotency_key=task.get("pendingKey") if isinstance(task.get("pendingKey"), str) else None,
                )
            else:
                result = await self._invoke_handler(job, ctx)
                if isinstance(result, dict) and not result.get("skip") and isinstance(result.get("body"), str):
                    target = _normalize_target(result.get("target")) or task.get("owner") or job.owner
                    if target is None:
                        raise ValueError(f"Task '{key}' returned a body with no target or owner")
                    pending_key = ctx.next_send_key()
                    # Always persist returned task deliveries independently in
                    # pendingTaskDeliveries[instanceId] before sending so any
                    # replacement with the same task_id (during run or mid-send)
                    # never drops the original instance's delivery.
                    delivery_entry: dict[str, Any] = {
                        "jobId": job.id,
                        "taskId": task["taskId"],
                        "instanceId": instance_id,
                        "target": target,
                        "body": result["body"],
                        "idempotencyKey": pending_key,
                        "owner": task.get("owner") or job.owner,
                        "status": "pending",
                        "consecutiveFailures": 0,
                        "lastError": None,
                        "nextRetryAtMs": now_ms,
                        "ownerNotified": False,
                        "ownerAlertSuppressed": False,
                        "ownerAlertError": None,
                        "ownerAlertNextRetryAtMs": None,
                        "suppressedCount": 0,
                    }
                    self._state.setdefault("pendingTaskDeliveries", {})[instance_id] = delivery_entry
                    current = self._state.setdefault("tasks", {}).get(key)
                    if isinstance(current, dict) and current.get("instanceId") == instance_id:
                        self._state["tasks"].pop(key, None)
                    await self._store.save(self._state)
                    await self._run_pending_task_delivery(job, instance_id, delivery_entry, now_ms)
                    return
        except Exception as exc:  # noqa: BLE001
            current = self._state.setdefault("tasks", {}).get(key)
            if not isinstance(current, dict) or current.get("instanceId") != instance_id:
                return
            err_text = verbatim_error_text(exc)
            failures = int(current.get("consecutiveFailures") or 0) + 1
            current["consecutiveFailures"] = failures
            current["lastError"] = err_text
            if failures >= job.max_failures:
                current["status"] = "failed"
                owner = current.get("owner") or job.owner
                if owner is not None and not current.get("ownerNotified") and not current.get("ownerAlertSuppressed"):
                    current["ownerAlertNextRetryAtMs"] = now_ms
                await self._store.save(self._state)
                _LOG.error("JobRunner task '%s' exhausted after %d failures: %s", key, failures, err_text)
                await self._retry_task_owner_alert(job, key, current, now_ms)
                return
            backoff = job.backoff_ms[min(failures - 1, len(job.backoff_ms) - 1)]
            current["dueAtMs"] = now_ms + backoff
            _LOG.warning(
                "JobRunner task '%s' failed (%d/%d), retrying in %dms: %s",
                key,
                failures,
                job.max_failures,
                backoff,
                err_text,
            )
            await self._store.save(self._state)
            return

        # Remove only this exact task instance; preserve replacements scheduled under the same ID.
        current = self._state.setdefault("tasks", {}).get(key)
        if isinstance(current, dict) and current.get("instanceId") == instance_id:
            self._state["tasks"].pop(key, None)
            await self._store.save(self._state)

    def statuses(self) -> list[dict[str, Any]]:
        """Return UI-ready status rows for all registered jobs, surfacing exhausted tasks."""
        tasks = self._state.get("tasks") if isinstance(self._state.get("tasks"), dict) else {}
        deliveries = self._state.get("pendingTaskDeliveries") if isinstance(self._state.get("pendingTaskDeliveries"), dict) else {}
        out: list[dict[str, Any]] = []
        for job in self._jobs.values():
            st = self._job_state(job.id)
            job_tasks = [t for t in tasks.values() if isinstance(t, dict) and t.get("jobId") == job.id]
            job_deliveries = [d for d in deliveries.values() if isinstance(d, dict) and d.get("jobId") == job.id]
            failed_tasks = [
                {
                    "taskId": t.get("taskId"),
                    "lastError": t.get("lastError"),
                    "consecutiveFailures": int(t.get("consecutiveFailures") or 0),
                    "ownerNotified": bool(t.get("ownerNotified")),
                    "ownerAlertSuppressed": bool(t.get("ownerAlertSuppressed")),
                    "ownerAlertError": t.get("ownerAlertError"),
                    "ownerAlertNextRetryAtMs": t.get("ownerAlertNextRetryAtMs"),
                }
                for t in (*job_tasks, *job_deliveries)
                if t.get("status") == "failed"
            ]
            pending_count = sum(1 for t in (*job_tasks, *job_deliveries) if t.get("status") == "pending")
            if st.get("lastOutcome") == "failed" or failed_tasks:
                state_label = "failed"
                last_error = st.get("lastError") or (failed_tasks[0]["lastError"] if failed_tasks else None)
            elif st.get("lastOutcome") == "retrying":
                state_label = "retrying"
                last_error = st.get("lastError")
            elif st.get("lastOutcome") in ("ok", "skipped", "suppressed"):
                state_label = st["lastOutcome"]
                last_error = None
            else:
                state_label = "idle"
                last_error = None
            out.append({
                "id": job.id,
                "state": state_label,
                "consecutiveFailures": int(st.get("consecutiveFailures") or 0),
                "lastError": last_error,
                "lastRunAtMs": st.get("lastRunAtMs"),
                "nextRunAtMs": st.get("nextRunAtMs"),
                "ownerNotified": bool(st.get("ownerNotified")),
                "ownerAlertSuppressed": bool(st.get("ownerAlertSuppressed")),
                "ownerAlertError": st.get("ownerAlertError"),
                "ownerAlertNextRetryAtMs": st.get("ownerAlertNextRetryAtMs"),
                "lastStartupError": self._last_startup_error,
                "lastLoopError": self._last_loop_error,
                "suppressedCount": int(st.get("suppressedCount") or 0),
                "pendingTasks": pending_count,
                "failedTasks": failed_tasks,
            })
        return out

    def _next_delay_s(self, now_ms: int) -> float | None:
        due: list[int] = []
        for job in self._jobs.values():
            if job.interval_ms is None:
                continue
            st = self._job_state(job.id)
            if st.get("lastOutcome") == "failed" and int(st.get("consecutiveFailures") or 0) >= job.max_failures:
                retry_at = st.get("ownerAlertNextRetryAtMs")
                if not st.get("ownerNotified") and not st.get("ownerAlertSuppressed") and isinstance(retry_at, int):
                    due.append(retry_at)
                continue
            nxt = st.get("nextRunAtMs")
            if isinstance(nxt, int):
                due.append(nxt)
        tasks = self._state.get("tasks") if isinstance(self._state.get("tasks"), dict) else {}
        for task in tasks.values():
            if not isinstance(task, dict) or task.get("jobId") not in self._jobs:
                continue
            if task.get("status") == "pending":
                due.append(int(task.get("dueAtMs") or now_ms))
            elif task.get("status") == "failed":
                retry_at = task.get("ownerAlertNextRetryAtMs")
                if not task.get("ownerNotified") and not task.get("ownerAlertSuppressed") and isinstance(retry_at, int):
                    due.append(retry_at)
        deliveries = self._state.get("pendingTaskDeliveries") if isinstance(self._state.get("pendingTaskDeliveries"), dict) else {}
        for entry in deliveries.values():
            if not isinstance(entry, dict) or entry.get("jobId") not in self._jobs:
                continue
            if entry.get("status") == "pending":
                due.append(int(entry.get("nextRetryAtMs") or now_ms))
            elif entry.get("status") == "failed":
                retry_at = entry.get("ownerAlertNextRetryAtMs")
                if not entry.get("ownerNotified") and not entry.get("ownerAlertSuppressed") and isinstance(retry_at, int):
                    due.append(retry_at)
        if not due:
            return None
        return max(0.0, (min(due) - now_ms) / 1000.0)

    def start(self) -> asyncio.Task[None]:
        """Start the single-alarm background loop on the current event loop."""
        if self._loop_task is not None and not self._loop_task.done():
            return self._loop_task
        self._stop_requested = False
        self._wake_event = asyncio.Event()
        self._loop_task = asyncio.create_task(self._run_loop())
        return self._loop_task

    async def _run_loop(self) -> None:
        while not self._stop_requested:
            try:
                await self._ensure_loaded()
                self._active_tick = asyncio.create_task(self.tick())
                try:
                    await self._active_tick
                finally:
                    self._active_tick = None
                self._last_loop_error = None
            except Exception as exc:  # noqa: BLE001 - report startup/loop failures instead of dying silently
                if not self._loaded:
                    delay: float | None = DEFAULT_BACKOFF_MS[0] / 1000.0
                else:
                    await self._report_runner_error("loop", verbatim_error_text(exc))
                    delay = DEFAULT_BACKOFF_MS[0] / 1000.0
            else:
                delay = self._next_delay_s(int(self._clock()))
            if self._stop_requested:
                break
            assert self._wake_event is not None
            self._wake_event.clear()
            try:
                if delay is None:
                    await self._wake_event.wait()
                else:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

    async def stop(self) -> None:
        """Stop the background loop, awaiting any active tick safely."""
        self._stop_requested = True
        self._wake()
        current = asyncio.current_task()
        if self._loop_task is not None and self._loop_task is not current:
            await self._loop_task
        self._loop_task = None


def create_job_runner(
    *,
    client: Any,
    state_store: MemoryJobStateStore | FileJobStateStore | None = None,
    clock: Callable[[], int] | None = None,
    on_startup_error: Callable[[str], Any] | None = None,
) -> JobRunner:
    """Create a :class:`JobRunner` bound to a Nexus Python SDK client."""
    return JobRunner(
        client=client,
        state_store=state_store,
        clock=clock,
        on_startup_error=on_startup_error,
    )
