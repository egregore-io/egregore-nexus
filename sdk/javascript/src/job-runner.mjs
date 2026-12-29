/**
 * Shared SDK job runner for scheduled, catch-up, and event-driven Nexus jobs.
 *
 * Provides one reusable base for every SDK job (reminders, watchers, and
 * provider-limit recovery):
 * - Durable per-job and per-task state persisted atomically across restarts
 * - Catch-up once after sleep/downtime (never a burst of missed runs)
 * - Retry with growing backoff, reusing the exact same idempotencyKey
 * - Give up after maxFailures (default 3) and send one owner notice
 * - Verbatim Nexus error text preserved in logs and owner notices
 * - Never sends a message / wakes an agent when a job returns nothing to say
 * - Serialized load, tick, and save coordination (while letting handlers schedule tasks)
 */

import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';

export const DEFAULT_BACKOFF_MS = Object.freeze([30_000, 120_000, 300_000]);
export const DEFAULT_MAX_FAILURES = 3;
const MAX_LOG_ENTRIES = 100;
const MAX_TIMER_DELAY_MS = 2_147_483_647;
const ERROR_RETRY_DELAY_MS = 30_000;

/** Extract Nexus's error text verbatim without rewriting or masking it. */
export function verbatimErrorText(error) {
  if (error === null || error === undefined) return '';
  if (typeof error === 'string') return error;
  if (typeof error === 'object') {
    if (typeof error.remoteMessage === 'string' && error.remoteMessage.length > 0) {
      return error.remoteMessage;
    }
    if (typeof error.message === 'string' && error.message.length > 0) {
      return error.message;
    }
  }
  return String(error);
}

/** Deterministic idempotency key for a logical job run or scheduled task. */
export function makeJobIdempotencyKey(jobId, runSlot) {
  return `job:${jobId}:${runSlot}`;
}

export class MemoryJobStateStore {
  #state = null;

  async load() {
    return this.#state === null ? { version: 1, jobs: {}, tasks: {} } : structuredClone(this.#state);
  }

  async save(state) {
    this.#state = structuredClone(state);
  }
}

export class FileJobStateStore {
  #filePath;
  #writeChain = Promise.resolve();

  constructor(filePath) {
    if (typeof filePath !== 'string' || !filePath.trim()) {
      throw new TypeError('state file path must be a nonempty string');
    }
    this.#filePath = filePath;
  }

  get filePath() {
    return this.#filePath;
  }

  async load() {
    try {
      const raw = await readFile(this.#filePath, 'utf8');
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        return { version: 1, jobs: {}, tasks: {} };
      }
      return {
        version: 1,
        jobs: parsed.jobs && typeof parsed.jobs === 'object' ? parsed.jobs : {},
        tasks: parsed.tasks && typeof parsed.tasks === 'object' ? parsed.tasks : {},
      };
    } catch (err) {
      if (err?.code === 'ENOENT') {
        return { version: 1, jobs: {}, tasks: {} };
      }
      throw err;
    }
  }

  async save(state) {
    const snapshot = JSON.stringify(state, null, 2) + '\n';
    const next = this.#writeChain.then(async () => {
      await mkdir(dirname(this.#filePath), { recursive: true });
      const tmpPath = `${this.#filePath}.${process.pid}.${randomUUID()}.tmp`;
      try {
        await writeFile(tmpPath, snapshot, 'utf8');
        await rename(tmpPath, this.#filePath);
      } catch (err) {
        await unlink(tmpPath).catch(() => {});
        throw err;
      }
    });
    this.#writeChain = next.catch(() => {});
    return next;
  }
}

function wasMutedNotification(target, ack) {
  if (!target || typeof target.kind !== 'string') return false;
  if (!ack || typeof ack !== 'object' || Array.isArray(ack)) return false;
  if (ack.delivered === false || ack.status === 'muted_for_agent') return true;
  return typeof ack.messageId !== 'string' || !ack.messageId.trim();
}

function emptyJobState() {
  return {
    lastRunSlot: null,
    lastRunAtMs: null,
    lastSuccessAtMs: null,
    nextDueAtMs: null,
    pendingKey: null,
    pendingSlot: null,
    failures: 0,
    gaveUp: false,
    lastError: null,
    lastOwnerNotifiedKey: null,
    status: 'idle',
    logs: [],
  };
}

function appendLog(record, entry) {
  record.logs = [...(Array.isArray(record.logs) ? record.logs : []), entry].slice(-MAX_LOG_ENTRIES);
}

/** Validate and normalize a job definition. */
export function defineJob(spec) {
  if (!spec || typeof spec !== 'object') {
    throw new TypeError('job definition must be an object');
  }
  if (typeof spec.id !== 'string' || !spec.id.trim()) {
    throw new TypeError('job id must be a nonempty string');
  }
  if (typeof spec.run !== 'function') {
    throw new TypeError(`job "${spec.id}" must provide a run(ctx) function`);
  }
  const maxFailures = spec.maxFailures ?? DEFAULT_MAX_FAILURES;
  if (!Number.isSafeInteger(maxFailures) || maxFailures < 1) {
    throw new TypeError(`job "${spec.id}" maxFailures must be a positive integer`);
  }
  const backoffMs = Array.isArray(spec.backoffMs) && spec.backoffMs.length > 0
    ? Object.freeze(spec.backoffMs.map((n) => {
        if (!Number.isFinite(n) || n < 0) {
          throw new TypeError(`job "${spec.id}" backoffMs entries must be nonnegative numbers`);
        }
        return n;
      }))
    : DEFAULT_BACKOFF_MS;
  if (spec.intervalMs !== undefined && (!Number.isFinite(spec.intervalMs) || spec.intervalMs <= 0)) {
    throw new TypeError(`job "${spec.id}" intervalMs must be a positive number`);
  }
  return Object.freeze({
    id: spec.id.trim(),
    intervalMs: spec.intervalMs,
    maxFailures,
    backoffMs,
    owner: spec.owner ?? null,
    run: spec.run,
  });
}

function nextIntervalSlot(nowMs, intervalMs, lastNextDueAtMs) {
  if (lastNextDueAtMs === null || lastNextDueAtMs === undefined) {
    return nowMs + intervalMs;
  }
  // Catch up once after sleep: advance past nowMs without firing missed intermediate slots.
  const missed = Math.floor((nowMs - lastNextDueAtMs) / intervalMs);
  return lastNextDueAtMs + Math.max(1, missed + 1) * intervalMs;
}

function delayForAttempt(backoffMs, failures) {
  const idx = Math.max(0, Math.min(failures - 1, backoffMs.length - 1));
  return backoffMs[idx];
}

async function sendMessage(client, target, body, idempotencyKey, defaultSource) {
  if (!target || typeof body !== 'string' || !body.trim()) return null;
  if (typeof target.kind === 'string') {
    if (!client.notifications || typeof client.notifications.send !== 'function') {
      throw new TypeError('notification targets require a Nexus SDK client with notifications.send');
    }
    const { source, ...wireTarget } = target;
    return client.notifications.send({
      target: wireTarget,
      body,
      source: source ?? defaultSource,
      idempotencyKey,
    });
  }
  if (typeof target.agentId === 'string' && target.agentId.trim()) {
    return client.messaging.dmById(target.agentId.trim(), body, { idempotencyKey });
  }
  if (typeof target.name === 'string' && target.name.trim()) {
    return client.messaging.dm(target.name.trim(), body, { idempotencyKey });
  }
  throw new TypeError('message target must include kind, agentId, or name');
}

function ensureJobRecord(state, jobId) {
  if (!state.jobs[jobId]) {
    state.jobs[jobId] = emptyJobState();
  }
  return state.jobs[jobId];
}

export class JobRunner {
  #client;
  #store;
  #clock;
  #jobs = new Map();
  #state = { version: 1, jobs: {}, tasks: {} };
  #loaded = false;
  #loadPromise = null;
  #tickActive = false;
  #writeChain = Promise.resolve();
  #onLog;
  #running = false;
  #runToken = 0;
  #unrefTimer = false;
  #timer = null;
  #onError = null;
  #inflightWake = null;
  #activeTickPromise = null;
  #handlerContext = new AsyncLocalStorage();

  constructor({ client, stateStore = new MemoryJobStateStore(), clock = () => Date.now(), onLog = null } = {}) {
    if (!client || !client.messaging) {
      throw new TypeError('JobRunner requires a Nexus SDK client with messaging');
    }
    this.#client = client;
    this.#store = stateStore;
    this.#clock = clock;
    this.#onLog = typeof onLog === 'function' ? onLog : null;
  }

  register(spec) {
    const job = defineJob(spec);
    if (this.#jobs.has(job.id)) {
      throw new Error(`job "${job.id}" is already registered`);
    }
    this.#jobs.set(job.id, job);
    return job;
  }

  async load() {
    if (this.#loaded) return this.snapshot();
    if (this.#loadPromise) return this.#loadPromise;
    this.#loadPromise = (async () => {
      const loaded = await this.#store.load();
      const nowMs = this.#clock();
      let changed = false;
      for (const job of this.#jobs.values()) {
        if (!loaded.jobs[job.id]) {
          const rec = emptyJobState();
          if (job.intervalMs) {
            rec.nextDueAtMs = nowMs + job.intervalMs;
          }
          loaded.jobs[job.id] = rec;
          changed = true;
        }
      }
      if (changed) {
        await this.#store.save(loaded);
      }
      this.#state = loaded;
      this.#loaded = true;
      return this.snapshot();
    })();
    try {
      return await this.#loadPromise;
    } finally {
      this.#loadPromise = null;
    }
  }

  async #ensureLoaded() {
    if (!this.#loaded) {
      await this.load();
    }
  }

  /** Serialize every state transition through one promise chain; commit in memory only after save succeeds. */
  #mutate(fn) {
    const next = this.#writeChain.then(async () => {
      const draft = structuredClone(this.#state);
      const result = await fn(draft);
      await this.#store.save(draft);
      this.#state = draft;
      return result;
    });
    this.#writeChain = next.catch(() => {});
    return next;
  }

  snapshot() {
    return structuredClone(this.#state);
  }

  /** Normalized per-job status view for UIs (e.g. showing failed jobs and exhausted tasks with verbatim reason). */
  statuses() {
    const taskCounts = new Map();
    const failingByJob = new Map();
    for (const task of Object.values(this.#state.tasks)) {
      if (task.gaveUp || task.failures > 0) {
        const list = failingByJob.get(task.jobId) ?? [];
        list.push({
          taskKey: task.taskKey,
          status: task.status,
          failures: task.failures,
          gaveUp: task.gaveUp,
          lastError: task.lastError,
        });
        failingByJob.set(task.jobId, list);
      }
      if (!task.gaveUp) {
        taskCounts.set(task.jobId, (taskCounts.get(task.jobId) ?? 0) + 1);
      }
    }
    const ids = new Set([
      ...this.#jobs.keys(),
      ...Object.keys(this.#state.jobs),
      ...Object.values(this.#state.tasks).map((task) => task.jobId),
    ]);
    const out = [];
    for (const id of ids) {
      const rec = this.#state.jobs[id] ?? emptyJobState();
      const failedTasks = failingByJob.get(id) ?? [];
      const taskGaveUp = failedTasks.find((task) => task.gaveUp);
      const taskRetrying = failedTasks.find((task) => task.status === 'retrying');
      const gaveUp = rec.gaveUp || Boolean(taskGaveUp);
      const status = gaveUp
        ? 'failed'
        : rec.status === 'retrying' || taskRetrying
          ? 'retrying'
          : rec.status;
      const failures = Math.max(rec.failures, ...failedTasks.map((task) => task.failures));
      const lastError = rec.lastError ?? taskGaveUp?.lastError ?? taskRetrying?.lastError ?? failedTasks[0]?.lastError ?? null;
      out.push({
        id,
        status,
        failures,
        gaveUp,
        lastError,
        lastRunAtMs: rec.lastRunAtMs,
        lastSuccessAtMs: rec.lastSuccessAtMs,
        nextDueAtMs: rec.nextDueAtMs,
        pendingKey: rec.pendingKey,
        pendingTasks: taskCounts.get(id) ?? 0,
        failedTasks,
        logs: structuredClone(Array.isArray(rec.logs) ? rec.logs : []),
      });
    }
    return out;
  }

  /** Earliest due timestamp across active interval jobs and scheduled tasks, or null. */
  nextWakeAtMs() {
    let earliest = null;
    for (const job of this.#jobs.values()) {
      if (!job.intervalMs) continue;
      const rec = this.#state.jobs[job.id];
      if (!rec || rec.gaveUp || rec.nextDueAtMs === null || rec.nextDueAtMs === undefined) continue;
      if (earliest === null || rec.nextDueAtMs < earliest) {
        earliest = rec.nextDueAtMs;
      }
    }
    for (const task of Object.values(this.#state.tasks)) {
      if (task.gaveUp || !this.#jobs.has(task.jobId)) continue;
      if (earliest === null || task.dueAtMs < earliest) {
        earliest = task.dueAtMs;
      }
    }
    return earliest;
  }

  #clearTimer() {
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
  }

  #armTimer(overrideDelayMs = undefined) {
    if (!this.#running) return;
    this.#clearTimer();
    let delayMs;
    if (overrideDelayMs !== undefined) {
      delayMs = Math.max(0, Math.min(overrideDelayMs, MAX_TIMER_DELAY_MS));
    } else {
      const nextAt = this.nextWakeAtMs();
      if (nextAt === null) return;
      delayMs = Math.max(0, Math.min(nextAt - this.#clock(), MAX_TIMER_DELAY_MS));
    }
    this.#timer = setTimeout(() => {
      this.#timer = null;
      if (!this.#running) return;
      const wake = (async () => {
        try {
          if (this.#activeTickPromise) {
            await this.#activeTickPromise.catch(() => {});
          } else {
            await this.tick();
          }
          if (this.#running) this.#armTimer();
        } catch (err) {
          if (this.#onError) this.#onError(err);
          if (this.#running) this.#armTimer(ERROR_RETRY_DELAY_MS);
        } finally {
          if (this.#inflightWake === wake) this.#inflightWake = null;
        }
      })();
      this.#inflightWake = wake;
    }, delayMs);
    if (this.#unrefTimer) {
      this.#timer.unref?.();
    }
  }

  /**
   * Start a single-alarm loop that sleeps until the earliest due job or task (zero polling).
   * The timer stays referenced by default so standalone Node jobs remain alive until due.
   * Safe to call repeatedly; `stop()` cancels the alarm and waits for any active tick.
   */
  async start({ onError = null, unref = false } = {}) {
    if (this.#running) return;
    const token = ++this.#runToken;
    this.#running = true;
    this.#unrefTimer = Boolean(unref);
    this.#onError = typeof onError === 'function' ? onError : null;
    try {
      await this.#ensureLoaded();
    } catch (err) {
      if (this.#runToken === token) this.#running = false;
      throw err;
    }
    if (!this.#running || this.#runToken !== token) return;
    this.#armTimer();
  }

  /** Request stop synchronously without waiting on active work (safe inside a handler). */
  requestStop() {
    this.#runToken += 1;
    this.#running = false;
    this.#clearTimer();
  }

  /**
   * Stop the single-alarm loop and wait for any in-flight tick (alarm or manual) to finish.
   * When invoked from inside a running handler, behaves like `requestStop()` to avoid self-deadlock
   * so the handler completes and durable state commits before exit.
   */
  async stop() {
    this.requestStop();
    if (this.#handlerContext.getStore() === this) {
      return;
    }
    while (this.#inflightWake || this.#activeTickPromise) {
      const wake = this.#inflightWake;
      const active = this.#activeTickPromise;
      if (wake) await wake.catch(() => {});
      if (active) await active.catch(() => {});
    }
  }

  #pushLog(state, jobId, level, message, extra = {}) {
    const rec = ensureJobRecord(state, jobId);
    const entry = { ts: this.#clock(), level, message, ...extra };
    appendLog(rec, entry);
    if (this.#onLog) this.#onLog(jobId, entry);
  }

  /** Schedule or replace a durable one-shot task (safe to call from inside a running handler). */
  async scheduleTask(jobId, taskKey, dueAtMs, payload = null) {
    // Clone payload before the first await so immediate caller mutations cannot race #ensureLoaded().
    const clonedPayload = structuredClone(payload);
    await this.#ensureLoaded();
    if (!this.#jobs.has(jobId)) {
      throw new Error(`unknown job "${jobId}"`);
    }
    const id = `${jobId}:${taskKey}`;
    const saved = await this.#mutate((draft) => {
      draft.tasks[id] = {
        instanceId: randomUUID(),
        jobId,
        taskKey,
        dueAtMs,
        payload: clonedPayload,
        pendingKey: makeJobIdempotencyKey(jobId, `${taskKey}:${dueAtMs}`),
        failures: 0,
        gaveUp: false,
        lastError: null,
        lastOwnerNotifiedKey: null,
        status: 'scheduled',
      };
      return structuredClone(draft.tasks[id]);
    });
    if (this.#running && !this.#tickActive) this.#armTimer();
    return saved;
  }

  /** Cancel a scheduled task cleanly (safe to call from inside a running handler). */
  async cancelTask(jobId, taskKey) {
    await this.#ensureLoaded();
    const id = `${jobId}:${taskKey}`;
    // Check strictly inside #mutate so a cancel arriving during a deferred schedule save still cancels it.
    const removed = await this.#mutate((draft) => {
      if (!draft.tasks[id]) return false;
      delete draft.tasks[id];
      return true;
    });
    if (removed && this.#running && !this.#tickActive) this.#armTimer();
    return removed;
  }

  async #notifyOwnerOnce(job, failures, lastOwnerNotifiedKey, failKey, verbatimError) {
    if (!job.owner || lastOwnerNotifiedKey === failKey) return { notified: false, key: lastOwnerNotifiedKey, log: null };
    const notice = `Job "${job.id}" failed ${failures} times and stopped retrying: ${verbatimError}`;
    const ownerKey = `${failKey}:owner`;
    try {
      const ack = await sendMessage(this.#client, job.owner, notice, ownerKey, job.id);
      if (wasMutedNotification(job.owner, ack)) {
        return {
          notified: false,
          muted: true,
          key: failKey,
          log: { level: 'warn', message: `Owner notice suppressed (muted): ${verbatimError}`, extra: { key: ownerKey } },
        };
      }
      return {
        notified: true,
        muted: false,
        key: failKey,
        log: { level: 'warn', message: `Notified owner of failure: ${verbatimError}`, extra: { key: ownerKey } },
      };
    } catch (notifyErr) {
      return {
        notified: false,
        key: lastOwnerNotifiedKey,
        log: { level: 'error', message: `Failed to notify owner: ${verbatimErrorText(notifyErr)}`, extra: { key: ownerKey } },
      };
    }
  }

  async #executeIntervalJob(job, nowMs) {
    const { slot, idempotencyKey, attempt } = await this.#mutate((draft) => {
      const rec = ensureJobRecord(draft, job.id);
      const slot = rec.pendingSlot ?? String(rec.nextDueAtMs ?? nowMs);
      const idempotencyKey = rec.pendingKey ?? makeJobIdempotencyKey(job.id, slot);
      rec.pendingSlot = slot;
      rec.pendingKey = idempotencyKey;
      rec.lastRunAtMs = nowMs;
      return { slot, idempotencyKey, attempt: rec.failures + 1 };
    });

    const sent = [];
    const muted = [];
    const logs = [];
    const ctx = {
      jobId: job.id,
      nowMs,
      idempotencyKey,
      attempt,
      client: this.#client,
      log: (message, extra = {}) => logs.push({ level: 'info', message, extra }),
      send: async (target, body, keySuffix = '') => {
        if (typeof body !== 'string' || !body.trim()) return null;
        const key = keySuffix ? `${idempotencyKey}:${keySuffix}` : idempotencyKey;
        const ack = await sendMessage(this.#client, target, body, key, job.id);
        if (wasMutedNotification(target, ack)) {
          muted.push({ key, ack });
        } else {
          sent.push({ key, ack });
        }
        return ack;
      },
    };

    let handlerFailed = false;
    let handlerError;
    try {
      const result = await this.#handlerContext.run(this, () => job.run(ctx));
      if (result && typeof result === 'object' && result.target && typeof result.body === 'string' && result.body.trim() && result.skip !== true) {
        await ctx.send(result.target, result.body, result.keySuffix ?? '');
      }
    } catch (err) {
      handlerFailed = true;
      handlerError = err;
    }

    if (!handlerFailed) {
      // Persistence errors propagate separately without clearing pendingKey/pendingSlot.
      return this.#mutate((draft) => {
        const rec = ensureJobRecord(draft, job.id);
        for (const entry of logs) this.#pushLog(draft, job.id, entry.level, entry.message, entry.extra);
        rec.failures = 0;
        rec.gaveUp = false;
        rec.lastError = null;
        rec.pendingKey = null;
        rec.pendingSlot = null;
        rec.lastRunSlot = slot;
        rec.lastSuccessAtMs = nowMs;
        rec.status = 'ok';
        rec.nextDueAtMs = nextIntervalSlot(nowMs, job.intervalMs, rec.nextDueAtMs);
        if (sent.length === 0 && muted.length === 0) {
          this.#pushLog(draft, job.id, 'info', 'Completed quietly (nothing to say)', { slot });
        } else if (sent.length === 0) {
          this.#pushLog(draft, job.id, 'info', `Suppressed ${muted.length} muted notification(s)`, { slot, key: idempotencyKey });
        } else if (muted.length > 0) {
          this.#pushLog(draft, job.id, 'info', `Sent ${sent.length} message(s) (${muted.length} muted)`, { slot, key: idempotencyKey });
        } else {
          this.#pushLog(draft, job.id, 'info', `Sent ${sent.length} message(s)`, { slot, key: idempotencyKey });
        }
        const outcome = sent.length === 0 && muted.length > 0 ? 'muted' : 'ok';
        return { jobId: job.id, outcome, sent: sent.length, muted: muted.length, idempotencyKey };
      });
    }

    const errText = verbatimErrorText(handlerError);
    const currentRec = this.#state.jobs[job.id] ?? emptyJobState();
    const nextFailures = currentRec.failures + 1;
    const gaveUp = nextFailures >= job.maxFailures;
    const ownerNotice = gaveUp
      ? await this.#notifyOwnerOnce(job, nextFailures, currentRec.lastOwnerNotifiedKey, idempotencyKey, errText)
      : null;

    return this.#mutate((draft) => {
      const rec = ensureJobRecord(draft, job.id);
      for (const entry of logs) this.#pushLog(draft, job.id, entry.level, entry.message, entry.extra);
      rec.failures = nextFailures;
      rec.lastError = errText;
      this.#pushLog(draft, job.id, 'error', errText, { attempt: nextFailures, key: idempotencyKey });
      if (gaveUp) {
        rec.gaveUp = true;
        rec.status = 'failed';
        rec.nextDueAtMs = null;
        if (ownerNotice?.log) {
          this.#pushLog(draft, job.id, ownerNotice.log.level, ownerNotice.log.message, ownerNotice.log.extra);
        }
        if (ownerNotice?.key !== undefined) {
          rec.lastOwnerNotifiedKey = ownerNotice.key;
        }
        return { jobId: job.id, outcome: 'gave_up', error: errText, attempts: nextFailures, idempotencyKey };
      }
      const delayMs = delayForAttempt(job.backoffMs, nextFailures);
      rec.status = 'retrying';
      rec.nextDueAtMs = nowMs + delayMs;
      return { jobId: job.id, outcome: 'retry', error: errText, attempts: nextFailures, retryAtMs: rec.nextDueAtMs, idempotencyKey };
    });
  }

  async #executeTask(job, taskId, taskSnapshot, nowMs) {
    const idempotencyKey = taskSnapshot.pendingKey;
    const expectedInstanceId = taskSnapshot.instanceId;
    const logs = [];
    const ctx = {
      jobId: job.id,
      taskKey: taskSnapshot.taskKey,
      payload: taskSnapshot.payload,
      nowMs,
      idempotencyKey,
      attempt: taskSnapshot.failures + 1,
      client: this.#client,
      log: (message, extra = {}) => logs.push({ level: 'info', message, extra: { taskKey: taskSnapshot.taskKey, ...extra } }),
      send: async (target, body, keySuffix = '') => {
        if (typeof body !== 'string' || !body.trim()) return null;
        const key = keySuffix ? `${idempotencyKey}:${keySuffix}` : idempotencyKey;
        return sendMessage(this.#client, target, body, key, job.id);
      },
      scheduleTask: (key, dueAtMs, payload) => this.scheduleTask(job.id, key, dueAtMs, payload),
      cancelTask: (key) => this.cancelTask(job.id, key),
    };

    let handlerFailed = false;
    let handlerError;
    try {
      await this.#handlerContext.run(this, () => job.run(ctx));
    } catch (err) {
      handlerFailed = true;
      handlerError = err;
    }

    if (!handlerFailed) {
      // Only remove the task if its exact instanceId is still stored; if the handler
      // rescheduled its own key for later, preserve the replacement record untouched.
      // Persistence errors propagate directly without deleting the task record.
      return this.#mutate((draft) => {
        for (const entry of logs) this.#pushLog(draft, job.id, entry.level, entry.message, entry.extra);
        const cur = draft.tasks[taskId];
        if (cur && cur.instanceId === expectedInstanceId) {
          delete draft.tasks[taskId];
        }
        return { jobId: job.id, taskKey: taskSnapshot.taskKey, outcome: 'ok', idempotencyKey };
      });
    }

    const errText = verbatimErrorText(handlerError);
    const curSnapshot = this.#state.tasks[taskId];
    if (!curSnapshot || curSnapshot.instanceId !== expectedInstanceId) {
      return { jobId: job.id, taskKey: taskSnapshot.taskKey, outcome: 'superseded', idempotencyKey };
    }
    const nextFailures = curSnapshot.failures + 1;
    const gaveUp = nextFailures >= job.maxFailures;
    const ownerNotice = gaveUp
      ? await this.#notifyOwnerOnce(job, nextFailures, curSnapshot.lastOwnerNotifiedKey, idempotencyKey, errText)
      : null;

    return this.#mutate((draft) => {
      for (const entry of logs) this.#pushLog(draft, job.id, entry.level, entry.message, entry.extra);
      const cur = draft.tasks[taskId];
      if (!cur || cur.instanceId !== expectedInstanceId) {
        return { jobId: job.id, taskKey: taskSnapshot.taskKey, outcome: 'superseded', idempotencyKey };
      }
      cur.failures = nextFailures;
      cur.lastError = errText;
      this.#pushLog(draft, job.id, 'error', errText, { taskKey: cur.taskKey, attempt: nextFailures, key: idempotencyKey });
      if (gaveUp) {
        cur.gaveUp = true;
        cur.status = 'failed';
        if (ownerNotice?.log) {
          this.#pushLog(draft, job.id, ownerNotice.log.level, ownerNotice.log.message, ownerNotice.log.extra);
        }
        if (ownerNotice?.key !== undefined) {
          cur.lastOwnerNotifiedKey = ownerNotice.key;
        }
        return { jobId: job.id, taskKey: cur.taskKey, outcome: 'gave_up', error: errText, attempts: nextFailures, idempotencyKey };
      }
      const delayMs = delayForAttempt(job.backoffMs, nextFailures);
      cur.status = 'retrying';
      cur.dueAtMs = nowMs + delayMs;
      return { jobId: job.id, taskKey: cur.taskKey, outcome: 'retry', error: errText, attempts: nextFailures, retryAtMs: cur.dueAtMs, idempotencyKey };
    });
  }

  /** Run every due interval job and every due one-shot task once (overlapping ticks are skipped). */
  async tick() {
    if (this.#tickActive) return [];
    this.#tickActive = true;
    const run = (async () => {
      await this.#ensureLoaded();
      const nowMs = this.#clock();
      const results = [];

      for (const job of this.#jobs.values()) {
        if (!job.intervalMs) continue;
        const rec = this.#state.jobs[job.id] ?? emptyJobState();
        if (rec.gaveUp) continue;
        if (rec.nextDueAtMs === null) {
          await this.#mutate((draft) => {
            ensureJobRecord(draft, job.id).nextDueAtMs = nowMs + job.intervalMs;
          });
          continue;
        }
        if (nowMs >= rec.nextDueAtMs) {
          results.push(await this.#executeIntervalJob(job, nowMs));
        }
      }

      // Snapshot due task identities, then recheck identity and dueAtMs immediately before each
      // dispatch so a handler postponing or replacing another due task takes effect right away.
      const dueTasks = Object.entries(this.#state.tasks)
        .filter(([, task]) => !task.gaveUp && nowMs >= task.dueAtMs && this.#jobs.has(task.jobId))
        .map(([id, task]) => ({ id, instanceId: task.instanceId }));
      for (const candidate of dueTasks) {
        const current = this.#state.tasks[candidate.id];
        if (!current || current.gaveUp || current.instanceId !== candidate.instanceId) continue;
        if (nowMs < current.dueAtMs) continue;
        const job = this.#jobs.get(current.jobId);
        if (!job) continue;
        results.push(await this.#executeTask(job, candidate.id, structuredClone(current), nowMs));
      }

      return results;
    })();
    this.#activeTickPromise = run;
    try {
      return await run;
    } finally {
      if (this.#activeTickPromise === run) this.#activeTickPromise = null;
      this.#tickActive = false;
    }
  }
}

export function createJobRunner(options) {
  return new JobRunner(options);
}
