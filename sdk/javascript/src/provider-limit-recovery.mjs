/**
 * Provider-limit recovery policy built on the shared SDK job runner.
 *
 * Keeps Nexus strictly a message broker:
 * - Reacts to provider refusal facts (`provider_refused` / `quota_exhausted`),
 *   upstream success facts (`upstream_ok`), runtime exit facts (`runtime_exited`),
 *   and explicit runtime restarts (`runtime_started`).
 * - Uses absolute minute-bucketed `resetAtMs` as `cycleId` so identical relative
 *   delays at different times form distinct cycles while ticking countdowns for
 *   the same reset stay on one cycle.
 * - At `reset + 1 minute`: releases the hold, revives an exited non-operator-stopped
 *   runtime only when work was interrupted or mail is waiting (verifying
 *   `lifecycleStatus` to `resumed` before continuing), and sends one short
 *   continuation message only when a turn was interrupted and queue state is known
 *   to be empty.
 * - Arms a durable confirmation deadline after sending so silence/no-answer
 *   escalates from `+1m` to `+5m` and then to one operator notice (no further
 *   retries until a newer reset cycle arrives).
 * - Preserves `operatorStopped` across new and untimed refusals until an
 *   explicit restart clears it.
 * - Reconciles `JobRunner` task state (`payload`, `attempt`, `phase`, `dueAtMs`)
 *   against durable policy state on both `load()` and replay.
 * - Formats one-line DM availability notices from Nexus send-ack facts without
 *   ever notifying scripts, jobs, or suppressed repeat sends.
 */

import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import { createJobRunner, verbatimErrorText } from './job-runner.mjs';

export const PROVIDER_LIMIT_JOB_ID = 'provider-limit-recovery';
export const FIRST_RETRY_OFFSET_MS = 60_000;
export const SECOND_RETRY_OFFSET_MS = 5 * 60_000;
export const DEFAULT_CONFIRMATION_TIMEOUT_MS = 60_000;
export const DEFAULT_LIFECYCLE_POLL_INTERVAL_MS = 500;
export const DEFAULT_LIFECYCLE_POLL_TIMEOUT_MS = 30_000;
export const MAX_RESET_DELAY_MS = 7 * 24 * 60 * 60 * 1_000;
export const CYCLE_BUCKET_MS = 60_000;
export const CONTINUATION_MESSAGE = 'The usage limit window has reset. Please continue where you stopped.';

const UNIT_SECONDS = Object.freeze({
  s: 1,
  sec: 1,
  secs: 1,
  second: 1,
  seconds: 1,
  m: 60,
  min: 60,
  mins: 60,
  minute: 60,
  minutes: 60,
  h: 3_600,
  hr: 3_600,
  hrs: 3_600,
  hour: 3_600,
  hours: 3_600,
  d: 86_400,
  day: 86_400,
  days: 86_400,
});

const MONTH_INDEX = Object.freeze({
  jan: 1, january: 1,
  feb: 2, february: 2,
  mar: 3, march: 3,
  apr: 4, april: 4,
  may: 5,
  jun: 6, june: 6,
  jul: 7, july: 7,
  aug: 8, august: 8,
  sep: 9, sept: 9, september: 9,
  oct: 10, october: 10,
  nov: 11, november: 11,
  dec: 12, december: 12,
});

const ACTIVE_TASK_STATUSES = new Set(['scheduled', 'scheduled_retry', 'attempting', 'awaiting_confirmation']);
const TERMINAL_LIFECYCLE_FAILURES = new Set(['failed', 'cancelled', 'unknown']);

export class MemoryLimitStateStore {
  #state = null;

  async load() {
    return this.#state === null ? { version: 1, sessions: {} } : structuredClone(this.#state);
  }

  async save(state) {
    this.#state = structuredClone(state);
  }
}

export class FileLimitStateStore {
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
        return { version: 1, sessions: {} };
      }
      return {
        version: 1,
        sessions: parsed.sessions && typeof parsed.sessions === 'object' ? parsed.sessions : {},
      };
    } catch (err) {
      if (err?.code === 'ENOENT') {
        return { version: 1, sessions: {} };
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

/** Bucket an absolute reset timestamp to a stable cycle id (1-minute granularity). */
export function computeCycleId(resetAtMs) {
  if (typeof resetAtMs !== 'number' || !Number.isFinite(resetAtMs)) return null;
  return String(Math.round(resetAtMs / CYCLE_BUCKET_MS) * CYCLE_BUCKET_MS);
}

function parseRelativeDurationMs(raw) {
  const tokens = raw
    .split(/\s+/u)
    .map((t) => t.replace(/[,.;]+$/u, ''))
    .filter((t) => t && t !== 'and');
  if (tokens.length === 0) return null;
  let totalSecs = 0;
  let matched = false;
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i];
    const m = /^(\d+)([a-z]*)$/iu.exec(token);
    if (!m) return null;
    const value = Number(m[1]);
    let unit = m[2].toLowerCase();
    if (!unit) {
      const next = tokens[i + 1];
      if (!next) return null;
      unit = next.toLowerCase();
      i += 1;
    }
    const mult = UNIT_SECONDS[unit];
    if (!mult) return null;
    totalSecs += value * mult;
    matched = true;
  }
  return matched && totalSecs > 0 ? totalSecs * 1_000 : null;
}

function parseOptionalMonthDay(raw) {
  const m = /^([a-z]+)\s+(\d{1,2})(?:[,\s]+(?:at\s+)?)?(.+)$/iu.exec(raw.trim());
  if (!m) return { monthDay: null, rest: raw.trim() };
  const month = MONTH_INDEX[m[1].toLowerCase()];
  const day = Number(m[2]);
  if (!month || !Number.isInteger(day) || day < 1 || day > 31) {
    return { monthDay: null, rest: raw.trim() };
  }
  return { monthDay: { month, day }, rest: m[3].trim() };
}

function parseNumericOffsetMinutes(token) {
  const m = /^([+-])(\d{2})(?::?(\d{2}))?$/u.exec(token);
  if (!m) return null;
  const sign = m[1] === '-' ? -1 : 1;
  const h = Number(m[2]);
  const min = Number(m[3] ?? '0');
  if (h > 14 || min >= 60) return null;
  return sign * (h * 60 + min);
}

function parseWallClockHm(raw) {
  const lower = raw.trim().toLowerCase();
  if (lower === 'midnight') return { hour: 0, minute: 0 };
  if (lower === 'noon') return { hour: 12, minute: 0 };
  let meridiem = null;
  let core = lower;
  if (lower.endsWith('am')) {
    meridiem = 'am';
    core = lower.slice(0, -2).trim();
  } else if (lower.endsWith('pm')) {
    meridiem = 'pm';
    core = lower.slice(0, -2).trim();
  }
  const m = /^(\d{1,2})(?::(\d{2}))?$/u.exec(core);
  if (!m) return null;
  let hour = Number(m[1]);
  const minute = Number(m[2] ?? '0');
  if (minute >= 60) return null;
  if (meridiem === 'am') {
    if (hour === 0 || hour > 12) return null;
    if (hour === 12) hour = 0;
  } else if (meridiem === 'pm') {
    if (hour === 0 || hour > 12) return null;
    if (hour !== 12) hour += 12;
  } else if (hour >= 24) {
    return null;
  }
  return { hour, minute };
}

function isValidTimeZone(tz) {
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: tz }).format(0);
    return true;
  } catch {
    return false;
  }
}

function wallPartsInZone(epochMs, timeZone) {
  const fmt = new Intl.DateTimeFormat('en-US', {
    timeZone,
    hour12: false,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
  const parts = {};
  for (const part of fmt.formatToParts(new Date(epochMs))) {
    if (part.type !== 'literal') parts[part.type] = Number(part.value);
  }
  const hour = parts.hour === 24 ? 0 : parts.hour;
  return {
    year: parts.year,
    month: parts.month,
    day: parts.day,
    hour,
    minute: parts.minute,
    second: parts.second,
  };
}

function zonedWallToEpochMs(year, month, day, hour, minute, timeZone) {
  let guess = Date.UTC(year, month - 1, day, hour, minute, 0, 0);
  for (let i = 0; i < 3; i += 1) {
    const p = wallPartsInZone(guess, timeZone);
    const asUtc = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second, 0);
    const wanted = Date.UTC(year, month - 1, day, hour, minute, 0, 0);
    const diff = wanted - asUtc;
    if (diff === 0) break;
    guess += diff;
  }
  return guess;
}

function wallClockDelayMs(nowMs, monthDay, hour, minute, timeZone, fixedOffsetMinutes) {
  if (fixedOffsetMinutes !== null) {
    const shifted = new Date(nowMs + fixedOffsetMinutes * 60_000);
    let year = shifted.getUTCFullYear();
    const month = monthDay ? monthDay.month : shifted.getUTCMonth() + 1;
    const day = monthDay ? monthDay.day : shifted.getUTCDate();
    let targetUtc = Date.UTC(year, month - 1, day, hour, minute, 0, 0) - fixedOffsetMinutes * 60_000;
    if (targetUtc - nowMs <= -5_000) {
      if (monthDay) {
        year += 1;
        targetUtc = Date.UTC(year, month - 1, day, hour, minute, 0, 0) - fixedOffsetMinutes * 60_000;
      } else {
        targetUtc += 86_400_000;
      }
    }
    return Math.min(Math.max(0, targetUtc - nowMs), MAX_RESET_DELAY_MS);
  }

  const tz = timeZone ?? Intl.DateTimeFormat().resolvedOptions().timeZone ?? 'UTC';
  const nowParts = wallPartsInZone(nowMs, tz);
  let year = nowParts.year;
  const month = monthDay ? monthDay.month : nowParts.month;
  const day = monthDay ? monthDay.day : nowParts.day;
  let targetMs = zonedWallToEpochMs(year, month, day, hour, minute, tz);
  if (targetMs - nowMs <= -5_000) {
    if (monthDay) {
      year += 1;
      targetMs = zonedWallToEpochMs(year, month, day, hour, minute, tz);
    } else {
      const nextDate = new Date(Date.UTC(year, month - 1, day + 1));
      targetMs = zonedWallToEpochMs(
        nextDate.getUTCFullYear(),
        nextDate.getUTCMonth() + 1,
        nextDate.getUTCDate(),
        hour,
        minute,
        tz,
      );
    }
  }
  return Math.min(Math.max(0, targetMs - nowMs), MAX_RESET_DELAY_MS);
}

/**
 * Parse a provider reset delay in milliseconds from `retryAfterMs` or `resetAt`.
 * Supports RFC3339 timestamps, relative durations ("in 45s", "in 3h 45m"),
 * wall-clock times ("5:09 AM", "5pm (Asia/Manila)", "17:30", "Dec 26, 5:09 AM"),
 * "midnight", and "noon". Returns `null` when no reset time can be determined.
 */
export function parseResetDelayMs(resetAt, retryAfterMs, nowMs) {
  if (typeof retryAfterMs === 'number' && Number.isFinite(retryAfterMs) && retryAfterMs > 0) {
    return Math.min(Math.round(retryAfterMs), MAX_RESET_DELAY_MS);
  }
  if (typeof resetAt !== 'string') return null;
  const raw = resetAt.trim();
  if (!raw) return null;

  // 1. ISO-8601 / RFC3339 timestamp.
  if (/^\d{4}-\d{2}-\d{2}T/u.test(raw)) {
    const parsed = Date.parse(raw);
    if (Number.isFinite(parsed)) {
      return Math.min(Math.max(0, parsed - nowMs), MAX_RESET_DELAY_MS);
    }
  }

  // 2. Relative duration ("in 45s", "resets in 3h 45m", "after 5 minutes").
  let rel = raw.replace(/[.,;!)]+$/u, '').trim().toLowerCase();
  for (const prefix of ['resets ', 'reset ']) {
    if (rel.startsWith(prefix)) {
      rel = rel.slice(prefix.length).trim();
      break;
    }
  }
  for (const prefix of ['in ', 'after ']) {
    if (rel.startsWith(prefix)) {
      rel = rel.slice(prefix.length).trim();
      break;
    }
  }
  const relMs = parseRelativeDurationMs(rel);
  if (relMs !== null) {
    return Math.min(relMs, MAX_RESET_DELAY_MS);
  }

  // 3. Wall-clock time with optional month/day prefix and optional timezone suffix.
  let timePart = raw;
  let tzPart = null;
  const parenMatch = /^([^(]+)\(([^)]+)\)\s*[.,;!]*$/u.exec(raw);
  if (parenMatch) {
    timePart = parenMatch[1].trim();
    const candidateTz = parenMatch[2].trim();
    if (candidateTz) tzPart = candidateTz;
  }

  let timeClean = timePart.trim().replace(/[.,;!]+$/u, '');
  for (const prefix of ['resets at ', 'reset at ', 'resets ', 'reset ', 'try again at ', 'available at ', 'at ']) {
    if (timeClean.toLowerCase().startsWith(prefix)) {
      timeClean = timeClean.slice(prefix.length).trimStart();
      break;
    }
  }

  const { monthDay, rest } = parseOptionalMonthDay(timeClean);
  timeClean = rest;

  let fixedOffsetMinutes = null;
  if (!tzPart) {
    const splitMatch = /^(.+)\s+(\S+)$/u.exec(timeClean);
    if (splitMatch) {
      const head = splitMatch[1].trimEnd();
      const tail = splitMatch[2].trim();
      const tailLower = tail.toLowerCase();
      if (tailLower === 'utc' || tailLower === 'gmt' || tailLower === 'z') {
        fixedOffsetMinutes = 0;
        timeClean = head;
      } else {
        const off = parseNumericOffsetMinutes(tail);
        if (off !== null) {
          fixedOffsetMinutes = off;
          timeClean = head;
        } else if (tail.includes('/') && isValidTimeZone(tail)) {
          tzPart = tail;
          timeClean = head;
        }
      }
    }
  } else if (!isValidTimeZone(tzPart)) {
    const off = parseNumericOffsetMinutes(tzPart);
    if (off !== null) {
      fixedOffsetMinutes = off;
      tzPart = null;
    } else if (tzPart.toLowerCase() === 'utc' || tzPart.toLowerCase() === 'gmt') {
      fixedOffsetMinutes = 0;
      tzPart = null;
    } else {
      return null;
    }
  }

  const hm = parseWallClockHm(timeClean);
  if (!hm) return null;
  return wallClockDelayMs(nowMs, monthDay, hm.hour, hm.minute, tzPart, fixedOffsetMinutes);
}

/**
 * Format a one-line DM availability notice from Nexus send-ack facts.
 * Returns `null` for script-triggered sends, suppressed repeat sends, or available recipients.
 */
export function formatRecipientAvailabilityNotice(recipientName, availability) {
  if (!availability || typeof availability !== 'object') return null;
  if (availability.fromScript === true || availability.suppressed === true) return null;
  const state = typeof availability.state === 'string' ? availability.state.trim().toLowerCase() : '';
  if (!state || state === 'available' || state === 'online') return null;
  const name = typeof recipientName === 'string' && recipientName.trim() ? recipientName.trim() : 'Agent';
  const until = typeof availability.until === 'string' && availability.until.trim() ? availability.until.trim() : null;
  if (until) {
    return `${name} is unavailable until ${until}. Your message is stored.`;
  }
  return `${name} is unavailable right now. Your message is stored.`;
}

/**
 * Normalize a provider refusal event from either Nexus's `WsEvent::AgentUpdate`
 * (`quota_exhausted`) or a harness-specific structured error payload into one shape.
 */
export function normalizeProviderRefusalEvent(event, nowMs = Date.now()) {
  if (!event || typeof event !== 'object') return null;
  const data = event.data && typeof event.data === 'object' ? event.data : event;
  const sessionId = typeof (event.sessionId ?? data.sessionId) === 'string'
    ? (event.sessionId ?? data.sessionId).trim()
    : '';
  if (!sessionId) return null;
  const agentId = typeof (event.agentId ?? data.agentId) === 'string' && (event.agentId ?? data.agentId).trim()
    ? (event.agentId ?? data.agentId).trim()
    : null;
  const agentName = typeof (event.agentName ?? data.agentName) === 'string' && (event.agentName ?? data.agentName).trim()
    ? (event.agentName ?? data.agentName).trim()
    : null;
  const harness = typeof (data.harness ?? event.harness) === 'string' && (data.harness ?? event.harness).trim()
    ? (data.harness ?? event.harness).trim().toLowerCase()
    : 'unknown';
  const resetAt = typeof (data.resetAt ?? data.reset_at) === 'string' && (data.resetAt ?? data.reset_at).trim()
    ? (data.resetAt ?? data.reset_at).trim()
    : null;
  const rawRetry = data.retryAfterMs ?? data.retry_after_ms;
  const retryAfterMs = typeof rawRetry === 'number' && Number.isFinite(rawRetry) && rawRetry > 0
    ? Math.round(rawRetry)
    : null;
  const detectedAtMs = typeof (data.detectedAtMs ?? data.ts ?? event.ts) === 'number'
    && Number.isFinite(data.detectedAtMs ?? data.ts ?? event.ts)
    ? (data.detectedAtMs ?? data.ts ?? event.ts)
    : nowMs;
  const reason = typeof data.reason === 'string' && data.reason.trim()
    ? data.reason.trim()
    : 'quota_exhausted';
  const turnInterrupted = typeof data.turnInterrupted === 'boolean'
    ? data.turnInterrupted
    : typeof data.turn_interrupted === 'boolean'
      ? data.turn_interrupted
      : null;

  return {
    sessionId,
    agentId,
    agentName,
    harness,
    provider: typeof data.provider === 'string' && data.provider.trim() ? data.provider.trim() : null,
    accountRef: typeof (data.accountRef ?? data.account_ref) === 'string' && (data.accountRef ?? data.account_ref).trim()
      ? (data.accountRef ?? data.account_ref).trim()
      : null,
    model: typeof data.model === 'string' && data.model.trim() ? data.model.trim() : null,
    resetAt,
    retryAfterMs,
    reason,
    turnInterrupted,
    detectedAtMs,
    source: typeof data.source === 'string' && data.source.trim() ? data.source.trim() : 'proxy_error',
  };
}

function defaultOwnerNotice(rec, errorText) {
  const label = rec.agentName || rec.agentId || rec.sessionId;
  const resetLabel = rec.resetAt || (rec.retryAfterMs ? `${Math.round(rec.retryAfterMs / 1000)}s` : 'unknown');
  return `Limit recovery stopped for ${label} (${rec.harness}, reset ${resetLabel}) after retries at +1m and +5m: ${errorText}`;
}

function clearedSessionRecord(sessionId, rec, lastUpstreamOkAtMs) {
  return {
    sessionId,
    agentId: rec?.agentId ?? null,
    agentName: rec?.agentName ?? null,
    harness: rec?.harness ?? 'unknown',
    resetAt: null,
    retryAfterMs: null,
    cycleId: null,
    resetAtMs: null,
    detectedAtMs: null,
    lastUpstreamOkAtMs,
    turnInterrupted: false,
    operatorStopped: false,
    exited: false,
    attempt: 0,
    gaveUp: false,
    ownerNotifiedKey: null,
    status: 'cleared',
    nextDueAtMs: null,
    attemptDueAtMs: null,
    attemptStartedAtMs: null,
    continuationSentAtMs: null,
    continuationAttempt: null,
    lastError: null,
  };
}

function desiredTaskSpec(rec) {
  if (
    !rec
    || rec.gaveUp
    || rec.operatorStopped
    || !ACTIVE_TASK_STATUSES.has(rec.status)
    || typeof rec.nextDueAtMs !== 'number'
    || !Number.isFinite(rec.nextDueAtMs)
  ) {
    return null;
  }
  const phase = rec.status === 'awaiting_confirmation' ? 'confirm' : 'attempt';
  const dueAtMs = rec.status === 'attempting' && typeof rec.attemptDueAtMs === 'number'
    ? rec.attemptDueAtMs
    : rec.nextDueAtMs;
  if (typeof dueAtMs !== 'number' || !Number.isFinite(dueAtMs)) {
    return null;
  }
  return {
    dueAtMs,
    payload: {
      sessionId: rec.sessionId,
      agentId: rec.agentId ?? null,
      cycleId: rec.cycleId,
      resetAtMs: rec.resetAtMs,
      attempt: rec.attempt,
      phase,
    },
  };
}

function taskMatchesDesired(task, desired) {
  if (!task || !desired || task.gaveUp) return false;
  if (task.dueAtMs !== desired.dueAtMs) return false;
  const p = task.payload;
  if (!p || typeof p !== 'object') return false;
  return (
    p.sessionId === desired.payload.sessionId
    && p.agentId === desired.payload.agentId
    && p.cycleId === desired.payload.cycleId
    && p.resetAtMs === desired.payload.resetAtMs
    && p.attempt === desired.payload.attempt
    && p.phase === desired.payload.phase
  );
}

export class ProviderLimitRecovery {
  #client;
  #runner;
  #ownsRunner;
  #store;
  #clock;
  #sleep;
  #owner;
  #releaseHold;
  #hasWaitingMessages;
  #enrichSession;
  #confirmationTimeoutMs;
  #lifecyclePollIntervalMs;
  #lifecyclePollTimeoutMs;
  #state = { version: 1, sessions: {} };
  #loaded = false;
  #chain = Promise.resolve();

  constructor({
    client,
    runner = null,
    stateStore = null,
    jobStateStore = null,
    clock = () => Date.now(),
    sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    owner = null,
    releaseHold = null,
    hasWaitingMessages = null,
    enrichSession = null,
    confirmationTimeoutMs = DEFAULT_CONFIRMATION_TIMEOUT_MS,
    lifecyclePollIntervalMs = DEFAULT_LIFECYCLE_POLL_INTERVAL_MS,
    lifecyclePollTimeoutMs = DEFAULT_LIFECYCLE_POLL_TIMEOUT_MS,
    onLog = null,
  } = {}) {
    if (!client || !client.messaging) {
      throw new TypeError('ProviderLimitRecovery requires a Nexus SDK client with messaging');
    }
    const resolvedRelease = typeof releaseHold === 'function'
      ? releaseHold
      : typeof client.agents?.release === 'function'
        ? (sessionId, agentId, reason) => client.agents.release(agentId, sessionId, { reason })
        : null;
    if (!resolvedRelease) {
      throw new TypeError('ProviderLimitRecovery requires releaseHold or client.agents.release');
    }

    this.#client = client;
    this.#clock = clock;
    this.#sleep = sleep;
    this.#owner = owner;
    this.#store = stateStore ?? new MemoryLimitStateStore();
    this.#releaseHold = resolvedRelease;
    this.#hasWaitingMessages = typeof hasWaitingMessages === 'function' ? hasWaitingMessages : null;
    this.#enrichSession = typeof enrichSession === 'function' ? enrichSession : null;
    this.#confirmationTimeoutMs = confirmationTimeoutMs;
    this.#lifecyclePollIntervalMs = lifecyclePollIntervalMs;
    this.#lifecyclePollTimeoutMs = lifecyclePollTimeoutMs;

    if (runner) {
      this.#runner = runner;
      this.#ownsRunner = false;
    } else {
      this.#runner = createJobRunner({
        client,
        stateStore: jobStateStore ?? undefined,
        clock,
        onLog,
      });
      this.#ownsRunner = true;
    }

    this.#runner.register({
      id: PROVIDER_LIMIT_JOB_ID,
      owner: this.#owner,
      maxFailures: 1,
      run: (ctx) => this.#runScheduledTask(ctx),
    });
  }

  get runner() {
    return this.#runner;
  }

  #serialize(fn) {
    const next = this.#chain.then(fn);
    this.#chain = next.catch(() => {});
    return next;
  }

  async #syncTask(rec) {
    const taskId = `${PROVIDER_LIMIT_JOB_ID}:${rec.sessionId}`;
    const existingTask = this.#runner.snapshot().tasks?.[taskId];
    const desired = desiredTaskSpec(rec);
    if (!desired) {
      if (existingTask) {
        await this.#runner.cancelTask(PROVIDER_LIMIT_JOB_ID, rec.sessionId);
      }
      return false;
    }
    if (taskMatchesDesired(existingTask, desired)) {
      return false;
    }
    await this.#runner.scheduleTask(PROVIDER_LIMIT_JOB_ID, rec.sessionId, desired.dueAtMs, desired.payload);
    return true;
  }

  async #ensureLoaded() {
    if (this.#loaded) return;
    if (this.#ownsRunner) {
      await this.#runner.load();
    }
    this.#state = await this.#store.load();
    this.#loaded = true;
    // Recover interrupted `attempting` records cleanly before syncing tasks:
    // - If continuation was already sent before crash, promote to awaiting_confirmation (never resend).
    // - Otherwise keep status = 'attempting' with the original attemptDueAtMs so JobRunner reuses the same key.
    const nowMs = this.#clock();
    let migrated = false;
    const draft = structuredClone(this.#state);
    for (const rec of Object.values(draft.sessions ?? {})) {
      if (rec.status === 'attempting' && !rec.gaveUp && !rec.operatorStopped) {
        if (typeof rec.continuationSentAtMs === 'number' && rec.continuationAttempt === rec.attempt) {
          const confirmDueAtMs = rec.attempt < 2
            ? Math.max(rec.resetAtMs + SECOND_RETRY_OFFSET_MS, rec.continuationSentAtMs + this.#confirmationTimeoutMs)
            : rec.continuationSentAtMs + this.#confirmationTimeoutMs;
          rec.status = 'awaiting_confirmation';
          rec.nextDueAtMs = confirmDueAtMs;
          migrated = true;
        } else if (typeof rec.attemptDueAtMs !== 'number' || !Number.isFinite(rec.attemptDueAtMs)) {
          rec.attemptDueAtMs = typeof rec.nextDueAtMs === 'number' ? rec.nextDueAtMs : nowMs;
          rec.nextDueAtMs = rec.attemptDueAtMs;
          migrated = true;
        }
      }
    }
    if (migrated) {
      await this.#saveState(draft);
    }
    // Reconcile every durable session against JobRunner tasks on load (missing, stale +1/+5, attempting, or gaveUp).
    for (const rec of Object.values(this.#state.sessions ?? {})) {
      await this.#syncTask(rec);
    }
  }

  async load() {
    return this.#serialize(async () => {
      await this.#ensureLoaded();
      return structuredClone(this.#state);
    });
  }

  snapshot() {
    return structuredClone(this.#state);
  }

  async #saveState(draft) {
    await this.#store.save(draft);
    this.#state = draft;
  }

  async #sendOwnerNoticeOnce(draft, rec, errorText) {
    if (!this.#owner) return false;
    const noticeKey = `limit-gave-up:${rec.sessionId}:${rec.cycleId ?? 'none'}`;
    if (rec.ownerNotifiedKey === noticeKey) return false;
    const body = defaultOwnerNotice(rec, errorText);
    try {
      if (typeof this.#owner.agentId === 'string' && this.#owner.agentId.trim()) {
        await this.#client.messaging.dmById(this.#owner.agentId.trim(), body, { idempotencyKey: noticeKey });
      } else if (typeof this.#owner.name === 'string' && this.#owner.name.trim()) {
        await this.#client.messaging.dm(this.#owner.name.trim(), body, { idempotencyKey: noticeKey });
      } else {
        return false;
      }
      rec.ownerNotifiedKey = noticeKey;
      return true;
    } catch (notifyErr) {
      rec.lastOwnerNoticeError = verbatimErrorText(notifyErr);
      return false;
    }
  }

  async #awaitLifecycleResumed(agentId, sessionId, receipt) {
    const commandId = receipt?.commandId;
    if (typeof commandId !== 'string' || !commandId.trim()) {
      throw new Error('lifecycle revive did not return a commandId receipt');
    }
    if (typeof this.#client.agents?.lifecycleStatus !== 'function') {
      throw new Error('cannot confirm lifecycle resume: missing client.agents.lifecycleStatus adapter');
    }
    const deadline = this.#clock() + this.#lifecyclePollTimeoutMs;
    for (;;) {
      const status = await this.#client.agents.lifecycleStatus(agentId, commandId, sessionId);
      if (status?.phase === 'resumed') {
        return;
      }
      if (TERMINAL_LIFECYCLE_FAILURES.has(status?.phase)) {
        const detail = status.reason ? `: ${status.reason}` : '';
        throw new Error(`lifecycle ${commandId} ended in phase "${status.phase}"${detail}`);
      }
      if (this.#clock() >= deadline) {
        throw new Error(`lifecycle ${commandId} timed out waiting for resumed phase (last: "${status?.phase ?? 'none'}")`);
      }
      await this.#sleep(this.#lifecyclePollIntervalMs);
    }
  }

  async #escalateCycle(sessionId, cycleId, failedAttempt, errorText, nowMs) {
    const draft = structuredClone(this.#state);
    const rec = draft.sessions[sessionId];
    if (!rec || rec.cycleId !== cycleId || rec.operatorStopped || rec.gaveUp) {
      return { outcome: 'superseded' };
    }
    rec.lastError = errorText;
    if (failedAttempt < 2) {
      const nextDueAtMs = Math.max(rec.resetAtMs + SECOND_RETRY_OFFSET_MS, nowMs + 1_000);
      rec.attempt = 2;
      rec.status = 'scheduled_retry';
      rec.nextDueAtMs = nextDueAtMs;
      rec.attemptDueAtMs = nextDueAtMs;
      rec.attemptStartedAtMs = null;
      await this.#saveState(draft);
      await this.#syncTask(rec);
      return { outcome: 'retry_scheduled', attempt: 2, dueAtMs: nextDueAtMs, error: errorText };
    }
    rec.gaveUp = true;
    rec.status = 'gave_up';
    rec.nextDueAtMs = null;
    rec.attemptDueAtMs = null;
    await this.#sendOwnerNoticeOnce(draft, rec, errorText);
    await this.#saveState(draft);
    await this.#syncTask(rec);
    return { outcome: 'gave_up', error: errorText };
  }

  /**
   * Process a `provider_refused` / `quota_exhausted` fact from Nexus.
   * Uses absolute bucketed `resetAtMs` for cycle identity, ignores stale facts,
   * preserves `operatorStopped` across new/untimed events until explicit restart,
   * and reconciles the `JobRunner` task on replay.
   */
  async onProviderRefused(rawEvent) {
    return this.#serialize(async () => {
      await this.#ensureLoaded();
      const nowMs = this.#clock();
      let event = normalizeProviderRefusalEvent(rawEvent, nowMs);
      if (!event) return { outcome: 'ignored' };

      if (this.#enrichSession && (!event.agentId || event.turnInterrupted === null)) {
        const extra = await this.#enrichSession(event.sessionId, event);
        if (extra && typeof extra === 'object') {
          if (!event.agentId && typeof extra.agentId === 'string' && extra.agentId.trim()) {
            event = { ...event, agentId: extra.agentId.trim() };
          }
          if (!event.agentName && typeof extra.agentName === 'string' && extra.agentName.trim()) {
            event = { ...event, agentName: extra.agentName.trim() };
          }
          if (event.turnInterrupted === null && typeof extra.turnInterrupted === 'boolean') {
            event = { ...event, turnInterrupted: extra.turnInterrupted };
          }
        }
      }

      const draft = structuredClone(this.#state);
      const existing = draft.sessions[event.sessionId];

      // Preserve operator stop across new AND untimed refusals until explicit restart.
      if (existing?.operatorStopped) {
        return { outcome: 'operator_stopped', sessionId: event.sessionId };
      }

      // Ignore stale events older than the latest accepted fact or last cleared 2xx success.
      if (existing && typeof existing.lastUpstreamOkAtMs === 'number' && event.detectedAtMs <= existing.lastUpstreamOkAtMs) {
        return { outcome: 'ignored_stale', sessionId: event.sessionId };
      }
      if (existing && typeof existing.detectedAtMs === 'number' && event.detectedAtMs < existing.detectedAtMs) {
        return { outcome: 'ignored_stale', sessionId: event.sessionId };
      }

      const delayMs = parseResetDelayMs(event.resetAt, event.retryAfterMs, event.detectedAtMs);
      const turnInterrupted = event.turnInterrupted === true;

      // Untimed refusal: record without arming a fake timer.
      if (delayMs === null) {
        draft.sessions[event.sessionId] = {
          sessionId: event.sessionId,
          agentId: event.agentId ?? existing?.agentId ?? null,
          agentName: event.agentName ?? existing?.agentName ?? null,
          harness: event.harness,
          resetAt: null,
          retryAfterMs: null,
          cycleId: null,
          resetAtMs: null,
          detectedAtMs: event.detectedAtMs,
          lastUpstreamOkAtMs: existing?.lastUpstreamOkAtMs ?? null,
          turnInterrupted: existing?.turnInterrupted === true || turnInterrupted,
          operatorStopped: false,
          exited: existing?.exited === true,
          attempt: 0,
          gaveUp: false,
          ownerNotifiedKey: null,
          status: 'untimed_wait',
          nextDueAtMs: null,
          lastError: event.reason,
        };
        await this.#saveState(draft);
        await this.#syncTask(draft.sessions[event.sessionId]);
        return { outcome: 'untimed_wait', sessionId: event.sessionId };
      }

      const resetAtMs = event.detectedAtMs + delayMs;
      const cycleId = computeCycleId(resetAtMs);

      // Ignore an older reset window arriving after a strictly newer reset cycle was recorded.
      if (existing && typeof existing.resetAtMs === 'number' && resetAtMs < existing.resetAtMs - CYCLE_BUCKET_MS) {
        return { outcome: 'ignored_stale', sessionId: event.sessionId };
      }

      // Same absolute reset cycle: preserve retry budget, ignore replays during/after dispatch, reconcile missing/stale tasks.
      if (existing && existing.cycleId === cycleId) {
        const isReplay = event.detectedAtMs <= existing.detectedAtMs
          || (typeof existing.attemptStartedAtMs === 'number' && event.detectedAtMs <= existing.attemptStartedAtMs);
        existing.detectedAtMs = Math.max(existing.detectedAtMs, event.detectedAtMs);
        existing.turnInterrupted = existing.turnInterrupted === true || turnInterrupted;
        if (event.agentId && !existing.agentId) existing.agentId = event.agentId;
        if (event.agentName && !existing.agentName) existing.agentName = event.agentName;

        if (existing.gaveUp) {
          await this.#saveState(draft);
          await this.#syncTask(existing);
          return { outcome: 'already_gave_up', sessionId: event.sessionId, cycleId };
        }
        if (existing.status === 'attempting' || existing.status === 'awaiting_confirmation') {
          if (isReplay) {
            await this.#saveState(draft);
            await this.#syncTask(existing);
            return { outcome: 'ignored_replay', sessionId: event.sessionId, cycleId };
          }
          existing.lastError = event.reason;
          await this.#saveState(draft);
          return this.#escalateCycle(
            event.sessionId,
            cycleId,
            existing.attempt,
            event.reason,
            nowMs,
          );
        }
        existing.lastError = event.reason;
        await this.#saveState(draft);
        const reconciled = await this.#syncTask(existing);
        return {
          outcome: reconciled ? 'reconciled' : 'already_scheduled',
          sessionId: event.sessionId,
          cycleId,
          attempt: existing.attempt,
          dueAtMs: existing.nextDueAtMs,
        };
      }

      // New reset cycle starts fresh at +1m -> +5m -> single operator notice.
      const dueAtMs = resetAtMs + FIRST_RETRY_OFFSET_MS;
      const rec = {
        sessionId: event.sessionId,
        agentId: event.agentId,
        agentName: event.agentName,
        harness: event.harness,
        resetAt: event.resetAt,
        retryAfterMs: event.retryAfterMs,
        cycleId,
        resetAtMs,
        detectedAtMs: event.detectedAtMs,
        lastUpstreamOkAtMs: existing?.lastUpstreamOkAtMs ?? null,
        turnInterrupted,
        operatorStopped: false,
        exited: existing?.sessionId === event.sessionId && existing?.exited === true,
        attempt: 1,
        gaveUp: false,
        ownerNotifiedKey: null,
        status: 'scheduled',
        nextDueAtMs: dueAtMs,
        attemptDueAtMs: dueAtMs,
        attemptStartedAtMs: null,
        continuationSentAtMs: null,
        continuationAttempt: null,
        lastError: event.reason,
      };
      draft.sessions[event.sessionId] = rec;
      await this.#saveState(draft);
      await this.#syncTask(rec);
      return { outcome: 'scheduled', sessionId: event.sessionId, cycleId, attempt: 1, dueAtMs };
    });
  }

  /** Clear active limit tracking when an explicit 2xx upstream response succeeds strictly after detection. */
  async onUpstreamOk({ sessionId, observedAtMs, status } = {}) {
    return this.#serialize(async () => {
      await this.#ensureLoaded();
      if (!sessionId || typeof status !== 'number' || status < 200 || status >= 300) {
        return { outcome: 'ignored' };
      }
      if (typeof observedAtMs !== 'number' || !Number.isFinite(observedAtMs)) {
        return { outcome: 'ignored' };
      }
      const draft = structuredClone(this.#state);
      const rec = draft.sessions[sessionId];
      if (!rec) {
        return { outcome: 'ignored' };
      }
      // Preserve operator stop across upstream 2xx and restarts; only explicit restart clears it.
      if (rec.operatorStopped) {
        return { outcome: 'ignored_operator_stopped', sessionId };
      }
      if (typeof rec.detectedAtMs === 'number' && observedAtMs <= rec.detectedAtMs) {
        return { outcome: 'ignored' };
      }
      if (typeof rec.lastUpstreamOkAtMs === 'number' && observedAtMs <= rec.lastUpstreamOkAtMs) {
        return { outcome: 'ignored' };
      }
      const nextOkAtMs = Math.max(rec.lastUpstreamOkAtMs ?? 0, observedAtMs);
      draft.sessions[sessionId] = clearedSessionRecord(sessionId, rec, nextOkAtMs);
      await this.#saveState(draft);
      await this.#runner.cancelTask(PROVIDER_LIMIT_JOB_ID, sessionId);
      return { outcome: 'cleared', sessionId };
    });
  }

  /** Record runtime exit; if operator-stopped, cancel pending recovery and preserve stop until explicit restart. */
  async onRuntimeExited({ sessionId, operatorStopped = false } = {}) {
    return this.#serialize(async () => {
      await this.#ensureLoaded();
      if (!sessionId) return { outcome: 'ignored' };
      const draft = structuredClone(this.#state);
      const rec = draft.sessions[sessionId];
      if (!rec) {
        if (operatorStopped) {
          draft.sessions[sessionId] = {
            sessionId,
            agentId: null,
            agentName: null,
            harness: 'unknown',
            resetAt: null,
            retryAfterMs: null,
            cycleId: null,
            resetAtMs: null,
            detectedAtMs: this.#clock(),
            turnInterrupted: false,
            operatorStopped: true,
            exited: true,
            attempt: 0,
            gaveUp: false,
            ownerNotifiedKey: null,
            status: 'operator_stopped',
            nextDueAtMs: null,
            lastError: null,
          };
          await this.#saveState(draft);
          return { outcome: 'cancelled_operator_stopped', sessionId };
        }
        return { outcome: 'ignored' };
      }
      rec.exited = true;
      if (operatorStopped) {
        rec.operatorStopped = true;
        rec.status = 'operator_stopped';
        rec.nextDueAtMs = null;
        await this.#saveState(draft);
        await this.#syncTask(rec);
        return { outcome: 'cancelled_operator_stopped', sessionId };
      }
      await this.#saveState(draft);
      return { outcome: 'marked_exited', sessionId };
    });
  }

  /** Clear `operatorStopped` only on an explicit runtime restart. */
  async onRuntimeStarted({ sessionId } = {}) {
    return this.#serialize(async () => {
      await this.#ensureLoaded();
      if (!sessionId) return { outcome: 'ignored' };
      const draft = structuredClone(this.#state);
      const rec = draft.sessions[sessionId];
      if (!rec) return { outcome: 'ignored' };
      if (!rec.operatorStopped) {
        rec.exited = false;
        await this.#saveState(draft);
        return { outcome: 'updated', sessionId };
      }
      if (typeof rec.lastUpstreamOkAtMs === 'number') {
        draft.sessions[sessionId] = clearedSessionRecord(sessionId, rec, rec.lastUpstreamOkAtMs);
      } else {
        delete draft.sessions[sessionId];
      }
      await this.#saveState(draft);
      await this.#runner.cancelTask(PROVIDER_LIMIT_JOB_ID, sessionId);
      return { outcome: 'cleared_operator_stop', sessionId };
    });
  }

  async tick() {
    await this.#ensureLoaded();
    return this.#runner.tick();
  }

  async #runScheduledTask(ctx) {
    return this.#serialize(async () => {
      await this.#ensureLoaded();
      const { sessionId, cycleId, attempt, phase } = ctx.payload ?? {};
      const draft = structuredClone(this.#state);
      const rec = draft.sessions[sessionId];
      if (!rec || rec.cycleId !== cycleId || rec.gaveUp || rec.operatorStopped) {
        return;
      }

      const nowMs = this.#clock();

      // Confirmation deadline fired with no fresh upstreamOk or refusal -> escalate or give up.
      if (phase === 'confirm') {
        await this.#escalateCycle(
          sessionId,
          cycleId,
          attempt,
          rec.lastError || `no confirmation after retry attempt ${attempt}`,
          nowMs,
        );
        return;
      }

      rec.status = 'attempting';
      rec.attempt = attempt;
      rec.attemptDueAtMs = typeof rec.attemptDueAtMs === 'number' ? rec.attemptDueAtMs : rec.nextDueAtMs;
      rec.attemptStartedAtMs = nowMs;
      await this.#saveState(draft);

      try {
        // 1. Inspect queue state without ever assuming an unknown queue is empty.
        let waiting = null;
        if (this.#hasWaitingMessages) {
          const res = await this.#hasWaitingMessages(rec.agentId, rec.sessionId);
          waiting = typeof res === 'boolean' ? res : null;
        }
        const shouldContinue = rec.turnInterrupted === true && waiting === false;
        const shouldRevive = rec.turnInterrupted === true || waiting === true;

        // 2. Check desired/status snapshot strictly: missing, unverified, and non-resumable snapshots fail closed.
        if (rec.agentId && typeof this.#client.agents?.recoverySnapshot === 'function') {
          const snap = await this.#client.agents.recoverySnapshot(rec.agentId, rec.sessionId);
          if (!snap || typeof snap !== 'object') {
            throw new Error(`runtime ${rec.sessionId} recoverySnapshot returned no snapshot; refusing to continue`);
          }
          if (snap.desired === 'operator_stopped') {
            const stoppedDraft = structuredClone(this.#state);
            const cur = stoppedDraft.sessions[sessionId];
            if (cur && cur.cycleId === cycleId) {
              cur.operatorStopped = true;
              cur.status = 'operator_stopped';
              cur.nextDueAtMs = null;
              await this.#saveState(stoppedDraft);
              await this.#syncTask(cur);
            }
            return;
          }
          if (snap?.status === 'exited') {
            if (!shouldRevive) {
              const idleDraft = structuredClone(this.#state);
              const cur = idleDraft.sessions[sessionId];
              if (cur && cur.cycleId === cycleId) {
                cur.status = 'released';
                cur.nextDueAtMs = null;
                cur.lastContinuationSent = false;
                await this.#saveState(idleDraft);
                await this.#syncTask(cur);
              }
              return;
            }
            if (snap.resumable !== true) {
              throw new Error(`runtime ${rec.sessionId} exited and is not resumable`);
            }
            const reviveKey = `limit-revive:${rec.sessionId}:${rec.cycleId}:a${attempt}`;
            let receipt = null;
            if (typeof this.#client.agents.recover === 'function') {
              receipt = await this.#client.agents.recover(rec.agentId, rec.sessionId, {
                expectedRevision: snap.revision,
                idempotencyKey: reviveKey,
              });
            } else if (typeof this.#client.agents.resume === 'function') {
              receipt = await this.#client.agents.resume(rec.agentId, rec.sessionId, { idempotencyKey: reviveKey });
            } else {
              throw new Error(`runtime ${rec.sessionId} exited and no recover/resume adapter is available`);
            }
            await this.#awaitLifecycleResumed(rec.agentId, rec.sessionId, receipt);
          } else if (snap.status === 'unverified') {
            throw new Error(`runtime ${rec.sessionId} status is unverified; refusing to continue`);
          } else if (snap.status !== 'running') {
            throw new Error(`runtime ${rec.sessionId} has unexpected status "${snap.status}"`);
          }
        } else if (rec.exited) {
          if (!shouldRevive) {
            const idleDraft = structuredClone(this.#state);
            const cur = idleDraft.sessions[sessionId];
            if (cur && cur.cycleId === cycleId) {
              cur.status = 'released';
              cur.nextDueAtMs = null;
              cur.lastContinuationSent = false;
              await this.#saveState(idleDraft);
              await this.#syncTask(cur);
            }
            return;
          }
          if (!rec.agentId || typeof this.#client.agents?.resume !== 'function') {
            throw new Error(`runtime ${rec.sessionId} exited and cannot be resumed`);
          }
          const reviveKey = `limit-revive:${rec.sessionId}:${rec.cycleId}:a${attempt}`;
          const receipt = await this.#client.agents.resume(rec.agentId, rec.sessionId, { idempotencyKey: reviveKey });
          await this.#awaitLifecycleResumed(rec.agentId, rec.sessionId, receipt);
        }

        // 3. Release hold in Nexus.
        await this.#releaseHold(rec.sessionId, rec.agentId, 'limit_reset_retry');

        // 4. Send one continuation only when interrupted and queue is confirmed empty.
        if (shouldContinue && !(rec.continuationAttempt === attempt && typeof rec.continuationSentAtMs === 'number')) {
          const target = rec.agentId ? { agentId: rec.agentId } : { name: rec.agentName };
          await ctx.send(target, CONTINUATION_MESSAGE, `a${attempt}`);
          const sentDraft = structuredClone(this.#state);
          const sentCur = sentDraft.sessions[sessionId];
          if (sentCur && sentCur.cycleId === cycleId) {
            sentCur.continuationSentAtMs = nowMs;
            sentCur.continuationAttempt = attempt;
            await this.#saveState(sentDraft);
          }
        }

        const doneDraft = structuredClone(this.#state);
        const cur = doneDraft.sessions[sessionId];
        if (cur && cur.cycleId === cycleId) {
          cur.exited = false;
          cur.lastContinuationSent = shouldContinue;
          if (shouldContinue) {
            // Arm durable confirmation deadline so silence escalates to +5m and then operator notice.
            const confirmDueAtMs = attempt < 2
              ? Math.max(cur.resetAtMs + SECOND_RETRY_OFFSET_MS, nowMs + this.#confirmationTimeoutMs)
              : nowMs + this.#confirmationTimeoutMs;
            cur.status = 'awaiting_confirmation';
            cur.nextDueAtMs = confirmDueAtMs;
            await this.#saveState(doneDraft);
            await this.#syncTask(cur);
          } else {
            // Idle before limit or waiting mail already drains: do not schedule extra confirmation wakes.
            cur.status = 'released';
            cur.nextDueAtMs = null;
            await this.#saveState(doneDraft);
            await this.#syncTask(cur);
          }
        }
      } catch (err) {
        const errText = verbatimErrorText(err);
        await this.#escalateCycle(sessionId, cycleId, attempt, errText, nowMs);
      }
    });
  }
}

export function createProviderLimitRecovery(options) {
  return new ProviderLimitRecovery(options);
}
