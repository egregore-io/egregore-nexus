import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';

import {
  CONTINUATION_MESSAGE,
  FIRST_RETRY_OFFSET_MS,
  FileJobStateStore,
  FileLimitStateStore,
  MemoryJobStateStore,
  MemoryLimitStateStore,
  PROVIDER_LIMIT_JOB_ID,
  SECOND_RETRY_OFFSET_MS,
  computeCycleId,
  createProviderLimitRecovery,
  formatRecipientAvailabilityNotice,
  parseResetDelayMs,
} from '../src/index.mjs';

function makeFakeClient({
  snapshot = null,
  onRecover = null,
  onResume = null,
  onLifecycleStatus = null,
  onDm = null,
} = {}) {
  const sent = [];
  const recovered = [];
  const resumed = [];
  return {
    sent,
    recovered,
    resumed,
    messaging: {
      async dmById(agentId, body, opts) {
        sent.push({ agentId, body, idempotencyKey: opts?.idempotencyKey });
        if (onDm) return onDm({ agentId, body, opts });
        return { messageId: `m_${sent.length}` };
      },
      async dm(name, body, opts) {
        sent.push({ name, body, idempotencyKey: opts?.idempotencyKey });
        if (onDm) return onDm({ name, body, opts });
        return { messageId: `m_${sent.length}` };
      },
    },
    agents: {
      async recoverySnapshot(agentId, sessionId) {
        if (typeof snapshot === 'function') return snapshot(agentId, sessionId);
        if (snapshot !== null) return snapshot;
        return { agentId, sessionId, desired: 'running', status: 'running', revision: 1, resumable: true };
      },
      async recover(agentId, sessionId, opts) {
        recovered.push({ agentId, sessionId, opts });
        if (onRecover) return onRecover({ agentId, sessionId, opts });
        return { commandId: 'cmd_revive_1', status: 'queued' };
      },
      async resume(agentId, sessionId, opts) {
        resumed.push({ agentId, sessionId, opts });
        if (onResume) return onResume({ agentId, sessionId, opts });
        return { commandId: 'cmd_resume_1', status: 'queued' };
      },
      async lifecycleStatus(agentId, commandId, sessionId) {
        if (onLifecycleStatus) return onLifecycleStatus(agentId, commandId, sessionId);
        return { commandId, agentId, sessionId, action: 'recover', phase: 'resumed', revision: 7 };
      },
    },
  };
}

function makeRecorder() {
  const released = [];
  return {
    released,
    releaseHold: async (sessionId, agentId, reason) => {
      released.push({ sessionId, agentId, reason });
    },
  };
}

const RECORDED_FIXTURES = [
  {
    name: 'antigravity 429 wall-clock reset',
    event: {
      sessionId: 's_agy_1',
      agentId: 'a_agy_1',
      agentName: 'scout',
      harness: 'agy',
      provider: 'google',
      resetAt: '5:09 AM',
      reason: 'RESOURCE_EXHAUSTED (resets 5:09 AM)',
      turnInterrupted: true,
      detectedAtMs: Date.UTC(2026, 11, 29, 4, 32, 0),
    },
  },
  {
    name: 'claude usage limit with timezone',
    event: {
      sessionId: 's_claude_1',
      agentId: 'a_claude_1',
      agentName: 'writer',
      harness: 'claude',
      provider: 'anthropic',
      resetAt: '5pm (Asia/Manila)',
      reason: "You've hit your limit · resets 5pm (Asia/Manila)",
      turnInterrupted: true,
      detectedAtMs: Date.UTC(2026, 11, 29, 8, 0, 0),
    },
  },
  {
    name: 'codex structured rate_limit with relative duration',
    event: {
      sessionId: 's_codex_1',
      agentId: 'a_codex_1',
      agentName: 'coder',
      harness: 'codex',
      provider: 'openai',
      resetAt: 'in 3h 45m',
      reason: 'quota_exhausted (resets in 3h 45m)',
      turnInterrupted: true,
      detectedAtMs: Date.UTC(2026, 11, 29, 10, 0, 0),
    },
  },
  {
    name: 'opencode 429 retryAfterMs',
    event: {
      sessionId: 's_oc_1',
      agentId: 'a_oc_1',
      agentName: 'helper',
      harness: 'opencode',
      provider: 'openrouter',
      retryAfterMs: 120_000,
      reason: 'rate_limit',
      turnInterrupted: true,
      detectedAtMs: Date.UTC(2026, 11, 29, 10, 0, 0),
    },
  },
];

describe('parseResetDelayMs & computeCycleId', () => {
  it('parses RFC3339, relative durations, retryAfterMs, and timezone wall-clock resets', () => {
    const now = Date.UTC(2026, 11, 29, 8, 0, 0);
    assert.equal(parseResetDelayMs('2026-12-29T08:02:30Z', null, now), 150_000);
    assert.equal(parseResetDelayMs('in 3h 45m', null, now), (3 * 60 + 45) * 60_000);
    assert.equal(parseResetDelayMs('5pm (Asia/Manila)', null, now), 60 * 60_000);
    assert.equal(parseResetDelayMs('ignored', 45_000, now), 45_000);
    assert.equal(parseResetDelayMs('resets the cache', null, now), null);
  });

  it('uses absolute cycle IDs so ticking countdowns merge and separate relative resets diverge', () => {
    const t0 = Date.UTC(2026, 11, 29, 10, 0, 0);
    assert.equal(computeCycleId(t0 + 5 * 60_000), computeCycleId((t0 + 60_000) + 4 * 60_000));
    assert.notEqual(computeCycleId(t0 + 60_000), computeCycleId((t0 + 2 * 60_000) + 60_000));
  });
});

describe('formatRecipientAvailabilityNotice', () => {
  it('formats exact one-line notices with/without until and suppresses script/repeat sends', () => {
    assert.equal(
      formatRecipientAvailabilityNotice('scout', { state: 'quota_limit', until: '17:09', fromScript: false, suppressed: false }),
      'scout is unavailable until 17:09. Your message is stored.',
    );
    assert.equal(
      formatRecipientAvailabilityNotice('scout', { state: 'stopped', fromScript: false, suppressed: false }),
      'scout is unavailable right now. Your message is stored.',
    );
    assert.equal(
      formatRecipientAvailabilityNotice('scout', { state: 'quota_limit', until: '17:09', fromScript: true, suppressed: false }),
      null,
    );
    assert.equal(
      formatRecipientAvailabilityNotice('scout', { state: 'project_paused', fromScript: false, suppressed: true }),
      null,
    );
  });
});

describe('ProviderLimitRecovery', () => {
  it('requires explicit releaseHold or client.agents.release', () => {
    const client = makeFakeClient();
    assert.throws(() => createProviderLimitRecovery({ client }), /releaseHold/);
  });

  it('schedules at +1m, releases, and sends one continuation for all four recorded harnesses', async () => {
    for (const fixture of RECORDED_FIXTURES) {
      let now = fixture.event.detectedAtMs;
      const client = makeFakeClient();
      const rec = makeRecorder();
      const recovery = createProviderLimitRecovery({
        client,
        releaseHold: rec.releaseHold,
        hasWaitingMessages: async () => false,
        clock: () => now,
        owner: { agentId: 'a_owner' },
      });

      const scheduled = await recovery.onProviderRefused(fixture.event);
      assert.equal(scheduled.outcome, 'scheduled', fixture.name);
      const delay = parseResetDelayMs(fixture.event.resetAt, fixture.event.retryAfterMs, fixture.event.detectedAtMs);
      assert.equal(scheduled.dueAtMs, fixture.event.detectedAtMs + delay + FIRST_RETRY_OFFSET_MS, fixture.name);

      now = scheduled.dueAtMs - 1;
      await recovery.tick();
      assert.equal(rec.released.length, 0, fixture.name);
      assert.equal(client.sent.length, 0, fixture.name);

      now = scheduled.dueAtMs;
      await recovery.tick();
      assert.equal(rec.released.length, 1, fixture.name);
      assert.equal(client.sent.length, 1, fixture.name);
      assert.equal(client.sent[0].agentId, fixture.event.agentId, fixture.name);
      assert.equal(client.sent[0].body, CONTINUATION_MESSAGE, fixture.name);
      assert.equal(recovery.snapshot().sessions[fixture.event.sessionId].status, 'awaiting_confirmation', fixture.name);
    }
  });

  it('escalates on silence via durable confirmation deadlines (+1m -> +5m -> one operator notice)', async () => {
    let now = Date.UTC(2026, 11, 29, 10, 0, 0);
    const client = makeFakeClient();
    const rec = makeRecorder();
    const recovery = createProviderLimitRecovery({
      client,
      releaseHold: rec.releaseHold,
      hasWaitingMessages: async () => false,
      confirmationTimeoutMs: 60_000,
      clock: () => now,
      owner: { agentId: 'a_owner' },
    });

    const resetAtMs = now + 60_000;
    const s1 = await recovery.onProviderRefused({
      sessionId: 's_silent',
      agentId: 'a_silent',
      agentName: 'silent-bot',
      harness: 'claude',
      retryAfterMs: 60_000,
      reason: '429 rate_limit_error',
      turnInterrupted: true,
      detectedAtMs: now,
    });
    assert.equal(s1.dueAtMs, resetAtMs + FIRST_RETRY_OFFSET_MS);

    // Attempt 1 fires at +1m, no response arrives.
    now = s1.dueAtMs;
    await recovery.tick();
    assert.equal(client.sent.length, 1);
    assert.equal(recovery.snapshot().sessions.s_silent.status, 'awaiting_confirmation');
    assert.equal(recovery.snapshot().sessions.s_silent.nextDueAtMs, resetAtMs + SECOND_RETRY_OFFSET_MS);

    // Confirmation deadline fires at +5m -> schedules attempt 2 immediately.
    now = resetAtMs + SECOND_RETRY_OFFSET_MS;
    await recovery.tick();
    assert.equal(recovery.snapshot().sessions.s_silent.status, 'scheduled_retry');
    assert.equal(recovery.snapshot().sessions.s_silent.attempt, 2);

    // Attempt 2 runs and arms final confirmation deadline.
    now = recovery.snapshot().sessions.s_silent.nextDueAtMs;
    await recovery.tick();
    assert.equal(client.sent.length, 2);
    assert.equal(recovery.snapshot().sessions.s_silent.status, 'awaiting_confirmation');

    // Still no upstreamOk -> one operator notice and stop.
    now = recovery.snapshot().sessions.s_silent.nextDueAtMs;
    await recovery.tick();
    assert.equal(recovery.snapshot().sessions.s_silent.gaveUp, true);
    assert.equal(client.sent.length, 3);
    assert.equal(client.sent[2].agentId, 'a_owner');
    assert.match(client.sent[2].body, /429 rate_limit_error/);
  });

  it('does not wake idle agents, suppresses revival when idle, and never assumes unknown queue is empty', async () => {
    let now = Date.UTC(2026, 11, 29, 10, 0, 0);
    const client = makeFakeClient({
      snapshot: (_aid, sid) => ({
        agentId: 'a_1',
        sessionId: sid,
        desired: 'running',
        status: 'exited',
        revision: 4,
        resumable: true,
      }),
    });
    const rec = makeRecorder();
    const recovery = createProviderLimitRecovery({
      client,
      releaseHold: rec.releaseHold,
      hasWaitingMessages: async (_aid, sid) => (sid === 's_waiting' ? true : null),
      clock: () => now,
    });

    await recovery.onProviderRefused({
      sessionId: 's_idle',
      agentId: 'a_1',
      harness: 'codex',
      retryAfterMs: 60_000,
      turnInterrupted: false,
      detectedAtMs: now,
    });
    await recovery.onProviderRefused({
      sessionId: 's_waiting',
      agentId: 'a_1',
      harness: 'agy',
      retryAfterMs: 60_000,
      turnInterrupted: true,
      detectedAtMs: now,
    });
    await recovery.onProviderRefused({
      sessionId: 's_unknown_q',
      agentId: 'a_1',
      harness: 'claude',
      retryAfterMs: 60_000,
      turnInterrupted: true,
      detectedAtMs: now,
    });

    now += 60_000 + FIRST_RETRY_OFFSET_MS;
    await recovery.tick();
    assert.equal(rec.released.length, 2);
    // Idle exited runtime must NOT be revived or released; waiting and interrupted-unknown revive.
    assert.deepEqual(client.recovered.map((r) => r.sessionId).sort(), ['s_unknown_q', 's_waiting']);
    // Neither idle, waiting, nor unknown queue sends a speculative continuation message.
    assert.equal(client.sent.length, 0);
  });

  it('verifies lifecycleStatus before continuing and escalates when recover fails', async () => {
    let now = Date.UTC(2026, 11, 29, 10, 0, 0);
    const client = makeFakeClient({
      snapshot: () => ({
        agentId: 'a_1',
        sessionId: 's_life',
        desired: 'running',
        status: 'exited',
        revision: 7,
        resumable: true,
      }),
      onLifecycleStatus: async (_aid, commandId, sid) => ({
        commandId,
        agentId: 'a_1',
        sessionId: sid,
        action: 'recover',
        phase: 'failed',
        reason: 'spawn_timeout',
        revision: 7,
      }),
    });
    const rec = makeRecorder();
    const recovery = createProviderLimitRecovery({
      client,
      releaseHold: rec.releaseHold,
      hasWaitingMessages: async () => false,
      sleep: async () => {},
      clock: () => now,
      owner: { agentId: 'a_owner' },
    });

    const s1 = await recovery.onProviderRefused({
      sessionId: 's_life',
      agentId: 'a_1',
      harness: 'opencode',
      retryAfterMs: 60_000,
      turnInterrupted: true,
      detectedAtMs: now,
    });
    now = s1.dueAtMs;
    await recovery.tick();
    assert.equal(client.recovered.length, 1);
    assert.equal(rec.released.length, 0);
    assert.equal(client.sent.length, 0);
    assert.equal(recovery.snapshot().sessions.s_life.status, 'scheduled_retry');
    assert.match(recovery.snapshot().sessions.s_life.lastError, /spawn_timeout/);
  });

  it('reconciles failed task saves on replay and stale +1/gaveUp tasks on load', async () => {
    let now = Date.UTC(2026, 11, 29, 10, 0, 0);
    let failNextTaskSave = false;
    const baseStore = new MemoryJobStateStore();
    const flakyJobStore = {
      load: () => baseStore.load(),
      async save(state) {
        if (failNextTaskSave) {
          failNextTaskSave = false;
          throw new Error('disk_full');
        }
        return baseStore.save(state);
      },
    };
    const limitStore = new MemoryLimitStateStore();
    const client = makeFakeClient();
    const rec = makeRecorder();
    const recovery = createProviderLimitRecovery({
      client,
      releaseHold: rec.releaseHold,
      hasWaitingMessages: async () => false,
      jobStateStore: flakyJobStore,
      stateStore: limitStore,
      clock: () => now,
    });
    await recovery.load();
    failNextTaskSave = true;
    const ev = {
      sessionId: 's_flaky',
      agentId: 'a_flaky',
      harness: 'agy',
      retryAfterMs: 60_000,
      turnInterrupted: true,
      detectedAtMs: now,
    };
    await assert.rejects(() => recovery.onProviderRefused(ev), /disk_full/);
    assert.equal(recovery.snapshot().sessions.s_flaky.status, 'scheduled');
    assert.equal(recovery.runner.snapshot().tasks[`${PROVIDER_LIMIT_JOB_ID}:s_flaky`], undefined);

    // Once disk recovers, replay must reconcile (NOT report already_scheduled).
    const replayed = await recovery.onProviderRefused(ev);
    assert.equal(replayed.outcome, 'reconciled');
    assert.ok(recovery.runner.snapshot().tasks[`${PROVIDER_LIMIT_JOB_ID}:s_flaky`]);

    // Stale +1m task in jobs.json while limits.json says attempt 2 (+5m) must be reconciled on load.
    const staleJobStore = new MemoryJobStateStore();
    const resetAtMs = now + 60_000;
    const cycleId = computeCycleId(resetAtMs);
    await staleJobStore.save({
      version: 1,
      jobs: {},
      tasks: {
        [`${PROVIDER_LIMIT_JOB_ID}:s_stale`]: {
          instanceId: 'old',
          jobId: PROVIDER_LIMIT_JOB_ID,
          taskKey: 's_stale',
          dueAtMs: resetAtMs + FIRST_RETRY_OFFSET_MS,
          payload: { sessionId: 's_stale', agentId: 'a_stale', cycleId, resetAtMs, attempt: 1, phase: 'attempt' },
          pendingKey: 'old-key',
          failures: 0,
          gaveUp: true,
          lastError: null,
          lastOwnerNotifiedKey: null,
          status: 'failed',
        },
      },
    });
    const staleLimitStore = new MemoryLimitStateStore();
    await staleLimitStore.save({
      version: 1,
      sessions: {
        s_stale: {
          sessionId: 's_stale',
          agentId: 'a_stale',
          agentName: 'stale',
          harness: 'codex',
          resetAt: null,
          retryAfterMs: 60_000,
          cycleId,
          resetAtMs,
          detectedAtMs: now,
          turnInterrupted: true,
          operatorStopped: false,
          exited: false,
          attempt: 2,
          gaveUp: false,
          ownerNotifiedKey: null,
          status: 'scheduled_retry',
          nextDueAtMs: resetAtMs + SECOND_RETRY_OFFSET_MS,
          lastError: 'rate_limit',
        },
      },
    });
    const r2 = createProviderLimitRecovery({
      client: makeFakeClient(),
      releaseHold: makeRecorder().releaseHold,
      hasWaitingMessages: async () => false,
      jobStateStore: staleJobStore,
      stateStore: staleLimitStore,
      clock: () => now,
    });
    await r2.load();
    const healed = r2.runner.snapshot().tasks[`${PROVIDER_LIMIT_JOB_ID}:s_stale`];
    assert.equal(healed.gaveUp, false);
    assert.equal(healed.dueAtMs, resetAtMs + SECOND_RETRY_OFFSET_MS);
    assert.equal(healed.payload.attempt, 2);
  });

  it('preserves operator stop across new/untimed refusals until explicit restart and merges ticking countdowns', async () => {
    let now = Date.UTC(2026, 11, 29, 10, 0, 0);
    const client = makeFakeClient();
    const rec = makeRecorder();
    const recovery = createProviderLimitRecovery({
      client,
      releaseHold: rec.releaseHold,
      hasWaitingMessages: async () => false,
      clock: () => now,
    });

    // Ticking countdowns for the same reset time share one cycle.
    const r1 = await recovery.onProviderRefused({
      sessionId: 's_cd',
      agentId: 'a_cd',
      harness: 'claude',
      resetAt: 'in 5m',
      turnInterrupted: true,
      detectedAtMs: now,
    });
    const r2 = await recovery.onProviderRefused({
      sessionId: 's_cd',
      agentId: 'a_cd',
      harness: 'claude',
      resetAt: 'in 4m',
      turnInterrupted: true,
      detectedAtMs: now + 60_000,
    });
    assert.equal(r2.outcome, 'already_scheduled');
    assert.equal(r2.cycleId, r1.cycleId);

    // Operator stop survives BOTH new timed and untimed refusals until explicit restart.
    assert.equal((await recovery.onRuntimeExited({ sessionId: 's_cd', operatorStopped: true })).outcome, 'cancelled_operator_stopped');
    assert.equal((await recovery.onProviderRefused({
      sessionId: 's_cd',
      agentId: 'a_cd',
      harness: 'claude',
      resetAt: 'in 2h',
      detectedAtMs: now + 120_000,
    })).outcome, 'operator_stopped');
    assert.equal((await recovery.onProviderRefused({
      sessionId: 's_cd',
      agentId: 'a_cd',
      harness: 'claude',
      detectedAtMs: now + 130_000,
    })).outcome, 'operator_stopped');

    // Explicit restart clears operator stop so a future limit schedules cleanly.
    assert.equal((await recovery.onRuntimeStarted({ sessionId: 's_cd' })).outcome, 'cleared_operator_stop');
    const afterRestart = await recovery.onProviderRefused({
      sessionId: 's_cd',
      agentId: 'a_cd',
      harness: 'claude',
      resetAt: 'in 2m',
      turnInterrupted: true,
      detectedAtMs: now + 140_000,
    });
    assert.equal(afterRestart.outcome, 'scheduled');
  });

  it('persists across restarts and cancels on fresh upstream 2xx', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'nexus-limit-persist-'));
    try {
      const jobPath = join(dir, 'jobs.json');
      const limitPath = join(dir, 'limits.json');
      let now = Date.UTC(2026, 11, 29, 10, 0, 0);

      const r1 = createProviderLimitRecovery({
        client: makeFakeClient(),
        releaseHold: makeRecorder().releaseHold,
        hasWaitingMessages: async () => false,
        jobStateStore: new FileJobStateStore(jobPath),
        stateStore: new FileLimitStateStore(limitPath),
        clock: () => now,
      });
      await r1.onProviderRefused({
        sessionId: 's_persist',
        agentId: 'a_persist',
        harness: 'agy',
        retryAfterMs: 60_000,
        turnInterrupted: true,
        detectedAtMs: now,
      });

      const c2 = makeFakeClient();
      const rec2 = makeRecorder();
      const r2 = createProviderLimitRecovery({
        client: c2,
        releaseHold: rec2.releaseHold,
        hasWaitingMessages: async () => false,
        jobStateStore: new FileJobStateStore(jobPath),
        stateStore: new FileLimitStateStore(limitPath),
        clock: () => now,
      });
      await r2.load();
      now += 60_000 + FIRST_RETRY_OFFSET_MS;
      await r2.tick();
      assert.equal(rec2.released.length, 1);
      assert.equal(c2.sent.length, 1);

      assert.equal((await r2.onUpstreamOk({ sessionId: 's_persist', status: 429, observedAtMs: now + 1 })).outcome, 'ignored');
      assert.equal((await r2.onUpstreamOk({ sessionId: 's_persist', status: 200, observedAtMs: now })).outcome, 'cleared');
      assert.equal(r2.snapshot().sessions.s_persist.status, 'cleared');
      assert.equal(r2.snapshot().sessions.s_persist.lastUpstreamOkAtMs, now);
      assert.equal(r2.runner.snapshot().tasks[`${PROVIDER_LIMIT_JOB_ID}:s_persist`], undefined);

      // Replay of the cleared refusal (before and after reload) must be ignored; strictly newer refusal schedules.
      const staleReplay = {
        sessionId: 's_persist',
        agentId: 'a_persist',
        harness: 'agy',
        retryAfterMs: 60_000,
        turnInterrupted: true,
        detectedAtMs: now - 120_000,
      };
      assert.equal((await r2.onProviderRefused(staleReplay)).outcome, 'ignored_stale');
      assert.equal((await r2.onProviderRefused({ ...staleReplay, detectedAtMs: now })).outcome, 'ignored_stale');

      const r3 = createProviderLimitRecovery({
        client: makeFakeClient(),
        releaseHold: makeRecorder().releaseHold,
        hasWaitingMessages: async () => false,
        jobStateStore: new FileJobStateStore(jobPath),
        stateStore: new FileLimitStateStore(limitPath),
        clock: () => now + 5_000,
      });
      await r3.load();
      assert.equal((await r3.onProviderRefused(staleReplay)).outcome, 'ignored_stale');
      assert.equal((await r3.onProviderRefused({ ...staleReplay, detectedAtMs: now + 5_000 })).outcome, 'scheduled');

      // Refusal t1 -> fresh 2xx t2 -> operator stop -> explicit restart must STILL preserve lastUpstreamOkAtMs.
      const t1 = now + 10_000;
      const t2 = t1 + 20_000;
      await r3.onProviderRefused({
        sessionId: 's_stop_after_ok',
        agentId: 'a_stop_after_ok',
        harness: 'claude',
        retryAfterMs: 60_000,
        turnInterrupted: true,
        detectedAtMs: t1,
      });
      assert.equal((await r3.onUpstreamOk({ sessionId: 's_stop_after_ok', status: 200, observedAtMs: t2 })).outcome, 'cleared');
      assert.equal((await r3.onRuntimeExited({ sessionId: 's_stop_after_ok', operatorStopped: true })).outcome, 'cancelled_operator_stopped');
      assert.equal((await r3.onRuntimeStarted({ sessionId: 's_stop_after_ok' })).outcome, 'cleared_operator_stop');
      assert.equal(r3.snapshot().sessions.s_stop_after_ok.lastUpstreamOkAtMs, t2);
      assert.equal((await r3.onProviderRefused({
        sessionId: 's_stop_after_ok',
        agentId: 'a_stop_after_ok',
        harness: 'claude',
        retryAfterMs: 60_000,
        turnInterrupted: true,
        detectedAtMs: t1,
      })).outcome, 'ignored_stale');
      assert.equal(r3.runner.snapshot().tasks[`${PROVIDER_LIMIT_JOB_ID}:s_stop_after_ok`], undefined);
      assert.equal((await r3.onProviderRefused({
        sessionId: 's_stop_after_ok',
        agentId: 'a_stop_after_ok',
        harness: 'claude',
        retryAfterMs: 60_000,
        turnInterrupted: true,
        detectedAtMs: t2 + 1_000,
      })).outcome, 'scheduled');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it('recovers attempting crashes before I/O with original key and promotes post-send crashes without resending', async () => {
    let now = Date.UTC(2026, 11, 29, 10, 0, 0);
    const resetAtMs = now + 60_000;
    const attemptDueAtMs = resetAtMs + FIRST_RETRY_OFFSET_MS;
    const cycleId = computeCycleId(resetAtMs);

    // (a) Crash after saving `attempting` BEFORE send I/O: load must re-arm with original attempt & dueAtMs.
    const preLimitStore = new MemoryLimitStateStore();
    await preLimitStore.save({
      version: 1,
      sessions: {
        s_pre: {
          sessionId: 's_pre',
          agentId: 'a_pre',
          agentName: 'pre',
          harness: 'agy',
          resetAt: null,
          retryAfterMs: 60_000,
          cycleId,
          resetAtMs,
          detectedAtMs: now,
          turnInterrupted: true,
          operatorStopped: false,
          exited: false,
          attempt: 1,
          gaveUp: false,
          ownerNotifiedKey: null,
          status: 'attempting',
          nextDueAtMs: attemptDueAtMs,
          attemptDueAtMs,
          attemptStartedAtMs: attemptDueAtMs,
          continuationSentAtMs: null,
          continuationAttempt: null,
          lastError: 'rate_limit',
        },
      },
    });
    const cPre = makeFakeClient();
    const rPre = createProviderLimitRecovery({
      client: cPre,
      releaseHold: makeRecorder().releaseHold,
      hasWaitingMessages: async () => false,
      jobStateStore: new MemoryJobStateStore(),
      stateStore: preLimitStore,
      clock: () => now,
    });
    await rPre.load();
    const rearmed = rPre.runner.snapshot().tasks[`${PROVIDER_LIMIT_JOB_ID}:s_pre`];
    assert.ok(rearmed, 'attempting session must keep its task across restart');
    assert.equal(rearmed.dueAtMs, attemptDueAtMs);
    assert.equal(rearmed.payload.attempt, 1);
    now = attemptDueAtMs;
    await rPre.tick();
    assert.equal(cPre.sent.length, 1);
    assert.equal(cPre.sent[0].idempotencyKey, `job:${PROVIDER_LIMIT_JOB_ID}:s_pre:${attemptDueAtMs}:a1`);

    // (b) Crash after send succeeded while still marked `attempting`: promote to awaiting_confirmation, NEVER resend.
    const postLimitStore = new MemoryLimitStateStore();
    await postLimitStore.save({
      version: 1,
      sessions: {
        s_post: {
          sessionId: 's_post',
          agentId: 'a_post',
          agentName: 'post',
          harness: 'claude',
          resetAt: null,
          retryAfterMs: 60_000,
          cycleId,
          resetAtMs,
          detectedAtMs: now - 10_000,
          turnInterrupted: true,
          operatorStopped: false,
          exited: false,
          attempt: 1,
          gaveUp: false,
          ownerNotifiedKey: null,
          status: 'attempting',
          nextDueAtMs: attemptDueAtMs,
          attemptDueAtMs,
          attemptStartedAtMs: attemptDueAtMs,
          continuationSentAtMs: attemptDueAtMs + 50,
          continuationAttempt: 1,
          lastError: 'rate_limit',
        },
      },
    });
    const cPost = makeFakeClient();
    const rPost = createProviderLimitRecovery({
      client: cPost,
      releaseHold: makeRecorder().releaseHold,
      hasWaitingMessages: async () => false,
      jobStateStore: new MemoryJobStateStore(),
      stateStore: postLimitStore,
      clock: () => now,
    });
    await rPost.load();
    assert.equal(rPost.snapshot().sessions.s_post.status, 'awaiting_confirmation');
    await rPost.tick();
    assert.equal(cPost.sent.length, 0, 'post-send crash must promote without resending continuation');
  });

  it('ignores replayed original refusals during awaiting_confirmation and preserves operator stop across 2xx and restart', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'nexus-limit-replay-'));
    try {
      const jobPath = join(dir, 'jobs.json');
      const limitPath = join(dir, 'limits.json');
      let now = Date.UTC(2026, 11, 29, 10, 0, 0);
      const client = makeFakeClient();
      const recovery = createProviderLimitRecovery({
        client,
        releaseHold: makeRecorder().releaseHold,
        hasWaitingMessages: async () => false,
        jobStateStore: new FileJobStateStore(jobPath),
        stateStore: new FileLimitStateStore(limitPath),
        clock: () => now,
        owner: { agentId: 'a_owner' },
      });

      const original = {
        sessionId: 's_rep',
        agentId: 'a_rep',
        harness: 'codex',
        retryAfterMs: 60_000,
        turnInterrupted: true,
        detectedAtMs: now,
      };
      const s1 = await recovery.onProviderRefused(original);
      now = s1.dueAtMs;
      await recovery.tick();
      assert.equal(recovery.snapshot().sessions.s_rep.status, 'awaiting_confirmation');

      // Replaying the exact original refusal must NOT escalate to attempt 2 or notify owner.
      assert.equal((await recovery.onProviderRefused(original)).outcome, 'ignored_replay');
      assert.equal(recovery.snapshot().sessions.s_rep.status, 'awaiting_confirmation');
      assert.equal(recovery.snapshot().sessions.s_rep.attempt, 1);

      // Operator stop must survive a fresh 2xx and a full restart.
      assert.equal((await recovery.onRuntimeExited({ sessionId: 's_rep', operatorStopped: true })).outcome, 'cancelled_operator_stopped');
      assert.equal((await recovery.onUpstreamOk({ sessionId: 's_rep', status: 200, observedAtMs: now + 5_000 })).outcome, 'ignored_operator_stopped');

      const reloaded = createProviderLimitRecovery({
        client: makeFakeClient(),
        releaseHold: makeRecorder().releaseHold,
        hasWaitingMessages: async () => false,
        jobStateStore: new FileJobStateStore(jobPath),
        stateStore: new FileLimitStateStore(limitPath),
        clock: () => now + 10_000,
      });
      await reloaded.load();
      assert.equal((await reloaded.onProviderRefused({
        sessionId: 's_rep',
        agentId: 'a_rep',
        harness: 'codex',
        retryAfterMs: 120_000,
        turnInterrupted: true,
        detectedAtMs: now + 10_000,
      })).outcome, 'operator_stopped');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it('fails closed with zero continuation sends on non-resumable, unverified, missing-receipt, or missing-lifecycleStatus', async () => {
    const cases = [
      {
        name: 'null recoverySnapshot',
        client: makeFakeClient({
          snapshot: () => null,
        }),
      },
      {
        name: 'undefined recoverySnapshot',
        client: makeFakeClient({
          snapshot: () => undefined,
        }),
      },
      {
        name: 'non-resumable exit',
        client: makeFakeClient({
          snapshot: () => ({ agentId: 'a_1', sessionId: 's_1', desired: 'running', status: 'exited', revision: 1, resumable: false }),
        }),
      },
      {
        name: 'unverified status',
        client: makeFakeClient({
          snapshot: () => ({ agentId: 'a_1', sessionId: 's_1', desired: 'running', status: 'unverified', revision: 1, resumable: true }),
        }),
      },
      {
        name: 'missing commandId receipt',
        client: makeFakeClient({
          snapshot: () => ({ agentId: 'a_1', sessionId: 's_1', desired: 'running', status: 'exited', revision: 1, resumable: true }),
          onRecover: async () => ({ status: 'queued' }),
        }),
      },
      {
        name: 'missing lifecycleStatus adapter',
        client: (() => {
          const c = makeFakeClient({
            snapshot: () => ({ agentId: 'a_1', sessionId: 's_1', desired: 'running', status: 'exited', revision: 1, resumable: true }),
          });
          delete c.agents.lifecycleStatus;
          return c;
        })(),
      },
    ];

    for (const tc of cases) {
      let now = Date.UTC(2026, 11, 29, 10, 0, 0);
      const rec = makeRecorder();
      const recovery = createProviderLimitRecovery({
        client: tc.client,
        releaseHold: rec.releaseHold,
        hasWaitingMessages: async () => false,
        clock: () => now,
      });
      const s1 = await recovery.onProviderRefused({
        sessionId: 's_1',
        agentId: 'a_1',
        harness: 'agy',
        retryAfterMs: 60_000,
        turnInterrupted: true,
        detectedAtMs: now,
      });
      now = s1.dueAtMs;
      await recovery.tick();
      assert.equal(tc.client.sent.length, 0, tc.name);
      assert.equal(rec.released.length, 0, tc.name);
      assert.equal(recovery.snapshot().sessions.s_1.status, 'scheduled_retry', tc.name);
    }
  });
});
