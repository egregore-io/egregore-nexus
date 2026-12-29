import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  createJobRunner,
  FileJobStateStore,
  MemoryJobStateStore,
  verbatimErrorText,
} from '../src/job-runner.mjs';

function makeFakeClient(handler = async () => ({ messageId: 'm_1' })) {
  const sent = [];
  const client = {
    messaging: {
      async dmById(agentId, body, opts) {
        sent.push({ kind: 'dmById', agentId, body, idempotencyKey: opts?.idempotencyKey });
        return handler({ kind: 'dmById', agentId, body, opts });
      },
      async dm(name, body, opts) {
        sent.push({ kind: 'dm', name, body, idempotencyKey: opts?.idempotencyKey });
        return handler({ kind: 'dm', name, body, opts });
      },
    },
  };
  return { client, sent };
}

test('retries with growing backoff reusing the same idempotency key, then notifies owner once with verbatim error', async () => {
  let now = 1_000;
  const nexusErr = Object.assign(new Error('Gateway returned HTTP 404 (not_found): not found: agent id a_123'), {
    remoteMessage: 'not found: agent id a_123',
  });
  const { client, sent } = makeFakeClient(async ({ agentId }) => {
    if (agentId === 'a_owner') return { messageId: 'm_owner' };
    throw nexusErr;
  });
  const store = new MemoryJobStateStore();
  const runner = createJobRunner({ client, stateStore: store, clock: () => now });
  runner.register({
    id: 'pm-notice',
    intervalMs: 60_000,
    maxFailures: 3,
    backoffMs: [10_000, 30_000, 60_000],
    owner: { agentId: 'a_owner' },
    async run(ctx) {
      await ctx.send({ agentId: 'a_target' }, 'Reminder');
    },
  });

  await runner.load();
  // Attempt 1 fails at t = 61_000 -> retry at +10_000
  now = 61_000;
  const r1 = await runner.tick();
  assert.equal(r1[0].outcome, 'retry');
  assert.equal(r1[0].error, 'not found: agent id a_123');
  assert.equal(r1[0].retryAtMs, 71_000);
  const key = r1[0].idempotencyKey;

  // Before backoff deadline, tick does nothing.
  now = 70_999;
  assert.deepEqual(await runner.tick(), []);

  // Attempt 2 fails at t = 71_000 -> retry at +30_000 with exact same idempotency key
  now = 71_000;
  const r2 = await runner.tick();
  assert.equal(r2[0].outcome, 'retry');
  assert.equal(r2[0].idempotencyKey, key);
  assert.equal(r2[0].retryAtMs, 101_000);

  // Attempt 3 fails at t = 101_000 -> gives up and notifies owner once with verbatim error text
  now = 101_000;
  const r3 = await runner.tick();
  assert.equal(r3[0].outcome, 'gave_up');
  assert.equal(r3[0].idempotencyKey, key);

  const targetCalls = sent.filter((s) => s.agentId === 'a_target');
  assert.equal(targetCalls.length, 3);
  assert.ok(targetCalls.every((s) => s.idempotencyKey === key));

  const ownerCalls = sent.filter((s) => s.agentId === 'a_owner');
  assert.equal(ownerCalls.length, 1);
  assert.match(ownerCalls[0].body, /not found: agent id a_123/);

  const snap = runner.snapshot();
  assert.equal(snap.jobs['pm-notice'].status, 'failed');
  assert.equal(snap.jobs['pm-notice'].lastError, 'not found: agent id a_123');
  assert.ok(snap.jobs['pm-notice'].logs.some((l) => l.message === 'not found: agent id a_123'));

  // Further ticks do not retry or spam the owner.
  now = 500_000;
  assert.deepEqual(await runner.tick(), []);
  assert.equal(sent.filter((s) => s.agentId === 'a_owner').length, 1);
});

test('catches up once after sleep and never wakes an agent with nothing to say', async () => {
  let now = 0;
  let runs = 0;
  const { client, sent } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore(), clock: () => now });
  runner.register({
    id: 'quiet-check',
    intervalMs: 60_000,
    async run() {
      runs += 1;
      return null; // nothing to say
    },
  });

  await runner.load();
  // Sleep past 5 missed intervals.
  now = 5 * 60_000 + 5_000;
  const res = await runner.tick();
  assert.equal(res.length, 1);
  assert.equal(res[0].outcome, 'ok');
  assert.equal(res[0].sent, 0);
  assert.equal(runs, 1);
  assert.equal(sent.length, 0);
  assert.equal(runner.snapshot().jobs['quiet-check'].nextDueAtMs, 6 * 60_000);
});

test('persists one-shot event tasks across restarts without losing or doubling runs', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'nexus-job-runner-'));
  const statePath = join(dir, 'jobs-state.json');
  let now = 10_000;
  const { client, sent } = makeFakeClient();

  const runner1 = createJobRunner({
    client,
    stateStore: new FileJobStateStore(statePath),
    clock: () => now,
  });
  runner1.register({
    id: 'quota-wake',
    async run(ctx) {
      await ctx.send({ agentId: ctx.payload.agentId }, 'Limit is over, continue.');
    },
  });
  await runner1.scheduleTask('quota-wake', 's_1', 70_000, { agentId: 'a_1' });

  // Simulate process restart before due time.
  const persisted = JSON.parse(await readFile(statePath, 'utf8'));
  assert.equal(persisted.tasks['quota-wake:s_1'].dueAtMs, 70_000);

  const runner2 = createJobRunner({
    client,
    stateStore: new FileJobStateStore(statePath),
    clock: () => now,
  });
  runner2.register({
    id: 'quota-wake',
    async run(ctx) {
      await ctx.send({ agentId: ctx.payload.agentId }, 'Limit is over, continue.');
    },
  });
  await runner2.load();

  now = 69_999;
  assert.deepEqual(await runner2.tick(), []);
  assert.equal(sent.length, 0);

  now = 70_000;
  const res = await runner2.tick();
  assert.equal(res.length, 1);
  assert.equal(res[0].outcome, 'ok');
  assert.equal(sent.length, 1);

  // Restart again after completion: task must not fire a second time.
  const runner3 = createJobRunner({
    client,
    stateStore: new FileJobStateStore(statePath),
    clock: () => now,
  });
  runner3.register({
    id: 'quota-wake',
    async run(ctx) {
      await ctx.send({ agentId: ctx.payload.agentId }, 'Limit is over, continue.');
    },
  });
  await runner3.load();
  now = 120_000;
  assert.deepEqual(await runner3.tick(), []);
  assert.equal(sent.length, 1);
});

test('self-reschedule survives completion and postponing another due task skips it this tick', async () => {
  let now = 10_000;
  const ran = [];
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore(), clock: () => now });
  runner.register({
    id: 'quota-wake',
    async run(ctx) {
      ran.push(`${ctx.taskKey}:${ctx.payload.phase}`);
      if (ctx.taskKey === 's_a' && ctx.payload.phase === 1) {
        // Reschedule own key for later AND postpone due task s_b.
        await ctx.scheduleTask('s_a', now + 300_000, { phase: 2 });
        await ctx.scheduleTask('s_b', now + 60_000, { phase: 2 });
      }
    },
  });

  await runner.scheduleTask('quota-wake', 's_a', 10_000, { phase: 1 });
  await runner.scheduleTask('quota-wake', 's_b', 10_000, { phase: 1 });

  await runner.tick();
  assert.deepEqual(ran, ['s_a:1']);
  const snap = runner.snapshot();
  assert.equal(snap.tasks['quota-wake:s_a'].payload.phase, 2);
  assert.equal(snap.tasks['quota-wake:s_a'].dueAtMs, 310_000);
  assert.equal(snap.tasks['quota-wake:s_b'].payload.phase, 2);
  assert.equal(snap.tasks['quota-wake:s_b'].dueAtMs, 70_000);

  now = 70_000;
  await runner.tick();
  assert.deepEqual(ran, ['s_a:1', 's_b:2']);
  assert.ok(runner.snapshot().tasks['quota-wake:s_a']);

  now = 310_000;
  await runner.tick();
  assert.deepEqual(ran, ['s_a:1', 's_b:2', 's_a:2']);
  assert.equal(runner.snapshot().tasks['quota-wake:s_a'], undefined);
});

test('failing state store preserves pendingKey and task record across reload without faking retry', async () => {
  let now = 1_000;
  let backing = { version: 1, jobs: {}, tasks: {} };
  let failSave = false;
  const store = {
    async load() {
      return structuredClone(backing);
    },
    async save(state) {
      if (failSave) throw new Error('ENOSPC: disk full');
      backing = structuredClone(state);
    },
  };
  const { client, sent } = makeFakeClient();
  const runner1 = createJobRunner({ client, stateStore: store, clock: () => now });
  runner1.register({
    id: 'interval-job',
    intervalMs: 60_000,
    async run(ctx) {
      await ctx.send({ agentId: 'a_target' }, 'Interval ping');
    },
  });
  runner1.register({
    id: 'oneshot-job',
    async run(ctx) {
      await ctx.send({ agentId: 'a_target' }, 'One-shot ping');
    },
  });
  await runner1.load();
  await runner1.scheduleTask('oneshot-job', 't_1', 61_000, {});

  // Fail commit save after both handlers send successfully.
  now = 61_000;
  let savesBeforeFail = 0;
  const flakyStore = {
    async load() {
      return structuredClone(backing);
    },
    async save(state) {
      savesBeforeFail += 1;
      // Save #1 persists pendingKey for interval-job; save #2 (commit clear) fails.
      if (savesBeforeFail === 2) throw new Error('ENOSPC: disk full');
      backing = structuredClone(state);
    },
  };
  const rInterval = createJobRunner({ client, stateStore: flakyStore, clock: () => now });
  rInterval.register({
    id: 'interval-job',
    intervalMs: 60_000,
    async run(ctx) {
      await ctx.send({ agentId: 'a_target' }, 'Interval ping');
    },
  });
  await rInterval.load();
  await assert.rejects(() => rInterval.tick(), /ENOSPC: disk full/);
  const firstIntervalKey = sent[0].idempotencyKey;
  assert.equal(backing.jobs['interval-job'].pendingKey, firstIntervalKey);

  // Reload retries interval-job with the EXACT same pendingKey.
  const rIntervalReloaded = createJobRunner({ client, stateStore: store, clock: () => now });
  rIntervalReloaded.register({
    id: 'interval-job',
    intervalMs: 60_000,
    async run(ctx) {
      await ctx.send({ agentId: 'a_target' }, 'Interval ping');
    },
  });
  await rIntervalReloaded.load();
  const resInterval = await rIntervalReloaded.tick();
  assert.equal(resInterval[0].outcome, 'ok');
  assert.equal(resInterval[0].idempotencyKey, firstIntervalKey);

  // One-shot task save failure propagates instead of returning retry or deleting task.
  failSave = true;
  const rTask = createJobRunner({ client, stateStore: store, clock: () => now });
  rTask.register({
    id: 'oneshot-job',
    async run(ctx) {
      await ctx.send({ agentId: 'a_target' }, 'One-shot ping');
    },
  });
  await rTask.load();
  const originalTaskKey = backing.tasks['oneshot-job:t_1'].pendingKey;
  await assert.rejects(() => rTask.tick(), /ENOSPC: disk full/);
  assert.ok(backing.tasks['oneshot-job:t_1'], 'task record must remain persisted when commit save fails');
  assert.equal(backing.tasks['oneshot-job:t_1'].pendingKey, originalTaskKey);
  assert.equal(backing.tasks['oneshot-job:t_1'].failures, 0);
});

test('overlapping ticks run deferred handler once and concurrent FileJobStateStore saves never collide', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'nexus-job-concurrent-'));
  const statePath = join(dir, 'jobs-state.json');
  const fileStore = new FileJobStateStore(statePath);

  // Fire 10 concurrent saves; all must succeed with unique temp paths and keep the latest write.
  await Promise.all(
    Array.from({ length: 10 }, (_, idx) =>
      fileStore.save({ version: 1, jobs: { marker: { status: `s_${idx}` } }, tasks: {} }),
    ),
  );
  const finalDisk = JSON.parse(await readFile(statePath, 'utf8'));
  assert.equal(finalDisk.jobs.marker.status, 's_9');

  let releaseHandler;
  const gate = new Promise((resolve) => { releaseHandler = resolve; });
  let runs = 0;
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore(), clock: () => 10_000 });
  runner.register({
    id: 'slow-task',
    async run(ctx) {
      runs += 1;
      // Scheduling inside a running handler must not deadlock.
      await ctx.scheduleTask('follow-up', 50_000, {});
      await gate;
    },
  });
  await runner.scheduleTask('slow-task', 'k_1', 10_000, {});

  const t1 = runner.tick();
  const t2 = runner.tick();
  await Promise.resolve();
  releaseHandler();
  const [res1, res2] = await Promise.all([t1, t2]);
  assert.equal(runs, 1);
  assert.equal(res1.length, 1);
  assert.equal(res2.length, 0);
  assert.ok(runner.snapshot().tasks['slow-task:follow-up']);
});

test('cancelTask drops a scheduled follow-up cleanly', async () => {
  const now = 5_000;
  const { client, sent } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore(), clock: () => now });
  runner.register({
    id: 'quota-wake',
    async run(ctx) {
      await ctx.send({ agentId: 'a_1' }, 'should not send');
    },
  });
  await runner.scheduleTask('quota-wake', 's_1', 1_000, {});
  assert.equal(await runner.cancelTask('quota-wake', 's_1'), true);
  assert.equal(await runner.cancelTask('quota-wake', 's_1'), false);
  assert.deepEqual(await runner.tick(), []);
  assert.equal(sent.length, 0);
  assert.equal(verbatimErrorText({ remoteMessage: 'exact nexus error', message: 'wrapper' }), 'exact nexus error');
});

test('cancelTask during deferred scheduleTask save removes it, payload clones at entry, and reject(null) retries', async () => {
  let backing = { version: 1, jobs: {}, tasks: {} };
  let releaseFirstSave;
  const firstSaveGate = new Promise((resolve) => { releaseFirstSave = resolve; });
  let saveCount = 0;
  const store = {
    async load() {
      return structuredClone(backing);
    },
    async save(state) {
      saveCount += 1;
      if (saveCount === 2) {
        await firstSaveGate;
      }
      backing = structuredClone(state);
    },
  };
  let now = 10_000;
  const seenPayloads = [];
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: store, clock: () => now });
  runner.register({
    id: 'null-reject',
    async run(ctx) {
      seenPayloads.push(structuredClone(ctx.payload));
      return Promise.reject(null);
    },
  });
  await runner.load();

  // Schedule while save #2 is deferred, mutate payload immediately, and cancel concurrently.
  const payload = { step: 'original' };
  const schedP = runner.scheduleTask('null-reject', 'race', 10_000, payload);
  payload.step = 'mutated';
  await Promise.resolve();
  const cancelP = runner.cancelTask('null-reject', 'race');
  releaseFirstSave();
  const [scheduled, cancelled] = await Promise.all([schedP, cancelP]);
  assert.equal(scheduled.payload.step, 'original');
  assert.equal(cancelled, true);
  assert.equal(runner.snapshot().tasks['null-reject:race'], undefined);
  assert.equal(backing.tasks['null-reject:race'], undefined);

  // Schedule with mutable payload, mutate after entry, and confirm handler sees original + reject(null) retries.
  const p2 = { step: 'snapshot' };
  await runner.scheduleTask('null-reject', 'k_null', 10_000, p2);
  p2.step = 'changed-after-save';
  const [res] = await runner.tick();
  assert.equal(res.outcome, 'retry');
  assert.deepEqual(seenPayloads, [{ step: 'snapshot' }]);
  assert.ok(runner.snapshot().tasks['null-reject:k_null'], 'reject(null) must keep task for retry');
  assert.equal(runner.snapshot().tasks['null-reject:k_null'].failures, 1);
});

test('notification targets send via client.notifications.send with reused key and expose statuses()', async () => {
  let now = 0;
  const sentNotifications = [];
  const client = {
    messaging: {
      async dmById() { throw new Error('should not send DM for notification target'); },
      async dm() { throw new Error('should not send DM for notification target'); },
    },
    notifications: {
      async send(input) {
        sentNotifications.push(input);
        if (input.target.agentId === 'a_owner') return { messageId: 'm_owner' };
        throw Object.assign(new Error('wrapper'), { remoteMessage: 'agent not found' });
      },
    },
  };
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore(), clock: () => now });
  runner.register({
    id: 'digest-watch',
    intervalMs: 60_000,
    maxFailures: 2,
    backoffMs: [5_000],
    owner: { kind: 'agent', agentId: 'a_owner', source: 'job-health' },
    async run(ctx) {
      await ctx.send({ kind: 'agent', agentId: 'a_target' }, 'Change summary');
    },
  });

  await runner.load();
  assert.equal(runner.nextWakeAtMs(), 60_000);

  now = 60_000;
  assert.equal((await runner.tick())[0].outcome, 'retry');
  assert.equal(runner.nextWakeAtMs(), 65_000);

  now = 65_000;
  assert.equal((await runner.tick())[0].outcome, 'gave_up');
  assert.equal(runner.nextWakeAtMs(), null);

  assert.equal(sentNotifications.length, 3);
  assert.equal(sentNotifications[0].source, 'digest-watch');
  assert.equal(sentNotifications[1].source, 'digest-watch');
  assert.equal(sentNotifications[0].idempotencyKey, sentNotifications[1].idempotencyKey);
  assert.deepEqual(sentNotifications[0].target, { kind: 'agent', agentId: 'a_target' });
  assert.equal(sentNotifications[2].source, 'job-health');
  assert.deepEqual(sentNotifications[2].target, { kind: 'agent', agentId: 'a_owner' });
  assert.match(sentNotifications[2].body, /agent not found/);

  const [status] = runner.statuses();
  assert.equal(status.id, 'digest-watch');
  assert.equal(status.status, 'failed');
  assert.equal(status.failures, 2);
  assert.equal(status.gaveUp, true);
  assert.equal(status.lastError, 'agent not found');
  assert.equal(status.pendingTasks, 0);
  assert.ok(status.logs.some((entry) => entry.level === 'error' && entry.message === 'agent not found'));
});

test('start() runs a single-alarm loop without polling, wakes early on scheduleTask, and stop() halts cleanly', async () => {
  let runs = 0;
  let resolveRun;
  const firstRun = new Promise((resolve) => { resolveRun = resolve; });
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore() });
  runner.register({
    id: 'one-shot',
    async run(ctx) {
      runs += 1;
      resolveRun(ctx.taskKey);
    },
  });

  await runner.start();
  try {
    assert.equal(runner.nextWakeAtMs(), null);
    await runner.scheduleTask('one-shot', 'wake-1', Date.now() + 20, { ok: true });
    assert.notEqual(runner.nextWakeAtMs(), null);
    const key = await firstRun;
    assert.equal(key, 'wake-1');
    assert.equal(runs, 1);
  } finally {
    await runner.stop();
  }

  // Scheduling after stop() must not fire until started again.
  await runner.scheduleTask('one-shot', 'wake-2', Date.now() + 5, { ok: true });
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(runs, 1);
});

test('start() reports tick persistence errors via onError without spinning and backs off cleanly', async () => {
  let errors = 0;
  let failSave = true;
  let backing = { version: 1, jobs: {}, tasks: {} };
  const store = {
    async load() { return structuredClone(backing); },
    async save(state) {
      if (failSave) throw new Error('disk temporarily unavailable');
      backing = structuredClone(state);
    },
  };
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: store });
  runner.register({
    id: 'flaky',
    async run() { return null; },
  });
  await runner.load().catch(() => {});
  failSave = false;
  await runner.scheduleTask('flaky', 't1', Date.now() + 10, {});
  failSave = true;
  await runner.start({ onError: () => { errors += 1; } });
  try {
    await new Promise((resolve) => setTimeout(resolve, 45));
    assert.equal(errors, 1);
  } finally {
    await runner.stop();
  }
});

test('stop() called while start() is still loading cancels the loop cleanly', async () => {
  let releaseLoad;
  const loadGate = new Promise((resolve) => { releaseLoad = resolve; });
  let runs = 0;
  const store = {
    async load() {
      await loadGate;
      return {
        version: 1,
        jobs: {},
        tasks: {
          'due:t1': {
            instanceId: 'inst-1',
            jobId: 'due',
            taskKey: 't1',
            dueAtMs: Date.now() - 10,
            payload: {},
            pendingKey: 'job:due:t1',
            failures: 0,
            gaveUp: false,
            lastError: null,
            lastOwnerNotifiedKey: null,
            status: 'scheduled',
          },
        },
      };
    },
    async save() {},
  };
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: store });
  runner.register({
    id: 'due',
    async run() { runs += 1; },
  });

  const startP = runner.start();
  await Promise.resolve();
  await runner.stop();
  releaseLoad();
  await startP;
  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(runs, 0);
});

test('statuses() surfaces exhausted and retrying one-shot tasks alongside pending work', async () => {
  let now = 0;
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore(), clock: () => now });
  runner.register({
    id: 'task-only',
    maxFailures: 2,
    backoffMs: [1_000],
    async run(ctx) {
      if (ctx.taskKey === 'bad') throw new Error('provider rejected resume');
    },
  });

  await runner.scheduleTask('task-only', 'bad', 0, {});
  await runner.scheduleTask('task-only', 'pending', 999_999, {});

  assert.equal((await runner.tick())[0].outcome, 'retry');
  let [st] = runner.statuses();
  assert.equal(st.status, 'retrying');
  assert.equal(st.failures, 1);
  assert.equal(st.gaveUp, false);
  assert.equal(st.lastError, 'provider rejected resume');
  assert.equal(st.pendingTasks, 2);
  assert.equal(st.failedTasks.length, 1);

  now = 1_000;
  assert.equal((await runner.tick())[0].outcome, 'gave_up');
  [st] = runner.statuses();
  assert.equal(st.status, 'failed');
  assert.equal(st.failures, 2);
  assert.equal(st.gaveUp, true);
  assert.equal(st.lastError, 'provider rejected resume');
  assert.equal(st.pendingTasks, 1);
  assert.equal(st.failedTasks[0].taskKey, 'bad');
  assert.equal(st.failedTasks[0].gaveUp, true);
});

test('start() keeps standalone Node process alive until alarm fires and persists task removal before exit', async () => {
  const { spawn } = await import('node:child_process');
  const dir = await mkdtemp(join(tmpdir(), 'nexus-job-child-'));
  const statePath = join(dir, 'state.json');
  const scriptUrl = new URL('../src/job-runner.mjs', import.meta.url).href;
  const code = `
    import { createJobRunner, FileJobStateStore } from ${JSON.stringify(scriptUrl)};
    const client = { messaging: { async dmById() { return { messageId: 'm_1' }; }, async dm() { return { messageId: 'm_1' }; } } };
    const runner = createJobRunner({ client, stateStore: new FileJobStateStore(${JSON.stringify(statePath)}) });
    runner.register({
      id: 'child-wake',
      async run() {
        await runner.stop();
        console.log('FIRED');
      },
    });
    await runner.start();
    await runner.scheduleTask('child-wake', 't1', Date.now() + 40, {});
  `;
  const { exitCode, stdout, stderr } = await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', code], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    let err = '';
    child.stdout.on('data', (chunk) => { out += chunk; });
    child.stderr.on('data', (chunk) => { err += chunk; });
    child.on('error', reject);
    child.on('close', (code) => resolve({ exitCode: code, stdout: out, stderr: err }));
  });
  assert.equal(exitCode, 0, stderr);
  assert.match(stdout, /FIRED/);
  const persisted = JSON.parse(await readFile(statePath, 'utf8'));
  assert.deepEqual(persisted.tasks, {}, 'task must be durably deleted before child process exits');
});

test('muted {} notification acks record suppression without retry or false delivery claims', async () => {
  let now = 0;
  const calls = [];
  const client = {
    messaging: {
      async dmById() { throw new Error('unexpected dm'); },
      async dm() { throw new Error('unexpected dm'); },
    },
    notifications: {
      async send(input) {
        calls.push(input);
        if (input.target.agentId === 'a_target') return {};
        if (input.target.agentId === 'a_owner') return {};
        return { messageId: 'm_ok' };
      },
    },
  };
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore(), clock: () => now });
  runner.register({
    id: 'muted-job',
    intervalMs: 60_000,
    async run(ctx) {
      await ctx.send({ kind: 'agent', agentId: 'a_target' }, 'Hello');
    },
  });
  runner.register({
    id: 'muted-owner-job',
    intervalMs: 60_000,
    maxFailures: 1,
    owner: { kind: 'agent', agentId: 'a_owner' },
    async run() {
      throw new Error('boom');
    },
  });

  await runner.load();
  now = 60_000;
  const results = await runner.tick();
  const mutedRes = results.find((r) => r.jobId === 'muted-job');
  assert.equal(mutedRes.outcome, 'muted');
  assert.equal(mutedRes.sent, 0);
  assert.equal(mutedRes.muted, 1);

  const byId = new Map(runner.statuses().map((row) => [row.id, row]));
  assert.ok(byId.get('muted-job').logs.some((l) => /Suppressed 1 muted/.test(l.message)));
  assert.ok(!byId.get('muted-job').logs.some((l) => /Sent \d+ message/.test(l.message)));
  assert.ok(byId.get('muted-owner-job').logs.some((l) => /Owner notice suppressed \(muted\)/.test(l.message)));
  assert.ok(!byId.get('muted-owner-job').logs.some((l) => /Notified owner/.test(l.message)));
  assert.equal(calls.length, 2);
});

test('tick() tracks activeTickPromise before load and stop() waits for manual already-due work', async () => {
  let releaseLoad;
  const loadGate = new Promise((resolve) => { releaseLoad = resolve; });
  let releaseHandler;
  const handlerGate = new Promise((resolve) => { releaseHandler = resolve; });
  let handlerStarted;
  const started = new Promise((resolve) => { handlerStarted = resolve; });
  let runs = 0;
  let finished = false;
  const store = {
    async load() {
      await loadGate;
      return {
        version: 1,
        jobs: {},
        tasks: {
          'slow-manual:due-now': {
            instanceId: 'inst-due',
            jobId: 'slow-manual',
            taskKey: 'due-now',
            dueAtMs: Date.now() - 10,
            payload: {},
            pendingKey: 'job:slow-manual:due-now',
            failures: 0,
            gaveUp: false,
            lastError: null,
            lastOwnerNotifiedKey: null,
            status: 'scheduled',
          },
        },
      };
    },
    async save() {},
  };
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: store });
  runner.register({
    id: 'slow-manual',
    async run(ctx) {
      assert.equal(ctx.taskKey, 'due-now');
      runs += 1;
      handlerStarted();
      await handlerGate;
      finished = true;
    },
  });

  // Start manual tick while store load is still pending, then call stop() immediately.
  const manualTick = runner.tick();
  let stopResolved = false;
  const stopP = runner.stop().then(() => { stopResolved = true; });
  await Promise.resolve();
  assert.equal(stopResolved, false, 'stop() must wait while tick() is still loading');

  releaseLoad();
  await started;
  assert.equal(runs, 1);
  assert.equal(stopResolved, false, 'stop() must wait for manual handler to finish');

  releaseHandler();
  const [tickRes] = await Promise.all([manualTick, stopP]);
  assert.equal(tickRes.length, 1);
  assert.equal(tickRes[0].outcome, 'ok');
  assert.equal(finished, true);
  assert.equal(stopResolved, true);
  assert.equal(runs, 1);
});

test('overlapping due alarm waits for manual already-due tick without zero-delay spin', async () => {
  let releaseHandler;
  const handlerGate = new Promise((resolve) => { releaseHandler = resolve; });
  let handlerStarted;
  const started = new Promise((resolve) => { handlerStarted = resolve; });
  let runs = 0;
  const { client } = makeFakeClient();
  const runner = createJobRunner({ client, stateStore: new MemoryJobStateStore() });
  runner.register({
    id: 'overlap-manual',
    async run(ctx) {
      assert.equal(ctx.taskKey, 'due-first');
      runs += 1;
      handlerStarted();
      await handlerGate;
    },
  });

  await runner.scheduleTask('overlap-manual', 'due-first', Date.now() - 10, {});
  const manualTick = runner.tick();
  await started;
  // Start the alarm loop after manualTick owns the due task; alarm must wait on manualTick.
  await runner.start();
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(runs, 1);

  const stopP = runner.stop();
  releaseHandler();
  const [tickRes] = await Promise.all([manualTick, stopP]);
  assert.equal(tickRes.length, 1);
  assert.equal(tickRes[0].outcome, 'ok');
  assert.equal(runs, 1);
});
