import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { ScheduledJob, permits, permitsJob } from '../dist/objects.mjs';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

function makeBinding(handler) {
  const controller = new AbortController();
  const seen = [];
  const binding = {
    nodeId: 'node-local',
    generation: 'boot-jobs',
    daemonBootId: 'boot-jobs',
    capabilities: new Set(),
    signal: controller.signal,
    current: () => !controller.signal.aborted,
    transport: {
      async write(bytes, options) {
        const call = JSON.parse(decoder.decode(bytes));
        seen.push({ call, operator: options?.operator });
        const reply = await handler(call, options);
        return encoder.encode(JSON.stringify(reply));
      },
    },
  };
  return { binding, seen, abort: () => controller.abort() };
}

function sampleJob(overrides = {}) {
  return {
    id: 'job_hourly_1',
    name: 'Hourly check',
    kind: 'reminder',
    target: 'coordinator',
    delivery: 'wake',
    message: 'Check queue health',
    scheduleKind: 'interval',
    intervalSecs: 3600,
    clockHour: null,
    clockMinute: null,
    weekdays: [],
    runAtMs: null,
    timeZone: 'UTC',
    misfirePolicy: 'skip',
    ownerActorId: 'h_owner_1',
    allowedActors: ['a_helper'],
    enabled: true,
    nextRunAtMs: 1_797_003_600_000,
    lastRunAtMs: 1_797_000_000_000,
    lastStatus: 'ok',
    lastError: null,
    createdAtMs: 1_796_000_000_000,
    updatedAtMs: 1_797_000_000_000,
    ...overrides,
  };
}

describe('ScheduledJob SDK object', () => {
  it('lists, gets, and reads runs, agent sources, and recent messages with strict identity verification', async () => {
    const { binding, seen } = makeBinding((call) => {
      if (call.method === 'jobs.list') {
        return {
          jobs: [
            sampleJob({ timeZone: 'Asia/Singapore' }),
            sampleJob({
              id: 'job_script_2',
              name: 'Disk audit',
              kind: 'script',
              target: '',
              message: '',
              timeZone: '',
              program: '/usr/local/bin/disk-audit.sh',
              args: ['--quiet'],
              cwd: '/tmp',
              timeoutSecs: 120,
              notifyWhen: 'never',
              approvalState: 'approved',
            }),
          ],
        };
      }
      if (call.method === 'jobs.get') {
        return { job: sampleJob({ id: call.params.id }) };
      }
      if (call.method === 'jobs.runs') {
        return {
          runs: [
            {
              id: 'jr_1',
              jobId: call.params.id,
              scheduledForMs: 1_797_000_000_000,
              startedAtMs: 1_797_000_000_010,
              finishedAtMs: 1_797_000_000_250,
              status: 'ok',
              messageId: 'm_1',
              error: null,
              exitCode: 0,
              timedOut: false,
              durationMs: 240,
            },
          ],
        };
      }
      if (call.method === 'jobs.for_agent') {
        return {
          agentId: call.params.agentId,
          items: [
            {
              source: 'job_hourly_1',
              kind: 'nexus_job',
              fromOutside: false,
              title: 'Hourly check',
              summary: 'Check queue health',
              schedule: { kind: 'interval', intervalSecs: 3600 },
              nextRunAt: 1_797_003_600_000,
              paused: false,
              provenSender: true,
              enabled: true,
              mutedBy: null,
              mutedAt: null,
              lastDeliveredAt: 1_797_000_000_000,
              deliveredToday: 3,
              failure: null,
              otherReceivers: [],
              lastSeenAt: 1_797_000_000_000,
            },
          ],
        };
      }
      if (call.method === 'jobs.recent_messages') {
        return {
          source: call.params.source,
          agentId: call.params.agentId,
          messages: [
            { id: 'm_1', at: 1_797_000_000_000, text: 'Check queue health', status: 'delivered' },
          ],
        };
      }
      throw new Error(`unexpected ${call.method}`);
    });

    const list = await ScheduledJob.list(binding);
    assert.equal(list.state, 'done');
    assert.equal(list.value.length, 2);
    assert.equal(list.value[0].timeZone, 'Asia/Singapore');
    assert.equal(list.value[1].target, '');
    assert.equal(list.value[1].timeZone, 'UTC');
    assert.equal(list.value[1].notifyWhen, 'never');

    const job = new ScheduledJob(binding, list.value[0]);
    const got = await job.get();
    assert.equal(got.state, 'done');
    assert.equal(got.value.id, 'job_hourly_1');

    const runs = await job.runs(10);
    assert.equal(runs.state, 'done');
    assert.equal(runs.value[0].id, 'jr_1');
    assert.equal(runs.value[0].durationMs, 240);

    const forAgent = await ScheduledJob.forAgent(binding, 'a_coord');
    assert.equal(forAgent.state, 'done');
    assert.equal(forAgent.value.items[0].deliveredToday, 3);

    const recent = await ScheduledJob.recentMessages(binding, 'job_hourly_1', 'a_coord', 5);
    assert.equal(recent.state, 'done');
    assert.equal(recent.value.messages[0].id, 'm_1');

    assert.ok(seen.every(entry => entry.operator === true));
  });

  it('returns unknown when daemon replies with mismatched job, agent, or mute confirmation', async () => {
    const { binding } = makeBinding((call) => {
      if (call.method === 'jobs.get') return { job: sampleJob({ id: 'job_other' }) };
      if (call.method === 'jobs.runs') {
        return {
          runs: [
            {
              id: 'jr_wrong',
              jobId: 'job_other',
              scheduledForMs: 1,
              startedAtMs: 2,
              finishedAtMs: 3,
              status: 'ok',
              messageId: null,
              error: null,
            },
          ],
        };
      }
      if (call.method === 'jobs.for_agent') return { agentId: 'a_wrong', items: [] };
      if (call.method === 'jobs.recent_messages') return { source: 'other', agentId: 'a_coord', messages: [] };
      if (call.method === 'live.command') {
        const inner = call.params.method;
        if (inner === 'jobs.pause') {
          return { ok: true, status: 'done', callId: call.params.callId, result: { job: sampleJob({ enabled: true }) } };
        }
        if (inner === 'jobs.set_muted') {
          return {
            ok: true,
            status: 'done',
            callId: call.params.callId,
            result: { source: 'job_hourly_1', agentId: 'a_coord', enabled: true, mutedBy: null, mutedAt: null },
          };
        }
      }
      return {};
    });

    const job = new ScheduledJob(binding, { id: 'job_hourly_1' });
    assert.equal((await job.get()).state, 'unknown');
    assert.equal((await job.runs()).state, 'unknown');
    assert.equal((await ScheduledJob.forAgent(binding, 'a_coord')).state, 'unknown');
    assert.equal((await ScheduledJob.recentMessages(binding, 'job_hourly_1', 'a_coord')).state, 'unknown');
    assert.equal((await job.pause('c-pause')).state, 'unknown');
    assert.equal((await ScheduledJob.setMuted(binding, 'job_hourly_1', 'a_coord', false, 'c-mute')).state, 'unknown');
  });

  it('sends signed live.command mutations for create, update, pause, resume, runNow, delete, and setMuted', async () => {
    const { binding, seen } = makeBinding((call) => {
      assert.equal(call.method, 'live.command');
      const inner = call.params.method;
      const p = call.params.params;
      if (inner === 'jobs.create') {
        return { ok: true, status: 'done', callId: call.params.callId, result: { job: sampleJob({ name: p.name, target: p.target ?? '' }) } };
      }
      if (inner === 'jobs.update') {
        return {
          ok: true,
          status: 'done',
          callId: call.params.callId,
          result: {
            job: sampleJob({
              id: p.id,
              name: p.name ?? 'Hourly check',
              message: 'message' in p ? p.message : 'Check queue health',
              enabled: 'enabled' in p ? p.enabled : true,
            }),
          },
        };
      }
      if (inner === 'jobs.pause') {
        return { ok: true, status: 'done', callId: call.params.callId, result: { job: sampleJob({ id: p.id, enabled: false }) } };
      }
      if (inner === 'jobs.resume') {
        return { ok: true, status: 'done', callId: call.params.callId, result: { job: sampleJob({ id: p.id, enabled: true }) } };
      }
      if (inner === 'jobs.runNow') {
        return { ok: true, status: 'done', callId: call.params.callId, result: { id: p.id, status: 'ok' } };
      }
      if (inner === 'jobs.delete') {
        return { ok: true, status: 'done', callId: call.params.callId, result: { deleted: true, id: p.id } };
      }
      if (inner === 'jobs.set_muted') {
        return {
          ok: true,
          status: 'done',
          callId: call.params.callId,
          result: { source: p.source, agentId: p.agentId, enabled: p.enabled, mutedBy: 'operator', mutedAt: 1_797_000_000_000 },
        };
      }
      throw new Error(`unexpected ${inner}`);
    });

    const created = await ScheduledJob.create(
      binding,
      { name: 'Disk audit', kind: 'script', program: '/usr/local/bin/disk-audit.sh', target: '', message: '', notifyWhen: 'never' },
      'call-create',
    );
    assert.equal(created.state, 'done');
    assert.equal(created.value.name, 'Disk audit');
    // Blank optional strings are omitted so object.mjs input checks accept notifyWhen='never' script jobs.
    assert.equal('target' in seen[0].call.params.params, false);
    assert.equal('message' in seen[0].call.params.params, false);

    const job = new ScheduledJob(binding, created.value);
    assert.equal((await job.update({ name: 'Renamed check' }, 'call-update')).state, 'done');
    // Clearing a script message explicitly preserves message: '' on the wire and verifies enabled.
    const cleared = await job.update({ message: '', enabled: false }, 'call-clear-msg');
    assert.equal(cleared.state, 'done');
    assert.equal(cleared.value.message, '');
    assert.equal(cleared.value.enabled, false);
    assert.equal(seen[2].call.params.params.message, '');
    assert.equal(seen[2].call.params.params.enabled, false);
    assert.equal((await job.pause('call-pause')).value.enabled, false);
    assert.equal((await job.resume('call-resume')).value.enabled, true);
    assert.equal((await job.runNow('call-run')).value.status, 'ok');
    assert.equal((await job.delete('call-del')).value.deleted, true);

    const muted = await ScheduledJob.setMuted(binding, 'job_hourly_1', 'a_coord', false, 'call-mute');
    assert.equal(muted.state, 'done');
    assert.equal(muted.value.enabled, false);
    assert.ok(seen.every(entry => entry.operator === false));
  });

  it('enforces strict bound-scope permitsJob allowlist for reads and live.command mutations', () => {
    const emptyScope = { capabilities: [], lookup: () => undefined };
    const boundScope = {
      capabilities: [],
      lookup(kind, id) {
        if (kind === 'ScheduledJob' && id === 'job_1') return { id: 'job_1' };
        if (kind === 'Agent' && id === 'a_1') return { agentId: 'a_1' };
        if (kind === 'JobSource' && id === 'a_1\0job_1') return { agentId: 'a_1', source: 'job_1' };
        return undefined;
      },
    };
    assert.equal(permits({ mode: 'query', method: 'jobs.list', params: {} }, emptyScope), true);
    assert.equal(permits({ mode: 'query', method: 'jobs.get', params: { id: 'job_1' } }, emptyScope), true);
    assert.equal(permits({ mode: 'query', method: 'jobs.runs', params: { id: 'job_1', limit: 25 } }, emptyScope), true);
    assert.equal(permitsJob({ mode: 'query', method: 'jobs.runs', params: { id: 'job_1', limit: 501 } }, boundScope), false);
    assert.equal(permitsJob({ mode: 'query', method: 'jobs.recent_messages', params: { source: 'job_1', agentId: 'a_1', limit: 21 } }, boundScope), false);

    // Unbound mutations are strictly refused.
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c1', method: 'jobs.pause', params: { id: 'job_1' } },
    }, emptyScope), false);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c1b', method: 'jobs.pause', params: { id: 'job_1' } },
    }, boundScope), true);
    assert.equal(permitsJob({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2', method: 'jobs.update', params: { id: 'job_1' } },
    }, boundScope), false);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2b', method: 'jobs.update', params: { id: 'job_1', enabled: false } },
    }, boundScope), true);

    // Executable fields (program, args, cwd) are rejected from renderer permits even for a bound ScheduledJob.
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2-prog', method: 'jobs.update', params: { id: 'job_1', program: '/bin/sh' } },
    }, boundScope), false);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2-args', method: 'jobs.update', params: { id: 'job_1', args: ['-c', 'id'] } },
    }, boundScope), false);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2-cwd', method: 'jobs.update', params: { id: 'job_1', cwd: '/tmp' } },
    }, boundScope), false);

    // Padded job IDs are rejected before signing even when the trimmed ID exists in scope.
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2-pad-upd', method: 'jobs.update', params: { id: ' job_1 ', enabled: false } },
    }, boundScope), false);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2-pad-pause', method: 'jobs.pause', params: { id: 'job_1 ' } },
    }, boundScope), false);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2-pad-mute', method: 'jobs.set_muted', params: { source: ' job_1', agentId: 'a_1', enabled: false } },
    }, boundScope), false);

    // jobs.create stays disabled until one-use main confirmation exists.
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c3', method: 'jobs.create', params: { name: 'Ok' } },
    }, boundScope), false);

    // jobs.set_muted requires BOTH bound Agent and exact bound (agentId, source) JobSource pair.
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c4', method: 'jobs.set_muted', params: { source: 'job_1', agentId: 'a_1', enabled: false } },
    }, boundScope), true);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c4b', method: 'jobs.set_muted', params: { source: 'job_other', agentId: 'a_1', enabled: false } },
    }, boundScope), false);
    assert.equal(permitsJob({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c4c', method: 'jobs.set_muted', params: { source: 'job_1', agentId: 'a_1', enabled: 'yes' } },
    }, boundScope), false);
  });

  it('rejects id overrides on update before transport and verifies confirmed enabled state on update', async () => {
    const { binding, seen } = makeBinding((call) => {
      if (call.method === 'live.command' && call.params.method === 'jobs.update') {
        return {
          ok: true,
          status: 'done',
          callId: call.params.callId,
          result: { job: sampleJob({ id: call.params.params.id, enabled: true }) },
        };
      }
      throw new Error(`unexpected ${call.method}`);
    });

    const jobA = new ScheduledJob(binding, { id: 'job_a' });
    assert.throws(
      () => jobA.update({ id: 'job_b', enabled: false }, 'call-override'),
      /Cannot override scheduled job id/,
    );
    assert.equal(seen.length, 0);

    // Updating enabled: false returns unknown if the daemon replies with enabled: true.
    const mismatch = await jobA.update({ enabled: false }, 'call-enabled-mismatch');
    assert.equal(mismatch.state, 'unknown');
    assert.equal(seen.length, 1);
    assert.equal(seen[0].call.params.params.id, 'job_a');
  });

  it('pages 0.3.10 notification.feed (kind="notification") with tie-safe cursors and fails closed when incomplete or stalled', async () => {
    const NOW = 1_797_100_000_000;
    const DAY = 86_400_000;
    const makeItem = (id, when, extra = {}) => ({
      id,
      kind: 'notification',
      source: 'mail-watch',
      summary: `Summary ${id}`,
      body: `Body ${id}`,
      when,
      deliveryState: 'delivered',
      messageId: `m_${id}`,
      agentId: 'a_coord',
      agentName: 'coord',
      threadId: null,
      seen: false,
      ...extra,
    });

    const pages = [
      {
        items: [makeItem('n_3', NOW - 1000), makeItem('n_2', NOW - 2000)],
        nextBefore: NOW - 2000,
        nextBeforeId: 'n_2',
        hasMore: true,
        incomplete: false,
      },
      {
        items: [
          makeItem('n_1', NOW - 2000),
          makeItem('n_old', NOW - DAY - 5000),
        ],
        nextBefore: NOW - DAY - 5000,
        nextBeforeId: 'n_old',
        hasMore: true,
        incomplete: false,
      },
    ];
    let idx = 0;
    const { binding, seen } = makeBinding((call) => {
      assert.equal(call.method, 'notification.feed');
      assert.equal(call.params.kind, 'notification');
      return pages[idx++];
    });

    const res = await ScheduledJob.recentNotifications(binding, { nowMs: NOW, pageSize: 2 });
    assert.equal(res.state, 'done');
    assert.deepEqual(res.value.map(i => i.id), ['n_3', 'n_2', 'n_1']);
    assert.deepEqual(seen[0].call.params, { kind: 'notification', limit: 2 });
    assert.deepEqual(seen[1].call.params, {
      kind: 'notification',
      limit: 2,
      before: NOW - 2000,
      beforeId: 'n_2',
    });

    // Incomplete cap fails closed with unknown.
    const incomplete = makeBinding(() => ({
      items: [makeItem('n_1', NOW - 1000)],
      nextBefore: NOW - 1000,
      nextBeforeId: 'n_1',
      hasMore: true,
      incomplete: true,
    }));
    assert.equal((await ScheduledJob.recentNotifications(incomplete.binding, { nowMs: NOW })).state, 'unknown');

    // Empty nonterminal page (hasMore=true, incomplete=false, items=[]) fails closed with unknown.
    const emptyNonterminal = makeBinding(() => ({
      items: [],
      nextBefore: NOW - 1000,
      nextBeforeId: 'n_1',
      hasMore: true,
      incomplete: false,
    }));
    assert.equal((await ScheduledJob.notificationFeed(emptyNonterminal.binding)).state, 'unknown');
    assert.equal((await ScheduledJob.recentNotifications(emptyNonterminal.binding, { nowMs: NOW })).state, 'unknown');

    // Missing or mismatched cursor parts on non-incomplete hasMore page fail closed without dispatching timestamp-only paging.
    const missingCursorId = makeBinding(() => ({
      items: [makeItem('n_2', NOW - 1000)],
      nextBefore: NOW - 1000,
      nextBeforeId: null,
      hasMore: true,
      incomplete: false,
    }));
    assert.equal((await ScheduledJob.recentNotifications(missingCursorId.binding, { nowMs: NOW })).state, 'unknown');
    assert.equal(missingCursorId.seen.length, 1);

    const wrongCursorId = makeBinding(() => ({
      items: [makeItem('n_2', NOW - 1000)],
      nextBefore: NOW - 1000,
      nextBeforeId: 'n_other',
      hasMore: true,
      incomplete: false,
    }));
    assert.equal((await ScheduledJob.notificationFeed(wrongCursorId.binding)).state, 'unknown');

    // Non-descending page order and rows not strictly below prior cursor fail closed with unknown.
    const unsorted = makeBinding(() => ({
      items: [makeItem('n_1', NOW - 2000), makeItem('n_2', NOW - 1000)],
      nextBefore: null,
      nextBeforeId: null,
      hasMore: false,
      incomplete: false,
    }));
    assert.equal((await ScheduledJob.notificationFeed(unsorted.binding)).state, 'unknown');

    const badTieOrder = makeBinding(() => ({
      items: [makeItem('n_1', NOW - 1000), makeItem('n_2', NOW - 1000)],
      nextBefore: null,
      nextBeforeId: null,
      hasMore: false,
      incomplete: false,
    }));
    assert.equal((await ScheduledJob.notificationFeed(badTieOrder.binding)).state, 'unknown');

    let badPageIdx = 0;
    const aboveCursor = makeBinding(() => {
      if (badPageIdx++ === 0) {
        return {
          items: [makeItem('n_2', NOW - 1000)],
          nextBefore: NOW - 1000,
          nextBeforeId: 'n_2',
          hasMore: true,
          incomplete: false,
        };
      }
      return {
        items: [makeItem('n_2', NOW - 1000)],
        nextBefore: null,
        nextBeforeId: null,
        hasMore: false,
        incomplete: false,
      };
    });
    assert.equal((await ScheduledJob.recentNotifications(aboveCursor.binding, { nowMs: NOW })).state, 'unknown');

    // Source filter is snapshotted once before paging and enforced on every decoded item.
    const wrongSource = makeBinding(() => ({
      items: [makeItem('n_b', NOW - 1000, { source: 'source-b' })],
      nextBefore: null,
      nextBeforeId: null,
      hasMore: false,
      incomplete: false,
    }));
    assert.equal(
      (await ScheduledJob.notificationFeed(wrongSource.binding, { source: 'source-a' })).state,
      'unknown',
    );

    let mutIdx = 0;
    const mutableOpts = { nowMs: NOW, source: 'source-a', pageSize: 1 };
    const snapSource = makeBinding((call) => {
      assert.equal(call.params.source, 'source-a');
      if (mutIdx++ === 0) {
        return {
          items: [makeItem('n_2', NOW - 1000, { source: 'source-a' })],
          nextBefore: NOW - 1000,
          nextBeforeId: 'n_2',
          hasMore: true,
          incomplete: false,
        };
      }
      return {
        items: [makeItem('n_1', NOW - 2000, { source: 'source-a' })],
        nextBefore: null,
        nextBeforeId: null,
        hasMore: false,
        incomplete: false,
      };
    });
    const pendingSnap = ScheduledJob.recentNotifications(snapSource.binding, mutableOpts);
    mutableOpts.source = 'source-b';
    const snapRes = await pendingSnap;
    assert.equal(snapRes.state, 'done');
    assert.deepEqual(snapRes.value.map(i => i.source), ['source-a', 'source-a']);
    assert.deepEqual(snapSource.seen.map(s => s.call.params.source), ['source-a', 'source-a']);

    // Non-notification item kind is rejected as invalid payload (unknown).
    const wrongKind = makeBinding(() => ({
      items: [makeItem('df:1:a', NOW - 1000, { kind: 'delivery_failure' })],
      nextBefore: null,
      nextBeforeId: null,
      hasMore: false,
      incomplete: false,
    }));
    assert.equal((await ScheduledJob.notificationFeed(wrongKind.binding)).state, 'unknown');

    // 0.3.9 daemon refusal passes through cleanly.
    const refused = makeBinding(() => {
      throw Object.assign(new Error('unknown method notification.feed'), { state: 'refused' });
    });
    assert.equal((await ScheduledJob.recentNotifications(refused.binding, { nowMs: NOW })).state, 'refused');

    // permitsJob allows kind='notification' with valid paging/source filters and blocks delivery_failure or invalid params.
    const emptyScope = { capabilities: [], lookup: () => undefined };
    assert.equal(permits({ mode: 'query', method: 'notification.feed', params: { kind: 'notification' } }, emptyScope), true);
    assert.equal(permits({
      mode: 'query',
      method: 'notification.feed',
      params: { kind: 'notification', limit: 200, before: NOW, beforeId: 'n_2', source: 'mail-watch' },
    }, emptyScope), true);
    assert.equal(permits({ mode: 'query', method: 'notification.feed', params: { kind: 'delivery_failure' } }, emptyScope), false);
    assert.equal(permits({ mode: 'query', method: 'notification.feed', params: {} }, emptyScope), false);
    assert.equal(permits({ mode: 'query', method: 'notification.feed', params: { kind: 'notification', beforeId: 'n_2' } }, emptyScope), false);
    assert.equal(permits({ mode: 'query', method: 'notification.feed', params: { kind: 'notification', limit: 201 } }, emptyScope), false);
  });
});
