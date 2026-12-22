// @vitest-environment node
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { BlockingOutboundGate, OutOfProcessBlockingHookRunner, BLOCKING_OUTBOUND_HOOK_PROTOCOL, type BlockingHookRequest } from './blockingOutboundGate';
import { HotCacheStore, HotCacheConsumerRunner } from '../recording/hotCacheSqlite';
import { InMemoryHookVerdictRepo } from '../store/repos/hookVerdicts';
import { InMemoryHotCacheCursorRepo, type HotCacheCursor } from '../store/repos/hotCacheCursors';

const roots: string[] = [];
afterEach(() => { roots.splice(0).forEach(p => rmSync(p, { recursive: true, force: true })); });
const root = () => { const p = mkdtempSync(join(tmpdir(), 'nexus-s3-recovery-')); roots.push(p); return p; };
const envelope = (id: string, agent = 'agent-a') => ({ protocol: 'nexus.agent-hook/v1', invocationId: id, binding: { agentId: agent, sessionId: 'session' }, document: { text: 'raw' } });
function append(store: HotCacheStore, id: string, agent = 'agent-a') {
  return store.append({ laneKey: JSON.stringify([agent, 'session']), eventKind: 'text', invocationId: id, payload: envelope(id, agent) });
}
const allow = { id: 'policy', timeoutMs: 1000, acl: { agents: '*', eventKinds: '*' } as const, handler: { evaluate: vi.fn(async () => ({ verdict: 'allow' })) } };

it('retains audit ownership while sibling lanes and nonblocking consumers proceed', async () => {
  const store = new HotCacheStore({ rootDir: root() });
  const repo = new InMemoryHookVerdictRepo();
  let failing = true;
  const record = vi.spyOn(repo, 'recordVerdict').mockImplementation(async row => {
    if (row.invocationId === 'first' && failing) throw new Error('disk unavailable');
    return InMemoryHookVerdictRepo.prototype.recordVerdict.call(repo, row);
  });
  const delivered: string[] = [];
  const raw: number[] = [];
  const consumer = new HotCacheConsumerRunner({ store, spec: { id: 'raw', blocking: false }, flushIntervalMs: 0, onBatch: async ({rows}) => { raw.push(...rows.map(r => r.seq)); } });
  const gate = new BlockingOutboundGate({ store, hooks: [allow], verdictStore: repo, onDeliver: e => { delivered.push(e.invocationId); } });
  try {
    await consumer.start(); await gate.start();
    append(store, 'first'); append(store, 'peer', 'agent-b');
    await consumer.drain();
    await vi.waitFor(() => expect(delivered).toEqual(['peer']));
    expect(raw).toEqual([1, 2]);
    expect(store.consumerHealth('outbound-blocking-gate')?.lastSeq).toBe(0);
    expect(gate.status().pendingVerdictWrites).toBe(1);
    failing = false;
    await gate.drain();
    expect(delivered).toEqual(['peer', 'first']);
    expect((await repo.listRecent()).map(r => r.invocationId).sort()).toEqual(['first', 'peer']);
    expect(record.mock.calls.length).toBeGreaterThanOrEqual(3);
  } finally { failing = false; await gate.close(); await consumer.stop(); await store.close(); }
});

it.each(['deliver', 'blocked'] as const)('retries failed %s handling without losing the row or rerunning its audited hook', async kind => {
  const store = new HotCacheStore({ rootDir: root() });
  const repo = new InMemoryHookVerdictRepo();
  let fail = true;
  const handle = vi.fn(async () => { if (fail) throw new Error('subscriber unavailable'); });
  const evaluate = vi.fn(async () => ({ verdict: kind === 'blocked' ? 'block' : 'allow' }));
  const gate = new BlockingOutboundGate({ store, hooks: [{...allow, handler: {evaluate}}], verdictStore: repo,
    onDeliver: kind === 'deliver' ? handle : () => { throw new Error('must not deliver blocked event'); }, onBlocked: handle });
  try {
    await gate.start(); append(store, 'retry');
    await vi.waitFor(() => expect(handle).toHaveBeenCalledOnce());
    expect(gate.status().pendingEvents).toBe(1);
    expect(store.consumerHealth('outbound-blocking-gate')?.lastSeq).toBe(0);
    fail = false; await gate.drain();
    expect(handle).toHaveBeenCalledTimes(2);
    expect(evaluate).toHaveBeenCalledOnce();
    expect(await repo.listRecent()).toHaveLength(1);
    expect(store.consumerHealth('outbound-blocking-gate')?.lastSeq).toBe(1);
  } finally { fail = false; await gate.close(); await store.close(); }
});

it('closes with failed audit unacknowledged and replays it after restart', async () => {
  const path = root();
  const cursors = new InMemoryHotCacheCursorRepo();
  const store = new HotCacheStore({ rootDir: path, cursorStore: cursors });
  const repo = new InMemoryHookVerdictRepo();
  const fault = vi.spyOn(repo, 'recordVerdict').mockRejectedValue(new Error('disk unavailable'));
  const delivered: string[] = [];
  const gate = new BlockingOutboundGate({ store, verdictStore: repo, hooks: [allow], onDeliver: e => { delivered.push(e.invocationId); } });
  await gate.start(); append(store, 'replay');
  await vi.waitFor(() => expect(fault).toHaveBeenCalled());
  await gate.close();
  expect(delivered).toEqual([]);
  expect((await cursors.getCursor('outbound-blocking-gate'))?.lastSeq ?? 0).toBe(0);
  await store.close(); fault.mockRestore();
  const reopened = new HotCacheStore({ rootDir: path, cursorStore: cursors });
  const recovered = new BlockingOutboundGate({ store: reopened, verdictStore: repo, hooks: [allow], onDeliver: e => { delivered.push(e.invocationId); } });
  try { await recovered.start(); await recovered.drain(); expect(delivered).toEqual(['replay']); }
  finally { await recovered.close(); await reopened.close(); }
});

it('retains the durable pruning floor after cursor failure with an empty queue and close', async () => {
  const cursors = new InMemoryHotCacheCursorRepo();
  const store = new HotCacheStore({ rootDir: root(), cursorStore: cursors, maxChunkBytes: 8192, maxChunks: 16 });
  const write = vi.spyOn(cursors, 'upsertCursor');
  const gate = new BlockingOutboundGate({ store, hooks: [allow], onDeliver: () => {} });
  await gate.start();
  write.mockImplementation(async (value: HotCacheCursor) => { if (value.consumerId === 'outbound-blocking-gate' && value.lastSeq > 0) throw new Error('cursor disk unavailable'); return InMemoryHotCacheCursorRepo.prototype.upsertCursor.call(cursors, value); });
  append(store, 'first');
  await expect(gate.drain()).rejects.toThrow('cursor disk unavailable');
  expect(gate.status().pendingEvents).toBe(0);
  await expect(gate.close()).rejects.toThrow('cursor disk unavailable');
  expect(store.consumerHealth('outbound-blocking-gate')).toBeNull();
  expect(store.readAfter({ afterSeq: 0, limit: 10 }).map(r => r.invocationId)).toEqual(['first']);
  // A live sibling advancing cannot prune the failed gate's durable floor.
  await store.registerConsumer({ id: 'peer', blocking: false });
  for (let i = 0; i < 4; i++) append(store, `peer-${i}`);
  const rows = store.readAfter({ afterSeq: 0, limit: 10 });
  await store.advanceCursor('peer', rows.at(-1)!.chunkId, rows.at(-1)!.seq);
  expect(store.readAfter({ afterSeq: 0, limit: 10 })[0]?.invocationId).toBe('first');
  write.mockRestore(); await store.close();
});

it.each(['epoch', 'id', 'cursor', 'session'] as const)('rejects forged nested %s from durable evidence while allowing content modification', async key => {
  const store = new HotCacheStore({ rootDir: root() });
  const delivered: unknown[] = []; const blocked: unknown[] = [];
  const gate = new BlockingOutboundGate({ store, hooks: [{ ...allow, handler: { evaluate: async req => {
    const original = req.payload as { frame: { lane: string; epoch: string; id: number; cursor: string; event: {sessionId: string; data: {text: string}} } };
    const frame = structuredClone(original.frame); frame.event.data.text = 'redacted';
    if (req.invocationId === 'forged') {
      if (key === 'session') frame.event.sessionId = 'other';
      else Object.assign(frame, { [key]: key === 'id' ? 999 : 'forged' });
    }
    return { verdict: 'modify', payload: { ...req.payload as object, frame } };
  } } }], onDeliver: e => {delivered.push(e.payload);}, onBlocked: e => {blocked.push(e);} });
  try {
    await gate.start();
    for (const id of ['forged', 'valid']) store.append({ laneKey: JSON.stringify(['agent-a','session']), eventKind: 'text', invocationId: id,
      payload: {...envelope(id), frame: { lane: 'agent', epoch: 'boot', id: 7, cursor: 'original', event: {sessionId: 'session', data: {text: 'secret'}} } } });
    await gate.drain();
    expect(blocked).toHaveLength(1); expect(blocked[0]).toMatchObject({reason: 'modify_identity_violation'});
    expect(delivered).toHaveLength(1); expect(delivered[0]).toMatchObject({frame: {epoch:'boot', id:7, cursor:'original', event:{sessionId:'session', data:{text:'redacted'}}}});
  } finally { await gate.close(); await store.close(); }
});

it.skipIf(process.platform !== 'linux')('R5 kills its TERM-ignoring grandchild after the direct parent exits', async () => {
  const dir = root(); const pids = join(dir, 'pids.json'); const ready = join(dir, 'ready'); const script = join(dir, 'parent.mjs');
  const grandchild = `import {writeFileSync} from 'node:fs';process.on('SIGTERM',()=>{});writeFileSync(${JSON.stringify(ready)},String(process.pid));setInterval(()=>{},1000);`;
  writeFileSync(script, `import {spawn} from 'node:child_process';import {writeFileSync} from 'node:fs';const child=spawn(process.execPath,['--input-type=module','-e',${JSON.stringify(grandchild)}],{stdio:'ignore'});writeFileSync(${JSON.stringify(pids)},JSON.stringify({parent:process.pid,child:child.pid}));process.on('SIGTERM',()=>process.exit(0));setInterval(()=>{},1000);`);
  const runner = new OutOfProcessBlockingHookRunner({command:process.execPath,args:[script],killGraceMs:80});
  const request: BlockingHookRequest = { protocol: BLOCKING_OUTBOUND_HOOK_PROTOCOL,hookId:'cleanup',laneKey:'lane',agentId:'agent',sessionId:'session',seq:1,eventKind:'text',invocationId:'cleanup',createdMs:1,payload:{} };
  let owned: { parent: number; child: number } | undefined;
  try {
    await expect(runner.evaluate(request,{timeoutMs:600,signal:new AbortController().signal})).rejects.toMatchObject({kind:'timeout'});
    owned = JSON.parse(readFileSync(pids,'utf8'));
    expect(Number(readFileSync(ready,'utf8'))).toBe(owned!.child);
    await vi.waitFor(() => {
      let state = ''; try { state = readFileSync(`/proc/${owned!.child}/stat`,'utf8').split(') ')[1]!.split(' ')[0]!; } catch { return; }
      expect(state).toBe('Z');
    }, {timeout:1500});
  } finally {
    if (!owned) { try { owned=JSON.parse(readFileSync(pids,'utf8')); } catch {} }
    if (owned) { try {process.kill(-owned.parent,'SIGKILL');} catch {} }
  }
});
