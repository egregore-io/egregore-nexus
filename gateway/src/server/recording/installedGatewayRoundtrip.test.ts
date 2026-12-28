// @vitest-environment node
import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type { AddressInfo } from "node:net";
import { createClient } from "@libsql/client";
import { expect, it, vi } from "vitest";
import { migrateGatewayStore } from "../store/migrations";
import { issueOperatorBearerToken } from "../identity/bearer";
import { createHeadlessGatewayServer } from "../gateway/headless";
import { makeDispatch } from "../../routes/api/v1/$";
import { RecordingManager } from "./service";
import type { DaemonPushConnection } from "../agui/daemonPushRelay.mjs";
import type { CommandIntentSender } from "../api/http";

const packet = JSON.parse(readFileSync(resolve(__dirname, "../../../../sdk/fixtures/session-events.json"), "utf8"));

it.skipIf(!process.env.SDK_RECORDING_TEST_PYTHON)("Gateway owns SDK/native recording without Lens and serves committed history over authenticated SDK reads", async () => {
  const python = process.env.SDK_RECORDING_TEST_PYTHON!;
  const root = await mkdtemp(join(tmpdir(), "gateway-installed-recorder-"));
  const db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await db.batch([
    `INSERT INTO identities VALUES ('a_fixture','fixture','default','agent','agent','{}',1)`,
    `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,status,updated_at) VALUES ('r_fixture','a_fixture','s_fixture','claude','headed','online',1)`,
  ], "write");
  let manager: RecordingManager | undefined;
  const commands = { submit: vi.fn(async () => ({})) };
  const sourceClose = vi.fn();
  const connector = vi.fn((): DaemonPushConnection => ({
    ready: Promise.resolve(), daemonBootId: 'boot-fixture', close: sourceClose,
    subscribe(subscription, handlers) {
      expect(subscription.sessionId).toBe('s_fixture');
      for (const row of packet.events.filter((entry: { event: { data: { streamEventId: number } } }) => entry.event.data.streamEventId > (subscription.afterId ?? 0))) handlers.onFrame({ t: 'agent.update', sessionId: row.event.sessionId,
        kind: row.event.kind, streamEventId: row.event.data.streamEventId, data: row.event.data });
      return () => {};
    },
  }));
  const dispatch = makeDispatch({ db: async () => db, canonicalDb: () => db,
    authMode: 'remote', commands: commands as CommandIntentSender, sessionEvents: { retainedConnector: connector }, recording: () => manager });
  const unused = async () => new Response(null, { status: 404 });
  const server = await createHeadlessGatewayServer({ apiV1: dispatch, aguiObserve: unused,
    networkMcp: unused, webuiApi: unused }, {
    async startHooks() { return undefined; }, async startProjection() {},
    async stopProjection() {}, async stopHooks() {},
    attachRecording: () => ({ stop: async () => { await manager?.stop(); } }),
  });
  let child: ReturnType<typeof spawn> | undefined;
  let watchdog: ReturnType<typeof setTimeout> | undefined;
  try {
    await new Promise<void>(done => server.listen(0, '127.0.0.1', done));
    const gateway = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    manager = new RecordingManager({ root, python }, gateway, { db: () => db, env: { NEXUS_WEB_AUTH_MODE: 'local' }, intervalMs: 50 });
    await manager.start();
    const binding = { gateway, ...packet.binding };
    await vi.waitFor(async () => {
      const state = await manager!.status(binding) as { state: string; error: string | null; receipt: { version: { revision: number } } | null };
      expect(state.error, JSON.stringify(state)).toBeNull();
      expect(state.receipt?.version.revision).toBe(packet.events.length);
    }, { timeout: 8_000 });
    const reader = await issueOperatorBearerToken({ name: 'read-fixture', scopes: ['message:read', 'agent:read'] }, { db, now: Date.now });
    child = spawn(python, ['-I', '-c', `
import asyncio,importlib.util,json,os,sys
from egregore.nexus import Client
async def main():
    async with Client(os.environ['FIXTURE_GATEWAY'],os.environ['FIXTURE_TOKEN']) as client:
        binding=client.sessions.bind('a_fixture','s_fixture')
        rows=[]; cursor=None
        while True:
            page=await binding.history.page(cursor=cursor,limit=2)
            rows=page['records']+rows
            if not page['has_before']: break
            cursor=page['before']
        status=await binding.recording.status()
        result={'records':rows,'status':status,'isolated':sys.flags.isolated}
        adapter_path=os.environ.get('FIXTURE_LENS_ADAPTER')
        if adapter_path:
            class RejectNative:
                def find_spec(self,name,*args):
                    if name.split('.')[0] in ('pactree','egregore','lens'):
                        raise AssertionError('Lens reader attempted runtime/native import')
            sys.meta_path.insert(0,RejectNative())
            spec=importlib.util.spec_from_file_location('lens_recording_adapter',adapter_path)
            adapter=importlib.util.module_from_spec(spec); spec.loader.exec_module(adapter)
            result['lens']=await adapter.read_history({'gateway':os.environ['FIXTURE_GATEWAY'],'agentId':'a_fixture','sessionId':'s_fixture'},os.environ['FIXTURE_TOKEN'],cursor=None,direction='before',limit=80)
        print(json.dumps(result))
asyncio.run(main())
`], { env: { ...process.env, FIXTURE_GATEWAY: gateway, FIXTURE_TOKEN: reader.accessToken,
      ...(process.env.SDK_LENS_RECORDING_ADAPTER ? { FIXTURE_LENS_ADAPTER: process.env.SDK_LENS_RECORDING_ADAPTER } : {}) }, stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '', errors = '';
    child.stdout!.on('data', chunk => { output += chunk; });
    child.stderr!.on('data', chunk => { errors += chunk; });
    watchdog = setTimeout(() => child?.kill('SIGKILL'), 12_000);
    const exit = await new Promise<number | null>((done, reject) => { child!.once('error', reject); child!.once('close', done); });
    expect(errors).toBe(''); expect(exit).toBe(0);
    const result = JSON.parse(output);
    expect(result.isolated).toBe(1);
    expect(result.records.map((row: { record: { payload: { envelope: unknown } } }) => row.record.payload.envelope)).toEqual(packet.events);
    expect(result.status.receipt.checkpoint).toBe(packet.events.at(-1).cursor);
    if (process.env.SDK_LENS_RECORDING_ADAPTER) {
      expect(result.lens.events).toHaveLength(packet.events.length);
      expect(result.lens.events.map((row: { evidence: { entry: unknown } }) => row.evidence.entry)).toEqual(result.records);
      expect(result.lens.events.every((row: { role: string; tool: unknown; messageId: unknown }) => row.role === 'evidence' && row.tool === null && row.messageId === null)).toBe(true);
      expect(result.lens.recording_warning).toBeNull();
      expect(result.lens.recording_status.receipt).toEqual(result.status.receipt);
    }
    expect(commands.submit).not.toHaveBeenCalled();
    await manager.stop();
    await vi.waitFor(() => expect(sourceClose).toHaveBeenCalledOnce());
    // New supervisor, new child, same source namespace: resumes from the proved
    // native receipt, with no extra records and no duplicate occurrence delivery.
    manager = new RecordingManager({ root, python }, gateway, { db: () => db, env: { NEXUS_WEB_AUTH_MODE: 'local' }, intervalMs: 50 });
    await manager.start();
    await vi.waitFor(() => expect(connector).toHaveBeenCalledTimes(2), { timeout: 5_000 });
    const resumed = await manager.status(binding) as { receipt: unknown; error: unknown };
    expect(resumed.error).toBeNull();
    expect(resumed.receipt).toEqual(result.status.receipt);
    const afterRestart = await manager.history(binding, { cursor: null, direction: 'before', limit: 80 }) as { records: unknown[] };
    expect(afterRestart.records).toHaveLength(7);
    await manager.stop();
    await vi.waitFor(() => expect(sourceClose).toHaveBeenCalledTimes(2));
    expect((await db.execute("SELECT COUNT(*) AS n FROM credentials WHERE kind = 'bearer' AND revoked_at IS NOT NULL")).rows[0]!.n).toBeGreaterThan(0);
  } finally {
    clearTimeout(watchdog); child?.kill();
    await manager?.stop();
    server.closeAllConnections(); await server.shutdown();
    db.close(); await rm(root, { recursive: true, force: true });
  }
}, 25_000);
