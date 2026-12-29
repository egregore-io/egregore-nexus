// @vitest-environment node
import childProcess, { type ChildProcess } from "node:child_process";
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { syncBuiltinESMExports } from "node:module";
import { createServer as createSocketServer, type AddressInfo, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { attachGatewayRecording } from "../gateway/headless";
import { attachGatewayHookRecording, HookRecordingHealth } from "./hookService";
import { acquireRecordingRoot } from "./config";
import { gatewayRecordingReader, recordingRegistry } from "./registry";
import { AgentEventHook } from "../hooks/agentEventHook";
import { resetSharedDaemonPushConnectorForTests, sharedDaemonPushConnector } from "../agui/daemonPushRelay.mjs";
import * as store from "../store/client";
import * as bearer from "../identity/bearer";

// Opt in to already-installed disposable artifacts; Vitest clears NEXUS_* env.
const python = process.env.HOOK_TEST_PYTHON;
const query = { cursor: null, direction: "before" as const, limit: 20 };
const encode = (value: unknown) => {
  const data = Buffer.from(JSON.stringify(value));
  const header = Buffer.alloc(4); header.writeUInt32BE(data.length);
  return Buffer.concat([header, data]);
};

afterEach(() => { resetSharedDaemonPushConnectorForTests(); vi.restoreAllMocks(); syncBuiltinESMExports(); });

async function fixture() {
  const directory = await mkdtemp(join(tmpdir(), "nexus-hook-attachment-"));
  const root = join(directory, "recordings");
  const path = join(directory, "core.sock");
  const sockets = new Set<Socket>();
  const frames: Array<Record<string, any>> = [];
  let hookPeer: Socket | undefined;
  const core = createSocketServer(socket => {
    sockets.add(socket); socket.on("close", () => sockets.delete(socket));
    let buffer: Buffer = Buffer.alloc(0);
    socket.on("data", data => {
      buffer = Buffer.concat([buffer, data]);
      while (buffer.length >= 4 && buffer.length >= 4 + buffer.readUInt32BE(0)) {
        const length = buffer.readUInt32BE(0);
        const frame = JSON.parse(buffer.subarray(4, 4 + length).toString());
        buffer = buffer.subarray(4 + length); frames.push(frame);
        if (frame.t === "hello") {
          if (frame.version !== 1 || frame.token !== "private-fixture-token") { socket.destroy(); continue; }
          socket.write(encode({ t: "ready", version: 1, daemonBootId: "attachment-fixture" }));
          if (frame.hooks?.protocolVersion === 1 && frame.hooks.events.includes("agent.output")) {
            hookPeer = socket;
            socket.write(encode({ t: "agent.hook.ready", protocol: "nexus.agent-hook/v1" }));
          }
        }
      }
    });
  });
  const requests: string[] = [];
  const server = createHttpServer((request, response) => {
    requests.push(request.url ?? ""); response.writeHead(404); response.end();
  });
  await new Promise<void>(resolve => core.listen(path, resolve));
  await writeFile(join(directory, "gateway-stream-endpoint.json"), JSON.stringify({
    path, token: "private-fixture-token", daemonBootId: "attachment-fixture",
  }), { mode: 0o600 });
  process.env.NEXUS_HOME = directory;
  const attachments: Array<ReturnType<typeof attachGatewayRecording>> = [];
  return {
    root, directory, server, frames, requests,
    get gateway() { return `http://127.0.0.1:${(server.address() as AddressInfo).port}`; },
    attach(env: NodeJS.ProcessEnv) {
      const attachment = attachGatewayRecording(server, { env }); attachments.push(attachment); return attachment;
    },
    async listen() { await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve)); },
    emit(event: unknown) { expect(hookPeer?.destroyed).toBe(false); hookPeer!.write(encode({ t: "agent.hook", event })); },
    emitBurst(events: unknown[]) {
      expect(hookPeer?.destroyed).toBe(false);
      hookPeer!.write(Buffer.concat(events.map(event => encode({ t: "agent.hook", event }))));
    },
    async close() {
      // An expected unflushed-stop rejection must not leak fixture sockets/files.
      await Promise.allSettled(attachments.reverse().map(attachment => attachment.stop()));
      resetSharedDaemonPushConnectorForTests();
      await store.closeGatewayStore().catch(() => undefined);
      for (const socket of sockets) socket.destroy();
      await Promise.all([new Promise<void>(resolve => core.close(() => resolve())),
        new Promise<void>(resolve => server.close(() => resolve()))]);
      await rm(directory, { recursive: true, force: true });
    },
  };
}

function forbidSubscriberEffects(options: { allowHotCacheCursorStore?: boolean } = {}) {
  // Guards, not replacement implementations: none is on the hook's valid path.
  const roster = options.allowHotCacheCursorStore
    ? undefined
    : vi.spyOn(store, "getGatewayStore").mockImplementation(() => { throw new Error("unexpected roster lookup"); });
  const mint = vi.spyOn(bearer, "issueBearerToken").mockImplementation(async () => { throw new Error("unexpected token mint"); });
  const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async () => { throw new Error("unexpected SDK events fetch"); });
  return () => {
    if (roster) expect(roster).not.toHaveBeenCalled();
    expect(mint).not.toHaveBeenCalled();
    expect(fetch).not.toHaveBeenCalled();
  };
}

it("exports the hook attachment used by both headless and packaged lifecycle", async () => {
  expect(attachGatewayRecording).toBe(attachGatewayHookRecording);
  const packaged = await readFile(new URL("../../../scripts/gateway-serve-impl.mjs", import.meta.url), "utf8");
  expect(packaged).toContain('"dist-gateway/headless.mjs"');
  expect(packaged).toMatch(/attachGatewayRecording,[\s\S]*?await import\(pathToFileURL\(projectionBundle\)\.href\)/);
  expect(packaged).toContain("recording = attachGatewayRecording(server)");
});

it("leaves listener, registry, filesystem and Core untouched without configuration", async () => {
  const noSubscriber = forbidSubscriberEffects();
  const spawn = vi.spyOn(childProcess, "spawn");
  syncBuiltinESMExports();
  const f = await fixture();
  const before = await readdir(f.directory);
  const registry = { ...recordingRegistry() };
  try {
    const attachment = f.attach({}); await f.listen(); await attachment.stop();
    expect(f.server.listening).toBe(true);
    expect((await readdir(f.directory)).filter((name) => name !== "logs")).toEqual(before);
    expect(recordingRegistry()).toEqual(registry);
    expect(f.frames).toEqual([]); expect(f.requests).toEqual([]);
    expect(spawn).not.toHaveBeenCalled(); noSubscriber();
  } finally { await f.close(); }
});

describe.skipIf(!python)("installed common hook attachment", () => {
  it("records a 48-event socket burst in order, joins readers/writer, and reopens the complete native history", async () => {
    const noSubscriber = forbidSubscriberEffects({ allowHotCacheCursorStore: true });
    const actualSpawn = childProcess.spawn;
    const children: Array<{ child: ChildProcess; args: string[]; closed: boolean }> = [];
    const closed: string[] = [];
    vi.spyOn(childProcess, "spawn").mockImplementation(((...args: Parameters<typeof childProcess.spawn>) => {
      const child = actualSpawn(...args);
      const entry = { child, args: (Array.isArray(args[1]) ? [...args[1]] : []) as string[], closed: false };
      children.push(entry);
      child.once("close", () => { entry.closed = true; closed.push(entry.args.includes("-c") ? "fence" : entry.args[2]!); });
      return child;
    }) as typeof childProcess.spawn);
    // Production imports the named Node builtin; observe its real processes,
    // forwarding every spawn unchanged and restoring both exports after test.
    syncBuiltinESMExports();
    const f = await fixture();
    await mkdir(f.root, { mode: 0o700 });
    // A prior source target is deliberately unusable: the common attachment
    // must create a separate hook namespace, not adopt or repair this root.
    await writeFile(join(f.root, "old-source.pact"), "unchanged legacy sentinel");
    try {
      const attachment = f.attach({ NEXUS_RECORDING_PYTHON: python!, NEXUS_RECORDING_ROOT: f.root });
      await f.listen();
      const binding = { gateway: f.gateway, agentId: "a_attachment", sessionId: "s_attachment" };
      await vi.waitFor(async () => expect(await gatewayRecordingReader()?.status(binding)).toMatchObject({
        mode: "hook", state: "waiting", error: null,
      }), { timeout: 10_000 });
      const reader = gatewayRecordingReader()!;
      expect(reader.gateway).toBe(f.gateway);
      const events = Array.from({ length: 48 }, (_, index) => ({
        protocol: "nexus.agent-hook/v1", invocationId: `common-attachment-event-${index}`,
        binding: { agentId: binding.agentId, runtimeId: binding.sessionId, sessionId: binding.sessionId },
        document: { kind: "tool_call", data: { id: "", status: null, output: "", metadata: {
          nil: null, index, text: `你好 🪷 ${index}`, values: [false, 0, "", null],
        } } },
      }));
      f.emitBurst(events);
      const burstQuery = { ...query, limit: 200 };
      let page: any;
      // A successful first callback is insufficient: require all native commits
      // before checking exact FIFO contents, including invocation and payload.
      await vi.waitFor(async () => {
        page = await reader.history(binding, burstQuery);
        expect(page.nativeVersion?.revision).toBe(events.length);
        expect(page.records).toHaveLength(events.length);
      }, { timeout: 20_000, interval: 100 });
      await vi.waitFor(async () => expect(await reader.status(binding)).toMatchObject({ state: "active" }), { timeout: 15_000 });
      expect(page.records.map((entry: any) => entry.revision)).toEqual(events.map((_, index) => index + 1));
      expect(page.records.map((entry: any) => entry.record.payload)).toEqual(events.map(event => ({
        version: 1, generation: "nexus-pact-hook-v1", binding, event,
      })));
      expect(new Set(page.records.map((entry: any) => entry.record.payload.event.invocationId)).size).toBe(events.length);
      for (const entry of page.records) {
        expect(entry.record).toMatchObject({ schema: "nexus.recording.hook.v1", kind: "nexus.recording.hook.v1" });
      }
      expect(await readdir(f.root)).toEqual(expect.arrayContaining(["old-source.pact", "hooks"]));
      expect((await readdir(f.root)).sort()).toEqual(["hooks", "old-source.pact"]);
      expect(await readFile(join(f.root, "old-source.pact"), "utf8")).toBe("unchanged legacy sentinel");
      expect(JSON.parse(await readFile(join(f.root, "hooks", ".gateway-recording.json"), "utf8"))).toEqual({ version: 1, gateway: f.gateway });
      expect(f.frames.every(frame => frame.t === "hello" && frame.subscriptions.length === 0)).toBe(true);
      expect(f.frames.some(frame => frame.hooks?.events.includes("agent.output"))).toBe(true);
      expect(f.requests).toEqual([]); noSubscriber();

      const aborted = new AbortController(); aborted.abort();
      const count = children.length;
      await expect(reader.history(binding, query, aborted.signal)).rejects.toThrow("recording_read_aborted");
      expect(children).toHaveLength(count);
      const reading = reader.history(binding, query);
      const rejected = expect(reading).rejects.toThrow("recording_reader_closed");
      const stopping = attachment.stop();
      expect(attachment.stop()).toBe(stopping); await stopping; await rejected;
      expect(children.some(entry => entry.args.includes("nexus_pact_recorder.hook_runner"))).toBe(true);
      expect(children.some(entry => entry.args.includes("nexus_pact_recorder.hook_service") && entry.args.includes("--read-only"))).toBe(true);
      expect(children.every(entry => entry.closed)).toBe(true);
      expect(closed.at(-1)).toBe("fence");
      expect(recordingRegistry()).toEqual({});
      expect(f.server.listening).toBe(true);
      await expect(reader.history(binding, query)).rejects.toThrow("recording_reader_closed");
      const successor = await acquireRecordingRoot(join(f.root, "hooks"), f.gateway, python!);
      successor.assertHeld(); await successor();
      const reopenedAttachment = f.attach({ NEXUS_RECORDING_PYTHON: python!, NEXUS_RECORDING_ROOT: f.root });
      await vi.waitFor(async () => {
        expect(gatewayRecordingReader()).toBeDefined();
        expect(gatewayRecordingReader()).not.toBe(reader);
        expect(await gatewayRecordingReader()!.status(binding)).toMatchObject({ mode: "hook", state: "waiting", error: null });
      }, { timeout: 10_000 });
      const reopenedPage = await gatewayRecordingReader()!.history(binding, burstQuery) as any;
      expect(reopenedPage.nativeVersion).toEqual(page.nativeVersion);
      expect(reopenedPage.nativeVersion.revision).toBe(events.length);
      expect(reopenedPage.records).toEqual(page.records);
      await reopenedAttachment.stop();
      expect(children.every(entry => entry.closed)).toBe(true);
      expect(recordingRegistry()).toEqual({});
      // The shared transport is still usable, but this service relinquished its
      // observational registration; stop does not destroy unrelated transport.
      const detach = sharedDaemonPushConnector()!.registerAgentHook!(async () => {}, () => {});
      detach(); noSubscriber();
    } finally { await f.close(); }
  }, 30_000);

  it.each(["exit 7", "sleep 60"])("rejects and joins a writer whose EOF finalizer runs %s", async finalizer => {
    const f = await fixture();
    const wrapper = join(f.directory, "python");
    const marker = join(f.directory, "finalizing");
    await writeFile(wrapper, `#!/bin/sh
if [ "$3" = nexus_pact_recorder.hook_runner ]; then
  "${python}" "$@" || exit 1
  echo $$ > "${marker}"
  ${finalizer}
fi
exec "${python}" "$@"
`, { mode: 0o700 });
    try {
      const attachment = f.attach({ NEXUS_RECORDING_PYTHON: wrapper, NEXUS_RECORDING_ROOT: f.root });
      await f.listen();
      const binding = { gateway: f.gateway, agentId: "a_eof", sessionId: "s_eof" };
      await vi.waitFor(async () => expect(await gatewayRecordingReader()?.status(binding)).toMatchObject({ state: "waiting" }));
      f.emit({ protocol: "nexus.agent-hook/v1", invocationId: "accepted-before-eof",
        binding: { agentId: binding.agentId, runtimeId: binding.sessionId, sessionId: binding.sessionId },
        document: { kind: "text", data: { text: "finalize" } } });
      await vi.waitFor(async () => expect(await gatewayRecordingReader()?.status(binding)).toMatchObject({ state: "active" }));
      await expect(attachment.stop()).rejects.toThrow();
      const pid = Number(await readFile(marker, "utf8"));
      expect(() => process.kill(pid, 0)).toThrow();
    } finally { await f.close(); }
  }, 12_000);

  it("reconciles an uncertain committed head after synthetic callback rejection with zero native duplicates and continues recording", async () => {
    const noSubscriber = forbidSubscriberEffects({ allowHotCacheCursorStore: true });
    const actualSpawn = childProcess.spawn;
    const children: Array<{ args: string[]; closed: boolean }> = [];
    const closed: string[] = [];
    vi.spyOn(childProcess, "spawn").mockImplementation(((...args: Parameters<typeof childProcess.spawn>) => {
      const child = actualSpawn(...args);
      const entry = { args: (Array.isArray(args[1]) ? [...args[1]] : []) as string[], closed: false };
      children.push(entry);
      child.once("close", () => { entry.closed = true; closed.push(entry.args.includes("-c") ? "fence" : entry.args[2]!); });
      return child;
    }) as typeof childProcess.spawn);
    syncBuiltinESMExports();
    // Observe the actual service-owned cache; do not replace intake or its pump.
    const intake = vi.spyOn(HookRecordingHealth.prototype, "enqueue");
    const actualHandle = AgentEventHook.prototype.handle;
    let release!: () => void;
    let reject!: (error: Error) => void;
    const completion = new Promise<void>((resolve, fail) => { release = resolve; reject = fail; });
    let callbackHeld = false;
    const write = vi.spyOn(AgentEventHook.prototype, "handle").mockImplementation(async function (this: AgentEventHook, raw: unknown) {
      // Synthetic lost-acknowledgement seam, NOT a native failure: the installed
      // runner must really commit and return before we withhold its completion.
      await actualHandle.call(this, raw);
      if ((raw as { invocationId: string }).invocationId === "committed-without-callback") {
        callbackHeld = true;
        await completion;
      }
    });
    const f = await fixture();
    const env = { NEXUS_RECORDING_PYTHON: python!, NEXUS_RECORDING_ROOT: f.root };
    try {
      const attachment = f.attach(env); await f.listen();
      const binding = { gateway: f.gateway, agentId: "a_uncertain_attachment", sessionId: "s_uncertain_attachment" };
      const other = { ...binding, sessionId: "s_pending_same_agent" };
      await vi.waitFor(async () => expect(await gatewayRecordingReader()?.status(binding)).toMatchObject({
        mode: "hook", state: "waiting", error: null,
      }), { timeout: 10_000 });
      const reader = gatewayRecordingReader()!;
      const event = (invocationId: string, target = binding) => ({
        protocol: "nexus.agent-hook/v1", invocationId,
        binding: { agentId: target.agentId, runtimeId: target.sessionId, sessionId: target.sessionId },
        document: { kind: "text", data: { text: `你好 🪷 ${invocationId}`, empty: "", nil: null } },
      });
      const events = [event("committed-without-callback"), event("same-lane-successor"), event("other-session-successor", other)];
      f.emitBurst(events);
      await vi.waitFor(() => {
        expect(intake).toHaveBeenCalledTimes(events.length);
        expect(callbackHeld).toBe(true);
      }, { timeout: 15_000 });
      const health = intake.mock.contexts[0] as HookRecordingHealth;
      expect(intake.mock.contexts.every(context => context === health)).toBe(true);
      const retained = { events: events.length, bytes: events.reduce((sum, value) => sum + Buffer.byteLength(JSON.stringify(value)), 0) };
      expect(health.buffered()).toEqual(retained);
      expect(write).toHaveBeenCalledTimes(1);
      expect(write.mock.calls[0]).toEqual([events[0]]);
      const committed = await reader.history(binding, query) as any;
      expect(committed.nativeVersion.revision).toBe(1);
      expect(committed.records).toHaveLength(1);
      expect(committed.records[0]).toMatchObject({ revision: 1, record: {
        schema: "nexus.recording.hook.v1", kind: "nexus.recording.hook.v1",
        payload: { version: 1, generation: "nexus-pact-hook-v1", binding, event: events[0] },
      } });
      expect(await reader.history(other, query)).toMatchObject({ nativeVersion: null, records: [] });
      for (const target of [binding, other]) expect(await reader.status(target)).toMatchObject({
        binding: target, mode: "hook", state: "waiting", error: null,
      });

      // Durable HotCache reconciliation + round-robin fairness: commit_unknown head is reconciled
      // via exact frozen batch identity (settling as already_committed with zero native duplicates),
      // while the waiting other-session lane proceeds without cross-lane blocking.
      reject(new Error("synthetic callback rejection after verified native commit"));
      await health.drain();
      expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
      await vi.waitFor(async () => {
        const page = await reader.history(binding, query) as any;
        expect(page.nativeVersion.revision).toBe(2);
        expect(page.records.map((entry: any) => entry.record.payload.event)).toEqual([events[0], events[1]]);
        expect(page.records[0]).toEqual(committed.records[0]);
      }, { timeout: 15_000, interval: 100 });
      const otherPage = await reader.history(other, query) as any;
      expect(otherPage.nativeVersion.revision).toBe(1);
      expect(otherPage.records.map((entry: any) => entry.record.payload.event)).toEqual([events[2]]);
      for (const target of [binding, other]) expect(await reader.status(target)).toMatchObject({
        state: "active", error: null,
      });

      const stopping = attachment.stop();
      expect(attachment.stop()).toBe(stopping);
      await stopping;
      expect(children.some(entry => entry.args.includes("nexus_pact_recorder.hook_runner"))).toBe(true);
      expect(children.some(entry => entry.args.includes("nexus_pact_recorder.hook_service") && entry.args.includes("--read-only"))).toBe(true);
      expect(children.every(entry => entry.closed)).toBe(true);
      expect(closed.at(-1)).toBe("fence");
      expect(recordingRegistry()).toEqual({});
      await expect(reader.history(binding, query)).rejects.toThrow("recording_reader_closed");

      const successor = f.attach(env);
      await vi.waitFor(async () => {
        expect(gatewayRecordingReader()).toBeDefined();
        expect(gatewayRecordingReader()).not.toBe(reader);
        expect(await gatewayRecordingReader()!.status(binding)).toMatchObject({ mode: "hook", state: "waiting", error: null });
      }, { timeout: 10_000 });
      const reopened = gatewayRecordingReader()!;
      const reopenedBinding = await reopened.history(binding, query) as any;
      expect(reopenedBinding.nativeVersion.revision).toBe(2);
      expect(reopenedBinding.records.map((entry: any) => entry.record.payload.event)).toEqual([events[0], events[1]]);
      const fresh = event("fresh-after-reattach"); f.emit(fresh);
      await vi.waitFor(async () => {
        const page = await reopened.history(binding, query) as any;
        expect(page.nativeVersion.revision).toBe(3);
        expect(page.records.map((entry: any) => entry.record.payload.event)).toEqual([events[0], events[1], fresh]);
      }, { timeout: 15_000, interval: 100 });
      await vi.waitFor(async () => expect(await reopened.status(binding)).toMatchObject({ state: "active", error: null }));
      await successor.stop();
      expect(children.every(entry => entry.closed)).toBe(true);
      expect(closed.at(-1)).toBe("fence");
      expect(recordingRegistry()).toEqual({});
      expect(f.requests).toEqual([]); noSubscriber();
    } finally { release(); await f.close(); }
  }, 30_000);

  it("clears the registry after an unflushed stop and admits a same-process successor", async () => {
    const noSubscriber = forbidSubscriberEffects();
    const actualSpawn = childProcess.spawn;
    const children: Array<{ args: string[]; closed: boolean }> = [];
    vi.spyOn(childProcess, "spawn").mockImplementation(((...args: Parameters<typeof childProcess.spawn>) => {
      const child = actualSpawn(...args);
      const entry = { args: (Array.isArray(args[1]) ? [...args[1]] : []) as string[], closed: false };
      children.push(entry); child.once("close", () => { entry.closed = true; });
      return child;
    }) as typeof childProcess.spawn);
    syncBuiltinESMExports();
    let rejectHeld!: (error: Error) => void;
    let blockedWrite = false;
    const actualHandle = AgentEventHook.prototype.handle;
    const actualClose = AgentEventHook.prototype.close;
    const write = vi.spyOn(AgentEventHook.prototype, "handle").mockImplementation(async function (this: AgentEventHook, raw: unknown) {
      if ((raw as { invocationId: string }).invocationId === "unflushed-blocked-write") {
        blockedWrite = true;
        return new Promise<void>((_, reject) => { rejectHeld = reject; });
      }
      return actualHandle.call(this, raw);
    });
    vi.spyOn(AgentEventHook.prototype, "close").mockImplementation(async function (this: AgentEventHook) {
      rejectHeld?.(new Error("cancelled on stop"));
      return actualClose.call(this);
    });
    const f = await fixture();
    const env = { NEXUS_RECORDING_PYTHON: python!, NEXUS_RECORDING_ROOT: f.root };
    try {
      const attachment = f.attach(env); await f.listen();
      const binding = { gateway: f.gateway, agentId: "a_failed_attachment", sessionId: "s_failed_attachment" };
      await vi.waitFor(async () => expect(await gatewayRecordingReader()?.status(binding)).toMatchObject({
        mode: "hook", state: "waiting", error: null,
      }), { timeout: 10_000 });
      const reader = gatewayRecordingReader()!;
      const event = (invocationId: string) => ({
        protocol: "nexus.agent-hook/v1", invocationId,
        binding: { agentId: binding.agentId, runtimeId: binding.sessionId, sessionId: binding.sessionId },
        document: { kind: "text", data: { text: invocationId } },
      });
      const committed = event("before-write-failure");
      f.emit(committed);
      await vi.waitFor(async () => {
        const page = await reader.history(binding, query) as any;
        expect(page.nativeVersion?.revision).toBe(1);
      }, { timeout: 15_000, interval: 100 });
      await vi.waitFor(async () => expect(await reader.status(binding)).toMatchObject({ state: "active" }));

      // Block the next write past close()'s flush deadline to exercise unflushed stop + registry cleanup.
      f.emit(event("unflushed-blocked-write"));
      await vi.waitFor(() => expect(blockedWrite).toBe(true));
      const close = HookRecordingHealth.prototype.close;
      vi.spyOn(HookRecordingHealth.prototype, "close").mockImplementation(function (this: HookRecordingHealth, writer) {
        return close.call(this, writer, 100);
      });
      const stopping = attachment.stop();
      expect(attachment.stop()).toBe(stopping);
      await expect(stopping).rejects.toThrow("recording_hotcache_unflushed");
      expect(write).toHaveBeenCalledTimes(2);
      expect(children.some(entry => entry.args.includes("nexus_pact_recorder.hook_runner"))).toBe(true);
      expect(children.some(entry => entry.args.includes("nexus_pact_recorder.hook_service") && entry.args.includes("--read-only"))).toBe(true);
      expect(children.some(entry => entry.args.includes("-c"))).toBe(true);
      expect(children.every(entry => entry.closed)).toBe(true);
      await expect(reader.history(binding, query)).rejects.toThrow("recording_reader_closed");
      expect(recordingRegistry()).toEqual({});

      const successor = f.attach(env);
      await vi.waitFor(async () => {
        expect(gatewayRecordingReader()).toBeDefined();
        expect(gatewayRecordingReader()).not.toBe(reader);
        expect(await gatewayRecordingReader()!.status(binding)).toMatchObject({ mode: "hook", state: "waiting", error: null });
      }, { timeout: 10_000 });
      const fresh = event("successor-write"); f.emit(fresh);
      await vi.waitFor(async () => {
        const page = await gatewayRecordingReader()!.history(binding, query) as any;
        expect(page.nativeVersion?.revision).toBe(2);
        expect(page.records.map((entry: any) => entry.record.payload.event)).toEqual([committed, fresh]);
      }, { timeout: 15_000, interval: 100 });
      await successor.stop();
      expect(children.every(entry => entry.closed)).toBe(true);
      expect(recordingRegistry()).toEqual({});
      noSubscriber();
    } finally { rejectHeld?.(new Error("cleanup")); await f.close(); }
  }, 30_000);

  it("refuses a generic-output conflict before a second hook, child or namespace is created", async () => {
    const noSubscriber = forbidSubscriberEffects();
    const spawn = vi.spyOn(childProcess, "spawn");
    syncBuiltinESMExports();
    const f = await fixture();
    try {
      const connection = sharedDaemonPushConnector()!;
      let ready = 0;
      const detach = connection.registerAgentHook!(async () => {}, () => {}, () => { ready++; });
      await vi.waitFor(() => expect(ready).toBe(1));
      const helloCount = f.frames.length;
      const attachment = f.attach({ NEXUS_RECORDING_PYTHON: python!, NEXUS_RECORDING_ROOT: f.root,
        NEXUS_AGENT_OUTPUT_HOOK: JSON.stringify({ python, script: join(f.directory, "not-launched.py") }) });
      await f.listen();
      await vi.waitFor(() => expect(recordingRegistry().error).toBe("recording_hook_configuration_conflict"));
      expect(gatewayRecordingReader()).toBeUndefined();
      expect(await readdir(f.root)).toEqual([]);
      expect(f.frames).toHaveLength(helloCount);
      expect(() => connection.registerAgentHook!(async () => {}, () => {})).toThrow("agent_hook_registration_invalid");
      expect(spawn).not.toHaveBeenCalled(); noSubscriber();
      await attachment.stop(); expect(recordingRegistry()).toEqual({}); detach();
    } finally { await f.close(); }
  }, 15_000);

  it("recovers live hook recording once gateway-stream-endpoint.json appears after startup", async () => {
    const f = await fixture();
    const manifestPath = join(f.directory, "gateway-stream-endpoint.json");
    const manifestBytes = await readFile(manifestPath, "utf8");
    await rm(manifestPath);
    resetSharedDaemonPushConnectorForTests();
    try {
      const attachment = attachGatewayHookRecording(f.server, {
        env: { NEXUS_RECORDING_PYTHON: python!, NEXUS_RECORDING_ROOT: f.root, NEXUS_HOME: f.directory },
        transportRetryMs: 25,
      });
      await f.listen();
      await vi.waitFor(() => expect(recordingRegistry().error).toBe("recording_hook_transport_unavailable"));
      expect(gatewayRecordingReader()).toBeUndefined();

      await writeFile(manifestPath, manifestBytes, { mode: 0o600 });
      await vi.waitFor(() => {
        expect(recordingRegistry().error).toBeUndefined();
        expect(gatewayRecordingReader()).toBeDefined();
      }, { timeout: 10_000 });

      await attachment.stop();
      expect(recordingRegistry()).toEqual({});
    } finally { await f.close(); }
  }, 15_000);
});

it("cancels endpoint retry cleanly when stopped before gateway-stream-endpoint.json appears", async () => {
  const f = await fixture();
  const manifestPath = join(f.directory, "gateway-stream-endpoint.json");
  await rm(manifestPath);
  const fakePython = join(f.directory, "fake-python");
  await writeFile(fakePython, "#!/bin/sh\nexit 0\n", { mode: 0o700 });
  resetSharedDaemonPushConnectorForTests();
  try {
    const attachment = attachGatewayHookRecording(f.server, {
      env: { NEXUS_RECORDING_PYTHON: fakePython, NEXUS_RECORDING_ROOT: f.root, NEXUS_HOME: f.directory },
      transportRetryMs: 25,
    });
    await f.listen();
    await vi.waitFor(() => expect(recordingRegistry().error).toBe("recording_hook_transport_unavailable"));
    expect(gatewayRecordingReader()).toBeUndefined();
    await attachment.stop();
    expect(recordingRegistry()).toEqual({});
  } finally { await f.close(); }
});

it("retries past recording_hook_transport_unavailable once gateway-stream-endpoint.json appears", async () => {
  const f = await fixture();
  const manifestPath = join(f.directory, "gateway-stream-endpoint.json");
  const manifestBytes = await readFile(manifestPath, "utf8");
  await rm(manifestPath);
  const fakePython = join(f.directory, "fake-python");
  await writeFile(fakePython, "#!/bin/sh\nexit 0\n", { mode: 0o700 });
  resetSharedDaemonPushConnectorForTests();
  const dbSpy = vi.fn().mockRejectedValue(new Error("reached_db_after_manifest_appeared"));
  try {
    const attachment = attachGatewayHookRecording(f.server, {
      env: { NEXUS_RECORDING_PYTHON: fakePython, NEXUS_RECORDING_ROOT: f.root, NEXUS_HOME: f.directory },
      db: dbSpy,
      transportRetryMs: 25,
    });
    await f.listen();
    await vi.waitFor(() => expect(recordingRegistry().error).toBe("recording_hook_transport_unavailable"));
    expect(dbSpy).not.toHaveBeenCalled();

    // Daemon writes manifest after Gateway is already listening; retry must pick it up.
    await writeFile(manifestPath, manifestBytes, { mode: 0o600 });
    await vi.waitFor(() => expect(dbSpy).toHaveBeenCalledTimes(1), { timeout: 5_000 });
    await vi.waitFor(() => expect(recordingRegistry().error).toBe("recording_hook_unavailable"));

    await attachment.stop();
    expect(recordingRegistry()).toEqual({});
  } finally { await f.close(); }
});
