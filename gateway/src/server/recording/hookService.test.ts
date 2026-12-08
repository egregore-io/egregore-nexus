// @vitest-environment node
import { afterEach, expect, it, vi } from "vitest";
import { HookMaintenanceScheduler, HookRecordingHealth, agentRecordingIdentity } from "./hookService";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { createServer, type Socket } from "node:net";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createManifestDaemonPushConnection } from "../agui/daemonPushRelay.mjs";

const gateway = "http://127.0.0.1:4321";
const binding = { gateway, agentId: "a_one", sessionId: "s_one" };
const event = { protocol: "nexus.agent-hook/v1", invocationId: "event_one",
  binding: { agentId: binding.agentId, runtimeId: binding.sessionId, sessionId: binding.sessionId },
  document: { kind: "text", data: { text: "exact" } } };
afterEach(() => vi.restoreAllMocks());

it.each([
  { agentId: "a_other", sessionId: binding.sessionId },
  { agentId: binding.agentId, sessionId: "s_other" },
])("reports callback completion independently of $agentId/$sessionId, not native file existence", async identity => {
  let done!: () => void;
  const pending = new Promise<void>(resolve => { done = resolve; });
  const state = new HookRecordingHealth(gateway, () => pending);
  expect(state.status(binding)).toMatchObject({ state: "unavailable", error: "agent_hook_disconnected" });
  state.ready();
  expect(state.status(binding)).toEqual({ binding, state: "waiting", error: null });
  const delivery = state.handle(event);
  expect(state.status(binding)).toEqual({ binding, state: "waiting", error: null });
  done(); await delivery;
  expect(state.status(binding)).toEqual({ binding, state: "active", error: null });
  const other = { ...binding, ...identity };
  expect(state.status(other)).toEqual({ binding: other, state: "waiting", error: null });
});

it("disconnect cannot be cleared by a stale callback completion; new events recover without resume", async () => {
  let done!: () => void;
  const pending = new Promise<void>(resolve => { done = resolve; });
  const record = vi.fn().mockReturnValueOnce(pending).mockResolvedValue(undefined);
  const state = new HookRecordingHealth(gateway, record); state.ready();
  const delivery = state.handle(event);
  state.disconnected(new Error("private text")); done(); await delivery;
  expect(state.status(binding)).toMatchObject({ state: "unavailable", error: "agent_hook_unavailable" });
  state.ready();
  expect(state.status(binding)).toMatchObject({ state: "waiting" });
  await state.handle({ ...event, invocationId: "event_two" });
  expect(state.status(binding)).toMatchObject({ state: "active", error: null });
  expect(record).toHaveBeenCalledTimes(2);
});

it.each([
  { agentId: "a_other", sessionId: binding.sessionId },
  { agentId: binding.agentId, sessionId: "s_other" },
])("keeps failed callback health separate from $agentId/$sessionId", async identity => {
  const record = vi.fn().mockRejectedValueOnce(new Error("native secret")).mockResolvedValue(undefined);
  const state = new HookRecordingHealth(gateway, record); state.ready();
  await expect(state.handle(event)).rejects.toThrow();
  // Phase A: a single callback failure marks only the affected lane retryable
  // (never permanently terminal), keeps other lanes recording, and recovers on
  // the next valid commit on the affected lane.
  const otherBinding = { ...binding, ...identity };
  const other = { ...event, invocationId: "event_other", binding: { ...identity, runtimeId: identity.sessionId } };
  await state.handle(other);
  expect(state.status(binding)).toEqual({ binding, state: "retryable", error: "recording_hook_failed" });
  expect(state.status(otherBinding)).toEqual({ binding: otherBinding, state: "active", error: null });
  await state.handle({ ...event, invocationId: "event_recovered" });
  expect(state.status(binding)).toEqual({ binding, state: "active", error: null });
  expect(record).toHaveBeenCalledTimes(3);
});

it("does not leave a prior active health result after rejecting malformed producer data", async () => {
  const record = vi.fn(async () => {});
  const state = new HookRecordingHealth(gateway, record); state.ready();
  await state.handle(event);
  await expect(state.handle({ ...event, document: { kind: "plan", data: {} } })).rejects.toThrow();
  expect(state.status(binding)).toMatchObject({ state: "retryable", error: "recording_hook_invalid_event" });
  expect(record).toHaveBeenCalledTimes(1);
  await state.handle({ ...event, invocationId: "next_valid" });
  expect(state.status(binding)).toMatchObject({ state: "active", error: null });
});

it("a real socket burst reports overload without permanently disabling later callbacks", async () => {
  const root = await mkdtemp(join(tmpdir(), "hook-overload-"));
  const path = join(root, "core.sock"); const previous = process.env.NEXUS_HOME;
  const sockets = new Set<Socket>(); let peer!: Socket;
  const frame = (value: unknown) => {
    const data = Buffer.from(JSON.stringify(value)); const size = Buffer.alloc(4); size.writeUInt32BE(data.length);
    return Buffer.concat([size, data]);
  };
  const server = createServer(socket => {
    peer = socket; sockets.add(socket); socket.on("close", () => sockets.delete(socket));
    socket.once("data", () => socket.write(Buffer.concat([
      frame({ t: "ready", version: 1, daemonBootId: "fixture" }),
      frame({ t: "agent.hook.ready", protocol: "nexus.agent-hook/v1" }),
    ])));
  });
  let connection: ReturnType<typeof createManifestDaemonPushConnection>;
  let release!: () => void; const pending = new Promise<void>(resolve => { release = resolve; });
  const record = vi.fn(() => pending); const state = new HookRecordingHealth(gateway, record);
  let ready = 0; const errors: unknown[] = [];
  try {
    await new Promise<void>(resolve => server.listen(path, resolve));
    process.env.NEXUS_HOME = root;
    await writeFile(join(root, "gateway-stream-endpoint.json"), JSON.stringify({ path, token: "fixture", daemonBootId: "fixture" }));
    connection = createManifestDaemonPushConnection();
    connection!.registerAgentHook!(value => state.handle(value), error => {
      errors.push(error);
      // The fallback permits this oracle to run against the original implementation.
      const report = (state as { report?: (error: unknown) => void }).report;
      if (report) report.call(state, error); else state.disconnected(error);
    }, () => { ready++; state.ready(); });
    await vi.waitFor(() => expect(ready).toBe(1));
    peer.write(Buffer.concat(Array.from({ length: 17 }, (_, i) => frame({ t: "agent.hook", event: { ...event, invocationId: `burst_${i}` } }))));
    await vi.waitFor(() => expect(errors).toHaveLength(1));
    expect(state.status(binding)).toMatchObject({ state: "retryable", error: "agent_hook_backpressure" });
    expect(record).toHaveBeenCalledTimes(16);
    release(); await pending;
    // These callbacks began before the rejection, so cannot erase that newer fault.
    expect(state.status(binding)).toMatchObject({ state: "retryable", error: "agent_hook_backpressure" });
    peer.write(frame({ t: "agent.hook", event: { ...event, invocationId: "fresh" } }));
    await vi.waitFor(() => expect(record).toHaveBeenCalledTimes(17));
    await vi.waitFor(() => expect(state.status(binding)).toMatchObject({ state: "active", error: null }));
    expect(ready).toBe(1); // Recovery did not depend on a reconnect or manual resume.
  } finally {
    release(); connection?.close(); for (const socket of sockets) socket.destroy();
    await new Promise<void>(resolve => server.close(() => resolve()));
    if (previous === undefined) delete process.env.NEXUS_HOME; else process.env.NEXUS_HOME = previous;
    await rm(root, { recursive: true, force: true });
  }
});

it("agentRecordingIdentity matches Python hook_codec.agent_recording_identity byte-for-byte", () => {
  expect(agentRecordingIdentity("http://127.0.0.1:4321/gateway", "agent-a"))
    .toBe("nexus_agent_e7c40671d98c4c0921f1ef6a5b570b8ff271d40817bc26499e7152e6565f02eb");
  expect(agentRecordingIdentity("http://127.0.0.1:4321/gateway", "agent-é"))
    .toBe("nexus_agent_784e8f4ef6ac54186ac8dd8465188cea2672f25a259417741202d88c5291b768");
});

it("HookMaintenanceScheduler releases idle agent and runs maintenance off-path without blocking", async () => {
  let clock = 1_000;
  const order: string[] = [];
  const released: string[] = [];
  const maintained: string[] = [];
  const scheduler = new HookMaintenanceScheduler({
    gateway: "http://127.0.0.1:4321/gateway",
    releaseAgent: async agentId => {
      order.push(`release:${agentId}`);
      released.push(agentId);
      return true;
    },
    setMaintainingAgent: agentId => {
      order.push(`maintaining:${agentId ?? "none"}`);
    },
    runMaintenance: async (recordingId, signal) => {
      expect(signal.aborted).toBe(false);
      order.push(`run:${recordingId}`);
      maintained.push(recordingId);
    },
    minCommits: 3,
    idleMs: 500,
    minIntervalMs: 5_000,
    checkIntervalMs: 60_000,
    now: () => clock,
  });
  try {
    scheduler.noteCommit("agent-a");
    scheduler.noteCommit("agent-a");
    clock += 1_000;
    expect(await scheduler.tick()).toBe(false); // below minCommits (2 < 3)

    scheduler.noteCommit("agent-a");
    expect(await scheduler.tick()).toBe(false); // not idle yet (0 < 500ms)

    clock += 600;
    expect(await scheduler.tick()).toBe(true);
    const expectedId = agentRecordingIdentity("http://127.0.0.1:4321/gateway", "agent-a");
    expect(released).toEqual(["agent-a"]);
    expect(maintained).toEqual([expectedId]);
    expect(order).toEqual([
      "maintaining:agent-a",
      "release:agent-a",
      `run:${expectedId}`,
      "maintaining:none",
    ]);

    // Cooldown prevents immediate re-run even after new commits.
    for (let i = 0; i < 4; i++) scheduler.noteCommit("agent-a");
    clock += 1_000;
    expect(await scheduler.tick()).toBe(false);

    // After minIntervalMs elapses, eligible again.
    clock += 5_000;
    expect(await scheduler.tick()).toBe(true);
    expect(maintained).toHaveLength(2);
  } finally {
    await scheduler.stop();
  }
});
