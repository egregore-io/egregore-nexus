// @vitest-environment node
import { afterEach, expect, it, vi } from "vitest";
import { HookRecordingHealth, isPactRecordingLaneKey } from "./hookService";
import { ProcessingAdapterError } from "../hooks/processingAdapter";
import { HotCacheStore } from "./hotCacheSqlite";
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

it("isolates onCommitted observer errors from durable commit success and health classification", async () => {
  const onCommitted = vi.fn(() => {
    throw new Error("observer boom");
  });
  const state = new HookRecordingHealth(gateway, async () => {}, { onCommitted });
  state.ready();
  await expect(state.handle(event)).resolves.toBeUndefined();
  expect(onCommitted).toHaveBeenCalledWith({
    agentId: binding.agentId,
    sessionId: binding.sessionId,
    seq: 1,
  });
  expect(state.status(binding)).toEqual({ binding, state: "active", error: null });
});

it("emits durable HotCache row.seq (not small admittedSeq) on contiguous PACT commits and batches", async () => {
  const root = await mkdtemp(join(tmpdir(), "t1169-hotcache-seq-"));
  const store = new HotCacheStore({ rootDir: root });
  try {
    await store.registerConsumer({
      id: "pact-recorder",
      blocking: false,
      lanes: isPactRecordingLaneKey,
    });
    // Advance the shared HotCacheStore seq via non-PACT fanout rows (just like production Gateway).
    for (let i = 0; i < 20; i++) {
      store.append({
        laneKey: `fanout:${binding.sessionId}`,
        eventKind: "text",
        invocationId: `fanout_${i}`,
        payload: Buffer.from(JSON.stringify({ seq: i }), "utf8"),
      });
    }
    expect(store.currentSeq).toBe(20);

    const committed: Array<{ agentId: string; sessionId: string; seq: number }> = [];
    const health = new HookRecordingHealth(gateway, async () => {}, {
      hotCacheStore: store,
      consumerId: "pact-recorder",
      laneFilter: isPactRecordingLaneKey,
      flushIntervalMs: 750,
      recordBatch: async () => {},
      onCommitted: (c) => committed.push(c),
    });
    health.ready();
    health.resumePending();

    // Event 1 (text) arrives after non-PACT fanout rows -> refillFromStore() -> row.seq = 21.
    health.enqueue({ ...event, invocationId: "t1169_text_1" });
    // Event 2 (turn_end) arrives contiguously (loadedUpToSeq === 21 === notice.seq - 1 -> canLoadNow = true)
    // and triggers immediate flush of [text(21), turn_end(22)].
    health.enqueue({
      ...event,
      invocationId: "t1169_turn_end_1",
      document: { kind: "turn_end", data: {} },
    });
    await vi.waitFor(() => expect(committed.length).toBeGreaterThanOrEqual(1));
    expect(committed.at(-1)).toEqual({
      agentId: binding.agentId,
      sessionId: binding.sessionId,
      seq: 22,
    });

    // Event 3 (turn_end) also arrives contiguously -> row.seq = 23 (must strictly advance!).
    const prevCount = committed.length;
    health.enqueue({
      ...event,
      invocationId: "t1169_turn_end_2",
      document: { kind: "turn_end", data: {} },
    });
    await vi.waitFor(() => expect(committed.length).toBeGreaterThan(prevCount));
    expect(committed.at(-1)).toEqual({
      agentId: binding.agentId,
      sessionId: binding.sessionId,
      seq: 23,
    });

    await health.close(async () => {});
  } finally {
    await store.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("notifies onTurnEndCommitted with strict 1..n completeness by turnId only after turn_end commits", async () => {
  const notified: Array<Record<string, unknown>> = [];
  let failWrite = true;
  const health = new HookRecordingHealth(
    gateway,
    async () => {
      if (failWrite) throw new ProcessingAdapterError("unavailable", "writer_unavailable");
    },
    {
      onTurnEndCommitted: async (turn) => {
        notified.push(turn as unknown as Record<string, unknown>);
      },
    },
  );
  health.ready();

  // Failed turn_end commit must NOT notify turn_recorded.
  await expect(
    health.handle({
      ...event,
      invocationId: "turn_fail_end",
      document: {
        kind: "turn_end",
        data: { stepNumber: 5, turnId: "turn_fail", pieceSeq: 1, pieceCount: 1 },
      },
    }),
  ).rejects.toThrow();
  expect(notified).toHaveLength(0);

  // Successful complete 1..=3 sequence (with identical retry of piece 2 counted once).
  failWrite = false;
  await health.handle({
    ...event,
    invocationId: "turn_ok_user",
    document: {
      kind: "user_input",
      data: { text: "hi", clientMessageId: "cmsg_7", stepNumber: 7, turnId: "turn_7", pieceSeq: 1 },
    },
  });
  const piece2 = {
    kind: "text",
    data: { text: "hello", stepNumber: 7, stepId: "st_7", turnId: "turn_7", pieceSeq: 2 },
  };
  await health.handle({ ...event, invocationId: "turn_ok_text", document: piece2 });
  await health.handle({ ...event, invocationId: "turn_ok_text_retry", document: piece2 });
  expect(notified).toHaveLength(0);

  await health.handle({
    ...event,
    invocationId: "turn_ok_end",
    document: { kind: "turn_end", data: { turnId: "turn_7", pieceSeq: 3, pieceCount: 3 } },
  });
  expect(notified).toEqual([
    {
      agentId: binding.agentId,
      sessionId: binding.sessionId,
      step: 7,
      stepId: "st_7",
      turnId: "turn_7",
      clientMessageId: "cmsg_7",
      complete: true,
      expectedPieces: 3,
      recordedPieces: 3,
      missingPieces: [],
      dropped: false,
      reason: "complete",
    },
  ]);

  // Partial turn with missing middle piece (simulating >120s Gateway drop) MUST emit complete: false.
  notified.length = 0;
  await health.handle({
    ...event,
    invocationId: "gap_p1",
    document: { kind: "user_input", data: { text: "start", turnId: "turn_gap", pieceSeq: 1 } },
  });
  await health.handle({
    ...event,
    invocationId: "gap_end",
    document: { kind: "turn_end", data: { turnId: "turn_gap", pieceSeq: 3, pieceCount: 3 } },
  });
  expect(notified).toHaveLength(1);
  expect(notified[0]).toMatchObject({
    turnId: "turn_gap",
    complete: false,
    expectedPieces: 3,
    recordedPieces: 2,
    missingPieces: [2],
    dropped: false,
    reason: "missing_pieces",
  });

  // Conflicting payload at the same pieceSeq MUST emit complete: false.
  notified.length = 0;
  await health.handle({
    ...event,
    invocationId: "conf_1a",
    document: { kind: "text", data: { text: "alpha", turnId: "turn_conf", pieceSeq: 1 } },
  });
  await health.handle({
    ...event,
    invocationId: "conf_1b",
    document: { kind: "text", data: { text: "beta", turnId: "turn_conf", pieceSeq: 1 } },
  });
  await health.handle({
    ...event,
    invocationId: "conf_end",
    document: { kind: "turn_end", data: { turnId: "turn_conf", pieceSeq: 2, pieceCount: 2 } },
  });
  expect(notified).toHaveLength(1);
  expect(notified[0]).toMatchObject({
    turnId: "turn_conf",
    complete: false,
    reason: "conflicting_piece_seq",
  });

  // Legacy turn_end without turnId emits complete: false (`legacy_no_turn_id`).
  notified.length = 0;
  await health.handle({
    ...event,
    invocationId: "legacy_end",
    document: { kind: "turn_end", data: { stepNumber: 9 } },
  });
  expect(notified).toHaveLength(1);
  expect(notified[0]).toMatchObject({
    complete: false,
    reason: "legacy_no_turn_id",
  });

  // A rejecting onTurnEndCommitted callback must never fail the durable PACT commit.
  const resilient = new HookRecordingHealth(gateway, async () => {}, {
    onTurnEndCommitted: async () => {
      throw new Error("daemon ipc unavailable");
    },
  });
  resilient.ready();
  await expect(
    resilient.handle({
      ...event,
      invocationId: "turn_resilient_end",
      document: { kind: "turn_end", data: { stepNumber: 8, turnId: "turn_res", pieceSeq: 1, pieceCount: 1 } },
    }),
  ).resolves.toBeUndefined();
});
