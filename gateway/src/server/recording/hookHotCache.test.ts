// @vitest-environment node
import { expect, it, vi } from "vitest";
import { HookRecordingHealth } from "./hookService";
import { HotCacheLaneDispatcher as RecorderHotCache } from "./hotCacheSqlite";

const gateway = "http://127.0.0.1:4321";
const binding = { gateway, agentId: "a_hotcache", sessionId: "s_hotcache" };
const event = (id: number, text = `event-${id}`) => ({
  protocol: "nexus.agent-hook/v1", invocationId: `event_${id}`,
  binding: { agentId: binding.agentId, runtimeId: binding.sessionId, sessionId: binding.sessionId },
  document: { kind: "text", data: { text, empty: "", nil: null } },
});
function deferred() {
  let resolve!: () => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<void>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

it("admits a synchronous burst while native writing is blocked, then drains exact FIFO snapshots", async () => {
  const held = deferred();
  const observed: unknown[] = [];
  const write = vi.fn(async (raw: unknown) => { observed.push(raw); if (observed.length === 1) await held.promise; });
  const health = new HookRecordingHealth(gateway, write);
  health.ready();
  expect(typeof health.enqueue).toBe("function");
  const inputs = Array.from({ length: 128 }, (_, id) => event(id));
  const original = structuredClone(inputs);
  for (const input of inputs) expect(health.enqueue(input)).toBeUndefined();
  inputs[0]!.document.data.text = "changed after admission";
  expect(write).not.toHaveBeenCalled();
  await vi.waitFor(() => expect(write).toHaveBeenCalledTimes(1));
  expect(health.buffered().events).toBe(128); // Includes the uncommitted in-flight item.
  expect(health.status(binding)).toMatchObject({ state: "waiting", error: null });
  held.resolve();
  await health.drain();
  expect(observed).toEqual(original);
  expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
  expect(health.status(binding)).toMatchObject({ state: "active", error: null });
});

it("enforces exact count and UTF-8 byte budgets including the in-flight entry, without evicting predecessors", async () => {
  const held = deferred();
  const first = event(1, "λ🪷");
  const bytes = Buffer.byteLength(JSON.stringify(first));
  const write = vi.fn((_raw: unknown) => held.promise);
  const health = new HookRecordingHealth(gateway, write, { maxEntries: 2, maxBytes: bytes * 2 });
  health.ready();
  expect(typeof health.enqueue).toBe("function");
  health.enqueue(first); health.enqueue(event(2, "λ🪷"));
  await vi.waitFor(() => expect(write).toHaveBeenCalledTimes(1));
  expect(health.buffered()).toEqual({ events: 2, bytes: bytes * 2 });
  expect(() => health.enqueue(event(3, "λ🪷"))).toThrow("recording_hotcache_full");
  expect(health.buffered()).toEqual({ events: 2, bytes: bytes * 2 });
  held.resolve(); await health.drain();
  expect(write.mock.calls.map(([raw]) => raw)).toEqual([first, event(2, "λ🪷")]);
  expect(health.status(binding)).toMatchObject({ state: "active", error: null });
});

it("keeps the overflow warning until the latest admitted entry settles and reports its failure", async () => {
  const first = deferred();
  const latest = deferred();
  const write = vi.fn().mockReturnValueOnce(first.promise).mockReturnValueOnce(latest.promise);
  const health = new HookRecordingHealth(gateway, write, { maxEntries: 2 });
  health.ready();
  health.enqueue(event(1));
  health.enqueue(event(2));
  expect(() => health.enqueue(event(3))).toThrow("recording_hotcache_full");

  first.resolve();
  await vi.waitFor(() => expect(write).toHaveBeenCalledTimes(2));
  expect(health.status(binding)).toMatchObject({ state: "retryable", error: "recording_hotcache_full" });
  latest.reject(new Error("writer failed"));
  await health.drain();
  expect(health.status(binding)).toMatchObject({ state: "retryable", error: "recording_hook_failed" });
  expect(write.mock.calls.map(([raw]) => raw)).toEqual([event(1), event(2)]);
});

it("rejects a byte-over-budget item even with count capacity and retains the accepted item", async () => {
  const held = deferred(); const first = event(1);
  const size = Buffer.byteLength(JSON.stringify(first));
  const health = new HookRecordingHealth(gateway, () => held.promise, { maxEntries: 8, maxBytes: size });
  health.ready(); expect(typeof health.enqueue).toBe("function");
  health.enqueue(first);
  expect(() => health.enqueue(event(2))).toThrow("recording_hotcache_full");
  expect(health.buffered()).toEqual({ events: 1, bytes: size });
  held.resolve(); await health.drain();
});

it("advances past a failed uncertain head without replaying it and continues draining successors", async () => {
  const held = deferred();
  const observed: unknown[] = [];
  const write = vi.fn(async (raw: unknown) => {
    observed.push(raw);
    if (observed.length === 1) await held.promise;
  });
  const health = new HookRecordingHealth(gateway, write);
  health.ready(); expect(typeof health.enqueue).toBe("function");
  health.enqueue(event(1)); health.enqueue(event(2));
  await vi.waitFor(() => expect(write).toHaveBeenCalledTimes(1));
  // Phase A: commit_unknown head is dropped without replay; queued successor commits cleanly.
  held.reject(new Error("private native detail"));
  await health.drain();
  expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
  expect(observed).toEqual([event(1), event(2)]);
  expect(write).toHaveBeenCalledTimes(2);
  expect(health.status(binding)).toMatchObject({ state: "active", error: null });
  health.enqueue(event(3));
  await health.drain();
  expect(observed).toEqual([event(1), event(2), event(3)]);
  expect(health.status(binding)).toMatchObject({ state: "active", error: null });
});

it("drains accepted events across transport disconnect without treating stale completion as new-connection health", async () => {
  const held = deferred(); const observed: unknown[] = [];
  const health = new HookRecordingHealth(gateway, async raw => { observed.push(raw); if (observed.length === 1) await held.promise; });
  health.ready(); expect(typeof health.enqueue).toBe("function");
  health.enqueue(event(1)); health.enqueue(event(2));
  await vi.waitFor(() => expect(observed).toHaveLength(1));
  health.disconnected(new Error("agent_hook_disconnected"));
  expect(() => health.enqueue(event(3))).toThrow("unavailable");
  health.ready(); held.resolve(); await health.drain();
  expect(observed).toEqual([event(1), event(2)]);
  expect(health.status(binding)).toMatchObject({ state: "waiting", error: null });
  health.enqueue(event(4)); await health.drain();
  expect(health.status(binding)).toMatchObject({ state: "active", error: null });
});

it("graceful close drains before joining the writer and rejects new intake", async () => {
  const held = deferred(); const order: string[] = [];
  const health = new HookRecordingHealth(gateway, async raw => {
    order.push((raw as ReturnType<typeof event>).invocationId); await held.promise;
  });
  health.ready(); expect(typeof health.enqueue).toBe("function");
  health.enqueue(event(1)); health.enqueue(event(2));
  const closeWriter = vi.fn(async () => { order.push("writer-closed"); });
  const closing = health.close(closeWriter);
  expect(health.close(closeWriter)).toBe(closing);
  expect(() => health.enqueue(event(3))).toThrow("unavailable");
  expect(closeWriter).not.toHaveBeenCalled();
  held.resolve(); await closing;
  expect(order).toEqual(["event_1", "event_2", "writer-closed"]);
  expect(closeWriter).toHaveBeenCalledTimes(1);
  expect(health.status(binding)).toMatchObject({ state: "stopped" });
});

it("deadline close joins the cancelled writer, retains unflushed entries and reports incomplete flush", async () => {
  const held = deferred(); const write = vi.fn(() => held.promise);
  const health = new HookRecordingHealth(gateway, write);
  health.ready(); expect(typeof health.enqueue).toBe("function");
  health.enqueue(event(1)); health.enqueue(event(2));
  await vi.waitFor(() => expect(write).toHaveBeenCalledTimes(1));
  let joined = false;
  const closeWriter = vi.fn(async () => { held.reject(new Error("cancelled")); joined = true; });
  await expect(health.close(closeWriter, 10)).rejects.toThrow("recording_hotcache_unflushed");
  expect(joined).toBe(true); expect(closeWriter).toHaveBeenCalledTimes(1);
  expect(write).toHaveBeenCalledTimes(1);
  expect(health.buffered().events).toBe(2);
});

it("rejects invalid producer data before intake and does not count it as buffered", () => {
  const health = new HookRecordingHealth(gateway, vi.fn(async () => {}));
  health.ready(); expect(typeof health.enqueue).toBe("function");
  expect(() => health.enqueue({ ...event(1), document: { kind: "plan", data: {} } })).toThrow();
  expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
});

it("does not strand intake arriving between the last write and pump cleanup", async () => {
  const observed: unknown[] = [];
  const cache = new RecorderHotCache<void>(async raw => {
    observed.push(raw);
    if (observed.length === 1) queueMicrotask(() => queueMicrotask(() => cache.enqueue(event(2), undefined)));
  });
  cache.enqueue(event(1), undefined);
  await cache.drain();
  expect(observed).toEqual([event(1), event(2)]);
  expect(cache.snapshot()).toEqual({ events: 0, bytes: 0 });
});

it("logs a bounded structured diagnostic for each native write failure without private error contents", async () => {
  const logged: string[] = [];
  const log = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
    logged.push(String(chunk)); return true;
  }) as typeof process.stderr.write);
  try {
    const health = new HookRecordingHealth(gateway, async () => { throw new Error("secret native payload"); });
    health.ready(); health.enqueue(event(1));
    await health.drain();
    expect(logged).toEqual([
      "[gateway:recording] reason=recorder_failed disposition=commit_unknown kind=text session=s_hotcache agent=a_hotcache invocation=event_1\n",
    ]);
    health.enqueue(event(2));
    await health.drain();
    expect(logged).toEqual([
      "[gateway:recording] reason=recorder_failed disposition=commit_unknown kind=text session=s_hotcache agent=a_hotcache invocation=event_1\n",
      "[gateway:recording] reason=recorder_failed disposition=commit_unknown kind=text session=s_hotcache agent=a_hotcache invocation=event_2\n",
    ]);
    expect(logged.join("")).not.toContain("secret native payload");
  } finally { log.mockRestore(); }
});

it("keeps overflow and backpressure retryable during drain, then recovers cleanly after reconnect and fresh commit", async () => {
  const held = deferred();
  const health = new HookRecordingHealth(gateway, () => held.promise, { maxEntries: 1 });
  health.ready(); health.enqueue(event(1));
  expect(() => health.enqueue(event(2))).toThrow("recording_hotcache_full");
  expect(() => health.enqueue({ ...event(3), document: { kind: "plan", data: {} } })).toThrow();
  health.report(new Error("agent_hook_backpressure"));
  held.resolve(); await health.drain();
  // Pre-fault in-flight event(1) cannot erase newer retryable fault.
  expect(health.status(binding)).toMatchObject({ state: "retryable", error: "agent_hook_backpressure" });
  // Phase A: non-sticky — reconnect and a fresh commit restore active health.
  health.ready(); health.enqueue(event(4)); await health.drain();
  expect(health.status(binding)).toMatchObject({ state: "active", error: null });
});

it("interleaves queued multi-lane bursts round-robin while preserving strict intra-lane FIFO", async () => {
  const firstInFlight = deferred();
  const observed: string[] = [];
  const cache = new RecorderHotCache<{ lane?: string; id: string }>(
    async (_raw, ctx) => {
      observed.push(ctx.id);
      if (ctx.id === "A1") await firstInFlight.promise;
    },
    {},
    { laneKey: ctx => ctx.lane },
  );

  cache.enqueue({ id: "A1" }, { lane: "A", id: "A1" });
  await vi.waitFor(() => expect(observed).toEqual(["A1"]));

  // Enqueue 9 more on A (10 total), 3 on B, 2 on C, plus 2 unkeyed entries while A1 is in flight.
  for (let i = 2; i <= 10; i++) cache.enqueue({ id: `A${i}` }, { lane: "A", id: `A${i}` });
  for (let i = 1; i <= 3; i++) cache.enqueue({ id: `B${i}` }, { lane: "B", id: `B${i}` });
  for (let i = 1; i <= 2; i++) cache.enqueue({ id: `C${i}` }, { lane: "C", id: `C${i}` });
  cache.enqueue({ id: "U1" }, { id: "U1" });
  cache.enqueue({ id: "U2" }, { id: "U2" });

  firstInFlight.resolve();
  await cache.drain();

  expect(observed).toEqual([
    "A1", "B1", "C1", "U1",
    "A2", "B2", "C2", "U2",
    "A3", "B3",
    "A4", "A5", "A6", "A7", "A8", "A9", "A10",
  ]);
  expect(observed.filter(id => id.startsWith("A"))).toEqual(Array.from({ length: 10 }, (_, i) => `A${i + 1}`));
  expect(observed.filter(id => id.startsWith("B"))).toEqual(["B1", "B2", "B3"]);
  expect(observed.filter(id => id.startsWith("C"))).toEqual(["C1", "C2"]);
  expect(observed.filter(id => id.startsWith("U"))).toEqual(["U1", "U2"]);
  expect(cache.snapshot()).toEqual({ events: 0, bytes: 0 });
});

it("serves a newly arriving fast lane on the very next turn behind a deep noisy lane backlog", async () => {
  const firstInFlight = deferred();
  const observed: string[] = [];
  const cache = new RecorderHotCache<{ lane: string; id: string }>(
    async (_raw, ctx) => {
      observed.push(ctx.id);
      if (ctx.id === "A1") await firstInFlight.promise;
    },
    {},
    { laneKey: ctx => ctx.lane },
  );

  for (let i = 1; i <= 20; i++) cache.enqueue({ id: `A${i}` }, { lane: "A", id: `A${i}` });
  await vi.waitFor(() => expect(observed).toEqual(["A1"]));

  // Lane B arrives while Lane A still has 19 queued events behind the in-flight A1 write.
  cache.enqueue({ id: "B1" }, { lane: "B", id: "B1" });
  firstInFlight.resolve();
  await cache.drain();

  expect(observed[0]).toBe("A1");
  expect(observed[1]).toBe("B1");
  expect(observed.slice(2)).toEqual(Array.from({ length: 19 }, (_, i) => `A${i + 2}`));
});

it("skips a cooling-down lane with 0 ms delay while ready lanes round-robin and never replays failed entries", async () => {
  const observed: string[] = [];
  const failed: string[] = [];
  let now = 0;
  let laneACooldownUntil = 0;
  const gateB1 = deferred();

  const cache = new RecorderHotCache<{ lane: string; id: string }>(
    async (_raw, ctx) => {
      observed.push(ctx.id);
      if (ctx.id === "A_fail") {
        laneACooldownUntil = now + 40;
        throw new Error("commit_unknown_timeout");
      }
      if (ctx.id === "B1") await gateB1.promise;
    },
    {},
    {
      laneKey: ctx => ctx.lane,
      nextAttemptDelayMs: ctx => (ctx.lane === "A" ? Math.max(0, laneACooldownUntil - now) : 0),
      onWriteFailure: ctx => { failed.push(ctx.id); },
    },
  );

  cache.enqueue({ id: "A_fail" }, { lane: "A", id: "A_fail" });
  cache.enqueue({ id: "A2" }, { lane: "A", id: "A2" });
  cache.enqueue({ id: "A3" }, { lane: "A", id: "A3" });
  cache.enqueue({ id: "B1" }, { lane: "B", id: "B1" });
  cache.enqueue({ id: "B2" }, { lane: "B", id: "B2" });
  cache.enqueue({ id: "C1" }, { lane: "C", id: "C1" });
  cache.enqueue({ id: "C2" }, { lane: "C", id: "C2" });

  // A_fail runs first, fails, enters cooldown; B1 starts immediately with 0 ms delay.
  const startedAt = performance.now();
  await vi.waitFor(() => expect(observed).toEqual(["A_fail", "B1"]), { timeout: 250 });
  expect(performance.now() - startedAt).toBeLessThan(250);

  // Release B1 while Lane A is still cooling down -> B and C round-robin fairly with 0 ms delay.
  gateB1.resolve();
  await vi.waitFor(() => expect(observed).toEqual(["A_fail", "B1", "C1", "B2", "C2"]), { timeout: 250 });
  expect(failed).toEqual(["A_fail"]);

  // Advance logical clock past Lane A's cooldown -> A2 then A3 resume in strict intra-lane FIFO; A_fail never replayed.
  now = 50;
  await cache.drain();
  expect(observed).toEqual(["A_fail", "B1", "C1", "B2", "C2", "A2", "A3"]);
  expect(observed.filter(id => id === "A_fail")).toHaveLength(1);
  expect(cache.snapshot()).toEqual({ events: 0, bytes: 0 });
});

it("evicts completed lanes immediately so internal round-robin lane tracking has size 0 after 1,200 distinct lanes", async () => {
  const cache = new RecorderHotCache<{ lane: string; id: string }>(
    async () => {},
    {},
    { laneKey: ctx => ctx.lane },
  );

  for (let i = 0; i < 1200; i++) {
    cache.enqueue({ id: `ev_${i}` }, { lane: `lane_${i}`, id: `ev_${i}` });
    if (i % 64 === 63) await cache.drain();
  }
  await cache.drain();

  expect(cache.snapshot()).toEqual({ events: 0, bytes: 0 });
  const internal = cache as unknown as Record<string, unknown>;
  expect(internal.laneQueues).toBeInstanceOf(Map);
  expect((internal.laneQueues as Map<unknown, unknown>).size).toBe(0);
  // Ensure no internal Map/Set/Array retains stale lane identifiers.
  for (const value of Object.values(internal)) {
    if (value instanceof Map || value instanceof Set) expect(value.size).toBe(0);
    if (Array.isArray(value)) expect(value).toHaveLength(0);
  }
});

it("finishes a healthy writer that needs more than five seconds during shutdown", async () => {
  vi.useFakeTimers();
  try {
    const held = deferred();
    const committed: unknown[] = [];
    const health = new HookRecordingHealth(gateway, async raw => {
      await held.promise;
      committed.push(raw);
    });
    health.ready();
    health.enqueue(event(1));
    health.enqueue(event(2));
    const closeWriter = vi.fn(async () => { held.reject(new Error("writer closed")); });
    const closing = health.close(closeWriter);
    const outcome = closing.then(() => "flushed", () => "unflushed");
    await vi.advanceTimersByTimeAsync(6_000);
    held.resolve();
    expect(await outcome).toBe("flushed");
    expect(committed).toEqual([event(1), event(2)]);
    expect(closeWriter).toHaveBeenCalledTimes(1);
  } finally {
    vi.useRealTimers();
  }
});

it("reports an uncertain write during shutdown while flushing its successors exactly once", async () => {
  const held = deferred();
  const attempted: unknown[] = [];
  const health = new HookRecordingHealth(gateway, async raw => {
    attempted.push(raw);
    if (attempted.length === 1) await held.promise;
  });
  health.ready();
  health.enqueue(event(1));
  health.enqueue(event(2));
  const closing = health.close(async () => {});
  held.reject(new Error("uncertain writer result"));
  await expect(closing).rejects.toThrow("recording_hotcache_unflushed");
  expect(attempted).toEqual([event(1), event(2)]);
});
