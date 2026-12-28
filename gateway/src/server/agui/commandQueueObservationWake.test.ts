import { afterEach, describe, expect, it, vi } from "vitest";
import { CommandQueueHub } from "./ws.mjs";
import type { DaemonPushConnection, DaemonPushSubscription } from "./daemonPushRelay.mjs";

function privateWakeFixture() {
  const subscriptions: Array<{
    subscription: DaemonPushSubscription;
    handlers: { onFrame(frame: unknown): void; onError(error: unknown): void };
    closed: boolean;
  }> = [];
  const connection: DaemonPushConnection = {
    ready: Promise.resolve(),
    subscribe(subscription, handlers) {
      const entry = { subscription, handlers, closed: false };
      subscriptions.push(entry);
      return () => { entry.closed = true; };
    },
    close() {},
  };
  return {
    connector: () => connection,
    subscriptions,
    // Deliberately permit late callbacks after unsubscribe to exercise the hub's own fence.
    send(frame: unknown) { for (const entry of subscriptions) entry.handlers.onFrame(frame); },
  };
}

const target = { agentId: "a_osprey", expectedSessionId: "s_osprey" };
const request = () => new Request("http://localhost/api/agui/ws");
const observation = (state: string, revision: number, owner = "A") => ({
  sessionId: "s_osprey", state, owner, revision, steerCapability: "none",
});
const wake = (revision = 2, owner = "A") => ({
  t: "turn.observation", sessionId: "s_osprey",
  observation: observation("verifiedIdle", revision, owner),
});
const snapshot = (proof: unknown) => ({
  sessionId: "s_osprey", seq: 7, commands: [], observation: proof,
});

function recorder() {
  const snapshots: any[] = [];
  return {
    snapshots,
    handlers: {
      onSnapshot: (value: unknown) => snapshots.push(value),
      onTransition: vi.fn(),
      onError: vi.fn(),
    },
  };
}

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("private native observation wakes", () => {
  it("coalesces exact-lane clients into an immediate authoritative read before the 1s fallback", async () => {
    vi.useFakeTimers();
    const timingLog = vi.spyOn(console, "info").mockImplementation(() => {});
    const source = privateWakeFixture();
    const a = recorder();
    const b = recorder();
    let proof = observation("nativeOpen", 1);
    let reads = 0;
    const eventCursors: string[] = [];
    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 10_000,
      commandQueueObservationPollMs: 1_000,
      fetchHandler: async (incoming) => {
        const url = new URL(incoming.url);
        if (url.searchParams.has("eventsAfter")) {
          eventCursors.push(url.searchParams.get("eventsAfter")!);
          return Response.json({ events: [], latestSeq: 7, nextSeq: 7 });
        }
        reads++;
        return Response.json(snapshot(proof));
      },
    });
    const offA = hub.subscribe(request(), target, a.handlers);
    const offB = hub.subscribe(request(), target, b.handlers);
    try {
      await vi.advanceTimersByTimeAsync(0);
      const initialReads = reads;
      const initialEventReads = eventCursors.length;
      expect(source.subscriptions.map(({ subscription }) => subscription)).toEqual([
        { lane: "turn_observation", sessionId: "s_osprey", afterId: 0 },
        { lane: "turn_observation", sessionId: "s_osprey", afterId: 0 },
      ]);
      proof = observation("verifiedIdle", 2);
      source.send({ ...wake(), stopId: "0123456789abcdef", streamEventId: 999, seq: 999,
        prompt: "never retain diagnostic payload", token: "never retain diagnostic token" });
      source.send({ ...wake(), stopId: "0123456789abcdef" });
      await vi.advanceTimersByTimeAsync(0);
      expect(reads).toBe(initialReads + 1);
      expect(eventCursors).toHaveLength(initialEventReads);
      for (const client of [a, b]) {
        expect(client.snapshots.at(-1)).toMatchObject({
          seq: 7, turnActive: false, observation: observation("verifiedIdle", 2),
        });
        expect(client.handlers.onTransition).not.toHaveBeenCalled();
      }
      const timing = timingLog.mock.calls.map(([line]) => JSON.parse(String(line)));
      expect(timing).toHaveLength(2);
      for (const entry of timing) expect(entry).toEqual({
        phase: "stop.gateway_verified_idle_snapshot_push",
        session_id: "s_osprey", stop_id: "0123456789abcdef",
        observation_owner: "A", observation_revision: 2,
        boundary: "snapshot_dispatch", at_ms: expect.any(Number),
      });
      expect(JSON.stringify(timing)).not.toContain("never retain");
    } finally { offA(); offB(); }
  });

  it("rejects foreign, stale, acknowledgment-only and closed callbacks without issuing reads", async () => {
    vi.useFakeTimers();
    const timingLog = vi.spyOn(console, "info").mockImplementation(() => {});
    const source = privateWakeFixture();
    const client = recorder();
    let reads = 0;
    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 10_000,
      commandQueueObservationPollMs: 1_000,
      fetchHandler: async (incoming) => {
        if (new URL(incoming.url).searchParams.has("eventsAfter")) {
          return Response.json({ events: [], latestSeq: 7, nextSeq: 7 });
        }
        reads++;
        return Response.json(snapshot(observation("nativeOpen", 1)));
      },
    });
    const off = hub.subscribe(request(), target, client.handlers);
    await vi.advanceTimersByTimeAsync(0);
    const initial = reads;
    source.send({ ...wake(), sessionId: "s_foreign" });
    source.send({ ...wake(), observation: { ...wake().observation, sessionId: "s_foreign" } });
    source.send(wake(99, "FOREIGN"));
    source.send(wake(1));
    source.send({ ...wake(), t: "input.ok" });
    source.send({ ...wake(), observation: { ...wake().observation, revision: Number.MAX_SAFE_INTEGER + 1 } });
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(initial);
    expect(client.snapshots.at(-1)?.observation.state).toBe("nativeOpen");
    off();
    const subscription = source.subscriptions[0];
    if (!subscription) throw new Error("expected the observation subscription to be registered");
    expect(subscription.closed).toBe(true);
    source.send(wake(2));
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(initial);
    expect(timingLog).not.toHaveBeenCalled();
  });

  it("treats the native frame only as a wake and retains newer authoritative open proof", async () => {
    vi.useFakeTimers();
    const timingLog = vi.spyOn(console, "info").mockImplementation(() => {});
    const source = privateWakeFixture();
    const client = recorder();
    let reads = 0;
    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 10_000,
      commandQueueObservationPollMs: 1_000,
      fetchHandler: async (incoming) => {
        if (new URL(incoming.url).searchParams.has("eventsAfter")) {
          return Response.json({ events: [], latestSeq: 7, nextSeq: 7 });
        }
        reads++;
        return Response.json(snapshot(observation("nativeOpen", reads === 1 ? 1 : 3)));
      },
    });
    const off = hub.subscribe(request(), target, client.handlers);
    try {
      await vi.advanceTimersByTimeAsync(0);
      source.send(wake(2));
      await vi.advanceTimersByTimeAsync(0);
      expect(reads).toBe(2);
      expect(client.snapshots.at(-1)).toMatchObject({
        turnActive: true, observation: observation("nativeOpen", 3),
      });
      const count = client.snapshots.length;
      source.send(wake(2));
      await vi.advanceTimersByTimeAsync(0);
      expect(reads).toBe(2);
      expect(client.snapshots).toHaveLength(count);
      expect(timingLog).not.toHaveBeenCalled();
    } finally { off(); }
  });

  it("discards an authoritative refresh that finishes after the exact subscriber closes", async () => {
    vi.useFakeTimers();
    const source = privateWakeFixture();
    const client = recorder();
    let reads = 0;
    let finish!: (response: Response) => void;
    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 10_000,
      fetchHandler: async (incoming) => {
        if (new URL(incoming.url).searchParams.has("eventsAfter")) {
          return Response.json({ events: [], latestSeq: 7, nextSeq: 7 });
        }
        if (++reads === 1) return Response.json(snapshot(observation("nativeOpen", 1)));
        return new Promise<Response>((resolve) => { finish = resolve; });
      },
    });
    const off = hub.subscribe(request(), target, client.handlers);
    await vi.advanceTimersByTimeAsync(0);
    source.send(wake(2));
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(2);
    const count = client.snapshots.length;
    off();
    finish(Response.json(snapshot(observation("verifiedIdle", 2))));
    await vi.advanceTimersByTimeAsync(0);
    expect(client.snapshots).toHaveLength(count);
  });

  it("preserves a caller action/trace ID in stopId correlation metadata", async () => {
    vi.useFakeTimers();
    const timingLog = vi.spyOn(console, "info").mockImplementation(() => {});
    const source = privateWakeFixture();
    const client = recorder();
    let proof = observation("nativeOpen", 1);
    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 10_000,
      fetchHandler: async (incoming) => {
        if (new URL(incoming.url).searchParams.has("eventsAfter")) {
          return Response.json({ events: [], latestSeq: 7, nextSeq: 7 });
        }
        return Response.json(snapshot(proof));
      },
    });
    const off = hub.subscribe(request(), target, client.handlers);
    try {
      await vi.advanceTimersByTimeAsync(0);
      proof = observation("verifiedIdle", 2);
      source.send({ ...wake(), stopId: "tr_single_action_id_01" });
      await vi.advanceTimersByTimeAsync(0);
      const timing = timingLog.mock.calls.map(([line]) => JSON.parse(String(line)));
      expect(timing).toHaveLength(1);
      expect(timing[0]).toMatchObject({
        phase: "stop.gateway_verified_idle_snapshot_push",
        stop_id: "tr_single_action_id_01",
      });
    } finally { off(); }
  });
});
