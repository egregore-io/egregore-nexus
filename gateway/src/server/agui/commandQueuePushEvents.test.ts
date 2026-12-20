// @vitest-environment node
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { CommandQueueHub } from "./ws.mjs";
import {
  createManifestDaemonPushConnection,
  type DaemonPushConnection,
} from "./daemonPushRelay.mjs";

function queuePushFixture(initialSupported = true) {
  let queueEventsSupported = initialSupported;
  let turnObservationSupported = initialSupported;
  const listeners = new Set<{
    onChanged?: (frame: { t: "queue.changed"; latestSeq: number }) => void;
    onReady?: (info: { queueEventsSupported: boolean; turnObservationSupported: boolean }) => void;
    onDisconnected?: () => void;
  }>();

  const subListeners = new Set<(frame: unknown) => void>();

  const connection: DaemonPushConnection = {
    ready: Promise.resolve(),
    get queueEventsSupported() {
      return queueEventsSupported;
    },
    get turnObservationSupported() {
      return turnObservationSupported;
    },
    subscribe(_sub, handlers) {
      subListeners.add(handlers.onFrame);
      return () => {
        subListeners.delete(handlers.onFrame);
      };
    },
    subscribeQueueEvents(handlers) {
      listeners.add(handlers);
      return () => {
        listeners.delete(handlers);
      };
    },
    close() {},
  };

  return {
    connector: () => connection,
    listenerCount: () => listeners.size,
    pushObservation(frame: unknown) {
      for (const fn of [...subListeners]) {
        fn(frame);
      }
    },
    pushChanged(latestSeq: number) {
      for (const h of [...listeners]) {
        h.onChanged?.({ t: "queue.changed", latestSeq });
      }
    },
    disconnect() {
      queueEventsSupported = false;
      turnObservationSupported = false;
      for (const h of [...listeners]) {
        h.onDisconnected?.();
      }
    },
    reconnect(supported = true) {
      queueEventsSupported = supported;
      turnObservationSupported = supported;
      for (const h of [...listeners]) {
        h.onReady?.({
          queueEventsSupported: supported,
          turnObservationSupported: supported,
        });
      }
    },
  };
}

function writeLengthPrefixedFrame(socket: import("node:net").Socket, frame: unknown) {
  const payload = Buffer.from(JSON.stringify(frame), "utf8");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  socket.write(Buffer.concat([header, payload]));
}

const target = { agentId: "a_push", expectedSessionId: "s_push" };
const makeRequest = () => new Request("http://localhost/api/agui/ws");

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("daemon push events replace local.sessionQueue.read polling", () => {
  it("eliminates 100ms eventsAfter polling when connected to queueEvents push, wakes on queue.changed, and ignores stale seqs", async () => {
    vi.useFakeTimers();
    const source = queuePushFixture(true);
    const eventCursors: number[] = [];
    const transitions: unknown[] = [];
    const snapshots: unknown[] = [];
    let latestSeq = 7;
    let pendingEvents: Array<Record<string, unknown>> = [];

    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 100,
      commandQueueObservationPollMs: 1_000,
      fetchHandler: async (incoming) => {
        const url = new URL(incoming.url);
        if (url.searchParams.has("eventsAfter")) {
          const after = Number(url.searchParams.get("eventsAfter"));
          eventCursors.push(after);
          const matching = pendingEvents.filter((ev) => Number(ev.seq) > after);
          return Response.json({
            events: matching,
            nextSeq: latestSeq,
            latestSeq,
            gap: false,
          });
        }
        return Response.json({
          sessionId: "s_push",
          seq: latestSeq,
          commands: [],
          turnActive: false,
        });
      },
    });

    const off = hub.subscribe(makeRequest(), target, {
      onSnapshot: (s) => snapshots.push(s),
      onTransition: (t) => transitions.push(t),
      onError: vi.fn(),
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(snapshots).toHaveLength(1);
      expect(source.listenerCount()).toBe(1);

      // Advance 60 full seconds while idle: ZERO eventsAfter polls (was 600 at 100ms!).
      await vi.advanceTimersByTimeAsync(60_000);
      expect(eventCursors).toEqual([]);

      // Daemon pushes queue.changed { latestSeq: 8 } -> immediate single eventsAfter=7 read.
      latestSeq = 8;
      pendingEvents = [
        { seq: 8, sessionId: "s_push", commandId: "c_1", state: "claimed", revision: 2 },
      ];
      source.pushChanged(8);
      await vi.advanceTimersByTimeAsync(0);
      expect(eventCursors).toEqual([7]);
      expect(transitions).toHaveLength(1);

      // Stale / duplicate queue.changed (seq <= 8) triggers ZERO reads.
      source.pushChanged(8);
      source.pushChanged(5);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(eventCursors).toEqual([7]);
    } finally {
      off();
    }
    // Unsubscribing the last subscriber releases the hub's push listener cleanly.
    expect(source.listenerCount()).toBe(0);
  });

  it("catches up a queue.changed event that arrived during hydration and falls back only while disconnected", async () => {
    vi.useFakeTimers();
    const source = queuePushFixture(true);
    const eventCursors: number[] = [];
    const transitions: unknown[] = [];
    let releaseHydrate!: () => void;
    let snapshotCalls = 0;
    let latestSeq = 10;
    const allEvents: Array<Record<string, unknown>> = [
      { seq: 11, sessionId: "s_push", commandId: "c_11", state: "claimed", revision: 2 },
    ];

    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 250,
      fetchHandler: async (incoming) => {
        const url = new URL(incoming.url);
        if (url.searchParams.has("eventsAfter")) {
          const after = Number(url.searchParams.get("eventsAfter"));
          eventCursors.push(after);
          return Response.json({
            events: allEvents.filter((ev) => Number(ev.seq) > after),
            nextSeq: latestSeq,
            latestSeq,
            gap: false,
          });
        }
        snapshotCalls += 1;
        if (snapshotCalls === 1) {
          await new Promise<void>((resolve) => {
            releaseHydrate = resolve;
          });
        }
        return Response.json({
          sessionId: "s_push",
          seq: snapshotCalls === 1 ? 10 : latestSeq,
          commands: [],
          turnActive: false,
        });
      },
    });

    const off = hub.subscribe(makeRequest(), target, {
      onSnapshot: vi.fn(),
      onTransition: (t) => transitions.push(t),
      onError: vi.fn(),
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      // Push arrives BEFORE initial hydration finishes!
      latestSeq = 11;
      source.pushChanged(11);
      releaseHydrate();
      await vi.advanceTimersByTimeAsync(0);

      // Reconcile immediately caught up to seq 11 with 1 call, then stays completely silent.
      expect(eventCursors).toEqual([10]);
      expect(transitions).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(5_000);
      expect(eventCursors).toEqual([10]);

      // Disconnect: justified fallback poll activates while disconnected.
      source.disconnect();
      await vi.advanceTimersByTimeAsync(600);
      const countAfterDisconnect = eventCursors.length;
      expect(countAfterDisconnect).toBeGreaterThanOrEqual(2);

      // Reconnect with queueEvents=true: does ONE catch-up read, then returns to 0 polling!
      latestSeq = 12;
      allEvents.push({
        seq: 12,
        sessionId: "s_push",
        commandId: "c_11",
        state: "completed",
        revision: 3,
      });
      source.reconnect(true);
      await vi.advanceTimersByTimeAsync(0);
      const countAfterReconnect = eventCursors.length;
      expect(countAfterReconnect).toBe(countAfterDisconnect + 1);
      expect(transitions).toHaveLength(2);

      await vi.advanceTimersByTimeAsync(30_000);
      expect(eventCursors).toHaveLength(countAfterReconnect);
    } finally {
      off();
    }
  });

  it("backs off on transient eventsAfter failure in push mode and returns to zero polling upon recovery", async () => {
    vi.useFakeTimers();
    const source = queuePushFixture(true);
    let eventCalls = 0;
    let failNext = true;
    const onError = vi.fn();
    const onRestored = vi.fn();

    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 100,
      fetchHandler: async (incoming) => {
        const url = new URL(incoming.url);
        if (url.searchParams.has("eventsAfter")) {
          eventCalls += 1;
          if (failNext) {
            failNext = false;
            return new Response(JSON.stringify({ error: "transient" }), { status: 503 });
          }
          return Response.json({
            events: [{ seq: 2, sessionId: "s_push", commandId: "c_2", state: "claimed", revision: 2 }],
            nextSeq: 2,
            latestSeq: 2,
            gap: false,
          });
        }
        return Response.json({ sessionId: "s_push", seq: 1, commands: [], turnActive: false });
      },
    });

    const off = hub.subscribe(makeRequest(), target, {
      onSnapshot: vi.fn(),
      onTransition: vi.fn(),
      onError,
      onRestored,
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      source.pushChanged(2);
      await vi.advanceTimersByTimeAsync(0);
      expect(eventCalls).toBe(1);
      expect(onError).toHaveBeenCalledTimes(1);

      // Must NOT tight-spin at 100ms — waits at least 1000ms backoff before retry.
      await vi.advanceTimersByTimeAsync(500);
      expect(eventCalls).toBe(1);

      await vi.advanceTimersByTimeAsync(600);
      expect(eventCalls).toBe(2);
      expect(onRestored).toHaveBeenCalledWith(2);

      // After recovery, zero further polling!
      await vi.advanceTimersByTimeAsync(30_000);
      expect(eventCalls).toBe(2);
    } finally {
      off();
    }
  });

  it("DaemonPushConnection negotiates queueEvents capability in ready and routes queue.changed over Unix socket", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "t1868-queue-push-"));
    const sockPath = path.join(dir, "gateway-stream.sock");
    const manifestPath = path.join(dir, "gateway-stream-endpoint.json");
    const prevHome = process.env.NEXUS_HOME;
    process.env.NEXUS_HOME = dir;

    let serverSocket: import("node:net").Socket | undefined;
    const server = createServer((socket) => {
      serverSocket = socket;
      socket.once("data", () => {
        writeLengthPrefixedFrame(socket, {
          t: "ready",
          version: 1,
          daemonBootId: "boot_push_test",
          resume: "store",
          catchupBoundary: true,
          turnObservation: true,
          queueEvents: true,
        });
      });
    });

    try {
      await new Promise<void>((resolve) => server.listen(sockPath, resolve));
      writeFileSync(
        manifestPath,
        JSON.stringify({
          version: 1,
          path: sockPath,
          token: "tok-push",
          daemonBootId: "boot_push_test",
          createdAt: Date.now(),
        }),
      );

      const conn = createManifestDaemonPushConnection();
      expect(conn).toBeDefined();
      const readyEvents: Array<{ queueEventsSupported: boolean; turnObservationSupported: boolean }> = [];
      const changedSeqs: number[] = [];
      let disconnected = 0;

      const off = conn!.subscribeQueueEvents!({
        onReady: (info) => readyEvents.push(info),
        onChanged: (frame) => changedSeqs.push(frame.latestSeq),
        onDisconnected: () => {
          disconnected += 1;
        },
      });
      await conn!.ready;

      expect(conn!.queueEventsSupported).toBe(true);
      expect(readyEvents).toEqual([
        { queueEventsSupported: true, turnObservationSupported: true },
      ]);

      writeLengthPrefixedFrame(serverSocket!, { t: "queue.changed", latestSeq: 42 });
      await vi.waitFor(() => expect(changedSeqs).toEqual([42]));

      serverSocket!.destroy();
      await vi.waitFor(() => expect(disconnected).toBeGreaterThanOrEqual(1));
      expect(conn!.queueEventsSupported).toBe(false);

      off();
      conn!.close();
    } finally {
      if (prevHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = prevHome;
      server.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("drains multi-page eventsAfter catch-up on reconnect with lastSeenPushSeq=0 and zero further pushes", async () => {
    vi.useFakeTimers();
    const source = queuePushFixture(true);
    const eventCursors: number[] = [];
    const transitions: Array<Record<string, unknown>> = [];
    const backlog: Array<Record<string, unknown>> = [
      { seq: 2, sessionId: "s_push", commandId: "c_2", state: "claimed", revision: 2 },
      { seq: 3, sessionId: "s_push", commandId: "c_2", state: "started", revision: 3 },
      { seq: 4, sessionId: "s_push", commandId: "c_2", state: "completed", revision: 4 },
      { seq: 5, sessionId: "s_push", commandId: "c_3", state: "claimed", revision: 2 },
      { seq: 6, sessionId: "s_push", commandId: "c_3", state: "completed", revision: 3 },
      { seq: 7, sessionId: "s_push", commandId: "c_4", state: "completed", revision: 2 },
    ];
    let backlogAvailable = false;

    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 250,
      fetchHandler: async (incoming) => {
        const url = new URL(incoming.url);
        if (url.searchParams.has("eventsAfter")) {
          const after = Number(url.searchParams.get("eventsAfter"));
          eventCursors.push(after);
          if (!backlogAvailable) {
            return Response.json({ events: [], nextSeq: 1, latestSeq: 1, gap: false });
          }
          // Return at most 2 events per page (multi-page catch-up: 1->3, 3->5, 5->7).
          const remaining = backlog.filter((ev) => Number(ev.seq) > after);
          const page = remaining.slice(0, 2);
          const nextSeq = page.length > 0 ? Number(page[page.length - 1]!.seq) : 7;
          return Response.json({ events: page, nextSeq, latestSeq: 7, gap: false });
        }
        return Response.json({ sessionId: "s_push", seq: 1, commands: [], turnActive: false });
      },
    });

    const off = hub.subscribe(makeRequest(), target, {
      onSnapshot: vi.fn(),
      onTransition: (t) => transitions.push(t as Record<string, unknown>),
      onError: vi.fn(),
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(eventCursors).toEqual([]);

      // Simulate reconnect (which resets lastSeenPushSeq=0) with a 3-page backlog and ZERO pushes!
      backlogAvailable = true;
      source.reconnect(true);
      await vi.advanceTimersByTimeAsync(10);

      expect(eventCursors).toEqual([1, 3, 5]);
      expect(transitions.map((t) => t.seq)).toEqual([2, 3, 4, 5, 6, 7]);

      // Once caught up to latestSeq=7, zero further polling!
      await vi.advanceTimersByTimeAsync(30_000);
      expect(eventCursors).toEqual([1, 3, 5]);
    } finally {
      off();
    }
  });

  it("retries a verifiedIdle observation wake after transient 503 with bounded backoff and no further pushes", async () => {
    vi.useFakeTimers();
    const source = queuePushFixture(true);
    const snapshots: Array<Record<string, unknown>> = [];
    const onError = vi.fn();
    const onRestored = vi.fn();
    let snapshotCalls = 0;
    let eventCalls = 0;
    let failuresRemaining = 2;

    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 100,
      commandQueueObservationPollMs: 1_000,
      fetchHandler: async (incoming) => {
        const url = new URL(incoming.url);
        if (url.searchParams.has("eventsAfter")) {
          eventCalls += 1;
          return Response.json({ events: [], nextSeq: 7, latestSeq: 7, gap: false });
        }
        snapshotCalls += 1;
        if (snapshotCalls === 1) {
          return Response.json({
            sessionId: "s_push",
            seq: 7,
            commands: [],
            observation: {
              sessionId: "s_push",
              state: "nativeOpen",
              owner: "A",
              revision: 1,
              steerCapability: "none",
            },
          });
        }
        if (failuresRemaining > 0) {
          failuresRemaining -= 1;
          return new Response(JSON.stringify({ error: "transient 503" }), { status: 503 });
        }
        return Response.json({
          sessionId: "s_push",
          seq: 7,
          commands: [],
          observation: {
            sessionId: "s_push",
            state: "verifiedIdle",
            owner: "A",
            revision: 2,
            steerCapability: "none",
          },
        });
      },
    });

    const off = hub.subscribe(makeRequest(), target, {
      onSnapshot: (s) => snapshots.push(s as Record<string, unknown>),
      onTransition: vi.fn(),
      onError,
      onRestored,
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(snapshotCalls).toBe(1);
      expect(snapshots[0]?.turnActive).toBe(true);

      // Push ONE verifiedIdle wake; no further pushes ever arrive.
      source.pushObservation({
        t: "turn.observation",
        sessionId: "s_push",
        observation: {
          sessionId: "s_push",
          state: "verifiedIdle",
          owner: "A",
          revision: 2,
          steerCapability: "none",
        },
      });
      await vi.advanceTimersByTimeAsync(0);
      // First authoritative refresh failed with 503.
      expect(snapshotCalls).toBe(2);
      expect(onError).toHaveBeenCalledTimes(1);

      // Must NOT tight-spin before 1000ms backoff.
      await vi.advanceTimersByTimeAsync(500);
      expect(snapshotCalls).toBe(2);

      // Retry #1 at 1000ms fails with 503 -> backs off to 2000ms.
      await vi.advanceTimersByTimeAsync(600);
      expect(snapshotCalls).toBe(3);

      await vi.advanceTimersByTimeAsync(1_500);
      expect(snapshotCalls).toBe(3);

      // Retry #2 at 2000ms succeeds -> delivers verifiedIdle snapshot and restores!
      await vi.advanceTimersByTimeAsync(600);
      expect(snapshotCalls).toBe(4);
      expect(snapshots.at(-1)).toMatchObject({
        turnActive: false,
        observation: { state: "verifiedIdle", owner: "A", revision: 2 },
      });
      expect(onRestored).toHaveBeenCalledWith(7);
      expect(eventCalls).toBe(0);

      // After recovery, zero further reads!
      await vi.advanceTimersByTimeAsync(30_000);
      expect(snapshotCalls).toBe(4);
      expect(eventCalls).toBe(0);
    } finally {
      off();
    }
  });

  it("caps observation wake retries when 503 persists indefinitely under active push", async () => {
    vi.useFakeTimers();
    const source = queuePushFixture(true);
    let snapshotCalls = 0;

    const hub = new CommandQueueHub({
      commandQueueObservationConnector: source.connector,
      commandQueueEventPollMs: 100,
      commandQueueObservationPollMs: 1_000,
      fetchHandler: async (incoming) => {
        if (new URL(incoming.url).searchParams.has("eventsAfter")) {
          return Response.json({ events: [], nextSeq: 7, latestSeq: 7, gap: false });
        }
        snapshotCalls += 1;
        if (snapshotCalls === 1) {
          return Response.json({
            sessionId: "s_push",
            seq: 7,
            commands: [],
            observation: {
              sessionId: "s_push",
              state: "nativeOpen",
              owner: "A",
              revision: 1,
              steerCapability: "none",
            },
          });
        }
        return new Response(JSON.stringify({ error: "persistent 503" }), { status: 503 });
      },
    });

    const off = hub.subscribe(makeRequest(), target, {
      onSnapshot: vi.fn(),
      onTransition: vi.fn(),
      onError: vi.fn(),
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      source.pushObservation({
        t: "turn.observation",
        sessionId: "s_push",
        observation: {
          sessionId: "s_push",
          state: "verifiedIdle",
          owner: "A",
          revision: 2,
          steerCapability: "none",
        },
      });
      // Advance 2 minutes: bounded retry stops after 6 retries (1 hydrate + 1 initial + 6 retries = 8 total).
      await vi.advanceTimersByTimeAsync(120_000);
      expect(snapshotCalls).toBe(8);
    } finally {
      off();
    }
  });
});
