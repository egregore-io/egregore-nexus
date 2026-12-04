import { describe, expect, it, vi } from "vitest";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  createDaemonPushAgentSessionRelay,
  createDaemonPushDeveloperEventSource,
  resetSharedDaemonPushConnectorForTests,
  sharedDaemonPushConnector,
  type DaemonPushConnector,
} from "@server/agui/daemonPushRelay.mjs";
import {
  createStoreBackedAgentSessionRelay,
  type StreamStoreDoorbell,
} from "@server/agui/streamStoreRelay";
import { createClient } from "@libsql/client";
import { removeTempPath } from "../../test/removeTempPath";
import { SessionFanoutHub, type SessionFanoutFrame } from "@server/stream/sessionFanout";

async function waitFor(predicate: () => boolean, timeoutMs = 300): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error("timed out waiting for predicate");
}

function manualDoorbell(): StreamStoreDoorbell & { ring(): void } {
  const listeners = new Set<() => void>();
  return {
    subscribe(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    close() {
      listeners.clear();
    },
    ring() {
      for (const listener of [...listeners]) listener();
    },
  };
}

function writeFramedJson(socket: Socket, value: unknown): void {
  const payload = Buffer.from(JSON.stringify(value), "utf8");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  socket.write(Buffer.concat([header, payload]));
}

async function startPushFixture(
  path: string,
  onFrame: (frame: Record<string, unknown>, socket: Socket) => void,
): Promise<{ server: Server; sockets: Set<Socket>; close(): Promise<void> }> {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    let buffer = Buffer.alloc(0);
    socket.on("close", () => sockets.delete(socket));
    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 4) {
        const length = buffer.readUInt32BE(0);
        if (buffer.length < length + 4) return;
        const payload = buffer.subarray(4, length + 4);
        buffer = buffer.subarray(length + 4);
        onFrame(JSON.parse(payload.toString("utf8")), socket);
      }
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(path, resolve);
  });
  return {
    server,
    sockets,
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      if (process.platform !== "win32") await rm(path, { force: true });
    },
  };
}

function fixtureSocketPath(dir: string, label: string): string {
  if (process.platform === "win32") {
    return `\\\\.\\pipe\\nexus-gateway-${process.pid}-${label}`;
  }
  return join(dir, `${label}.sock`);
}

async function initStreamStore(path: string) {
  const client = createClient({ url: `file:${path}` });
  await client.batch([
    `CREATE TABLE stream_events (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      session_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      data TEXT NOT NULL,
      created_at INTEGER NOT NULL
    )`,
    "CREATE INDEX idx_stream_events_session_id ON stream_events(session_id, id)",
  ]);
  return client;
}

describe("daemon push relay", () => {
  it("stamps fanout cursors with the daemon boot id from the ready handshake", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-fanout-boot-"));
    const socketPath = fixtureSocketPath(dir, "boot-cursor");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    const frames: SessionFanoutFrame[] = [];
    const hub = new SessionFanoutHub();

    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t !== "hello") return;
        writeFramedJson(socket, {
          t: "ready",
          version: 1,
          daemonBootId: "boot-exact",
          resume: "store",
        });
        writeFramedJson(socket, {
          t: "agent.update",
          sessionId: "s_alpha",
          streamEventId: 7,
          kind: "text",
          data: { text: "hello" },
        });
      });
      await writeFile(
        manifest,
        JSON.stringify({
          path: socketPath,
          token: "token",
          daemonBootId: "boot-manifest-stale",
        }),
      );
      resetSharedDaemonPushConnectorForTests();

      const subscription = hub.subscribe("s_alpha", {
        view: "nexus",
        onFrame(frame) {
          frames.push(frame);
        },
      });
      await subscription.ready;
      await waitFor(() => frames.length === 1, 1_000);

      const payload = JSON.parse(Buffer.from(frames[0]!.cursor, "base64url").toString("utf8"));
      expect(frames[0]).toMatchObject({ epoch: "boot-exact", id: 7 });
      expect(payload).toEqual({ v: 1, daemonBootId: "boot-exact", id: 7 });
      subscription.close();
    } finally {
      hub.close();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("emits daemon-pushed agent updates as normal WsEvents", async () => {
    let onFrame: ((frame: unknown) => void) | undefined;
    const connector: DaemonPushConnector = () => {
      return {
        ready: Promise.resolve(),
        subscribe(_subscription, handlers) {
          onFrame = handlers.onFrame;
          return () => {};
        },
        close() {},
      };
    };
    const events: unknown[] = [];

    const relay = createDaemonPushAgentSessionRelay("s_alpha", {
      connector,
      afterId: 41,
    })({
      onEvent(event) {
        events.push(event);
      },
    });
    await relay.ready;
    onFrame?.({
      t: "agent.update",
      sessionId: "s_alpha",
      streamEventId: 42,
      kind: "text",
      data: { text: "hello", streamEventId: 42 },
    });

    expect(events).toEqual([
      {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "text",
        data: { text: "hello", streamEventId: 42 },
      },
    ]);
    relay.close();
  });

  it("emits daemon-pushed developer events for the matching topic", async () => {
    let onFrame: ((frame: unknown) => void) | undefined;
    let subscribed: unknown;
    const connector: DaemonPushConnector = () => {
      return {
        ready: Promise.resolve(),
        subscribe(subscription, handlers) {
          subscribed = subscription;
          onFrame = handlers.onFrame;
          return () => {};
        },
        close() {},
      };
    };
    const events: unknown[] = [];

    const source = createDaemonPushDeveloperEventSource("s_alpha", { connector });
    source?.subscribe("sys.agent.alpha.tool_call", 7, {
      onEvent(event) {
        events.push(event);
      },
    });
    onFrame?.({
      t: "developer.event",
      sessionId: "s_alpha",
      event: {
        kind: "tool_call",
        topic: "sys.agent.alpha.tool_call",
        seq: 8,
        ts: 1783300000000,
        agent: "alpha",
        sessionId: "s_alpha",
        tool: "Read",
        phase: "pre",
        ok: true,
      },
    });
    onFrame?.({
      t: "developer.event",
      sessionId: "s_alpha",
      event: {
        kind: "tool_call",
        topic: "sys.agent.other.tool_call",
        seq: 9,
        ts: 1783300000001,
        agent: "other",
        sessionId: "s_alpha",
        tool: "Read",
        phase: "pre",
        ok: true,
      },
    });

    expect(subscribed).toEqual({
      lane: "developer_event",
      sessionId: "s_alpha",
      afterId: 7,
    });
    expect(events).toEqual([
      {
        kind: "tool_call",
        topic: "sys.agent.alpha.tool_call",
        seq: 8,
        ts: 1783300000000,
        agent: "alpha",
        sessionId: "s_alpha",
        tool: "Read",
        phase: "pre",
        ok: true,
      },
    ]);
  });

  it("rereads the boot manifest and resubscribes after the daemon socket closes", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-daemon-reconnect-"));
    const socketA = fixtureSocketPath(dir, "boot-a");
    const socketB = fixtureSocketPath(dir, "boot-b");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const events: Array<Record<string, unknown>> = [];
    const secondSubscriberEvents: Array<Record<string, unknown>> = [];
    let upstreamSubscribeCount = 0;
    let first: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let second: Awaited<ReturnType<typeof startPushFixture>> | undefined;

    try {
      process.env.NEXUS_HOME = dir;
      first = await startPushFixture(socketA, (frame, socket) => {
        if (frame.t === "subscribe") upstreamSubscribeCount += 1;
        if (frame.t !== "hello") return;
        hellos.push(frame);
        writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-a", resume: "store" });
        writeFramedJson(socket, {
          t: "developer.event",
          sessionId: "fleet",
          event: {
            kind: "agent_lifecycle",
            topic: "sys.fleet.status",
            seq: 1,
            ts: 1,
            sessionId: "fleet",
            lifecycle: "resync",
            data: { reason: "subscribe", source: "members", boot: "a" },
          },
        });
        // Leave an incomplete old-socket header behind. Reconnect must discard it before parsing
        // the replacement endpoint's first frame.
        socket.write(Buffer.from([0, 0]));
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketA, token: "token-a", daemonBootId: "boot-a" }),
      );
      resetSharedDaemonPushConnectorForTests();
      const source = createDaemonPushDeveloperEventSource("fleet");
      expect(source).toBeDefined();
      source?.subscribe("sys.fleet.status", 0, {
        onEvent(event) {
          events.push(event as unknown as Record<string, unknown>);
        },
      });
      await waitFor(() => events.some((event) => event.lifecycle === "resync"), 1_000);
      const firstSubscriberCount = events.length;
      source?.subscribe("sys.fleet.status", 999, {
        onEvent(event) {
          secondSubscriberEvents.push(event as unknown as Record<string, unknown>);
        },
      });
      await waitFor(() => secondSubscriberEvents.length === 1, 1_000);
      expect(secondSubscriberEvents[0]).toMatchObject({ lifecycle: "resync", seq: 1 });
      expect(events).toHaveLength(firstSubscriberCount);
      expect(upstreamSubscribeCount).toBe(0);

      second = await startPushFixture(socketB, (frame, socket) => {
        if (frame.t !== "hello") return;
        hellos.push(frame);
        writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-b", resume: "store" });
        writeFramedJson(socket, {
          t: "developer.event",
          sessionId: "fleet",
          event: {
            kind: "agent_lifecycle",
            topic: "sys.fleet.status",
            seq: 1,
            ts: 2,
            sessionId: "fleet",
            lifecycle: "resync",
            data: { reason: "subscribe", source: "members", boot: "b" },
          },
        });
        writeFramedJson(socket, {
          t: "developer.event",
          sessionId: "fleet",
          event: {
            kind: "agent_lifecycle",
            topic: "sys.fleet.status",
            seq: 2,
            ts: 3,
            sessionId: "s_demoa",
            lifecycle: "status",
            data: { presence: "online", paused: false },
          },
        });
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketB, token: "token-b", daemonBootId: "boot-b" }),
      );
      await first.close();
      first = undefined;

      await waitFor(
        () => events.some((event) => (event.data as { boot?: string } | undefined)?.boot === "b"),
        2_000,
      );
      expect(hellos).toHaveLength(2);
      expect(hellos[1]).toMatchObject({
        t: "hello",
        token: "token-b",
        subscriptions: [{ lane: "developer_event", sessionId: "fleet", afterId: 1 }],
      });
      expect(events.at(-1)).toMatchObject({
        lifecycle: "status",
        sessionId: "s_demoa",
        data: { presence: "online", paused: false },
      });
    } finally {
      resetSharedDaemonPushConnectorForTests();
      await first?.close();
      await second?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("resumes agent delivery from the latest acknowledged cursor after an endpoint reconnect", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-agent-reconnect-"));
    const socketA = fixtureSocketPath(dir, "endpoint-a");
    const socketB = fixtureSocketPath(dir, "endpoint-b");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const events: Array<Record<string, unknown>> = [];
    let first: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let second: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let relay: ReturnType<ReturnType<typeof createDaemonPushAgentSessionRelay>> | undefined;

    try {
      process.env.NEXUS_HOME = dir;
      first = await startPushFixture(socketA, (frame, socket) => {
        if (frame.t !== "hello") return;
        hellos.push(frame);
        writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-same", resume: "store" });
        writeFramedJson(socket, {
          t: "agent.update",
          sessionId: "s_alpha",
          streamEventId: 42,
          kind: "text",
          data: { text: "first" },
        });
        socket.write(Buffer.from([0, 0]));
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketA, token: "token-a", daemonBootId: "boot-same" }),
      );
      resetSharedDaemonPushConnectorForTests();
      relay = createDaemonPushAgentSessionRelay("s_alpha", {
        connector: sharedDaemonPushConnector,
      })({
        onEvent(event) {
          events.push(event as unknown as Record<string, unknown>);
        },
      });
      await relay.ready;
      await waitFor(
        () => events.some((event) => (event.data as { streamEventId?: number }).streamEventId === 42),
        1_000,
      );

      second = await startPushFixture(socketB, (frame, socket) => {
        if (frame.t !== "hello") return;
        hellos.push(frame);
        writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-same", resume: "store" });
        writeFramedJson(socket, {
          t: "agent.update",
          sessionId: "s_alpha",
          streamEventId: 42,
          kind: "text",
          data: { text: "replayed overlap" },
        });
        writeFramedJson(socket, {
          t: "agent.update",
          sessionId: "s_alpha",
          streamEventId: 43,
          kind: "text",
          data: { text: "second" },
        });
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketB, token: "token-b", daemonBootId: "boot-same" }),
      );
      await first.close();
      first = undefined;

      await waitFor(
        () => events.some((event) => (event.data as { streamEventId?: number }).streamEventId === 43),
        2_000,
      );
      expect(hellos).toHaveLength(2);
      expect(hellos[1]).toMatchObject({
        t: "hello",
        token: "token-b",
        subscriptions: [{ lane: "agent", sessionId: "s_alpha", afterId: 42 }],
      });
      expect(events.at(-1)).toMatchObject({
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "text",
        data: { text: "second", streamEventId: 43 },
      });
      expect(
        events.map((event) => (event.data as { streamEventId?: number }).streamEventId),
      ).toEqual([42, 43]);
    } finally {
      relay?.close();
      resetSharedDaemonPushConnectorForTests();
      await first?.close();
      await second?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("keeps the store fallback path live after a daemon push gap", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-daemon-push-"));
    const path = join(dir, "nexus-stream.db");
    const db = await initStreamStore(path);
    const doorbell = manualDoorbell();
    let onFrame: ((frame: unknown) => void) | undefined;
    const connector: DaemonPushConnector = () => ({
      ready: Promise.resolve(),
      subscribe(_subscription, handlers) {
        onFrame = handlers.onFrame;
        return () => {};
      },
      close() {},
    });
    const events: Array<Record<string, unknown>> = [];
    const errors: unknown[] = [];

    const relay = createStoreBackedAgentSessionRelay("s_alpha", {
      storePath: path,
      doorbell,
      streamHeartbeatMs: 10_000,
      fallbackPollMs: 10_000,
      daemonPushConnector: connector,
    })({
      onEvent(event) {
        events.push(event as unknown as Record<string, unknown>);
      },
      onError(error) {
        errors.push(error);
      },
    });
    await relay.ready;

    await db.execute({
      sql:
        "INSERT INTO stream_events (session_id, kind, data, created_at) " +
        "VALUES (?, ?, ?, ?)",
      args: ["s_alpha", "text", JSON.stringify({ text: "from store" }), Date.now()],
    });

    onFrame?.({
      t: "gap",
      lane: "agent",
      sessionId: "s_alpha",
      afterId: 0,
      retry: "store",
    });
    doorbell.ring();

    await waitFor(() => events.some((event) => event.kind === "text"));
    expect(errors).toEqual([]);
    expect(events).toContainEqual({
      type: "agent.update",
      sessionId: "s_alpha",
      kind: "text",
      data: { text: "from store", streamEventId: 1 },
    });
    relay.close();
    db.close();
    await removeTempPath(dir, { recursive: true });
  });

  it("falls back to the store path when a stale daemon push endpoint fails to open", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-daemon-push-"));
    const path = join(dir, "nexus-stream.db");
    const db = await initStreamStore(path);
    const doorbell = manualDoorbell();
    const connector: DaemonPushConnector = () => ({
      ready: Promise.reject(new Error("stale gateway stream endpoint")),
      subscribe() {
        return () => {};
      },
      close() {},
    });
    const events: Array<Record<string, unknown>> = [];
    const errors: unknown[] = [];

    await db.execute({
      sql:
        "INSERT INTO stream_events (session_id, kind, data, created_at) " +
        "VALUES (?, ?, ?, ?)",
      args: ["s_alpha", "text", JSON.stringify({ text: "from stale fallback" }), Date.now()],
    });
    const relay = createStoreBackedAgentSessionRelay("s_alpha", {
      storePath: path,
      doorbell,
      streamHeartbeatMs: 10_000,
      fallbackPollMs: 10_000,
      daemonPushConnector: connector,
    })({
      onEvent(event) {
        events.push(event as unknown as Record<string, unknown>);
      },
      onError(error) {
        errors.push(error);
      },
    });

    await relay.ready;
    doorbell.ring();
    await waitFor(() => events.some((event) => event.kind === "text"));
    expect(errors).toEqual([]);
    expect(events).toContainEqual({
      type: "agent.update",
      sessionId: "s_alpha",
      kind: "text",
      data: { text: "from stale fallback", streamEventId: 1 },
    });
    relay.close();
    db.close();
    await removeTempPath(dir, { recursive: true });
  });

  it("advertises hook capabilities and returns concurrent results by correlation ID", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-hook-stream-"));
    const socketPath = fixtureSocketPath(dir, "hooks");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const results: Array<Record<string, unknown>> = [];
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let unregister = () => {};

    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t === "hello") {
          hellos.push(frame);
          writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-hooks", resume: "store" });
          for (const [correlationId, evaluationId] of [
            ["hc_first", "he_first"],
            ["hc_second", "he_second"],
          ]) {
            writeFramedJson(socket, {
              t: "hook.evaluate",
              evaluation: {
                correlationId,
                request: {
                  event: "before_send",
                  request: {
                    evaluationId,
                    message: {
                      sender: { name: "fixture-sender" },
                      target: { verb: "post", thread: "release" },
                      body: evaluationId,
                      mention: [],
                      metadata: {},
                    },
                  },
                },
              },
            });
          }
        } else if (frame.t === "hook.result") {
          results.push(frame);
        }
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketPath, token: "token", daemonBootId: "boot-hooks" }),
      );
      resetSharedDaemonPushConnectorForTests();
      const connection = sharedDaemonPushConnector();
      expect(connection?.registerHooks).toBeTypeOf("function");
      unregister = connection!.registerHooks!(
        {
          protocolVersion: 1,
          generation: "sha256:generation",
          events: ["before_send"],
        },
        async (request) => {
          if (request.event !== "before_send") throw new Error("unsupported event");
          if (request.request.evaluationId === "he_first") {
            await new Promise((resolve) => setTimeout(resolve, 20));
          }
          return {
            event: "before_send",
            result: {
              evaluationId: request.request.evaluationId,
              message: request.request.message,
              executedBy: [],
            },
          };
        },
      );
      await connection!.ready;
      await waitFor(() => results.length === 2, 1_000);

      expect(hellos[0]).toMatchObject({
        hooks: {
          protocolVersion: 1,
          generation: "sha256:generation",
          events: ["before_send"],
        },
      });
      expect(results.map((frame) => frame.correlationId)).toEqual(["hc_second", "hc_first"]);
      expect(results.every((frame) => frame.result && !frame.error)).toBe(true);
    } finally {
      unregister();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("replaces readiness when hooks require a capability-bearing reconnect", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-hook-readiness-"));
    const socketPath = fixtureSocketPath(dir, "hook-readiness");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    let secondSocket: Socket | undefined;
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let unregister = () => {};

    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t !== "hello") return;
        hellos.push(frame);
        if (hellos.length === 1) {
          writeFramedJson(socket, {
            t: "ready",
            version: 1,
            daemonBootId: "boot-before-hooks",
            resume: "store",
          });
        } else {
          secondSocket = socket;
        }
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketPath, token: "token", daemonBootId: "boot-hooks" }),
      );
      resetSharedDaemonPushConnectorForTests();
      const connection = sharedDaemonPushConnector();
      await connection!.ready;
      expect(hellos[0]).not.toHaveProperty("hooks");

      unregister = connection!.registerHooks!(
        {
          protocolVersion: 1,
          generation: "sha256:after-start",
          events: ["before_send"],
        },
        async (request) => {
          if (request.event !== "before_send") throw new Error("unsupported event");
          return {
            event: "before_send",
            result: {
              evaluationId: request.request.evaluationId,
              message: request.request.message,
              executedBy: [],
            },
          };
        },
      );
      const hooksReady = connection!.ready;
      let settled = false;
      void hooksReady.then(() => { settled = true; });
      await waitFor(() => hellos.length === 2, 1_000);
      await Promise.resolve();
      expect(settled).toBe(false);
      expect(hellos[1]).toMatchObject({
        hooks: { generation: "sha256:after-start", events: ["before_send"] },
      });

      writeFramedJson(secondSocket!, {
        t: "ready",
        version: 1,
        daemonBootId: "boot-with-hooks",
        resume: "store",
      });
      await hooksReady;
      expect(settled).toBe(true);
    } finally {
      unregister();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("does not emit unhandledRejection when registerHooks or registerAgentHook triggers re-hello before ready arrives", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-rehello-preready-"));
    const socketPath = fixtureSocketPath(dir, "rehello-preready");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let unregisterHooks = () => {};
    let unregisterAgentHook = () => {};
    const agentHookErrors: unknown[] = [];
    let agentHookReady = false;

    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t !== "hello") return;
        hellos.push(frame);
        // Intentionally hold the first socket BEFORE sending "ready" so registerAgentHook()
        // and registerHooks() destroy the in-flight socket to re-negotiate capabilities.
        if (hellos.length >= 2) {
          writeFramedJson(socket, {
            t: "ready",
            version: 1,
            daemonBootId: "boot-rehello",
            resume: "store",
          });
          writeFramedJson(socket, {
            t: "agent.hook.ready",
            protocol: "nexus.agent-hook/v1",
          });
        }
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketPath, token: "token", daemonBootId: "boot-rehello" }),
      );
      resetSharedDaemonPushConnectorForTests();
      const connection = sharedDaemonPushConnector()!;
      // Wait until the first TCP connection sent its initial hello (connected, but NOT ready yet).
      await waitFor(() => hellos.length === 1, 1_000);

      // Register both agent hook and message hooks BEFORE "ready" arrives, mirroring Gateway startup.
      unregisterAgentHook = connection.registerAgentHook!(
        () => {},
        (error) => { agentHookErrors.push(error); },
        () => { agentHookReady = true; },
      );
      unregisterHooks = connection.registerHooks!(
        {
          protocolVersion: 1,
          generation: "sha256:pre-ready",
          events: ["before_send"],
        },
        async (request) => {
          if (request.event !== "before_send") throw new Error("unsupported event");
          return {
            event: "before_send",
            result: {
              evaluationId: request.request.evaluationId,
              message: request.request.message,
              executedBy: [],
            },
          };
        },
      );

      await connection.ready;
      await waitFor(() => agentHookReady, 1_000);
      // Give Node a macrotask tick to surface any unhandledRejection events.
      await new Promise((resolve) => setTimeout(resolve, 30));

      expect(unhandled).toEqual([]);
      expect(hellos.length).toBeGreaterThanOrEqual(2);
      expect(hellos.at(-1)).toMatchObject({
        hooks: {
          protocolVersion: 1,
          generation: "sha256:pre-ready",
          events: expect.arrayContaining(["before_send", "agent.output"]),
        },
      });
    } finally {
      process.off("unhandledRejection", onUnhandled);
      unregisterHooks();
      unregisterAgentHook();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("still rejects ready, broadcasts error, and reconnects on a genuine unexpected pre-ready disconnect", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-unexpected-preready-"));
    const socketPath = fixtureSocketPath(dir, "unexpected-preready");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const projectionErrors: unknown[] = [];
    const projectionFrames: unknown[] = [];
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;

    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t !== "hello") return;
        hellos.push(frame);
        if (hellos.length === 1) {
          // Genuine unexpected disconnect from daemon before sending "ready".
          socket.destroy();
          return;
        }
        writeFramedJson(socket, {
          t: "ready",
          version: 1,
          daemonBootId: "boot-recovered",
          resume: "store",
        });
        writeFramedJson(socket, {
          t: "projection",
          event: { eventId: "ev_1", daemonEpoch: "boot-recovered", seq: 1 },
        });
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketPath, token: "token", daemonBootId: "boot-recovered" }),
      );
      resetSharedDaemonPushConnectorForTests();
      const connection = sharedDaemonPushConnector()!;
      const unsub = connection.subscribeProjections!({
        onFrame(frame) { projectionFrames.push(frame); },
        onError(error) { projectionErrors.push(error); },
      });

      await expect(connection.ready).rejects.toThrow(/daemon push closed before ready/);
      expect(projectionErrors.length).toBeGreaterThanOrEqual(1);
      await waitFor(() => projectionFrames.length === 1, 2_000);
      expect(hellos).toHaveLength(2);
      unsub();
    } finally {
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("agent-hook-only intentional pre-ready re-hello keeps connection.ready pending until replacement socket receives ready", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-agent-only-rehello-"));
    const socketPath = fixtureSocketPath(dir, "agent-only-rehello");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<{ frame: Record<string, unknown>; socket: Socket }> = [];
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let unregisterAgentHook = () => {};

    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t !== "hello") return;
        // Hold BOTH handshakes initially so we can observe connection.ready BEFORE 2nd ready arrives.
        hellos.push({ frame, socket });
      });
      await writeFile(
        manifest,
        JSON.stringify({ path: socketPath, token: "token", daemonBootId: "boot-agent-only" }),
      );
      resetSharedDaemonPushConnectorForTests();
      const connection = sharedDaemonPushConnector()!;
      let readyResolved = false;
      const readyPromise = connection.ready.then(() => {
        readyResolved = true;
      });
      void readyPromise.catch(() => {});

      await waitFor(() => hellos.length === 1, 1_500);
      let hookReady = false;
      unregisterAgentHook = connection.registerAgentHook!(
        () => {},
        () => {},
        () => { hookReady = true; },
      );

      // Wait for replacement socket to send hello #2 (still NO "ready" sent by server!).
      await waitFor(() => hellos.length === 2, 2_000);
      await new Promise((resolve) => setTimeout(resolve, 25));

      expect(hellos).toHaveLength(2);
      expect(readyResolved).toBe(false);
      expect(hookReady).toBe(false);
      expect(unhandled).toEqual([]);
      expect(hellos[1]!.frame).toMatchObject({
        hooks: {
          protocolVersion: 1,
          events: expect.arrayContaining(["agent.output"]),
        },
      });

      // Now send genuine "ready" + "agent.hook.ready" on replacement socket.
      writeFramedJson(hellos[1]!.socket, {
        t: "ready",
        version: 1,
        daemonBootId: "boot-agent-only",
        resume: "store",
      });
      writeFramedJson(hellos[1]!.socket, {
        t: "agent.hook.ready",
        protocol: "nexus.agent-hook/v1",
      });

      await readyPromise;
      await waitFor(() => hookReady, 1_500);
      await new Promise((resolve) => setTimeout(resolve, 25));
      expect(readyResolved).toBe(true);
      expect(hookReady).toBe(true);
      expect(unhandled).toEqual([]);
    } finally {
      process.off("unhandledRejection", onUnhandled);
      unregisterAgentHook();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });
});


describe("private turn-observation lane", () => {
  it.each([undefined, false])("keeps existing lanes healthy when ready support is %s", async (support) => {
    const dir = await mkdtemp(join(tmpdir(), "n937-old-wake-"));
    const socketPath = fixtureSocketPath(dir, "endpoint");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const controls: Array<Record<string, unknown>> = [];
    const privateFrames: unknown[] = [];
    const agentFrames: unknown[] = [];
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    const cleanups: Array<() => void> = [];
    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t === "hello") {
          hellos.push(frame);
          writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-old", turnObservation: support });
          writeFramedJson(socket, { t: "agent.update", sessionId: "s_alpha", streamEventId: 43 });
          // An unadvertised frame is not enough to negotiate the optional lane.
          writeFramedJson(socket, { t: "turn.observation", sessionId: "s_alpha" });
        } else controls.push(frame);
      });
      await writeFile(join(dir, "gateway-stream-endpoint.json"), JSON.stringify({
        path: socketPath, token: "fixture-token", daemonBootId: "boot-old",
      }));
      const connection = sharedDaemonPushConnector()!;
      cleanups.push(connection.subscribe({ lane: "turn_observation", sessionId: "s_alpha", afterId: 99 }, {
        onFrame: (frame) => privateFrames.push(frame), onError() {},
      }));
      cleanups.push(connection.subscribe({ lane: "agent", sessionId: "s_alpha", afterId: 42 }, {
        onFrame: (frame) => agentFrames.push(frame), onError() {},
      }));
      await connection.ready;
      await waitFor(() => agentFrames.length === 1);
      const offLive = connection.subscribe({ lane: "turn_observation", sessionId: "s_live", afterId: 17 }, {
        onFrame() {}, onError() {},
      });
      offLive();
      cleanups.push(connection.subscribe({ lane: "agent", sessionId: "s_barrier", afterId: 0 }, {
        onFrame() {}, onError() {},
      }));
      await waitFor(() => controls.some((frame) => frame.sessionId === "s_barrier"));
      expect(hellos).toHaveLength(1);
      expect((hellos[0]!.subscriptions as Array<{ lane: string }>).map(({ lane }) => lane)).toEqual(["agent"]);
      expect(controls.filter((frame) => frame.lane === "turn_observation")).toEqual([]);
      expect(privateFrames).toEqual([]);
    } finally {
      for (const off of cleanups) off();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("renegotiates optional support on upgrade and clears it on a later old-daemon reconnect", async () => {
    const dir = await mkdtemp(join(tmpdir(), "n937-wake-upgrade-"));
    const socketPath = fixtureSocketPath(dir, "endpoint");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const controls: Array<Record<string, unknown>> = [];
    const privateFrames: unknown[] = [];
    const agentFrames: unknown[] = [];
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let off = () => {};
    let offAgent = () => {};
    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t === "hello") {
          hellos.push(frame);
          writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-same",
            ...(hellos.length === 2 ? { turnObservation: true } : {}) });
          writeFramedJson(socket, { t: "agent.update", sessionId: "s_alpha", streamEventId: 42 + hellos.length });
        } else {
          controls.push(frame);
          if (frame.t === "subscribe" && frame.lane === "turn_observation") {
            writeFramedJson(socket, { t: "turn.observation", sessionId: "s_alpha" });
          }
        }
      });
      await writeFile(join(dir, "gateway-stream-endpoint.json"), JSON.stringify({
        path: socketPath, token: "fixture-token", daemonBootId: "boot-same",
      }));
      const connection = sharedDaemonPushConnector()!;
      off = connection.subscribe({ lane: "turn_observation", sessionId: "s_alpha", afterId: 99 }, {
        onFrame: (frame) => privateFrames.push(frame), onError() {},
      });
      offAgent = connection.subscribe({ lane: "agent", sessionId: "s_alpha", afterId: 42 }, {
        onFrame: (frame) => agentFrames.push(frame), onError() {},
      });
      await connection.ready;
      await waitFor(() => agentFrames.length === 1);
      expect(privateFrames).toEqual([]);
      for (const socket of fixture.sockets) socket.destroy();
      await waitFor(() => hellos.length === 2 && privateFrames.length === 1 && agentFrames.length === 2, 2_000);
      for (const socket of fixture.sockets) socket.destroy();
      await waitFor(() => hellos.length === 3 && agentFrames.length === 3, 2_000);
      off();
      // A known-lane subscribe is a TCP barrier after the skipped private unsubscribe.
      const offBarrier = connection.subscribe({ lane: "agent", sessionId: "s_barrier", afterId: 0 }, {
        onFrame() {}, onError() {},
      });
      await waitFor(() => controls.some((frame) => frame.sessionId === "s_barrier"));
      offBarrier();
      for (const hello of hellos) expect(
        (hello.subscriptions as Array<{ lane: string }>).map(({ lane }) => lane),
      ).toEqual(["agent"]);
      expect(controls.filter((frame) => frame.lane === "turn_observation")).toEqual([
        { t: "subscribe", lane: "turn_observation", sessionId: "s_alpha", afterId: 0 },
      ]);
      expect(privateFrames).toHaveLength(1);
    } finally {
      off(); offAgent();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("routes live hints only to the exact lane and never advances replay cursors", async () => {
    const dir = await mkdtemp(join(tmpdir(), "n937-turn-wake-"));
    const socketPath = fixtureSocketPath(dir, "endpoint");
    const manifest = join(dir, "gateway-stream-endpoint.json");
    const previousHome = process.env.NEXUS_HOME;
    const hellos: Array<Record<string, unknown>> = [];
    const turnSubscriptions: Array<Record<string, unknown>> = [];
    const frames: unknown[] = [];
    const agentFrames: unknown[] = [];
    let fixture: Awaited<ReturnType<typeof startPushFixture>> | undefined;
    let off = () => {};
    let offAgent = () => {};
    try {
      process.env.NEXUS_HOME = dir;
      fixture = await startPushFixture(socketPath, (frame, socket) => {
        if (frame.t === "hello") {
          hellos.push(frame);
          writeFramedJson(socket, { t: "ready", version: 1, daemonBootId: "boot-turn-wake", resume: "store", turnObservation: true });
          return;
        }
        if (frame.t !== "subscribe" || frame.lane !== "turn_observation") return;
        turnSubscriptions.push(frame);
        writeFramedJson(socket, {
          t: "turn.observation", sessionId: "s_other",
          observation: { sessionId: "s_other", state: "verifiedIdle", owner: "A", revision: 2, steerCapability: "none" },
        });
        writeFramedJson(socket, {
          t: "turn.observation", sessionId: "s_alpha", streamEventId: 999,
          observation: { sessionId: "s_alpha", state: "verifiedIdle", owner: "A", revision: 2, steerCapability: "none" },
        });
      });
      await writeFile(manifest, JSON.stringify({ path: socketPath, token: "fixture-token", daemonBootId: "boot-turn-wake" }));
      const connection = sharedDaemonPushConnector()!;
      off = connection.subscribe({ lane: "turn_observation", sessionId: "s_alpha", afterId: 888 }, {
        onFrame: (frame) => frames.push(frame), onError() {},
      });
      offAgent = connection.subscribe({ lane: "agent", sessionId: "s_alpha", afterId: 42 }, {
        onFrame: (frame) => agentFrames.push(frame), onError() {},
      });
      await connection.ready;
      await waitFor(() => frames.length === 1);
      expect(agentFrames).toEqual([]);
      expect(frames[0]).toMatchObject({ t: "turn.observation", sessionId: "s_alpha" });
      for (const socket of fixture.sockets) socket.destroy();
      await waitFor(() => hellos.length === 2 && frames.length === 2, 2_000);
      for (const hello of hellos) expect(hello).toMatchObject({ subscriptions: [
        { lane: "agent", sessionId: "s_alpha", afterId: 42 },
      ] });
      expect(turnSubscriptions).toEqual([
        { t: "subscribe", lane: "turn_observation", sessionId: "s_alpha", afterId: 0 },
        { t: "subscribe", lane: "turn_observation", sessionId: "s_alpha", afterId: 0 },
      ]);
      expect(agentFrames).toEqual([]);
    } finally {
      off(); offAgent();
      resetSharedDaemonPushConnectorForTests();
      await fixture?.close();
      if (previousHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = previousHome;
      await rm(dir, { recursive: true, force: true });
    }
  });
});
