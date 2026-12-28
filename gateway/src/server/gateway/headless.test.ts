import { createRequire } from "node:module";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";

import { describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { CURRENT_GATEWAY_SCHEMA_VERSION } from "../store/migrations";
import { gatewayTransportStates } from "../transport/registry";

vi.mock("../httpApi/agui.observe", () => ({
  observeScoped: vi.fn(async () => json({ ok: true, route: "agent-session" })),
}));

import {
  authorizeGatewayAcp,
  createHeadlessGatewayServer,
  gatewayAcpOptions,
  handleHeadlessGatewayRequest,
  migrateHeadlessGatewayStore,
  type HeadlessGatewayDispatchers,
} from "./headless";
import { createGatewayStore } from "../store/client";

interface TestWebSocket {
  once(event: "open", listener: () => void): void;
  once(event: "message", listener: (data: unknown) => void): void;
  once(event: "error", listener: (error: Error) => void): void;
  send(data: string): void;
  close(): void;
}

const { WebSocket } = createRequire(import.meta.url)("ws") as {
  WebSocket: new (
    url: string,
    protocols?: string[],
    options?: { headers?: Record<string, string> },
  ) => TestWebSocket;
};

function waitForWsFrame(
  socket: TestWebSocket,
  predicate: (frame: Record<string, unknown>) => boolean,
): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error("timed out waiting for WebSocket frame")), 2_000);
    const next = () => socket.once("message", (data) => {
      let frame: Record<string, unknown>;
      try {
        frame = JSON.parse(String(data)) as Record<string, unknown>;
      } catch (error) {
        clearTimeout(timeout);
        reject(error);
        return;
      }
      if (predicate(frame)) {
        clearTimeout(timeout);
        resolve(frame);
      } else {
        next();
      }
    });
    socket.once("error", (error) => {
      clearTimeout(timeout);
      reject(error);
    });
    next();
  });
}

function dispatchers(): HeadlessGatewayDispatchers {
  return {
    aguiObserve: vi.fn(async () => new Response("data: {}\n\n", {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    })),
    apiV1: vi.fn(async () => json({ ok: true, route: "api" })),
    networkMcp: vi.fn(async () => json({ ok: true, route: "mcp" })),
    webuiApi: vi.fn(async () => json({ ok: true, route: "webui-api" })),
  };
}

function canonicalSessionObserve(): Promise<Response> {
  return Promise.resolve(
    new Response(new ReadableStream<Uint8Array>(), {
      headers: {
        "content-type": "text/event-stream",
        "x-nexus-agent-id": "a_osprey",
        "x-nexus-session-id": "s_osprey",
        "x-nexus-agent-name": "osprey",
      },
    }),
  );
}

describe("headless gateway", () => {
  it("does not grant production ACP authority to injected HTTP dispatchers", async () => {
    const server = await createHeadlessGatewayServer(dispatchers(), {
      async startHooks() { return undefined; }, async startProjection() {}, async stopProjection() {}, async stopHooks() {},
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as AddressInfo).port;
    try {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/api/v1/agents/a/acp?expectedSessionId=s`);
      await expect(new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); })).rejects.toThrow();
    } finally { await server.shutdown(); }
  });
  it("routes injected ACP through the sole upgrade handler and joins it before service shutdown", async () => {
    const streams = dispatchers(); const calls: string[] = []; let receive: ((raw: string | null) => void) | undefined;
    streams.acp = {
      authorize: async () => ({ caller: { name: "fixture", project: "default", principalId: "fixture" }, binding: { agentId: "a", runtimeId: "r", sessionId: "s" } }),
      open: async () => ({
        profile: { target: { agentId: "a", runtimeId: "r", sessionId: "s", conversationId: "primary" }, sendMethods: [], limitations: [], backend: "native-acp" },
        async send() {}, async receive() { return new Promise(resolve => { receive = resolve; }); },
        async close() { calls.push("acp:close"); receive?.(null); },
      }),
    };
    const server = await createHeadlessGatewayServer(streams, {
      async startHooks() { return undefined; }, async startProjection() {}, async stopProjection() { calls.push("projection:stop"); }, async stopHooks() {},
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as AddressInfo).port;
    try {
      expect(server.listenerCount("upgrade")).toBe(1);
      const ws = new WebSocket(`ws://127.0.0.1:${port}/api/v1/agents/a/acp?expectedSessionId=s`);
      await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); });
      await server.shutdown();
      expect(calls).toEqual(["acp:close", "projection:stop"]);
      expect(server.listenerCount("upgrade")).toBe(0);
    } finally { await server.shutdown(); }
  });
  it("cancels an idle SSE source when its HTTP reader disconnects", async () => {
    let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
    const cancel = vi.fn();
    const streams = dispatchers();
    streams.apiV1 = async () => new Response(new ReadableStream<Uint8Array>({
      start(source) {
        controller = source;
        source.enqueue(new TextEncoder().encode("data: {}\n\n"));
      },
      cancel,
    }), { headers: { "content-type": "text/event-stream" } });
    const server = await createHeadlessGatewayServer(streams, {
      async startHooks() { return undefined; },
      async startProjection() {},
      async stopProjection() {},
      async stopHooks() {},
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const abort = new AbortController();
    try {
      const address = server.address() as AddressInfo;
      const response = await fetch(`http://127.0.0.1:${address.port}/api/v1/agent-sessions/s_fixture/events`, {
        signal: abort.signal,
      });
      const reader = response.body!.getReader();
      expect(new TextDecoder().decode((await reader.read()).value)).toBe("data: {}\n\n");
      abort.abort();
      await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce(), { timeout: 500 });
    } finally {
      abort.abort();
      if (!cancel.mock.calls.length) controller?.close();
      server.closeAllConnections();
      await server.shutdown();
    }
  });

  it("starts hooks before projection and closes both services", async () => {
    const calls: string[] = [];
    const afterReceipt = vi.fn(async () => undefined);
    const server = await createHeadlessGatewayServer(dispatchers(), {
      async startHooks() {
        calls.push("hooks:start");
        return { afterReceipt };
      },
      async startProjection(options) {
        calls.push("projection:start");
        expect(options.afterReceipt).toEqual(expect.any(Function));
        await options.afterReceipt?.({} as never);
        expect(afterReceipt).toHaveBeenCalledOnce();
      },
      async startTransports() {
        calls.push("transports:start");
        return {
          start: async () => undefined,
          stop: async () => undefined,
          states: () => [{ name: "fake", state: "running" as const }],
          reconcileImAccounts: async () => undefined,
          queryImAccount: async () => [],
        };
      },
      async stopTransports() { calls.push("transports:stop"); },
      async stopProjection() { calls.push("projection:stop"); },
      async stopHooks() { calls.push("hooks:stop"); },
      async stopConnection() { calls.push("connection:stop"); },
    });

    expect(calls).toEqual(["hooks:start", "projection:start", "transports:start"]);
    expect(gatewayTransportStates()).toEqual([{ name: "fake", state: "running" }]);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    await server.shutdown();
    expect(gatewayTransportStates()).toEqual([]);
    expect(calls).toEqual([
      "hooks:start",
      "projection:start",
      "transports:start",
      "transports:stop",
      "projection:stop",
      "hooks:stop",
      "connection:stop",
    ]);
  });

  it("owns recording after listener attachment and stops it before HTTP close", async () => {
    const calls: string[] = [];
    const server = await createHeadlessGatewayServer(dispatchers(), {
      async startHooks() { return undefined; }, async startProjection() {},
      async stopProjection() { calls.push("projection:stop"); }, async stopHooks() {},
      attachRecording(server) {
        server.once("listening", () => calls.push("recording:start"));
        return { async stop() { calls.push("recording:stop"); } };
      },
    });
    expect(calls).toEqual([]);
    server.once("close", () => calls.push("http:close"));
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    await server.shutdown();
    expect(calls[0]).toBe("recording:start");
    expect(calls.indexOf("recording:stop")).toBeLessThan(calls.indexOf("http:close"));
  });

  it("stops accepting HTTP connections while the recorder finishes its last write", async () => {
    let flush!: () => void;
    const pendingWrite = new Promise<void>(resolve => { flush = resolve; });
    const server = await createHeadlessGatewayServer(dispatchers(), {
      async startHooks() { return undefined; }, async startProjection() {},
      async stopProjection() {}, async stopHooks() {},
      attachRecording: () => ({ stop: () => pendingWrite }),
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const stopping = server.shutdown();
    try {
      expect(server.listening).toBe(false);
    } finally {
      flush();
      await stopping;
    }
  });

  it("supports a v0.1.0 baseline-only activation step without starting the server", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-gateway-migrate-"));
    const path = join(dir, "gateway.db");
    try {
      const result = await migrateHeadlessGatewayStore({
        ...process.env,
        NEXUS_GATEWAY_DB: `file:${path}`,
      });
      expect(result).toEqual({ schemaVersion: CURRENT_GATEWAY_SCHEMA_VERSION });
      const db = createClient({ url: `file:${path}` });
      const rows = await db.execute(
        "SELECT version FROM gateway_schema_migrations ORDER BY version DESC LIMIT 1",
      );
      expect(Number(rows.rows[0]?.version)).toBe(result.schemaVersion);
      expect((await db.execute("SELECT COUNT(*) AS count FROM gateway_notifications")).rows[0])
        .toMatchObject({ count: 0 });
      db.close();
    } finally {
      await removeTempPath(dir, { recursive: true });
    }
  });

  it("upgrades small existing auto_vacuum=none stores to INCREMENTAL during migrateHeadlessGatewayStore unless opted out", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-gateway-vacuum-"));
    const path = join(dir, "gateway.db");
    try {
      // Simulate an existing pre-retention store created with auto_vacuum = 0 (NONE).
      const raw = createClient({ url: `file:${path}` });
      await raw.execute("PRAGMA journal_mode = WAL");
      const { migrateGatewayStore } = await import("../store/migrations");
      await migrateGatewayStore(raw);
      expect(Number((await raw.execute("PRAGMA auto_vacuum")).rows[0]?.auto_vacuum)).toBe(0);
      raw.close();

      // Opt-out via NEXUS_GATEWAY_AUTO_VACUUM_MIGRATE=0 preserves auto_vacuum = 0.
      await migrateHeadlessGatewayStore({
        ...process.env,
        NEXUS_GATEWAY_DB: `file:${path}`,
        NEXUS_GATEWAY_AUTO_VACUUM_MIGRATE: "0",
      });
      const checkOptOut = createClient({ url: `file:${path}` });
      expect(Number((await checkOptOut.execute("PRAGMA auto_vacuum")).rows[0]?.auto_vacuum)).toBe(0);
      checkOptOut.close();

      // Normal small DB (<= 64 MiB) upgrades one-time to auto_vacuum = 2 (INCREMENTAL).
      await migrateHeadlessGatewayStore({
        ...process.env,
        NEXUS_GATEWAY_DB: `file:${path}`,
      });
      const checkUpgraded = createClient({ url: `file:${path}` });
      expect(Number((await checkUpgraded.execute("PRAGMA auto_vacuum")).rows[0]?.auto_vacuum)).toBe(2);
      checkUpgraded.close();
    } finally {
      await removeTempPath(dir, { recursive: true });
    }
  });

  it("streams the first observe frame before the upstream response closes", async () => {
    const deps = dispatchers();
    let closeUpstream: (() => void) | undefined;
    deps.aguiObserve = vi.fn(async () => {
      const encoder = new TextEncoder();
      return new Response(new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(encoder.encode("data: first\n\n"));
          closeUpstream = () => controller.close();
        },
      }), {
        headers: { "content-type": "text/event-stream" },
      });
    });
    const server = await createHeadlessGatewayServer(deps);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;

    try {
      const firstRead = fetch(`http://127.0.0.1:${port}/api/agui/observe?thread=streaming`)
        .then(async (response) => {
          const reader = response.body!.getReader();
          const chunk = await reader.read();
          await reader.cancel();
          return chunk;
        });
      const outcome = await new Promise<
        | { type: "frame"; chunk: ReadableStreamReadResult<Uint8Array> }
        | { type: "blocked" }
      >((resolve) => {
        // This is a streaming-order contract, not a 100 ms performance benchmark. The complete
        // gateway suite shares two capped CPUs, so leave scheduler margin while still failing
        // decisively if the implementation buffers until the deliberately-open upstream closes.
        const timer = setTimeout(() => resolve({ type: "blocked" }), 2_000);
        void firstRead.then((chunk) => {
          clearTimeout(timer);
          resolve({ type: "frame", chunk });
        });
      });

      expect(outcome.type).toBe("frame");
      if (outcome.type === "frame") {
        expect(new TextDecoder().decode(outcome.chunk.value)).toContain("data: first");
      }
    } finally {
      closeUpstream?.();
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
    }
  });

  it("accepts the public AG-UI WebSocket upgrade without the webconsole", async () => {
    const server = await createHeadlessGatewayServer(dispatchers());
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;
    const socket = new WebSocket(`ws://127.0.0.1:${port}/api/agui/ws`);

    try {
      await new Promise<void>((resolve, reject) => {
        socket.once("open", resolve);
        socket.once("error", reject);
      });
      socket.send(JSON.stringify({ t: "ping" }));
      const frame = await new Promise<unknown>((resolve, reject) => {
        socket.once("message", (data) => resolve(JSON.parse(String(data))));
        socket.once("error", reject);
      });

      expect(frame).toEqual({ t: "pong" });
    } finally {
      socket.close();
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
    }
  });

  it("hydrates canonical_runtime subscriptions through the real headless socket and REST dispatcher", async () => {
    const deps=dispatchers();
    const reads:Request[]=[];
    deps.apiV1=vi.fn(async (request:Request)=> {
      reads.push(request);
      return Response.json({agentId:"a_current",runtimes:[]});
    });
    const server=await createHeadlessGatewayServer(deps);
    await new Promise<void>(resolve=>server.listen(0,"127.0.0.1",resolve));
    const {port}=server.address() as AddressInfo;
    const socket=new WebSocket(`ws://127.0.0.1:${port}/api/agui/ws`);
    try {
      await new Promise<void>((resolve,reject)=>{socket.once("open",resolve);socket.once("error",reject);});
      const next=new Promise<any>((resolve,reject)=>{socket.once("message",data=>resolve(JSON.parse(String(data))));socket.once("error",reject);});
      socket.send(JSON.stringify({t:"runtime.subscribe",subscriptionId:"live1",agentId:"a_current"}));
      expect(await next).toEqual({t:"runtime.snapshot",subscriptionId:"live1",agentId:"a_current",sequence:1,runtimes:[]});
      expect(reads).toHaveLength(1);
      expect(new URL(reads[0]!.url).pathname).toBe("/api/v1/agents/a_current/runtimes");
    } finally {
      socket.close();
      await new Promise<void>((resolve,reject)=>server.close(error=>error?reject(error):resolve()));
    }
  });

  it("binds browser cookie CSRF at upgrade before routing a WebSocket mutation", async () => {
    const deps = dispatchers();
    deps.aguiObserve = canonicalSessionObserve;
    const routed: Request[] = [];
    deps.webuiApi = vi.fn(async (request: Request) => {
      if (request.method === "GET")
        return json({
          sessionId: "s_osprey",
          commands: [],
          events: [],
          seq: 0,
          latestSeq: 0,
        });
      routed.push(request);
      return json({
        ok: true,
        receipt: {
          commandId: "cmd_csrf",
          clientMessageId: "cm_csrf",
          sessionId: "s_osprey",
          state: "queued",
          revision: 1,
          seq: 1,
        },
      }, 201);
    });
    const server = await createHeadlessGatewayServer(deps);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;
    const socket = new WebSocket(
      `ws://127.0.0.1:${port}/api/agui/ws?session=osprey&agentId=a_osprey`,
      ["nexus-v1", "nexus-csrf.csrf-ws"],
      { headers: { cookie: "nexus_human=human-1; nexus_csrf=csrf-ws" } },
    );

    try {
      await new Promise<void>((resolve, reject) => {
        socket.once("open", resolve);
        socket.once("error", reject);
      });
      socket.send(JSON.stringify({
        t: "input",
          agentId: "a_osprey",
          expectedSessionId: "s_osprey",
          mode: "session",
        target: "osprey",
        text: "hello",
        clientMessageId: "cm_csrf",
      }));
      const frame = await waitForWsFrame(
        socket, (frame) => frame.t === "input.ack" || frame.t === "input.err",
      );

      expect(frame).toMatchObject({ t: "input.ack", commandId: "cmd_csrf" });
      expect(routed).toHaveLength(1);
      expect(routed[0]!.headers.get("x-nexus-csrf")).toBe("csrf-ws");
      expect(routed[0]!.headers.get("cookie")).toContain("nexus_csrf=csrf-ws");
    } finally {
      socket.close();
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
    }
  });

  it("rejects a forged WebSocket CSRF header without the matching subprotocol", async () => {
    const previousMode = process.env.NEXUS_WEB_AUTH_MODE;
    process.env.NEXUS_WEB_AUTH_MODE = "remote";
    const deps = dispatchers();
    deps.aguiObserve = canonicalSessionObserve;
    const server = await createHeadlessGatewayServer(deps);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;
    const socket = new WebSocket(
      `ws://127.0.0.1:${port}/api/agui/ws?session=osprey&agentId=a_osprey`,
      ["nexus-v1"],
      {
        headers: {
          cookie: "nexus_human=human-1; nexus_csrf=csrf-ws",
          "x-nexus-csrf": "csrf-ws",
        },
      },
    );

    try {
      await new Promise<void>((resolve, reject) => {
        socket.once("open", resolve);
        socket.once("error", reject);
      });
      socket.send(JSON.stringify({
        t: "input",
          agentId: "a_osprey",
          expectedSessionId: "s_osprey",
          mode: "session",
        target: "osprey",
        text: "must not route",
        clientMessageId: "cm_forged",
      }));
      const frame = await waitForWsFrame(
        socket, (frame) => frame.t === "input.err",
      );

      expect(frame).toMatchObject({
        t: "input.err",
        clientMessageId: "cm_forged",
        status: 403,
      });
      expect(
        vi
          .mocked(deps.webuiApi).mock.calls.filter(([request]) => request.method !== "GET"),
      ).toHaveLength(0);
    } finally {
      socket.close();
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
      if (previousMode === undefined) delete process.env.NEXUS_WEB_AUTH_MODE;
      else process.env.NEXUS_WEB_AUTH_MODE = previousMode;
    }
  });

  it("rejects every agent-session mutation surface without CSRF proof before ingress", async () => {
    const previousMode = process.env.NEXUS_WEB_AUTH_MODE;
    process.env.NEXUS_WEB_AUTH_MODE = "remote";
    const deps = dispatchers();
    const mutatingIngress: Request[] = [];
    let streamController: ReadableStreamDefaultController<Uint8Array> | undefined;
    deps.aguiObserve = vi.fn(async () => new Response(new ReadableStream<Uint8Array>({
      start(controller) {
        streamController = controller;
      },
    }), {
      status: 200,
      headers: {
        "content-type": "text/event-stream",
        "x-nexus-session-id": "s_osprey",
        "x-nexus-agent-id": "a_osprey",
        "x-nexus-agent-name": "osprey",
      },
    }));
    deps.apiV1 = vi.fn(async (request: Request) => {
      if (request.method !== "GET") mutatingIngress.push(request);
      if (new URL(request.url).pathname === "/api/v1/members") {
        return Response.json([
          { name: "osprey", agentId: "a_osprey", sessionId: "s_osprey", agent: "claude" },
        ]);
      }
      return json({ ok: true });
    });
    deps.webuiApi = vi.fn(async (request: Request) => {
      if (request.method !== "GET") mutatingIngress.push(request);
      const url = new URL(request.url);
      if (request.method === "GET" && url.searchParams.has("eventsAfter")) {
        return Response.json({ events: [], latestSeq: 0 });
      }
      if (request.method === "GET" && url.pathname === "/api/conversation/prompt") {
        return Response.json({
          target: "osprey",
          sessionId: "s_osprey",
          turnActive: false,
          steerCapability: "native_steer",
          seq: 0,
          revision: 0,
          commands: [],
        });
      }
      return Response.json({ ok: true }, { status: 201 });
    });
    const server = await createHeadlessGatewayServer(deps);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;
    const cases: Array<{
      label: string;
      frame: Record<string, unknown>;
      terminal: (frame: Record<string, unknown>) => boolean;
      expected: Record<string, unknown>;
    }> = [
      {
        label: "input",
        frame: { t: "input", text: "blocked", clientMessageId: "cm_csrf_input" },
        terminal: (frame) => frame.t === "input.err" && frame.status === 403,
        expected: { status: 403 },
      },
      {
        label: "steer",
        frame: { t: "steer", text: "blocked", clientMessageId: "cm_csrf_steer" },
        terminal: (frame) => frame.t === "steer.err" && frame.status === 403,
        expected: { status: 403 },
      },
      {
        label: "interrupt",
        frame: { t: "interrupt", clientMessageId: "cm_csrf_interrupt" },
        terminal: (frame) => frame.t === "interrupt.err" && frame.status === 403,
        expected: { status: 403 },
      },
      {
        label: "compact",
        frame: { t: "command", name: "compact", clientCommandId: "cc_csrf_compact" },
        terminal: (frame) => frame.t === "command.done" && frame.ok === false,
        expected: { ok: false, code: "unauthorized" },
      },
      {
        label: "harness command",
        frame: {
          t: "command",
          name: "model",
          args: { model: "sonnet" },
          clientCommandId: "cc_csrf_harness",
        },
        terminal: (frame) => frame.t === "command.done" && frame.ok === false,
        expected: { ok: false, code: "unauthorized" },
      },
      ...[
        ["redirect", { t: "queue.redirect", clientMutationId: "mut_csrf_redirect" }],
        ["cancel", {
          t: "queue.cancel",
          clientMutationId: "mut_csrf_cancel",
          commandId: "cmd_csrf_cancel",
        }],
        ["edit", {
          t: "queue.edit",
          clientMutationId: "mut_csrf_edit",
          commandId: "cmd_csrf_edit",
          text: "blocked edit",
        }],
        ["reorder", {
          t: "queue.reorder",
          clientMutationId: "mut_csrf_reorder",
          commandIds: ["cmd_csrf_reorder"],
          expectedRevisions: [1],
        }],
      ].map(([label, frame]) => ({
        label: `queue ${String(label)}`,
        frame: frame as Record<string, unknown>,
        terminal: (reply: Record<string, unknown>) =>
          reply.t === "queue.mutation.err" && reply.status === 403,
        expected: { status: 403 },
      })),
    ];

    try {
      for (const testCase of cases) {
        const socket = new WebSocket(
          `ws://127.0.0.1:${port}/api/agui/ws?session=osprey&agentId=a_osprey`,
          ["nexus-v1"],
          {
            headers: {
              cookie: "nexus_human=human-1; nexus_csrf=csrf-ws",
              "x-nexus-csrf": "csrf-ws",
            },
          },
        );
        await new Promise<void>((resolve, reject) => {
          socket.once("open", resolve);
          socket.once("error", reject);
        });
        const terminal = waitForWsFrame(socket, testCase.terminal);
        socket.send(JSON.stringify({
            ...testCase.frame,
            agentId: "a_osprey",
            expectedSessionId: "s_osprey",
          }));
        await expect(terminal, testCase.label).resolves.toEqual(
          expect.objectContaining(testCase.expected),
        );
        socket.close();
      }

      expect(mutatingIngress).toEqual([]);
    } finally {
      streamController?.close();
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
      if (previousMode === undefined) delete process.env.NEXUS_WEB_AUTH_MODE;
      else process.env.NEXUS_WEB_AUTH_MODE = previousMode;
    }
  });

  it("serves the REST API without routing through the webconsole", async () => {
    const deps = dispatchers();
    const response = await handleHeadlessGatewayRequest(
      new Request("http://localhost:4100/api/v1/health"),
      deps,
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true, route: "api" });
    expect(deps.apiV1).toHaveBeenCalledOnce();
    expect(deps.networkMcp).not.toHaveBeenCalled();
  });

  it("serves the AG-UI observe endpoint used by targeted WebSocket lanes", async () => {
    const deps = dispatchers();
    const response = await handleHeadlessGatewayRequest(
      new Request("http://localhost:4100/api/agui/observe?thread=design"),
      deps,
    );

    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toBe("text/event-stream");
    expect(deps.aguiObserve).toHaveBeenCalledOnce();
    expect(deps.apiV1).not.toHaveBeenCalled();
    expect(deps.networkMcp).not.toHaveBeenCalled();
  });

  it("preserves the public agent-session observe route in API-only mode", async () => {
    const response = await handleHeadlessGatewayRequest(
      new Request("http://localhost:4100/api/agui/observe?session=codex-release"),
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true, route: "agent-session" });
  });

  it("serves network MCP through the bearer-to-Principal dispatch path", async () => {
    const deps = dispatchers();
    const response = await handleHeadlessGatewayRequest(
      new Request("http://localhost:4100/api/mcp", {
        method: "POST",
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize" }),
      }),
      deps,
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true, route: "mcp" });
    expect(deps.networkMcp).toHaveBeenCalledOnce();
    expect(deps.apiV1).not.toHaveBeenCalled();
  });

  it.each([
    "/api/login",
    "/api/conversation/prompt",
    "/api/conversation/logs",
    "/api/conversation/steer",
    "/api/conversation/compact",
    "/api/conversation/interrupt",
    "/api/projects",
    "/api/projects/assign",
  ])("serves the WebUI Gateway edge %s in API-only mode", async (path) => {
    const deps = dispatchers();
    const response = await handleHeadlessGatewayRequest(
      new Request(`http://localhost:4100${path}`),
      deps,
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true, route: "webui-api" });
    expect(deps.webuiApi).toHaveBeenCalledOnce();
    expect(deps.apiV1).not.toHaveBeenCalled();
  });

  it("rejects cookie-backed compatibility mutations without matching CSRF", async () => {
    const deps = dispatchers();
    const rejected = await handleHeadlessGatewayRequest(
      new Request("http://localhost:4100/api/conversation/prompt", {
        method: "POST",
        headers: { cookie: "nexus_human=human-1; nexus_csrf=csrf-1" },
      }),
      deps,
      { NEXUS_WEB_AUTH_MODE: "remote" },
    );
    expect(rejected.status).toBe(403);
    expect(deps.webuiApi).not.toHaveBeenCalled();

    const accepted = await handleHeadlessGatewayRequest(
      new Request("http://localhost:4100/api/conversation/prompt", {
        method: "POST",
        headers: {
          cookie: "nexus_human=human-1; nexus_csrf=csrf-1",
          "x-nexus-csrf": "csrf-1",
        },
      }),
      deps,
      { NEXUS_WEB_AUTH_MODE: "remote" },
    );
    expect(accepted.status).toBe(200);
    expect(deps.webuiApi).toHaveBeenCalledOnce();
  });

  it("rejects webconsole routes in API-only mode", async () => {
    const deps = dispatchers();
    const response = await handleHeadlessGatewayRequest(
      new Request("http://localhost:4100/threads"),
      deps,
    );

    expect(response.status).toBe(404);
    expect(await response.json()).toMatchObject({
      error: { code: "not_found" },
    });
    expect(deps.apiV1).not.toHaveBeenCalled();
    expect(deps.networkMcp).not.toHaveBeenCalled();
  });
});

describe("flag-gated ACP context alias bootstrap", () => {
  it("leaves the default ACP options unchanged and never opens the alias store with the flag off", async () => {
    const store = vi.fn(async () => { throw new Error("must not open the store"); });
    for (const env of [{}, { NEXUS_ACP_CONTEXT_ALIASES: "0" }, { NEXUS_ACP_CONTEXT_ALIASES: "true" }]) {
      const options = await gatewayAcpOptions(env, store);
      expect(options).toEqual({ authorize: authorizeGatewayAcp });
      expect(Object.keys(options)).toEqual(["authorize"]);
    }
    expect(store).not.toHaveBeenCalled();
  });

  it("initializes the alias component and wires the transport only with the flag on", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-gateway-acp-context-"));
    const db = await createGatewayStore({ url: `file:${join(dir, "gateway.db")}` });
    try {
      const options = await gatewayAcpOptions({ NEXUS_ACP_CONTEXT_ALIASES: "1" }, async () => db);
      expect(options.authorize).toBe(authorizeGatewayAcp);
      expect(options.context?.attach).toEqual(expect.any(Function));
      const tables = await db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'gateway_acp_context_%' ORDER BY name");
      expect(tables.rows.map(row => row.name)).toEqual(["gateway_acp_context_aliases", "gateway_acp_context_instance", "gateway_acp_context_schema"]);
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows).toMatchObject([{ version: CURRENT_GATEWAY_SCHEMA_VERSION }]);
    } finally { db.close(); await rm(dir, { recursive: true, force: true }); }
  });

  it("fails flag-on startup closed on a corrupt alias component and stops started services", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-gateway-acp-context-"));
    const db = await createGatewayStore({ url: `file:${join(dir, "gateway.db")}` });
    const calls: string[] = [];
    try {
      await gatewayAcpOptions({ NEXUS_ACP_CONTEXT_ALIASES: "1" }, async () => db);
      await db.execute("UPDATE gateway_acp_context_schema SET version=2");
      const streams: HeadlessGatewayDispatchers = { ...dispatchers(), acp: () => gatewayAcpOptions({ NEXUS_ACP_CONTEXT_ALIASES: "1" }, async () => db) };
      await expect(createHeadlessGatewayServer(streams, {
        async startHooks() { calls.push("hooks:start"); return undefined; }, async startProjection() {},
        async stopProjection() { calls.push("projection:stop"); }, async stopHooks() { calls.push("hooks:stop"); },
      })).rejects.toThrow("ACP context store unavailable");
      expect(calls).toEqual(["hooks:start", "projection:stop", "hooks:stop"]);
    } finally { db.close(); await rm(dir, { recursive: true, force: true }); }
  });

  it("resolves function-form ACP options once at startup and routes them through the sole upgrade handler", async () => {
    const streams = dispatchers(); let resolved = 0; let receive: ((raw: string | null) => void) | undefined;
    streams.acp = async () => {
      resolved++;
      return {
        authorize: async () => ({ caller: { name: "fixture", project: "default", principalId: "fixture" }, binding: { agentId: "a", runtimeId: "r", sessionId: "s" } }),
        open: async () => ({
          profile: { target: { agentId: "a", runtimeId: "r", sessionId: "s", conversationId: "primary" }, sendMethods: [], limitations: [], backend: "native-acp" as const },
          async send() {}, async receive() { return new Promise<string | null>(resolve => { receive = resolve; }); }, async close() { receive?.(null); },
        }),
      };
    };
    const server = await createHeadlessGatewayServer(streams, {
      async startHooks() { return undefined; }, async startProjection() {}, async stopProjection() {}, async stopHooks() {},
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    try {
      const ws = new WebSocket(`ws://127.0.0.1:${(server.address() as AddressInfo).port}/api/v1/agents/a/acp?expectedSessionId=s`);
      await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); });
      ws.close(); expect(resolved).toBe(1);
    } finally { await server.shutdown(); }
  });
});

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}
