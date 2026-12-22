// @vitest-environment node
import { spawn } from "node:child_process";
import { createReadStream } from "node:fs";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, relative, resolve, sep } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { runInNewContext } from "node:vm";
import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { RecordingManager } from "../recording/service";
import { RecorderProcess } from "../recording/worker";
import { RecordingError } from "../recording/config";
import { createHeadlessGatewayServer, isClientDisconnectError } from "./headless";
import {
  isTunnelClientDisconnectError,
  isTunnelResponseClosed,
  writeTunnelFetchResponse,
} from "../remote/tunnelClient";

type Handler = (request: Request) => Promise<Response>;
type Adapter = "headless" | "packaged";

// Exercise the launcher's actual adapter functions, without executing its
// top-level projection/discovery/daemon startup. No rewritten adapter surrogate.
async function packagedHandler(root: string) {
  const source = await readFile(new URL("../../../scripts/gateway-serve-impl.mjs", import.meta.url), "utf8");
  const begin = source.indexOf("async function handlePackagedRequest(");
  const end = source.indexOf("\nfunction contentType(", begin);
  expect(begin).toBeGreaterThan(0); expect(end).toBeGreaterThan(begin);
  return runInNewContext(`${source.slice(begin, end)}; handlePackagedRequest`, {
    AbortController, URL, Headers, Request, Response, Readable, pipeline,
    resolve, relative, sep, stat, createReadStream, servingClientDir: root,
  }) as (handler: Handler, req: IncomingMessage, res: ServerResponse) => Promise<void>;
}

async function serve(adapter: Adapter, root: string, handler: Handler) {
  const exchanges: Array<{ req: IncomingMessage; res: ServerResponse; closed: Promise<void> }> = [];
  const completed: Promise<void>[] = [];
  let server: Server & { shutdown?(): Promise<void> };
  if (adapter === "headless") {
    server = await createHeadlessGatewayServer({
      apiV1: handler, aguiObserve: handler, networkMcp: handler, webuiApi: handler,
    }, {
      async startHooks() { return undefined; }, async startProjection() {},
      async stopHooks() {}, async stopProjection() {},
    });
  } else {
    const dispatch = await packagedHandler(root);
    server = createServer((req, res) => { completed.push(dispatch(handler, req, res)); });
  }
  server.on("request", (req, res) => {
    exchanges.push({ req, res, closed: new Promise<void>(done => req.once("close", done)) });
  });
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  const gateway = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return { gateway, exchanges, completed, async close() {
    server.closeAllConnections();
    if (server.shutdown) await server.shutdown();
    else await new Promise<void>((done, reject) => server.close(error => error ? reject(error) : done()));
  } };
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(done => { resolve = done; });
  return { promise, resolve };
}

describe.each<Adapter>(["headless", "packaged"])("%s HTTP request cancellation", adapter => {
  it("closes a disconnected pending history child and recovers its full-capacity slot", async () => {
    const root = await mkdtemp(join(tmpdir(), `nexus-${adapter}-cancel-`));
    const db = createClient({ url: ":memory:" });
    await db.execute("CREATE TABLE runtime_descriptors(agent_id TEXT, session_id TEXT, status TEXT)");
    const workers: RecorderProcess[] = [];
    const started = new Set<number>();
    const signals: AbortSignal[] = [];
    let manager!: RecordingManager;
    const http = await serve(adapter, root, async request => {
      signals.push(request.signal);
      try {
        const result = await manager.history({ gateway: http.gateway, agentId: "a_fixture", sessionId: "s_fixture" },
          { cursor: null, direction: "before", limit: 80 }, request.signal);
        return Response.json(result);
      } catch (error) {
        return Response.json({ error: error instanceof RecordingError ? error.code : "failed" },
          { status: error instanceof RecordingError ? error.status : 500 });
      }
    });
    manager = new RecordingManager({ root, python: process.env.RECORDING_TEST_PYTHON ?? "python3" }, http.gateway, {
      db: () => db,
      createWorker(readOnly) {
        expect(readOnly).toBe(true);
        const index = workers.length;
        const worker = new RecorderProcess({ root, python: process.execPath }, readOnly, {
          spawn: ((_program: string, _args: string[], options: object) => {
            const child = spawn(process.execPath, ["-e", `
              const lines = require('node:readline').createInterface({ input: process.stdin });
              lines.on('line', line => {
                const request = JSON.parse(line);
                process.stderr.write('history-started\\n');
                if (${index} < 4) return;
                process.stdout.write(JSON.stringify({ version: 1, request_id: request.request_id, ok: true,
                  result: { version: 1, binding: request.binding, recordingId: 'nexus_fixture', nativeVersion: null,
                    records: [], before: null, after: null, has_before: false, has_after: false } }) + '\\n');
              });
              lines.on('close', () => process.exit(0));
            `], options);
            child.stderr.on("data", (chunk: Buffer) => { if (String(chunk).includes("history-started")) started.add(index); });
            return child;
          }) as typeof spawn,
        });
        workers.push(worker); return worker;
      },
    });
    const clients = Array.from({ length: 4 }, () => new AbortController());
    const requests: Promise<unknown>[] = [];
    try {
      await manager.start();
      for (const [index, client] of clients.entries()) {
        requests.push(fetch(`${http.gateway}/api/v1/history`, { signal: client.signal }).catch(error => error));
        // Establish client-to-child order causally, independent of socket scheduling.
        await vi.waitFor(() => expect(started.has(index)).toBe(true));
      }
      await vi.waitFor(() => expect(started.size).toBe(4));
      const full = await fetch(`${http.gateway}/api/v1/history`);
      expect(full.status).toBe(429); await full.text();
      expect(workers).toHaveLength(4);
      expect(signals.slice(0, 4).every(signal => !signal.aborted)).toBe(true);
      clients[0]!.abort();
      await vi.waitFor(() => expect(workers[0]!.exited).toBe(true), { timeout: 1_000 });
      expect(signals[0]!.aborted).toBe(true);
      const recovered = await fetch(`${http.gateway}/api/v1/history`);
      expect(recovered.status).toBe(200); expect((await recovered.json()).records).toEqual([]);
      expect(workers).toHaveLength(5);
      expect(workers[4]!.exited).toBe(true);
      expect(workers.slice(1, 4).every(worker => !worker.exited)).toBe(true);
    } finally {
      clients.forEach(client => client.abort());
      await Promise.all(workers.map(worker => worker.close()));
      await manager.stop(); await http.close(); await Promise.all(requests);
      db.close(); await rm(root, { recursive: true, force: true });
    }
  });

  it("keeps a completed request body valid until its delayed response finishes and removes abort listeners", async () => {
    const root = await mkdtemp(join(tmpdir(), `nexus-${adapter}-body-`));
    const bodyRead = deferred<string>(); const release = deferred<void>();
    let signal!: AbortSignal;
    let abortListeners: Function[] = []; let closeListeners: Function[] = [];
    const http = await serve(adapter, root, async request => {
      signal = request.signal;
      bodyRead.resolve(await request.text());
      const exchange = http.exchanges[0]!;
      abortListeners = exchange.req.listeners("aborted");
      closeListeners = exchange.res.listeners("close");
      await release.promise;
      return new Response(signal.aborted ? "incorrectly aborted" : "still valid");
    });
    try {
      const response = fetch(`${http.gateway}/api/v1/body`, { method: "POST", body: "complete body" });
      expect(await bodyRead.promise).toBe("complete body");
      await http.exchanges[0]!.closed;
      expect(http.exchanges[0]!.req.complete).toBe(true);
      expect(signal.aborted).toBe(false);
      release.resolve();
      expect(await (await response).text()).toBe("still valid");
      expect(signal.aborted).toBe(false);
      await vi.waitFor(() => {
        const { req, res } = http.exchanges[0]!;
        expect(abortListeners.filter(listener => req.listeners("aborted").includes(listener as never))).toEqual([]);
        expect(closeListeners.filter(listener => res.listeners("close").includes(listener as never))).toEqual([]);
      });
    } finally { release.resolve(); await http.close(); await rm(root, { recursive: true, force: true }); }
  });

  it("cancels an idle streaming response and settles the adapter when the client leaves", async () => {
    const root = await mkdtemp(join(tmpdir(), `nexus-${adapter}-stream-`));
    const cancelled = vi.fn(); let controller!: ReadableStreamDefaultController<Uint8Array>;
    let signal!: AbortSignal;
    const http = await serve(adapter, root, async request => {
      signal = request.signal;
      return new Response(new ReadableStream<Uint8Array>({
        start(source) { controller = source; source.enqueue(new TextEncoder().encode("data: first\n\n")); },
        cancel: cancelled,
      }), { headers: { "content-type": "text/event-stream" } });
    });
    const client = new AbortController();
    try {
      const response = await fetch(`${http.gateway}/api/v1/events`, { signal: client.signal });
      expect(new TextDecoder().decode((await response.body!.getReader().read()).value)).toBe("data: first\n\n");
      client.abort();
      await vi.waitFor(() => expect(cancelled).toHaveBeenCalledOnce(), { timeout: 1_000 });
      expect(signal.aborted).toBe(true);
      if (adapter === "packaged") await Promise.all(http.completed);
      await vi.waitFor(() => expect(http.exchanges[0]!.req.listenerCount("aborted")).toBe(0));
    } finally {
      client.abort(); if (!cancelled.mock.calls.length) controller?.close();
      await http.close(); await rm(root, { recursive: true, force: true });
    }
  });
});

describe("headless SSE disconnect handling", () => {
  it("classifies premature close as client disconnect only when client is gone", () => {
    const err = Object.assign(new Error("Premature close"), { code: "ERR_STREAM_PREMATURE_CLOSE" });
    const live = new AbortController();
    const aborted = new AbortController();
    aborted.abort();
    expect(isClientDisconnectError(err, { destroyed: false }, { destroyed: false, writableEnded: false }, live.signal)).toBe(false);
    expect(isClientDisconnectError(err, { destroyed: false }, { destroyed: true, writableEnded: false }, live.signal)).toBe(true);
    expect(isClientDisconnectError(err, { destroyed: false }, { destroyed: false, writableEnded: false }, aborted.signal)).toBe(true);
    expect(isClientDisconnectError(new Error("boom"), { destroyed: true }, { destroyed: true, writableEnded: false }, aborted.signal)).toBe(false);
  });

  it("does not log gateway.http.error HTTP 500 when an SSE client disconnects cleanly from /api/v1/members/events", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-headless-sse-close-"));
    const cancelled = vi.fn();
    let controller!: ReadableStreamDefaultController<Uint8Array>;
    const stderrChunks: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrChunks.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);
    const http = await serve("headless", root, async () => {
      return new Response(new ReadableStream<Uint8Array>({
        start(source) {
          controller = source;
          source.enqueue(new TextEncoder().encode("event: ready\ndata: {}\n\n"));
        },
        cancel: cancelled,
      }), { headers: { "content-type": "text/event-stream" } });
    });
    const client = new AbortController();
    try {
      const response = await fetch(`${http.gateway}/api/v1/members/events`, { signal: client.signal });
      expect(new TextDecoder().decode((await response.body!.getReader().read()).value)).toContain("event: ready");
      client.abort();
      await vi.waitFor(() => expect(cancelled).toHaveBeenCalledOnce(), { timeout: 1_000 });
      await new Promise(resolve => setTimeout(resolve, 50));
      const joined = stderrChunks.join("");
      expect(joined).not.toContain("gateway.http.error");
      expect(joined).not.toContain("Premature close");
    } finally {
      stderrSpy.mockRestore();
      client.abort();
      if (!cancelled.mock.calls.length) controller?.close();
      await http.close();
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe("client disconnect before JSON response writes", () => {
  it("classifies ERR_STREAM_DESTROYED as client disconnect only when client is gone", () => {
    const err = Object.assign(
      new Error("Cannot pipe to a closed or destroyed stream"),
      { code: "ERR_STREAM_DESTROYED" },
    );
    const live = new AbortController();
    const aborted = new AbortController();
    aborted.abort();
    expect(isClientDisconnectError(err, { destroyed: false }, { destroyed: false, writableEnded: false }, live.signal)).toBe(false);
    expect(isClientDisconnectError(err, { destroyed: false }, { destroyed: true, writableEnded: false }, live.signal)).toBe(true);
    expect(isClientDisconnectError(err, { destroyed: true }, { destroyed: false, writableEnded: false }, live.signal)).toBe(true);
    expect(isClientDisconnectError(err, { destroyed: false }, { destroyed: false, writableEnded: false }, aborted.signal)).toBe(true);
  });

  for (const adapter of ["headless", "packaged"] as const) {
    it(`${adapter}: does not throw ERR_STREAM_DESTROYED or log gateway.http.error HTTP 500 when client disconnects before handler resolves`, async () => {
      const root = await mkdtemp(join(tmpdir(), `nexus-${adapter}-t1892-`));
      let resolveRelease!: () => void;
      const release = new Promise<void>((resolve) => { resolveRelease = resolve; });
      const bodyCancelled = vi.fn();
      const stderrChunks: string[] = [];
      const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
        stderrChunks.push(String(chunk));
        return true;
      }) as typeof process.stderr.write);
      const http = await serve(adapter, root, async () => {
        await release;
        return new Response(
          new ReadableStream<Uint8Array>({
            start(source) {
              source.enqueue(new TextEncoder().encode(JSON.stringify({ ok: true, providers: [] })));
              source.close();
            },
            cancel: bodyCancelled,
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      });
      const client = new AbortController();
      try {
        const pending = fetch(`${http.gateway}/api/v1/mcp/grants/effective?agent=a_test`, {
          signal: client.signal,
        }).catch(() => undefined);
        await vi.waitFor(() => expect(http.exchanges.length).toBe(1), { timeout: 1_000 });
        client.abort();
        await pending;
        // Wait until the server side observes the closed socket before resolving the slow handler.
        await vi.waitFor(
          () => expect(http.exchanges[0]!.res.destroyed || http.exchanges[0]!.req.destroyed).toBe(true),
          { timeout: 1_000 },
        );
        resolveRelease();
        await Promise.all(http.completed);
        await vi.waitFor(() => expect(bodyCancelled).toHaveBeenCalledOnce(), { timeout: 1_000 });
        const joined = stderrChunks.join("");
        expect(joined).not.toContain("gateway.http.error");
        expect(joined).not.toContain("Cannot pipe to a closed or destroyed stream");
      } finally {
        stderrSpy.mockRestore();
        resolveRelease();
        client.abort();
        await http.close();
        await rm(root, { recursive: true, force: true });
      }
    });
  }

  it("tunnel: writeTunnelFetchResponse cancels body without throwing ERR_STREAM_DESTROYED when response socket is already closed", async () => {
    const bodyCancelled = vi.fn();
    const response = new Response(
      new ReadableStream<Uint8Array>({
        start(source) {
          source.enqueue(new TextEncoder().encode(JSON.stringify({ ok: true })));
          source.close();
        },
        cancel: bodyCancelled,
      }),
      { status: 200, headers: { "content-type": "application/json" } },
    );
    const closedRes = {
      destroyed: false,
      writableEnded: false,
      writableFinished: false,
      headersSent: false,
      socket: { destroyed: true },
      setHeader: vi.fn(),
      end: vi.fn(),
    } as unknown as ServerResponse;

    expect(isTunnelResponseClosed(closedRes)).toBe(true);
    await expect(
      writeTunnelFetchResponse(closedRes, response, new AbortController().signal),
    ).resolves.toBeUndefined();
    expect(bodyCancelled).toHaveBeenCalledOnce();
    expect(closedRes.setHeader).not.toHaveBeenCalled();

    const pipeErr = Object.assign(new Error("Cannot pipe to a closed or destroyed stream"), {
      code: "ERR_STREAM_DESTROYED",
    });
    const aborted = new AbortController();
    aborted.abort();
    expect(
      isTunnelClientDisconnectError(
        pipeErr,
        { destroyed: false },
        { destroyed: false, writableEnded: false },
        aborted.signal,
      ),
    ).toBe(true);
  });
});
