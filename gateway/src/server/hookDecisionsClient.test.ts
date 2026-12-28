// @vitest-environment node
import { EventEmitter } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { observeScoped } from "../routes/api/agui.observe";
import { makeDispatch } from "../routes/api/v1/$";
import { isLocalOperatorWebAuthMode } from "./auth/webAuthMode";
import { asLocalOperator, asLocalOperatorHandler, testLocalOperatorDeps } from "../test/localOperator";
import { Kind, Locality, Tier } from "../shared/types";
import { handleWs } from "./agui/ws.mjs";
import * as headlessGateway from "./gateway/headless";
import { issueBearerToken } from "./identity/bearer";
import { migrateGatewayStore } from "./store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "./store/tests/durableTestSchema";

interface HookDecisionsClientLike {
  subscribe(
    sessionId: string,
    handlers: {
      onSnapshot?: (frame: Record<string, unknown>) => void;
      onOpen?: (frame: Record<string, unknown>) => void;
      onSettled?: (frame: Record<string, unknown>) => void;
    },
    defaults?: { agentId?: string; runtimeId?: string },
  ): () => void;
  list(sessionId: string): Promise<Record<string, unknown>[]>;
  respond(
    sessionId: string,
    requestId: string,
    body: unknown,
  ): Promise<{ status: number; body: unknown }>;
  close(): void;
}

interface HookDecisionsModule {
  createHookDecisionsClient: (
    opts?: Record<string, unknown>,
  ) => HookDecisionsClientLike;
  getSharedHookDecisionsClient?: () => HookDecisionsClientLike;
  closeSharedHookDecisionsClient: () => void;
}

async function loadHookDecisionsModule(): Promise<HookDecisionsModule> {
  const url = new URL("./hookDecisionsClient.mjs", import.meta.url).href;
  return (await import(/* @vite-ignore */ url)) as HookDecisionsModule;
}

async function createClientUnderTest(
  opts?: Record<string, unknown>,
): Promise<HookDecisionsClientLike> {
  const mod = await loadHookDecisionsModule();
  return mod.createHookDecisionsClient(opts);
}

interface FakeDaemonServer {
  nexusHome: string;
  socketPath: string;
  token: string;
  streamIncarnation: string;
  readonly subscribeCount: number;
  readonly activeSubscribers: number;
  readonly activeSockets: number;
  readonly respondCalls: Array<{
    sessionId: string;
    requestId: string;
    body: unknown;
  }>;
  readonly listCalls: Array<{ sessionId?: string }>;
  getOpenItems(): Record<string, unknown>[];
  pushOpen(
    item: Record<string, unknown>,
    opts?: { seq?: number; chunkBytes?: number; chunkDelayMs?: number },
  ): void;
  pushSettled(
    event: Record<string, unknown>,
    opts?: { seq?: number },
  ): void;
  pushResyncSnapshot(
    items: Record<string, unknown>[],
    opts?: {
      streamIncarnation?: string;
      agentId?: string;
      sessionId?: string;
      runtimeId?: string;
    },
  ): void;
  setOpenItems(items: Record<string, unknown>[]): void;
  setRespondHandler(
    fn: (req: {
      sessionId: string;
      requestId: string;
      body: unknown;
      socket: net.Socket;
    }) =>
      | { status: number; body: unknown }
      | Promise<{ status: number; body: unknown } | "hang">
      | "hang",
  ): void;
  setListHandler(
    fn: (req: {
      sessionId?: string;
      socket: net.Socket;
      defaultItems: Record<string, unknown>[];
    }) =>
      | { items: Record<string, unknown>[]; chunkBytes?: number; chunkDelayMs?: number }
      | Promise<
          | { items: Record<string, unknown>[]; chunkBytes?: number; chunkDelayMs?: number }
          | "hang"
        >
      | "hang",
  ): void;
  close(): Promise<void>;
}

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) {
    await fn();
  }
});

async function writeChunkedUtf8(
  sock: net.Socket,
  payload: unknown,
  chunkBytes: number,
  chunkDelayMs: number,
): Promise<void> {
  const buf = Buffer.from(`${JSON.stringify(payload)}\n`, "utf8");
  for (let offset = 0; offset < buf.length; offset += chunkBytes) {
    if (sock.destroyed || !sock.writable) return;
    sock.write(buf.subarray(offset, Math.min(offset + chunkBytes, buf.length)));
    if (chunkDelayMs > 0) {
      await new Promise((r) => setTimeout(r, chunkDelayMs));
    }
  }
}

async function startFakeHookDecisionsDaemon(opts: {
  nexusHome?: string;
  token?: string;
  streamIncarnation?: string;
  initialItems?: Record<string, unknown>[];
  beforeSnapshot?: Record<string, unknown>[];
} = {}): Promise<FakeDaemonServer> {
  const nexusHome =
    opts.nexusHome ?? (await mkdtemp(join(tmpdir(), "nexus-hd-test-")));
  if (!opts.nexusHome) {
    cleanups.push(() => rm(nexusHome, { recursive: true, force: true }));
  }
  const dir = join(nexusHome, "hook-decisions");
  await mkdir(dir, { recursive: true, mode: 0o700 });

  const token = opts.token ?? `tok_${Math.random().toString(36).slice(2)}`;
  const streamIncarnation =
    opts.streamIncarnation ?? `inc_${Math.random().toString(36).slice(2)}`;
  const socketPath = join(dir, "hook-decisions.sock");
  await rm(socketPath, { force: true });

  let openItems: Record<string, unknown>[] = [...(opts.initialItems ?? [])];
  let eventSeq = 0;
  let subscribeCount = 0;
  const allSockets = new Set<net.Socket>();
  const subscribers = new Set<{
    socket: net.Socket;
    sessionFilter?: string;
  }>();
  const respondCalls: Array<{
    sessionId: string;
    requestId: string;
    body: unknown;
  }> = [];
  const listCalls: Array<{ sessionId?: string }> = [];

  let respondHandler: (req: {
    sessionId: string;
    requestId: string;
    body: unknown;
    socket: net.Socket;
  }) =>
    | { status: number; body: unknown }
    | Promise<{ status: number; body: unknown } | "hang">
    | "hang" = () => ({
    status: 404,
    body: { error: "not_found" },
  });

  let listHandler:
    | ((req: {
        sessionId?: string;
        socket: net.Socket;
        defaultItems: Record<string, unknown>[];
      }) =>
        | { items: Record<string, unknown>[]; chunkBytes?: number; chunkDelayMs?: number }
        | Promise<
            | { items: Record<string, unknown>[]; chunkBytes?: number; chunkDelayMs?: number }
            | "hang"
          >
        | "hang")
    | undefined;

  const writeLine = (sock: net.Socket, payload: unknown) => {
    if (!sock.destroyed && sock.writable) {
      sock.write(`${JSON.stringify(payload)}\n`);
    }
  };

  const server = net.createServer((sock) => {
    allSockets.add(sock);
    sock.on("close", () => allSockets.delete(sock));
    sock.on("error", () => allSockets.delete(sock));

    let buf = "";
    let handled = false;
    sock.on("data", (chunk) => {
      if (handled) return;
      buf += chunk.toString("utf8");
      const nl = buf.indexOf("\n");
      if (nl === -1) return;
      handled = true;
      const line = buf.slice(0, nl);
      let req: Record<string, unknown>;
      try {
        req = JSON.parse(line) as Record<string, unknown>;
      } catch {
        writeLine(sock, { error: "invalid_json" });
        sock.end();
        return;
      }
      if (req.token !== token) {
        writeLine(sock, { error: "unauthorized" });
        sock.end();
        return;
      }
      const op = req.op;
      const sessionFilter =
        typeof req.sessionId === "string" ? req.sessionId : undefined;
      if (op === "subscribe") {
        subscribeCount += 1;
        const items = sessionFilter
          ? openItems.filter((i) => i.sessionId === sessionFilter)
          : [...openItems];
        for (const frame of opts.beforeSnapshot ?? []) writeLine(sock, frame);
        const first = items[0];
        writeLine(sock, {
          t: "acp.requests.snapshot",
          agentId: typeof first?.agentId === "string" ? first.agentId : "",
          sessionId:
            typeof first?.sessionId === "string"
              ? first.sessionId
              : (sessionFilter ?? ""),
          runtimeId:
            typeof first?.runtimeId === "string"
              ? first.runtimeId
              : (sessionFilter ?? ""),
          streamIncarnation,
          seq: 0,
          items,
        });
        const entry = { socket: sock, sessionFilter };
        subscribers.add(entry);
        sock.on("close", () => subscribers.delete(entry));
        sock.on("error", () => subscribers.delete(entry));
        return;
      }
      if (op === "list") {
        listCalls.push({ sessionId: sessionFilter });
        const defaultItems = sessionFilter
          ? openItems.filter((i) => i.sessionId === sessionFilter)
          : [...openItems];
        if (!listHandler) {
          writeLine(sock, { items: defaultItems });
          sock.end();
          return;
        }
        void Promise.resolve(
          listHandler({ sessionId: sessionFilter, socket: sock, defaultItems }),
        ).then(async (res) => {
          if (res === "hang" || sock.destroyed) return;
          if (res.chunkBytes) {
            await writeChunkedUtf8(
              sock,
              { items: res.items },
              res.chunkBytes,
              res.chunkDelayMs ?? 1,
            );
          } else {
            writeLine(sock, { items: res.items });
          }
          if (!sock.destroyed) sock.end();
        });
        return;
      }
      if (op === "respond") {
        if (typeof req.sessionId !== "string") {
          writeLine(sock, { error: "missing_session_id" });
          sock.end();
          return;
        }
        if (typeof req.requestId !== "string") {
          writeLine(sock, { error: "missing_request_id" });
          sock.end();
          return;
        }
        const call = {
          sessionId: req.sessionId,
          requestId: req.requestId,
          body: req.body,
        };
        respondCalls.push(call);
        void Promise.resolve(
          respondHandler({ ...call, socket: sock }),
        ).then((resp) => {
          if (resp === "hang" || sock.destroyed) return;
          writeLine(sock, resp);
          sock.end();
        });
        return;
      }
      writeLine(sock, { error: "unknown_op" });
      sock.end();
    });
  });

  await new Promise<void>((resolveListen, rejectListen) => {
    server.once("error", rejectListen);
    server.listen(socketPath, () => {
      server.removeListener("error", rejectListen);
      resolveListen();
    });
  });

  const manifestPath = join(dir, "endpoint.json");
  await writeFile(
    manifestPath,
    `${JSON.stringify({ version: 1, socketPath, token, streamIncarnation }, null, 2)}\n`,
    { mode: 0o600 },
  );

  let closed = false;
  const close = async () => {
    if (closed) return;
    closed = true;
    for (const sock of [...allSockets]) {
      sock.destroy();
    }
    allSockets.clear();
    subscribers.clear();
    await new Promise<void>((resolveClose) => server.close(() => resolveClose()));
  };
  cleanups.push(close);

  return {
    nexusHome,
    socketPath,
    token,
    streamIncarnation,
    get subscribeCount() {
      return subscribeCount;
    },
    get activeSubscribers() {
      return subscribers.size;
    },
    get activeSockets() {
      return allSockets.size;
    },
    respondCalls,
    listCalls,
    getOpenItems() {
      return [...openItems];
    },
    setOpenItems(items) {
      openItems = [...items];
    },
    pushOpen(item, pushOpts) {
      openItems.push(item);
      eventSeq = pushOpts?.seq ?? eventSeq + 1;
      const frame = {
        t: "acp.request",
        streamIncarnation,
        seq: eventSeq,
        ...item,
      };
      for (const sub of subscribers) {
        if (sub.sessionFilter && sub.sessionFilter !== item.sessionId) continue;
        if (pushOpts?.chunkBytes) {
          void writeChunkedUtf8(
            sub.socket,
            frame,
            pushOpts.chunkBytes,
            pushOpts.chunkDelayMs ?? 1,
          );
        } else {
          writeLine(sub.socket, frame);
        }
      }
    },
    pushSettled(event, pushOpts) {
      openItems = openItems.filter((i) => i.requestId !== event.requestId);
      eventSeq = pushOpts?.seq ?? eventSeq + 1;
      const frame = {
        t: "acp.request.settled",
        streamIncarnation,
        seq: eventSeq,
        ...event,
      };
      for (const sub of subscribers) {
        if (sub.sessionFilter && sub.sessionFilter !== event.sessionId) {
          continue;
        }
        writeLine(sub.socket, frame);
      }
    },
    pushResyncSnapshot(items, snapOpts) {
      openItems = [...items];
      for (const sub of subscribers) {
        const filtered = sub.sessionFilter
          ? openItems.filter((i) => i.sessionId === sub.sessionFilter)
          : [...openItems];
        const first = filtered[0];
        writeLine(sub.socket, {
          t: "acp.requests.snapshot",
          agentId:
            snapOpts?.agentId ??
            (typeof first?.agentId === "string" ? first.agentId : ""),
          sessionId:
            snapOpts?.sessionId ??
            (typeof first?.sessionId === "string"
              ? first.sessionId
              : (sub.sessionFilter ?? "")),
          runtimeId:
            snapOpts?.runtimeId ??
            (typeof first?.runtimeId === "string"
              ? first.runtimeId
              : (sub.sessionFilter ?? "")),
          streamIncarnation: snapOpts?.streamIncarnation ?? streamIncarnation,
          seq: 0,
          items: filtered,
        });
      }
    },
    setRespondHandler(fn) {
      respondHandler = fn;
    },
    setListHandler(fn) {
      listHandler = fn;
    },
    close,
  };
}

class FakeSocket extends EventEmitter {
  sent: string[] = [];
  closed: { code?: number; reason?: string } | null = null;
  bufferedAmount = 0;

  send(data: string | Buffer) {
    this.sent.push(String(data));
  }

  close(code?: number, reason?: string) {
    this.closed = { code, reason };
    this.emit("close");
  }
}

function controlledTextStream() {
  const encoder = new TextEncoder();
  let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
  return {
    stream: new ReadableStream<Uint8Array>({
      start(c) {
        controller = c;
      },
    }),
    enqueue(chunk: string) {
      controller?.enqueue(encoder.encode(chunk));
    },
    close() {
      const c = controller;
      controller = undefined;
      try {
        c?.close();
      } catch {
        // Stream may already be closed or cancelled by handle.close().
      }
    },
  };
}

function bindSessionWs(
  client: HookDecisionsClientLike,
  opts: {
    agentName?: string;
    agentId?: string;
    sessionId?: string;
    runtimeId?: string;
    observe?: (req: Request) => Promise<Response>;
    fetchHandler?: (req: Request) => Promise<Response>;
  } = {},
) {
  const agentName = opts.agentName ?? "target";
  const agentId = opts.agentId ?? "a_target";
  const sessionId = opts.sessionId ?? "s_target";
  const sse = controlledTextStream();
  const socket = new FakeSocket();
  const headers: Record<string, string> = {
    "content-type": "text/event-stream",
    "x-nexus-agent-name": agentName,
    "x-nexus-agent-id": agentId,
    "x-nexus-session-id": sessionId,
  };
  if (opts.runtimeId) {
    headers["x-nexus-runtime-id"] = opts.runtimeId;
  }
  const handle = handleWs(
    socket,
    new Request(
      `http://localhost/api/agui/ws?session=${encodeURIComponent(agentName)}&agentId=${encodeURIComponent(agentId)}`,
    ),
    {
      observe:
        opts.observe ??
        (async () =>
          new Response(sse.stream, {
            status: 200,
            headers,
          })),
      hookDecisions: client,
      fetchHandler: opts.fetchHandler,
    } as Record<string, unknown>,
  );
  cleanups.push(() => {
    handle.close();
    sse.close();
  });
  return {
    socket,
    handle,
    sse,
    frames: () =>
      socket.sent.map((raw) => JSON.parse(raw) as Record<string, unknown>),
  };
}

function samplePendingItem(overrides: Record<string, unknown> = {}) {
  return {
    requestId: "req_001",
    method: "session/request_permission",
    agentId: "a_target",
    sessionId: "s_target",
    runtimeId: "r_target",
    harness: "agy",
    createdAtMs: 1700000000000,
    deadlineAtMs: 1700000060000,
    deadlineMs: 60000,
    params: {
      sessionId: "s_target",
      toolCall: {
        toolCallId: "tc_1",
        title: "Run shell command",
        kind: "execute",
        status: "pending",
      },
      options: [
        { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
        { optionId: "reject_once", name: "Reject once", kind: "reject_once" },
      ],
    },
    ...overrides,
  };
}

function sampleElicitationItem(overrides: Record<string, unknown> = {}) {
  return {
    requestId: "req_elicit_001",
    method: "elicitation/create",
    agentId: "a_target",
    sessionId: "s_target",
    runtimeId: "r_target",
    harness: "claude",
    createdAtMs: 1700000000100,
    deadlineAtMs: 1700000060100,
    deadlineMs: 60000,
    params: {
      sessionId: "s_target",
      message: "Provide staging API key",
      requestedSchema: {
        type: "object",
        properties: { apiKey: { type: "string" } },
      },
    },
    ...overrides,
  };
}

const VALID_DIGEST_A = "a".repeat(64);
const VALID_DIGEST_B = "0123456789abcdef".repeat(4);

async function createHttpFixture(
  nexusHome: string,
  opts: {
    authMode?: "local" | "remote";
    seed?: (db: Client) => Promise<void>;
  } = {},
) {
  const db: Client = createClient({ url: ":memory:" });
  cleanups.push(() => db.close());
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  if (opts.seed) {
    await opts.seed(db);
  } else {
    await seedTestIdentity(db, {
      agentId: "a_target", name: "target", role: "default", tier: "agent",
      metadataJson: '{"ownerAgentId":"a_owner","ownerProject":"default","accessGrants":[{"principalName":"viewer-a","principalAgentId":"a_viewer","principalProject":"proj_a","role":"viewer"},{"principalName":"coowner-a","principalAgentId":"a_coowner","principalProject":"proj_a","role":"co_owner"}]}',
    });
    await seedTestIdentity(db, { agentId: "a_unowned", name: "unowned", role: "default", tier: "agent" });
    await seedTestRuntime(db, { runtimeId: "r_target", agentId: "a_target", sessionId: "s_target", harness: "agy", mode: "headed", status: "online" });
    await seedTestRuntime(db, { runtimeId: "r_unowned", agentId: "a_unowned", sessionId: "s_unowned", harness: "agy", mode: "headed", status: "online" });
  }
  const hookDecisions = await createClientUnderTest({ nexusHome });
  cleanups.push(() => hookDecisions.close());
  const authMode = opts.authMode ?? "remote";
  const rawDispatch = makeDispatch({
    ...(isLocalOperatorWebAuthMode(authMode) ? testLocalOperatorDeps : {}),
    db: async () => db,
    canonicalDb: () => db,
    authMode,
    hookDecisions,
  } as Parameters<typeof makeDispatch>[0]);
  // The local operator (Lens, the CLI) sends its daemon token; remote mode has no local operator.
  const dispatch = isLocalOperatorWebAuthMode(authMode) ? asLocalOperator(rawDispatch) : rawDispatch;

  async function token(
    scopes: string[] = ["agent:read", "message:send", "agent:configure"],
    actor:
      | string
      | {
          name: string;
          agentId?: string;
          sessionId?: string;
          project?: string;
          kind?: Kind;
          tier?: Tier;
        } = "a_owner",
  ) {
    const spec =
      typeof actor === "string"
        ? { name: actor, agentId: actor }
        : actor;
    return (
      await issueBearerToken(
        {
          actor: {
            name: spec.name,
            ...(spec.agentId ? { agentId: spec.agentId } : {}),
            ...(spec.sessionId ? { sessionId: spec.sessionId } : {}),
            project: spec.project ?? "default",
            kind: spec.kind ?? Kind.Agent,
            locality: Locality.Local,
            tier: spec.tier ?? Tier.Agent,
            scopes: scopes as never[],
            credentialFacet: "machine",
          },
          scopes: scopes as never[],
        },
        { db, now: Date.now },
      )
    ).accessToken;
  }

  return { db, dispatch, token, hookDecisions };
}

function errorCodeOf(body: unknown): string | undefined {
  if (!body || typeof body !== "object") return undefined;
  const err = (body as Record<string, unknown>).error;
  if (typeof err === "string") return err;
  if (err && typeof err === "object") {
    const code = (err as Record<string, unknown>).code;
    if (typeof code === "string") return code;
  }
  return undefined;
}

describe("Gateway hook-decisions relay", () => {
  // ── 1. WS live flow + contiguous per-session seq ─────────────────────────
  describe("1. WS live flow & contiguous per-session seq", () => {
    it("emits session.bound -> acp.requests.snapshot (seq 0) -> live acp.request (seq 1) -> acp.request.settled (seq 2) even when daemon seq jumps", async () => {
      const daemon = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_ws_1",
      });
      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
      });
      cleanups.push(() => client.close());

      const ws = bindSessionWs(client, { runtimeId: "r_target" });

      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.requests.snapshot"))
        .toBe(true);

      expect(ws.frames()[0]).toEqual({
        t: "session.bound",
        agentId: "a_target",
        sessionId: "s_target",
      });

      const snap = ws.frames()[1]!;
      expect(snap).toMatchObject({
        t: "acp.requests.snapshot",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        seq: 0,
        items: [],
      });
      expect(typeof snap.streamIncarnation).toBe("string");
      expect((snap.streamIncarnation as string).length).toBeGreaterThan(0);

      // Daemon global seq jumps to 42; Gateway must emit contiguous per-session seq: 1.
      const item = samplePendingItem();
      daemon.pushOpen(item, { seq: 42 });
      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.request"))
        .toBe(true);

      const openFrame = ws.frames().find((f) => f.t === "acp.request")!;
      expect(openFrame).toMatchObject({
        t: "acp.request",
        streamIncarnation: snap.streamIncarnation,
        seq: 1,
        requestId: "req_001",
        method: "session/request_permission",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        harness: "agy",
      });

      // Daemon global seq jumps to 99; Gateway must emit contiguous per-session seq: 2.
      daemon.pushSettled(
        {
          requestId: "req_001",
          agentId: "a_target",
          sessionId: "s_target",
          runtimeId: "r_target",
          state: "settled",
          resolvedBy: "lens",
          selectedOptionId: "allow_once",
          settledAtMs: 1700000005000,
        },
        { seq: 99 },
      );
      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.request.settled"))
        .toBe(true);

      expect(ws.frames().find((f) => f.t === "acp.request.settled")).toEqual({
        t: "acp.request.settled",
        streamIncarnation: snap.streamIncarnation,
        seq: 2,
        requestId: "req_001",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        state: "settled",
        resolvedBy: "lens",
        selectedOptionId: "allow_once",
        settledAtMs: 1700000005000,
      });
    });

    it("never auto-answers an open request when zero WS clients are attached", async () => {
      const openItem = samplePendingItem({ requestId: "req_no_ws" });
      const daemon = await startFakeHookDecisionsDaemon({
        initialItems: [openItem],
      });
      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
      });
      cleanups.push(() => client.close());

      // Wait briefly with zero WS subscribers attached.
      await new Promise((r) => setTimeout(r, 120));

      expect(daemon.respondCalls).toEqual([]);
      expect(daemon.getOpenItems()).toEqual([openItem]);
      expect(await client.list("s_target")).toEqual([openItem]);
    });
  });

  // ── 2. Non-empty, strictly fresh streamIncarnation invariants ────────────
  describe("2. Non-empty, strictly fresh streamIncarnation invariants", () => {
    it("reports unavailable, not an empty snapshot, while the daemon service is absent and a fresh snapshot when it comes online", async () => {
      const emptyHome = await mkdtemp(join(tmpdir(), "nexus-hd-later-"));
      cleanups.push(() => rm(emptyHome, { recursive: true, force: true }));

      const client = await createClientUnderTest({
        nexusHome: emptyHome,
        reconnectBaseMs: 25,
        reconnectMaxMs: 60,
      });
      cleanups.push(() => client.close());

      const ws = bindSessionWs(client);
      const snapshots = () =>
        ws.frames().filter((f) => f.t === "acp.requests.snapshot");
      const unavailable = () =>
        ws.frames().filter((f) => f.t === "acp.requests.unavailable");

      await expect.poll(() => unavailable().length).toBe(1);
      expect(unavailable()[0]).toEqual({
        t: "acp.requests.unavailable",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: expect.any(String),
        status: 503,
        error: {
          code: "hook_decisions_unavailable",
          message: expect.any(String),
        },
      });
      expect(snapshots()).toEqual([]);

      // Now bring the daemon online holding an open request.
      const onlineItem = samplePendingItem({ requestId: "req_online_1" });
      await startFakeHookDecisionsDaemon({
        nexusHome: emptyHome,
        streamIncarnation: "inc_came_online",
        initialItems: [onlineItem],
      });

      await expect
        .poll(() =>
          snapshots().some(
            (s) => Array.isArray(s.items) && s.items.length === 1,
          ),
        )
        .toBe(true);

      const onlineSnap = snapshots().find(
        (s) => Array.isArray(s.items) && s.items.length === 1,
      )!;
      expect(onlineSnap).toMatchObject({
        t: "acp.requests.snapshot",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        seq: 0,
        items: [onlineItem],
      });
      expect(typeof onlineSnap.streamIncarnation).toBe("string");
      expect((onlineSnap.streamIncarnation as string).length).toBeGreaterThan(0);
    });

    it("sends session.bound and then unavailable to every socket that opens during an outage", async () => {
      const emptyHome = await mkdtemp(join(tmpdir(), "nexus-hd-outage-"));
      cleanups.push(() => rm(emptyHome, { recursive: true, force: true }));
      const client = await createClientUnderTest({
        nexusHome: emptyHome,
        reconnectBaseMs: 60_000,
        reconnectMaxMs: 60_000,
      });
      cleanups.push(() => client.close());

      // The first socket finds the outage; the second opens while it is already known, with the
      // next connection attempt far away.
      for (let opened = 0; opened < 2; opened += 1) {
        const ws = bindSessionWs(client);
        await expect.poll(() => ws.frames().length).toBeGreaterThanOrEqual(2);
        expect(ws.frames().slice(0, 2).map((f) => f.t)).toEqual([
          "session.bound",
          "acp.requests.unavailable",
        ]);
      }
    });

    it("reconnects after daemon restart (new endpoint.json & socket) with a strictly distinct streamIncarnation and preserves open items", async () => {
      const daemon1 = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_boot_1",
      });
      const client = await createClientUnderTest({
        nexusHome: daemon1.nexusHome,
        reconnectBaseMs: 25,
        reconnectMaxMs: 80,
      });
      cleanups.push(() => client.close());

      const ws = bindSessionWs(client);
      const snapshots = () =>
        ws.frames().filter((f) => f.t === "acp.requests.snapshot");

      await expect.poll(() => snapshots().length).toBe(1);
      const firstInc = snapshots()[0]!.streamIncarnation as string;
      expect(firstInc.length).toBeGreaterThan(0);

      // Restart daemon with a new endpoint.json, new socket, and reloaded open item.
      await daemon1.close();
      const reloadedItem = samplePendingItem({ requestId: "req_reloaded" });
      await startFakeHookDecisionsDaemon({
        nexusHome: daemon1.nexusHome,
        streamIncarnation: "inc_boot_2",
        initialItems: [reloadedItem],
      });

      await expect
        .poll(() =>
          snapshots().some(
            (s) =>
              Array.isArray(s.items) &&
              s.items.some(
                (i) => (i as Record<string, unknown>).requestId === "req_reloaded",
              ),
          ),
        )
        .toBe(true);

      const secondSnap = snapshots().at(-1)!;
      expect(secondSnap).toMatchObject({
        t: "acp.requests.snapshot",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        seq: 0,
        items: [reloadedItem],
      });
      expect(typeof secondSnap.streamIncarnation).toBe("string");
      expect((secondSnap.streamIncarnation as string).length).toBeGreaterThan(0);
      expect(secondSnap.streamIncarnation).not.toBe(firstInc);
    });

    it("mints a strictly distinct streamIncarnation on daemon lag resync even when daemon sends the SAME streamIncarnation, followed by seq 1", async () => {
      const daemon = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_same_across_lag",
      });
      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
      });
      cleanups.push(() => client.close());

      const ws = bindSessionWs(client, { runtimeId: "r_target" });
      const snapshots = () =>
        ws.frames().filter((f) => f.t === "acp.requests.snapshot");

      await expect.poll(() => snapshots().length).toBe(1);
      const initialSnap = snapshots()[0]!;
      const initialInc = initialSnap.streamIncarnation as string;
      expect(initialInc.length).toBeGreaterThan(0);

      // Push one live event before lag (seq 1).
      const item1 = samplePendingItem({ requestId: "req_before_lag" });
      daemon.pushOpen(item1, { seq: 10 });
      await expect
        .poll(() =>
          ws
            .frames()
            .some(
              (f) => f.t === "acp.request" && f.requestId === "req_before_lag",
            ),
        )
        .toBe(true);

      // Simulate RecvError::Lagged: daemon emits a second acp.requests.snapshot
      // with the EXACT SAME daemon streamIncarnation.
      const item2 = samplePendingItem({ requestId: "req_after_lag_snap" });
      daemon.pushResyncSnapshot([item1, item2], {
        streamIncarnation: "inc_same_across_lag",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
      });

      await expect.poll(() => snapshots().length).toBe(2);
      const resyncSnap = snapshots()[1]!;
      expect(resyncSnap).toMatchObject({
        t: "acp.requests.snapshot",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        seq: 0,
        items: [item1, item2],
      });
      const resyncInc = resyncSnap.streamIncarnation as string;
      expect(typeof resyncInc).toBe("string");
      expect(resyncInc.length).toBeGreaterThan(0);
      expect(resyncInc).not.toBe(initialInc);

      // Next live event must carry the resync streamIncarnation with seq: 1.
      daemon.pushSettled(
        {
          requestId: "req_after_lag_snap",
          agentId: "a_target",
          sessionId: "s_target",
          runtimeId: "r_target",
          state: "settled",
          resolvedBy: "lens",
          selectedOptionId: "allow_once",
          settledAtMs: 1700000012345,
        },
        { seq: 77 },
      );

      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.request.settled"))
        .toBe(true);
      const settled = ws.frames().find((f) => f.t === "acp.request.settled")!;
      expect(settled).toMatchObject({
        t: "acp.request.settled",
        streamIncarnation: resyncInc,
        seq: 1,
        requestId: "req_after_lag_snap",
      });
    });
  });

  // ── 3. Canonical runtimeId reconciliation ────────────────────────────────
  describe("3. Canonical runtimeId reconciliation", () => {
    it("reconciles mismatched runtimeId on live acp.request via fresh snapshot (seq 0, new streamIncarnation) instead of sending a mismatched acp.request", async () => {
      const daemon = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_rt_reconcile",
      });
      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
      });
      cleanups.push(() => client.close());

      // No x-nexus-runtime-id header -> initial empty snapshot uses fallback runtimeId (s_target).
      const ws = bindSessionWs(client);
      const snapshots = () =>
        ws.frames().filter((f) => f.t === "acp.requests.snapshot");

      await expect.poll(() => snapshots().length).toBe(1);
      const initialSnap = snapshots()[0]!;
      expect(initialSnap).toMatchObject({
        t: "acp.requests.snapshot",
        sessionId: "s_target",
        runtimeId: "s_target",
        seq: 0,
        items: [],
      });
      const initialInc = initialSnap.streamIncarnation as string;
      expect(initialInc.length).toBeGreaterThan(0);

      // Live acp.request arrives with canonical runtimeId: "r_live".
      const liveItem = samplePendingItem({
        requestId: "req_live_rt",
        runtimeId: "r_live",
      });
      daemon.pushOpen(liveItem, { seq: 5 });

      // Gateway MUST reconcile with a fresh snapshot (seq 0, new streamIncarnation, runtimeId: "r_live").
      await expect.poll(() => snapshots().length).toBe(2);
      const reconciledSnap = snapshots()[1]!;
      expect(reconciledSnap).toMatchObject({
        t: "acp.requests.snapshot",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_live",
        seq: 0,
        items: [liveItem],
      });
      const reconciledInc = reconciledSnap.streamIncarnation as string;
      expect(reconciledInc.length).toBeGreaterThan(0);
      expect(reconciledInc).not.toBe(initialInc);

      // Must NOT have emitted a mismatched acp.request frame.
      expect(ws.frames().filter((f) => f.t === "acp.request")).toEqual([]);

      // Subsequent acp.request.settled uses the reconciled (streamIncarnation, runtimeId: "r_live", seq: 1).
      daemon.pushSettled(
        {
          requestId: "req_live_rt",
          agentId: "a_target",
          sessionId: "s_target",
          runtimeId: "r_live",
          state: "settled",
          resolvedBy: "lens",
          selectedOptionId: "allow_once",
          settledAtMs: 1700000020000,
        },
        { seq: 6 },
      );

      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.request.settled"))
        .toBe(true);
      const settled = ws.frames().find((f) => f.t === "acp.request.settled")!;
      expect(settled).toMatchObject({
        t: "acp.request.settled",
        streamIncarnation: reconciledInc,
        runtimeId: "r_live",
        seq: 1,
        requestId: "req_live_rt",
      });
    });

    it("keeps current offers across delayed opens and settlements from a retired runtime", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      const client = await createClientUnderTest({ nexusHome: daemon.nexusHome });
      cleanups.push(() => client.close());
      const ws = bindSessionWs(client, { runtimeId: "r_B" });
      const events = () => ws.frames().filter((f) => String(f.t).startsWith("acp."));
      await expect.poll(() => events().length).toBe(1);

      const current = samplePendingItem({ runtimeId: "r_B", requestId: "shared" });
      const marker = samplePendingItem({ runtimeId: "r_B", requestId: "marker" });
      daemon.pushOpen(current);
      for (const requestId of ["old", "shared"]) {
        const retired = samplePendingItem({ runtimeId: "r_A", requestId });
        daemon.pushOpen(retired);
        daemon.pushSettled(retired);
      }
      daemon.pushOpen(marker);
      await expect.poll(() => events().at(-1)?.requestId).toBe("marker");
      expect(events().map((f) => [f.runtimeId, f.seq])).toEqual([
        ["r_B", 0], ["r_B", 1], ["r_B", 2],
      ]);

      const late = bindSessionWs(client, { runtimeId: "r_B" });
      await expect.poll(() => late.frames().at(-1)?.items).toEqual([current, marker]);
      daemon.pushSettled(current);
      await expect.poll(() => events().at(-1)?.t).toBe("acp.request.settled");
      expect(events().at(-1)).toMatchObject({ runtimeId: "r_B", seq: 3, requestId: "shared" });
    });

    it("retires visible offers once per outage and waits for the next daemon snapshot", async () => {
      const first = samplePendingItem();
      const second = samplePendingItem({ requestId: "second" });
      const daemon = await startFakeHookDecisionsDaemon({ initialItems: [first, second] });
      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome, reconnectBaseMs: 10, reconnectMaxMs: 20,
      });
      cleanups.push(() => client.close());
      const ws = bindSessionWs(client);
      const events = () => ws.frames().filter((f) => String(f.t).startsWith("acp."));
      await expect.poll(() => events()[0]?.items).toEqual([first, second]);
      await daemon.close();
      await expect.poll(() => events()[1]?.t).toBe("acp.requests.unavailable");
      // Span several failed connection attempts. The existing viewer stays attached.
      await new Promise((resolve) => setTimeout(resolve, 100));
      const late = bindSessionWs(client);
      await expect.poll(() => late.frames().at(-1)?.t).toBe("acp.requests.unavailable");
      expect(events()).toHaveLength(2);
      const recovered = samplePendingItem({ requestId: "recovered" });
      await startFakeHookDecisionsDaemon({
        nexusHome: daemon.nexusHome,
        initialItems: [recovered],
        beforeSnapshot: [
          { t: "acp.request", ...second },
          { t: "acp.request.settled", ...first },
        ],
      });
      await expect.poll(() => events().at(-1)?.items).toEqual([recovered]);
      expect(events().map((f) => [f.t, f.seq])).toEqual([
        ["acp.requests.snapshot", 0],
        ["acp.requests.unavailable", undefined],
        ["acp.requests.snapshot", 0],
      ]);
      expect(events()[2]!.streamIncarnation).not.toBe(events()[0]!.streamIncarnation);
    });

    it("switches an attached viewer only after the canonical binding confirms a new runtime", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      const client = await createClientUnderTest({ nexusHome: daemon.nexusHome });
      cleanups.push(() => client.close());
      let active = "r_B";
      const bindingReads: string[] = [];
      const ws = bindSessionWs(client, {
        runtimeId: active,
        fetchHandler: async (req) => {
          const url = new URL(req.url);
          if (url.pathname !== "/api/v1/sessions/s_target/acp-requests") return new Response(null, { status: 404 });
          bindingReads.push(url.searchParams.get("agentId") ?? "");
          return Response.json({ agentId: "a_target", sessionId: "s_target", runtimeId: active, items: [] });
        },
      });
      const snapshots = () => ws.frames().filter((f) => f.t === "acp.requests.snapshot");
      await expect.poll(() => snapshots().length).toBe(1);
      daemon.pushOpen(samplePendingItem({ runtimeId: "r_A" }));
      await expect.poll(() => bindingReads).toEqual(["a_target"]);
      expect(snapshots()).toHaveLength(1);

      active = "r_C";
      const current = samplePendingItem({ runtimeId: active });
      daemon.pushOpen(current);
      await expect.poll(() => snapshots().at(-1)?.runtimeId).toBe(active);
      expect(snapshots().at(-1)).toMatchObject({ seq: 0, items: [current] });
      expect(snapshots()[0]?.streamIncarnation).not.toBe(snapshots()[1]?.streamIncarnation);
      daemon.pushSettled(samplePendingItem({ runtimeId: "r_B" }));
      daemon.pushSettled(current);
      await expect.poll(() => ws.frames().at(-1)?.t).toBe("acp.request.settled");
      expect(ws.frames().at(-1)).toMatchObject({ seq: 1, runtimeId: active });
    });

    it.each(["r_C", "r_A"])("reconciles a subsequent move to %s during a successful binding read", async (next) => {
      const daemon = await startFakeHookDecisionsDaemon();
      const client = await createClientUnderTest({ nexusHome: daemon.nexusHome });
      cleanups.push(() => client.close());
      let active = "r_A";
      const reads: string[] = [];
      let release!: () => void;
      const ws = bindSessionWs(client, {
        runtimeId: active,
        fetchHandler: async (req) => {
          if (!req.url.includes("/acp-requests?")) return new Response(null, { status: 404 });
          const sampled = active;
          reads.push(sampled);
          if (reads.length === 1) await new Promise<void>((done) => { release = done; });
          return Response.json({ sessionId: "s_target", agentId: "a_target", runtimeId: sampled, items: [] });
        },
      });
      const snaps = () => ws.frames().filter((f) => f.t === "acp.requests.snapshot");
      await expect.poll(() => snaps().at(-1)?.runtimeId).toBe("r_A");
      active = "r_B";
      daemon.pushOpen(samplePendingItem({ runtimeId: active, requestId: "b" }));
      await expect.poll(() => reads.slice()).toEqual(["r_B"]);
      active = next;
      const current = samplePendingItem({ runtimeId: active, requestId: "c" });
      daemon.pushOpen(current);
      // Ordered barrier: the subscriber has processed C before we release the read for B.
      const barrier = samplePendingItem({ runtimeId: "r_A", requestId: "barrier" });
      daemon.pushOpen(barrier);
      await expect.poll(() => ws.frames().at(-1)?.requestId).toBe("barrier");
      release();
      await expect.poll(() => ({ reads: reads.slice(), runtime: snaps().at(-1)?.runtimeId }), { timeout: 1200 })
        .toEqual({ reads: ["r_B", next], runtime: next });
      expect(snaps().at(-1)?.items).toEqual(next === "r_A" ? [current, barrier] : [current]);
    });

    it.each(["resnapshot", "unsubscribe"] as const)(
      "discards queued binding work on %s",
      async (boundary) => {
        const daemon = await startFakeHookDecisionsDaemon();
        const client = await createClientUnderTest({ nexusHome: daemon.nexusHome });
        cleanups.push(() => client.close());
        const reads: string[] = [];
        let release!: () => void;
        const ws = bindSessionWs(client, {
          runtimeId: "r_A",
          fetchHandler: async (req) => {
            if (!req.url.includes("/acp-requests?")) return new Response(null, { status: 404 });
            reads.push("r_B");
            if (reads.length === 1) await new Promise<void>((done) => { release = done; });
            return Response.json({ sessionId: "s_target", agentId: "a_target", runtimeId: "r_B" });
          },
        });
        const keeper = bindSessionWs(client, { runtimeId: "r_A" });
        const snapshots = () => ws.frames().filter((f) => f.t === "acp.requests.snapshot");
        await expect.poll(() => snapshots().length).toBe(1);
        daemon.pushOpen(samplePendingItem({ runtimeId: "r_B" }));
        await expect.poll(() => reads.length).toBe(1);
        daemon.pushOpen(samplePendingItem({ runtimeId: "r_C" }));
        daemon.pushOpen(samplePendingItem({ runtimeId: "r_A", requestId: "before" }));
        await expect.poll(() => ws.frames().at(-1)?.requestId).toBe("before");
        if (boundary === "resnapshot") {
          daemon.pushResyncSnapshot([], { sessionId: "s_target", runtimeId: "r_A" });
          await expect.poll(() => snapshots().length).toBe(2);
        } else {
          ws.handle.close();
        }
        release();
        daemon.pushOpen(samplePendingItem({ runtimeId: "r_A", requestId: "after" }));
        await expect.poll(() => keeper.frames().at(-1)?.requestId).toBe("after");
        expect(reads).toEqual(["r_B"]);
        expect(snapshots().map((f) => f.runtimeId)).toEqual(
          boundary === "resnapshot" ? ["r_A", "r_A"] : ["r_A"],
        );
      },
    );

    it("discards a binding read that finishes after an outage", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      const client = await createClientUnderTest({ nexusHome: daemon.nexusHome });
      cleanups.push(() => client.close());
      let finishRead: (() => void) | undefined;
      const ws = bindSessionWs(client, {
        runtimeId: "r_B",
        fetchHandler: async (req) => {
          if (!req.url.includes("/acp-requests?")) return new Response(null, { status: 404 });
          await new Promise<void>((resolve) => { finishRead = resolve; });
          return Response.json({ sessionId: "s_target", agentId: "a_target", runtimeId: "r_A" });
        },
      });
      const snapshots = () => ws.frames().filter((f) => f.t === "acp.requests.snapshot");
      await expect.poll(() => snapshots().length).toBe(1);
      daemon.pushOpen(samplePendingItem({ runtimeId: "r_A" }));
      await expect.poll(() => typeof finishRead).toBe("function");
      await daemon.close();
      await expect.poll(() => ws.frames().at(-1)?.t).toBe("acp.requests.unavailable");
      finishRead!();
      const current = samplePendingItem({ runtimeId: "r_B" });
      await startFakeHookDecisionsDaemon({ nexusHome: daemon.nexusHome, initialItems: [current] });
      await expect.poll(() => snapshots().at(-1)?.items).toEqual([current]);
      expect(snapshots().map((f) => f.runtimeId)).toEqual(["r_B", "r_B"]);
    });

    it("resolves canonical runtimeId from runtime_descriptors at GET and WS bind time (scoped by agent_id, preferring live over stopped)", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      const f = await createHttpFixture(daemon.nexusHome, {
        authMode: "local",
        seed: async (db) => {
          await seedTestIdentity(db, { agentId: "a_target", name: "target", role: "default", tier: "agent", metadataJson: '{"ownerAgentId":"a_owner"}' });
          await seedTestIdentity(db, { agentId: "a_other", name: "other", role: "default", tier: "agent", metadataJson: '{"ownerAgentId":"a_other_owner"}' });
          await seedTestIdentity(db, { agentId: "a_stopped_only", name: "stopped-only", role: "default", tier: "agent", metadataJson: '{"ownerAgentId":"a_owner"}' });
          await seedTestRuntime(db, { runtimeId: "r_target_stopped", agentId: "a_target", sessionId: "s_target", harness: "agy", mode: "headed", status: "stopped", updatedAt: 200 });
          await seedTestRuntime(db, { runtimeId: "r_target_live", agentId: "a_target", sessionId: "s_target", harness: "agy", mode: "headed", status: "online", updatedAt: 100 });
          await seedTestRuntime(db, { runtimeId: "r_only_stopped", agentId: "a_stopped_only", sessionId: "s_shared", harness: "agy", mode: "headed", status: "stopped", updatedAt: 100 });
          await seedTestRuntime(db, { runtimeId: "r_other_live", agentId: "a_other", sessionId: "s_shared", harness: "agy", mode: "headed", status: "online", updatedAt: 300 });
        },
      });

      // 1. HTTP GET prefers live runtime r_target_live over newer stopped r_target_stopped.
      const liveOffer = samplePendingItem({ runtimeId: "r_target_live" });
      daemon.setOpenItems([samplePendingItem({ runtimeId: "r_target_stopped" }), liveOffer]);
      const getResp = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests"),
      );
      expect(getResp.status).toBe(200);
      expect(await getResp.json()).toEqual({
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target_live",
        items: [liveOffer],
      });

      // 2. WS bind through real observeScoped resolves r_target_live (preferring live over stopped).
      const prevMode = process.env.NEXUS_WEB_AUTH_MODE;
      process.env.NEXUS_WEB_AUTH_MODE = "local";
      try {
        const wsLive = bindSessionWs(f.hookDecisions, {
          agentName: "target",
          agentId: "a_target",
          sessionId: "s_target",
          observe: (req) => asLocalOperatorHandler(observeScoped)(req, { canonicalDb: () => f.db }),
        });
        await expect
          .poll(() =>
            wsLive.frames().some((fr) => fr.t === "acp.requests.snapshot"),
          )
          .toBe(true);
        const liveSnap = wsLive
          .frames()
          .find((fr) => fr.t === "acp.requests.snapshot")!;
        expect(liveSnap).toMatchObject({
          t: "acp.requests.snapshot",
          agentId: "a_target",
          sessionId: "s_target",
          runtimeId: "r_target_live",
          seq: 0,
        });

        // 3. WS bind scoped by agent_id: a_stopped_only MUST get r_only_stopped, NOT a_other's r_other_live.
        const wsScoped = bindSessionWs(f.hookDecisions, {
          agentName: "stopped-only",
          agentId: "a_stopped_only",
          sessionId: "s_shared",
          observe: (req) => asLocalOperatorHandler(observeScoped)(req, { canonicalDb: () => f.db }),
        });
        await expect
          .poll(() =>
            wsScoped.frames().some((fr) => fr.t === "acp.requests.snapshot"),
          )
          .toBe(true);
        const scopedSnap = wsScoped
          .frames()
          .find((fr) => fr.t === "acp.requests.snapshot")!;
        expect(scopedSnap).toMatchObject({
          t: "acp.requests.snapshot",
          agentId: "a_stopped_only",
          sessionId: "s_shared",
          runtimeId: "r_only_stopped",
          seq: 0,
        });
      } finally {
        if (prevMode === undefined) delete process.env.NEXUS_WEB_AUTH_MODE;
        else process.env.NEXUS_WEB_AUTH_MODE = prevMode;
      }
    });
  });

  // ── 4. Multiplexed single daemon subscribe connection ────────────────────
  describe("4. Multiplexed single daemon subscribe connection", () => {
    it("multiplexes 4 concurrent WS clients across 3 sessions over ONE daemon subscribe connection with strict session isolation", async () => {
      const daemon = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_mux",
      });
      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
      });
      cleanups.push(() => client.close());

      const wsAlpha1 = bindSessionWs(client, {
        agentName: "alpha",
        agentId: "a_alpha",
        sessionId: "s_alpha",
        runtimeId: "r_alpha",
      });
      const wsAlpha2 = bindSessionWs(client, {
        agentName: "alpha",
        agentId: "a_alpha",
        sessionId: "s_alpha",
        runtimeId: "r_alpha",
      });
      const wsBeta = bindSessionWs(client, {
        agentName: "beta",
        agentId: "a_beta",
        sessionId: "s_beta",
        runtimeId: "r_beta",
      });
      const wsGamma = bindSessionWs(client, {
        agentName: "gamma",
        agentId: "a_gamma",
        sessionId: "s_gamma",
        runtimeId: "r_gamma",
      });

      for (const ws of [wsAlpha1, wsAlpha2, wsBeta, wsGamma]) {
        await expect
          .poll(() => ws.frames().some((f) => f.t === "acp.requests.snapshot"))
          .toBe(true);
      }

      // CRITICAL: Only ONE subscribe connection to the daemon despite 4 WS clients.
      expect(daemon.subscribeCount).toBe(1);
      expect(daemon.activeSubscribers).toBe(1);

      const alphaItem = samplePendingItem({
        requestId: "req_alpha_1",
        agentId: "a_alpha",
        sessionId: "s_alpha",
        runtimeId: "r_alpha",
      });
      const betaItem = samplePendingItem({
        requestId: "req_beta_1",
        agentId: "a_beta",
        sessionId: "s_beta",
        runtimeId: "r_beta",
      });

      daemon.pushOpen(alphaItem, { seq: 10 });
      daemon.pushOpen(betaItem, { seq: 11 });

      await expect
        .poll(() => wsAlpha1.frames().some((f) => f.t === "acp.request"))
        .toBe(true);
      await expect
        .poll(() => wsAlpha2.frames().some((f) => f.t === "acp.request"))
        .toBe(true);
      await expect
        .poll(() => wsBeta.frames().some((f) => f.t === "acp.request"))
        .toBe(true);

      // Alpha clients receive ONLY alphaItem (seq 1).
      for (const wsA of [wsAlpha1, wsAlpha2]) {
        const reqs = wsA.frames().filter((f) => f.t === "acp.request");
        expect(reqs).toHaveLength(1);
        expect(reqs[0]).toMatchObject({
          requestId: "req_alpha_1",
          sessionId: "s_alpha",
          seq: 1,
        });
      }

      // Beta client receives ONLY betaItem (seq 1).
      const betaReqs = wsBeta.frames().filter((f) => f.t === "acp.request");
      expect(betaReqs).toHaveLength(1);
      expect(betaReqs[0]).toMatchObject({
        requestId: "req_beta_1",
        sessionId: "s_beta",
        seq: 1,
      });

      // Gamma client receives NO live request frames.
      expect(wsGamma.frames().filter((f) => f.t === "acp.request")).toEqual([]);

      // Closing one alpha client leaves the other alpha client receiving settled (seq 2) on the same single connection.
      wsAlpha1.handle.close();
      wsAlpha1.sse.close();

      daemon.pushSettled(
        {
          requestId: "req_alpha_1",
          agentId: "a_alpha",
          sessionId: "s_alpha",
          runtimeId: "r_alpha",
          state: "settled",
          resolvedBy: "lens",
          selectedOptionId: "allow_once",
          settledAtMs: 1700000030000,
        },
        { seq: 12 },
      );

      await expect
        .poll(() =>
          wsAlpha2.frames().some((f) => f.t === "acp.request.settled"),
        )
        .toBe(true);
      expect(
        wsAlpha2.frames().find((f) => f.t === "acp.request.settled"),
      ).toMatchObject({
        requestId: "req_alpha_1",
        seq: 2,
      });
      expect(daemon.subscribeCount).toBe(1);
      expect(daemon.activeSubscribers).toBe(1);
    });
  });

  // ── 5. Gateway restart survival ──────────────────────────────────────────
  describe("5. Gateway restart survival", () => {
    it("surfaces open daemon requests immediately in WS snapshot and HTTP GET after Gateway client/instance recreation and settles via POST", async () => {
      const openItem = samplePendingItem({ requestId: "req_survive_gw" });
      const daemon = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_daemon_steady",
        initialItems: [openItem],
      });
      daemon.setRespondHandler((req) => {
        if (req.requestId === "req_survive_gw") {
          return {
            status: 200,
            body: {
              requestId: "req_survive_gw",
              state: "settled",
              resolvedBy: "lens",
              selectedOptionId: "allow_once",
              settledAtMs: 1700000040000,
            },
          };
        }
        return { status: 404, body: { error: "not_found" } };
      });

      // Gateway instance #1 attaches and sees the open item.
      const client1 = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
      });
      const ws1 = bindSessionWs(client1, { runtimeId: "r_target" });
      await expect
        .poll(() => ws1.frames().some((f) => f.t === "acp.requests.snapshot"))
        .toBe(true);
      expect(
        ws1.frames().find((f) => f.t === "acp.requests.snapshot")?.items,
      ).toEqual([openItem]);

      // Simulate full Gateway restart: tear down instance #1 while daemon stays running.
      ws1.handle.close();
      ws1.sse.close();
      client1.close();

      // Brand-new Gateway instance #2 (fresh client + fresh WS + fresh HTTP dispatcher).
      const f2 = await createHttpFixture(daemon.nexusHome, {
        authMode: "local",
      });
      const ws2 = bindSessionWs(f2.hookDecisions, { runtimeId: "r_target" });

      await expect
        .poll(() => ws2.frames().some((f) => f.t === "acp.requests.snapshot"))
        .toBe(true);
      const snap2 = ws2
        .frames()
        .find((f) => f.t === "acp.requests.snapshot")!;
      expect(snap2).toMatchObject({
        t: "acp.requests.snapshot",
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        seq: 0,
        items: [openItem],
      });
      expect((snap2.streamIncarnation as string).length).toBeGreaterThan(0);

      // HTTP GET on instance #2 surfaces the open item.
      const getResp = await f2.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests"),
      );
      expect(getResp.status).toBe(200);
      expect(await getResp.json()).toEqual({
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        items: [openItem],
      });

      // HTTP POST respond on instance #2 settles it cleanly.
      const postResp = await f2.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_survive_gw/respond",
          {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: { outcome: "selected", optionId: "allow_once" },
            }),
          },
        ),
      );
      expect(postResp.status).toBe(200);
      expect(await postResp.json()).toMatchObject({
        requestId: "req_survive_gw",
        state: "settled",
        resolvedBy: "lens",
      });

      daemon.pushSettled(
        {
          requestId: "req_survive_gw",
          agentId: "a_target",
          sessionId: "s_target",
          runtimeId: "r_target",
          state: "settled",
          resolvedBy: "lens",
          selectedOptionId: "allow_once",
          settledAtMs: 1700000040000,
        },
        { seq: 50 },
      );
      await expect
        .poll(() => ws2.frames().some((f) => f.t === "acp.request.settled"))
        .toBe(true);
      expect(
        ws2.frames().find((f) => f.t === "acp.request.settled"),
      ).toMatchObject({
        streamIncarnation: snap2.streamIncarnation,
        seq: 1,
        requestId: "req_survive_gw",
      });
    });
  });

  // ── 6. HTTP GET /api/v1/sessions/:sessionId/acp-requests ─────────────────
  describe("6. HTTP GET /api/v1/sessions/:sessionId/acp-requests", () => {
    it("enforces 401/403/404/400 and returns open items for local operator, owner, and matching-project read grant", async () => {
      const item = samplePendingItem();
      const daemon = await startFakeHookDecisionsDaemon({
        initialItems: [item],
      });
      const f = await createHttpFixture(daemon.nexusHome, {
        authMode: "remote",
      });

      // Unauthenticated -> 401
      const unauth = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests"),
      );
      expect(unauth.status).toBe(401);

      // Invalid bearer -> 401
      const invalidBearer = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests", {
          headers: { authorization: "Bearer nx_at_not_a_real_token" },
        }),
      );
      expect(invalidBearer.status).toBe(401);

      // Unauthorized caller (different agent) -> 403
      const intruderTok = await f.token(["agent:read"], "a_intruder");
      const forbiddenIntruder = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests", {
          headers: { authorization: `Bearer ${intruderTok}` },
        }),
      );
      expect(forbiddenIntruder.status).toBe(403);

      // Unauthorized caller (viewer grant in WRONG project) -> 403
      const wrongProjViewerTok = await f.token(["agent:read"], {
        name: "viewer-a",
        agentId: "a_viewer",
        project: "proj_wrong",
      });
      const forbiddenWrongProj = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests", {
          headers: { authorization: `Bearer ${wrongProjViewerTok}` },
        }),
      );
      expect(forbiddenWrongProj.status).toBe(403);

      // Owner missing agent:read scope -> 403
      const noScopeTok = await f.token(["message:read"], "a_owner");
      const forbiddenScope = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests", {
          headers: { authorization: `Bearer ${noScopeTok}` },
        }),
      );
      expect(forbiddenScope.status).toBe(403);

      // Owner with agent:read -> 200
      const ownerTok = await f.token(["agent:read"], "a_owner");
      const okOwner = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests", {
          headers: { authorization: `Bearer ${ownerTok}` },
        }),
      );
      expect(okOwner.status).toBe(200);
      expect(await okOwner.json()).toEqual({
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        items: [item],
      });

      // Valid read grant in matching project (proj_a) -> 200
      const validViewerTok = await f.token(["agent:read"], {
        name: "viewer-a",
        agentId: "a_viewer",
        project: "proj_a",
      });
      const okViewer = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests", {
          headers: { authorization: `Bearer ${validViewerTok}` },
        }),
      );
      expect(okViewer.status).toBe(200);
      expect(await okViewer.json()).toEqual({
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        items: [item],
      });

      // Unknown session -> 404
      const notFound = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_unknown/acp-requests", {
          headers: { authorization: `Bearer ${ownerTok}` },
        }),
      );
      expect(notFound.status).toBe(404);

      // Malformed percent-encoded :sessionId -> 400 (NOT 500)
      const badEncoding = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/%E0%A4%A/acp-requests", {
          headers: { authorization: `Bearer ${ownerTok}` },
        }),
      );
      expect(badEncoding.status).toBe(400);

      // Local operator -> 200
      const fLocal = await createHttpFixture(daemon.nexusHome, {
        authMode: "local",
      });
      const okLocal = await fLocal.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests"),
      );
      expect(okLocal.status).toBe(200);
      expect(await okLocal.json()).toEqual({
        agentId: "a_target",
        sessionId: "s_target",
        runtimeId: "r_target",
        items: [item],
      });
    });
  });

  // ── 7. HTTP POST /api/v1/sessions/:sessionId/acp-requests/:requestId/respond
  describe("7. HTTP POST /api/v1/sessions/:sessionId/acp-requests/:requestId/respond", () => {
    it("fails closed on unowned agents (denies unrelated agent AND self even with agent:configure), and allows local operator, human admin, owner, and bound co_owner write grant", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      daemon.setRespondHandler((req) => ({
        status: 200,
        body: {
          requestId: req.requestId,
          state: "settled",
          resolvedBy: "lens",
          selectedOptionId: "allow_once",
          settledAtMs: 1700000050000,
        },
      }));

      const f = await createHttpFixture(daemon.nexusHome, {
        authMode: "remote",
      });
      const permBody = {
        runtimeId: "r_unowned",
        method: "session/request_permission",
        outcome: { outcome: "selected", optionId: "allow_once" },
      };

      // CRITICAL: Unowned agent MUST deny unrelated authenticated agent even with agent:configure.
      const intruderTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        "a_intruder",
      );
      const unownedByIntruder = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_unowned/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${intruderTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify(permBody),
          },
        ),
      );
      expect(unownedByIntruder.status).toBe(403);

      // CRITICAL: Unowned agent MUST deny the target agent ITSELF even with agent:configure.
      const selfTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        { name: "unowned", agentId: "a_unowned", sessionId: "s_unowned" },
      );
      const unownedBySelf = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_unowned/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${selfTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify(permBody),
          },
        ),
      );
      expect(unownedBySelf.status).toBe(403);

      // Viewer grant MUST NOT be allowed to respond (read-only grant).
      const viewerTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        { name: "viewer-a", agentId: "a_viewer", project: "proj_a" },
      );
      const viewerDenied = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${viewerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ ...permBody, runtimeId: "r_target" }),
          },
        ),
      );
      expect(viewerDenied.status).toBe(403);

      // Wrong-project co_owner grant MUST be denied.
      const wrongProjCoOwnerTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        { name: "coowner-a", agentId: "a_coowner", project: "proj_wrong" },
      );
      const wrongProjDenied = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${wrongProjCoOwnerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ ...permBody, runtimeId: "r_target" }),
          },
        ),
      );
      expect(wrongProjDenied.status).toBe(403);

      // None of the denied requests should have reached the daemon.
      expect(daemon.respondCalls).toEqual([]);

      // Actual owner -> 200
      const ownerTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        "a_owner",
      );
      const ownerOk = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_owner/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ ...permBody, runtimeId: "r_target" }),
          },
        ),
      );
      expect(ownerOk.status).toBe(200);

      // Explicit bound write grant (co_owner in matching project) -> 200
      const coOwnerTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        { name: "coowner-a", agentId: "a_coowner", project: "proj_a" },
      );
      const coOwnerOk = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_coowner/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${coOwnerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ ...permBody, runtimeId: "r_target" }),
          },
        ),
      );
      expect(coOwnerOk.status).toBe(200);

      // Human admin -> 200 (even on unowned agent)
      const humanAdminTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        { name: "owner", kind: Kind.Human, tier: Tier.Admin },
      );
      const humanAdminOk = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_unowned/acp-requests/req_admin/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${humanAdminTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify(permBody),
          },
        ),
      );
      expect(humanAdminOk.status).toBe(200);

      // Local operator -> 200 (even on unowned agent)
      const fLocal = await createHttpFixture(daemon.nexusHome, {
        authMode: "local",
      });
      const localOk = await fLocal.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_unowned/acp-requests/req_local/respond",
          {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(permBody),
          },
        ),
      );
      expect(localOk.status).toBe(200);
    });

    it("rejects invalid auth, bad percent encoding, malformed JSON, invalid payload fields, mixed outcome+action, and oversized bodies before reaching daemon", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      daemon.setRespondHandler(() => ({ status: 200, body: { ok: true } }));
      const f = await createHttpFixture(daemon.nexusHome, {
        authMode: "remote",
      });
      const ownerTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        "a_owner",
      );

      // Invalid bearer -> 401
      const badBearer = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: "Bearer nx_at_bogus",
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: { outcome: "cancelled" },
            }),
          },
        ),
      );
      expect(badBearer.status).toBe(401);

      // Malformed % encoding in sessionId and requestId -> 400
      for (const badUrl of [
        "http://localhost/api/v1/sessions/%E0%A4%A/acp-requests/req_1/respond",
        "http://localhost/api/v1/sessions/s_target/acp-requests/%E0%A4%A/respond",
      ]) {
        const resp = await f.dispatch(
          new Request(badUrl, {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: { outcome: "cancelled" },
            }),
          }),
        );
        expect(resp.status).toBe(400);
      }

      // Invalid JSON -> 400
      const invalidJson = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: "{not-json",
          },
        ),
      );
      expect(invalidJson.status).toBe(400);

      // Invalid payload shapes -> 400
      const invalidPayloads: unknown[] = [
        // Missing runtimeId
        {
          method: "session/request_permission",
          outcome: { outcome: "cancelled" },
        },
        // Empty runtimeId
        {
          runtimeId: "   ",
          method: "session/request_permission",
          outcome: { outcome: "cancelled" },
        },
        // Invalid method
        {
          runtimeId: "r_target",
          method: "session/evil_method",
          outcome: { outcome: "cancelled" },
        },
        // Missing outcome for permission
        {
          runtimeId: "r_target",
          method: "session/request_permission",
        },
        // Invalid outcome variant
        {
          runtimeId: "r_target",
          method: "session/request_permission",
          outcome: { outcome: "approved_forever" },
        },
        // Selected outcome missing optionId
        {
          runtimeId: "r_target",
          method: "session/request_permission",
          outcome: { outcome: "selected" },
        },
        // Mixed outcome + action on permission
        {
          runtimeId: "r_target",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow_once" },
          action: "accept",
        },
        // Missing/invalid action on elicitation
        {
          runtimeId: "r_target",
          method: "elicitation/create",
          action: "maybe",
        },
        // Mixed outcome + action on elicitation
        {
          runtimeId: "r_target",
          method: "elicitation/create",
          action: "accept",
          outcome: { outcome: "cancelled" },
        },
      ];

      for (const payload of invalidPayloads) {
        const resp = await f.dispatch(
          new Request(
            "http://localhost/api/v1/sessions/s_target/acp-requests/req_1/respond",
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${ownerTok}`,
                "content-type": "application/json",
              },
              body: JSON.stringify(payload),
            },
          ),
        );
        expect(resp.status).toBe(400);
      }

      // Oversized body (> 64 KiB, also exceeds 48 KiB cap) -> 400 or 413 without reaching daemon
      const hugePayload = JSON.stringify({
        runtimeId: "r_target",
        method: "elicitation/create",
        action: "accept",
        content: { blob: "x".repeat(70 * 1024) },
      });
      const oversized = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: hugePayload,
          },
        ),
      );
      expect([400, 413]).toContain(oversized.status);

      // Nothing invalid ever reached the daemon.
      expect(daemon.respondCalls).toEqual([]);
    });

    it("forwards ONLY allowlisted fields for permission & elicitation replies, relays 409 already_settled and 503 request_detached / persistence_failed verbatim, and returns 503 hook_decisions_unavailable when socket absent", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      daemon.setRespondHandler((req) => {
        if (req.requestId === "req_perm") {
          return {
            status: 200,
            body: {
              requestId: "req_perm",
              state: "settled",
              resolvedBy: "lens",
              selectedOptionId: "allow_once",
              settledAtMs: 1700000010000,
            },
          };
        }
        if (req.requestId === "req_elicit") {
          return {
            status: 200,
            body: {
              requestId: "req_elicit",
              state: "settled",
              resolvedBy: "lens",
              action: "accept",
              settledAtMs: 1700000011000,
            },
          };
        }
        if (req.requestId === "req_tui_won") {
          return {
            status: 409,
            body: {
              error: "already_settled",
              requestId: "req_tui_won",
              state: "dismissed",
              resolvedBy: "tui",
              settledAtMs: 1700000009000,
            },
          };
        }
        if (req.requestId === "req_detached") {
          return {
            status: 503,
            body: {
              error: "request_detached",
              requestId: "req_detached",
              message: "hook process disconnected before answer delivery",
            },
          };
        }
        if (req.requestId === "req_persist_fail") {
          return {
            status: 503,
            body: {
              error: "persistence_failed",
              requestId: "req_persist_fail",
              message: "failed to durably record decision",
            },
          };
        }
        return { status: 404, body: { error: "not_found" } };
      });

      const f = await createHttpFixture(daemon.nexusHome, {
        authMode: "remote",
      });
      const ownerTok = await f.token(
        ["agent:read", "message:send", "agent:configure"],
        "a_owner",
      );

      // Permission happy path + extra unknown fields stripped before forwarding
      const permResp = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_perm/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: {
                outcome: "selected",
                optionId: "allow_once",
                injectedNested: true,
              },
              spoofedCaller: "admin",
              extraField: "must-not-forward",
            }),
          },
        ),
      );
      expect(permResp.status).toBe(200);
      expect(await permResp.json()).toEqual({
        requestId: "req_perm",
        state: "settled",
        resolvedBy: "lens",
        selectedOptionId: "allow_once",
        settledAtMs: 1700000010000,
      });
      expect(daemon.respondCalls[0]).toEqual({
        sessionId: "s_target",
        requestId: "req_perm",
        body: {
          runtimeId: "r_target",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow_once" },
        },
      });

      // Elicitation happy path + extra unknown fields stripped before forwarding
      const elicitResp = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_elicit/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "elicitation/create",
              action: "accept",
              content: { apiKey: "secret-123" },
              spoofedFlag: true,
            }),
          },
        ),
      );
      expect(elicitResp.status).toBe(200);
      expect(await elicitResp.json()).toEqual({
        requestId: "req_elicit",
        state: "settled",
        resolvedBy: "lens",
        action: "accept",
        settledAtMs: 1700000011000,
      });
      expect(daemon.respondCalls[1]).toEqual({
        sessionId: "s_target",
        requestId: "req_elicit",
        body: {
          runtimeId: "r_target",
          method: "elicitation/create",
          action: "accept",
          content: { apiKey: "secret-123" },
        },
      });

      // 409 already_settled verbatim
      const conflictResp = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_tui_won/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: { outcome: "selected", optionId: "allow_once" },
            }),
          },
        ),
      );
      expect(conflictResp.status).toBe(409);
      expect(await conflictResp.json()).toEqual({
        error: "already_settled",
        requestId: "req_tui_won",
        state: "dismissed",
        resolvedBy: "tui",
        settledAtMs: 1700000009000,
      });

      // 503 request_detached verbatim
      const detachedResp = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_detached/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: { outcome: "selected", optionId: "allow_once" },
            }),
          },
        ),
      );
      expect(detachedResp.status).toBe(503);
      expect(await detachedResp.json()).toEqual({
        error: "request_detached",
        requestId: "req_detached",
        message: "hook process disconnected before answer delivery",
      });

      // 503 persistence_failed verbatim
      const persistResp = await f.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_persist_fail/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${ownerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: { outcome: "selected", optionId: "allow_once" },
            }),
          },
        ),
      );
      expect(persistResp.status).toBe(503);
      expect(await persistResp.json()).toEqual({
        error: "persistence_failed",
        requestId: "req_persist_fail",
        message: "failed to durably record decision",
      });

      // Daemon socket absent -> 503 hook_decisions_unavailable
      const emptyHome = await mkdtemp(join(tmpdir(), "nexus-hd-post-absent-"));
      cleanups.push(() => rm(emptyHome, { recursive: true, force: true }));
      const fAbsent = await createHttpFixture(emptyHome, {
        authMode: "remote",
      });
      const absentOwnerTok = await fAbsent.token(
        ["agent:read", "message:send", "agent:configure"],
        "a_owner",
      );
      const unavailableResp = await fAbsent.dispatch(
        new Request(
          "http://localhost/api/v1/sessions/s_target/acp-requests/req_1/respond",
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${absentOwnerTok}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              runtimeId: "r_target",
              method: "session/request_permission",
              outcome: { outcome: "cancelled" },
            }),
          },
        ),
      );
      expect(unavailableResp.status).toBe(503);
      expect(errorCodeOf(await unavailableResp.json())).toBe(
        "hook_decisions_unavailable",
      );
    });
  });

  // ── 8. Optional trusted ruleContext field ────────────────────────────────
  describe("8. Optional trusted ruleContext field", () => {
    it("preserves valid ruleContext identically across WS snapshot, WS live event, and HTTP GET; omits missing ruleContext; strips invalid ruleContext and any ruleContext on elicitation/create", async () => {
      const validHookCtx = {
        projectId: "proj_nexus",
        toolId: "mcp__github__create_issue",
        mcpServer: "github",
        mcpTool: "create_issue",
        actionDigest: VALID_DIGEST_A,
        provenance: "native_hook",
      };
      const validAcpCtx = {
        projectId: "proj_nexus",
        toolId: "shell_exec",
        actionDigest: VALID_DIGEST_B,
        provenance: "native_acp",
      };

      const itemValidHook = samplePendingItem({
        requestId: "req_rc_valid_hook",
        ruleContext: validHookCtx,
      });
      const itemMissingCtx = samplePendingItem({
        requestId: "req_rc_missing_pty",
        harness: "agy",
      });
      const itemBadDigestLen = samplePendingItem({
        requestId: "req_rc_bad_len",
        ruleContext: {
          projectId: "proj_nexus",
          toolId: "bash",
          actionDigest: "a".repeat(63),
          provenance: "native_hook",
        },
      });
      const itemBadDigestUpper = samplePendingItem({
        requestId: "req_rc_bad_upper",
        ruleContext: {
          projectId: "proj_nexus",
          toolId: "bash",
          actionDigest: "A".repeat(64),
          provenance: "native_hook",
        },
      });
      const itemBadProvenance = samplePendingItem({
        requestId: "req_rc_bad_prov",
        ruleContext: {
          projectId: "proj_nexus",
          toolId: "bash",
          actionDigest: VALID_DIGEST_A,
          provenance: "pty_inferred",
        },
      });
      const itemBlankProject = samplePendingItem({
        requestId: "req_rc_blank_proj",
        ruleContext: {
          projectId: "   ",
          toolId: "bash",
          actionDigest: VALID_DIGEST_A,
          provenance: "native_hook",
        },
      });
      const itemBlankTool = samplePendingItem({
        requestId: "req_rc_blank_tool",
        ruleContext: {
          projectId: "proj_nexus",
          toolId: "",
          actionDigest: VALID_DIGEST_A,
          provenance: "native_acp",
        },
      });
      const itemElicitWithCtx = sampleElicitationItem({
        requestId: "req_rc_elicit",
        ruleContext: validAcpCtx,
      });

      const initialItems = [
        itemValidHook,
        itemMissingCtx,
        itemBadDigestLen,
        itemBadDigestUpper,
        itemBadProvenance,
        itemBlankProject,
        itemBlankTool,
        itemElicitWithCtx,
      ];

      const daemon = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_rc",
        initialItems,
      });
      const f = await createHttpFixture(daemon.nexusHome, {
        authMode: "local",
      });
      const ws = bindSessionWs(f.hookDecisions, { runtimeId: "r_target" });

      // 1. Check WS acp.requests.snapshot
      await expect
        .poll(() => ws.frames().some((fr) => fr.t === "acp.requests.snapshot"))
        .toBe(true);
      const snapItems = ws
        .frames()
        .find((fr) => fr.t === "acp.requests.snapshot")!
        .items as Record<string, unknown>[];

      const assertCollection = (items: Record<string, unknown>[]) => {
        const byId = new Map(items.map((i) => [i.requestId as string, i]));
        expect(byId.get("req_rc_valid_hook")?.ruleContext).toEqual(validHookCtx);
        for (const omittedId of [
          "req_rc_missing_pty",
          "req_rc_bad_len",
          "req_rc_bad_upper",
          "req_rc_bad_prov",
          "req_rc_blank_proj",
          "req_rc_blank_tool",
          "req_rc_elicit",
        ]) {
          const entry = byId.get(omittedId);
          expect(entry, `missing item ${omittedId}`).toBeDefined();
          expect("ruleContext" in entry!, `${omittedId} must omit ruleContext`).toBe(
            false,
          );
        }
      };

      assertCollection(snapItems);

      // 2. Check HTTP GET /api/v1/sessions/:sessionId/acp-requests
      const getResp = await f.dispatch(
        new Request("http://localhost/api/v1/sessions/s_target/acp-requests"),
      );
      expect(getResp.status).toBe(200);
      const getBody = (await getResp.json()) as {
        items: Record<string, unknown>[];
      };
      assertCollection(getBody.items);

      // 3. Check live WS acp.request events (valid native_acp, missing, invalid, elicitation)
      daemon.pushOpen(
        samplePendingItem({
          requestId: "req_live_rc_valid_acp",
          ruleContext: validAcpCtx,
        }),
        { seq: 20 },
      );
      daemon.pushOpen(
        samplePendingItem({
          requestId: "req_live_rc_missing",
          harness: "agy",
        }),
        { seq: 21 },
      );
      daemon.pushOpen(
        samplePendingItem({
          requestId: "req_live_rc_invalid",
          ruleContext: {
            projectId: "proj_nexus",
            toolId: "bash",
            actionDigest: "Z".repeat(64),
            provenance: "native_acp",
          },
        }),
        { seq: 22 },
      );
      daemon.pushOpen(
        sampleElicitationItem({
          requestId: "req_live_rc_elicit",
          ruleContext: validHookCtx,
        }),
        { seq: 23 },
      );

      await expect
        .poll(
          () => ws.frames().filter((fr) => fr.t === "acp.request").length,
        )
        .toBe(4);

      const liveById = new Map(
        ws
          .frames()
          .filter((fr) => fr.t === "acp.request")
          .map((fr) => [fr.requestId as string, fr]),
      );

      expect(liveById.get("req_live_rc_valid_acp")?.ruleContext).toEqual(
        validAcpCtx,
      );
      expect("ruleContext" in liveById.get("req_live_rc_missing")!).toBe(false);
      expect("ruleContext" in liveById.get("req_live_rc_invalid")!).toBe(false);
      expect("ruleContext" in liveById.get("req_live_rc_elicit")!).toBe(false);
    });
  });

  // ── 9. Clean shutdown & UTF-8 framing ────────────────────────────────────
  describe("9. Clean shutdown & UTF-8 framing", () => {
    it("aborts in-flight hung respond() and list() sockets promptly on client.close() (well below timeoutMs) and closes subscribe socket without leaking handles", async () => {
      const daemon = await startFakeHookDecisionsDaemon();
      let respondAccepted = false;
      let listAccepted = false;
      daemon.setRespondHandler(() => {
        respondAccepted = true;
        return "hang";
      });
      daemon.setListHandler(() => {
        listAccepted = true;
        return "hang";
      });

      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
        timeoutMs: 10_000,
      });
      cleanups.push(() => client.close());

      // Open shared subscribe socket first.
      const ws = bindSessionWs(client, { runtimeId: "r_target" });
      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.requests.snapshot"))
        .toBe(true);
      expect(daemon.activeSubscribers).toBe(1);

      // Start hung respond() and list() requests concurrently.
      const respondPromise = client.respond("s_target", "req_hung", {
        runtimeId: "r_target",
        method: "session/request_permission",
        outcome: { outcome: "cancelled" },
      });
      const listPromise = client.list("s_target");

      await expect
        .poll(() => respondAccepted && listAccepted)
        .toBe(true);

      const startedCloseAt = Date.now();
      client.close();
      await Promise.allSettled([respondPromise, listPromise]);
      const elapsedMs = Date.now() - startedCloseAt;

      // Must abort well below the 10_000ms request timeout.
      expect(elapsedMs).toBeLessThan(1_500);

      // Daemon should observe all sockets (subscribe + respond + list) cleanly closed.
      await expect.poll(() => daemon.activeSockets).toBe(0);
      expect(daemon.activeSubscribers).toBe(0);
    });

    it("decodes multi-byte UTF-8 characters (emoji & CJK) split across Unix socket chunks without corruption", async () => {
      const utf8Title = "运行命令 🚀 日本語 — café 👨‍👩‍👧‍👦";
      const utf8Item = samplePendingItem({
        requestId: "req_utf8_chunked",
        params: {
          sessionId: "s_target",
          toolCall: {
            toolCallId: "tc_utf8",
            title: utf8Title,
            kind: "execute",
            status: "pending",
          },
          options: [
            { optionId: "allow_once", name: "允许一次 ✅", kind: "allow_once" },
          ],
        },
      });

      const daemon = await startFakeHookDecisionsDaemon({
        streamIncarnation: "inc_utf8",
      });
      daemon.setListHandler(({ defaultItems }) => ({
        items: defaultItems,
        // 1-byte chunks guarantee every multi-byte UTF-8 codepoint is split across chunks.
        chunkBytes: 1,
        chunkDelayMs: 0,
      }));

      const client = await createClientUnderTest({
        nexusHome: daemon.nexusHome,
      });
      cleanups.push(() => client.close());

      const ws = bindSessionWs(client, { runtimeId: "r_target" });
      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.requests.snapshot"))
        .toBe(true);

      // Push live event split 1 byte per write (splitting inside 2/3/4-byte UTF-8 sequences).
      daemon.pushOpen(utf8Item, { seq: 1, chunkBytes: 1, chunkDelayMs: 0 });
      await expect
        .poll(() => ws.frames().some((f) => f.t === "acp.request"))
        .toBe(true);

      const wsReq = ws.frames().find((f) => f.t === "acp.request") as {
        params: { toolCall: { title: string }; options: Array<{ name: string }> };
      };
      expect(wsReq.params.toolCall.title).toBe(utf8Title);
      expect(wsReq.params.toolCall.title).not.toContain("\uFFFD");
      expect(wsReq.params.options[0]?.name).toBe("允许一次 ✅");

      // Also verify list() decodes split multi-byte UTF-8 cleanly.
      const listed = (await client.list("s_target")) as Array<{
        params: { toolCall: { title: string }; options: Array<{ name: string }> };
      }>;
      expect(listed).toHaveLength(1);
      expect(listed[0]?.params.toolCall.title).toBe(utf8Title);
      expect(listed[0]?.params.toolCall.title).not.toContain("\uFFFD");
      expect(listed[0]?.params.options[0]?.name).toBe("允许一次 ✅");
    });

    it("wires closeSharedHookDecisionsClient in headless.ts and gateway-serve-impl.mjs on shutdown", async () => {
      const mod = await loadHookDecisionsModule();
      expect(typeof mod.closeSharedHookDecisionsClient).toBe("function");

      expect(
        typeof (headlessGateway as Record<string, unknown>)
          .closeSharedHookDecisionsClient,
      ).toBe("function");

      const serverDir = resolve(fileURLToPath(import.meta.url), "..");
      const headlessSource = await readFile(
        join(serverDir, "gateway", "headless.ts"),
        "utf8",
      );
      expect(headlessSource).toContain("closeSharedHookDecisionsClient");

      const serveImplSource = await readFile(
        resolve(serverDir, "..", "..", "scripts", "gateway-serve-impl.mjs"),
        "utf8",
      );
      expect(serveImplSource).toContain("closeSharedHookDecisionsClient");
    });
  });
});
