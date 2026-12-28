// @vitest-environment node
import { EventEmitter } from "node:events";
import { createServer, type Server } from "node:http";
import { createConnection, createServer as createNetServer, type Socket as NetSocket } from "node:net";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { WebSocket } from "ws";

import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { issueBearerToken } from "../identity/bearer";
import { Kind, Locality, Tier } from "@shared/types";
import { COMMAND_KINDS, enqueueCommandIntent, submitCommandIntent } from "../command/ingress";
import { GatewayProjectionService } from "../projection/service";
import { HookRecordingHealth } from "../recording/hookService";
import { createRecordingDestination } from "../recording/destination";
import { prepareProcessing } from "../hooks/processingAdapter";
import type { ProcessingHandoff } from "../hooks/processingTypes";
import { makeDispatch } from "../httpApi/v1/$";
import { handleConversationPromptPost } from "../httpApi/conversation.prompt";
import { attachHeadlessGatewayWs } from "../gateway/headless";
import { canonicalMembers } from "../read/canonical";
import { projectSessionModels, parseSessionAcpState, QUEUE_MODEL_SWITCH } from "../acp/session";
import { gatewayChangeBus } from "../store/changeBus";
import { createGatewayPushEvents } from "./pushEventsBus.mjs";
import {
  createManifestDaemonPushConnection,
  resetSharedDaemonPushConnectorForTests,
} from "./daemonPushRelay.mjs";
import { handleWs } from "./ws.mjs";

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

  frames(): Array<Record<string, unknown>> {
    return this.sent.map((raw) => JSON.parse(raw) as Record<string, unknown>);
  }
}

function emptySseResponse(binding: { agentId: string; sessionId: string; name: string; runtimeId?: string }): Response {
  const stream = new ReadableStream<Uint8Array>({
    start() {
      // Keep open until socket/abort closes.
    },
  });
  return new Response(stream, {
    status: 200,
    headers: {
      "content-type": "text/event-stream",
      "x-nexus-agent-id": binding.agentId,
      "x-nexus-session-id": binding.sessionId,
      "x-nexus-agent-name": binding.name,
      ...(binding.runtimeId ? { "x-nexus-runtime-id": binding.runtimeId } : {}),
    },
  });
}

function encodeLengthPrefixed(frame: unknown): Buffer {
  const payload = Buffer.from(JSON.stringify(frame), "utf8");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  return Buffer.concat([header, payload]);
}

async function seedIdentityAndRuntime(
  db: Client,
  opts: {
    agentId: string;
    name: string;
    sessionId: string;
    runtimeId?: string;
    ownerAgentId?: string;
    tier?: string;
  },
) {
  const runtimeId = opts.runtimeId ?? opts.sessionId;
  const metadata = opts.ownerAgentId ? JSON.stringify({ ownerAgentId: opts.ownerAgentId }) : "{}";
  await seedTestIdentity(db, {
    agentId: opts.agentId,
    name: opts.name,
    owner: opts.ownerAgentId ?? null,
    role: "default",
    tier: opts.tier ?? "agent",
    metadataJson: metadata,
    updatedAt: 100,
  });
  await seedTestRuntime(db, {
    runtimeId,
    agentId: opts.agentId,
    sessionId: opts.sessionId,
    harness: "claude",
    mode: "headed",
    backend: "pty",
    status: "online",
    startedAt: 1000,
    updatedAt: 1000,
  });
}

describe("Gateway push events", () => {
  const cleanups: Array<() => Promise<void> | void> = [];

  afterEach(async () => {
    resetSharedDaemonPushConnectorForTests();
    for (const fn of cleanups.splice(0).reverse()) {
      await fn();
    }
    vi.restoreAllMocks();
  });

  async function createTestDb(): Promise<Client> {
    const dir = await mkdtemp(join(tmpdir(), "t1161-db-"));
    const dbPath = join(dir, "gateway.db");
    const db = createClient({ url: `file:${dbPath}` });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    cleanups.push(async () => {
      db.close();
      await rm(dir, { recursive: true, force: true });
    });
    return db;
  }

  async function createWsServerHarness(db: Client, options: {
    sessionAcp?: {
      state: (
        binding: { agentId: string; sessionId: string },
        caller?: unknown,
        signal?: AbortSignal,
      ) => Promise<unknown>;
      call: (binding: { agentId: string; sessionId: string }, method: string, params: Record<string, unknown>) => Promise<unknown>;
    };
    daemonFleetStatusEvents?: {
      subscribe(topic: string, afterSeq: number, handlers: {
        onEvent(event: Record<string, unknown>): void;
        onGap?(frame: unknown): void;
        onError?(error: unknown): void;
      }): () => void;
    };
  } = {}) {
    const dispatchApi = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "remote",
      ...(options.sessionAcp ? { sessionAcp: options.sessionAcp } : {}),
    });
    const fetchHandler = async (request: Request): Promise<Response> => {
      const url = new URL(request.url);
      if (url.pathname === "/api/agui/observe") {
        const agentId = url.searchParams.get("agentId") ?? "";
        const expectedSessionId = url.searchParams.get("expectedSessionId") ?? "";
        const authHeader = request.headers.get("authorization") ?? "";
        if (!authHeader.startsWith("Bearer ")) {
          return new Response(JSON.stringify({ error: "not logged in" }), { status: 401 });
        }
        // Check token against DB via dispatchV1 whoami
        const whoamiRes = await dispatchApi(new Request(new URL("/api/v1/whoami", request.url), {
          headers: request.headers,
        }));
        if (!whoamiRes.ok) {
          return new Response(JSON.stringify({ error: "unauthorized" }), { status: whoamiRes.status });
        }
        const whoami = await whoamiRes.json() as { agentId?: string; tier?: string };
        const identRow = await db.execute({
          sql: "SELECT metadata_json FROM identities_metadata_v1 WHERE agent_id = ?",
          args: [agentId],
        });
        const meta = identRow.rows[0]?.metadata_json ? JSON.parse(String(identRow.rows[0].metadata_json)) : {};
        if (meta.ownerAgentId && meta.ownerAgentId !== whoami.agentId && whoami.tier !== "admin") {
          return new Response(JSON.stringify({ error: "forbidden" }), { status: 403 });
        }
        return emptySseResponse({
          agentId,
          sessionId: expectedSessionId,
          name: "target",
          runtimeId: `r_${expectedSessionId}`,
        });
      }
      return dispatchApi(request);
    };

    const server: Server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const wss = await attachHeadlessGatewayWs(server, {
      fetchHandler,
      canonicalDb: () => db,
      ...(options.daemonFleetStatusEvents ? { daemonFleetStatusEvents: options.daemonFleetStatusEvents as never } : {}),
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as { port: number };
    const baseUrl = `http://127.0.0.1:${addr.port}`;
    const wsBaseUrl = `ws://127.0.0.1:${addr.port}`;

    cleanups.push(async () => {
      await wss.shutdown();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    });

    async function connectWs(pathWithQuery: string, token?: string) {
      const ws = new WebSocket(`${wsBaseUrl}${pathWithQuery}`, {
        headers: token ? { authorization: `Bearer ${token}` } : undefined,
      });
      const frames: Array<Record<string, unknown>> = [];
      ws.on("message", (raw) => {
        frames.push(JSON.parse(String(raw)) as Record<string, unknown>);
      });
      await new Promise<void>((resolve, reject) => {
        ws.once("open", () => resolve());
        ws.once("error", reject);
      });
      cleanups.push(() => {
        if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
          ws.close();
        }
      });
      return {
        ws,
        frames,
        send(frame: unknown) {
          ws.send(JSON.stringify(frame));
        },
      };
    }

    return { baseUrl, dispatchApi, fetchHandler, connectWs };
  }

  describe("1. agent.lifecycle push event", () => {
    it("emits agent.lifecycle progress on command ingress (spawn/stop/kill/evict/delete/fail) and projection completion with structured incarnation", async () => {
      const db = await createTestDb();
      await seedIdentityAndRuntime(db, {
        agentId: "a_life",
        name: "worker-life",
        sessionId: "s_life",
        runtimeId: "r_life_1",
        ownerAgentId: "a_owner",
      });
      const ownerToken = (await issueBearerToken({
        actor: {
          name: "owner",
          agentId: "a_owner",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "agent:configure", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "agent:configure", "message:read"],
      }, { db, now: Date.now })).accessToken;
      const foreignToken = (await issueBearerToken({
        actor: {
          name: "foreign",
          agentId: "a_foreign",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "message:read"],
      }, { db, now: Date.now })).accessToken;

      const harness = await createWsServerHarness(db);

      // 1) Authorized runtime.subscribe for exact agentId
      const exactClient = await harness.connectWs("/api/agui/ws", ownerToken);
      exactClient.send({ t: "runtime.subscribe", subscriptionId: "sub_exact", agentId: "a_life" });
      await vi.waitFor(() =>
        expect(exactClient.frames.some((f) => f.t === "runtime.snapshot")).toBe(true),
      );

      // 2) Authorized wildcard runtime.subscribe + sys.agent.lifecycle subscription
      const wildClient = await harness.connectWs("/api/agui/ws", ownerToken);
      wildClient.send({ t: "runtime.subscribe", subscriptionId: "sub_wild", agentId: "*" });
      wildClient.send({ t: "subscribe", topic: "sys.agent.lifecycle", afterSeq: 0 });
      await vi.waitFor(() =>
        expect(wildClient.frames.some((f) => f.t === "subscribe.ack" && f.topic === "sys.agent.lifecycle")).toBe(true),
      );

      // 3) Session-bound WS observing a_life
      const sessionClient = await harness.connectWs(
        "/api/agui/ws?session=worker-life&agentId=a_life&expectedSessionId=s_life",
        ownerToken,
      );
      await vi.waitFor(() =>
        expect(sessionClient.frames.some((f) => f.t === "session.bound")).toBe(true),
      );

      // 4) Foreign/unauthorized subscriber must NOT receive agent.lifecycle events for a_life
      const foreignClient = await harness.connectWs("/api/agui/ws", foreignToken);
      foreignClient.send({ t: "runtime.subscribe", subscriptionId: "sub_foreign", agentId: "a_life" });
      foreignClient.send({ t: "subscribe", topic: "sys.agent.lifecycle", afterSeq: 0 });

      const caller = {
        name: "owner",
        project: "default",
        agentId: "a_owner",
        kind: Kind.Human,
        tier: Tier.Admin,
        locality: Locality.Local,
      };

      // Enqueue + submit admin.spawn
      await enqueueCommandIntent(
        COMMAND_KINDS.adminSpawn,
        { kind: "claude", name: "worker-life", agentId: "a_life" },
        caller,
        {
          genCommandId: () => "cmd_spawn_1",
          daemonEnqueue: async () => ({
            commandId: "cmd_spawn_1",
            status: "pending",
            createdAt: 1000,
            revision: 1,
            sessionId: "s_life",
            seq: 1,
          }),
        },
      );

      await submitCommandIntent(
        COMMAND_KINDS.adminRemove,
        { name: "worker-life", agentId: "a_life", kill: false },
        caller,
        {
          genCommandId: () => "cmd_stop_1",
          daemonCommand: async () => ({ name: "worker-life", status: "removed" }),
        },
      );

      await submitCommandIntent(
        COMMAND_KINDS.adminRemove,
        { name: "worker-life", agentId: "a_life", kill: true },
        caller,
        {
          genCommandId: () => "cmd_kill_1",
          daemonCommand: async () => ({ name: "worker-life", status: "killed" }),
        },
      );

      await submitCommandIntent(
        COMMAND_KINDS.adminEvict,
        { name: "worker-life", agentId: "a_life" },
        caller,
        {
          genCommandId: () => "cmd_evict_1",
          daemonCommand: async () => ({ name: "worker-life", status: "evicted" }),
        },
      );

      await expect(
        submitCommandIntent(
          COMMAND_KINDS.adminDelete,
          { name: "worker-life", agentId: "a_life" },
          caller,
          {
            genCommandId: () => "cmd_fail_1",
            daemonCommand: async () => {
              throw new Error("teardown conflict");
            },
          },
        ),
      ).rejects.toThrow("teardown conflict");

      // Projection completion: runtime.upserted -> ready with structured incarnation & incarnationRevision
      let projHandler!: (frame: any) => void;
      const projectionService = new GatewayProjectionService(db, {
        ready: Promise.resolve(),
        subscribeProjections: (handlers) => {
          projHandler = handlers.onFrame;
          return () => {};
        },
        ackProjection: async () => {},
        close: () => {},
      });
      await projectionService.start();
      cleanups.push(() => projectionService.close());

      projHandler({
        t: "projection",
        event: {
          eventId: "proj_up_1",
          daemonEpoch: "epoch-1",
          seq: 1,
          occurredAt: 2000,
          kind: "runtime.upserted",
          version: 1,
          payload: {
            runtimeId: "r_life_2",
            agentId: "a_life",
            sessionId: "s_life",
            harness: "claude",
            mode: "headed",
            transport: "pty",
            presence: "online",
            active: true,
            startedAt: 1795947816000,
          },
        },
      });

      await vi.waitFor(() => {
        const events = exactClient.frames.filter((f) => f.t === "agent.lifecycle");
        expect(events.some((e) => e.phase === "ready" && e.incarnationRevision === 1)).toBe(true);
      }, { timeout: 3000 });

      const exactLifecycle = exactClient.frames.filter((f) => f.t === "agent.lifecycle");
      expect(exactLifecycle).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            t: "agent.lifecycle",
            commandId: "cmd_spawn_1",
            agentId: "a_life",
            action: "start",
            phase: "queued",
            incarnation: null,
            incarnationRevision: null,
          }),
          expect.objectContaining({
            t: "agent.lifecycle",
            commandId: "cmd_stop_1",
            agentId: "a_life",
            action: "stop",
            phase: "stopped",
          }),
          expect.objectContaining({
            t: "agent.lifecycle",
            commandId: "cmd_kill_1",
            agentId: "a_life",
            action: "kill",
            phase: "stopped",
          }),
          expect.objectContaining({
            t: "agent.lifecycle",
            commandId: "cmd_evict_1",
            agentId: "a_life",
            action: "evict",
            phase: "completed",
          }),
          expect.objectContaining({
            t: "agent.lifecycle",
            commandId: "cmd_fail_1",
            agentId: "a_life",
            action: "delete",
            phase: "failed",
            error: expect.stringContaining("teardown conflict"),
          }),
          expect.objectContaining({
            t: "agent.lifecycle",
            agentId: "a_life",
            sessionId: "s_life",
            phase: "ready",
            incarnation: { id: "r_life_2", startedAt: 1795947816000 },
            incarnationRevision: 1,
            ts: expect.any(String),
          }),
        ]),
      );

      // Verify monotonic revision on every lifecycle frame
      const revisions = exactLifecycle.map((e) => Number(e.revision));
      for (let i = 1; i < revisions.length; i += 1) {
        expect(revisions[i]).toBeGreaterThan(revisions[i - 1]!);
      }

      // Wildcard, session-bound WS, and sys.agent.lifecycle developer.event all received it
      expect(wildClient.frames.some((f) => f.t === "agent.lifecycle" && f.phase === "ready")).toBe(true);
      expect(
        wildClient.frames.some(
          (f) =>
            f.type === "developer.event" &&
            (f.event as Record<string, unknown>)?.topic === "sys.agent.lifecycle" &&
            ((f.event as Record<string, unknown>)?.data as Record<string, unknown>)?.phase === "ready",
        ),
      ).toBe(true);
      expect(sessionClient.frames.some((f) => f.t === "agent.lifecycle" && f.phase === "ready")).toBe(true);

      // Foreign client must receive zero lifecycle events for a_life
      expect(foreignClient.frames.filter((f) => f.t === "agent.lifecycle")).toEqual([]);
      expect(
        foreignClient.frames.filter(
          (f) =>
            f.type === "developer.event" &&
            (f.event as Record<string, unknown>)?.topic === "sys.agent.lifecycle",
        ),
      ).toEqual([]);
    });

    it("fails closed when developerEvents is wired and authorizeObserve denies, and isolates dev vs pushEvent cursors", async () => {
      const pushEvents = createGatewayPushEvents();
      let devEmit!: (event: Record<string, unknown>) => boolean | void;
      const devSubscribe = vi.fn((_topic: string, _afterSeq: number, handlers: {
        onEvent(event: Record<string, unknown>): boolean | void;
      }) => {
        devEmit = handlers.onEvent;
        return { ready: Promise.resolve(), close: vi.fn() };
      });

      // (a) Unbound WS with developerEvents wired + denying authorizeObserve MUST fail closed
      const deniedSocket = new FakeSocket();
      const deniedControl = handleWs(deniedSocket, new Request("http://localhost/api/agui/ws"), {
        developerEvents: { subscribe: devSubscribe },
        pushEvents,
        authorizeObserve: async () => false,
      });
      deniedSocket.emit("message", JSON.stringify({
        t: "subscribe",
        topic: "sys.agent.lifecycle",
        afterSeq: 0,
      }));
      await vi.waitFor(() => {
        expect(deniedSocket.frames().some((f) => f.t === "subscribe.err" && f.topic === "sys.agent.lifecycle")).toBe(true);
      });
      expect(deniedSocket.frames().some((f) => f.t === "subscribe.ack")).toBe(false);
      expect(devSubscribe).not.toHaveBeenCalled();

      // Even if pushEvents emits afterward, denied socket receives zero sys.agent.lifecycle events
      pushEvents.emitAgentLifecycle({ agentId: "a_secret", sessionId: "s_secret", action: "start", phase: "ready" });
      await new Promise((r) => setTimeout(r, 20));
      expect(deniedSocket.frames().filter((f) => f.type === "developer.event")).toEqual([]);
      deniedControl.close();
      await deniedControl.closed;

      // (b) Authorized caller with per-event observe gating on developerEvents + high DB seq vs low pushEvents lifecycleSeq
      const allowedSocket = new FakeSocket();
      const allowedControl = handleWs(allowedSocket, new Request("http://localhost/api/agui/ws"), {
        developerEvents: { subscribe: devSubscribe },
        pushEvents,
        authorizeObserve: async (_req, target) => {
          if (!target.agentId && !target.sessionId) return true;
          return target.agentId === "a_allowed" || target.sessionId === "s_allowed";
        },
      });
      allowedSocket.emit("message", JSON.stringify({
        t: "subscribe",
        topic: "sys.agent.lifecycle",
        afterSeq: 50,
      }));
      await vi.waitFor(() => {
        expect(allowedSocket.frames().some((f) => f.t === "subscribe.ack" && f.topic === "sys.agent.lifecycle")).toBe(true);
      });

      // Foreign developerEvents row must be gated out; allowed high-seq DB row must deliver
      devEmit({
        kind: "agent_lifecycle",
        topic: "sys.agent.lifecycle",
        seq: 99,
        ts: 1000,
        sessionId: "s_foreign",
        lifecycle: "started",
        data: { agentId: "a_foreign" },
      });
      devEmit({
        kind: "agent_lifecycle",
        topic: "sys.agent.lifecycle",
        seq: 100,
        ts: 1001,
        sessionId: "s_allowed",
        lifecycle: "started",
        data: { agentId: "a_allowed" },
      });
      await vi.waitFor(() => {
        const devEvents = allowedSocket.frames().filter((f) => f.type === "developer.event");
        expect(devEvents).toHaveLength(1);
        expect((devEvents[0]!.event as Record<string, unknown>).seq).toBe(100);
      });

      // Subsequent pushEvents agent.lifecycle envelope has low lifecycleSeq (2 < 50 < 100) and MUST NOT be dropped!
      pushEvents.emitAgentLifecycle({
        agentId: "a_allowed",
        sessionId: "s_allowed",
        action: "start",
        phase: "ready",
      });
      await vi.waitFor(() => {
        const devEvents = allowedSocket.frames().filter((f) => f.type === "developer.event");
        expect(
          devEvents.some((f) => ((f.event as Record<string, unknown>)?.data as Record<string, unknown>)?.phase === "ready"),
        ).toBe(true);
      });

      allowedControl.close();
      await allowedControl.closed;
    });
  });

  describe("2. session.transcript.updated push event (strictly post-commit + coalesced + auth-gated)", () => {
    it("publishes strictly post-commit from HookRecordingHealth and RecordingDestination, coalesced with monotonic latestSeq, gated by canObserveAgentSession", async () => {
      const db = await createTestDb();
      await seedIdentityAndRuntime(db, {
        agentId: "a_rec",
        name: "rec-agent",
        sessionId: "s_rec",
        ownerAgentId: "a_owner",
      });
      const ownerToken = (await issueBearerToken({
        actor: {
          name: "owner",
          agentId: "a_owner",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "message:read"],
      }, { db, now: Date.now })).accessToken;
      const foreignToken = (await issueBearerToken({
        actor: {
          name: "foreign",
          agentId: "a_foreign",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "message:read"],
      }, { db, now: Date.now })).accessToken;

      const harness = await createWsServerHarness(db);

      // Session-bound WS for s_rec
      const sessionClient = await harness.connectWs(
        "/api/agui/ws?session=rec-agent&agentId=a_rec&expectedSessionId=s_rec",
        ownerToken,
      );
      await vi.waitFor(() =>
        expect(sessionClient.frames.some((f) => f.t === "session.bound")).toBe(true),
      );

      // Topic-subscribed WS for owner
      const topicClient = await harness.connectWs("/api/agui/ws", ownerToken);
      topicClient.send({ t: "subscribe", topic: "sys.session.s_rec.transcript", afterSeq: 0 });
      await vi.waitFor(() =>
        expect(
          topicClient.frames.some(
            (f) => f.t === "subscribe.ack" && f.topic === "sys.session.s_rec.transcript",
          ),
        ).toBe(true),
      );

      // Foreign caller must be rejected by canObserveAgentSession on sys.session.s_rec.transcript
      const foreignClient = await harness.connectWs("/api/agui/ws", foreignToken);
      foreignClient.send({ t: "subscribe", topic: "sys.session.s_rec.transcript", afterSeq: 0 });
      await vi.waitFor(() =>
        expect(
          foreignClient.frames.some(
            (f) => f.t === "subscribe.err" && f.topic === "sys.session.s_rec.transcript",
          ),
        ).toBe(true),
      );

      // Test HookRecordingHealth: failed commit MUST NOT emit
      let shouldFail = true;
      const health = new HookRecordingHealth("http://127.0.0.1:4321", async () => {
        if (shouldFail) throw new Error("disk full");
      });
      health.ready();
      const mkHookEvent = (id: string) => ({
        protocol: "nexus.agent-hook/v1",
        invocationId: id,
        binding: { agentId: "a_rec", runtimeId: "s_rec", sessionId: "s_rec" },
        document: { kind: "text", data: { text: "hello" } },
      });

      await expect(health.handle(mkHookEvent("inv_fail"))).rejects.toThrow("disk full");
      await new Promise((r) => setTimeout(r, 20));
      expect(sessionClient.frames.filter((f) => f.t === "session.transcript.updated")).toEqual([]);

      // Successful commits in same turn coalesce with monotonic latestSeq
      shouldFail = false;
      await Promise.all([
        health.handle(mkHookEvent("inv_ok_1")),
        health.handle(mkHookEvent("inv_ok_2")),
      ]);

      await vi.waitFor(() => {
        const updates = sessionClient.frames.filter((f) => f.t === "session.transcript.updated");
        expect(updates.length).toBeGreaterThanOrEqual(1);
        expect(updates.at(-1)).toMatchObject({
          t: "session.transcript.updated",
          agentId: "a_rec",
          sessionId: "s_rec",
          latestSeq: expect.any(Number),
          ts: expect.any(String),
        });
      });

      const firstSeq = Number(
        sessionClient.frames.filter((f) => f.t === "session.transcript.updated").at(-1)!.latestSeq,
      );
      expect(firstSeq).toBeGreaterThan(0);

      // Test RecordingDestination: only emits post-commit when committed === true
      const destDir = mkdtempSync(join(tmpdir(), "t1161-dest-"));
      const rootDir = join(destDir, "recordings");
      mkdirSync(rootDir, { mode: 0o700 });
      cleanups.push(() => rmSync(destDir, { recursive: true, force: true }));
      const { spawn } = await import("node:child_process");
      const protocolChild = String.raw`
        const readline=require('node:readline');
        const mode=process.argv[1];
        readline.createInterface({input:process.stdin}).on('line',line=>{
          const r=JSON.parse(line);
          if(r.op==='open'){process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:true,result:{binding:r.binding,destination:r.destination}})+'\n');return;}
          if(r.op==='close'){process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:true,result:{closed:true}})+'\n');process.exit(0);}
          if(r.op==='process'){
            if(mode==='fail'){process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:false,error:{code:'storage_failure',message:'io'}})+'\n');return;}
            process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:true,result:{handoffId:r.handoff.handoffId,committed:true}})+'\n');
          }
        });
      `;
      let workerMode = "fail";
      const target = { identity: "pact", generation: "native-v1" };
      const dest = await createRecordingDestination(
        { python: "/usr/bin/python3", root: rootDir, gatewayUrl: "http://127.0.0.1:4321/gateway" },
        target,
        {
          worker: {
            requestMs: 1000,
            closeMs: 100,
            spawn: ((_cmd: unknown, _args: unknown, opts: unknown) =>
              spawn(process.execPath, ["-e", protocolChild, workerMode], opts as Record<string, unknown>)) as unknown as typeof spawn,
          },
        },
      );
      cleanups.push(() => dest.close());

      const makeHandoff = async (invocationId: string): Promise<ProcessingHandoff> => {
        const prepared = await prepareProcessing({
          protocol: "nexus.processing/v1",
          requestId: invocationId,
          invocationId,
          generation: "program-v1",
          event: "agent.output",
          binding: { agentId: "a_rec", runtimeId: "s_rec", sessionId: "s_rec" },
          document: { kind: "text", data: { text: "post-commit" } },
        }, null);
        return {
          protocol: "nexus.processing.handoff/v1",
          handoffId: `handoff-${invocationId}`,
          invocationId,
          generation: prepared.generation,
          event: prepared.event,
          binding: prepared.binding,
          preparedDigest: prepared.preparedDigest,
          prepared,
          core: { kind: "stored", receipt: { messageId: invocationId } } as ProcessingHandoff["core"],
          destination: target,
        };
      };

      const countBeforeFail = sessionClient.frames.filter((f) => f.t === "session.transcript.updated").length;
      await expect(dest.execute(await makeHandoff("dest_fail"), { signal: new AbortController().signal })).rejects.toThrow();
      await new Promise((r) => setTimeout(r, 20));
      expect(sessionClient.frames.filter((f) => f.t === "session.transcript.updated")).toHaveLength(countBeforeFail);

      workerMode = "ok";
      await dest.execute(await makeHandoff("dest_ok"), { signal: new AbortController().signal });
      await vi.waitFor(() => {
        const updates = sessionClient.frames.filter((f) => f.t === "session.transcript.updated");
        expect(updates.length).toBeGreaterThan(countBeforeFail);
        expect(Number(updates.at(-1)!.latestSeq)).toBeGreaterThanOrEqual(firstSeq);
      });

      // Topic subscriber received it too; foreign received nothing
      expect(topicClient.frames.some((f) => f.t === "session.transcript.updated" && f.sessionId === "s_rec")).toBe(true);
      expect(foreignClient.frames.filter((f) => f.t === "session.transcript.updated")).toEqual([]);
    });

    it("publishTranscriptUpdated strictly advances latestSeq even when a subsequent commit supplies a regressed or duplicate seq", async () => {
      const bus = createGatewayPushEvents();
      const frames: Array<{ sessionId: string; latestSeq: number }> = [];
      const unsub = bus.subscribeTranscriptUpdated((frame) => {
        frames.push({ sessionId: frame.sessionId, latestSeq: frame.latestSeq });
      });
      try {
        bus.publishTranscriptUpdated({ agentId: "a_rec", sessionId: "s_rec", seq: 7_565_500 });
        await Promise.resolve();
        expect(frames).toEqual([{ sessionId: "s_rec", latestSeq: 7_565_500 }]);

        // Regressed seq (e.g. small admittedSeq after high HotCache row.seq) MUST still strictly advance.
        bus.publishTranscriptUpdated({ agentId: "a_rec", sessionId: "s_rec", seq: 2_652 });
        await Promise.resolve();
        expect(frames).toEqual([
          { sessionId: "s_rec", latestSeq: 7_565_500 },
          { sessionId: "s_rec", latestSeq: 7_565_501 },
        ]);

        // Duplicate seq on a distinct later commit MUST also strictly advance.
        bus.publishTranscriptUpdated({ agentId: "a_rec", sessionId: "s_rec", seq: 7_565_501 });
        await Promise.resolve();
        expect(frames).toEqual([
          { sessionId: "s_rec", latestSeq: 7_565_500 },
          { sessionId: "s_rec", latestSeq: 7_565_501 },
          { sessionId: "s_rec", latestSeq: 7_565_502 },
        ]);

        // Same-tick coalescing still collapses multiple commits into one strictly-advancing frame.
        bus.publishTranscriptUpdated({ agentId: "a_rec", sessionId: "s_rec", seq: 7_565_510 });
        bus.publishTranscriptUpdated({ agentId: "a_rec", sessionId: "s_rec", seq: 3 });
        await Promise.resolve();
        expect(frames).toHaveLength(4);
        expect(frames[3]!.latestSeq).toBe(7_565_511);
      } finally {
        unsub();
      }
    });
  });

  describe("3. session.model push event (verbatim projectSessionModels + all 5 triggers + dedupe)", () => {
    it("emits initial snapshot on bind, deduplicates unchanged fingerprints, and pushes on ACP call, submitModelSwitch, WS input, modelReport projection, and daemon push", async () => {
      const db = await createTestDb();
      await seedIdentityAndRuntime(db, {
        agentId: "a_mod",
        name: "mod-agent",
        sessionId: "s_mod",
        runtimeId: "r_mod",
        ownerAgentId: "a_owner",
      });
      const ownerToken = (await issueBearerToken({
        actor: {
          name: "owner",
          agentId: "a_owner",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "agent:configure", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "agent:configure", "message:read"],
      }, { db, now: Date.now })).accessToken;
      const foreignToken = (await issueBearerToken({
        actor: {
          name: "foreign",
          agentId: "a_foreign",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "message:read"],
      }, { db, now: Date.now })).accessToken;

      const catalog = {
        source: "claude.cli.initialize",
        effortAvailability: "available",
        options: [
          { modelId: "opus", name: "Opus", efforts: ["low", "high"], effortAvailability: "available" },
          { modelId: "haiku", name: "Haiku", efforts: [], effortAvailability: "unsupported" },
        ],
      };
      let currentAcpState: Record<string, unknown> = {
        version: 1,
        binding: { agentId: "a_mod", runtimeId: "r_mod", sessionId: "s_mod" },
        backend: "headed",
        revision: 1,
        initialize: null,
        session: null,
        methods: [QUEUE_MODEL_SWITCH],
        nativeSessionId: "native_root_1",
        modelCatalog: catalog,
        modelSwitch: { bindingId: "b_1", requested: null, sent: null, confirmed: null, rejected: null },
        reportedActive: null,
      };

      const harness = await createWsServerHarness(db, {
        sessionAcp: {
          state: async () => structuredClone(currentAcpState),
          call: async (_binding, _method, params) => {
            const nextSwitch = {
              bindingId: "b_1",
              requested: { modelId: params.modelId, observedAt: 100 },
              sent: null,
              confirmed: null,
              rejected: null,
            };
            currentAcpState = {
              ...currentAcpState,
              revision: Number(currentAcpState.revision) + 1,
              modelSwitch: nextSwitch,
            };
            return { modelSwitch: nextSwitch };
          },
        },
      });

      // 1) Session-bound WS receives initial session.model snapshot matching projectSessionModels verbatim
      const sessionClient = await harness.connectWs(
        "/api/agui/ws?session=mod-agent&agentId=a_mod&expectedSessionId=s_mod",
        ownerToken,
      );
      await vi.waitFor(() => {
        expect(sessionClient.frames.some((f) => f.t === "session.bound")).toBe(true);
      });
      await vi.waitFor(() => {
        expect(sessionClient.frames.some((f) => f.t === "session.model")).toBe(true);
      });
      const initialFrame = sessionClient.frames.find((f) => f.t === "session.model")!;
      const expectedInitial = projectSessionModels(parseSessionAcpState(currentAcpState, { agentId: "a_mod", sessionId: "s_mod" }));
      expect(initialFrame).toMatchObject({
        t: "session.model",
        agentId: "a_mod",
        sessionId: "s_mod",
        runtimeId: "r_mod",
        ...expectedInitial,
        ts: expect.any(String),
      });

      // 2) Authorized runtime.subscribe receives subsequent session.model diffs; foreign caller does not
      const runtimeClient = await harness.connectWs("/api/agui/ws", ownerToken);
      runtimeClient.send({ t: "runtime.subscribe", subscriptionId: "sub_model_ok", agentId: "a_mod" });
      await vi.waitFor(() =>
        expect(runtimeClient.frames.some((f) => f.t === "runtime.snapshot")).toBe(true),
      );
      const foreignClient = await harness.connectWs("/api/agui/ws", foreignToken);
      foreignClient.send({ t: "runtime.subscribe", subscriptionId: "sub_model_no", agentId: "a_mod" });

      // Trigger A: HTTP POST /api/v1/sessions/:id/acp
      const acpRes = await harness.dispatchApi(new Request("http://127.0.0.1/api/v1/sessions/s_mod/acp?agentId=a_mod", {
        method: "POST",
        headers: { authorization: `Bearer ${ownerToken}`, "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: QUEUE_MODEL_SWITCH,
          params: { sessionId: "s_mod", modelId: "opus" },
        }),
      }));
      expect(acpRes.status).toBe(200);
      await vi.waitFor(() => {
        expect(
          sessionClient.frames.some(
            (f) =>
              f.t === "session.model" &&
              (f.modelSwitch as Record<string, Record<string, unknown>>)?.requested?.modelId === "opus",
          ),
        ).toBe(true);
        expect(
          runtimeClient.frames.some(
            (f) =>
              f.t === "session.model" &&
              (f.modelSwitch as Record<string, Record<string, unknown>>)?.requested?.modelId === "opus",
          ),
        ).toBe(true);
      });

      // Dedupe check: repeating the exact same ACP state via projection/push must NOT emit a duplicate
      const countBeforeDedupe = sessionClient.frames.filter((f) => f.t === "session.model").length;

      // Trigger B: conversation.prompt.ts submitModelSwitch (/model haiku)
      const promptRes = await handleConversationPromptPost(
        new Request("http://127.0.0.1/api/conversation/prompt", {
          method: "POST",
          headers: { authorization: `Bearer ${ownerToken}`, "content-type": "application/json" },
          body: JSON.stringify({
            name: "mod-agent",
            agentId: "a_mod",
            expectedSessionId: "s_mod",
            text: "/model haiku",
          }),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
          getWriteDb: async () => db,
          canonicalDb: () => db,
          dispatchAcp: harness.dispatchApi,
        },
      );
      expect(promptRes.status).toBe(200);
      await vi.waitFor(() => {
        expect(
          sessionClient.frames.some(
            (f) =>
              f.t === "session.model" &&
              (f.modelSwitch as Record<string, Record<string, unknown>>)?.requested?.modelId === "haiku",
          ),
        ).toBe(true);
      });

      // Trigger C: WS input with modelSwitch (on a direct handleWs socket)
      const wsInputSocket = new FakeSocket();
      const wsInputControl = handleWs(
        wsInputSocket,
        new Request("http://localhost/api/v1/agent-sessions/s_mod/events?view=agui"),
        {
          observe: async () => emptySseResponse({ agentId: "a_mod", sessionId: "s_mod", name: "mod-agent", runtimeId: "r_mod" }),
          sessionInput: async () =>
            Response.json({
              ok: true,
              sessionId: "s_mod",
              modelSwitch: { bindingId: "b_1", requested: { modelId: "sonnet", observedAt: 300 }, sent: null, confirmed: null, rejected: null },
            }),
        },
      );
      await vi.waitFor(() =>
        expect(wsInputSocket.frames().some((f) => f.t === "session.bound")).toBe(true),
      );
      wsInputSocket.emit("message", JSON.stringify({
        t: "input",
        agentId: "a_mod",
        expectedSessionId: "s_mod",
        text: "/model sonnet",
        clientMessageId: "cm_sw_1",
      }));
      await vi.waitFor(() => {
        expect(
          wsInputSocket.frames().some(
            (f) =>
              f.t === "session.model" &&
              (f.modelSwitch as Record<string, Record<string, unknown>>)?.requested?.modelId === "sonnet",
          ),
        ).toBe(true);
      });
      wsInputControl.close();

      // Trigger D: runtime.upserted modelReport change via GatewayProjectionService
      let projHandler!: (frame: any) => void;
      const projectionService = new GatewayProjectionService(db, {
        ready: Promise.resolve(),
        subscribeProjections: (handlers) => {
          projHandler = handlers.onFrame;
          return () => {};
        },
        ackProjection: async () => {},
        close: () => {},
      });
      await projectionService.start();
      cleanups.push(() => projectionService.close());

      const modelReportPayload = {
        reportRevision: 1,
        backend: "claude.transcript",
        observerActive: true,
        configured: { status: "unknown", capability: "unsupported" },
        turnSelected: { status: "unknown", capability: "unsupported" },
        responseReported: {
          status: "observed",
          capability: "supported",
          observation: {
            modelId: "claude-opus-4-6",
            source: "claude.transcript",
            observedAt: 5000,
            nativeSessionId: "native_root_1",
          },
        },
      };
      await db.execute({
        sql: "UPDATE core_shared_runtime_status_v1 SET model_report_revision = 1, model_report_json = ? WHERE runtime_id = 'r_mod'",
        args: [JSON.stringify(modelReportPayload)],
      });
      projHandler({
        t: "projection",
        event: {
          eventId: "proj_mr_1",
          daemonEpoch: "epoch-1",
          seq: 1,
          occurredAt: 5000,
          kind: "runtime.upserted",
          version: 1,
          payload: {
            runtimeId: "r_mod",
            agentId: "a_mod",
            sessionId: "s_mod",
            harness: "claude",
            mode: "headed",
            transport: "pty",
            presence: "online",
            active: true,
            modelReport: {
              reportRevision: 1,
              backend: "claude.transcript",
              observerActive: true,
              configured: { status: "unknown", capability: "unsupported" },
              turnSelected: { status: "unknown", capability: "unsupported" },
              responseReported: {
                status: "observed",
                capability: "supported",
                observation: {
                  modelId: "claude-opus-4-6",
                  source: "claude.transcript",
                  observedAt: 5000,
                  nativeSessionId: "native_root_1",
                },
              },
            },
          },
        },
      });
      await vi.waitFor(() => {
        expect(
          sessionClient.frames.some(
            (f) =>
              f.t === "session.model" &&
              (f.reportedActive as Record<string, unknown>)?.modelId === "claude-opus-4-6",
          ),
        ).toBe(true);
      });

      // Trigger E: Daemon-pushed session.model_state over daemonPushRelay socket
      const nexusDir = mkdtempSync(join(tmpdir(), "t1161-daemon-"));
      const prevHome = process.env.NEXUS_HOME;
      process.env.NEXUS_HOME = nexusDir;
      cleanups.push(() => {
        if (prevHome === undefined) delete process.env.NEXUS_HOME;
        else process.env.NEXUS_HOME = prevHome;
        rmSync(nexusDir, { recursive: true, force: true });
      });
      const sockPath = join(nexusDir, "daemon.sock");
      let daemonPeer!: NetSocket;
      const daemonServer = createNetServer((sock) => {
        daemonPeer = sock;
        sock.once("data", () => {
          sock.write(encodeLengthPrefixed({
            t: "ready",
            version: 1,
            daemonBootId: "boot-t1161",
            resume: "store",
            turnObservation: true,
          }));
        });
      });
      await new Promise<void>((resolve) => daemonServer.listen(sockPath, resolve));
      cleanups.push(() => new Promise<void>((resolve) => daemonServer.close(() => resolve())));
      writeFileSync(join(nexusDir, "gateway-stream-endpoint.json"), JSON.stringify({
        version: 1,
        path: sockPath,
        token: "tok",
        daemonBootId: "boot-t1161",
        createdAt: Date.now(),
      }));

      const conn = createManifestDaemonPushConnection();
      expect(conn).toBeDefined();
      cleanups.push(() => conn?.close());
      await conn!.ready;

      // Daemon pushes confirmed modelSwitch + updated catalog without Gateway polling!
      daemonPeer.write(encodeLengthPrefixed({
        t: "session.model_state",
        sessionId: "s_mod",
        agentId: "a_mod",
        state: {
          backend: "headed",
          revision: 9,
          initialize: null,
          session: null,
          methods: [QUEUE_MODEL_SWITCH],
          nativeSessionId: "native_root_1",
          modelCatalog: {
            source: "claude.cli.initialize",
            effortAvailability: "available",
            options: [
              { modelId: "opus", name: "Opus", efforts: ["high"], effortAvailability: "available" },
            ],
          },
          modelSwitch: {
            bindingId: "b_1",
            requested: { modelId: "opus", observedAt: 6000 },
            sent: { modelId: "opus", observedAt: 6001 },
            confirmed: { modelId: "opus", observedAt: 6002 },
            rejected: null,
          },
          reportedActive: {
            kind: "configured",
            modelId: "opus",
            source: "claude.statusline",
            observedAt: 6002,
          },
        },
      }));

      await vi.waitFor(() => {
        expect(
          sessionClient.frames.some(
            (f) =>
              f.t === "session.model" &&
              f.revision === 9 &&
              (f.modelSwitch as Record<string, Record<string, unknown>>)?.confirmed?.modelId === "opus",
          ),
        ).toBe(true);
      });

      // Dedupe: sending identical daemon state again must NOT emit another frame
      const beforeDuplicatePush = sessionClient.frames.filter((f) => f.t === "session.model").length;
      daemonPeer.write(encodeLengthPrefixed({
        t: "session.model_state",
        sessionId: "s_mod",
        agentId: "a_mod",
        state: {
          backend: "headed",
          revision: 9,
          initialize: null,
          session: null,
          methods: [QUEUE_MODEL_SWITCH],
          nativeSessionId: "native_root_1",
          modelCatalog: {
            source: "claude.cli.initialize",
            effortAvailability: "available",
            options: [
              { modelId: "opus", name: "Opus", efforts: ["high"], effortAvailability: "available" },
            ],
          },
          modelSwitch: {
            bindingId: "b_1",
            requested: { modelId: "opus", observedAt: 6000 },
            sent: { modelId: "opus", observedAt: 6001 },
            confirmed: { modelId: "opus", observedAt: 6002 },
            rejected: null,
          },
          reportedActive: {
            kind: "configured",
            modelId: "opus",
            source: "claude.statusline",
            observedAt: 6002,
          },
        },
      }));
      await new Promise((r) => setTimeout(r, 30));
      expect(sessionClient.frames.filter((f) => f.t === "session.model").length).toBe(beforeDuplicatePush);

      // Foreign client must receive zero session.model frames
      expect(foreignClient.frames.filter((f) => f.t === "session.model")).toEqual([]);
      expect(countBeforeDedupe).toBeGreaterThanOrEqual(2);
    });
  });

  describe("4. sys.fleet.status single changed agent row inline (no full-roster re-read on lifecycle)", () => {
    it("enriches spawned/started/resume/stopped/offline/rename/removed on sys.fleet.status and agent.lifecycle with only the single changed /members row", async () => {
      const db = await createTestDb();
      for (const [idx, name] of ["alpha", "beta", "gamma", "delta", "epsilon"].entries()) {
        await seedIdentityAndRuntime(db, {
          agentId: `a_${idx + 1}`,
          name,
          sessionId: `s_${idx + 1}`,
          runtimeId: `r_${idx + 1}`,
          ownerAgentId: "a_owner",
        });
      }
      const ownerToken = (await issueBearerToken({
        actor: {
          name: "owner",
          agentId: "a_owner",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "message:read"],
      }, { db, now: Date.now })).accessToken;

      let emitFleet!: (event: Record<string, unknown>) => void;
      const harness = await createWsServerHarness(db, {
        daemonFleetStatusEvents: {
          subscribe(_topic, _afterSeq, handlers) {
            emitFleet = handlers.onEvent;
            return () => {};
          },
        },
      });

      const fleetClient = await harness.connectWs("/api/agui/ws", ownerToken);
      fleetClient.send({ t: "subscribe", topic: "sys.fleet.status", afterSeq: 0 });
      fleetClient.send({ t: "runtime.subscribe", subscriptionId: "sub_beta", agentId: "a_2" });
      await vi.waitFor(() =>
        expect(fleetClient.frames.some((f) => f.t === "subscribe.ack" && f.topic === "sys.fleet.status")).toBe(true),
      );
      await vi.waitFor(() =>
        expect(fleetClient.frames.some((f) => f.t === "runtime.snapshot")).toBe(true),
      );

      // Emit each lifecycle verb for a_2 (beta) and confirm each event carries ONLY beta's exact /members row
      let seq = 1;
      for (const [lifecycle, nextStatus, nextName] of [
        ["spawned", "online", "beta"],
        ["started", "busy", "beta"],
        ["resume", "online", "beta"],
        ["stopped", "stopped", "beta"],
        ["offline", "offline", "beta"],
        ["rename", "online", "beta-renamed"],
      ] as const) {
        await db.batch([
          {
            sql: "UPDATE identities_directory_v1 SET name = ?, updated_at = ? WHERE agent_id = 'a_2'",
            args: [nextName, 2000 + seq],
          },
          {
            sql: "UPDATE core_shared_runtime_status_v1 SET status = ?, updated_at = ? WHERE runtime_id = 'r_2'",
            args: [nextStatus, 2000 + seq],
          },
        ], "write");
        const expectedRow = (await canonicalMembers(db, { includeOffline: true }))
          .find((m) => m.agentId === "a_2");
        expect(expectedRow).toBeDefined();

        emitFleet({
          kind: "agent_lifecycle",
          topic: "sys.fleet.status",
          seq,
          ts: 2000 + seq,
          agent: nextName,
          sessionId: "s_2",
          lifecycle,
          data: lifecycle === "rename"
            ? { oldName: "beta", newName: nextName, agentId: "a_2" }
            : { agentId: "a_2" },
        });
        seq += 1;

        await vi.waitFor(() => {
          const match = fleetClient.frames.find(
            (f) =>
              f.type === "developer.event" &&
              (f.event as Record<string, unknown>)?.topic === "sys.fleet.status" &&
              (f.event as Record<string, unknown>)?.lifecycle === lifecycle,
          ) as { event?: { data?: Record<string, unknown> } } | undefined;
          expect(match).toBeDefined();
          expect(match?.event?.data?.member).toEqual(expectedRow);
          expect(match?.event?.data).not.toHaveProperty("members");
          expect(JSON.stringify(match).length).toBeLessThan(1024);
        });
      }

      // Removed lifecycle carries removed: true, agentId/sessionId, and member: null
      emitFleet({
        kind: "agent_lifecycle",
        topic: "sys.fleet.status",
        seq,
        ts: 2000 + seq,
        agent: "beta-renamed",
        sessionId: "s_2",
        lifecycle: "removed",
        data: { agentId: "a_2" },
      });
      await vi.waitFor(() => {
        const match = fleetClient.frames.find(
          (f) =>
            f.type === "developer.event" &&
            (f.event as Record<string, unknown>)?.topic === "sys.fleet.status" &&
            (f.event as Record<string, unknown>)?.lifecycle === "removed",
        ) as { event?: { data?: Record<string, unknown> } } | undefined;
        expect(match?.event?.data).toMatchObject({
          removed: true,
          agentId: "a_2",
          sessionId: "s_2",
          member: null,
        });
      });

      // Projection completion agent.lifecycle also carries single changed member row inline
      let projHandler!: (frame: any) => void;
      const projectionService = new GatewayProjectionService(db, {
        ready: Promise.resolve(),
        subscribeProjections: (handlers) => {
          projHandler = handlers.onFrame;
          return () => {};
        },
        ackProjection: async () => {},
        close: () => {},
      });
      await projectionService.start();
      cleanups.push(() => projectionService.close());
      projHandler({
        t: "projection",
        event: {
          eventId: "proj_fleet_member_1",
          daemonEpoch: "epoch-1",
          seq: 1,
          occurredAt: 9000,
          kind: "runtime.upserted",
          version: 1,
          payload: {
            runtimeId: "r_2",
            agentId: "a_2",
            sessionId: "s_2",
            harness: "claude",
            mode: "headed",
            transport: "pty",
            presence: "online",
            active: true,
          },
        },
      });
      await vi.waitFor(() => {
        expect(
          fleetClient.frames.some(
            (f) =>
              f.t === "agent.lifecycle" &&
              f.agentId === "a_2" &&
              f.phase === "ready" &&
              (f.member as Record<string, unknown>)?.agentId === "a_2" &&
              (f.member as Record<string, unknown>)?.name === "beta-renamed",
          ),
        ).toBe(true);
      });
    });

    it("serializes resync strictly behind in-flight fleet enrichment and survives resolveFleetMember throws", async () => {
      // (a) Slow in-flight resolveFleetMember followed by resync must emit in-flight event BEFORE resync
      let releaseFirst!: (value: Record<string, unknown> | undefined) => void;
      const firstPromise = new Promise<Record<string, unknown> | undefined>((resolve) => {
        releaseFirst = resolve;
      });
      const resolveFleetMember = vi.fn()
        .mockImplementationOnce(() => firstPromise)
        .mockImplementationOnce(() => {
          throw new Error("sync enrichment boom");
        })
        .mockResolvedValue({
          agentId: "a_3",
          name: "gamma",
          sessionId: "s_3",
          presence: "online",
          kind: "agent",
        });

      let emitFleet!: (event: Record<string, unknown>) => void;
      const socket = new FakeSocket();
      const control = handleWs(socket, new Request("http://localhost/api/agui/ws"), {
        resolveFleetMember,
        daemonFleetStatusEvents: {
          subscribe(_topic, _afterSeq, handlers) {
            emitFleet = handlers.onEvent;
            return () => {};
          },
        },
      });
      socket.emit("message", JSON.stringify({ t: "subscribe", topic: "sys.fleet.status", afterSeq: 10 }));
      await vi.waitFor(() =>
        expect(socket.frames().some((f) => f.t === "subscribe.ack" && f.topic === "sys.fleet.status")).toBe(true),
      );

      // Emit slow event seq=11, then immediate resync seq=1 (daemon reboot boundary), then roster resync
      emitFleet({
        kind: "agent_lifecycle",
        topic: "sys.fleet.status",
        seq: 11,
        ts: 3001,
        agent: "alpha",
        sessionId: "s_1",
        lifecycle: "started",
        data: { agentId: "a_1" },
      });
      emitFleet({
        kind: "agent_lifecycle",
        topic: "sys.fleet.status",
        seq: 1,
        ts: 3002,
        sessionId: "fleet",
        lifecycle: "resync",
        data: { reason: "reconnect", source: "members" },
      });
      gatewayChangeBus.publish("peer-roster");

      // Neither resync nor seq=11 may emit before resolveFleetMember settles
      await new Promise((r) => setTimeout(r, 25));
      expect(socket.frames().filter((f) => f.type === "developer.event")).toEqual([]);

      releaseFirst({
        agentId: "a_1",
        name: "alpha",
        sessionId: "s_1",
        presence: "online",
        kind: "agent",
      });

      await vi.waitFor(() => {
        const events = socket.frames()
          .filter((f) => f.type === "developer.event")
          .map((f) => f.event as Record<string, unknown>);
        expect(events).toHaveLength(3);
        expect(events[0]).toMatchObject({ lifecycle: "started", seq: 11, data: { member: { agentId: "a_1" } } });
        expect(events[1]).toMatchObject({ lifecycle: "resync", seq: 1, data: { reason: "reconnect" } });
        expect(events[2]).toMatchObject({ lifecycle: "resync", seq: 1, data: { reason: "peer_roster" } });
      });

      // (b) Unexpected synchronous throw from resolveFleetMember on seq=2 must NOT poison subsequent seq=3
      emitFleet({
        kind: "agent_lifecycle",
        topic: "sys.fleet.status",
        seq: 2,
        ts: 3003,
        agent: "beta",
        sessionId: "s_2",
        lifecycle: "started",
        data: { agentId: "a_2" },
      });
      emitFleet({
        kind: "agent_lifecycle",
        topic: "sys.fleet.status",
        seq: 3,
        ts: 3004,
        agent: "gamma",
        sessionId: "s_3",
        lifecycle: "started",
        data: { agentId: "a_3" },
      });

      await vi.waitFor(() => {
        const events = socket.frames()
          .filter((f) => f.type === "developer.event")
          .map((f) => f.event as Record<string, unknown>);
        expect(events.some((e) => e.seq === 3 && (e.data as Record<string, unknown>)?.agentId === "a_3")).toBe(true);
      });

      control.close();
      await control.closed;
    });
  });

  describe("5. post-response session.model refresh uses independent bounded signal", () => {
    it("does not abort post-mutation backend.state refresh when HTTP request.signal aborts on response finish", async () => {
      const db = await createTestDb();
      await seedIdentityAndRuntime(db, {
        agentId: "a_sig",
        name: "sig-agent",
        sessionId: "s_sig",
        runtimeId: "r_sig",
        ownerAgentId: "a_owner",
      });
      const ownerToken = (await issueBearerToken({
        actor: {
          name: "owner",
          agentId: "a_owner",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          scopes: ["agent:read", "agent:configure", "message:read"],
          credentialFacet: "machine",
        },
        scopes: ["agent:read", "agent:configure", "message:read"],
      }, { db, now: Date.now })).accessToken;

      const observedSignals: Array<boolean> = [];
      let callCount = 0;
      const harness = await createWsServerHarness(db, {
        sessionAcp: {
          state: async (
            _binding: { agentId: string; sessionId: string },
            _caller?: unknown,
            signal?: AbortSignal,
          ) => {
            callCount += 1;
            await new Promise((r) => setTimeout(r, 15));
            observedSignals.push(Boolean(signal?.aborted));
            if (signal?.aborted) throw new Error("aborted");
            return {
              version: 1,
              binding: { agentId: "a_sig", runtimeId: "r_sig", sessionId: "s_sig" },
              backend: "headed",
              revision: 2,
              initialize: null,
              session: null,
              methods: [QUEUE_MODEL_SWITCH],
              nativeSessionId: "nat_sig",
              modelCatalog: {
                source: "claude.cli.initialize",
                effortAvailability: "available",
                options: [{ modelId: "opus", name: "Opus", efforts: ["high"], effortAvailability: "available" }],
              },
              modelSwitch: {
                bindingId: "b_sig",
                requested: { modelId: "opus", observedAt: 500 },
                sent: null,
                confirmed: null,
                rejected: null,
              },
              reportedActive: null,
            };
          },
          call: async () => ({
            modelSwitch: {
              bindingId: "b_sig",
              requested: { modelId: "opus", observedAt: 500 },
              sent: null,
              confirmed: null,
              rejected: null,
            },
          }),
        } as never,
      });

      const controller = new AbortController();
      const res = await harness.dispatchApi(new Request("http://127.0.0.1/api/v1/sessions/s_sig/acp?agentId=a_sig", {
        method: "POST",
        signal: controller.signal,
        headers: { authorization: `Bearer ${ownerToken}`, "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: QUEUE_MODEL_SWITCH,
          params: { sessionId: "s_sig", modelId: "opus" },
        }),
      }));
      controller.abort();
      expect(res.status).toBe(200);
      await vi.waitFor(() => {
        expect(observedSignals).toHaveLength(1);
      });
      expect(observedSignals[0]).toBe(false);
    });
  });
});
