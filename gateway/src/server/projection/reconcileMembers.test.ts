import { createClient, type Client } from "@libsql/client";
import { EventEmitter } from "node:events";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { handleWs } from "../agui/ws.mjs";
import type { DaemonIpcRequest } from "../daemon/ipc";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { canonicalMembers, canonicalRuntimes } from "../read/canonical";
import {
  bootstrapGatewayCutoverTestDb,
  seedSharedIdentity,
  seedSharedMessage,
  seedSharedRuntime,
  seedSharedThread,
  seedSharedThreadMember,
  seedSharedTopic,
  seedSharedTopicSubscription,
} from "../read/tests/sharedViewTestSchema";
import { gatewayChangeBus, GatewayChangeBus } from "../store/changeBus";
import type { ProjectionFrame } from "./consumer";
import { fetchDaemonDurableAgentIds, reconcileDurableAgents } from "./reconcileMembers";
import { GatewayProjectionService } from "./service";

async function seedReconcileFixture(db: Client) {
  await bootstrapGatewayCutoverTestDb(db);
  await seedSharedIdentity(db, { agentId: "a_orbit", name: "orbit", tier: "agent", metadata: { project: "default", kind: "agent", role: "agent" }, updatedAt: 100 });
  await seedSharedIdentity(db, { agentId: "a_live", name: "alpha", tier: "agent", metadata: { project: "default", kind: "agent", role: "agent" }, updatedAt: 100 });
  await seedSharedIdentity(db, { agentId: "a_offline", name: "grace", tier: "agent", metadata: { project: "ops", kind: "local.agent", role: "agent" }, updatedAt: 100 });
  await seedSharedIdentity(db, { agentId: "a_human_meta", name: "operator", tier: "admin", metadata: { project: "default", kind: "human", role: "admin" }, updatedAt: 100 });
  await seedSharedIdentity(db, { agentId: "a_human_role", name: "owner", tier: "admin", metadata: { role: "human" }, updatedAt: 100 });
  await seedSharedIdentity(db, { agentId: "local-operator", name: "Local Operator", tier: "admin", metadata: {}, updatedAt: 100 });

  await seedSharedRuntime(db, { runtimeId: "s_77777777777777777777777777777777", agentId: "a_orbit", sessionId: "s_77777777777777777777777777777777", harness: "codex", mode: "headless", status: "stopped", updatedAt: 100 });
  await seedSharedRuntime(db, { runtimeId: "r_live", agentId: "a_live", sessionId: "s_live", harness: "codex", mode: "headed", status: "online", updatedAt: 100 });
  await seedSharedRuntime(db, { runtimeId: "r_offline", agentId: "a_offline", sessionId: "s_offline", harness: "claude", mode: "headless", status: "stopped", updatedAt: 100 });

  await seedSharedThread(db, { threadId: "t_main", name: "main", createdAt: 100, updatedAt: 100 });
  await seedSharedThreadMember(db, { threadId: "t_main", agentId: "a_orbit", joinedAt: 100 });
  await seedSharedThreadMember(db, { threadId: "t_main", agentId: "a_live", joinedAt: 100 });

  await seedSharedTopic(db, { topic: "builds", createdAt: 100, updatedAt: 100 });
  await seedSharedTopicSubscription(db, { topic: "builds", agentId: "a_orbit", cursor: "0", createdAt: 100, updatedAt: 100 });
  await seedSharedTopicSubscription(db, { topic: "builds", agentId: "a_live", cursor: "0", createdAt: 100, updatedAt: 100 });

  await seedSharedMessage(db, { messageId: "m_orbit_history", kind: "thread", threadId: "t_orbit", fromName: "orbit", fromAgentId: "a_orbit", toName: "t_orbit", body: "retained orbit message", createdAt: 100 });
}

function hydrateNowStoreFixture(nowStore: ReturnType<typeof createGatewayNowStore>) {
  nowStore.upsertIdentity({ agentId: "a_orbit", name: "orbit", tier: "agent", metadata: { project: "default", kind: "agent" } }, 100, false);
  nowStore.upsertIdentity({ agentId: "a_live", name: "alpha", tier: "agent", metadata: { project: "default", kind: "agent" } }, 100, false);
  nowStore.upsertIdentity({ agentId: "a_offline", name: "grace", tier: "agent", metadata: { project: "ops", kind: "local.agent" } }, 100, false);
  nowStore.upsertIdentity({ agentId: "a_human_meta", name: "operator", tier: "admin", metadata: { project: "default", kind: "human" } }, 100, false);
  nowStore.upsertIdentity({ agentId: "a_human_role", name: "owner", tier: "admin", role: "human", metadata: {} }, 100, false);
  nowStore.upsertIdentity({ agentId: "local-operator", name: "Local Operator", tier: "admin", metadata: {} }, 100, false);
  nowStore.upsertRuntime({ runtimeId: "s_77777777777777777777777777777777", agentId: "a_orbit", sessionId: "s_77777777777777777777777777777777", harness: "codex", mode: "headless", presence: "stopped", active: false, startedAt: 100, updatedAt: 100 }, 100, false);
  nowStore.upsertRuntime({ runtimeId: "r_live", agentId: "a_live", sessionId: "s_live", harness: "codex", mode: "headed", presence: "online", active: true, startedAt: 100, updatedAt: 100 }, 100, false);
  nowStore.upsertRuntime({ runtimeId: "r_offline", agentId: "a_offline", sessionId: "s_offline", harness: "claude", mode: "headless", presence: "stopped", active: false, startedAt: 100, updatedAt: 100 }, 100, false);
  nowStore.markHydrated(true);
}

function createProjectionStub() {
  let receive!: (frame: ProjectionFrame) => void;
  return {
    receive: (frame: ProjectionFrame) => receive(frame),
    connection: {
      ready: Promise.resolve(),
      subscribeProjections(handlers: { onFrame: (frame: ProjectionFrame) => void }) {
        receive = handlers.onFrame;
        return () => {};
      },
      ackProjection: vi.fn(),
      close() {},
    },
  };
}

async function startMockDaemonIpcServer(
  handler: (request: DaemonIpcRequest) => unknown,
): Promise<{ home: string; requests: DaemonIpcRequest[]; close: () => Promise<void> }> {
  const home = await mkdtemp(join(tmpdir(), "nexus-reconcile-ipc-"));
  await mkdir(home, { recursive: true });
  const socketPath = process.platform === "win32"
    ? `\\\\.\\pipe\\nexus-reconcile-ipc-${process.pid}-${Date.now()}`
    : join(home, "daemon-ipc.sock");
  const requests: DaemonIpcRequest[] = [];
  const sockets = new Set<net.Socket>();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    let pending = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      while (pending.length >= 4) {
        const length = pending.readUInt32BE(0);
        if (pending.length < length + 4) return;
        const request = JSON.parse(
          pending.subarray(4, length + 4).toString("utf8"),
        ) as DaemonIpcRequest;
        pending = pending.subarray(length + 4);
        requests.push(request);
        const result = handler(request);
        const payload = Buffer.from(JSON.stringify({
          version: 1,
          requestId: request.requestId,
          result,
        }));
        const frame = Buffer.allocUnsafe(payload.length + 4);
        frame.writeUInt32BE(payload.length, 0);
        payload.copy(frame, 4);
        socket.end(frame);
      }
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, resolve);
  });
  await writeFile(
    join(home, "daemon-ipc-endpoint.json"),
    JSON.stringify({
      version: 1,
      path: socketPath,
      token: "boot-token",
      daemonBootId: "boot-test",
      createdAt: 1,
    }),
  );
  return {
    home,
    requests,
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rm(home, { recursive: true, force: true });
    },
  };
}

describe("Gateway member reconciliation against daemon durable agents (read-only view cutover)", () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    vi.useRealTimers();
    while (cleanups.length > 0) {
      await cleanups.pop()!();
    }
  });

  it("identifies old metadata-only orphans while preserving live, human, operator, and fresh rows", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-metadata-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    cleanups.push(async () => { db.close(); });
    await seedReconcileFixture(db);
    await db.execute(`INSERT INTO _fixture_identities_metadata (agent_id, metadata_json, revision, updated_at) VALUES
      ('a_orphan', '{"role":"old"}', 1, 100),
      ('a_live_orphan', '{}', 1, 100),
      ('a_fresh_orphan', '{}', 1, 200)`);

    const dropped: string[] = [];
    const result = await reconcileDurableAgents(
      db,
      async () => ["a_orbit", "a_live", "a_offline", "a_live_orphan"],
      { now: () => 200, onDropAgent: (id) => dropped.push(id) },
    );
    expect(result).toEqual({ status: "ok", droppedAgentIds: ["a_orphan"] });
    expect(dropped).toEqual(["a_orphan"]);

    const empty = createClient({ url: `file:${join(root, "empty.db")}` });
    cleanups.push(async () => { empty.close(); });
    await bootstrapGatewayCutoverTestDb(empty);
    await empty.execute("INSERT INTO _fixture_identities_metadata VALUES ('a_final_orphan', '{}', 1, 100)");
    const stderr = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    try {
      expect(await reconcileDurableAgents(empty, async () => { throw new Error("offline"); }))
        .toEqual({ status: "failed", droppedAgentIds: [] });
    } finally {
      stderr.mockRestore();
    }
    expect(await reconcileDurableAgents(empty, async () => [], { now: () => 200 }))
      .toEqual({ status: "ok", droppedAgentIds: ["a_final_orphan"] });
  });

  it("drops ghost 'orbit' from live nowStore on startup and wakes Lens while keeping authoritative views read-only", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-startup-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    const nowStore = createGatewayNowStore();
    const stub = createProjectionStub();

    class Socket extends EventEmitter {
      sent: string[] = [];
      send(value: string) { this.sent.push(String(value)); }
      close() { this.emit("close"); }
    }
    const socket = new Socket();
    const control = handleWs(socket, new Request("http://localhost/api/agui/ws"), {
      daemonFleetStatusEvents: { subscribe: () => () => {} },
    });

    const service = new GatewayProjectionService(db, stub.connection, gatewayChangeBus, {
      nowStore,
      fetchDurableAgentIds: async () => ["a_live", "a_offline"],
      reconcileIntervalMs: 0,
    });

    cleanups.push(async () => {
      await service.close();
      control.close();
      await control.closed;
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    hydrateNowStoreFixture(nowStore);
    socket.emit("message", JSON.stringify({ t: "subscribe", topic: "sys.fleet.status", afterSeq: 12 }));

    await service.start();

    const members = await canonicalMembers(db, { includeOffline: true, nowStore });
    expect(members.map((m) => m.agentId).sort()).toEqual([
      "a_human_meta",
      "a_human_role",
      "a_live",
      "a_offline",
      "local-operator",
    ]);
    expect(members.some((m) => m.name === "orbit")).toBe(false);

    const runtimes = await canonicalRuntimes(db, { includeStopped: true, nowStore });
    expect(runtimes.map((r) => r.agentId).sort()).toEqual(["a_live", "a_offline"]);

    expect((await db.execute("SELECT body FROM core_shared_thread_messages_v1 WHERE message_id = 'm_orbit_history'")).rows[0]?.body)
      .toBe("retained orbit message");

    expect(socket.sent.map((v) => JSON.parse(v)).filter((frame) => frame.type === "developer.event"))
      .toEqual([
        expect.objectContaining({
          event: expect.objectContaining({
            lifecycle: "resync",
            seq: 12,
            data: { reason: "identity_removed", source: "members" },
          }),
        }),
      ]);
  });

  it("reconciles newly-stale ghosts on reconnect bootstrap in nowStore and stops cleanly on close", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-reconnect-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    const nowStore = createGatewayNowStore();
    const bus = new GatewayChangeBus();
    const stub = createProjectionStub();

    let daemonAgents = ["a_live", "a_offline", "a_orbit"];
    const fetchDurableAgentIds = vi.fn(async () => daemonAgents);
    const service = new GatewayProjectionService(db, stub.connection, bus, {
      nowStore,
      fetchDurableAgentIds,
    });

    cleanups.push(async () => {
      await service.close();
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    hydrateNowStoreFixture(nowStore);
    await service.start();

    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(1);
    expect((await canonicalMembers(db, { includeOffline: true, nowStore })).map((m) => m.agentId)).toContain("a_orbit");

    const bootstrapFrame = {
      t: "bootstrap.snapshot",
      identities: [
        { agentId: "a_live", name: "alpha", tier: "agent", metadata: { project: "default", kind: "agent" } },
        { agentId: "a_offline", name: "grace", tier: "agent", metadata: { project: "ops", kind: "local.agent" } },
        { agentId: "a_orbit", name: "orbit", tier: "agent", metadata: { project: "default", kind: "agent" } },
      ],
      runtimes: [],
    } as unknown as ProjectionFrame;

    // Initial bootstrap establishes baseline; reconnect bootstrap triggers member reconciliation.
    stub.receive(bootstrapFrame);
    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(1);

    daemonAgents = ["a_live", "a_offline"];
    stub.receive(bootstrapFrame);

    await vi.waitFor(() => {
      expect(fetchDurableAgentIds).toHaveBeenCalledTimes(2);
    });
    expect((await canonicalMembers(db, { includeOffline: true, nowStore })).map((m) => m.agentId)).not.toContain("a_orbit");

    await service.close();
    expect(await service.reconcileMembersNow()).toEqual({ status: "aborted", droppedAgentIds: [] });
    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(2);
  });

  it("fails closed without dropping any rows on daemon errors or malformed payloads", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-failclosed-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    cleanups.push(async () => {
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    try {
      const badProviders: Array<() => Promise<Iterable<string>>> = [
        async () => { throw new Error("daemon IPC connection failed: ENOENT"); },
        async () => null as unknown as string[],
        async () => undefined as unknown as string[],
        async () => "a_live" as unknown as string[],
        async () => ({ agents: ["a_live"] }) as unknown as string[],
        async () => ["a_live", ""] as unknown as string[],
        async () => ["a_live", 123] as unknown as string[],
      ];

      for (const provider of badProviders) {
        const result = await reconcileDurableAgents(db, provider);
        expect(result).toEqual({ status: "failed", droppedAgentIds: [] });
        expect((await canonicalMembers(db, { includeOffline: true })).map((m) => m.agentId))
          .toContain("a_orbit");
      }
      expect(stderrSpy).toHaveBeenCalled();
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("preserves a freshly upserted identity created after queryStartedAt while snapshot is in-flight", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-race-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    const nowStore = createGatewayNowStore();
    const bus = new GatewayChangeBus();
    const stub = createProjectionStub();

    let clock = 1_000;
    let resolveSnapshot!: (ids: string[]) => void;
    const service = new GatewayProjectionService(db, stub.connection, bus, {
      nowStore,
      now: () => clock,
      reconcileIntervalMs: 0,
      fetchDurableAgentIds: () => new Promise<string[]>((resolve) => {
        resolveSnapshot = resolve;
      }),
    });

    cleanups.push(async () => {
      await service.close();
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    hydrateNowStoreFixture(nowStore);
    const startPromise = service.start();
    await vi.waitFor(() => expect(resolveSnapshot).toBeTypeOf("function"));

    // Simulate a new agent spawned in core + delivered via live projection after queryStartedAt (1000).
    clock = 1_050;
    await seedSharedIdentity(db, { agentId: "a_fresh", name: "fresh-agent", metadata: { project: "default", kind: "agent" }, updatedAt: 1_050 });
    stub.receive({
      t: "projection",
      event: {
        eventId: "identity:a_fresh",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 1_050,
        kind: "identity.upserted",
        version: 1,
        payload: { agentId: "a_fresh", name: "fresh-agent", project: "default", kind: "agent" },
      },
    });
    await vi.waitFor(async () => {
      const ids = (await canonicalMembers(db, { includeOffline: true, nowStore })).map((m) => m.agentId);
      expect(ids).toContain("a_fresh");
    });

    resolveSnapshot(["a_live", "a_offline"]);
    await startPromise;

    const finalIds = (await canonicalMembers(db, { includeOffline: true, nowStore })).map((m) => m.agentId).sort();
    expect(finalIds).toEqual([
      "a_fresh",
      "a_human_meta",
      "a_human_role",
      "a_live",
      "a_offline",
      "local-operator",
    ]);
  });

  it("paginates local.store.export identities and fails closed on malformed daemon IPC responses", async () => {
    const fx = await startMockDaemonIpcServer((request) => {
      expect(request.call).toMatchObject({ mode: "query", method: "local.store.export" });
      const params = (request.call as { params: { kind: string; cursor?: string } }).params;
      expect(params.kind).toBe("identities");
      if (!params.cursor) {
        return {
          kind: "identities",
          authority: "identity",
          rows: [{ agent_id: "a_live" }],
          nextCursor: "1",
        };
      }
      return {
        kind: "identities",
        authority: "identity",
        rows: [{ agent_id: "a_offline" }],
        nextCursor: null,
      };
    });
    cleanups.push(fx.close);

    const ids = await fetchDaemonDurableAgentIds({ nexusHome: fx.home });
    expect([...ids].sort()).toEqual(["a_live", "a_offline"]);
    expect(fx.requests).toHaveLength(2);

    const malformedFx = await startMockDaemonIpcServer(() => ({
      kind: "messages",
      authority: "transport",
      rows: [],
      nextCursor: null,
    }));
    cleanups.push(malformedFx.close);
    await expect(fetchDaemonDurableAgentIds({ nexusHome: malformedFx.home }))
      .rejects.toThrow(/unexpected daemon export kind/);
  });

  it("refuses legacy-shaped or non-identity exports on any page and preserves all projected rows", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-legacy-empty-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    cleanups.push(async () => {
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);

    try {
      const legacyEmptyFx = await startMockDaemonIpcServer(() => ({
        kind: "identities",
        rows: [],
        nextCursor: null,
      }));
      cleanups.push(legacyEmptyFx.close);

      const transportEmptyFx = await startMockDaemonIpcServer(() => ({
        kind: "identities",
        authority: "transport",
        rows: [],
        nextCursor: null,
      }));
      cleanups.push(transportEmptyFx.close);

      const splitPageFx = await startMockDaemonIpcServer((request) => {
        const params = (request.call as { params: { cursor?: string } }).params;
        if (!params.cursor) {
          return {
            kind: "identities",
            authority: "identity",
            rows: [{ agent_id: "a_live" }],
            nextCursor: "1",
          };
        }
        return {
          kind: "identities",
          rows: [],
          nextCursor: null,
        };
      });
      cleanups.push(splitPageFx.close);

      for (const fx of [legacyEmptyFx, transportEmptyFx, splitPageFx]) {
        await expect(fetchDaemonDurableAgentIds({ nexusHome: fx.home }))
          .rejects.toThrow(/lacks identity authority/);

        const result = await reconcileDurableAgents(
          db,
          () => fetchDaemonDurableAgentIds({ nexusHome: fx.home }),
        );
        expect(result).toEqual({ status: "failed", droppedAgentIds: [] });

        const members = await canonicalMembers(db, { includeOffline: true });
        expect(members.map((m) => m.agentId).sort()).toEqual([
          "a_human_meta",
          "a_human_role",
          "a_live",
          "a_offline",
          "a_orbit",
          "local-operator",
        ]);
      }
      expect(stderrSpy).toHaveBeenCalledTimes(3);
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("accepts authoritative empty identity export to drop final ghosts while preserving humans, fresh writes, and history", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-auth-empty-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    cleanups.push(async () => {
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    await seedSharedIdentity(db, {
      agentId: "a_fresh",
      name: "fresh",
      metadata: { project: "default", kind: "agent" },
      updatedAt: 2000,
    });

    const authoritativeEmptyFx = await startMockDaemonIpcServer(() => ({
      kind: "identities",
      authority: "identity",
      rows: [],
      nextCursor: null,
    }));
    cleanups.push(authoritativeEmptyFx.close);

    const fetched = await fetchDaemonDurableAgentIds({ nexusHome: authoritativeEmptyFx.home });
    expect([...fetched]).toEqual([]);

    const nowStore = createGatewayNowStore();
    hydrateNowStoreFixture(nowStore);
    nowStore.upsertIdentity({ agentId: "a_fresh", name: "fresh", metadata: { project: "default", kind: "agent" } }, 2000, false);

    const result = await reconcileDurableAgents(
      db,
      () => fetchDaemonDurableAgentIds({ nexusHome: authoritativeEmptyFx.home }),
      {
        now: () => 1_000,
        onDropAgent: (agentId) => {
          nowStore.removeIdentity(agentId, 1_000, true);
        },
      },
    );
    expect(result.status).toBe("ok");
    expect(result.droppedAgentIds.sort()).toEqual(["a_live", "a_offline", "a_orbit"]);

    const members = await canonicalMembers(db, { includeOffline: true, nowStore });
    expect(members.map((m) => m.agentId).sort()).toEqual([
      "a_fresh",
      "a_human_meta",
      "a_human_role",
      "local-operator",
    ]);
    expect(await canonicalRuntimes(db, { includeStopped: true, nowStore })).toEqual([]);
    expect((await db.execute("SELECT body FROM core_shared_thread_messages_v1 WHERE message_id = 'm_orbit_history'")).rows[0]?.body)
      .toBe("retained orbit message");
  });
});
