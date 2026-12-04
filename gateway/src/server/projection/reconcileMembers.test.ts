import { createClient, type Client } from "@libsql/client";
import { EventEmitter } from "node:events";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { handleWs } from "../agui/ws.mjs";
import type { DaemonIpcRequest } from "../daemon/ipc";
import { canonicalMembers, canonicalRuntimes, canonicalThreads } from "../read/canonical";
import { gatewayChangeBus, GatewayChangeBus } from "../store/changeBus";
import { migrateGatewayStore } from "../store/migrations";
import type { ProjectionFrame } from "./consumer";
import { fetchDaemonDurableAgentIds, reconcileDurableAgents } from "./reconcileMembers";
import { GatewayProjectionService } from "./service";

async function seedReconcileFixture(db: Client) {
  await migrateGatewayStore(db);
  await db.batch([
    `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at) VALUES
      ('a_orbit', 'orbit', NULL, 'agent', 'agent', '{"project":"default","kind":"agent"}', 100),
      ('a_live', 'alpha', NULL, 'agent', 'agent', '{"project":"default","kind":"agent"}', 100),
      ('a_offline', 'grace', NULL, 'agent', 'agent', '{"project":"ops","kind":"local.agent"}', 100),
      ('a_human_meta', 'operator', NULL, 'admin', 'admin', '{"project":"default","kind":"human"}', 100),
      ('a_human_role', 'owner', NULL, 'human', 'admin', '{}', 100),
      ('local-operator', 'Local Operator', NULL, NULL, 'admin', '{}', 100)`,
    `INSERT INTO runtime_descriptors
      (runtime_id, agent_id, session_id, harness, mode, status, updated_at) VALUES
      ('s_012345678667b818eb37376aa5a3c47f', 'a_orbit', 's_012345678667b818eb37376aa5a3c47f', 'codex', 'headless', 'stopped', 100),
      ('r_live', 'a_live', 's_live', 'codex', 'headed', 'online', 100),
      ('r_offline', 'a_offline', 's_offline', 'claude', 'headless', 'stopped', 100)`,
    `INSERT INTO threads (thread_id, name, archived_at, created_at, updated_at) VALUES
      ('t_main', 'main', NULL, 100, 100)`,
    `INSERT INTO thread_members (thread_id, agent_id, joined_at, left_at) VALUES
      ('t_main', 'a_orbit', 100, NULL),
      ('t_main', 'a_live', 100, NULL)`,
    `INSERT INTO topics (topic, created_at, updated_at) VALUES ('builds', 100, 100)`,
    `INSERT INTO topic_subscriptions (topic, agent_id, group_name, cursor, created_at, updated_at) VALUES
      ('builds', 'a_orbit', NULL, '0', 100, 100),
      ('builds', 'a_live', NULL, '0', 100, 100)`,
    `INSERT INTO bus_messages
      (message_id, kind, from_name, from_agent_id, body, provenance_json, created_at) VALUES
      ('m_orbit_history', 'dm', 'orbit', 'a_orbit', 'retained orbit message', '{}', 100)`,
  ], "write");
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

describe("Gateway member reconciliation against daemon durable agents", () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    vi.useRealTimers();
    while (cleanups.length > 0) {
      await cleanups.pop()!();
    }
  });

  it("sweeps old metadata-only orphans but preserves live, human, operator, and concurrent rows", async () => {
    // libSQL opens a new connection after a transaction, so use file-backed fixtures.
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-metadata-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    cleanups.push(async () => { db.close(); });
    await seedReconcileFixture(db);
    await db.execute(`INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at) VALUES
      ('a_orphan', '{"role":"old"}', 1, 100),
      ('a_live_orphan', '{}', 1, 100),
      ('a_fresh_orphan', '{}', 1, 200),
      ('a_human_meta', '{}', 1, 100),
      ('local-operator', '{}', 1, 100)`);

    const result = await reconcileDurableAgents(
      db, async () => ["a_orbit", "a_live", "a_offline", "a_live_orphan"], { now: () => 200 },
    );
    expect(result).toEqual({ status: "ok", droppedAgentIds: ["a_orphan"] });
    expect((await db.execute("SELECT agent_id FROM agent_metadata ORDER BY agent_id")).rows)
      .toMatchObject([
        { agent_id: "a_fresh_orphan" }, { agent_id: "a_human_meta" },
        { agent_id: "a_live_orphan" }, { agent_id: "local-operator" },
      ]);

    // No identities need removal: an authoritative empty snapshot must still sweep the orphan.
    const empty = createClient({ url: `file:${join(root, "empty.db")}` });
    cleanups.push(async () => { empty.close(); });
    await migrateGatewayStore(empty);
    await empty.execute("INSERT INTO agent_metadata VALUES ('a_final_orphan', '{}', 1, 100)");
    const stderr = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    try {
      expect(await reconcileDurableAgents(empty, async () => { throw new Error("offline"); }))
        .toEqual({ status: "failed", droppedAgentIds: [] });
      expect((await empty.execute("SELECT agent_id FROM agent_metadata")).rows).toHaveLength(1);
    } finally {
      stderr.mockRestore();
    }
    expect(await reconcileDurableAgents(empty, async () => [], { now: () => 200 }))
      .toEqual({ status: "ok", droppedAgentIds: ["a_final_orphan"] });
    expect((await empty.execute("SELECT agent_id FROM agent_metadata")).rows).toEqual([]);
  });

  it("drops ghost 'orbit' on startup while preserving online/offline agents, humans, and message history", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-startup-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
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
    socket.emit("message", JSON.stringify({ t: "subscribe", topic: "sys.fleet.status", afterSeq: 12 }));

    await service.start();

    const members = await canonicalMembers(db, { includeOffline: true });
    expect(members.map((m) => m.agentId).sort()).toEqual([
      "a_human_meta",
      "a_human_role",
      "a_live",
      "a_offline",
      "local-operator",
    ]);
    expect(members.some((m) => m.name === "orbit")).toBe(false);

    const runtimes = await canonicalRuntimes(db, { includeStopped: true });
    expect(runtimes.map((r) => r.agentId).sort()).toEqual(["a_live", "a_offline"]);

    const threads = await canonicalThreads(db);
    expect(threads[0]?.members).toEqual(["alpha"]);
    expect((await db.execute("SELECT agent_id FROM thread_members ORDER BY agent_id")).rows)
      .toMatchObject([{ agent_id: "a_live" }]);
    expect((await db.execute("SELECT agent_id FROM topic_subscriptions ORDER BY agent_id")).rows)
      .toMatchObject([{ agent_id: "a_live" }]);
    expect((await db.execute("SELECT body FROM bus_messages WHERE message_id = 'm_orbit_history'")).rows[0]?.body)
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

  it("reconciles newly-stale ghosts periodically and stops its timer cleanly on close", async () => {
    vi.useFakeTimers();
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-periodic-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    const bus = new GatewayChangeBus();
    const stub = createProjectionStub();

    let daemonAgents = ["a_live", "a_offline", "a_orbit"];
    const fetchDurableAgentIds = vi.fn(async () => daemonAgents);
    const service = new GatewayProjectionService(db, stub.connection, bus, {
      fetchDurableAgentIds,
      reconcileIntervalMs: 1_000,
    });

    cleanups.push(async () => {
      await service.close();
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    await service.start();

    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(1);
    expect((await canonicalMembers(db, { includeOffline: true })).map((m) => m.agentId)).toContain("a_orbit");

    daemonAgents = ["a_live", "a_offline"];
    await vi.advanceTimersByTimeAsync(1_000);

    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(2);
    expect((await canonicalMembers(db, { includeOffline: true })).map((m) => m.agentId)).not.toContain("a_orbit");

    await service.close();
    await vi.advanceTimersByTimeAsync(5_000);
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
    const bus = new GatewayChangeBus();
    const stub = createProjectionStub();

    let clock = 1_000;
    let resolveSnapshot!: (ids: string[]) => void;
    const service = new GatewayProjectionService(db, stub.connection, bus, {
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
    const startPromise = service.start();
    await vi.waitFor(() => expect(resolveSnapshot).toBeTypeOf("function"));

    // Simulate a new agent spawned after queryStartedAt (1000) while the daemon snapshot
    // (taken before spawn) is still in-flight.
    clock = 1_050;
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
      const ids = (await canonicalMembers(db, { includeOffline: true })).map((m) => m.agentId);
      expect(ids).toContain("a_fresh");
    });

    resolveSnapshot(["a_live", "a_offline"]);
    await startPromise;

    const finalIds = (await canonicalMembers(db, { includeOffline: true })).map((m) => m.agentId).sort();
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
        const runtimes = await canonicalRuntimes(db, { includeStopped: true });
        expect(runtimes.map((r) => r.agentId).sort()).toEqual([
          "a_live",
          "a_offline",
          "a_orbit",
        ]);
        expect((await db.execute("SELECT agent_id FROM thread_members ORDER BY agent_id")).rows)
          .toMatchObject([{ agent_id: "a_live" }, { agent_id: "a_orbit" }]);
        expect((await db.execute("SELECT agent_id FROM topic_subscriptions ORDER BY agent_id")).rows)
          .toMatchObject([{ agent_id: "a_live" }, { agent_id: "a_orbit" }]);
      }
      expect(stderrSpy).toHaveBeenCalledTimes(3);
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("accepts authoritative empty identity export to purge final ghosts while preserving humans, fresh writes, and history", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-reconcile-auth-empty-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    cleanups.push(async () => {
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await seedReconcileFixture(db);
    await db.execute(
      `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at) VALUES
        ('a_fresh', 'fresh', NULL, 'agent', 'agent', '{"project":"default","kind":"agent"}', 2000)`,
    );

    const authoritativeEmptyFx = await startMockDaemonIpcServer(() => ({
      kind: "identities",
      authority: "identity",
      rows: [],
      nextCursor: null,
    }));
    cleanups.push(authoritativeEmptyFx.close);

    const fetched = await fetchDaemonDurableAgentIds({ nexusHome: authoritativeEmptyFx.home });
    expect([...fetched]).toEqual([]);

    await db.execute({
      sql: "INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at) VALUES (?, ?, ?, ?)",
      args: ["a_orbit", JSON.stringify({ lens: { jobRole: "reviewer" } }), 3, 100],
    });

    const result = await reconcileDurableAgents(
      db,
      () => fetchDaemonDurableAgentIds({ nexusHome: authoritativeEmptyFx.home }),
      { now: () => 1_000 },
    );
    expect(result.status).toBe("ok");
    expect(result.droppedAgentIds.sort()).toEqual(["a_live", "a_offline", "a_orbit"]);
    expect((await db.execute("SELECT agent_id FROM agent_metadata WHERE agent_id = 'a_orbit'")).rows)
      .toEqual([]);

    const members = await canonicalMembers(db, { includeOffline: true });
    expect(members.map((m) => m.agentId).sort()).toEqual([
      "a_fresh",
      "a_human_meta",
      "a_human_role",
      "local-operator",
    ]);
    expect(await canonicalRuntimes(db, { includeStopped: true })).toEqual([]);
    expect((await db.execute("SELECT agent_id FROM thread_members")).rows).toEqual([]);
    expect((await db.execute("SELECT agent_id FROM topic_subscriptions")).rows).toEqual([]);
    expect((await db.execute("SELECT body FROM bus_messages WHERE message_id = 'm_orbit_history'")).rows[0]?.body)
      .toBe("retained orbit message");
  });
});
