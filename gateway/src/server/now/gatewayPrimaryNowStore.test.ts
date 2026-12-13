// @vitest-environment node
import { createClient, type Client } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { createGatewayPushEvents } from "../agui/pushEventsBus.mjs";
import {
  resetSharedDaemonPushConnectorForTests,
  sharedDaemonPushConnector,
  type DaemonPushConnection,
} from "../agui/daemonPushRelay.mjs";
import { handleWs } from "../agui/ws.mjs";
import { DeviceSessionHub } from "../devices/sessionHub";
import { Kind, Tier } from "@shared/types";
import type { DevicePrincipal, GatewayCallerIdentity } from "../api/http";
import { GatewayProjectionService, type GatewayProjectionConnection } from "../projection/service";
import { canonicalRuntimes } from "../read/canonical";
import { startGatewayHotCache, stopGatewayHotCache } from "../recording/hotCacheRuntime";
import { migrateGatewayStore } from "../store/migrations";
import {
  getDurableEventsStats,
  getDurableQueueMeta,
  insertDurableEvent,
  pruneDurableEventsBatch,
  readDurableEventsSince,
} from "../store/repos/durableEvents";
import { createGatewayNowStore, notifyDurableEventCommitted } from "./nowStore.mjs";

class FakeSocket extends EventEmitter {
  sent: Array<Record<string, unknown>> = [];
  closed: { code?: number; reason?: string } | null = null;
  bufferedAmount = 0;

  send(data: string | Buffer) {
    this.sent.push(JSON.parse(String(data)) as Record<string, unknown>);
  }

  close(code?: number, reason?: string) {
    this.closed = { code, reason };
    this.emit("close");
  }
}

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error("timed out waiting for T-1160 Phase 2 condition");
}

function writeFramedJson(socket: Socket, value: unknown): void {
  const payload = Buffer.from(JSON.stringify(value), "utf8");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  socket.write(Buffer.concat([header, payload]));
}

function toProjectionConnection(conn: DaemonPushConnection): GatewayProjectionConnection {
  return {
    ready: conn.ready,
    get rawEventQueueSupported() {
      return conn.rawEventQueueSupported;
    },
    subscribeProjections: (handlers) => conn.subscribeProjections!(handlers),
    ...(conn.subscribeRawLive
      ? { subscribeRawLive: (handlers) => conn.subscribeRawLive!(handlers) }
      : {}),
    ackProjection: (ack) => conn.ackProjection!(ack),
    resyncProjections: () => conn.resyncProjections?.(),
    close: () => conn.close(),
  };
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
        onFrame(JSON.parse(payload.toString("utf8")) as Record<string, unknown>, socket);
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

describe("Gateway-primary NowStore, resume ring, and durable_events", () => {
  const clients: Client[] = [];
  const dbPaths: string[] = [];
  const tempDirs: string[] = [];
  const services: GatewayProjectionService[] = [];
  const fixtures: Array<{ close(): Promise<void> }> = [];

  async function testDb(): Promise<Client> {
    const dbPath = join(tmpdir(), `nexus-t1160-p2-${randomUUID()}.db`);
    const db = createClient({ url: `file:${dbPath}` });
    clients.push(db);
    dbPaths.push(dbPath);
    await migrateGatewayStore(db);
    return db;
  }

  const previousNexusHome = process.env.NEXUS_HOME;

  afterEach(async () => {
    resetSharedDaemonPushConnectorForTests();
    if (previousNexusHome === undefined) {
      delete process.env.NEXUS_HOME;
    } else {
      process.env.NEXUS_HOME = previousNexusHome;
    }
    for (const service of services.splice(0)) {
      await service.close();
    }
    await stopGatewayHotCache().catch(() => {});
    for (const fixture of fixtures.splice(0)) {
      await fixture.close();
    }
    for (const client of clients.splice(0)) {
      client.close();
    }
    await Promise.all(dbPaths.splice(0).map((dbPath) => removeTempPath(dbPath)));
    await Promise.all(tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
  });

  it("gates cold boot with hydrated flag, diffs daemonBootId restart into stopped deltas, and preserves monotonic revisions + startedAt", async () => {
    const store = createGatewayNowStore({ gatewayBootId: "gw-boot-1", now: () => 2000 });
    expect(store.hydrated).toBe(false);

    let hydratedSettled = false;
    const waiter = store.waitUntilHydrated(500).then((ok) => {
      hydratedSettled = true;
      return ok;
    });
    await Promise.resolve();
    expect(hydratedSettled).toBe(false);

    const boot1 = store.applyBootstrapSnapshot({
      daemonBootId: "daemon-boot-1",
      capturedAt: 1900,
      agents: [
        {
          agentId: "a_alpha",
          name: "alpha",
          project: "core",
          harness: "codex",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
        {
          agentId: "a_beta",
          name: "beta",
          project: "core",
          harness: "codex",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
      ],
      runtimes: [
        {
          runtimeId: "rt_stay",
          agentId: "a_alpha",
          sessionId: "ses_stay",
          daemonEpoch: "daemon-boot-1",
          status: "running",
          state: "running",
          startedAt: 1_700_000_001_000,
          updatedAt: 1_700_000_050_000,
          incarnation: 1,
          incarnationRevision: 1,
          modelReport: { reportRevision: 5, model: "gpt-5" },
          supervisionReport: { revision: 3, state: "healthy" },
        },
        {
          runtimeId: "rt_gone",
          agentId: "a_beta",
          sessionId: "ses_gone",
          daemonEpoch: "daemon-boot-1",
          status: "running",
          state: "running",
          startedAt: 1_700_000_002_000,
          updatedAt: 1_700_000_050_000,
          incarnation: 1,
          incarnationRevision: 1,
        },
      ],
    });
    expect(boot1.epochChanged).toBe(false); // first hydration sets daemonBootId without a prior-boot diff
    expect(await waiter).toBe(true);
    expect(store.hydrated).toBe(true);

    // Stale supervision/model revisions must NOT regress RAM state.
    const staleSup = store.updateSupervisionReport({
      agentId: "a_alpha",
      runtimeId: "rt_stay",
      supervisionReport: { revision: 2, state: "stale-supervision" },
    });
    expect(staleSup).toBe(false);

    const stayBefore = store.getRuntimes({ includeStopped: true }).find((r) => r.runtimeId === "rt_stay");
    expect(stayBefore?.startedAt).toBe(1_700_000_001_000);
    expect((stayBefore?.modelReport as unknown as { model?: string } | undefined)?.model).toBe("gpt-5");
    expect((stayBefore?.supervisionReport as unknown as { state?: string } | undefined)?.state).toBe("healthy");

    // Newer daemonBootId reconnect while gatewayBootId stays unchanged: rt_gone is marked stopped & emitted to ring!
    const emitted: Array<{ topic: string; data: Record<string, unknown> }> = [];
    const unsub = store.subscribeDeltas((d) => emitted.push({ topic: d.topic, data: d.data }));
    const boot2 = store.applyBootstrapSnapshot({
      daemonBootId: "daemon-boot-2",
      capturedAt: 2500,
      agents: [
        {
          agentId: "a_alpha",
          name: "alpha",
          project: "core",
          harness: "codex",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
        {
          agentId: "a_beta",
          name: "beta",
          project: "core",
          harness: "codex",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
      ],
      runtimes: [
        {
          runtimeId: "rt_stay",
          agentId: "a_alpha",
          sessionId: "ses_stay",
          daemonEpoch: "daemon-boot-2",
          status: "running",
          state: "running",
          startedAt: 1_700_000_001_000,
          updatedAt: 1_700_000_060_000,
          incarnation: 2,
          incarnationRevision: 2,
        },
      ],
    });
    unsub();

    expect(store.gatewayBootId).toBe("gw-boot-1");
    expect(boot2.epochChanged).toBe(true);
    expect(boot2.stoppedRuntimeIds).toEqual(["rt_gone"]);
    expect(
      emitted.some((d) => d.topic === "now.agent.status" && d.data.agentId === "a_beta" && d.data.activeRuntimeId === null),
    ).toBe(true);
    expect(
      emitted.some(
        (d) =>
          d.topic === "now.agent.lifecycle" &&
          (d.data.incarnation as { id?: string } | undefined)?.id === "rt_gone" &&
          d.data.detail === "daemon_restarted" &&
          d.data.phase === "stopped",
      ),
    ).toBe(true);
    const rtGone = store.getRuntimes({ includeStopped: true }).find((r) => r.runtimeId === "rt_gone");
    expect(rtGone?.active).toBe(false);
    expect(rtGone?.presence).toBe("offline");
    expect(rtGone?.startedAt).toBe(1_700_000_002_000);

    // Verify canonicalRuntimes SQLite fallback returns true started_at (and 0 if missing, NEVER updated_at)
    // AND switches seamlessly to RAM NowStore when hydrated.
    const db = await testDb();
    await db.execute({
      sql: `INSERT INTO identities (agent_id, name, owner, metadata_json, updated_at)
            VALUES ('a_alpha', 'alpha', 'alice', '{"project":"core"}', 5000)`,
      args: [],
    });
    await db.execute({
      sql: `INSERT INTO runtime_descriptors (runtime_id, agent_id, session_id, harness, mode, status, started_at, updated_at)
            VALUES ('rt_db_only', 'a_alpha', 'ses_db', 'codex', 'headless', 'running', NULL, 999999)`,
      args: [],
    });
    const unhydratedStore = createGatewayNowStore({ gatewayBootId: "gw-unhydrated" });
    const sqliteRuntimes = await canonicalRuntimes(db, { nowStore: unhydratedStore });
    expect(sqliteRuntimes).toHaveLength(1);
    expect(sqliteRuntimes[0]?.startedAt).toBe(0); // never updated_at (999999)!
    await db.execute({
      sql: "UPDATE runtime_descriptors SET started_at = 1700000123000 WHERE runtime_id = 'rt_db_only'",
      args: [],
    });
    const sqliteWithStartedAt = await canonicalRuntimes(db, { nowStore: unhydratedStore });
    expect(sqliteWithStartedAt[0]?.startedAt).toBe(1_700_000_123_000);

    // When hydrated, canonicalRuntimes reads synchronously from RAM NowStore.
    const ramRuntimes = await canonicalRuntimes(db, { nowStore: store });
    expect(ramRuntimes.map((r) => r.runtimeId)).toEqual(["rt_stay"]);
    expect(ramRuntimes[0]?.startedAt).toBe(1_700_000_001_000);
  });

  it("enforces 2048-delta ring cap, 4 MB payload budget with shared refs, and topicHeadSeq zero-false-gap for quiet topics", () => {
    const store = createGatewayNowStore({ gatewayBootId: "gw-ring-1" });
    store.applyBootstrapSnapshot({
      daemonBootId: "d-1",
      capturedAt: 100,
      agents: [{ agentId: "a_1", name: "agent-1", state: "active", status: "online" }],
      runtimes: [{ runtimeId: "r_1", agentId: "a_1", sessionId: "s_1", status: "running", startedAt: 100 }],
    });

    // Emit one delta on quiet topic `now.session.model` at seq = quietSeq.
    const quietDelta = store.recordSessionModel({
      agentId: "a_1",
      runtimeId: "r_1",
      sessionId: "s_1",
      modelReport: { reportRevision: 1, model: "claude-sonnet" },
    });
    expect(quietDelta).toBeDefined();
    const quietSeq = quietDelta!.liveSeq;

    // Overflow the 2,048-delta ring with 2,060 `now.agent.status` deltas via `presence.changed`.
    for (let i = 0; i < 2060; i++) {
      store.applyClassAProjectionEvent({
        kind: "presence.changed",
        occurredAt: 1000 + i,
        payload: { agentId: "a_1", runtimeId: "r_1", presence: i % 2 === 0 ? "busy" : "online" },
      });
    }
    const stats = store.stats();
    expect(stats.ringSize).toBe(2048);
    expect(stats.ringFloorSeq).toBeGreaterThan(quietSeq);

    const adminCaller: GatewayCallerIdentity = {
      agentId: "u_admin",
      name: "admin",
      project: "default",
      kind: Kind.Human,
      tier: Tier.Admin,
    };

    // Quiet topic `now.session.model` has topicHeadSeq === quietSeq, so resuming at quietSeq returns ZERO false gap!
    const quietResume = store.resolveSubscription("now.session.model", "gw-ring-1", quietSeq, adminCaller);
    expect(quietResume).toEqual({
      kind: "deltas",
      resumed: true,
      streamEpoch: "gw-ring-1",
      afterSeq: quietSeq,
      currentSeq: store.liveSeq,
      deltas: [],
    });

    // Active topic `now.agent.status` with afterSeq below ringFloorSeq AND < topicHeadSeq returns `ring_evicted` gap + snapshot.
    const activeEvicted = store.resolveSubscription("now.agent.status", "gw-ring-1", quietSeq, adminCaller);
    expect(activeEvicted.kind).toBe("gap");
    if (activeEvicted.kind === "gap") {
      expect(activeEvicted.reason).toBe("ring_evicted");
      expect(activeEvicted.snapshotItems.length).toBe(1);
    }

    // Mismatched streamEpoch and ahead_of_head return explicit gaps.
    const wrongEpoch = store.resolveSubscription("now.agent.status", "gw-other", store.liveSeq, adminCaller);
    expect(wrongEpoch.kind).toBe("gap");
    if (wrongEpoch.kind === "gap") expect(wrongEpoch.reason).toBe("epoch_changed");

    const ahead = store.resolveSubscription("now.agent.status", "gw-ring-1", store.liveSeq + 50, adminCaller);
    expect(ahead.kind).toBe("gap");
    if (ahead.kind === "gap") expect(ahead.reason).toBe("ahead_of_head");

    // Byte-budget eviction + shared immutable catalog refs.
    const byteBounded = createGatewayNowStore({
      gatewayBootId: "gw-bytes",
      maxRingDeltas: 2048,
      maxRingBytes: 4 * 1024 * 1024,
    });
    const sharedCatalog = { commands: Array.from({ length: 100 }, (_, idx) => `cmd-${idx}`) };
    for (let i = 0; i < 6; i++) {
      byteBounded.recordAgentLifecycle({
        agentId: "a_big",
        runtimeId: "r_big",
        sessionId: "s_big",
        phase: "starting",
        detail: "x".repeat(900_000),
        modelCatalog: sharedCatalog,
      });
    }
    expect(byteBounded.stats().ringBytes).toBeLessThanOrEqual(4 * 1024 * 1024);
    expect(byteBounded.stats().ringSize).toBeLessThan(6);
  });

  it("tracks durable_events_stats independently of other large tables, prunes by 64 MB / age / obligation guard, and stops Class A churn", async () => {
    const db = await testDb();
    const meta = await getDurableQueueMeta(db);
    expect(meta.durableEpoch).toBeTruthy();
    expect(meta.durableFloorSeq).toBe(0);

    // Bloat an unrelated table > 120 KB while durable_events stays < 1 KB:
    // verify `durable_events_stats.payload_bytes` only tracks `durable_events` so pruning does NOT trigger!
    await db.execute("CREATE TABLE unrelated_bloat (id INTEGER PRIMARY KEY, body TEXT)");
    await db.execute({
      sql: "INSERT INTO unrelated_bloat (body) VALUES (?)",
      args: ["b".repeat(120_000)],
    });

    const tx = await db.transaction("write");
    const first = await insertDurableEvent(tx, {
      eventId: "grant:1",
      daemonEpoch: "d-1",
      seq: 1,
      kind: "grant.audit",
      occurredAt: 1_000,
      payload: { agentId: "a_1", granteeActorId: "u_bravo", action: "granted" },
    });
    const second = await insertDurableEvent(tx, {
      eventId: "grant:2",
      daemonEpoch: "d-1",
      seq: 2,
      kind: "grant.audit",
      occurredAt: 2_000,
      payload: { agentId: "a_1", granteeActorId: "u_carol", action: "granted" },
    });
    await tx.execute({
      sql: `INSERT INTO projection_after_commit_obligations
            (event_id, daemon_epoch, seq, kind, event_json, state, created_at, updated_at)
            VALUES ('grant:1', 'd-1', 1, 'grant.audit', '{}', 'pending', 1000, 1000)`,
      args: [],
    });
    await tx.commit();
    expect(first.seq).toBe(1);
    expect(second.seq).toBe(2);

    const statsBefore = await getDurableEventsStats(db);
    expect(statsBefore.rowCount).toBe(2);
    expect(statsBefore.payloadBytes).toBeLessThan(1000);

    const noopPrune = await pruneDurableEventsBatch(db, {
      cutoffMs: 0,
      maxRows: 50_000,
      maxBytes: 100_000, // unrelated_bloat > 120 KB, durable_events < 1 KB -> 0 deleted!
      batchSize: 100,
      now: 5_000,
    });
    expect(noopPrune.deleted).toBe(0);

    await db.execute("DELETE FROM projection_after_commit_obligations WHERE event_id = 'grant:1'");
    const tx2 = await db.transaction("write");
    await insertDurableEvent(tx2, {
      eventId: "grant:3",
      daemonEpoch: "d-1",
      seq: 3,
      kind: "grant.audit",
      occurredAt: 3_000,
      payload: { blob: "z".repeat(400) },
    });
    await insertDurableEvent(tx2, {
      eventId: "grant:4",
      daemonEpoch: "d-1",
      seq: 4,
      kind: "grant.audit",
      occurredAt: 4_000,
      payload: { blob: "y".repeat(400) },
    });
    await tx2.commit();

    const pruneRes = await pruneDurableEventsBatch(db, {
      cutoffMs: 0,
      maxRows: 50_000,
      maxBytes: 500,
      batchSize: 100,
      now: 6_000,
    });
    expect(pruneRes.deleted).toBeGreaterThanOrEqual(2);
    expect(pruneRes.durableFloorSeq).toBeGreaterThanOrEqual(2);
    const postMeta = await getDurableQueueMeta(db);
    expect(postMeta.durableEpoch).toBe(meta.durableEpoch);

    // Reading before durableFloorSeq returns `pruned` gap!
    const gapRead = await readDurableEventsSince(db, {
      topic: "evt.grant.audit",
      streamEpoch: meta.durableEpoch,
      afterSeq: 1,
    });
    expect(gapRead.gap).toBe("pruned");

    // Verify GatewayProjectionService:
    // - Un-numbered raw.live signals (subscribeRawLive) skip hotCache.append & projection_events (zero SQLite writes)
    // - Numbered Class A projection frames stay strictly FIFO through hotCache alongside Class B (zero sequence_gap)
    //   while still skipping projection_events (skipClassAProjectionEventLog)
    // - Class B message.accepted writes durable_events, runs afterReceipt & onDurableEventCommitted,
    //   and keeps bus_messages.rowid separate from durable_events.seq!
    const hotDir = await mkdtemp(join(tmpdir(), "nexus-t1160-hotcache-"));
    tempDirs.push(hotDir);
    await stopGatewayHotCache().catch(() => {});
    const hotCacheStore = await startGatewayHotCache({ db, rootDir: hotDir });
    const hotCacheAppendSpy = vi.spyOn(hotCacheStore, "append");
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-svc-1" });
    const afterReceipt = vi.fn(async () => "completed" as const);
    const durableNotified: Array<{ topic: string; seq: number }> = [];
    let emitRawLive!: (frame: Record<string, unknown>) => void;
    let emitFrame!: (frame: Record<string, unknown>) => void;
    const acked: number[] = [];

    const service = new GatewayProjectionService(
      db,
      {
        ready: Promise.resolve(),
        close() {},
        subscribeRawLive(handlers) {
          emitRawLive = handlers.onFrame;
          return () => {};
        },
        subscribeProjections(handlers) {
          emitFrame = handlers.onFrame as unknown as (frame: Record<string, unknown>) => void;
          return () => {};
        },
        ackProjection: async ({ throughSeq }) => {
          acked.push(throughSeq);
        },
      },
      undefined,
      {
        nowStore,
        afterReceipt,
        hotCache: hotCacheStore,
        onDurableEventCommitted(ev) {
          durableNotified.push({ topic: ev.topic, seq: ev.seq });
        },
      },
    );
    services.push(service);
    await service.start();

    // 1) Un-numbered raw.live signals skip hotCache.append AND skip projection_events (zero SQLite writes):
    emitRawLive({
      t: "raw.live",
      kind: "identity.upserted",
      occurredAt: 990,
      payload: { agentId: "a_raw", name: "raw-messenger", owner: "alice", status: "online" },
    });
    await waitFor(() => nowStore.getMembers({ includeOffline: true }).some((m) => m.agentId === "a_raw"));
    expect(
      hotCacheAppendSpy.mock.calls.filter(([entry]) => entry.laneKey === "projection"),
    ).toEqual([]);
    expect((await db.execute("SELECT count(*) AS n FROM projection_events")).rows[0]?.n).toBe(0);

    // 2) Numbered Class A & Class B frames on subscribeProjections flow strictly FIFO through hotCache:
    emitFrame({
      t: "projection",
      event: {
        eventId: "id:a_msg",
        daemonEpoch: "d-1",
        seq: 1,
        occurredAt: 1000,
        kind: "identity.upserted",
        version: 1,
        payload: { agentId: "a_msg", name: "messenger", owner: "alice", status: "online" },
      },
    });
    emitFrame({
      t: "projection",
      event: {
        eventId: "rt:r_msg",
        daemonEpoch: "d-1",
        seq: 2,
        occurredAt: 1005,
        kind: "runtime.upserted",
        version: 1,
        payload: { runtimeId: "r_msg", agentId: "a_msg", sessionId: "s_msg", status: "running", startedAt: 1005 },
      },
    });
    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:m_1",
        daemonEpoch: "d-1",
        seq: 3,
        occurredAt: 1010,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_1",
          scope: "dm",
          fromAgentId: "u_alice",
          toAgentId: "a_msg",
          body: "hello phase 2",
        },
      },
    });
    emitFrame({
      t: "projection",
      event: {
        eventId: "pres:1",
        daemonEpoch: "d-1",
        seq: 4,
        occurredAt: 1020,
        kind: "presence.changed",
        version: 1,
        payload: { agentId: "a_msg", runtimeId: "r_msg", presence: "busy" },
      },
    });

    await waitFor(
      () =>
        durableNotified.some((e) => e.topic === "evt.message.accepted")
        && nowStore.getMembers().some((m) => m.agentId === "a_msg" && m.presence === "busy")
        && acked.includes(4),
    );

    expect(
      hotCacheAppendSpy.mock.calls
        .filter(([entry]) => entry.laneKey === "projection")
        .map(([entry]) => entry.eventKind),
    ).toEqual(["identity.upserted", "runtime.upserted", "message.accepted", "presence.changed"]);
    expect((await db.execute("SELECT count(*) AS n FROM projection_gaps")).rows[0]?.n).toBe(0);
    expect(acked).toEqual([1, 2, 3, 4]);
    expect(afterReceipt).toHaveBeenCalledTimes(1);
    expect((await db.execute("SELECT seq, kind FROM projection_events ORDER BY seq")).rows).toEqual([
      { seq: 3, kind: "message.accepted" },
    ]);

    const durableRow = await db.execute("SELECT seq FROM durable_events WHERE event_id = 'msg:m_1'");
    const busRow = await db.execute("SELECT rowid FROM bus_messages WHERE message_id = 'm_1'");
    const durableSeq = Number(durableRow.rows[0]?.seq);
    const busRowId = Number(busRow.rows[0]?.rowid);
    expect(durableSeq).toBe(5);
    expect(busRowId).toBe(1);
    expect(durableSeq).not.toBe(busRowId);
  });

  it("consumes exact 6b6b982b wire frames (hello/ready/bootstrap.snapshot/raw.live/projection+ack) while staying compatible with pre-daemons", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-t1160-relay-"));
    tempDirs.push(dir);
    const sockPath = join(dir, "push.sock");
    process.env.NEXUS_HOME = dir;

    let capturedHello: Record<string, unknown> | undefined;
    const capturedAcks: Array<Record<string, unknown>> = [];
    let activeSocket!: Socket;
    const fixture = await startPushFixture(sockPath, (frame, socket) => {
      activeSocket = socket;
      if (frame.t === "hello") {
        capturedHello = frame;
        writeFramedJson(socket, {
          t: "ready",
          version: 1,
          daemonBootId: "daemon-phase1-boot",
          resume: "store",
          catchupBoundary: true,
          turnObservation: true,
          rawEventQueue: true,
        });
        writeFramedJson(socket, {
          t: "bootstrap.snapshot",
          daemonBootId: "daemon-phase1-boot",
          capturedAt: 3000,
          agents: [
            {
              agentId: "a_relay",
              name: "relay-agent",
              kind: "agent",
              project: "proj-p1",
              defaultHarness: "codex",
              role: "worker",
              tier: "member",
              owner: "Owner",
              ownerProject: "proj-p1",
              ownerSessionId: "s_owner",
              ownerAgentId: "u_owner",
              accessGrants: [
                {
                  principalProject: "proj-p1",
                  principalName: "Triage",
                  principalSessionId: "s_triage",
                  principalAgentId: "u_triage",
                  role: "viewer",
                },
              ],
              disabledAt: null,
              createdAt: 2800,
              agentMetadata: {},
              metadataRevision: 2,
            },
          ],
          runtimes: [
            {
              runtimeId: "rt_relay",
              sessionId: "rt_relay",
              agentId: "a_relay",
              name: "relay-agent",
              kind: "agent",
              harness: "codex",
              mode: "headless",
              backend: null,
              cwd: "/tmp/proj",
              transport: "acp",
              presence: "online",
              active: true,
              paused: false,
              currentWork: "wire-check",
              startedAt: 2900,
              stoppedAt: null,
              lastHeartbeat: 2950,
              nativeResumeKey: null,
              modelReportRevision: 4,
              modelReport: { reportRevision: 4, model: "gpt-5.4" },
              supervisionReport: { revision: 3, state: "healthy" },
              subagents: [{ id: "sub_1", status: "running" }],
            },
            {
              runtimeId: "rt_relay_stopped",
              sessionId: "rt_relay_stopped",
              agentId: "a_relay",
              name: "relay-agent",
              kind: "agent",
              harness: "codex",
              mode: "headless",
              backend: null,
              cwd: "/tmp/proj",
              transport: "acp",
              presence: "offline",
              active: false,
              paused: false,
              currentWork: null,
              startedAt: 2500,
              stoppedAt: 2700,
              lastHeartbeat: 2650,
              nativeResumeKey: null,
              modelReportRevision: 0,
            },
          ],
        });
        writeFramedJson(socket, {
          t: "raw.live",
          eventId: "presence:p1",
          daemonEpoch: "daemon-phase1-boot",
          occurredAt: 3100,
          kind: "presence.changed",
          version: 1,
          payload: { runtimeId: "rt_relay", presence: "busy", paused: true },
        });
        writeFramedJson(socket, {
          t: "raw.live",
          eventId: "subagents:rt_relay:1",
          daemonEpoch: "daemon-phase1-boot",
          occurredAt: 3150,
          kind: "runtime.subagents.changed",
          version: 1,
          payload: { runtimeId: "rt_relay", agentId: "a_relay" },
        });
        writeFramedJson(socket, {
          t: "projection",
          event: {
            eventId: "message:relay-1",
            daemonEpoch: "daemon-phase1-boot",
            seq: 1,
            occurredAt: 3200,
            kind: "message.accepted",
            version: 1,
            payload: {
              messageId: "relay-1",
              scope: "dm",
              fromAgentId: "u_owner",
              toAgentId: "a_relay",
              body: "wire parity",
            },
          },
        });
      } else if (frame.t === "projection.ack") {
        capturedAcks.push(frame);
      }
    });
    fixtures.push(fixture);
    await writeFile(
      join(dir, "gateway-stream-endpoint.json"),
      JSON.stringify({ path: sockPath, token: "token" }),
    );
    resetSharedDaemonPushConnectorForTests();

    const db = await testDb();
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-relay-1" });
    const conn = sharedDaemonPushConnector()!;
    const service = new GatewayProjectionService(db, toProjectionConnection(conn), undefined, { nowStore });
    services.push(service);
    await service.start();

    await waitFor(() => nowStore.hydrated && nowStore.getMembers({ includeOffline: true }).length === 1);
    expect(capturedHello?.rawEventQueue).toBe(true);
    expect(conn.rawEventQueueSupported).toBe(true);
    await waitFor(() => nowStore.getMembers().some((m) => m.agentId === "a_relay" && m.presence === "busy"));
    await waitFor(async () => (await getDurableEventsStats(db)).rowCount === 1);
    await waitFor(() => capturedAcks.length >= 1);
    expect(capturedAcks[0]).toEqual({
      t: "projection.ack",
      ack: { daemonEpoch: "daemon-phase1-boot", throughSeq: 1 },
    });
    expect((await db.execute("SELECT count(*) AS n FROM projection_events")).rows[0]?.n).toBe(0);

    // Verify Phase 1 bootstrap metadata + ACL grants + subagents + paused survived even with `agentMetadata: {}`.
    expect(nowStore.getMembers({ project: "proj-p1" })).toHaveLength(1);
    expect(nowStore.getRuntimes({ includeStopped: true })).toHaveLength(2);
    const liveMember = nowStore.getMembers()[0]!;
    expect(liveMember.currentWork).toBe("wire-check");
    expect(liveMember.subagents).toEqual([{ id: "sub_1", status: "running" }]);
    expect(
      nowStore.canObserveSync(
        { agentId: "u_triage", sessionId: "s_triage", name: "Triage", project: "proj-p1", kind: Kind.Human, tier: Tier.Agent },
        { agentId: "a_relay", sessionId: "rt_relay" },
      ),
    ).toBe(true);
    expect(
      nowStore.canObserveSync(
        { agentId: "u_stranger", sessionId: "s_stranger", name: "Stranger", project: "proj-p1", kind: Kind.Human, tier: Tier.Agent },
        { agentId: "a_relay", sessionId: "rt_relay" },
      ),
    ).toBe(false);

    // Also test legacy pre-Phase-1 daemon (no rawEventQueue field in `ready`) stays backward-compatible.
    await service.close();
    resetSharedDaemonPushConnectorForTests();
    activeSocket?.destroy();
    const legacySock = join(dir, "legacy.sock");
    const legacyFixture = await startPushFixture(legacySock, (frame, socket) => {
      if (frame.t === "hello") {
        writeFramedJson(socket, { t: "ready", daemonBootId: "daemon-legacy" });
        writeFramedJson(socket, {
          t: "projection",
          event: {
            eventId: "legacy:id-1",
            daemonEpoch: "daemon-legacy",
            seq: 1,
            occurredAt: 4000,
            kind: "identity.upserted",
            version: 1,
            payload: { agentId: "a_legacy", name: "legacy", state: "active", status: "online" },
          },
        });
      }
    });
    fixtures.push(legacyFixture);
    await writeFile(
      join(dir, "gateway-stream-endpoint.json"),
      JSON.stringify({ path: legacySock, token: "token" }),
    );
    resetSharedDaemonPushConnectorForTests();

    const legacyNow = createGatewayNowStore({ gatewayBootId: "gw-legacy-1" });
    const legacyConn = sharedDaemonPushConnector()!;
    const legacySvc = new GatewayProjectionService(
      db,
      toProjectionConnection(legacyConn),
      undefined,
      { nowStore: legacyNow },
    );
    services.push(legacySvc);
    await legacySvc.start();
    await waitFor(() => legacyNow.getMembers({ includeOffline: true }).some((m) => m.agentId === "a_legacy"));
    expect(legacyConn.rawEventQueueSupported).toBe(false);
  });

  it("streams now.* and evt.* over WS with cached auth, zero per-delta whoami calls, grant invalidation, and strict now.thread.head ACL", async () => {
    const db = await testDb();
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-ws-1" });
    const pushEvents = createGatewayPushEvents();
    nowStore.attachPushEvents(pushEvents);

    nowStore.applyBootstrapSnapshot({
      daemonBootId: "d-ws",
      capturedAt: 1000,
      agents: [
        {
          agentId: "a_bravo",
          name: "bravo",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
      ],
      runtimes: [
        { runtimeId: "rt_bravo", agentId: "a_bravo", sessionId: "ses_bravo", status: "running", startedAt: 1000 },
      ],
    });

    // Thread `t_public` (with Alice as member) vs private DM (only visible to u_alice & a_bravo, NOT u_eve!)
    nowStore.setThreadMembers("t_public", ["u_alice", "alice"]);
    nowStore.recordThreadHeadFromMessage(
      { messageId: "m_pub", scope: "thread", threadId: "t_public", fromAgentId: "u_alice", body: "public hi" },
      1100,
    );
    nowStore.recordThreadHeadFromMessage(
      { messageId: "m_priv", scope: "dm", fromAgentId: "u_alice", toAgentId: "a_bravo", body: "top secret dm" },
      1200,
    );

    const resolveCallerAlice = vi.fn(
      async (): Promise<GatewayCallerIdentity | undefined> => ({
        agentId: "u_alice",
        name: "alice",
        project: "default",
        kind: Kind.Human,
        tier: Tier.Agent,
      }),
    );

    const aliceSocket = new FakeSocket();
    const handleAlice = handleWs(
      aliceSocket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer alice" } }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents,
        resolveCaller: resolveCallerAlice,
      },
    );

    // Initial subscribe (no streamEpoch) sends full ACL-filtered snapshot + catchup.end.
    aliceSocket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "now.agent.status",
          afterSeq: 0,
        }),
      ),
    );
    aliceSocket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "now.thread.head",
          afterSeq: 0,
        }),
      ),
    );

    await waitFor(
      () => aliceSocket.sent.filter((m) => m.t === "catchup.end").length >= 2,
    );

    // Push 50 live status deltas; resolveCaller must still only be called ONCE (cached!).
    for (let i = 0; i < 50; i++) {
      nowStore.applyClassAProjectionEvent({
        kind: "presence.changed",
        occurredAt: 2000 + i,
        payload: { agentId: "a_bravo", runtimeId: "rt_bravo", presence: i % 2 === 0 ? "busy" : "online" },
      });
    }
    await waitFor(
      () => aliceSocket.sent.filter((m) => m.t === "topic.event" && m.topic === "now.agent.status").length >= 50,
    );
    expect(resolveCallerAlice).toHaveBeenCalledTimes(1);

    const aliceThreadsSnap = aliceSocket.sent.find(
      (m) => m.t === "snapshot" && m.topic === "now.thread.head",
    ) as { items?: Array<Record<string, unknown>> } | undefined;
    expect(aliceThreadsSnap?.items?.map((item) => item.lastMessageId)).toContain("m_priv");

    // Non-participant Eve: must NOT see private DM in snapshot OR live ring delta!
    const eveSocket = new FakeSocket();
    const resolveCallerEve = vi.fn(
      async (): Promise<GatewayCallerIdentity | undefined> => ({
        agentId: "u_eve",
        name: "eve",
        project: "default",
        kind: Kind.Human,
        tier: Tier.Agent,
      }),
    );
    const handleEve = handleWs(
      eveSocket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer eve" } }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents,
        resolveCaller: resolveCallerEve,
      },
    );
    eveSocket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "now.thread.head",
          afterSeq: 0,
        }),
      ),
    );
    eveSocket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "now.session.transcript_head",
          afterSeq: 0,
        }),
      ),
    );

    await waitFor(
      () => eveSocket.sent.filter((m) => m.t === "catchup.end").length >= 2,
    );

    // Grant u_eve observe access to a_bravo -> Eve receives session-private live transcript_head delta.
    nowStore.upsertIdentity(
      {
        agentId: "a_bravo",
        accessGrants: [{ role: "viewer", principalName: "eve", principalAgentId: "u_eve" }],
      },
      3000,
      false,
    );
    nowStore.recordTranscriptHead({
      agentId: "a_bravo",
      sessionId: "ses_bravo",
      latestSeq: 10,
      ts: new Date(3050).toISOString(),
    });
    await waitFor(() =>
      eveSocket.sent.some((m) => m.t === "topic.event" && m.topic === "now.session.transcript_head"),
    );

    // Private DM emitted while Eve is subscribed: must NEVER leak to Eve!
    nowStore.recordThreadHeadFromMessage(
      { messageId: "m_priv_2", scope: "dm", fromAgentId: "u_alice", toAgentId: "a_bravo", body: "secret 2" },
      3100,
    );

    // Revoke Eve's grant & trigger auth invalidation -> Eve's cached caller re-resolves & subsequent transcript_head delta is withheld!
    const sentCountBeforeRevoke = eveSocket.sent.length;
    nowStore.upsertIdentity({ agentId: "a_bravo", accessGrants: [] }, 3200, false);
    nowStore.recordTranscriptHead({
      agentId: "a_bravo",
      sessionId: "ses_bravo",
      latestSeq: 11,
      ts: new Date(3250).toISOString(),
    });

    await waitFor(() => resolveCallerEve.mock.calls.length >= 2);
    await new Promise((resolve) => setTimeout(resolve, 40));
    const eveThreadMsgs = eveSocket.sent.filter(
      (m) => m.topic === "now.thread.head" && JSON.stringify(m).includes("m_priv"),
    );
    expect(eveThreadMsgs).toEqual([]);
    const eveTranscriptAfterRevoke = eveSocket.sent
      .slice(sentCountBeforeRevoke)
      .filter((m) => m.t === "topic.event" && m.topic === "now.session.transcript_head");
    expect(eveTranscriptAfterRevoke).toEqual([]);

    // Also verify `evt.message.accepted` replays persisted durable events with durableEpoch & afterSeq.
    const meta = await getDurableQueueMeta(db);
    const txMsg = await db.transaction("write");
    const msgInsert = await insertDurableEvent(txMsg, {
      eventId: "msg:evt-1",
      daemonEpoch: "d-ws",
      seq: 2,
      kind: "message.accepted",
      occurredAt: 3300,
      payload: { messageId: "evt_1", scope: "thread", threadId: "t_public", fromAgentId: "u_alice", body: "durable event" },
    });
    await txMsg.commit();

    aliceSocket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );
    await waitFor(() =>
      aliceSocket.sent.some(
        (m) => m.t === "topic.event" && m.topic === "evt.message.accepted" && m.seq === msgInsert.seq,
      ),
    );

    handleAlice.close();
    handleEve.close();
  });

  it("paginates durable catch-up past 500 events without truncation and preserves multi-topic currentSeq", async () => {
    const db = await testDb();
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-pag-1" });
    const pushEvents = createGatewayPushEvents();
    nowStore.setThreadMembers("t_bulk", ["u_alice", "alice"]);

    const meta = await getDurableQueueMeta(db);
    const tx = await db.transaction("write");
    for (let i = 1; i <= 525; i++) {
      await insertDurableEvent(tx, {
        eventId: `bulk:msg:${i}`,
        daemonEpoch: "d-bulk",
        seq: i,
        kind: "message.accepted",
        occurredAt: 10_000 + i,
        payload: {
          messageId: `m_bulk_${i}`,
          scope: "thread",
          threadId: "t_bulk",
          fromAgentId: "u_alice",
          body: `msg-${i}`,
        },
      });
    }
    // Trailing events on a different durable topic advance global max(seq) beyond 525.
    for (let i = 526; i <= 530; i++) {
      await insertDurableEvent(tx, {
        eventId: `bulk:del:${i}`,
        daemonEpoch: "d-bulk",
        seq: i,
        kind: "delivery.settled",
        occurredAt: 10_000 + i,
        payload: { recipientAgentId: "u_alice", status: "delivered" },
      });
    }
    await tx.commit();

    const socket = new FakeSocket();
    const handle = handleWs(
      socket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer alice" } }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents,
        caller: {
          agentId: "u_alice",
          name: "alice",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Agent,
        },
      },
    );

    socket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );

    await waitFor(() =>
      socket.sent.some((m) => m.t === "catchup.end" && m.topic === "evt.message.accepted"),
    );

    const acks = socket.sent.filter((m) => m.t === "subscribe.ack" && m.topic === "evt.message.accepted");
    expect(acks).toHaveLength(1);

    const catchupIdx = socket.sent.findIndex((m) => m.t === "catchup.end" && m.topic === "evt.message.accepted");
    const preCatchupEvents = socket.sent
      .slice(0, catchupIdx)
      .filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");

    expect(preCatchupEvents).toHaveLength(525);
    expect(preCatchupEvents.map((m) => Number(m.seq))).toEqual(
      Array.from({ length: 525 }, (_, idx) => idx + 1),
    );
    expect(socket.sent[catchupIdx]).toMatchObject({
      t: "catchup.end",
      topic: "evt.message.accepted",
      streamEpoch: meta.durableEpoch,
      seq: 530,
    });

    handle.close();

    // Also verify small custom page sizes (e.g., 150) paginate identically with 1 ack.
    const pagedSocket = new FakeSocket();
    const pagedHandle = handleWs(
      pagedSocket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer alice" } }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents,
        durableCatchupPageSize: 150,
        caller: {
          agentId: "u_alice",
          name: "alice",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Agent,
        },
      },
    );
    pagedSocket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );
    await waitFor(() =>
      pagedSocket.sent.some((m) => m.t === "catchup.end" && m.topic === "evt.message.accepted"),
    );
    expect(pagedSocket.sent.filter((m) => m.t === "subscribe.ack")).toHaveLength(1);
    const pagedEvents = pagedSocket.sent.filter((m) => m.t === "topic.event");
    expect(pagedEvents).toHaveLength(525);
    expect(pagedEvents.map((m) => Number(m.seq))).toEqual(
      Array.from({ length: 525 }, (_, idx) => idx + 1),
    );
    pagedHandle.close();
  });

  it("eliminates durable subscribe listener registration race during catch-up DB read", async () => {
    const db = await testDb();
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-race-1" });
    const pushEvents = createGatewayPushEvents();
    nowStore.setThreadMembers("t_race", ["u_alice", "alice"]);

    const meta = await getDurableQueueMeta(db);
    const tx1 = await db.transaction("write");
    await insertDurableEvent(tx1, {
      eventId: "race:1",
      daemonEpoch: "d-race",
      seq: 1,
      kind: "message.accepted",
      occurredAt: 1000,
      payload: {
        messageId: "m_race_1",
        scope: "thread",
        threadId: "t_race",
        fromAgentId: "u_alice",
        body: "before-read",
      },
    });
    await tx1.commit();

    let injectedMidRead = false;
    const wrappedDb = {
      execute: async (stmt: Parameters<Client["execute"]>[0]) => {
        const res = await db.execute(stmt);
        const sql = typeof stmt === "string" ? stmt : (stmt as { sql?: string })?.sql ?? "";
        if (!injectedMidRead && sql.includes("FROM durable_events") && sql.includes("ORDER BY seq ASC")) {
          injectedMidRead = true;
          // Commit & notify event seq 2 AFTER the SELECT snapshot was taken, BEFORE catch-up finishes!
          const tx2 = await db.transaction("write");
          const ins2 = await insertDurableEvent(tx2, {
            eventId: "race:2",
            daemonEpoch: "d-race",
            seq: 2,
            kind: "message.accepted",
            occurredAt: 2000,
            payload: {
              messageId: "m_race_2",
              scope: "thread",
              threadId: "t_race",
              fromAgentId: "u_alice",
              body: "during-read-race",
            },
          });
          await tx2.commit();
          notifyDurableEventCommitted({
            seq: ins2.seq,
            durableEpoch: meta.durableEpoch,
            eventId: "race:2",
            daemonEpoch: "d-race",
            daemonSeq: 2,
            topic: "evt.message.accepted",
            kind: "message.accepted",
            occurredAt: 2000,
            payload: {
              messageId: "m_race_2",
              scope: "thread",
              threadId: "t_race",
              fromAgentId: "u_alice",
              body: "during-read-race",
            },
          });
        }
        return res;
      },
    } as unknown as Client;

    const socket = new FakeSocket();
    const handle = handleWs(
      socket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer alice" } }),
      {
        canonicalDb: () => wrappedDb,
        nowStore,
        pushEvents,
        caller: {
          agentId: "u_alice",
          name: "alice",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Agent,
        },
      },
    );

    socket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );

    await waitFor(() =>
      socket.sent.some((m) => m.t === "topic.event" && Number(m.seq) === 2),
    );

    // Emit seq 3 after catch-up completes.
    notifyDurableEventCommitted({
      seq: 3,
      durableEpoch: meta.durableEpoch,
      eventId: "race:3",
      daemonEpoch: "d-race",
      daemonSeq: 3,
      topic: "evt.message.accepted",
      kind: "message.accepted",
      occurredAt: 3000,
      payload: {
        messageId: "m_race_3",
        scope: "thread",
        threadId: "t_race",
        fromAgentId: "u_alice",
        body: "after-catchup",
      },
    });

    await waitFor(() =>
      socket.sent.some((m) => m.t === "topic.event" && Number(m.seq) === 3),
    );

    const eventSeqs = socket.sent
      .filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted")
      .map((m) => Number(m.seq));
    expect(eventSeqs).toEqual([1, 2, 3]);

    handle.close();
  });

  it("enforces observe ACL on now.agent.status snapshots and live deltas for non-admin agents while allowing self, grants, and human admin", async () => {
    const db = await testDb();
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-status-acl-1" });
    const pushEvents = createGatewayPushEvents();

    nowStore.applyBootstrapSnapshot({
      daemonBootId: "d-acl",
      capturedAt: 1000,
      agents: [
        {
          agentId: "agent-a",
          name: "agent-a",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
        {
          agentId: "agent-b",
          name: "agent-b",
          owner: "bravo",
          metadata: { ownerAgentId: "u_bravo", ownerName: "bravo" },
          state: "active",
          status: "online",
        },
        {
          agentId: "agent-granted",
          name: "agent-granted",
          owner: "bravo",
          metadata: { ownerAgentId: "u_bravo", ownerName: "bravo" },
          accessGrants: [{ role: "viewer", principalName: "agent-a", principalAgentId: "agent-a" }],
          state: "active",
          status: "online",
        },
      ],
      runtimes: [
        { runtimeId: "rt-a", agentId: "agent-a", sessionId: "ses-a", status: "running", startedAt: 1000 },
        { runtimeId: "rt-b", agentId: "agent-b", sessionId: "ses-b", status: "running", startedAt: 1000 },
        { runtimeId: "rt-g", agentId: "agent-granted", sessionId: "ses-g", status: "running", startedAt: 1000 },
      ],
    });
    nowStore.syncRemoteAgents([
      {
        node: "node-2",
        agentId: "remote-x",
        qualifiedName: "node-2/remote-x",
        remoteName: "remote-x",
        harness: "codex",
        mode: "headless",
        homePresence: "online",
        presence: "online",
        linkStatus: "connected",
        rosterSynced: true,
        active: true,
        startedAt: 1000,
        updatedAt: 1000,
      },
    ]);

    const agentASocket = new FakeSocket();
    const handleAgentA = handleWs(
      agentASocket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer agent-a" } }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents,
        caller: {
          agentId: "agent-a",
          name: "agent-a",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
        },
      },
    );
    agentASocket.emit(
      "message",
      Buffer.from(JSON.stringify({ t: "subscribe", topic: "now.agent.status", afterSeq: 0 })),
    );
    await waitFor(() =>
      agentASocket.sent.some((m) => m.t === "catchup.end" && m.topic === "now.agent.status"),
    );

    const agentASnap = agentASocket.sent.find(
      (m) => m.t === "snapshot" && m.topic === "now.agent.status",
    ) as { items?: Array<{ agentId?: string }> } | undefined;
    expect(agentASnap?.items?.map((item) => item.agentId).sort()).toEqual(["agent-a", "agent-granted"]);

    // Live presence updates: agent-b must NOT leak, agent-a MUST arrive.
    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 2000,
      payload: { agentId: "agent-b", runtimeId: "rt-b", presence: "busy" },
    });
    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 2001,
      payload: { agentId: "agent-a", runtimeId: "rt-a", presence: "busy" },
    });
    await waitFor(() =>
      agentASocket.sent.some(
        (m) => m.t === "topic.event" && m.topic === "now.agent.status" && (m.data as { agentId?: string })?.agentId === "agent-a",
      ),
    );
    expect(
      agentASocket.sent.some(
        (m) => m.t === "topic.event" && m.topic === "now.agent.status" && (m.data as { agentId?: string })?.agentId === "agent-b",
      ),
    ).toBe(false);

    // Unrestricted human admin sees all local + remote agents.
    const adminSocket = new FakeSocket();
    const handleAdmin = handleWs(
      adminSocket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer admin" } }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents,
        caller: {
          agentId: "u_admin",
          name: "admin",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Admin,
        },
      },
    );
    adminSocket.emit(
      "message",
      Buffer.from(JSON.stringify({ t: "subscribe", topic: "now.agent.status", afterSeq: 0 })),
    );
    await waitFor(() =>
      adminSocket.sent.some((m) => m.t === "catchup.end" && m.topic === "now.agent.status"),
    );
    const adminSnap = adminSocket.sent.find(
      (m) => m.t === "snapshot" && m.topic === "now.agent.status",
    ) as { items?: Array<{ agentId?: string }> } | undefined;
    expect(adminSnap?.items?.map((item) => item.agentId).sort()).toEqual([
      "agent-a",
      "agent-b",
      "agent-granted",
      "remote-x",
    ]);

    handleAgentA.close();
    handleAdmin.close();
  });

  it("enforces devicePrincipal read scope, resource grants, Array scopes, and live grant narrowing on now.* and evt.*", async () => {
    const db = await testDb();
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-dp-1" });
    const pushEvents = createGatewayPushEvents();

    nowStore.applyBootstrapSnapshot({
      daemonBootId: "d-dp",
      capturedAt: 1000,
      agents: [
        {
          agentId: "agent-allowed",
          name: "allowed",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
        {
          agentId: "agent-denied",
          name: "denied",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
        {
          agentId: "agent-ungranted",
          name: "ungranted",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
        {
          agentId: "agent-narrowed",
          name: "narrowed",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
      ],
      runtimes: [
        { runtimeId: "rt-allowed", agentId: "agent-allowed", sessionId: "ses-allowed", status: "running", startedAt: 1000 },
        { runtimeId: "rt-denied", agentId: "agent-denied", sessionId: "ses-denied", status: "running", startedAt: 1000 },
        { runtimeId: "rt-ungranted", agentId: "agent-ungranted", sessionId: "ses-ungranted", status: "running", startedAt: 1000 },
        { runtimeId: "rt-narrowed", agentId: "agent-narrowed", sessionId: "ses-narrowed", status: "running", startedAt: 1000 },
      ],
    });
    nowStore.recordTurnObservation({ agentId: "agent-allowed", sessionId: "ses-allowed", observation: { phase: "running" } });
    nowStore.recordTurnObservation({ agentId: "agent-denied", sessionId: "ses-denied", observation: { phase: "running" } });
    nowStore.recordTurnObservation({ agentId: "agent-ungranted", sessionId: "ses-ungranted", observation: { phase: "running" } });

    nowStore.setThreadMembers("thread-allowed", ["agent-allowed"]);
    nowStore.setThreadMembers("thread-denied", ["agent-denied"]);
    nowStore.setThreadMembers("thread-ungranted", ["agent-ungranted"]);

    nowStore.recordThreadHeadFromMessage(
      { messageId: "th_allowed", scope: "thread", threadId: "thread-allowed", fromAgentId: "agent-allowed", body: "ok" },
      1100,
    );
    nowStore.recordThreadHeadFromMessage(
      { messageId: "th_denied", scope: "thread", threadId: "thread-denied", fromAgentId: "agent-denied", body: "no" },
      1101,
    );
    nowStore.recordThreadHeadFromMessage(
      { messageId: "th_ungranted", scope: "thread", threadId: "thread-ungranted", fromAgentId: "agent-ungranted", body: "no" },
      1102,
    );
    nowStore.recordThreadHeadFromMessage(
      { messageId: "dm_allowed", scope: "dm", fromAgentId: "u_alice", toAgentId: "agent-allowed", body: "ok dm" },
      1103,
    );
    nowStore.recordThreadHeadFromMessage(
      { messageId: "dm_denied", scope: "dm", fromAgentId: "u_alice", toAgentId: "agent-denied", body: "no dm" },
      1104,
    );
    nowStore.recordThreadHeadFromMessage(
      { messageId: "topic_nope", scope: "topic", topic: "general", fromAgentId: "agent-allowed", body: "no topic" },
      1105,
    );

    const meta = await getDurableQueueMeta(db);
    const tx = await db.transaction("write");
    const durableSamples: Array<{ kind: string; payload: Record<string, unknown> }> = [
      { kind: "message.accepted", payload: { messageId: "e_th_ok", scope: "thread", threadId: "thread-allowed", fromAgentId: "agent-allowed", body: "ok" } },
      { kind: "message.accepted", payload: { messageId: "e_th_deny", scope: "thread", threadId: "thread-denied", fromAgentId: "agent-denied", body: "no" } },
      { kind: "message.accepted", payload: { messageId: "e_th_un", scope: "thread", threadId: "thread-ungranted", fromAgentId: "agent-ungranted", body: "no" } },
      { kind: "message.accepted", payload: { messageId: "e_dm_ok", scope: "dm", fromAgentId: "u_alice", toAgentId: "agent-allowed", body: "ok" } },
      { kind: "message.accepted", payload: { messageId: "e_dm_deny", scope: "dm", fromAgentId: "u_alice", toAgentId: "agent-denied", body: "no" } },
      { kind: "delivery.settled", payload: { recipientAgentId: "agent-allowed", recipientSessionId: "ses-allowed", status: "delivered" } },
      { kind: "delivery.settled", payload: { recipientAgentId: "agent-denied", recipientSessionId: "ses-denied", status: "delivered" } },
      { kind: "delivery.settled", payload: { recipientAgentId: "agent-ungranted", recipientSessionId: "ses-ungranted", status: "delivered" } },
      { kind: "notification.emitted", payload: { toAgentId: "agent-allowed", toName: "allowed", title: "ok" } },
      { kind: "notification.emitted", payload: { toAgentId: "agent-denied", toName: "local-operator", title: "no" } },
      { kind: "notification.emitted", payload: { toAgentId: "agent-ungranted", toName: "ungranted", title: "no" } },
      { kind: "identity.lifecycle", payload: { agentId: "agent-allowed", action: "upsert" } },
      { kind: "identity.lifecycle", payload: { agentId: "agent-denied", action: "upsert" } },
      { kind: "thread.membership.changed", payload: { threadId: "thread-allowed", name: "t-ok", members: ["agent-allowed"] } },
      { kind: "thread.membership.changed", payload: { threadId: "thread-denied", name: "t-deny", members: ["agent-denied"] } },
      { kind: "thread.membership.changed", payload: { threadId: "thread-ungranted", name: "t-un", members: ["agent-ungranted"] } },
      { kind: "grant.audit", payload: { agentId: "agent-allowed", accessGrants: [] } },
      { kind: "grant.audit", payload: { agentId: "agent-denied", accessGrants: [] } },
    ];
    for (let i = 0; i < durableSamples.length; i++) {
      await insertDurableEvent(tx, {
        eventId: `dp:${i + 1}`,
        daemonEpoch: "d-dp",
        seq: i + 1,
        kind: durableSamples[i]!.kind,
        occurredAt: 5000 + i,
        payload: durableSamples[i]!.payload,
      });
    }
    await tx.commit();

    const makeDeviceCaller = (
      scopes: Set<string> | string[],
      agentIds: string[] = ["agent-allowed"],
    ): GatewayCallerIdentity =>
      ({
        agentId: "local:default:local-operator",
        name: "local-operator",
        project: "default",
        kind: Kind.Human,
        tier: Tier.Admin, // MUST NOT bypass devicePrincipal grants!
        devicePrincipal: {
          deviceId: "dev_1",
          sessionId: "dses_1",
          keyEpoch: 1,
          policyRevision: 1,
          grantRevision: 1,
          operateExpiresAt: null,
          scopes,
          resources: {
            agentIds,
            denyAgentIds: ["agent-denied"],
            threadIds: ["thread-allowed"],
            denyThreadIds: ["thread-denied"],
            projectIds: [],
          },
        },
      }) as unknown as GatewayCallerIdentity;

    // 1. Direct canObserveSync checks (including sessionId -> agentId resolution and fail-closed on missing/no-read).
    const setCaller = makeDeviceCaller(new Set(["read"]));
    expect(nowStore.canObserveSync(setCaller, { sessionId: "ses-allowed" })).toBe(true);
    expect(nowStore.canObserveSync(setCaller, { sessionId: "ses-denied" })).toBe(false);
    expect(nowStore.canObserveSync(setCaller, { sessionId: "ses-missing" })).toBe(false);
    expect(nowStore.canObserveSync(makeDeviceCaller(new Set(["operate"])), {})).toBe(false);
    expect(nowStore.canObserveSync(makeDeviceCaller(["operate"]), {})).toBe(false);

    // 2. JSON Array scopes ["read"] (from /api/v1/whoami) works identically to Set(["read"]).
    const arrayCaller = makeDeviceCaller(["read"]);
    expect(nowStore.canObserveSync(arrayCaller, { agentId: "agent-allowed" })).toBe(true);
    expect(nowStore.canObserveSync(arrayCaller, { agentId: "agent-denied" })).toBe(false);

    // 3. WS subscription across now.* and all 6 evt.* topics with Set(["read"]).
    const dpSocket = new FakeSocket();
    const dpTopics = [
      "now.agent.status",
      "now.session.turn",
      "now.thread.head",
      "evt.message.accepted",
      "evt.delivery.settled",
      "evt.notification.emitted",
      "evt.identity.lifecycle",
      "evt.thread.membership",
      "evt.grant.audit",
    ];
    const handleDp = handleWs(
      dpSocket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer dp" } }),
      { canonicalDb: () => db, nowStore, pushEvents, caller: setCaller },
    );
    for (const topic of dpTopics) {
      dpSocket.emit(
        "message",
        Buffer.from(
          JSON.stringify({
            t: "subscribe",
            topic,
            ...(topic.startsWith("evt.") ? { streamEpoch: meta.durableEpoch } : {}),
            afterSeq: 0,
          }),
        ),
      );
    }
    await waitFor(
      () => dpSocket.sent.filter((m) => m.t === "catchup.end").length >= dpTopics.length,
    );

    const snapIds = (topic: string) =>
      ((dpSocket.sent.find((m) => m.t === "snapshot" && m.topic === topic)?.items ?? []) as Array<Record<string, unknown>>);
    expect(snapIds("now.agent.status").map((i) => i.agentId)).toEqual(["agent-allowed"]);
    expect(snapIds("now.session.turn").map((i) => i.agentId)).toEqual(["agent-allowed"]);
    expect(snapIds("now.thread.head").map((i) => i.lastMessageId).sort()).toEqual(["dm_allowed", "th_allowed"]);

    const evtData = (topic: string) =>
      dpSocket.sent
        .filter((m) => m.t === "topic.event" && m.topic === topic)
        .map((m) => m.data as Record<string, unknown>);
    expect(evtData("evt.message.accepted").map((d) => d.messageId).sort()).toEqual(["e_dm_ok", "e_th_ok"]);
    expect(evtData("evt.delivery.settled").map((d) => d.recipientAgentId)).toEqual(["agent-allowed"]);
    expect(evtData("evt.notification.emitted").map((d) => d.toAgentId)).toEqual(["agent-allowed"]);
    expect(evtData("evt.identity.lifecycle").map((d) => d.agentId)).toEqual(["agent-allowed"]);
    expect(evtData("evt.thread.membership").map((d) => d.threadId)).toEqual(["thread-allowed"]);
    expect(evtData("evt.grant.audit").map((d) => d.agentId)).toEqual(["agent-allowed"]);
    handleDp.close();

    // 4. DevicePrincipal WITHOUT "read" scope (both Set(["operate"]) and Array ["operate"]) receives ZERO items/events.
    for (const noReadScopes of [new Set(["operate"]), ["operate"]] as const) {
      const noReadSocket = new FakeSocket();
      const handleNoRead = handleWs(
        noReadSocket,
        new Request("http://localhost/ws", { headers: { authorization: "Bearer dp-noread" } }),
        {
          canonicalDb: () => db,
          nowStore,
          pushEvents,
          caller: makeDeviceCaller(noReadScopes as Set<string> | string[]),
        },
      );
      for (const topic of ["now.agent.status", "now.thread.head", "evt.message.accepted", "evt.notification.emitted"]) {
        noReadSocket.emit(
          "message",
          Buffer.from(
            JSON.stringify({
              t: "subscribe",
              topic,
              ...(topic.startsWith("evt.") ? { streamEpoch: meta.durableEpoch } : {}),
              afterSeq: 0,
            }),
          ),
        );
      }
      await waitFor(() => noReadSocket.sent.filter((m) => m.t === "catchup.end").length >= 4);
      const nonEmptySnaps = noReadSocket.sent.filter(
        (m) => m.t === "snapshot" && Array.isArray(m.items) && m.items.length > 0,
      );
      const anyEvents = noReadSocket.sent.filter((m) => m.t === "topic.event");
      expect(nonEmptySnaps).toEqual([]);
      expect(anyEvents).toEqual([]);
      handleNoRead.close();
    }

    // 5. Live devicePrincipal grant narrowing immediately drops live now.* & evt.* events for removed agent.
    let currentAllowedAgents = ["agent-allowed", "agent-narrowed"];
    const resolveNarrowingCaller = vi.fn(async () =>
      makeDeviceCaller(["read"], currentAllowedAgents),
    );
    const narrowSocket = new FakeSocket();
    const handleNarrow = handleWs(
      narrowSocket,
      new Request("http://localhost/ws", { headers: { authorization: "Bearer dp-narrow" } }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents,
        resolveCaller: resolveNarrowingCaller,
      },
    );
    narrowSocket.emit(
      "message",
      Buffer.from(JSON.stringify({ t: "subscribe", topic: "now.agent.status", afterSeq: 0 })),
    );
    const currentHeadSeq = (await getDurableEventsStats(db)).currentSeq;
    narrowSocket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.delivery.settled",
          streamEpoch: meta.durableEpoch,
          afterSeq: currentHeadSeq,
        }),
      ),
    );
    await waitFor(() => narrowSocket.sent.filter((m) => m.t === "catchup.end").length >= 2);

    // Before narrowing: agent-narrowed live events are delivered.
    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 6000,
      payload: { agentId: "agent-narrowed", runtimeId: "rt-narrowed", presence: "busy" },
    });
    notifyDurableEventCommitted({
      seq: currentHeadSeq + 1,
      durableEpoch: meta.durableEpoch,
      eventId: "narrow:101",
      daemonEpoch: "d-dp",
      daemonSeq: currentHeadSeq + 1,
      topic: "evt.delivery.settled",
      kind: "delivery.settled",
      occurredAt: 6001,
      payload: { recipientAgentId: "agent-narrowed", recipientSessionId: "ses-narrowed", status: "delivered" },
    });
    await waitFor(
      () =>
        narrowSocket.sent.some((m) => m.t === "topic.event" && m.topic === "now.agent.status" && (m.data as { agentId?: string })?.agentId === "agent-narrowed")
        && narrowSocket.sent.some((m) => m.t === "topic.event" && m.topic === "evt.delivery.settled" && Number(m.seq) === currentHeadSeq + 1),
    );

    // Narrow devicePrincipal grant to remove `agent-narrowed` and bump authRevision.
    const sentBeforeNarrow = narrowSocket.sent.length;
    currentAllowedAgents = ["agent-allowed"];
    nowStore.bumpAuthRevision("device_grant_narrowed");

    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 6100,
      payload: { agentId: "agent-narrowed", runtimeId: "rt-narrowed", presence: "idle" },
    });
    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 6101,
      payload: { agentId: "agent-allowed", runtimeId: "rt-allowed", presence: "busy" },
    });
    notifyDurableEventCommitted({
      seq: currentHeadSeq + 2,
      durableEpoch: meta.durableEpoch,
      eventId: "narrow:102",
      daemonEpoch: "d-dp",
      daemonSeq: currentHeadSeq + 2,
      topic: "evt.delivery.settled",
      kind: "delivery.settled",
      occurredAt: 6102,
      payload: { recipientAgentId: "agent-narrowed", recipientSessionId: "ses-narrowed", status: "delivered" },
    });
    notifyDurableEventCommitted({
      seq: currentHeadSeq + 3,
      durableEpoch: meta.durableEpoch,
      eventId: "narrow:103",
      daemonEpoch: "d-dp",
      daemonSeq: currentHeadSeq + 3,
      topic: "evt.delivery.settled",
      kind: "delivery.settled",
      occurredAt: 6103,
      payload: { recipientAgentId: "agent-allowed", recipientSessionId: "ses-allowed", status: "delivered" },
    });

    await waitFor(
      () =>
        narrowSocket.sent.slice(sentBeforeNarrow).some((m) => m.t === "topic.event" && m.topic === "now.agent.status" && (m.data as { agentId?: string })?.agentId === "agent-allowed")
        && narrowSocket.sent.slice(sentBeforeNarrow).some((m) => m.t === "topic.event" && m.topic === "evt.delivery.settled" && Number(m.seq) === currentHeadSeq + 3),
    );
    const afterNarrowEvents = narrowSocket.sent.slice(sentBeforeNarrow);
    expect(
      afterNarrowEvents.some(
        (m) => m.t === "topic.event" && JSON.stringify(m.data).includes("agent-narrowed"),
      ),
    ).toBe(false);

    handleNarrow.close();
  });

  it("P1: enforceDeviceResources invalidates #cachedCaller on live grant narrowing without nowStore authRevision bump", async () => {
    const db = await testDb();
    const meta = await getDurableQueueMeta(db);
    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-dp-enforce-1" });
    nowStore.applyBootstrapSnapshot({
      daemonBootId: "d-enf",
      capturedAt: 1000,
      agents: [
        {
          agentId: "agent-allowed",
          name: "allowed",
          owner: "owner",
          metadata: { ownerAgentId: "u_owner", ownerName: "owner" },
          state: "active",
          status: "online",
        },
        {
          agentId: "agent-narrowed",
          name: "narrowed",
          owner: "owner",
          metadata: { ownerAgentId: "u_owner", ownerName: "owner" },
          state: "active",
          status: "online",
        },
      ],
      runtimes: [
        { runtimeId: "rt-allowed", agentId: "agent-allowed", sessionId: "ses-allowed", status: "running", startedAt: 1000 },
        { runtimeId: "rt-narrowed", agentId: "agent-narrowed", sessionId: "ses-narrowed", status: "running", startedAt: 1000 },
      ],
    });

    const hub = new DeviceSessionHub();
    const makePrincipal = (agentIds: string[], grantRevision: number): DevicePrincipal => ({
      deviceId: "dev-live-narrow",
      sessionId: "dses-live-narrow",
      scopes: new Set(["read"]),
      resources: {
        agentIds,
        denyAgentIds: [],
        threadIds: [],
        denyThreadIds: [],
        projectIds: [],
        operateActions: [],
      },
      keyEpoch: 1,
      policyRevision: 1,
      grantRevision,
      expiresAt: Date.now() + 60_000,
      idleTimeoutMs: 60_000,
      operateExpiresAt: null,
    });

    let activePrincipal = makePrincipal(["agent-allowed", "agent-narrowed"], 1);
    const makeCaller = (): GatewayCallerIdentity => ({
      agentId: "local:default:local-operator",
      name: "local-operator",
      project: "default",
      kind: Kind.Human,
      tier: Tier.Admin,
      devicePrincipal: activePrincipal,
    });

    const sock = new FakeSocket();
    const handle = handleWs(
      sock,
      new Request("http://localhost/ws", {
        headers: { cookie: "nexus_device_session=nx_dev_live_narrow_token" },
      }),
      {
        canonicalDb: () => db,
        nowStore,
        pushEvents: createGatewayPushEvents(),
        deviceSessionHub: hub,
        resolveDevicePrincipal: async () => ({ kind: "caller", caller: makeCaller() }),
        resolveCaller: async () => makeCaller(),
      } as never,
    );

    await waitFor(() => hub.activeCount("dev-live-narrow") === 1);
    sock.emit("message", Buffer.from(JSON.stringify({ t: "subscribe", topic: "now.agent.status", afterSeq: 0 })));
    sock.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.delivery.settled",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );
    await waitFor(() => sock.sent.filter((m) => m.t === "catchup.end").length >= 2);

    // Populate #cachedCaller with initial grants allowing agent-narrowed.
    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 7000,
      payload: { agentId: "agent-narrowed", runtimeId: "rt-narrowed", presence: "busy" },
    });
    notifyDurableEventCommitted({
      seq: 1,
      durableEpoch: meta.durableEpoch,
      eventId: "enforce:1",
      daemonEpoch: "d-enf",
      daemonSeq: 1,
      topic: "evt.delivery.settled",
      kind: "delivery.settled",
      occurredAt: 7001,
      payload: { recipientAgentId: "agent-narrowed", recipientSessionId: "ses-narrowed", status: "delivered" },
    });
    await waitFor(
      () =>
        sock.sent.some((m) => m.t === "topic.event" && m.topic === "now.agent.status" && (m.data as { agentId?: string })?.agentId === "agent-narrowed")
        && sock.sent.some((m) => m.t === "topic.event" && m.topic === "evt.delivery.settled" && Number(m.seq) === 1),
    );

    // Narrow device grants via DeviceSessionHub WITHOUT bumping nowStore.authRevision.
    const authRevBefore = nowStore.authRevision;
    const sentBeforeNarrow = sock.sent.length;
    activePrincipal = makePrincipal(["agent-allowed"], 2);
    expect(hub.notifyGrantsUpdated("dev-live-narrow", activePrincipal)).toBe(1);
    expect(nowStore.authRevision).toBe(authRevBefore);

    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 7100,
      payload: { agentId: "agent-narrowed", runtimeId: "rt-narrowed", presence: "idle" },
    });
    nowStore.applyClassAProjectionEvent({
      kind: "presence.changed",
      occurredAt: 7101,
      payload: { agentId: "agent-allowed", runtimeId: "rt-allowed", presence: "busy" },
    });
    notifyDurableEventCommitted({
      seq: 2,
      durableEpoch: meta.durableEpoch,
      eventId: "enforce:2",
      daemonEpoch: "d-enf",
      daemonSeq: 2,
      topic: "evt.delivery.settled",
      kind: "delivery.settled",
      occurredAt: 7102,
      payload: { recipientAgentId: "agent-narrowed", recipientSessionId: "ses-narrowed", status: "delivered" },
    });
    notifyDurableEventCommitted({
      seq: 3,
      durableEpoch: meta.durableEpoch,
      eventId: "enforce:3",
      daemonEpoch: "d-enf",
      daemonSeq: 3,
      topic: "evt.delivery.settled",
      kind: "delivery.settled",
      occurredAt: 7103,
      payload: { recipientAgentId: "agent-allowed", recipientSessionId: "ses-allowed", status: "delivered" },
    });

    await waitFor(
      () =>
        sock.sent.slice(sentBeforeNarrow).some((m) => m.t === "topic.event" && m.topic === "now.agent.status" && (m.data as { agentId?: string })?.agentId === "agent-allowed")
        && sock.sent.slice(sentBeforeNarrow).some((m) => m.t === "topic.event" && m.topic === "evt.delivery.settled" && Number(m.seq) === 3),
    );
    const afterNarrow = sock.sent.slice(sentBeforeNarrow);
    expect(
      afterNarrow.some((m) => m.t === "topic.event" && JSON.stringify(m.data).includes("agent-narrowed")),
    ).toBe(false);

    handle.close();
  });

  it("strips legacy-name: prefix when hydrating thread_members into NowStore on restart", async () => {
    const db = await testDb();
    await db.execute({
      sql: "INSERT INTO threads (thread_id, name, created_at, updated_at) VALUES ('t_legacy', 'legacy-room', 1000, 1000)",
      args: [],
    });
    await db.execute({
      sql: "INSERT INTO thread_members (thread_id, agent_id, joined_at, left_at) VALUES ('t_legacy', 'legacy-name:alice', 1000, NULL)",
      args: [],
    });

    const nowStore = createGatewayNowStore({ gatewayBootId: "gw-legacy-tm-1" });
    const service = new GatewayProjectionService(
      db,
      {
        ready: Promise.resolve(),
        close() {},
        subscribeProjections: () => () => {},
        ackProjection: async () => undefined,
      },
      undefined,
      { nowStore },
    );
    services.push(service);
    await service.start();
    await waitFor(() => nowStore.hydrated);

    expect(
      nowStore.canObserveThreadHeadSync(
        {
          agentId: "u_alice",
          name: "alice",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Agent,
        },
        { scope: "thread", threadId: "t_legacy", threadName: "legacy-room" },
      ),
    ).toBe(true);
  });
});
