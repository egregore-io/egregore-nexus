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
import { Kind, Tier } from "@shared/types";
import type { GatewayCallerIdentity } from "../api/http";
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
import { createGatewayNowStore } from "./nowStore.mjs";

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

describe("T-1160 Phase 2 Gateway-primary NowStore, resume ring, and durable_events", () => {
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

    // Quiet topic `now.session.model` has topicHeadSeq === quietSeq, so resuming at quietSeq returns ZERO false gap!
    const quietResume = store.resolveSubscription("now.session.model", "gw-ring-1", quietSeq, undefined);
    expect(quietResume).toEqual({
      kind: "deltas",
      resumed: true,
      streamEpoch: "gw-ring-1",
      afterSeq: quietSeq,
      currentSeq: store.liveSeq,
      deltas: [],
    });

    // Active topic `now.agent.status` with afterSeq below ringFloorSeq AND < topicHeadSeq returns `ring_evicted` gap + snapshot.
    const activeEvicted = store.resolveSubscription("now.agent.status", "gw-ring-1", quietSeq, undefined);
    expect(activeEvicted.kind).toBe("gap");
    if (activeEvicted.kind === "gap") {
      expect(activeEvicted.reason).toBe("ring_evicted");
      expect(activeEvicted.snapshotItems.length).toBe(1);
    }

    // Mismatched streamEpoch and ahead_of_head return explicit gaps.
    const wrongEpoch = store.resolveSubscription("now.agent.status", "gw-other", store.liveSeq, undefined);
    expect(wrongEpoch.kind).toBe("gap");
    if (wrongEpoch.kind === "gap") expect(wrongEpoch.reason).toBe("epoch_changed");

    const ahead = store.resolveSubscription("now.agent.status", "gw-ring-1", store.liveSeq + 50, undefined);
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
      payload: { agentId: "a_1", granteeActorId: "u_bob", action: "granted" },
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
    // - Class A events skip projection_events & skip HotCacheConsumerRunner / hotCache.append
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
    let emitFrame!: (frame: Record<string, unknown>) => void;

    const service = new GatewayProjectionService(
      db,
      {
        ready: Promise.resolve(),
        close() {},
        subscribeProjections(handlers) {
          emitFrame = handlers.onFrame as unknown as (frame: Record<string, unknown>) => void;
          return () => {};
        },
        ackProjection: async () => undefined,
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
        eventId: "pres:1",
        daemonEpoch: "d-1",
        seq: 3,
        occurredAt: 1010,
        kind: "presence.changed",
        version: 1,
        payload: { agentId: "a_msg", runtimeId: "r_msg", presence: "busy" },
      },
    });
    // Wait until Class A presence hits RAM NowStore BEFORE sending Class B message:
    await waitFor(() => nowStore.getMembers().some((m) => m.agentId === "a_msg" && m.presence === "busy"));
    const projectionAppendsBeforeMsg = hotCacheAppendSpy.mock.calls.filter(
      ([entry]) => entry.laneKey === "projection",
    );
    expect(projectionAppendsBeforeMsg).toEqual([]);
    expect((await db.execute("SELECT count(*) AS n FROM projection_events")).rows[0]?.n).toBe(0);

    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:m_1",
        daemonEpoch: "d-1",
        seq: 4,
        occurredAt: 1020,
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

    await waitFor(() => durableNotified.some((e) => e.topic === "evt.message.accepted"));

    expect(
      hotCacheAppendSpy.mock.calls
        .filter(([entry]) => entry.laneKey === "projection")
        .map(([entry]) => entry.eventKind),
    ).toEqual(["message.accepted"]);
    expect(afterReceipt).toHaveBeenCalledTimes(1);
    expect((await db.execute("SELECT seq, kind FROM projection_events ORDER BY seq")).rows).toEqual([
      { seq: 4, kind: "message.accepted" },
    ]);

    const durableRow = await db.execute("SELECT seq FROM durable_events WHERE event_id = 'msg:m_1'");
    const busRow = await db.execute("SELECT rowid FROM bus_messages WHERE message_id = 'm_1'");
    const durableSeq = Number(durableRow.rows[0]?.seq);
    const busRowId = Number(busRow.rows[0]?.rowid);
    expect(durableSeq).toBe(5);
    expect(busRowId).toBe(1);
    expect(durableSeq).not.toBe(busRowId);
  });

  it("consumes exact Phase 1 6b6b982b wire frames (hello/ready/bootstrap.snapshot/raw.live/projection+ack) while staying compatible with pre-Phase-1 daemons", async () => {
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
              owner: "Earl",
              ownerProject: "proj-p1",
              ownerSessionId: "s_earl",
              ownerAgentId: "u_earl",
              accessGrants: [
                {
                  principalProject: "proj-p1",
                  principalName: "Trisha",
                  principalSessionId: "s_trisha",
                  principalAgentId: "u_trisha",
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
              fromAgentId: "u_earl",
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
        { agentId: "u_trisha", sessionId: "s_trisha", name: "Trisha", project: "proj-p1", kind: Kind.Human, tier: Tier.Agent },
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
          agentId: "a_bob",
          name: "bob",
          owner: "alice",
          metadata: { ownerAgentId: "u_alice", ownerName: "alice" },
          state: "active",
          status: "online",
        },
      ],
      runtimes: [
        { runtimeId: "rt_bob", agentId: "a_bob", sessionId: "ses_bob", status: "running", startedAt: 1000 },
      ],
    });

    // Thread `t_public` (with Alice as member) vs private DM (only visible to u_alice & a_bob, NOT u_eve!)
    nowStore.setThreadMembers("t_public", ["u_alice", "alice"]);
    nowStore.recordThreadHeadFromMessage(
      { messageId: "m_pub", scope: "thread", threadId: "t_public", fromAgentId: "u_alice", body: "public hi" },
      1100,
    );
    nowStore.recordThreadHeadFromMessage(
      { messageId: "m_priv", scope: "dm", fromAgentId: "u_alice", toAgentId: "a_bob", body: "top secret dm" },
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
        payload: { agentId: "a_bob", runtimeId: "rt_bob", presence: i % 2 === 0 ? "busy" : "online" },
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

    // Grant u_eve observe access to a_bob -> Eve receives session-private live transcript_head delta.
    nowStore.upsertIdentity(
      {
        agentId: "a_bob",
        accessGrants: [{ role: "viewer", principalName: "eve", principalAgentId: "u_eve" }],
      },
      3000,
      false,
    );
    nowStore.recordTranscriptHead({
      agentId: "a_bob",
      sessionId: "ses_bob",
      latestSeq: 10,
      ts: new Date(3050).toISOString(),
    });
    await waitFor(() =>
      eveSocket.sent.some((m) => m.t === "topic.event" && m.topic === "now.session.transcript_head"),
    );

    // Private DM emitted while Eve is subscribed: must NEVER leak to Eve!
    nowStore.recordThreadHeadFromMessage(
      { messageId: "m_priv_2", scope: "dm", fromAgentId: "u_alice", toAgentId: "a_bob", body: "secret 2" },
      3100,
    );

    // Revoke Eve's grant & trigger auth invalidation -> Eve's cached caller re-resolves & subsequent transcript_head delta is withheld!
    const sentCountBeforeRevoke = eveSocket.sent.length;
    nowStore.upsertIdentity({ agentId: "a_bob", accessGrants: [] }, 3200, false);
    nowStore.recordTranscriptHead({
      agentId: "a_bob",
      sessionId: "ses_bob",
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
});
