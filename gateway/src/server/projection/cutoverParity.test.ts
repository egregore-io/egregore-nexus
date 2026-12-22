/**
 * T-1868 Projection & Read Domain Cutover Parity, Restart, Rollback, and Pending-Work Tests.
 *
 * Verifies against a pure cutover DB (ZERO legacy `migrations.ts` tables):
 * 1. Content parity across `identities_directory_v1`, `identities_metadata_v1`,
 *    `core_shared_runtime_status_v1`, `core_shared_sessions_v1`, `core_shared_threads_v1`,
 *    `core_shared_thread_members_v1`, `core_shared_thread_messages_v1`, `core_shared_delivery_v1`,
 *    `gateway_notifications`, and `gateway_notification_reads`.
 * 2. Distinct `runtime_id != session_id` preservation on DB hydration, push events, and canonical reads.
 * 3. Restart & epoch-change idempotency: replayed notifications, messages, and delivery settlements
 *    never duplicate rows or corrupt cursor state.
 * 4. Poison frame quarantine, declared loss-gap cursor advance, and contiguous descriptor bursts.
 * 5. Read-only member reconciliation (`reconcileDurableAgents`) evicting RAM `nowStore` without
 *    mutating authoritative core/identities SQL tables.
 * 6. Pre-cutover pending-work reconciliation: legacy `projection_after_commit_obligations` rows
 *    are drained and settled when present during upgrade, while a fresh cutover DB runs cleanly.
 */

import { createClient, type Client } from "@libsql/client";
import { readFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import {
  canonicalMembers,
  canonicalNotifications,
  canonicalRuntimes,
  canonicalSessionModelReport,
  canonicalThreadHistory,
  canonicalThreads,
} from "../read/canonical";
import {
  bootstrapGatewayCutoverTestDb,
  seedSharedIdentity,
  seedSharedMessage,
  seedSharedRuntime,
  seedSharedThread,
  seedSharedThreadMember,
} from "../read/tests/sharedViewTestSchema";
import { createPluginDbClientAdapter } from "../store/pluginDbClientAdapter";
import {
  GatewayPluginDbError,
  type GatewayPluginDbClient,
  type PluginBatchResult,
  type PluginQueryResult,
  type PluginSqlParam,
  type PluginSqlStatement,
} from "../store/pluginDbClient";
import {
  applyCanonicalProjection,
  commitDescriptorBurst,
  getInMemoryProjectionCursor,
  getInMemoryProjectionGaps,
  getInMemoryProjectionQuarantine,
  readDurableProjectionCursor,
  resetInMemoryProjectionState,
  type CanonicalProjectionEvent,
} from "./apply";
import {
  GatewayStreamDb,
  bindGatewayStreamDb,
} from "../store/streamDb";
import { GatewayProjectionConsumer } from "./consumer";
import { reconcileDurableAgents } from "./reconcileMembers";
import { GatewayProjectionService } from "./service";

describe("projection cutover parity, restart/rollback, and pending-work reconciliation", () => {
  it("hydrates nowStore from authoritative shared views while preserving runtime_id != session_id", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      await seedSharedIdentity(db, {
        agentId: "a_kernel",
        name: "kernel",
        tier: "agent",
        activeSessionId: "s_active_kernel",
        metadata: { project: "nexus", kind: "local.agent", currentWork: "T-1868" },
        updatedAt: 100,
      });
      await seedSharedRuntime(db, {
        runtimeId: "r_live_kernel",
        agentId: "a_kernel",
        sessionId: null, // Core view leaves session_id NULL; must join identities_directory_v1
        harness: "claude",
        mode: "headed",
        backend: "mux",
        cwd: "/work/nexus",
        status: "online",
        startedAt: 50,
        updatedAt: 100,
      });
      await seedSharedThread(db, { threadId: "t_eng", name: "eng", createdAt: 10, updatedAt: 20 });
      await seedSharedThreadMember(db, { threadId: "t_eng", agentId: "a_kernel", joinedAt: 10 });

      const nowStore = createGatewayNowStore();
      const service = new GatewayProjectionService(
        db,
        {
          ready: Promise.resolve(),
          close() {},
          subscribeProjections() {
            return () => {};
          },
          ackProjection() {},
        },
        undefined,
        { nowStore },
      );
      try {
        await service.start();
        // Trigger DB fallback hydration (the path used before daemon snapshot arrives)
        await (service as unknown as { hydrateNowStoreFromDbFallback(): Promise<void> }).hydrateNowStoreFromDbFallback();
        nowStore.markHydrated(true);

        const membersFromViews = await canonicalMembers(db);
        const membersFromRam = await canonicalMembers(db, { nowStore });
        expect(membersFromRam).toEqual(membersFromViews);
        expect(membersFromRam[0]).toMatchObject({
          agentId: "a_kernel",
          name: "kernel",
          sessionId: "s_active_kernel",
          presence: "online",
          currentWork: "T-1868",
        });

        const runtimesFromViews = await canonicalRuntimes(db);
        const runtimesFromRam = await canonicalRuntimes(db, { nowStore });
        expect(runtimesFromRam[0]).toMatchObject({
          runtimeId: "r_live_kernel",
          agentId: "a_kernel",
          cwd: "/work/nexus",
          active: true,
        });
        expect(runtimesFromViews[0]).toMatchObject({
          runtimeId: "r_live_kernel",
          agentId: "a_kernel",
          cwd: "/work/nexus",
          active: true,
        });

        expect(await canonicalThreads(db)).toEqual([
          { threadId: "t_eng", name: "eng", members: ["kernel"], lastAt: undefined, latestSeq: 0 },
        ]);
      } finally {
        await service.close();
      }
    } finally {
      db.close();
    }
  });

  it("persists gateway_notifications idempotently across simulated Gateway restart and epoch changes", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-t1868-restart-"));
    const url = `file:${join(root, "gateway.db")}`;
    let db = createClient({ url });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      await seedSharedIdentity(db, { agentId: "a_rover", name: "rover" });

      const notifEvent: CanonicalProjectionEvent = {
        eventId: "notif:m_1",
        daemonEpoch: "epoch-1",
        seq: 1,
        occurredAt: 1_000,
        kind: "notification.emitted",
        version: 1,
        payload: {
          messageId: "m_1",
          fromName: "ci",
          toAgentId: "a_rover",
          summary: "build green",
          body: "all checks passed",
          createdAt: 1_000,
        },
      };

      expect(await applyCanonicalProjection(db, notifEvent)).toBe("applied");
      expect(await applyCanonicalProjection(db, notifEvent)).toBe("duplicate");
      expect(await canonicalNotifications(db, { limit: 10 })).toHaveLength(1);

      // Real Gateway restart: close client, clear volatile state, reopen the same SQLite file.
      resetInMemoryProjectionState(db);
      db.close();
      db = createClient({ url });
      expect(getInMemoryProjectionCursor(db, "daemon")).toBeUndefined();

      // Daemon replays the same notification under a new epoch -> durable SQL check suppresses duplicate!
      const replayed: CanonicalProjectionEvent = {
        ...notifEvent,
        eventId: "notif:m_1:replay",
        daemonEpoch: "epoch-2",
        seq: 1,
      };
      expect(await applyCanonicalProjection(db, replayed)).toBe("duplicate");
      expect(await canonicalNotifications(db, { limit: 10 })).toHaveLength(1);
      expect(getInMemoryProjectionCursor(db, "daemon")).toMatchObject({
        daemonEpoch: "epoch-2",
        throughSeq: 1,
      });

      // Retired epoch-2 frames arriving late after epoch-3 took over are ignored as duplicates.
      expect(await applyCanonicalProjection(db, {
        eventId: "evt:e3:1",
        daemonEpoch: "epoch-3",
        seq: 1,
        occurredAt: 2_000,
        kind: "topic.declared",
        version: 1,
        payload: { topic: "builds" },
      })).toBe("applied");
      expect(await applyCanonicalProjection(db, {
        eventId: "evt:e2:late",
        daemonEpoch: "epoch-2",
        seq: 5,
        occurredAt: 2_001,
        kind: "topic.declared",
        version: 1,
        payload: { topic: "late" },
      })).toBe("duplicate");
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  it("quarantines poison frames, accepts declared loss gaps, and commits descriptor bursts without legacy tables", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      const acks: Array<{ daemonEpoch: string; throughSeq: number }> = [];
      const consumer = new GatewayProjectionConsumer(db, {
        ack: async (ack) => {
          acks.push(ack);
        },
      });

      // 1. Contiguous descriptor burst advances cursor cleanly.
      const committed = await commitDescriptorBurst(
        db,
        [
          {
            eventId: "id:1",
            daemonEpoch: "ep-1",
            seq: 1,
            occurredAt: 10,
            kind: "identity.upserted",
            version: 1,
            payload: { agentId: "a_1", name: "one" },
          },
          {
            eventId: "rt:2",
            daemonEpoch: "ep-1",
            seq: 2,
            occurredAt: 11,
            kind: "runtime.upserted",
            version: 1,
            payload: { runtimeId: "r_1", agentId: "a_1", harness: "claude", active: true },
          },
        ],
        () => {},
      );
      expect(committed).toBe(true);
      expect(getInMemoryProjectionCursor(db, "daemon")?.throughSeq).toBe(2);

      // 2. Malformed payload at seq 3 is quarantined in memory and ACKed so stream doesn't wedge.
      const poison = await consumer.handleFrame({
        t: "projection",
        event: {
          eventId: "bad:3",
          daemonEpoch: "ep-1",
          seq: 3,
          occurredAt: 12,
          kind: "runtime.upserted",
          version: 1,
          payload: { runtimeId: "r_bad" }, // missing required agentId
        },
      });
      expect(poison).toMatchObject({ outcome: "quarantined", throughSeq: 3 });
      expect(getInMemoryProjectionQuarantine(db)).toHaveLength(1);
      expect(acks).toContainEqual({ daemonEpoch: "ep-1", throughSeq: 3 });

      // 3. Declared gap 3..5 advances cursor to 5 and reports lossAccepted.
      const gapOutcome = await consumer.handleFrame({
        t: "projection.gap",
        gap: { daemonEpoch: "ep-1", afterSeq: 3, throughSeq: 5, reason: "ring_evicted" },
      });
      expect(gapOutcome).toMatchObject({ outcome: "gap", lossAccepted: true, throughSeq: 5 });
      expect(getInMemoryProjectionCursor(db, "daemon")?.throughSeq).toBe(5);
      expect(getInMemoryProjectionGaps(db)).toHaveLength(1);
    } finally {
      db.close();
    }
  });

  it("reconciles stale agents read-only from identities_directory_v1 and evicts RAM nowStore without SQL deletes", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      await seedSharedIdentity(db, { agentId: "a_live", name: "live", updatedAt: 100 });
      await seedSharedIdentity(db, { agentId: "a_ghost", name: "ghost", updatedAt: 100 });
      await seedSharedIdentity(db, { agentId: "h_owner", name: "Owner", metadata: { kind: "human", role: "owner" }, updatedAt: 100 });
      await seedSharedIdentity(db, { agentId: "a_fresh", name: "fresh", updatedAt: 2_000 });

      const nowStore = createGatewayNowStore();
      nowStore.upsertIdentity({ agentId: "a_live", name: "live" }, 100, false);
      nowStore.upsertIdentity({ agentId: "a_ghost", name: "ghost" }, 100, false);
      nowStore.markHydrated(true);

      const dropped: string[] = [];
      const result = await reconcileDurableAgents(db, async () => ["a_live"], {
        now: () => 1_000,
        onDropAgent: (agentId) => {
          dropped.push(agentId);
          nowStore.removeIdentity(agentId, 1_000, true);
        },
      });
      expect(result).toEqual({ status: "ok", droppedAgentIds: ["a_ghost"] });
      expect(dropped).toEqual(["a_ghost"]);
      expect(nowStore.getMembers({ includeOffline: true }).map((m) => m.agentId)).toEqual(["a_live"]);
      // Authoritative view table was NOT mutated by Gateway (single writer invariant)
      const viewCount = await db.execute("SELECT COUNT(*) AS n FROM identities_directory_v1");
      expect(Number(viewCount.rows[0]?.n)).toBe(4);
    } finally {
      db.close();
    }
  });

  it("drains pre-cutover pending after-commit obligations during upgrade and runs cleanly on fresh cutover DBs", async () => {
    // Case A: Fresh cutover DB without legacy projection_after_commit_obligations table
    const freshDb = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(freshDb);
      const consumer = new GatewayProjectionConsumer(freshDb, { ack: vi.fn(async () => {}) });
      await expect(consumer.syncDurableObligations()).resolves.toEqual({
        pendingCount: 0,
        failedCount: 0,
        lastFailedErrorClass: null,
        lastFailedAt: null,
      });
      await expect(consumer.drainDurableObligations()).resolves.toEqual({
        pendingCount: 0,
        failedCount: 0,
        lastFailedErrorClass: null,
        lastFailedAt: null,
      });
    } finally {
      freshDb.close();
    }

    // Case B: Upgrade DB still holding a pending pre-cutover obligation row -> drained & settled
    const upgradeDb = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(upgradeDb);
      await seedSharedMessage(upgradeDb, {
        messageId: "m_pending_1",
        kind: "dm",
        fromName: "owner",
        toName: "rover",
        body: "carry over",
        createdAt: 500,
      });
      await upgradeDb.execute(`
        CREATE TABLE projection_after_commit_obligations (
          event_id TEXT PRIMARY KEY,
          daemon_epoch TEXT NOT NULL,
          seq INTEGER NOT NULL,
          kind TEXT NOT NULL,
          message_id TEXT NOT NULL,
          event_json TEXT NOT NULL,
          state TEXT NOT NULL,
          attempts INTEGER NOT NULL DEFAULT 0,
          last_error TEXT,
          created_at INTEGER NOT NULL,
          updated_at INTEGER NOT NULL
        )
      `);
      const pendingEvent: CanonicalProjectionEvent = {
        eventId: "msg:m_pending_1",
        daemonEpoch: "pre-cutover",
        seq: 7,
        occurredAt: 500,
        kind: "message.accepted",
        version: 1,
        payload: { messageId: "m_pending_1", scope: "dm", body: "carry over" },
      };
      await upgradeDb.execute({
        sql: `INSERT INTO gateway_after_commit_obligations
              (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, 500, 500)`,
        args: [pendingEvent.eventId, pendingEvent.daemonEpoch, pendingEvent.seq, pendingEvent.kind, "m_pending_1", JSON.stringify(pendingEvent)],
      });

      const admitted: string[] = [];
      const consumer = new GatewayProjectionConsumer(
        upgradeDb,
        { ack: vi.fn(async () => {}) },
        {
          afterCommit: async (event) => {
            admitted.push(event.eventId);
          },
        },
      );
      const before = await consumer.syncDurableObligations();
      expect(before.pendingCount).toBe(1);
      const after = await consumer.drainDurableObligations();
      expect(after.pendingCount).toBe(0);
      expect(admitted).toEqual(["msg:m_pending_1"]);
    } finally {
      upgradeDb.close();
    }
  });

  it("survives same-epoch Gateway restart after ACK N without expecting seq 1 or stalling on sequence gap", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nx-same-epoch-restart-"));
    const dbUrl = `file:${join(dir, "cutover.db")}`;
    const db1 = createClient({ url: dbUrl });
    try {
      await bootstrapGatewayCutoverTestDb(db1);
      const acks1: Array<{ daemonEpoch: string; throughSeq: number }> = [];
      const consumer1 = new GatewayProjectionConsumer(db1, {
        ack: async (ack) => { acks1.push(ack); },
      });

      for (let seq = 1; seq <= 3; seq += 1) {
        const res = await consumer1.handleFrame({
          t: "projection",
          event: {
            eventId: `notif:${seq}`,
            daemonEpoch: "epoch-same",
            seq,
            occurredAt: 1000 + seq,
            kind: "notification.emitted",
            version: 1,
            payload: {
              messageId: `m_restart_${seq}`,
              body: `body ${seq}`,
              toName: "owner",
              provenance: { from: "ci", kind: "notification", locality: "local" },
            },
          },
        });
        expect(res.outcome).toBe("applied");
      }
      expect(acks1).toEqual([
        { daemonEpoch: "epoch-same", throughSeq: 1 },
        { daemonEpoch: "epoch-same", throughSeq: 2 },
        { daemonEpoch: "epoch-same", throughSeq: 3 },
      ]);
      expect(await readDurableProjectionCursor(db1, "daemon")).toMatchObject({
        daemonEpoch: "epoch-same",
        throughSeq: 3,
      });
    } finally {
      db1.close();
    }

    // Simulate Gateway restart: brand-new Client + fresh consumer (zero WeakMap state).
    // Daemon backlog already popped 1..3 through ACK 3 and immediately sends seq 4.
    const db2 = createClient({ url: dbUrl });
    try {
      const acks2: Array<{ daemonEpoch: string; throughSeq: number }> = [];
      const consumer2 = new GatewayProjectionConsumer(db2, {
        ack: async (ack) => { acks2.push(ack); },
      });
      const res4 = await consumer2.handleFrame({
        t: "projection",
        event: {
          eventId: "notif:4",
          daemonEpoch: "epoch-same",
          seq: 4,
          occurredAt: 1004,
          kind: "notification.emitted",
          version: 1,
          payload: {
            messageId: "m_restart_4",
            body: "body 4",
            toName: "owner",
            provenance: { from: "ci", kind: "notification", locality: "local" },
          },
        },
      });
      expect(res4).toMatchObject({
        outcome: "applied",
        daemonEpoch: "epoch-same",
        throughSeq: 4,
      });
      expect(res4.sequenceGap).toBeUndefined();
      expect(acks2).toEqual([{ daemonEpoch: "epoch-same", throughSeq: 4 }]);
      expect(await readDurableProjectionCursor(db2, "daemon")).toMatchObject({
        daemonEpoch: "epoch-same",
        throughSeq: 4,
      });
      expect(await canonicalNotifications(db2, { limit: 10 })).toHaveLength(4);
    } finally {
      db2.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("retries after transient SQLITE_BUSY without skipping message obligations and fails loudly on missing required tables", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      await seedSharedThread(db, { threadId: "t_alerts", name: "alerts" });
      await db.execute({
        sql: `INSERT INTO gateway_transport_lane_bindings
              (provider, external_chat_id, lane_kind, lane_name, account_id, created_at)
              VALUES ('telegram', 'chat_1', 'thread', 'alerts', '', 100)`,
        args: [],
      });

      let failOnce = true;
      const busyClient = new Proxy(db, {
        get(target, prop) {
          if (prop === "batch") {
            return async (...args: unknown[]) => {
              if (failOnce) {
                failOnce = false;
                const err = new Error("SQLITE_BUSY: database is locked") as Error & { code?: string };
                err.code = "SQLITE_BUSY";
                throw err;
              }
              return (target.batch as (...a: unknown[]) => Promise<unknown>)(...args);
            };
          }
          const value = Reflect.get(target, prop, target) as unknown;
          return typeof value === "function" ? value.bind(target) : value;
        },
      }) as Client;

      const msgEvent: CanonicalProjectionEvent = {
        eventId: "msg:m_retry_1",
        daemonEpoch: "ep-busy",
        seq: 1,
        occurredAt: 200,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_retry_1",
          scope: "thread",
          threadId: "t_alerts",
          toName: "alerts",
          fromName: "owner",
          body: "retry obligation",
          createdAt: 200,
        },
      };

      // First attempt hits SQLITE_BUSY on durable cursor batch -> cursor & in-memory applied set MUST NOT advance.
      await expect(applyCanonicalProjection(busyClient, msgEvent)).rejects.toThrow(/SQLITE_BUSY/);
      expect(await readDurableProjectionCursor(db, "daemon")).toBeUndefined();

      // Clear outbox row from partial attempt to prove retry still re-executes obligations instead of skipping them.
      await db.execute("DELETE FROM gateway_transport_outbox WHERE message_id = 'm_retry_1'");
      expect(await applyCanonicalProjection(busyClient, msgEvent)).toBe("applied");
      expect(await readDurableProjectionCursor(db, "daemon")).toMatchObject({
        daemonEpoch: "ep-busy",
        throughSeq: 1,
      });
      const outbox = await db.execute(
        "SELECT message_id, provider, external_chat_id FROM gateway_transport_outbox WHERE message_id = 'm_retry_1'",
      );
      expect(outbox.rows).toHaveLength(1);

      // Missing required gateway_* table MUST fail loudly (never silently swallowed).
      await db.execute("DROP TABLE gateway_transport_lane_bindings");
      await expect(
        applyCanonicalProjection(db, {
          ...msgEvent,
          eventId: "msg:m_missing_table",
          seq: 2,
          payload: { ...msgEvent.payload as Record<string, unknown>, messageId: "m_missing_table" },
        }),
      ).rejects.toThrow(/no such table/i);
    } finally {
      db.close();
    }
  });

  it("maintains full parity over createPluginDbClientAdapter (plugin.db.batch, zero db.transaction) across reopen", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nx-plugin-adapter-parity-"));
    const sqlitePath = join(dir, "nexus-plugin-parity.db");

    const openSqlitePluginAdapter = (): {
      client: Client;
      batchCalls: number[];
      close: () => void;
    } => {
      const nativeDb = new DatabaseSync(sqlitePath);
      const batchCalls: number[] = [];
      const toSqliteParams = (params?: readonly PluginSqlParam[]): Array<string | number | Uint8Array | null> =>
        (params ?? []).map((p) => (typeof p === "boolean" ? (p ? 1 : 0) : p));

      const fakePluginDb = {
        async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
          const stmt = nativeDb.prepare(sql);
          const rawRows = stmt.all(...toSqliteParams(params)) as Array<Record<string, unknown>>;
          const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
          return {
            columns,
            rows: rawRows.map((row) => columns.map((c) => row[c] ?? null)),
            truncated: false,
          };
        },
        async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
          const res = nativeDb.prepare(sql).run(...toSqliteParams(params));
          const changes = Number(res.changes ?? 0);
          return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
        },
        async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
          batchCalls.push(statements.length);
          const statementChanges: number[] = [];
          nativeDb.exec("BEGIN IMMEDIATE");
          try {
            for (const s of statements) {
              const res = nativeDb.prepare(s.sql).run(...toSqliteParams(s.params));
              statementChanges.push(Number(res.changes ?? 0));
            }
            nativeDb.exec("COMMIT");
          } catch (err) {
            nativeDb.exec("ROLLBACK");
            throw err;
          }
          const totalChanges = statementChanges.reduce((a, b) => a + b, 0);
          return { totalChanges, statementChanges, elapsedMs: 1 };
        },
      } as unknown as GatewayPluginDbClient;

      const rawAdapter = createPluginDbClientAdapter(fakePluginDb);
      // Explicitly verify projection cutover NEVER calls db.transaction().
      const strictAdapter = new Proxy(rawAdapter, {
        get(target, prop) {
          if (prop === "transaction") {
            return () => {
              throw new Error("projection apply must use plugin.db.batch, never db.transaction");
            };
          }
          const value = Reflect.get(target, prop, target) as unknown;
          return typeof value === "function" ? value.bind(target) : value;
        },
      }) as Client;

      return {
        client: strictAdapter,
        batchCalls,
        close: () => {
          rawAdapter.close();
          nativeDb.close();
        },
      };
    };

    const fixtureModelReport = JSON.parse(
      readFileSync(resolve("../core/crates/nexus-contracts/fixtures/runtime.model_report.json"), "utf8"),
    ).modelReport as Record<string, unknown>;
    const fixtureModelRevision = Number(fixtureModelReport.reportRevision);

    const run1 = openSqlitePluginAdapter();
    try {
      await bootstrapGatewayCutoverTestDb(run1.client);
      await seedSharedIdentity(run1.client, {
        agentId: "a_alpha",
        name: "alpha",
        activeSessionId: "s_alpha_1",
      });
      await seedSharedRuntime(run1.client, {
        runtimeId: "r_alpha_1",
        agentId: "a_alpha",
        sessionId: null,
        harness: "claude",
        mode: "headed",
        status: "online",
        modelReportRevision: fixtureModelRevision,
        modelReportJson: JSON.stringify(fixtureModelReport),
      });
      await seedSharedThread(run1.client, { threadId: "t_eng", name: "eng" });
      await seedSharedMessage(run1.client, {
        messageId: "m_t_eng_1",
        kind: "thread",
        threadId: "t_eng",
        fromName: "alpha",
        fromAgentId: "a_alpha",
        toName: "eng",
        body: "adapter thread parity",
        createdAt: 600,
      });

      const acks1: number[] = [];
      const consumer1 = new GatewayProjectionConsumer(run1.client, {
        ack: async (ack) => { acks1.push(ack.throughSeq); },
      });
      const r1 = await consumer1.handleFrame({
        t: "projection",
        event: {
          eventId: "n_adapter_1",
          daemonEpoch: "ep-adapter",
          seq: 1,
          occurredAt: 700,
          kind: "notification.emitted",
          version: 1,
          payload: {
            messageId: "n_adapter_1",
            body: "adapter notif 1",
            toName: "owner",
            provenance: { from: "ci", kind: "notification", locality: "local" },
          },
        },
      });
      expect(r1).toMatchObject({ outcome: "applied", throughSeq: 1 });
      expect(acks1).toEqual([1]);
      expect(run1.batchCalls.length).toBeGreaterThan(0);
    } finally {
      run1.close();
    }

    // Reopen brand-new PluginDbClientAdapter over the same DB file and verify same-epoch resume + cold reads.
    const run2 = openSqlitePluginAdapter();
    try {
      const acks2: number[] = [];
      const consumer2 = new GatewayProjectionConsumer(run2.client, {
        ack: async (ack) => { acks2.push(ack.throughSeq); },
      });
      const r2 = await consumer2.handleFrame({
        t: "projection",
        event: {
          eventId: "n_adapter_2",
          daemonEpoch: "ep-adapter",
          seq: 2,
          occurredAt: 701,
          kind: "notification.emitted",
          version: 1,
          payload: {
            messageId: "n_adapter_2",
            body: "adapter notif 2",
            toName: "owner",
            provenance: { from: "ci", kind: "notification", locality: "local" },
          },
        },
      });
      expect(r2).toMatchObject({ outcome: "applied", daemonEpoch: "ep-adapter", throughSeq: 2 });
      expect(acks2).toEqual([2]);
      expect(await canonicalNotifications(run2.client, { limit: 10 })).toHaveLength(2);
      expect((await canonicalThreadHistory(run2.client, "eng", { limit: 10 })).rows).toMatchObject([
        { messageId: "m_t_eng_1", body: "adapter thread parity" },
      ]);
      const coldReport = await canonicalSessionModelReport(run2.client, {
        agentId: "a_alpha",
        runtimeId: "r_alpha_1",
        sessionId: "s_alpha_1",
      });
      expect(coldReport.report).toEqual(fixtureModelReport);
    } finally {
      run2.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("never quarantines or ACKs valid events on PluginDbClientAdapter rate limits or missing tables, preserves durable receipt obligation + developer events across crash/retry, and audits role changes atomically", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nx-adapter-failure-r3-"));
    const sqlitePath = join(dir, "nexus-r3.db");
    const streamPath = join(dir, "stream.db");
    const streamDb = new GatewayStreamDb({ dbPath: streamPath });

    const openAdapter = (opts: { failBatchOnce?: () => Error } = {}) => {
      const nativeDb = new DatabaseSync(sqlitePath);
      const toSqliteParams = (params?: readonly PluginSqlParam[]): Array<string | number | Uint8Array | null> =>
        (params ?? []).map((p) => (typeof p === "boolean" ? (p ? 1 : 0) : p));
      let failedOnce = false;
      const fakePluginDb = {
        async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
          const stmt = nativeDb.prepare(sql);
          const rawRows = stmt.all(...toSqliteParams(params)) as Array<Record<string, unknown>>;
          const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
          return {
            columns,
            rows: rawRows.map((row) => columns.map((c) => row[c] ?? null)),
            truncated: false,
          };
        },
        async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
          const res = nativeDb.prepare(sql).run(...toSqliteParams(params));
          const changes = Number(res.changes ?? 0);
          return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
        },
        async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
          if (opts.failBatchOnce && !failedOnce) {
            failedOnce = true;
            throw opts.failBatchOnce();
          }
          const statementChanges: number[] = [];
          nativeDb.exec("BEGIN IMMEDIATE");
          try {
            for (const s of statements) {
              const res = nativeDb.prepare(s.sql).run(...toSqliteParams(s.params));
              statementChanges.push(Number(res.changes ?? 0));
            }
            nativeDb.exec("COMMIT");
          } catch (err) {
            nativeDb.exec("ROLLBACK");
            throw err;
          }
          return {
            totalChanges: statementChanges.reduce((a, b) => a + b, 0),
            statementChanges,
            elapsedMs: 1,
          };
        },
      } as unknown as GatewayPluginDbClient;
      const client = createPluginDbClientAdapter(fakePluginDb);
      bindGatewayStreamDb(client, streamDb);
      return { client, close: () => nativeDb.close() };
    };

    try {
      // Seed schema + an identity with initial role 'engineer'.
      const setup = openAdapter();
      try {
        await bootstrapGatewayCutoverTestDb(setup.client);
        await seedSharedIdentity(setup.client, {
          agentId: "a_alpha",
          name: "alpha",
          activeSessionId: "s_alpha",
          metadata: { role: "engineer" },
        });
      } finally {
        setup.close();
      }

      // 1. Plugin DB rate limit on message.accepted: MUST NOT quarantine, MUST NOT advance cursor, MUST NOT ACK.
      //    Developer event appended before cursor commit is idempotent on retry; durable receipt obligation commits atomically.
      const run1 = openAdapter({
        failBatchOnce: () => new GatewayPluginDbError("rate_limited", "plugin.db rate limit exceeded"),
      });
      try {
        const acks: number[] = [];
        const consumer = new GatewayProjectionConsumer(
          run1.client,
          { ack: async (ack) => { acks.push(ack.throughSeq); } },
          { afterCommit: async () => {} },
        );
        const msgFrame = {
          t: "projection" as const,
          event: {
            eventId: "msg:m_dev_r3",
            daemonEpoch: "ep-r3",
            seq: 1,
            occurredAt: 1_780_000_001_000,
            kind: "message.accepted" as const,
            version: 1,
            payload: {
              messageId: "m_dev_r3",
              scope: "thread",
              threadId: "t_eng",
              toName: "eng",
              fromName: "owner",
              body: "survives rate limit",
              createdAt: 1_780_000_001_000,
            },
          },
        };

        await expect(consumer.handleFrame(msgFrame)).rejects.toThrow(/rate limit/i);
        expect(acks).toEqual([]);
        expect(await readDurableProjectionCursor(run1.client, "daemon")).toBeUndefined();
        expect(getInMemoryProjectionQuarantine(run1.client)).toHaveLength(0);
        // Developer event already written before cursor commit.
        expect(streamDb.readDeveloperEvents("sys.message.thread.eng", 0, 10)).toHaveLength(1);

        // Retry after rate limit clears (simulate restart with fresh consumer on same DB).
        const afterCommitEvents: string[] = [];
        const consumerRetry = new GatewayProjectionConsumer(
          run1.client,
          { ack: async (ack) => { acks.push(ack.throughSeq); } },
          { afterCommit: async (ev) => { afterCommitEvents.push(ev.eventId); } },
        );
        const outcome = await consumerRetry.handleFrame(msgFrame);
        expect(outcome).toMatchObject({ outcome: "applied", throughSeq: 1 });
        expect(acks).toEqual([1]);
        expect(afterCommitEvents).toEqual(["msg:m_dev_r3"]);
        // Zero duplicate developer events after retry.
        expect(streamDb.readDeveloperEvents("sys.message.thread.eng", 0, 10)).toHaveLength(1);
        // Durable receipt obligation was inserted atomically and settled cleanly.
        const pendingObligations = await run1.client.execute(
          "SELECT event_id FROM gateway_after_commit_obligations",
        );
        expect(pendingObligations.rows).toHaveLength(0);

        // 2. Role change on identity.metadata.updated audits atomically into gateway_mcp_acl_audit.
        const roleOutcome = await consumerRetry.handleFrame({
          t: "projection",
          event: {
            eventId: "meta:a_alpha:2",
            daemonEpoch: "ep-r3",
            seq: 2,
            occurredAt: 1_780_000_002_000,
            kind: "identity.metadata.updated",
            version: 1,
            payload: {
              agentId: "a_alpha",
              revision: 2,
              metadata: {
                role: "pm",
                nexusAclAudit: {
                  events: [{ kind: "role", revision: 2, actorId: "owner", from: "engineer", to: "pm" }],
                },
              },
            },
          },
        });
        expect(roleOutcome).toMatchObject({ outcome: "applied", throughSeq: 2 });
        const auditRows = await run1.client.execute(
          "SELECT actor, changes_json FROM gateway_mcp_acl_audit",
        );
        expect(auditRows.rows).toHaveLength(1);
        expect(auditRows.rows[0]?.actor).toBe("owner");
        expect(String(auditRows.rows[0]?.changes_json)).toContain('"to":"pm"');

        // 3. Missing required table MUST NOT quarantine or ACK valid events.
        await run1.client.execute("DROP TABLE gateway_notifications");
        await expect(
          consumerRetry.handleFrame({
            t: "projection",
            event: {
              eventId: "notif:missing_tbl",
              daemonEpoch: "ep-r3",
              seq: 3,
              occurredAt: 1_780_000_003_000,
              kind: "notification.emitted",
              version: 1,
              payload: {
                messageId: "notif_missing_tbl",
                body: "must not quarantine",
                toName: "owner",
                provenance: { from: "ci", kind: "notification", locality: "local" },
              },
            },
          }),
        ).rejects.toThrow(/no such table/i);
        expect(getInMemoryProjectionQuarantine(run1.client)).toHaveLength(0);
        expect(await readDurableProjectionCursor(run1.client, "daemon")).toMatchObject({
          throughSeq: 2,
        });
      } finally {
        run1.close();
      }
    } finally {
      streamDb.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("throws loudly on missing required gateway_after_commit_obligations and drains keyset pages past <500 byte truncation and startup failed-obligation retries", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-t1868-r4-obligations-"));
    const sqlitePath = join(dir, "durable.db");
    const streamDb = new GatewayStreamDb({ dbPath: join(dir, "stream.db") });

    const openAdapter = (opts: {
      maxObligationPageRows?: number;
      failFirstObligationSelect?: boolean;
    } = {}) => {
      const nativeDb = new DatabaseSync(sqlitePath);
      const toSqliteParams = (params?: readonly PluginSqlParam[]): Array<string | number | Uint8Array | null> =>
        (params ?? []).map((p) => (typeof p === "boolean" ? (p ? 1 : 0) : p));
      let selectPageCalls = 0;
      let failedOnce = false;
      const fakePluginDb = {
        async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
          if (
            opts.failFirstObligationSelect
            && !failedOnce
            && /FROM\s+gateway_after_commit_obligations/i.test(sql)
            && /ORDER BY created_at,\s*seq,\s*event_id/i.test(sql)
          ) {
            failedOnce = true;
            throw new Error("SQLITE_BUSY: transient startup drain error");
          }
          const stmt = nativeDb.prepare(sql);
          let rawRows = stmt.all(...toSqliteParams(params)) as Array<Record<string, unknown>>;
          let truncated = false;
          if (
            opts.maxObligationPageRows
            && /FROM\s+gateway_after_commit_obligations/i.test(sql)
            && /ORDER BY created_at,\s*seq,\s*event_id/i.test(sql)
          ) {
            selectPageCalls += 1;
            if (rawRows.length > opts.maxObligationPageRows) {
              rawRows = rawRows.slice(0, opts.maxObligationPageRows);
              truncated = true;
            }
          }
          const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
          return {
            columns,
            rows: rawRows.map((row) => columns.map((c) => row[c] ?? null)),
            truncated,
          };
        },
        async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
          const res = nativeDb.prepare(sql).run(...toSqliteParams(params));
          const changes = Number(res.changes ?? 0);
          return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
        },
        async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
          const statementChanges: number[] = [];
          nativeDb.exec("BEGIN IMMEDIATE");
          try {
            for (const s of statements) {
              const res = nativeDb.prepare(s.sql).run(...toSqliteParams(s.params));
              statementChanges.push(Number(res.changes ?? 0));
            }
            nativeDb.exec("COMMIT");
          } catch (err) {
            nativeDb.exec("ROLLBACK");
            throw err;
          }
          return {
            totalChanges: statementChanges.reduce((a, b) => a + b, 0),
            statementChanges,
            elapsedMs: 1,
          };
        },
      } as unknown as GatewayPluginDbClient;
      const client = createPluginDbClientAdapter(fakePluginDb);
      bindGatewayStreamDb(client, streamDb);
      return {
        client,
        getSelectPageCalls: () => selectPageCalls,
        close: () => nativeDb.close(),
      };
    };

    try {
      // 1. Seed 5 durable obligations (3 pending + 2 failed at the tail) and simulate
      // plugin_db.rs 1 MiB page truncation returning at most 2 rows when LIMIT 500 is requested.
      const run1 = openAdapter({ maxObligationPageRows: 2 });
      try {
        await bootstrapGatewayCutoverTestDb(run1.client);
        for (let i = 1; i <= 5; i += 1) {
          const state = i >= 4 ? "failed" : "pending";
          const ev: CanonicalProjectionEvent = {
            eventId: `ev_ob_${i}`,
            daemonEpoch: "ep-r4",
            seq: i,
            occurredAt: 1_780_000_000_000 + i,
            kind: "message.accepted",
            version: 1,
            payload: {
              messageId: `msg_ob_${i}`,
              kind: "dm",
              body: "x".repeat(64),
              provenance: { from: "a_alpha", kind: "agent", locality: "local" },
              to: "a_bravo",
              createdAt: 1_780_000_000_000 + i,
            },
          };
          await run1.client.execute({
            sql: `INSERT INTO gateway_after_commit_obligations (
                    event_id, daemon_epoch, seq, kind, message_id, event_json,
                    state, attempts, last_error, created_at, updated_at
                  ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, NULL, ?, ?)`,
            args: [
              ev.eventId,
              ev.daemonEpoch,
              ev.seq,
              ev.kind,
              `msg_ob_${i}`,
              JSON.stringify(ev),
              state,
              ev.occurredAt,
              ev.occurredAt,
            ],
          });
        }

        const handledIds: string[] = [];
        const consumer = new GatewayProjectionConsumer(
          run1.client,
          { ack: vi.fn() },
          {
            afterCommit: async (ev) => {
              handledIds.push(ev.eventId);
            },
          },
        );
        const drainSummary = await consumer.drainDurableObligations({ includeFailed: true });
        expect(drainSummary.pendingCount).toBe(0);
        expect(drainSummary.failedCount).toBe(0);
        expect(handledIds).toEqual(["ev_ob_1", "ev_ob_2", "ev_ob_3", "ev_ob_4", "ev_ob_5"]);
        expect(run1.getSelectPageCalls()).toBeGreaterThanOrEqual(3);
      } finally {
        run1.close();
      }

      // 2. Startup retry in GatewayProjectionService: seed 1 failed obligation, fail the first
      // startup drain attempt transiently, then verify pump() still drains failed obligations!
      const run2 = openAdapter({ failFirstObligationSelect: true });
      try {
        const retryEv: CanonicalProjectionEvent = {
          eventId: "ev_retry_failed",
          daemonEpoch: "ep-r4",
          seq: 9,
          occurredAt: 1_780_000_009_000,
          kind: "message.accepted",
          version: 1,
          payload: {
            messageId: "msg_retry_failed",
            kind: "dm",
            body: "retry me",
            provenance: { from: "a_alpha", kind: "agent", locality: "local" },
            to: "a_bravo",
            createdAt: 1_780_000_009_000,
          },
        };
        await run2.client.execute({
          sql: `INSERT INTO gateway_after_commit_obligations (
                  event_id, daemon_epoch, seq, kind, message_id, event_json,
                  state, attempts, last_error, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'failed', 1, 'storage_busy', ?, ?)`,
          args: [
            retryEv.eventId,
            retryEv.daemonEpoch,
            retryEv.seq,
            retryEv.kind,
            "msg_retry_failed",
            JSON.stringify(retryEv),
            retryEv.occurredAt,
            retryEv.occurredAt,
          ],
        });

        const retriedIds: string[] = [];
        const service = new GatewayProjectionService(
          run2.client,
          {
            ready: Promise.resolve(),
            close() {},
            subscribeProjections() {
              return () => {};
            },
            ackProjection() {},
          },
          undefined,
          {
            retryInitialDelayMs: 10,
            retryMaxDelayMs: 20,
            reconcileIntervalMs: 60_000,
            enableRetention: false,
            afterReceipt: async (ev) => {
              retriedIds.push(ev.eventId);
            },
          },
        );
        await service.start();
        await new Promise((r) => setTimeout(r, 80));
        await service.close();
        expect(retriedIds).toEqual(["ev_retry_failed"]);

        // 3. Missing REQUIRED gateway_after_commit_obligations must throw loudly (never silently ACK),
        // including on duplicate replay of an already-applied message.accepted event!
        const ackSpy = vi.fn();
        const dupFrame = {
          t: "projection" as const,
          event: {
            eventId: "msg:msg_missing_ob_dup",
            daemonEpoch: "ep-r4",
            seq: 1,
            occurredAt: 1_780_000_010_000,
            kind: "message.accepted" as const,
            version: 1,
            payload: {
              messageId: "msg_missing_ob_dup",
              scope: "dm",
              toName: "bravo",
              fromName: "alpha",
              body: "must fail closed",
              createdAt: 1_780_000_010_000,
            },
          },
        };
        const strictConsumer = new GatewayProjectionConsumer(
          run2.client,
          { ack: ackSpy },
          { afterCommit: async () => {} },
        );
        // First apply commits cursor seq=1 while table exists.
        await strictConsumer.handleFrame(dupFrame);
        expect(ackSpy).toHaveBeenCalledTimes(1);

        // Now drop REQUIRED gateway_after_commit_obligations: sync, drain, duplicate replay, AND
        // fresh apply must ALL throw loudly (never silently ACK!).
        await run2.client.execute("DROP TABLE gateway_after_commit_obligations");
        await expect(strictConsumer.syncDurableObligations()).rejects.toThrow(/no such table/i);
        await expect(strictConsumer.drainDurableObligations()).rejects.toThrow(/no such table/i);
        await expect(strictConsumer.handleFrame(dupFrame)).rejects.toThrow(/no such table/i);
        await expect(
          strictConsumer.handleFrame({
            t: "projection",
            event: {
              ...dupFrame.event,
              eventId: "msg:msg_missing_ob_fresh",
              seq: 2,
              payload: { ...dupFrame.event.payload, messageId: "msg_missing_ob_fresh" },
            },
          }),
        ).rejects.toThrow(/no such table/i);
        expect(ackSpy).toHaveBeenCalledTimes(1);
      } finally {
        run2.close();
      }
    } finally {
      streamDb.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("separates obligation DELETE and UPDATE persistence failures from callback failures on both normal and startup paths without ACKing", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-t1868-r5-obligation-faults-"));
    const sqlitePath = join(dir, "durable.db");
    const streamDb = new GatewayStreamDb({ dbPath: join(dir, "stream.db") });

    const openFaultyAdapter = (faults: {
      failDelete?: () => boolean;
      failUpdate?: () => boolean;
    }) => {
      const nativeDb = new DatabaseSync(sqlitePath);
      const toSqliteParams = (params?: readonly PluginSqlParam[]): Array<string | number | Uint8Array | null> =>
        (params ?? []).map((p) => (typeof p === "boolean" ? (p ? 1 : 0) : p));
      const fakePluginDb = {
        async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
          const stmt = nativeDb.prepare(sql);
          const rawRows = stmt.all(...toSqliteParams(params)) as Array<Record<string, unknown>>;
          const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
          return {
            columns,
            rows: rawRows.map((row) => columns.map((c) => row[c] ?? null)),
            truncated: false,
          };
        },
        async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
          if (/DELETE\s+FROM\s+gateway_after_commit_obligations/i.test(sql) && faults.failDelete?.()) {
            throw new Error("disk I/O error on obligation DELETE");
          }
          if (/UPDATE\s+gateway_after_commit_obligations/i.test(sql) && faults.failUpdate?.()) {
            throw new Error("disk I/O error on obligation UPDATE");
          }
          const res = nativeDb.prepare(sql).run(...toSqliteParams(params));
          const changes = Number(res.changes ?? 0);
          return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
        },
        async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
          const statementChanges: number[] = [];
          nativeDb.exec("BEGIN IMMEDIATE");
          try {
            for (const s of statements) {
              const res = nativeDb.prepare(s.sql).run(...toSqliteParams(s.params));
              statementChanges.push(Number(res.changes ?? 0));
            }
            nativeDb.exec("COMMIT");
          } catch (err) {
            nativeDb.exec("ROLLBACK");
            throw err;
          }
          return {
            totalChanges: statementChanges.reduce((a, b) => a + b, 0),
            statementChanges,
            elapsedMs: 1,
          };
        },
      } as unknown as GatewayPluginDbClient;
      const client = createPluginDbClientAdapter(fakePluginDb);
      bindGatewayStreamDb(client, streamDb);
      return { client, close: () => nativeDb.close() };
    };

    try {
      let failDelete = false;
      let failUpdate = false;
      const run = openFaultyAdapter({
        failDelete: () => failDelete,
        failUpdate: () => failUpdate,
      });
      try {
        await bootstrapGatewayCutoverTestDb(run.client);

        // A. Normal path: callback succeeds, obligation DELETE fails -> MUST NOT classify as callback
        // failure, MUST throw without ACKing, and MUST settle cleanly once fault clears.
        const ackNormalDelete = vi.fn();
        const normalDeleteConsumer = new GatewayProjectionConsumer(
          run.client,
          { ack: ackNormalDelete },
          { afterCommit: async () => {} },
        );
        const frame1 = {
          t: "projection" as const,
          event: {
            eventId: "msg:r5_normal_del",
            daemonEpoch: "ep-r5",
            seq: 1,
            occurredAt: 1_780_000_100_000,
            kind: "message.accepted" as const,
            version: 1,
            payload: {
              messageId: "r5_normal_del",
              scope: "dm",
              toName: "bravo",
              fromName: "alpha",
              body: "normal delete fault",
              createdAt: 1_780_000_100_000,
            },
          },
        };
        failDelete = true;
        await expect(normalDeleteConsumer.handleFrame(frame1)).rejects.toThrow(/obligation DELETE/);
        expect(ackNormalDelete).not.toHaveBeenCalled();
        expect(normalDeleteConsumer.diagnostics().skippedAfterCommit).toBe(0);
        expect((await normalDeleteConsumer.syncDurableObligations()).pendingCount).toBe(1);

        // Fault clears -> retry succeeds and ACKs cleanly.
        failDelete = false;
        await normalDeleteConsumer.handleFrame(frame1);
        expect(ackNormalDelete).toHaveBeenCalledTimes(1);
        expect((await normalDeleteConsumer.syncDurableObligations()).pendingCount).toBe(0);

        // B. Normal path: callback fails non-transiently AND obligation UPDATE fails -> MUST NOT
        // swallow UPDATE error or ACK; MUST throw so caller backs off!
        const ackNormalUpdate = vi.fn();
        const normalUpdateConsumer = new GatewayProjectionConsumer(
          run.client,
          { ack: ackNormalUpdate },
          {
            afterCommit: async () => {
              throw new Error("non-transient callback bug");
            },
          },
        );
        const frame2 = {
          t: "projection" as const,
          event: {
            eventId: "msg:r5_normal_upd",
            daemonEpoch: "ep-r5",
            seq: 2,
            occurredAt: 1_780_000_101_000,
            kind: "message.accepted" as const,
            version: 1,
            payload: {
              messageId: "r5_normal_upd",
              scope: "dm",
              toName: "bravo",
              fromName: "alpha",
              body: "normal update fault",
              createdAt: 1_780_000_101_000,
            },
          },
        };
        failUpdate = true;
        await expect(normalUpdateConsumer.handleFrame(frame2)).rejects.toThrow(/obligation UPDATE/);
        expect(ackNormalUpdate).not.toHaveBeenCalled();
        expect((await normalUpdateConsumer.syncDurableObligations()).pendingCount).toBe(1);

        // C. Startup path (`drainDurableObligations`): fault-inject BOTH DELETE failure (when callback
        // succeeds) AND UPDATE failure (when callback fails non-transiently) -> BOTH must throw and
        // retain pending ownership without misclassifying or swallowing!
        failUpdate = false;
        const startupDeleteConsumer = new GatewayProjectionConsumer(
          run.client,
          { ack: vi.fn() },
          { afterCommit: async () => {} },
        );
        failDelete = true;
        await expect(startupDeleteConsumer.drainDurableObligations({ includeFailed: true })).rejects.toThrow(/obligation DELETE/);
        expect(startupDeleteConsumer.diagnostics().skippedAfterCommit).toBe(0);
        expect((await startupDeleteConsumer.syncDurableObligations()).pendingCount).toBe(1);

        failDelete = false;
        const startupUpdateConsumer = new GatewayProjectionConsumer(
          run.client,
          { ack: vi.fn() },
          {
            afterCommit: async () => {
              throw new Error("startup non-transient callback bug");
            },
          },
        );
        failUpdate = true;
        await expect(startupUpdateConsumer.drainDurableObligations({ includeFailed: true })).rejects.toThrow(/obligation UPDATE/);
        expect((await startupUpdateConsumer.syncDurableObligations()).pendingCount).toBe(1);

        // Once UPDATE succeeds, obligation transitions durably to state='failed'.
        failUpdate = false;
        const failedSummary = await startupUpdateConsumer.drainDurableObligations({ includeFailed: false });
        expect(failedSummary.pendingCount).toBe(0);
        expect(failedSummary.failedCount).toBe(1);
      } finally {
        run.close();
      }
    } finally {
      streamDb.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});
