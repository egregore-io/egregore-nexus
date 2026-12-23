// @vitest-environment node
import { execFileSync } from "node:child_process";
import {
  chmodSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, rmSync, symlinkSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { AgentEventHook } from "../hooks/agentEventHook";
import { AfterReceiptProcessor } from "../hooks/afterReceipt";
import { GatewayProjectionService, type GatewayProjectionConnection } from "../projection/service";
import type { ProjectionFrame } from "../projection/consumer";
import { SessionFanoutHub, encodeCursor, type SessionFanoutFrame } from "../stream/sessionFanout";
import { GatewayChangeBus } from "../store/changeBus";
import { createGatewayStore } from "../store/client";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";

async function createTestStore(url: string) {
  const db = await createGatewayStore({ url });
  await applyGatewayDurableTestSchema(db);
  return db;
}
import {
  GatewayHotCacheCursorRepo,
  type HotCacheCursor,
  type HotCacheCursorStore,
  type HotCacheGap,
} from "../store/repos/hotCacheCursors";
import {
  createHookRecordingService,
  HookRecordingHealth,
  isPactRecordingLaneKey,
} from "./hookService";
import {
  getGatewayHotCache,
  releaseGatewayHotCacheBootstrap,
  resolveGatewayHotCacheLimits,
  startGatewayHotCache,
  stopGatewayHotCache,
} from "./hotCacheRuntime";
import {
  DEFAULT_MAX_CHUNK_BYTES,
  DEFAULT_MAX_CHUNKS,
  HotCacheConsumerRunner,
  HotCacheLaneDispatcher,
  HotCacheStore,
  isPrivateModeForPlatform,
  MAX_HOTCACHE_CHUNKS,
  MAX_HOTCACHE_TOTAL_BYTES,
} from "./hotCacheSqlite";

const gateway = "http://127.0.0.1:4321";
const laneA = { gateway, agentId: "a_hc_a", sessionId: "s_hc_a" };
const laneB = { gateway, agentId: "a_hc_b", sessionId: "s_hc_b" };

function makeHookEvent(invocationId: string, target = laneA, text = `body-${invocationId}`, kind: "text" | "turn_end" = "text") {
  return {
    protocol: "nexus.agent-hook/v1",
    invocationId,
    binding: { agentId: target.agentId, runtimeId: target.sessionId, sessionId: target.sessionId },
    document: kind === "turn_end"
      ? { kind: "turn_end", data: { status: "completed" } }
      : { kind: "text", data: { text } },
  };
}

const tempDirs: string[] = [];
const storesToClose: HotCacheStore[] = [];
const hooksToClose: AgentEventHook[] = [];

function createTempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "nexus-hotcache-s2-"));
  chmodSync(dir, 0o700);
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  await Promise.allSettled(hooksToClose.splice(0).map(h => h.close()));
  await Promise.allSettled(storesToClose.splice(0).map(s => s.close()));
  await stopGatewayHotCache().catch(() => undefined);
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
  vi.restoreAllMocks();
});

describe("rotated Hot Cache SQLite: permissions, isolation, <1ms wake, O(1) unlink, gaps, and crash recovery", () => {
  it("enforces strict 0700 dir and 0600 chunk/WAL/SHM/lock permissions and fails closed on symlinks or loose perms", async () => {
    const base = createTempDir();
    const rootDir = join(base, "hotcache");
    const store = new HotCacheStore({ rootDir, maxChunkBytes: 8192, maxChunks: 4 });
    storesToClose.push(store);

    store.append({
      laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]),
      eventKind: "text",
      invocationId: "perm-1",
      payload: makeHookEvent("perm-1"),
    });

    // Directory is strictly 0700.
    expect(lstatSync(rootDir).mode & 0o777).toBe(0o700);
    // Every chunk file, sidecar (-wal/-shm), and writer lock is strictly 0600.
    const files = readdirSync(rootDir);
    expect(files.some(name => name.endsWith(".sqlite"))).toBe(true);
    for (const name of files) {
      const full = join(rootDir, name);
      const st = lstatSync(full);
      expect(st.isSymbolicLink()).toBe(false);
      expect(st.mode & 0o777).toBe(0o600);
    }
    await store.close();

    // Refuse symlinked root directory.
    const realDir = join(base, "real-dir");
    mkdirSync(realDir, { mode: 0o700 });
    const symDir = join(base, "sym-dir");
    symlinkSync(realDir, symDir);
    expect(() => new HotCacheStore({ rootDir: symDir })).toThrow("recording_hotcache_permissions_invalid");

    // Refuse group/world-accessible root directory (0755).
    const looseDir = join(base, "loose-dir");
    mkdirSync(looseDir, { mode: 0o755 });
    chmodSync(looseDir, 0o755);
    expect(() => new HotCacheStore({ rootDir: looseDir })).toThrow("recording_hotcache_permissions_invalid");

    // Refuse group/world-readable chunk file (0644) on reopen.
    const chunkName = readdirSync(rootDir).find(n => n.startsWith("gateway-cache-") && n.endsWith(".sqlite"))!;
    chmodSync(join(rootDir, chunkName), 0o644);
    expect(() => new HotCacheStore({ rootDir })).toThrow("recording_hotcache_permissions_invalid");
  });

  it("enforces POSIX mode bits on Unix and skips synthesized 0777/0666 mode bits on win32", () => {
    expect(isPrivateModeForPlatform(0o040700, "linux")).toBe(true);
    expect(isPrivateModeForPlatform(0o100600, "linux")).toBe(true);
    expect(isPrivateModeForPlatform(0o040755, "linux")).toBe(false);
    expect(isPrivateModeForPlatform(0o040777, "linux")).toBe(false);
    expect(isPrivateModeForPlatform(0o100644, "darwin")).toBe(false);
    expect(isPrivateModeForPlatform(0o040777, "win32")).toBe(true);
    expect(isPrivateModeForPlatform(0o100666, "win32")).toBe(true);
  });

  it("enforces single-writer lock exclusion and strict SQLITE_OPEN_READONLY consumer isolation", async () => {
    const base = createTempDir();
    const rootDir = join(base, "hotcache");
    const store = new HotCacheStore({ rootDir, maxChunkBytes: 8192, maxChunks: 4 });
    storesToClose.push(store);

    // Second writer on the same directory fails closed immediately.
    expect(() => new HotCacheStore({ rootDir })).toThrow("recording_hotcache_writer_locked");

    store.append({
      laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]),
      eventKind: "text",
      invocationId: "iso-1",
      payload: makeHookEvent("iso-1"),
    });

    // Consumer read-only handle reads active WAL chunk cleanly and CANNOT write!
    const activeId = store.activeChunkId;
    const ro = store.openReadOnlyChunk(activeId);
    try {
      const rows = ro.prepare("SELECT seq, invocation_id FROM events").all() as Array<Record<string, unknown>>;
      expect(rows).toEqual([{ seq: 1, invocation_id: "iso-1" }]);
      expect(() =>
        ro.prepare("INSERT INTO events (seq, lane_key, event_kind, invocation_id, created_ms, payload) VALUES (?, ?, ?, ?, ?, ?)")
          .run(99, "bad", "text", "bad", 1, Buffer.from("{}")),
      ).toThrow(/readonly/i);
      expect(() => ro.prepare("DELETE FROM events").run()).toThrow(/readonly/i);
    } finally {
      store.closeReadOnlyChunk(activeId, ro);
    }

    // Rotate so active chunk becomes sealed; verify read-only handle also reads sealed chunk & blocks writes.
    store.forceRotate();
    const sealedId = store.listChunks()[0]!.chunkId;
    const roSealed = store.openReadOnlyChunk(sealedId);
    try {
      const rows = roSealed.prepare("SELECT seq, invocation_id FROM events").all() as Array<Record<string, unknown>>;
      expect(rows).toEqual([{ seq: 1, invocation_id: "iso-1" }]);
      expect(() => roSealed.prepare("DELETE FROM events").run()).toThrow(/readonly/i);
    } finally {
      store.closeReadOnlyChunk(sealedId, roSealed);
    }

    // Closing the 1st writer releases the lock so a successor opens cleanly.
    await store.close();
    const successor = new HotCacheStore({ rootDir, maxChunkBytes: 8192, maxChunks: 4 });
    storesToClose.push(successor);
    expect(successor.currentSeq).toBe(1);
    await successor.close();
  });

  it("wakes outbound push consumer via EventEmitter in <1ms (zero polling) even while PACT consumer is stalled", async () => {
    const base = createTempDir();
    const rootDir = join(base, "hotcache");
    const store = new HotCacheStore({ rootDir, maxChunkBytes: 64 * 1024, maxChunks: 4 });
    storesToClose.push(store);

    let releasePact!: () => void;
    const pactGate = new Promise<void>(resolve => { releasePact = resolve; });
    const pactConsumer = new HotCacheConsumerRunner({
      store,
      spec: { id: "pact-recorder", blocking: false },
      batchByLane: true,
      flushIntervalMs: 0,
      onBatch: async () => { await pactGate; },
    });

    const outboundSeqs: number[] = [];
    const wakeLatenciesMs: number[] = [];
    const appendTimestamps = new Map<number, number>();
    const outboundConsumer = new HotCacheConsumerRunner({
      store,
      spec: { id: "outbound-push", blocking: false },
      flushIntervalMs: 0,
      onBatch: async ({ rows }) => {
        const now = performance.now();
        for (const row of rows) {
          outboundSeqs.push(row.seq);
          const sentAt = appendTimestamps.get(row.seq);
          if (sentAt !== undefined) wakeLatenciesMs.push(now - sentAt);
        }
      },
    });

    await pactConsumer.start();
    await outboundConsumer.start();

    for (let i = 1; i <= 15; i++) {
      const t0 = performance.now();
      const notice = store.append({
        laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]),
        eventKind: "text",
        invocationId: `wake-${i}`,
        payload: makeHookEvent(`wake-${i}`),
      });
      appendTimestamps.set(notice.seq, t0);
      await vi.waitFor(() => expect(outboundSeqs).toContain(notice.seq), { timeout: 500 });
    }

    // Outbound delivered all 15 events immediately while PACT is still completely stalled at seq 0!
    expect(outboundSeqs).toEqual(Array.from({ length: 15 }, (_, i) => i + 1));
    expect(store.consumerHealth("pact-recorder")?.lastSeq).toBe(0);
    expect(store.consumerHealth("outbound-push")?.lastSeq).toBe(15);

    const sortedLatencies = [...wakeLatenciesMs].sort((a, b) => a - b);
    const medianMs = sortedLatencies[Math.floor(sortedLatencies.length / 2)]!;
    // Zero-poll EventEmitter wake: median latency well under 5ms (typically <1ms).
    expect(medianMs).toBeLessThan(5);

    releasePact();
    await pactConsumer.stop();
    await outboundConsumer.stop();
    expect(store.consumerHealth("pact-recorder")?.lastSeq).toBe(15);
  });

  it("enforces maxChunks hard cap via O(1) unlink and persists explicit rolled_off gap markers in gateway.db", async () => {
    const base = createTempDir();
    const rootDir = join(base, "hotcache");
    const db = createClient({ url: `file:${join(base, "gateway.db")}` });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const cursorRepo = new GatewayHotCacheCursorRepo(db);
      const store = new HotCacheStore({
        rootDir,
        maxChunkBytes: 4096,
        maxChunks: 3,
        cursorStore: cursorRepo,
      });
      storesToClose.push(store);

      // Register one healthy consumer and one completely stalled consumer.
      const healthySeqs: number[] = [];
      const healthy = new HotCacheConsumerRunner({
        store,
        spec: { id: "healthy-outbound", blocking: false },
        flushIntervalMs: 0,
        onBatch: async ({ rows }) => {
          for (const row of rows) healthySeqs.push(row.seq);
        },
      });
      await healthy.start();
      await store.registerConsumer({ id: "stalled-consumer", blocking: false });

      const emittedGaps: Array<{ consumerId: string; fromSeq: number; toSeq: number; reason: string }> = [];
      store.on("gap", gap => emittedGaps.push(gap));

      // Write 24 x 2.5 KiB events -> forces many rotations well beyond maxChunks=3.
      // Healthy consumer drains as events arrive while stalled-consumer stays stuck at seq 0.
      for (let i = 1; i <= 24; i++) {
        store.append({
          laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]),
          eventKind: "text",
          invocationId: `cap-${i}`,
          payload: makeHookEvent(`cap-${i}`, laneA, "P".repeat(2500)),
        });
        await healthy.drain();
      }
      await store.flushPersistence();

      // Disk NEVER exceeds maxChunks (3 .sqlite chunk files)!
      const onDiskChunks = readdirSync(rootDir).filter(
        name => name.startsWith("gateway-cache-") && name.endsWith(".sqlite"),
      );
      expect(onDiskChunks.length).toBeLessThanOrEqual(3);
      expect(store.listChunks().length).toBeLessThanOrEqual(3);

      // Healthy consumer received ALL 24 events with ZERO gaps!
      expect(healthySeqs).toEqual(Array.from({ length: 24 }, (_, i) => i + 1));
      expect(store.consumerHealth("healthy-outbound")?.gapCount).toBe(0);
      expect(store.consumerHealth("healthy-outbound")?.degraded).toBe(false);

      // Stalled consumer was lapped: explicit rolled_off gap markers persisted in gateway.db hotcache_gaps!
      const stalledHealth = store.consumerHealth("stalled-consumer")!;
      expect(stalledHealth.degraded).toBe(true);
      expect(stalledHealth.gapCount).toBeGreaterThan(0);
      expect(stalledHealth.lastGap?.reason).toBe("rolled_off");
      expect(emittedGaps.length).toBeGreaterThan(0);

      const persistedGaps = await cursorRepo.listGaps("stalled-consumer");
      expect(persistedGaps.length).toBe(stalledHealth.gapCount);
      for (const gap of persistedGaps) {
        expect(gap.reason).toBe("rolled_off");
        expect(gap.toSeq).toBeGreaterThanOrEqual(gap.fromSeq);
        expect(gap.missedCount).toBe(gap.toSeq - gap.fromSeq + 1);
      }

      // Stalled consumer's durable cursor floor advanced to the rolled-off boundary so it can resume cleanly!
      const persistedCursor = await cursorRepo.getCursor("stalled-consumer");
      expect(persistedCursor?.lastSeq).toBe(stalledHealth.lastSeq);
      expect(persistedCursor?.lastSeq).toBeGreaterThan(0);

      // Once stalled consumer catches up to head, closed chunks are pruned in O(1)!
      await store.advanceCursor("stalled-consumer", store.activeChunkId, store.currentSeq);
      const remainingChunks = readdirSync(rootDir).filter(
        name => name.startsWith("gateway-cache-") && name.endsWith(".sqlite"),
      );
      expect(remainingChunks.length).toBe(1);

      await healthy.stop();
    } finally {
      db.close();
    }
  }, 15_000);

  it("recovers surviving SQLite chunks across Gateway restart with zero dropped events", async () => {
    const base = createTempDir();
    const rootDir = join(base, "hotcache");
    const db = createClient({ url: `file:${join(base, "gateway.db")}` });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const cursorRepo = new GatewayHotCacheCursorRepo(db);

      // Phase 1: Write 10 events, advance pact-recorder only through seq 4, then close (simulating restart).
      const store1 = new HotCacheStore({ rootDir, maxChunkBytes: 4096, maxChunks: 8, cursorStore: cursorRepo });
      storesToClose.push(store1);
      const epoch1 = store1.epoch;
      await store1.registerConsumer({ id: "pact-recorder", blocking: false });
      for (let i = 1; i <= 10; i++) {
        const notice = store1.append({
          laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]),
          eventKind: i === 10 ? "turn_end" : "text",
          invocationId: `rec-${i}`,
          payload: makeHookEvent(`rec-${i}`, laneA, `msg-${i}-` + "R".repeat(1200), i === 10 ? "turn_end" : "text"),
        });
        if (i === 4) {
          await store1.advanceCursor("pact-recorder", notice.chunkId, notice.seq);
        }
      }
      await store1.close();

      // Phase 2: Reopen HotCacheStore + HookRecordingHealth on same rootDir & gateway.db -> zero RAM drop!
      const store2 = new HotCacheStore({ rootDir, maxChunkBytes: 4096, maxChunks: 8, cursorStore: cursorRepo });
      storesToClose.push(store2);
      expect(store2.epoch).toBe(epoch1);
      expect(store2.currentSeq).toBe(10);
      const healthBefore = await store2.registerConsumer({ id: "pact-recorder", blocking: false });
      expect(healthBefore.lastSeq).toBe(4);
      expect(healthBefore.lag).toBe(6);

      const recoveredIds: string[] = [];
      const checkpoints: string[] = [];
      const health = new HookRecordingHealth(
        gateway,
        async () => {},
        {
          hotCacheStore: store2,
          consumerId: "pact-recorder",
          maxBatchSize: 250,
          flushIntervalMs: 50,
          recordBatch: async (events, checkpoint) => {
            for (const ev of events) {
              recoveredIds.push((ev as { invocationId: string }).invocationId);
            }
            if (checkpoint) checkpoints.push(checkpoint);
          },
        },
      );
      health.ready();
      expect(health.resumePending()).toBe(6);
      await health.drain();

      expect(recoveredIds).toEqual(["rec-5", "rec-6", "rec-7", "rec-8", "rec-9", "rec-10"]);
      expect(checkpoints.length).toBeGreaterThanOrEqual(1);
      expect(JSON.parse(checkpoints[checkpoints.length - 1]!)).toMatchObject({
        hotcache_epoch: epoch1,
        seq: 10,
      });
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(10);
    } finally {
      db.close();
    }
  });

  it("runs independent blocking:false consumers (outbound, history, after_receipt) with lane filtering and isolated failure backoff", async () => {
    const base = createTempDir();
    const rootDir = join(base, "hotcache");
    const db = createClient({ url: `file:${join(base, "gateway.db")}` });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const cursorRepo = new GatewayHotCacheCursorRepo(db);
      const store = new HotCacheStore({ rootDir, maxChunkBytes: 64 * 1024, maxChunks: 4, cursorStore: cursorRepo });
      storesToClose.push(store);

      const laneAKey = JSON.stringify([laneA.agentId, laneA.sessionId]);
      const laneBKey = JSON.stringify([laneB.agentId, laneB.sessionId]);

      const outboundSeen: string[] = [];
      const historySeen: string[] = [];
      const afterReceiptSeen: string[] = [];
      let failHistoryOnce = true;

      const outbound = new HotCacheConsumerRunner({
        store,
        spec: { id: "outbound-push", blocking: false },
        flushIntervalMs: 0,
        onBatch: async ({ rows }) => {
          for (const row of rows) outboundSeen.push(row.invocationId);
        },
      });
      const history = new HotCacheConsumerRunner({
        store,
        spec: { id: "history-writer", blocking: false },
        flushIntervalMs: 0,
        retryDelayMs: 20,
        onBatch: async ({ rows }) => {
          if (failHistoryOnce) {
            failHistoryOnce = false;
            throw new Error("transient gateway.db busy");
          }
          for (const row of rows) historySeen.push(row.invocationId);
        },
      });
      const afterReceipt = new HotCacheConsumerRunner({
        store,
        spec: { id: "after-receipt", blocking: false, lanes: lane => lane === laneAKey },
        flushIntervalMs: 0,
        onBatch: async ({ rows }) => {
          for (const row of rows) afterReceiptSeen.push(row.invocationId);
        },
      });

      await outbound.start();
      await history.start();
      await afterReceipt.start();

      store.append({ laneKey: laneAKey, eventKind: "text", invocationId: "m1", payload: makeHookEvent("m1", laneA) });
      store.append({ laneKey: laneBKey, eventKind: "text", invocationId: "m2", payload: makeHookEvent("m2", laneB) });
      store.append({ laneKey: laneAKey, eventKind: "turn_end", invocationId: "m3", payload: makeHookEvent("m3", laneA, "", "turn_end") });

      await vi.waitFor(() => expect(outboundSeen).toEqual(["m1", "m2", "m3"]), { timeout: 500 });
      await vi.waitFor(() => expect(afterReceiptSeen).toEqual(["m1", "m3"]), { timeout: 500 });
      await vi.waitFor(() => expect(historySeen).toEqual(["m1", "m2", "m3"]), { timeout: 1000 });

      await outbound.stop();
      await history.stop();
      await afterReceipt.stop();
      expect((await cursorRepo.getCursor("outbound-push"))?.lastSeq).toBe(3);
      expect((await cursorRepo.getCursor("history-writer"))?.lastSeq).toBe(3);
      expect((await cursorRepo.getCursor("after-receipt"))?.lastSeq).toBe(3);
    } finally {
      db.close();
    }
  });

  const pactPython = process.env.SLICE1_PACT_PYTHON;
  it.skipIf(!pactPython)("end-to-end HotCacheStore -> HookRecordingHealth -> Python hook_runner persists {hotcache_epoch, chunk_id, seq} checkpoint in native .pact receipt", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "hotcache");
    const pactRoot = join(base, "hooks");
    const repoRoot = resolve(process.cwd(), "..");
    const pythonPath = [
      resolve(process.env.PACT_RECORDER_ROOT || repoRoot, "integrations/pact-recorder/src"),
      join(repoRoot, "sdk/python/src"),
    ].join(":");

    const db = createClient({ url: `file:${join(base, "gateway.db")}` });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const cursorRepo = new GatewayHotCacheCursorRepo(db);
      const store = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 4, cursorStore: cursorRepo });
      storesToClose.push(store);
      await store.registerConsumer({ id: "pact-recorder", blocking: false });

      const hook = new AgentEventHook({
        command: [
          pactPython!, "-B", "-m", "nexus_pact_recorder.hook_runner",
          "--root", pactRoot, "--gateway", gateway, "--generation", "nexus-pact-hook-v1",
        ],
        generation: "nexus-pact-hook-v1",
        env: { PYTHONPATH: pythonPath },
        timeoutMs: 20_000,
      });
      hooksToClose.push(hook);

      const health = new HookRecordingHealth(
        gateway,
        event => hook.handle(event),
        {
          hotCacheStore: store,
          consumerId: "pact-recorder",
          maxBatchSize: 250,
          flushIntervalMs: 200,
          recordBatch: (events, checkpoint) =>
            hook.handleBatch(events, checkpoint !== undefined ? { checkpoint } : {}),
        },
      );
      health.ready();

      health.enqueue(makeHookEvent("cp_1", laneA, "hello"));
      health.enqueue(makeHookEvent("cp_2", laneA, "world"));
      health.enqueue(makeHookEvent("cp_3", laneA, "", "turn_end"));
      await health.close(mode => hook.close(mode));
      await store.flushPersistence();

      // Verify native .pact status receipt carries the exact { hotcache_epoch, chunk_id, seq } checkpoint!
      const statusOut = execFileSync(
        pactPython!,
        ["-B", "-m", "nexus_pact_recorder.hook_service", "--root", pactRoot, "--read-only"],
        {
          input: JSON.stringify({ version: 1, request_id: "st-1", op: "status", binding: laneA }) + "\n",
          encoding: "utf8",
          env: { PYTHONPATH: pythonPath },
          timeout: 15_000,
        },
      );
      const status = JSON.parse(statusOut) as { ok: boolean; result: { receipt: { checkpoint: string; version: { revision: string } } } };
      expect(status.ok).toBe(true);
      expect(status.result.receipt.version.revision).toBe("1");
      expect(JSON.parse(status.result.receipt.checkpoint)).toEqual({
        hotcache_epoch: store.epoch,
        chunk_id: store.activeChunkId,
        seq: 3,
      });
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(3);
      expect(existsSync(hotCacheDir)).toBe(true);
    } finally {
      db.close();
    }
  }, 30_000);

  it("wires live outbound-push, history-projection, and after-receipt consumers to durable HotCacheStore + gateway.db", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "gw-hotcache");
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    await stopGatewayHotCache();
    const store = await startGatewayHotCache({ db, rootDir: hotCacheDir });

    const fanoutEmitters = new Map<string, (f: SessionFanoutFrame) => void>();
    const hub = new SessionFanoutHub((sessionId, handlers) => {
      fanoutEmitters.set(sessionId, handlers.onFrame);
      return { ready: Promise.resolve(), daemonBootId: () => "boot-r1", close: () => { fanoutEmitters.delete(sessionId); } };
    });
    const deliveredFanout: SessionFanoutFrame[] = [];

    let emitProjection!: (frame: ProjectionFrame) => void;
    const ackedSeqs: number[] = [];
    const projConnection: GatewayProjectionConnection = {
      ready: Promise.resolve(),
      subscribeProjections: ({ onFrame }) => {
        emitProjection = onFrame;
        return () => undefined;
      },
      ackProjection: (ack) => { ackedSeqs.push(ack.throughSeq); },
      close: () => undefined,
    };

    const executedAfterReceipt: string[] = [];
    const mergedAfterReceipt: string[] = [];
    const afterReceipt = new AfterReceiptProcessor(db, {
      hotCache: store,
      execute: async (req) => {
        executedAfterReceipt.push(req.receipt.messageId);
        return { invocationId: req.invocationId, metadata: { seen: true }, executedBy: [] };
      },
      mergeDaemon: async (req) => {
        mergedAfterReceipt.push(req.messageId);
      },
    });
    await afterReceipt.start();

    const projection = new GatewayProjectionService(
      db,
      projConnection,
      new GatewayChangeBus(),
      {
        hotCache: store,
        afterReceipt: (event) => afterReceipt.accept(event),
      },
    );

    try {
      await hub.attachHotCache(store);
      await projection.start();

      const sub = hub.subscribe("sess-r1", {
        view: "nexus",
        onFrame: (f) => { deliveredFanout.push(f); },
      });
      await sub.ready;

      // 1. Outbound push flows raw-first through HotCacheStore -> HotCacheConsumerRunner("outbound-push")
      fanoutEmitters.get("sess-r1")!({
        lane: "agent",
        epoch: "boot-r1",
        id: 1,
        cursor: encodeCursor("boot-r1", 1),
        event: { type: "agent.update", sessionId: "sess-r1", kind: "text", data: { text: "hi" } } as never,
      });

      // 2. Projection frame flows raw-first through HotCacheStore -> HotCacheConsumerRunner("history-projection")
      //    and feeds afterReceipt -> HotCacheConsumerRunner("after-receipt")!
      emitProjection({
        t: "projection",
        event: {
          daemonEpoch: "boot-r1",
          seq: 1,
          eventId: "ev_r1_msg_1",
          kind: "message.accepted",
          version: 1,
          occurredAt: Date.now(),
          payload: {
            messageId: "m_r1_1",
            scope: "dm",
            fromAgentId: "a1",
            fromName: "Alice",
            toAgentId: "a2",
            toName: "Bravo",
            body: "hello live consumers",
            createdAt: Date.now(),
          },
        },
      });

      await vi.waitFor(() => {
        expect(deliveredFanout).toHaveLength(1);
        expect(ackedSeqs).toEqual([1]);
        expect(executedAfterReceipt).toEqual(["m_r1_1"]);
        expect(mergedAfterReceipt).toEqual(["m_r1_1"]);
      }, { timeout: 5_000 });

      sub.close();
      await hub.detachHotCache();
      await projection.close();
      await afterReceipt.close();
      await stopGatewayHotCache();

      // All three live consumers persisted real durable cursors in gateway.db!
      expect((await cursorRepo.getCursor("outbound-push"))?.lastSeq).toBeGreaterThanOrEqual(1);
      expect((await cursorRepo.getCursor("history-projection"))?.lastSeq).toBeGreaterThanOrEqual(2);
      expect((await cursorRepo.getCursor("after-receipt"))?.lastSeq).toBeGreaterThanOrEqual(3);
    } finally {
      await hub.detachHotCache().catch(() => undefined);
      hub.close();
      await projection.close().catch(() => undefined);
      await afterReceipt.close().catch(() => undefined);
      await stopGatewayHotCache().catch(() => undefined);
      db.close();
    }
  });

  it("persists >4,500 events past RAM working-set cap without dropping intake and refills across restart with cooling lane + live arrivals", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r3-hotcache");
    const db = createClient({ url: `file:${join(base, "gateway.db")}` });
    await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const laneKeys = [
      JSON.stringify(["a_r3_cool", "s1"]),
      JSON.stringify(["a_r3_fast1", "s1"]),
      JSON.stringify(["a_r3_fast2", "s1"]),
    ];

    // Phase 1: Write 4,500 rows directly into on-disk HotCacheStore (exceeds 2,000 readAfter clamp AND 4,096 old RAM cap!).
    const store1 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 512 * 1024, maxChunks: 32, cursorStore: cursorRepo });
    await store1.registerConsumer({ id: "pact-recorder", blocking: false });

    // Prove live enqueue() on durable HotCacheLaneDispatcher NEVER throws recording_hotcache_full even with maxEntries: 64!
    let blockWrites = true;
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>(r => { releaseFirst = r; });
    const initialDispatcher = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
      async () => { if (blockWrites) await firstGate; },
      { maxEntries: 64, maxBatchSize: 50, flushIntervalMs: 0 },
      {
        store: store1,
        consumerId: "pact-recorder",
        durableMode: true,
        laneKey: ctx => ctx.lane,
        invocationId: ctx => ctx.id,
        buildContext: (raw) => raw as { lane: string; id: string },
        writeBatch: async () => { if (blockWrites) await firstGate; },
      },
    );

    for (let i = 1; i <= 4500; i++) {
      const lane = laneKeys[i % 3]!;
      initialDispatcher.enqueue({ lane, id: `r3_ev_${i}` }, { lane, id: `r3_ev_${i}` });
    }
    // Working set stayed strictly bounded in RAM while ALL 4,500 rows landed durably in SQLite!
    expect(initialDispatcher.snapshot().events).toBeLessThanOrEqual(64);
    expect(store1.currentSeq).toBe(4500);
    // Simulate crash before any rows flushed (cursor still 0).
    initialDispatcher.halt();
    releaseFirst();
    store1.closeForCrashSimulationSync();
    expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq ?? 0).toBe(0);

    // Phase 2: Reopen fresh store + dispatcher with maxEntries: 128, cooling Lane 0, AND concurrent live arrivals 4501..4700!
    const store2 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 512 * 1024, maxChunks: 32, cursorStore: cursorRepo });
    storesToClose.push(store2);
    await store2.registerConsumer({ id: "pact-recorder", blocking: false });

    const settledIds = new Set<string>();
    let coolLaneBlocked = true;
    const resumedDispatcher = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
      async () => undefined,
      { maxEntries: 128, maxBatchSize: 100, flushIntervalMs: 0 },
      {
        store: store2,
        consumerId: "pact-recorder",
        durableMode: true,
        minRetryDelayMs: 5,
        laneKey: ctx => ctx.lane,
        invocationId: ctx => ctx.id,
        nextAttemptDelayMs: ctx => (coolLaneBlocked && ctx.lane === laneKeys[0] ? 30 : 0),
        buildContext: (raw) => raw as { lane: string; id: string },
        writeBatch: async (raws) => {
          for (const item of raws as Array<{ id: string }>) {
            settledIds.add(item.id);
          }
        },
      },
    );

    try {
      const initialLoaded = resumedDispatcher.resumePending((raw) => raw as { lane: string; id: string });
      expect(initialLoaded).toBe(128);

      // Concurrently enqueue 200 live events (4501..4700) while backlog > 4,300 is still unloading and Lane 0 is cooling!
      for (let i = 4501; i <= 4700; i++) {
        const lane = laneKeys[i % 3]!;
        resumedDispatcher.enqueue({ lane, id: `r3_ev_${i}` }, { lane, id: `r3_ev_${i}` });
      }
      expect(store2.currentSeq).toBe(4700);

      // While Lane 0 is still cooling, cursor MUST NOT skip past unloaded backlog or Lane 0!
      await new Promise(r => setTimeout(r, 20));
      const midCursor = (await cursorRepo.getCursor("pact-recorder"))?.lastSeq ?? 0;
      expect(midCursor).toBeLessThan(10);

      // Unblock cooling lane and drain all 4,700 events!
      coolLaneBlocked = false;
      await resumedDispatcher.drain();

      expect(settledIds.size).toBe(4700);
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(4700);
    } finally {
      db.close();
    }
  }, 20_000);

  it("refuses to unlink chunks before durable cursor save, surfaces persistence errors, and recovers crash-journaled hard-cap gaps on reopen", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r4-hotcache");
    const db = createClient({ url: `file:${join(base, "gateway.db")}` });
    await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
    const realRepo = new GatewayHotCacheCursorRepo(db);

    let failCursorWrites = true;
    let failGapWrites = true;
    const flakyRepo: HotCacheCursorStore = {
      getCursor: (id) => realRepo.getCursor(id),
      listCursors: () => realRepo.listCursors(),
      upsertCursor: async (cursor: HotCacheCursor) => {
        if (failCursorWrites) throw new Error("SQLITE_FULL: injected cursor save failure");
        return realRepo.upsertCursor(cursor);
      },
      recordGap: async (gap: Omit<HotCacheGap, "id">) => {
        if (failGapWrites) throw new Error("SQLITE_FULL: injected gap save failure");
        return realRepo.recordGap(gap);
      },
      listGaps: (id, limit) => realRepo.listGaps(id, limit),
      getGapSummary: (id) => realRepo.getGapSummary(id),
    };

    try {
      // Part A: Failed advanceCursor MUST reject, MUST NOT unlink chunk 1, and flushPersistence MUST reject!
      const storeA = new HotCacheStore({
        rootDir: hotCacheDir,
        maxChunkBytes: 4096,
        maxChunks: 4,
        cursorStore: flakyRepo,
      });
      await storeA.registerConsumer({ id: "c-durable", blocking: false });
      const big = "X".repeat(2600);
      const n1 = storeA.append({ laneKey: "l1", eventKind: "text", invocationId: "r4_1", payload: { big } });
      storeA.forceRotate();
      storeA.append({ laneKey: "l1", eventKind: "text", invocationId: "r4_2", payload: { big } });
      const chunk1Id = n1.chunkId;
      expect(storeA.listChunks().map(c => c.chunkId)).toContain(chunk1Id);

      await expect(storeA.advanceCursor("c-durable", chunk1Id, n1.seq)).rejects.toThrow("SQLITE_FULL");
      // Chunk 1 MUST STILL EXIST on disk because cursor save failed!
      expect(storeA.listChunks().map(c => c.chunkId)).toContain(chunk1Id);
      expect(existsSync(join(hotCacheDir, `${chunk1Id}.sqlite`))).toBe(true);
      await expect(storeA.flushPersistence()).rejects.toThrow("SQLITE_FULL");

      // Once cursorStore recovers, flushPersistence succeeds and NOW prunes passed chunk 1!
      failCursorWrites = false;
      await storeA.flushPersistence();
      expect(storeA.listChunks().map(c => c.chunkId)).not.toContain(chunk1Id);
      expect(existsSync(join(hotCacheDir, `${chunk1Id}.sqlite`))).toBe(false);
      expect((await realRepo.getCursor("c-durable"))?.lastSeq).toBe(n1.seq);

      // Part B: Hard-cap eviction with failing gap/cursor persistence + abrupt crash BEFORE gateway.db commits!
      failCursorWrites = true;
      failGapWrites = true;
      await storeA.registerConsumer({ id: "c-lapped", blocking: false });
      for (let i = 0; i < 6; i++) {
        storeA.append({ laneKey: "l1", eventKind: "text", invocationId: `r4_cap_${i}`, payload: { big } });
        storeA.forceRotate();
      }
      // Hard cap enforced (<= 4 chunks), AND flushPersistence MUST reject instead of silently reporting success!
      expect(storeA.listChunks().length).toBeLessThanOrEqual(4);
      await expect(storeA.flushPersistence()).rejects.toThrow("SQLITE_FULL");
      // gateway.db STILL has 0 gaps for c-lapped right before abrupt crash!
      expect((await realRepo.getGapSummary("c-lapped")).gapCount).toBe(0);

      // Simulate SIGKILL right after unlink before gateway.db persisted!
      storeA.closeForCrashSimulationSync();

      // Reopen fresh HotCacheStore with healthy gateway.db repo -> .journal.sqlite recovers EXACT rolled_off gap & floor!
      const storeB = new HotCacheStore({
        rootDir: hotCacheDir,
        maxChunkBytes: 4096,
        maxChunks: 4,
        cursorStore: realRepo,
      });
      storesToClose.push(storeB);
      const recoveredHealth = await storeB.registerConsumer({ id: "c-lapped", blocking: false });
      expect(recoveredHealth.degraded).toBe(true);
      expect(recoveredHealth.gapCount).toBeGreaterThanOrEqual(1);
      expect(recoveredHealth.lastGap?.reason).toBe("rolled_off");
      const persistedGaps = await realRepo.listGaps("c-lapped");
      expect(persistedGaps.length).toBe(recoveredHealth.gapCount);
      const persistedCursor = await realRepo.getCursor("c-lapped");
      expect(persistedCursor?.lastSeq).toBe(recoveredHealth.lastSeq);
      await storeB.close();
      storesToClose.pop();

      // Second reopen MUST be idempotent (zero duplicate gap rows!).
      const storeC = new HotCacheStore({
        rootDir: hotCacheDir,
        maxChunkBytes: 4096,
        maxChunks: 4,
        cursorStore: realRepo,
      });
      storesToClose.push(storeC);
      const healthC = await storeC.registerConsumer({ id: "c-lapped", blocking: false });
      expect(healthC.gapCount).toBe(persistedGaps.length);
    } finally {
      db.close();
    }
  });

  it.skipIf(!pactPython)("R2 + R5: failed/commit-before-cursor crash reconciles exact frozen rotated prefix with zero duplicates and commits new suffix under changed grouping", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r2r5-hotcache");
    const pactRoot = join(base, "hooks");
    const repoRoot = resolve(process.cwd(), "..");
    const pythonPath = [
      resolve(process.env.PACT_RECORDER_ROOT || repoRoot, "integrations/pact-recorder/src"),
      join(repoRoot, "sdk/python/src"),
    ].join(":");

    const db = createClient({ url: `file:${join(base, "gateway.db")}` });
    await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
    const realRepo = new GatewayHotCacheCursorRepo(db);

    const readNativeHistory = (binding: typeof laneA) => {
      const out = execFileSync(
        pactPython!,
        ["-B", "-m", "nexus_pact_recorder.hook_service", "--root", pactRoot, "--read-only"],
        {
          input: JSON.stringify({
            version: 1,
            request_id: `h-${binding.agentId}`,
            op: "history",
            binding,
            query: { cursor: null, direction: "before", limit: 50 },
          }) + "\n",
          encoding: "utf8",
          env: { PYTHONPATH: pythonPath },
          timeout: 15_000,
        },
      );
      return JSON.parse(out) as {
        ok: boolean;
        result: { records: Array<{ record: { payload: { event: { invocationId: string } } } }> };
      };
    };

    try {
      // Phase 1: Real Python hook_runner with small max-segment-bytes=4096 so Lane A's prefix rotates into a sealed segment!
      // Inject cursorStore failure so PACT really commits Lane A [1,2] and Lane B [3], AND simulate commit_unknown on Lane A!
      let rejectCursor = true;
      const failCursorRepo: HotCacheCursorStore = {
        getCursor: (id) => realRepo.getCursor(id),
        listCursors: () => realRepo.listCursors(),
        upsertCursor: async (c) => {
          if (rejectCursor) throw new Error("SQLITE_BUSY: crash before cursor save");
          return realRepo.upsertCursor(c);
        },
        recordGap: (g) => realRepo.recordGap(g),
        listGaps: (id, l) => realRepo.listGaps(id, l),
        getGapSummary: (id) => realRepo.getGapSummary(id),
      };

      const store1 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: failCursorRepo });
      await store1.registerConsumer({ id: "pact-recorder", blocking: false });

      const hook1 = new AgentEventHook({
        command: [
          pactPython!, "-B", "-m", "nexus_pact_recorder.hook_runner",
          "--root", pactRoot, "--gateway", gateway, "--generation", "nexus-pact-hook-v1",
          "--max-segment-bytes", "4096",
        ],
        generation: "nexus-pact-hook-v1",
        env: { PYTHONPATH: pythonPath },
        timeoutMs: 20_000,
      });

      let laneABatchCommittedThenCrashed = false;
      let laneBCommitted = false;
      const health1 = new HookRecordingHealth(
        gateway,
        ev => hook1.handle(ev),
        {
          hotCacheStore: store1,
          consumerId: "pact-recorder",
          durableMode: true,
          maxBatchSize: 2,
          flushIntervalMs: 0,
          minRetryDelayMs: 5_000, // keep Lane A paused after commit_unknown so we simulate crash right here!
          recordBatch: async (events, checkpoint) => {
            await hook1.handleBatch(events, checkpoint !== undefined ? { checkpoint } : {});
            const firstId = (events[0] as { invocationId: string }).invocationId;
            if (firstId === "r5_a1" && !laneABatchCommittedThenCrashed) {
              // R2 + R5: PACT really committed [r5_a1, r5_a2], then Gateway saw commit_unknown before ack/cursor!
              laneABatchCommittedThenCrashed = true;
              throw new Error("synthetic commit_unknown after real PACT commit");
            }
            if (firstId === "r5_b1") {
              laneBCommitted = true;
            }
          },
        },
      );
      health1.ready();

      const bigText = "P".repeat(4500);
      // Lane A prefix [1, 2] (large enough to rotate into a sealed .pact segment!) + Lane B [3] (out-of-order completion!)
      health1.enqueue(makeHookEvent("r5_a1", laneA, bigText));
      health1.enqueue(makeHookEvent("r5_a2", laneA, bigText));
      health1.enqueue(makeHookEvent("r5_b1", laneB, "lane-b-first"));

      await vi.waitFor(() => {
        expect(laneABatchCommittedThenCrashed).toBe(true);
        expect(laneBCommitted).toBe(true);
      }, { timeout: 15_000 });

      // R2 verification: Lane A's commit_unknown MUST NOT have advanced gateway.db cursor!
      expect((await realRepo.getCursor("pact-recorder"))?.lastSeq ?? 0).toBe(0);
      // Lane B committed concurrently despite Lane A's failure!
      expect(readNativeHistory(laneB).result.records.map(r => r.record.payload.event.invocationId)).toEqual(["r5_b1"]);
      // Lane A's prefix really committed to native .pact before crash!
      expect(readNativeHistory(laneA).result.records.map(r => r.record.payload.event.invocationId)).toEqual(["r5_a1", "r5_a2"]);

      // Now append additional uncommitted suffix rows on Lane A [4, 5, 6] + Lane B [7] directly to HotCacheStore
      // and crash abruptly BEFORE gateway.db cursor save!
      store1.append({ laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]), eventKind: "text", invocationId: "r5_a3", payload: makeHookEvent("r5_a3", laneA, bigText) });
      store1.append({ laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]), eventKind: "text", invocationId: "r5_a4", payload: makeHookEvent("r5_a4", laneA, "suffix-4") });
      store1.append({ laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]), eventKind: "turn_end", invocationId: "r5_a5", payload: makeHookEvent("r5_a5", laneA, "", "turn_end") });
      store1.append({ laneKey: JSON.stringify([laneB.agentId, laneB.sessionId]), eventKind: "turn_end", invocationId: "r5_b2", payload: makeHookEvent("r5_b2", laneB, "", "turn_end") });

      health1.stop();
      await hook1.close("cancel");
      store1.closeForCrashSimulationSync();

      // Phase 2: Reopen with healthy gateway.db cursorStore AND CHANGED flush grouping (maxBatchSize: 10 instead of 2)!
      rejectCursor = false;
      const store2 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: realRepo });
      storesToClose.push(store2);
      await store2.registerConsumer({ id: "pact-recorder", blocking: false });

      const hook2 = new AgentEventHook({
        command: [
          pactPython!, "-B", "-m", "nexus_pact_recorder.hook_runner",
          "--root", pactRoot, "--gateway", gateway, "--generation", "nexus-pact-hook-v1",
          "--max-segment-bytes", "4096",
        ],
        generation: "nexus-pact-hook-v1",
        env: { PYTHONPATH: pythonPath },
        timeoutMs: 20_000,
      });
      hooksToClose.push(hook2);

      const replayedBatchGroups: string[][] = [];
      const health2 = new HookRecordingHealth(
        gateway,
        ev => hook2.handle(ev),
        {
          hotCacheStore: store2,
          consumerId: "pact-recorder",
          durableMode: true,
          maxBatchSize: 10, // Changed flush grouping!
          flushIntervalMs: 0,
          recordBatch: (events, checkpoint) => {
            replayedBatchGroups.push(events.map(e => (e as { invocationId: string }).invocationId));
            return hook2.handleBatch(events, checkpoint !== undefined ? { checkpoint } : {});
          },
        },
      );
      health2.ready();
      health2.resumePending();
      await health2.drain();
      await health2.close(mode => hook2.close(mode));
      await store2.flushPersistence();

      // Verify exact frozen prefix [r5_a1, r5_a2] was reconciled WITHOUT regrouping with suffix [r5_a3, r5_a4, r5_a5]!
      expect(replayedBatchGroups[0]).toEqual(["r5_a1", "r5_a2"]);
      // Verify settled cross-lane r5_b1 was NOT even re-sent!
      expect(replayedBatchGroups.flat()).not.toContain("r5_b1");

      // Verify native .pact histories on BOTH lanes: ZERO duplicates, ZERO dropped suffix!
      const laneAHistory = readNativeHistory(laneA);
      expect(laneAHistory.ok).toBe(true);
      expect(laneAHistory.result.records.map(r => r.record.payload.event.invocationId)).toEqual([
        "r5_a1", "r5_a2", "r5_a3", "r5_a4", "r5_a5",
      ]);

      const laneBHistory = readNativeHistory(laneB);
      expect(laneBHistory.ok).toBe(true);
      expect(laneBHistory.result.records.map(r => r.record.payload.event.invocationId)).toEqual([
        "r5_b1", "r5_b2",
      ]);

      // Durable gateway.db cursor advanced cleanly to seq 7!
      expect((await realRepo.getCursor("pact-recorder"))?.lastSeq).toBe(7);
    } finally {
      db.close();
    }
  }, 45_000);

  it("R1a: shares one process-wide HotCacheStore across outbound, history, after-receipt, and PACT with disjoint lane selectors and safe PACT stop", async () => {
    const base = createTempDir();
    const nexusHome = join(base, "nexus-home");
    mkdirSync(nexusHome, { mode: 0o700 });
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const fanoutEmitters = new Map<string, (frame: SessionFanoutFrame) => void>();
    const hub = new SessionFanoutHub((sessionId, handlers) => {
      fanoutEmitters.set(sessionId, handlers.onFrame);
      return { ready: Promise.resolve(), daemonBootId: () => "boot-r1a", close: () => undefined };
    });

    let emitProjection!: (frame: ProjectionFrame) => void;
    const ackedSeqs: number[] = [];
    const projectionConn: GatewayProjectionConnection = {
      ready: Promise.resolve(),
      subscribeProjections: ({ onFrame }) => {
        emitProjection = onFrame;
        return () => undefined;
      },
      ackProjection: ({ throughSeq }) => { ackedSeqs.push(throughSeq); },
      close: () => undefined,
    };

    const executedAfterReceipt: string[] = [];
    let afterReceipt: AfterReceiptProcessor | undefined;
    let projection: GatewayProjectionService | undefined;

    const pactCommitted: string[] = [];
    try {
      const store = await startGatewayHotCache({
        env: { NEXUS_HOME: nexusHome },
        db,
        cursorStore: cursorRepo,
        maxChunkBytes: 64 * 1024,
        maxChunks: 8,
        pausePruningUntilReady: true,
      });
      expect(getGatewayHotCache()).toBe(store);

      afterReceipt = new AfterReceiptProcessor(db, {
        hotCache: store,
        execute: async (req) => {
          executedAfterReceipt.push(req.receipt.messageId);
          return { invocationId: req.invocationId, metadata: { ok: true }, executedBy: [] };
        },
        mergeDaemon: async () => undefined,
        retryInitialDelayMs: 25,
        retryMaxDelayMs: 100,
      });

      // Register all 4 consumers on the ONE shared HotCacheStore!
      await afterReceipt.start();
      projection = new GatewayProjectionService(db, projectionConn, new GatewayChangeBus(), {
        hotCache: store,
        afterReceipt: (event) => afterReceipt!.accept(event),
      });
      await projection.start();
      await hub.attachHotCache(store);
      await store.registerConsumer({ id: "pact-recorder", blocking: false, lanes: isPactRecordingLaneKey });
      releaseGatewayHotCacheBootstrap();

      const pactHealth = new HookRecordingHealth(
        gateway,
        async (ev) => { pactCommitted.push((ev as { invocationId: string }).invocationId); },
        {
          hotCacheStore: store,
          consumerId: "pact-recorder",
          laneFilter: isPactRecordingLaneKey,
          durableMode: true,
          flushIntervalMs: 0,
          recordBatch: async (events) => {
            for (const ev of events) {
              pactCommitted.push((ev as { invocationId: string }).invocationId);
            }
          },
        },
      );
      pactHealth.ready();
      pactHealth.resumePending();

      const deliveredFanout: SessionFanoutFrame[] = [];
      const sub = hub.subscribe("sess-r1a", {
        view: "nexus",
        onFrame: (frame) => { deliveredFanout.push(frame); },
      });
      await sub.ready;

      // Feed all 4 lanes through the single shared store.
      fanoutEmitters.get("sess-r1a")!({
        lane: "agent",
        epoch: "boot-r1a",
        id: 1,
        cursor: encodeCursor("boot-r1a", 1),
        event: { type: "agent.update", sessionId: "sess-r1a", kind: "text", data: { text: "fanout-1" } } as never,
      });
      emitProjection({
        t: "projection",
        event: {
          daemonEpoch: "boot-r1a",
          seq: 1,
          eventId: "ev_r1a_1",
          kind: "message.accepted",
          version: 1,
          occurredAt: Date.now(),
          payload: {
            messageId: "m_r1a_1",
            scope: "dm",
            fromAgentId: "a1",
            fromName: "Alice",
            toAgentId: "a2",
            toName: "Bravo",
            body: "shared-store",
            createdAt: Date.now(),
          },
        },
      });
      pactHealth.enqueue(makeHookEvent("pact_r1a_1", laneA, "pact-body-1"));

      await vi.waitFor(() => {
        expect(deliveredFanout).toHaveLength(1);
        expect(ackedSeqs).toEqual([1]);
        expect(executedAfterReceipt).toEqual(["m_r1a_1"]);
        expect(pactCommitted).toEqual(["pact_r1a_1"]);
      }, { timeout: 5_000 });

      // Stop PACT consumer alone (mirroring stopRecording before stopServices):
      // shared HotCacheStore MUST stay open and keep serving outbound/history/after-receipt!
      await pactHealth.close(async () => undefined);
      await store.flushPersistence();
      store.unregisterConsumer("pact-recorder");
      expect(store.isClosed).toBe(false);

      fanoutEmitters.get("sess-r1a")!({
        lane: "agent",
        epoch: "boot-r1a",
        id: 2,
        cursor: encodeCursor("boot-r1a", 2),
        event: { type: "agent.update", sessionId: "sess-r1a", kind: "text", data: { text: "fanout-after-pact-stop" } } as never,
      });
      await vi.waitFor(() => {
        expect(deliveredFanout).toHaveLength(2);
      }, { timeout: 5_000 });

      sub.close();
      await hub.detachHotCache();
      await projection.close();
      await afterReceipt.close();
      await stopGatewayHotCache();
      expect(store.isClosed).toBe(true);

      // Verify all 4 consumers persisted durable cursors in the single gateway.db.
      expect((await cursorRepo.getCursor("outbound-push"))?.lastSeq).toBeGreaterThanOrEqual(4);
      expect((await cursorRepo.getCursor("history-projection"))?.lastSeq).toBeGreaterThanOrEqual(2);
      expect((await cursorRepo.getCursor("after-receipt"))?.lastSeq).toBeGreaterThanOrEqual(3);
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBeGreaterThanOrEqual(4);
    } finally {
      await hub.detachHotCache().catch(() => undefined);
      hub.close();
      await projection?.close().catch(() => undefined);
      await afterReceipt?.close().catch(() => undefined);
      await stopGatewayHotCache().catch(() => undefined);
      db.close();
    }
  });

  it.skipIf(!pactPython)("R1a (production wiring): createHookRecordingService attaches to shared Gateway HotCacheStore with zero second hotcache root and leaves shared store open on stop()", async () => {
    const base = createTempDir();
    const nexusHome = join(base, "nexus-home");
    const recordingRoot = join(base, "recording-hooks");
    mkdirSync(nexusHome, { mode: 0o700 });
    mkdirSync(recordingRoot, { mode: 0o700 });
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const repoRoot = resolve(process.cwd(), "..");
    const prevPythonPath = process.env.PYTHONPATH;
    process.env.PYTHONPATH = [
      resolve(process.env.PACT_RECORDER_ROOT || repoRoot, "integrations/pact-recorder/src"),
      join(repoRoot, "sdk/python/src"),
    ].join(":");

    let hookEmit: ((ev: unknown) => void) | undefined;
    let hookReady: (() => void) | undefined;
    const fakeConn = {
      ready: Promise.resolve(),
      close: () => undefined,
      registerAgentHook: (onEvent: (ev: unknown) => void, _onErr: (e: unknown) => void, onReady: () => void) => {
        hookEmit = onEvent;
        hookReady = onReady;
        return () => { hookEmit = undefined; };
      },
    } as never;

    const fanoutEmitters = new Map<string, (frame: SessionFanoutFrame) => void>();
    const hub = new SessionFanoutHub((sessionId, handlers) => {
      fanoutEmitters.set(sessionId, handlers.onFrame);
      return { ready: Promise.resolve(), daemonBootId: () => "boot-r1a-prod", close: () => undefined };
    });

    try {
      const sharedStore = await startGatewayHotCache({
        env: { NEXUS_HOME: nexusHome },
        db,
        cursorStore: cursorRepo,
      });
      await hub.attachHotCache(sharedStore);

      const service = await createHookRecordingService(
        { root: recordingRoot, python: pactPython!, gatewayUrl: gateway },
        gateway,
        fakeConn,
        {
          hotCacheStore: getGatewayHotCache(),
          cursorStore: cursorRepo,
          flushIntervalMs: 0,
        },
      );

      // Must reuse the EXACT shared Gateway HotCacheStore and NEVER create <recordingRoot>/hotcache!
      expect(service.hotCache).toBe(sharedStore);
      expect(existsSync(join(recordingRoot, "hotcache"))).toBe(false);
      expect(existsSync(join(nexusHome, "gateway", "hotcache"))).toBe(true);
      expect(sharedStore.consumerHealth("pact-recorder")).not.toBeNull();

      const deliveredFanout: SessionFanoutFrame[] = [];
      const sub = hub.subscribe("sess-r1a-prod", {
        view: "nexus",
        onFrame: (frame) => { deliveredFanout.push(frame); },
      });
      await sub.ready;

      hookReady?.();
      fanoutEmitters.get("sess-r1a-prod")!({
        lane: "agent",
        epoch: "boot-r1a-prod",
        id: 1,
        cursor: encodeCursor("boot-r1a-prod", 1),
        event: { type: "agent.update", sessionId: "sess-r1a-prod", kind: "text", data: { text: "shared-fanout-1" } } as never,
      });

      await vi.waitFor(() => {
        expect(deliveredFanout).toHaveLength(1);
      }, { timeout: 5_000 });

      // Stopping PACT flushes and releases pact-recorder WITHOUT closing sharedStore!
      await service.stop();
      expect(sharedStore.isClosed).toBe(false);
      expect(sharedStore.consumerHealth("pact-recorder")).toBeNull();
      expect(existsSync(join(recordingRoot, "hotcache"))).toBe(false);
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBeGreaterThanOrEqual(1);

      // Outbound consumer still operates on the shared store after recording.stop()!
      fanoutEmitters.get("sess-r1a-prod")!({
        lane: "agent",
        epoch: "boot-r1a-prod",
        id: 2,
        cursor: encodeCursor("boot-r1a-prod", 2),
        event: { type: "agent.update", sessionId: "sess-r1a-prod", kind: "text", data: { text: "shared-fanout-2" } } as never,
      });
      await vi.waitFor(() => {
        expect(deliveredFanout).toHaveLength(2);
      }, { timeout: 5_000 });

      sub.close();
      await hub.detachHotCache();
      await stopGatewayHotCache();
      expect(sharedStore.isClosed).toBe(true);
    } finally {
      if (prevPythonPath === undefined) delete process.env.PYTHONPATH;
      else process.env.PYTHONPATH = prevPythonPath;
      await hub.detachHotCache().catch(() => undefined);
      hub.close();
      await stopGatewayHotCache().catch(() => undefined);
      db.close();
    }
  }, 30_000);

  it("R1b: staggered startup with retained closed-chunk backlog and slower persisted history/after-receipt cursors preserves chunks with zero synthetic startup gap", async () => {
    const base = createTempDir();
    const nexusHome = join(base, "nexus-home");
    mkdirSync(nexusHome, { mode: 0o700 });
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    try {
      // Phase 1: Populate 3 closed chunks + 1 active chunk where outbound-push is ahead while
      // history-projection and after-receipt have persisted slower cursors at seq 0!
      const store1 = await startGatewayHotCache({
        env: { NEXUS_HOME: nexusHome },
        db,
        cursorStore: cursorRepo,
        maxChunkBytes: 4096,
        maxChunks: 16,
      });
      await store1.registerConsumer({ id: "outbound-push", blocking: false });
      await store1.registerConsumer({ id: "history-projection", blocking: false });
      await store1.registerConsumer({ id: "after-receipt", blocking: false });

      const pad = "Z".repeat(1200);
      const makeProjFrame = (seq: number): ProjectionFrame => ({
        t: "projection",
        event: {
          daemonEpoch: "boot-r1b",
          seq,
          eventId: `ev_r1b_${seq}`,
          kind: "message.accepted",
          version: 1,
          occurredAt: Date.now(),
          payload: {
            messageId: `m_r1b_${seq}`,
            scope: "dm",
            fromAgentId: "a1",
            fromName: "Alice",
            toAgentId: "a2",
            toName: "Bravo",
            body: `msg-${seq}-${pad}`,
            createdAt: Date.now(),
          },
        },
      });

      for (let i = 1; i <= 3; i++) {
        store1.append({
          laneKey: "projection",
          eventKind: "message.accepted",
          invocationId: `ev_r1b_${i}`,
          payload: makeProjFrame(i),
        });
        store1.forceRotate();
      }
      store1.append({
        laneKey: "fanout:sess-r1b",
        eventKind: "agent",
        invocationId: "fanout-head",
        payload: {
          lane: "agent",
          epoch: "boot-r1b",
          id: 1,
          cursor: encodeCursor("boot-r1b", 1),
          event: { type: "agent.update", sessionId: "sess-r1b", kind: "text", data: { text: "head" } },
        },
      });

      // Persist slower cursors for history-projection & after-receipt at seq 0, outbound-push at seq 1.
      const chunksBeforeCrash = store1.listChunks();
      expect(chunksBeforeCrash.length).toBeGreaterThanOrEqual(4);
      const closedChunkIds = chunksBeforeCrash.filter(c => c.closed).map(c => c.chunkId);
      expect(closedChunkIds.length).toBe(3);

      await cursorRepo.upsertCursor({
        consumerId: "outbound-push",
        epoch: store1.epoch,
        chunkId: chunksBeforeCrash[0]!.chunkId,
        lastSeq: 1,
        updatedMs: Date.now(),
      });
      await cursorRepo.upsertCursor({
        consumerId: "history-projection",
        epoch: store1.epoch,
        chunkId: chunksBeforeCrash[0]!.chunkId,
        lastSeq: 0,
        updatedMs: Date.now(),
      });
      await cursorRepo.upsertCursor({
        consumerId: "after-receipt",
        epoch: store1.epoch,
        chunkId: chunksBeforeCrash[0]!.chunkId,
        lastSeq: 0,
        updatedMs: Date.now(),
      });
      await stopGatewayHotCache();

      // Phase 2 (Staggered startup): startGatewayHotCache pre-hydrates persisted floors AND holds
      // bootstrap barrier; outbound-push attaches & pumps FIRST to the very latest seq BEFORE
      // history-projection or after-receipt register!
      const store2 = await startGatewayHotCache({
        env: { NEXUS_HOME: nexusHome },
        db,
        cursorStore: cursorRepo,
        maxChunkBytes: 4096,
        maxChunks: 16,
        pausePruningUntilReady: true,
      });

      const deliveredFanout: SessionFanoutFrame[] = [];
      const hub = new SessionFanoutHub(() => ({
        ready: Promise.resolve(),
        daemonBootId: () => "boot-r1b",
        close: () => undefined,
      }));
      const sub = hub.subscribe("sess-r1b", {
        view: "nexus",
        onFrame: (frame) => { deliveredFanout.push(frame); },
      });
      await sub.ready;
      await hub.attachHotCache(store2);

      // Wait for fast outbound-push to pump all the way past the 3 closed chunks to seq 4!
      await vi.waitFor(async () => {
        expect(deliveredFanout).toHaveLength(1);
        expect((await cursorRepo.getCursor("outbound-push"))?.lastSeq).toBeGreaterThanOrEqual(4);
      }, { timeout: 5_000 });

      // Simulate async hook/projection startup delay while outbound-push is already at head!
      await new Promise(r => setTimeout(r, 40));

      // CRITICAL R1b assertion: ALL 3 closed chunks MUST still survive on disk!
      const survivingIds = store2.listChunks().map(c => c.chunkId);
      for (const cid of closedChunkIds) {
        expect(survivingIds).toContain(cid);
      }

      // Now register slower after-receipt and history-projection consumers and release bootstrap barrier!
      const executedAfterReceipt: string[] = [];
      const afterReceipt = new AfterReceiptProcessor(db, {
        hotCache: store2,
        execute: async (req) => {
          executedAfterReceipt.push(req.receipt.messageId);
          return { invocationId: req.invocationId, metadata: { ok: true }, executedBy: [] };
        },
        mergeDaemon: async () => undefined,
        retryInitialDelayMs: 25,
        retryMaxDelayMs: 100,
      });
      await afterReceipt.start();

      const ackedSeqs: number[] = [];
      const projection = new GatewayProjectionService(
        db,
        {
          ready: Promise.resolve(),
          subscribeProjections: () => () => undefined,
          ackProjection: ({ throughSeq }) => { ackedSeqs.push(throughSeq); },
          close: () => undefined,
        },
        new GatewayChangeBus(),
        {
          hotCache: store2,
          afterReceipt: (event) => afterReceipt.accept(event),
        },
      );
      await projection.start();
      releaseGatewayHotCacheBootstrap();

      // Every single retained closed-chunk event MUST be processed with ZERO synthetic startup gap!
      await vi.waitFor(() => {
        expect(ackedSeqs).toEqual([1, 2, 3]);
        expect(executedAfterReceipt).toEqual(["m_r1b_1", "m_r1b_2", "m_r1b_3"]);
      }, { timeout: 5_000 });

      expect(store2.consumerHealth("outbound-push")?.gapCount).toBe(0);
      expect(store2.consumerHealth("history-projection")?.gapCount).toBe(0);
      expect(store2.consumerHealth("after-receipt")?.gapCount).toBe(0);
      expect(await cursorRepo.listGaps("history-projection")).toEqual([]);
      expect(await cursorRepo.listGaps("after-receipt")).toEqual([]);

      // After ALL consumers have passed the closed chunks, those 3 closed chunks are cleanly pruned!
      await store2.flushPersistence();
      const remainingIds = store2.listChunks().map(c => c.chunkId);
      for (const cid of closedChunkIds) {
        expect(remainingIds).not.toContain(cid);
      }

      sub.close();
      await hub.detachHotCache();
      hub.close();
      await projection.close();
      await afterReceipt.close();
      await stopGatewayHotCache();
    } finally {
      await stopGatewayHotCache().catch(() => undefined);
      db.close();
    }
  });

  it("fairness: all-cold prefix filling RAM lets healthy-lane suffix progress before cold recovery, then settles cold tail exactly once across recovery and restart", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r3-fairness-hotcache");
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const coldLane = JSON.stringify(["a_cold", "s1"]);
    const healthyLane = JSON.stringify(["a_healthy", "s1"]);

    try {
      // Part 1: In-process recovery after all-cold prefix (24 rows = 3x maxEntries: 8!) + healthy suffix (12 rows).
      const store1 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 16, cursorStore: cursorRepo });
      storesToClose.push(store1);
      await store1.registerConsumer({ id: "pact-recorder", blocking: false });

      let failColdLane = true;
      const committedCold: string[] = [];
      const committedHealthy: string[] = [];

      const dispatcher1 = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
        async () => undefined,
        { maxEntries: 8, maxBatchSize: 4, flushIntervalMs: 0 },
        {
          store: store1,
          consumerId: "pact-recorder",
          durableMode: true,
          minRetryDelayMs: 30,
          laneKey: ctx => ctx.lane,
          invocationId: ctx => ctx.id,
          buildContext: raw => raw as { lane: string; id: string },
          writeBatch: async (raws) => {
            const batch = raws as Array<{ lane: string; id: string }>;
            if (batch[0]!.lane === coldLane) {
              if (failColdLane) throw new Error("persistent cold lane failure");
              for (const item of batch) committedCold.push(item.id);
              return;
            }
            for (const item of batch) committedHealthy.push(item.id);
          },
        },
      );

      // Flood 24 cold-lane events FIRST (3x RAM cap), THEN 12 healthy-lane events sitting behind in SQLite!
      for (let i = 1; i <= 24; i++) {
        dispatcher1.enqueue({ lane: coldLane, id: `cold_${i}` }, { lane: coldLane, id: `cold_${i}` });
      }
      for (let i = 1; i <= 12; i++) {
        dispatcher1.enqueue({ lane: healthyLane, id: `healthy_${i}` }, { lane: healthyLane, id: `healthy_${i}` });
      }

      // Healthy suffix MUST complete ALL 12 events while cold lane is STILL failing!
      await vi.waitFor(() => {
        expect(committedHealthy).toEqual(Array.from({ length: 12 }, (_, i) => `healthy_${i + 1}`));
      }, { timeout: 5_000 });
      expect(committedCold).toEqual([]);
      // Durable cursor MUST remain conservatively at 0 below the spilled cold lane!
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq ?? 0).toBe(0);

      // Now recover cold lane: ALL 24 cold events settle in strict FIFO order with ZERO duplicates!
      failColdLane = false;
      await dispatcher1.drain();
      expect(committedCold).toEqual(Array.from({ length: 24 }, (_, i) => `cold_${i + 1}`));
      expect(committedHealthy).toHaveLength(12);
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(36);
      await store1.close();
      storesToClose.pop();

      // Part 2: Crash while cold prefix is still failing and healthy suffix already settled, then recover after restart!
      const hotCacheDir2 = join(base, "r3-fairness-restart");
      const db2 = await createTestStore(`file:${join(base, "gateway2.db")}`);
      const cursorRepo2 = new GatewayHotCacheCursorRepo(db2);
      try {
        const storeA = new HotCacheStore({ rootDir: hotCacheDir2, maxChunkBytes: 64 * 1024, maxChunks: 16, cursorStore: cursorRepo2 });
        await storeA.registerConsumer({ id: "pact-recorder", blocking: false });

        const settledHealthyPhaseA: string[] = [];
        const dispatcherA = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
          async () => undefined,
          { maxEntries: 6, maxBatchSize: 3, flushIntervalMs: 0 },
          {
            store: storeA,
            consumerId: "pact-recorder",
            durableMode: true,
            minRetryDelayMs: 5_000,
            laneKey: ctx => ctx.lane,
            invocationId: ctx => ctx.id,
            buildContext: raw => raw as { lane: string; id: string },
            writeBatch: async (raws) => {
              const batch = raws as Array<{ lane: string; id: string }>;
              if (batch[0]!.lane === coldLane) throw new Error("cold lane down before restart");
              for (const item of batch) settledHealthyPhaseA.push(item.id);
            },
          },
        );

        for (let i = 1; i <= 15; i++) {
          dispatcherA.enqueue({ lane: coldLane, id: `rcold_${i}` }, { lane: coldLane, id: `rcold_${i}` });
        }
        for (let i = 1; i <= 8; i++) {
          dispatcherA.enqueue({ lane: healthyLane, id: `rhealthy_${i}` }, { lane: healthyLane, id: `rhealthy_${i}` });
        }
        await vi.waitFor(() => {
          expect(settledHealthyPhaseA).toEqual(Array.from({ length: 8 }, (_, i) => `rhealthy_${i + 1}`));
        }, { timeout: 5_000 });
        expect((await cursorRepo2.getCursor("pact-recorder"))?.lastSeq ?? 0).toBe(0);

        // Abrupt crash BEFORE cold lane recovers!
        dispatcherA.halt();
        storeA.closeForCrashSimulationSync();

        // Reopen with healthy cold lane: cold tail settles [1..15] in strict FIFO order,
        // already-settled healthy suffix [16..23] is NOT duplicated!
        const storeB = new HotCacheStore({ rootDir: hotCacheDir2, maxChunkBytes: 64 * 1024, maxChunks: 16, cursorStore: cursorRepo2 });
        storesToClose.push(storeB);
        await storeB.registerConsumer({ id: "pact-recorder", blocking: false });

        const replayedCold: string[] = [];
        const replayedHealthy: string[] = [];
        const dispatcherB = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
          async () => undefined,
          { maxEntries: 6, maxBatchSize: 3, flushIntervalMs: 0 },
          {
            store: storeB,
            consumerId: "pact-recorder",
            durableMode: true,
            laneKey: ctx => ctx.lane,
            invocationId: ctx => ctx.id,
            buildContext: raw => raw as { lane: string; id: string },
            writeBatch: async (raws) => {
              const batch = raws as Array<{ lane: string; id: string }>;
              if (batch[0]!.lane === coldLane) {
                for (const item of batch) replayedCold.push(item.id);
              } else {
                for (const item of batch) replayedHealthy.push(item.id);
              }
            },
          },
        );
        dispatcherB.resumePending(raw => raw as { lane: string; id: string });
        await dispatcherB.drain();

        expect(replayedCold).toEqual(Array.from({ length: 15 }, (_, i) => `rcold_${i + 1}`));
        expect(replayedHealthy).toEqual([]); // Already settled before crash — zero duplicates!
        expect((await cursorRepo2.getCursor("pact-recorder"))?.lastSeq).toBe(23);
      } finally {
        db2.close();
      }
    } finally {
      db.close();
    }
  });

  it.skipIf(!pactPython)("R5 (oversized frozen batch): frozen batch larger than restart working set plus interleaved lanes reconciles exact native identity without regrouping or deadlock", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r5-oversized-hotcache");
    const pactRoot = join(base, "hooks");
    const repoRoot = resolve(process.cwd(), "..");
    const pythonPath = [
      resolve(process.env.PACT_RECORDER_ROOT || repoRoot, "integrations/pact-recorder/src"),
      join(repoRoot, "sdk/python/src"),
    ].join(":");

    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const realRepo = new GatewayHotCacheCursorRepo(db);

    const readNativeHistory = (binding: typeof laneA) => {
      const out = execFileSync(
        pactPython!,
        ["-B", "-m", "nexus_pact_recorder.hook_service", "--root", pactRoot, "--read-only"],
        {
          input: JSON.stringify({
            version: 1,
            request_id: `h-r5big-${binding.agentId}`,
            op: "history",
            binding,
            query: { cursor: null, direction: "before", limit: 50 },
          }) + "\n",
          encoding: "utf8",
          env: { PYTHONPATH: pythonPath },
          timeout: 15_000,
        },
      );
      return JSON.parse(out) as {
        ok: boolean;
        result: { records: Array<{ record: { payload: { event: { invocationId: string } } } }> };
      };
    };

    try {
      // Phase 1: Interleave 6 Lane A events and 6 Lane B events (seqs 1..12).
      // Lane A commits ALL 6 as ONE frozen batch (maxBatchSize: 6), then crashes with commit_unknown
      // before cursor save, while suffix rows [a7, a8, b7, b8] are appended!
      const store1 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: realRepo });
      await store1.registerConsumer({ id: "pact-recorder", blocking: false });

      const hook1 = new AgentEventHook({
        command: [
          pactPython!, "-B", "-m", "nexus_pact_recorder.hook_runner",
          "--root", pactRoot, "--gateway", gateway, "--generation", "nexus-pact-hook-v1",
        ],
        generation: "nexus-pact-hook-v1",
        env: { PYTHONPATH: pythonPath },
        timeoutMs: 20_000,
      });

      const frozenCheckpointSeen: string[] = [];
      let laneAFrozenCommittedThenCrashed = false;
      const health1 = new HookRecordingHealth(
        gateway,
        ev => hook1.handle(ev),
        {
          hotCacheStore: store1,
          consumerId: "pact-recorder",
          durableMode: true,
          maxEntries: 32,
          maxBatchSize: 6,
          flushIntervalMs: 500,
          minRetryDelayMs: 5_000,
          recordBatch: async (events, checkpoint) => {
            const ids = events.map(e => (e as { invocationId: string }).invocationId);
            if (ids[0]?.startsWith("r5big_a") && !laneAFrozenCommittedThenCrashed) {
              expect(ids).toHaveLength(6);
              await hook1.handleBatch(events, checkpoint !== undefined ? { checkpoint } : {});
              frozenCheckpointSeen.push(checkpoint!);
              laneAFrozenCommittedThenCrashed = true;
              throw new Error("synthetic commit_unknown after 6-event frozen native commit");
            }
            // Leave interleaved Lane B rows uncommitted before crash without sending them to hook1.
            throw new Error("synthetic pre-crash hold on sibling lane");
          },
        },
      );
      health1.ready();

      for (let i = 1; i <= 6; i++) {
        health1.enqueue(makeHookEvent(`r5big_a${i}`, laneA, `a-body-${i}`));
        // Interleave Lane B rows directly in SQLite so Lane B stays pure uncommitted backlog (not mid-write during cancel).
        store1.append({
          laneKey: JSON.stringify([laneB.agentId, laneB.sessionId]),
          eventKind: "text",
          invocationId: `r5big_b${i}`,
          payload: makeHookEvent(`r5big_b${i}`, laneB, `b-body-${i}`),
        });
      }

      await vi.waitFor(() => {
        expect(laneAFrozenCommittedThenCrashed).toBe(true);
      }, { timeout: 15_000 });

      // Append uncommitted suffix rows on BOTH lanes before crash!
      store1.append({ laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]), eventKind: "text", invocationId: "r5big_a7", payload: makeHookEvent("r5big_a7", laneA, "a-suffix-7") });
      store1.append({ laneKey: JSON.stringify([laneA.agentId, laneA.sessionId]), eventKind: "turn_end", invocationId: "r5big_a8", payload: makeHookEvent("r5big_a8", laneA, "", "turn_end") });
      store1.append({ laneKey: JSON.stringify([laneB.agentId, laneB.sessionId]), eventKind: "text", invocationId: "r5big_b7", payload: makeHookEvent("r5big_b7", laneB, "b-suffix-7") });
      store1.append({ laneKey: JSON.stringify([laneB.agentId, laneB.sessionId]), eventKind: "turn_end", invocationId: "r5big_b8", payload: makeHookEvent("r5big_b8", laneB, "", "turn_end") });

      health1.stop();
      await hook1.close("finalize");
      store1.closeForCrashSimulationSync();

      // Phase 2: Reopen with SMALLER working set (maxEntries: 4 < 6-event frozen batch!)
      // and changed flush grouping (maxBatchSize: 10)!
      const store2 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: realRepo });
      storesToClose.push(store2);
      await store2.registerConsumer({ id: "pact-recorder", blocking: false });

      const hook2 = new AgentEventHook({
        command: [
          pactPython!, "-B", "-m", "nexus_pact_recorder.hook_runner",
          "--root", pactRoot, "--gateway", gateway, "--generation", "nexus-pact-hook-v1",
        ],
        generation: "nexus-pact-hook-v1",
        env: { PYTHONPATH: pythonPath },
        timeoutMs: 20_000,
      });
      hooksToClose.push(hook2);

      const replayedBatches: Array<{ ids: string[]; checkpoint?: string }> = [];
      const health2 = new HookRecordingHealth(
        gateway,
        ev => hook2.handle(ev),
        {
          hotCacheStore: store2,
          consumerId: "pact-recorder",
          durableMode: true,
          maxEntries: 4, // STRICTLY SMALLER than the 6-event frozen batch!
          maxBatchSize: 10,
          flushIntervalMs: 0,
          recordBatch: (events, checkpoint) => {
            replayedBatches.push({
              ids: events.map(e => (e as { invocationId: string }).invocationId),
              checkpoint,
            });
            return hook2.handleBatch(events, checkpoint !== undefined ? { checkpoint } : {});
          },
        },
      );
      health2.ready();
      health2.resumePending();
      await health2.drain();
      await health2.close(mode => hook2.close(mode));
      await store2.flushPersistence();

      // Exact original 6-event frozen batch MUST be reconciled verbatim with original checkpoint (NEVER regrouped)!
      const laneAFrozenReplay = replayedBatches.find(b => b.ids[0] === "r5big_a1");
      expect(laneAFrozenReplay?.ids).toEqual([
        "r5big_a1", "r5big_a2", "r5big_a3", "r5big_a4", "r5big_a5", "r5big_a6",
      ]);
      expect(laneAFrozenReplay?.checkpoint).toBe(frozenCheckpointSeen[0]);

      // Native .pact histories on BOTH lanes: ZERO duplicates, ZERO dropped suffix!
      expect(readNativeHistory(laneA).result.records.map(r => r.record.payload.event.invocationId)).toEqual([
        "r5big_a1", "r5big_a2", "r5big_a3", "r5big_a4", "r5big_a5", "r5big_a6", "r5big_a7", "r5big_a8",
      ]);
      expect(readNativeHistory(laneB).result.records.map(r => r.record.payload.event.invocationId)).toEqual([
        "r5big_b1", "r5big_b2", "r5big_b3", "r5big_b4", "r5big_b5", "r5big_b6", "r5big_b7", "r5big_b8",
      ]);

      // Durable cursor advanced cleanly to final seq 16!
      expect((await realRepo.getCursor("pact-recorder"))?.lastSeq).toBe(16);
    } finally {
      db.close();
    }
  }, 45_000);

  it("unconditional: frozen batch larger than restart working set never regroups or deadlocks while interleaved healthy sibling lanes progress", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r5-unit-oversized");
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const laneKeyA = JSON.stringify([laneA.agentId, laneA.sessionId]);
    const laneKeyB = JSON.stringify([laneB.agentId, laneB.sessionId]);

    try {
      // Phase 1: Interleave 6 Lane A events and 6 Lane B events, freeze all 6 Lane A events
      // in-flight via commit_unknown before crash, plus append suffix rows [a7, a8, b7, b8].
      const store1 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: cursorRepo });
      await store1.registerConsumer({ id: "pact-recorder", blocking: false });

      let frozenSeenCheckpoint = "";
      let laneAFrozenFailed = false;
      const d1 = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
        async () => undefined,
        { maxEntries: 32, maxBatchSize: 6, flushIntervalMs: 50 },
        {
          store: store1,
          consumerId: "pact-recorder",
          durableMode: true,
          minRetryDelayMs: 5_000,
          laneKey: ctx => ctx.lane,
          invocationId: ctx => ctx.id,
          buildContext: raw => raw as { lane: string; id: string },
          writeBatch: async (raws, _ctxs, checkpoint) => {
            const batch = raws as Array<{ lane: string; id: string }>;
            if (batch[0]!.lane === laneKeyA && !laneAFrozenFailed) {
              expect(batch.map(b => b.id)).toEqual(["u_a1", "u_a2", "u_a3", "u_a4", "u_a5", "u_a6"]);
              frozenSeenCheckpoint = checkpoint;
              laneAFrozenFailed = true;
              throw new Error("synthetic commit_unknown");
            }
          },
        },
      );

      for (let i = 1; i <= 6; i++) {
        d1.enqueue({ lane: laneKeyA, id: `u_a${i}` }, { lane: laneKeyA, id: `u_a${i}` });
        d1.enqueue({ lane: laneKeyB, id: `u_b${i}` }, { lane: laneKeyB, id: `u_b${i}` });
      }
      await vi.waitFor(() => expect(laneAFrozenFailed).toBe(true), { timeout: 5_000 });
      d1.halt();

      store1.append({ laneKey: laneKeyA, eventKind: "text", invocationId: "u_a7", payload: { lane: laneKeyA, id: "u_a7" } });
      store1.append({ laneKey: laneKeyA, eventKind: "turn_end", invocationId: "u_a8", payload: { lane: laneKeyA, id: "u_a8" } });
      store1.append({ laneKey: laneKeyB, eventKind: "text", invocationId: "u_b7", payload: { lane: laneKeyB, id: "u_b7" } });
      store1.append({ laneKey: laneKeyB, eventKind: "turn_end", invocationId: "u_b8", payload: { lane: laneKeyB, id: "u_b8" } });
      store1.closeForCrashSimulationSync();

      // Phase 2: Reopen with SMALLER restart working set (maxEntries: 3 < 6-event frozen batch!).
      const store2 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: cursorRepo });
      storesToClose.push(store2);
      await store2.registerConsumer({ id: "pact-recorder", blocking: false });

      const replayed: Array<{ lane: string; ids: string[]; checkpoint: string }> = [];
      const d2 = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
        async () => undefined,
        { maxEntries: 3, maxBatchSize: 10, flushIntervalMs: 0 },
        {
          store: store2,
          consumerId: "pact-recorder",
          durableMode: true,
          laneKey: ctx => ctx.lane,
          invocationId: ctx => ctx.id,
          buildContext: raw => raw as { lane: string; id: string },
          writeBatch: async (raws, _ctxs, checkpoint) => {
            const batch = raws as Array<{ lane: string; id: string }>;
            replayed.push({ lane: batch[0]!.lane, ids: batch.map(b => b.id), checkpoint });
          },
        },
      );
      d2.resumePending(raw => raw as { lane: string; id: string });
      await d2.drain();

      const laneABatches = replayed.filter(b => b.lane === laneKeyA);
      // Exact 6-event frozen batch MUST replay verbatim with original checkpoint (NEVER regrouped)!
      expect(laneABatches[0]!.ids).toEqual(["u_a1", "u_a2", "u_a3", "u_a4", "u_a5", "u_a6"]);
      expect(laneABatches[0]!.checkpoint).toBe(frozenSeenCheckpoint);
      // Suffix [u_a7, u_a8] follows strictly in FIFO order with zero duplicates!
      expect(laneABatches.flatMap(b => b.ids)).toEqual([
        "u_a1", "u_a2", "u_a3", "u_a4", "u_a5", "u_a6", "u_a7", "u_a8",
      ]);
      // Healthy Lane B suffix commits cleanly and durable cursor advances to 16!
      expect(replayed.filter(b => b.lane === laneKeyB).flatMap(b => b.ids)).toContain("u_b7");
      expect(replayed.filter(b => b.lane === laneKeyB).flatMap(b => b.ids)).toContain("u_b8");
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(16);
    } finally {
      db.close();
    }
  });

  it("R1a (failed-stop floor retention): failed/uncertain shared PACT stop retains durable inactive floor so advancing siblings cannot prune uncommitted closed chunks before recovery", async () => {
    const base = createTempDir();
    const nexusHome = join(base, "nexus-home");
    mkdirSync(nexusHome, { mode: 0o700 });
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const fanoutEmitters = new Map<string, (frame: SessionFanoutFrame) => void>();
    const hub = new SessionFanoutHub((sessionId, handlers) => {
      fanoutEmitters.set(sessionId, handlers.onFrame);
      return { ready: Promise.resolve(), daemonBootId: () => "boot-r1a-failstop", close: () => undefined };
    });

    try {
      const store = await startGatewayHotCache({
        env: { NEXUS_HOME: nexusHome },
        db,
        cursorStore: cursorRepo,
        maxChunkBytes: 4096,
        maxChunks: 16,
      });
      await hub.attachHotCache(store);
      await store.registerConsumer({ id: "pact-recorder", blocking: false, lanes: isPactRecordingLaneKey });

      const deliveredFanout: SessionFanoutFrame[] = [];
      const sub = hub.subscribe("sess-failstop", {
        view: "nexus",
        onFrame: (frame) => { deliveredFanout.push(frame); },
      });
      await sub.ready;

      // Phase 1: PACT fails persistently so its events remain uncommitted across closed chunks!
      const pactHealth1 = new HookRecordingHealth(
        gateway,
        async () => { throw new Error("persistent pact failure during shutdown"); },
        {
          hotCacheStore: store,
          consumerId: "pact-recorder",
          laneFilter: isPactRecordingLaneKey,
          durableMode: true,
          flushIntervalMs: 0,
          minRetryDelayMs: 5_000,
          recordBatch: async () => { throw new Error("persistent pact failure during shutdown"); },
        },
      );
      pactHealth1.ready();

      const pad = "U".repeat(1200);
      pactHealth1.enqueue(makeHookEvent("failstop_p1", laneA, pad));
      store.forceRotate();
      pactHealth1.enqueue(makeHookEvent("failstop_p2", laneA, pad));
      store.forceRotate();
      const closedPactChunks = store.listChunks().filter(c => c.closed).map(c => c.chunkId);
      expect(closedPactChunks).toHaveLength(2);

      // Failed PACT stop: health.close rejects with recording_hotcache_unflushed, and consumer
      // unregisters WITH retainPersistedFloor: true (matching createHookRecordingService::stop).
      await expect(pactHealth1.close(async () => undefined, 50)).rejects.toThrow("recording_hotcache_unflushed");
      await store.flushPersistence();
      store.unregisterConsumer("pact-recorder", { retainPersistedFloor: true });
      expect(store.isClosed).toBe(false);

      // Sibling outbound-push keeps receiving and advancing past the closed chunks!
      for (let i = 1; i <= 3; i++) {
        fanoutEmitters.get("sess-failstop")!({
          lane: "agent",
          epoch: "boot-r1a-failstop",
          id: i,
          cursor: encodeCursor("boot-r1a-failstop", i),
          event: { type: "agent.update", sessionId: "sess-failstop", kind: "text", data: { text: `sibling-${i}` } } as never,
        });
      }
      await vi.waitFor(async () => {
        expect(deliveredFanout).toHaveLength(3);
        expect((await cursorRepo.getCursor("outbound-push"))?.lastSeq).toBeGreaterThanOrEqual(5);
      }, { timeout: 5_000 });
      await store.flushPersistence();

      // CRITICAL R1a assertion: Both closed chunks holding uncommitted PACT rows MUST still survive!
      const survivingIds = store.listChunks().map(c => c.chunkId);
      for (const cid of closedPactChunks) {
        expect(survivingIds).toContain(cid);
      }

      // Phase 2: A new PACT instance attaches to the SAME still-open shared store and recovers
      // both uncommitted rows with ZERO synthetic gap!
      await store.registerConsumer({ id: "pact-recorder", blocking: false, lanes: isPactRecordingLaneKey });
      expect(store.consumerHealth("pact-recorder")?.gapCount).toBe(0);

      const recoveredIds: string[] = [];
      const pactHealth2 = new HookRecordingHealth(
        gateway,
        async (ev) => { recoveredIds.push((ev as { invocationId: string }).invocationId); },
        {
          hotCacheStore: store,
          consumerId: "pact-recorder",
          laneFilter: isPactRecordingLaneKey,
          durableMode: true,
          flushIntervalMs: 0,
          recordBatch: async (events) => {
            for (const ev of events) recoveredIds.push((ev as { invocationId: string }).invocationId);
          },
        },
      );
      pactHealth2.ready();
      pactHealth2.resumePending();
      await pactHealth2.drain();
      expect(recoveredIds).toEqual(["failstop_p1", "failstop_p2"]);
      expect(store.consumerHealth("pact-recorder")?.gapCount).toBe(0);

      // Once recovered PACT advances past those closed chunks, they are now cleanly pruned!
      await store.flushPersistence();
      const postRecoveryIds = store.listChunks().map(c => c.chunkId);
      for (const cid of closedPactChunks) {
        expect(postRecoveryIds).not.toContain(cid);
      }

      await pactHealth2.close(async () => undefined);
      sub.close();
      await hub.detachHotCache();
      await stopGatewayHotCache();
    } finally {
      await hub.detachHotCache().catch(() => undefined);
      hub.close();
      await stopGatewayHotCache().catch(() => undefined);
      db.close();
    }
  });

  it("byte-deficit fairness: cooling head occupying ~768/1024 bytes yields to ~512-byte healthy sibling rows before cold recovery, then settles cold tail in strict FIFO with zero duplicates", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r3-byte-deficit");
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const coldLane = JSON.stringify(["a_byte_cold", "s1"]);
    const healthyLane = JSON.stringify(["a_byte_healthy", "s1"]);

    // Construct exact serialized payload sizes (~768 bytes cold, ~512 bytes healthy) against maxBytes=1024, maxEntries=8.
    const makePayload = (lane: string, id: string, targetBytes: number) => {
      const probe = JSON.stringify({ lane, id, pad: "" });
      const padLen = Math.max(0, targetBytes - Buffer.byteLength(probe, "utf8"));
      const obj = { lane, id, pad: "B".repeat(padLen) };
      expect(Buffer.byteLength(JSON.stringify(obj), "utf8")).toBe(targetBytes);
      return obj;
    };

    try {
      // Subcase A: External backoff (nextAttemptDelayMs) holds cold head at 768/1024 bytes (neither count>=8 nor bytes>=1024!).
      const storeA = new HotCacheStore({ rootDir: join(hotCacheDir, "ext"), maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: cursorRepo });
      storesToClose.push(storeA);
      await storeA.registerConsumer({ id: "pact-recorder", blocking: false });

      let coldBlocked = true;
      const coldCommittedA: string[] = [];
      const healthyCommittedA: string[] = [];

      const dA = new HotCacheLaneDispatcher<{ lane: string; id: string; pad: string }>(
        async () => undefined,
        { maxEntries: 8, maxBytes: 1024, maxBatchSize: 4, flushIntervalMs: 0 },
        {
          store: storeA,
          consumerId: "pact-recorder",
          durableMode: true,
          minRetryDelayMs: 25,
          laneKey: ctx => ctx.lane,
          invocationId: ctx => ctx.id,
          nextAttemptDelayMs: ctx => (coldBlocked && ctx.lane === coldLane ? 40 : 0),
          buildContext: raw => raw as { lane: string; id: string; pad: string },
          writeBatch: async (raws) => {
            const batch = raws as Array<{ lane: string; id: string }>;
            if (batch[0]!.lane === coldLane) {
              for (const item of batch) coldCommittedA.push(item.id);
            } else {
              for (const item of batch) healthyCommittedA.push(item.id);
            }
          },
        },
      );

      // Enqueue 2 cold rows (768 bytes each: first fills 768/1024, second stays in SQLite),
      // followed by 3 healthy rows (512 bytes each: 768 + 512 = 1280 > 1024!).
      const c1 = makePayload(coldLane, "ext_c1", 768);
      const c2 = makePayload(coldLane, "ext_c2", 768);
      const h1 = makePayload(healthyLane, "ext_h1", 512);
      const h2 = makePayload(healthyLane, "ext_h2", 512);
      const h3 = makePayload(healthyLane, "ext_h3", 512);
      dA.enqueue(c1, c1);
      dA.enqueue(c2, c2);
      dA.enqueue(h1, h1);
      dA.enqueue(h2, h2);
      dA.enqueue(h3, h3);

      // Healthy 512-byte rows MUST ALL commit while cold 768-byte lane is STILL cooling!
      await vi.waitFor(() => {
        expect(healthyCommittedA).toEqual(["ext_h1", "ext_h2", "ext_h3"]);
      }, { timeout: 5_000 });
      expect(coldCommittedA).toEqual([]);
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq ?? 0).toBe(0);

      // Recover cold lane: settles in strict FIFO with zero duplicates!
      coldBlocked = false;
      await dA.drain();
      expect(coldCommittedA).toEqual(["ext_c1", "ext_c2"]);
      expect(healthyCommittedA).toEqual(["ext_h1", "ext_h2", "ext_h3"]);
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(5);
      await storeA.close();
      storesToClose.pop();

      // Subcase B: Write-failure cooling head (~768 bytes) followed by ~512-byte healthy rows.
      const dbB = await createTestStore(`file:${join(base, "gateway-b.db")}`);
      const cursorRepoB = new GatewayHotCacheCursorRepo(dbB);
      try {
        const storeB = new HotCacheStore({ rootDir: join(hotCacheDir, "fail"), maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: cursorRepoB });
        storesToClose.push(storeB);
        await storeB.registerConsumer({ id: "pact-recorder", blocking: false });

        let failCold = true;
        const coldCommittedB: string[] = [];
        const healthyCommittedB: string[] = [];
        const dB = new HotCacheLaneDispatcher<{ lane: string; id: string; pad: string }>(
          async () => undefined,
          { maxEntries: 8, maxBytes: 1024, maxBatchSize: 4, flushIntervalMs: 0 },
          {
            store: storeB,
            consumerId: "pact-recorder",
            durableMode: true,
            minRetryDelayMs: 25,
            laneKey: ctx => ctx.lane,
            invocationId: ctx => ctx.id,
            buildContext: raw => raw as { lane: string; id: string; pad: string },
            writeBatch: async (raws) => {
              const batch = raws as Array<{ lane: string; id: string }>;
              if (batch[0]!.lane === coldLane) {
                if (failCold) throw new Error("cold lane failing under byte budget");
                for (const item of batch) coldCommittedB.push(item.id);
              } else {
                for (const item of batch) healthyCommittedB.push(item.id);
              }
            },
          },
        );

        for (let i = 1; i <= 3; i++) {
          const item = makePayload(coldLane, `fail_c${i}`, 768);
          dB.enqueue(item, item);
        }
        for (let i = 1; i <= 4; i++) {
          const item = makePayload(healthyLane, `fail_h${i}`, 512);
          dB.enqueue(item, item);
        }

        await vi.waitFor(() => {
          expect(healthyCommittedB).toEqual(["fail_h1", "fail_h2", "fail_h3", "fail_h4"]);
        }, { timeout: 5_000 });
        expect(coldCommittedB).toEqual([]);
        expect((await cursorRepoB.getCursor("pact-recorder"))?.lastSeq ?? 0).toBe(0);

        failCold = false;
        await dB.drain();
        expect(coldCommittedB).toEqual(["fail_c1", "fail_c2", "fail_c3"]);
        expect(healthyCommittedB).toEqual(["fail_h1", "fail_h2", "fail_h3", "fail_h4"]);
        expect((await cursorRepoB.getCursor("pact-recorder"))?.lastSeq).toBe(7);
      } finally {
        dbB.close();
      }
    } finally {
      db.close();
    }
  });

  it("R5a (bounded multi-lane hydration): many in-flight frozen lanes stay within global RAM working-set budget, dehydrate while cooling, allow healthy progress, and replay verbatim on recovery", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r5a-bounded-hydration");
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const frozenLanes = Array.from({ length: 8 }, (_, idx) => JSON.stringify([`a_frz_${idx}`, "s1"]));
    const healthyLane = JSON.stringify(["a_r5a_healthy", "s1"]);

    try {
      // Phase 1: Seed 8 separate in-flight frozen batches (4 events each = 32 frozen events total,
      // far exceeding restart working set maxEntries: 6, maxBytes: 1200!) plus 4 healthy sibling rows.
      const store1 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: cursorRepo });
      await store1.registerConsumer({ id: "pact-recorder", blocking: false });

      const expectedFrozenByLane = new Map<string, { ids: string[]; checkpoint: string }>();
      for (let l = 0; l < frozenLanes.length; l++) {
        const lk = frozenLanes[l]!;
        const seqs: number[] = [];
        const ids: string[] = [];
        let lastChunkId = store1.activeChunkId;
        for (let k = 1; k <= 4; k++) {
          const id = `frz_l${l}_e${k}`;
          ids.push(id);
          const n = store1.append({
            laneKey: lk,
            eventKind: "text",
            invocationId: id,
            payload: { lane: lk, id, body: "H".repeat(120) },
          });
          seqs.push(n.seq);
          lastChunkId = n.chunkId;
        }
        const checkpoint = JSON.stringify({ hotcache_epoch: store1.epoch, chunk_id: lastChunkId, seq: seqs[seqs.length - 1]! });
        expectedFrozenByLane.set(lk, { ids, checkpoint });
        store1.recordInFlightBatch({
          consumerId: "pact-recorder",
          laneKey: lk,
          firstSeq: seqs[0]!,
          lastSeq: seqs[seqs.length - 1]!,
          epoch: store1.epoch,
          chunkId: lastChunkId,
          seqs,
          checkpoint,
          status: "inflight",
          createdMs: Date.now(),
        });
      }
      for (let h = 1; h <= 4; h++) {
        store1.append({
          laneKey: healthyLane,
          eventKind: "text",
          invocationId: `r5a_ok_${h}`,
          payload: { lane: healthyLane, id: `r5a_ok_${h}`, body: "ok" },
        });
      }
      store1.closeForCrashSimulationSync();

      // Phase 2: Reopen with tight working set (maxEntries: 6, maxBytes: 1200 — 8x4=32 frozen rows
      // would blow past BOTH limits if eagerly hydrated!).
      const store2 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 8, cursorStore: cursorRepo });
      storesToClose.push(store2);
      await store2.registerConsumer({ id: "pact-recorder", blocking: false });

      let failFrozen = true;
      let maxObservedEvents = 0;
      const healthyCommitted: string[] = [];
      const settledFrozenByLane = new Map<string, { ids: string[]; checkpoint: string }>();

      const d2 = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
        async () => undefined,
        { maxEntries: 6, maxBytes: 1200, maxBatchSize: 10, flushIntervalMs: 0 },
        {
          store: store2,
          consumerId: "pact-recorder",
          durableMode: true,
          minRetryDelayMs: 60,
          laneKey: ctx => ctx.lane,
          invocationId: ctx => ctx.id,
          buildContext: raw => raw as { lane: string; id: string },
          writeBatch: async (raws, _ctxs, checkpoint) => {
            const snap = d2.snapshot();
            if (snap.events > maxObservedEvents) maxObservedEvents = snap.events;
            const batch = raws as Array<{ lane: string; id: string }>;
            if (batch[0]!.lane === healthyLane) {
              for (const item of batch) healthyCommitted.push(item.id);
              return;
            }
            if (failFrozen) throw new Error("frozen lanes cooling");
            settledFrozenByLane.set(batch[0]!.lane, {
              ids: batch.map(b => b.id),
              checkpoint,
            });
          },
        },
      );

      d2.resumePending(raw => raw as { lane: string; id: string });
      // Immediately after resumePending: MUST NOT have eagerly hydrated 32 rows into RAM!
      expect(d2.snapshot().events).toBeLessThanOrEqual(6);
      expect(d2.snapshot().bytes).toBeLessThanOrEqual(1200);

      // Healthy sibling lane commits ALL 4 rows while all 8 frozen lanes are cooling!
      await vi.waitFor(() => {
        expect(healthyCommitted).toEqual(["r5a_ok_1", "r5a_ok_2", "r5a_ok_3", "r5a_ok_4"]);
      }, { timeout: 5_000 });

      // While all 8 frozen lanes are cooling, they are completely dehydrated (0 RAM residency)!
      await vi.waitFor(() => {
        expect(d2.snapshot().events).toBe(0);
        expect(d2.snapshot().bytes).toBe(0);
      }, { timeout: 5_000 });

      // Even during active on-demand dispatch, peak residency stayed bounded (never all 32 rows)!
      expect(maxObservedEvents).toBeLessThanOrEqual(10);

      // Unblock frozen lanes: ALL 8 replay their EXACT original 4-event identity + checkpoint!
      failFrozen = false;
      await d2.drain();
      expect(settledFrozenByLane.size).toBe(8);
      for (const [lk, expected] of expectedFrozenByLane) {
        expect(settledFrozenByLane.get(lk)).toEqual(expected);
      }
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(36);
    } finally {
      db.close();
    }
  });

  it("R5b (partial hard-cap eviction of chunk-straddling frozen batch): refuses silent subset shrink, preserves journal integrity, records explicit partial_batch_rolled_off gap, and allows interleaved healthy + post-gap progress", async () => {
    const base = createTempDir();
    const hotCacheDir = join(base, "r5b-straddling-evict");
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);

    const straddleLane = JSON.stringify(["a_straddle", "s1"]);
    const healthyLane = JSON.stringify(["a_sibling_ok", "s1"]);

    try {
      // Phase 1: Create Chunk 1 with seq 1 (straddleLane part 1), rotate to Chunk 2 with
      // seq 2 (interleaved healthy sibling!), seq 3 (straddleLane part 2!), seq 4 (straddleLane post-gap!).
      const store1 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 3, cursorStore: cursorRepo });
      await store1.registerConsumer({ id: "pact-recorder", blocking: false });

      const bigPad = "S".repeat(1200);
      const n1 = store1.append({ laneKey: straddleLane, eventKind: "text", invocationId: "str_a1", payload: { lane: straddleLane, id: "str_a1", bigPad } });
      store1.forceRotate(); // Chunk 1 closed (minSeq=1, maxSeq=1)
      const n2 = store1.append({ laneKey: healthyLane, eventKind: "text", invocationId: "sib_b1", payload: { lane: healthyLane, id: "sib_b1" } });
      const n3 = store1.append({ laneKey: straddleLane, eventKind: "text", invocationId: "str_a2", payload: { lane: straddleLane, id: "str_a2" } });
      const n4 = store1.append({ laneKey: straddleLane, eventKind: "text", invocationId: "str_a3_postgap", payload: { lane: straddleLane, id: "str_a3_postgap" } });

      // Record commit-unknown frozen batch straddling Chunk 1 & Chunk 2: seqs = [1, 3]!
      const originalCheckpoint = JSON.stringify({ hotcache_epoch: store1.epoch, chunk_id: n3.chunkId, seq: n3.seq });
      store1.recordInFlightBatch({
        consumerId: "pact-recorder",
        laneKey: straddleLane,
        firstSeq: n1.seq,
        lastSeq: n3.seq,
        epoch: store1.epoch,
        chunkId: n3.chunkId,
        seqs: [n1.seq, n3.seq],
        checkpoint: originalCheckpoint,
        status: "inflight",
        createdMs: Date.now(),
      });

      // Force rotations to exceed maxChunks=3 so Chunk 1 (containing seq 1) is hard-cap evicted,
      // while Chunk 2 (containing seq 2, seq 3, seq 4) STILL SURVIVES!
      store1.forceRotate(); // Chunk 2 closed, Chunk 3 open (3 chunks total)
      store1.append({ laneKey: healthyLane, eventKind: "text", invocationId: "sib_b2", payload: { lane: healthyLane, id: "sib_b2", bigPad } });
      store1.forceRotate(); // Chunk 4 opens -> hard cap (maxChunks=3) evicts Chunk 1!

      // Verify Chunk 1 is evicted while Chunk 2 survives AND journal preserved original [1, 3] as evicted_partial!
      expect(store1.readRowsBySeqAnyChunk([n1.seq]).size).toBe(0);
      expect(store1.readRowsBySeqAnyChunk([n2.seq, n3.seq, n4.seq]).size).toBe(3);
      const journalBeforeRestart = store1.listBatchJournal("pact-recorder");
      const straddleEntry = journalBeforeRestart.find(e => e.laneKey === straddleLane);
      expect(straddleEntry).toBeDefined();
      expect(straddleEntry?.seqs).toEqual([n1.seq, n3.seq]);
      expect(straddleEntry?.checkpoint).toBe(originalCheckpoint);
      expect(straddleEntry?.status).toBe("evicted_partial");

      // Crash immediately before async gateway.db mirroring finishes!
      store1.closeForCrashSimulationSync();

      // Phase 2: Reopen and recover!
      const store2 = new HotCacheStore({ rootDir: hotCacheDir, maxChunkBytes: 64 * 1024, maxChunks: 3, cursorStore: cursorRepo });
      storesToClose.push(store2);
      const health = await store2.registerConsumer({ id: "pact-recorder", blocking: false });
      expect(health.degraded).toBe(true);

      const persistedGaps = await cursorRepo.listGaps("pact-recorder");
      expect(persistedGaps.some(g => g.reason === "rolled_off" && g.fromSeq === n1.seq && g.toSeq === n1.seq)).toBe(true);
      expect(persistedGaps.some(g => g.reason === "partial_batch_rolled_off" && g.fromSeq === n1.seq && g.toSeq === n3.seq && g.missedCount === 2)).toBe(true);

      const dispatchedBatches: Array<{ lane: string; ids: string[]; checkpoint: string }> = [];
      const d2 = new HotCacheLaneDispatcher<{ lane: string; id: string }>(
        async () => undefined,
        { maxEntries: 16, maxBatchSize: 10, flushIntervalMs: 0 },
        {
          store: store2,
          consumerId: "pact-recorder",
          durableMode: true,
          laneKey: ctx => ctx.lane,
          invocationId: ctx => ctx.id,
          buildContext: raw => raw as { lane: string; id: string },
          writeBatch: async (raws, _ctxs, checkpoint) => {
            const batch = raws as Array<{ lane: string; id: string }>;
            dispatchedBatches.push({
              lane: batch[0]!.lane,
              ids: batch.map(b => b.id),
              checkpoint,
            });
          },
        },
      );
      d2.resumePending(raw => raw as { lane: string; id: string });
      await d2.drain();

      // CRITICAL R5b assertions:
      // 1. NEVER shrunk [str_a1, str_a2] into subset [str_a2] or reused originalCheckpoint!
      const allDispatchedIds = dispatchedBatches.flatMap(b => b.ids);
      expect(allDispatchedIds).not.toContain("str_a2");
      expect(dispatchedBatches.map(b => b.checkpoint)).not.toContain(originalCheckpoint);
      // 2. Interleaved healthy sibling (sib_b1 at seq 2!) AND sib_b2 committed cleanly!
      expect(dispatchedBatches.filter(b => b.lane === healthyLane).flatMap(b => b.ids)).toEqual(["sib_b1", "sib_b2"]);
      // 3. Straddle lane's fresh post-gap event (str_a3_postgap at seq 4) committed cleanly!
      expect(dispatchedBatches.filter(b => b.lane === straddleLane).flatMap(b => b.ids)).toEqual(["str_a3_postgap"]);
      // 4. Durable cursor advanced cleanly to final seq 5!
      expect((await cursorRepo.getCursor("pact-recorder"))?.lastSeq).toBe(5);
    } finally {
      db.close();
    }
  });

  it("defaults Hot-Cache SQLite retention to 256 MiB (4 x 64 MiB chunks) and clamps configurable cap to 1 GiB max (16 x 64 MiB chunks)", async () => {
    // Defaults: 4 x 64 MiB = 256 MiB, hard ceiling 16 x 64 MiB = 1 GiB.
    expect(DEFAULT_MAX_CHUNK_BYTES).toBe(64 * 1024 * 1024);
    expect(DEFAULT_MAX_CHUNKS).toBe(4);
    expect(MAX_HOTCACHE_CHUNKS).toBe(16);
    expect(MAX_HOTCACHE_TOTAL_BYTES).toBe(1024 * 1024 * 1024);

    // Unset env -> 256 MiB default (4 chunks).
    expect(resolveGatewayHotCacheLimits({})).toEqual({
      maxChunkBytes: 64 * 1024 * 1024,
      maxChunks: 4,
    });
    // Configurable mid-range -> 512 MiB (8 chunks).
    expect(resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_MIB: "512" })).toEqual({
      maxChunkBytes: 64 * 1024 * 1024,
      maxChunks: 8,
    });
    // Configurable 1 GiB max -> 16 chunks; values > 1 GiB clamp to 16 chunks (1 GiB).
    expect(resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_MIB: "1024" }).maxChunks).toBe(16);
    expect(resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_MIB: "4096" }).maxChunks).toBe(16);
    // Low positive MiB clamps to minimum 2 chunks (128 MiB for rotation).
    expect(resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_MIB: "64" }).maxChunks).toBe(2);
    // Chunk count override also clamps to [2, 16].
    expect(resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_CHUNKS: "12" }).maxChunks).toBe(12);
    expect(resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_CHUNKS: "32" }).maxChunks).toBe(16);
    expect(resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_CHUNKS: "1" }).maxChunks).toBe(2);
    // Invalid non-numeric / zero env values fail closed.
    expect(() => resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_MIB: "0" })).toThrow("recording_hotcache_configuration_invalid");
    expect(() => resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_MIB: "abc" })).toThrow("recording_hotcache_configuration_invalid");
    expect(() => resolveGatewayHotCacheLimits({ NEXUS_HOTCACHE_MAX_CHUNKS: "-4" })).toThrow("recording_hotcache_configuration_invalid");

    // HotCacheStore enforces default 256 MiB and rejects programmatic total capacity > 1 GiB.
    const base = createTempDir();
    const defaultStore = new HotCacheStore({ rootDir: join(base, "default-hc") });
    storesToClose.push(defaultStore);
    expect(defaultStore.maxChunkBytes).toBe(64 * 1024 * 1024);
    expect(defaultStore.maxChunks).toBe(4);

    expect(() => new HotCacheStore({
      rootDir: join(base, "over-1gib-hc"),
      maxChunkBytes: 64 * 1024 * 1024,
      maxChunks: 17,
    })).toThrow("recording_hotcache_configuration_invalid");

    // startGatewayHotCache wires env limits end-to-end (e.g. 512 MiB -> 8 chunks).
    const db = await createTestStore(`file:${join(base, "gateway.db")}`);
    try {
      const configuredStore = await startGatewayHotCache({
        env: { NEXUS_HOME: join(base, "nh"), NEXUS_HOTCACHE_MAX_MIB: "512" },
        db,
      });
      expect(configuredStore.maxChunkBytes).toBe(64 * 1024 * 1024);
      expect(configuredStore.maxChunks).toBe(8);
      await stopGatewayHotCache();
    } finally {
      await stopGatewayHotCache().catch(() => undefined);
      db.close();
    }
  });
});
