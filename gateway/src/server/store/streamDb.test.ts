import { mkdtempSync, readFileSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";

import {
  DEFAULT_STREAM_DB_RETENTION_MS,
  GATEWAY_RETIRED_WHOLESALE_TABLES,
  GATEWAY_STREAM_REPLACED_CURSOR_TABLES,
  GatewayStreamDb,
  resolveGatewayStreamDbPath,
  StreamDbError,
} from "./streamDb";

describe("GatewayStreamDb (disposable remote-viewer stream.db)", () => {
  const dirs: string[] = [];

  afterEach(() => {
    while (dirs.length > 0) {
      rmSync(dirs.pop()!, { recursive: true, force: true });
    }
  });

  function tempNexusHome(): string {
    const dir = mkdtempSync(path.join(os.tmpdir(), "gw-stream-db-"));
    dirs.push(dir);
    return dir;
  }

  it("opens WAL-mode stream.db under gateway-plugin/, matches 9A1 14 retired tables + 2 cursor tables, and rejects symlinks", () => {
    const home = tempNexusHome();
    const dbPath = resolveGatewayStreamDbPath(home);
    expect(dbPath).toBe(path.join(home, "gateway-plugin", "stream.db"));

    // Cross-check exact 15 retire-review tables and 2 stream/24h cursor tables against scripts/store-parity/tables.txt.
    const tablesTxt = readFileSync(
      path.resolve(__dirname, "../../../../scripts/store-parity/tables.txt"),
      "utf8",
    );
    const retiredFromInventory = tablesTxt
      .split(/\r?\n/)
      .filter(Boolean)
      .map((l) => l.split(/\s+/))
      .filter(([, cls]) => cls === "retire-review")
      .map(([name]) => name)
      .sort();
    const streamCursorFromInventory = tablesTxt
      .split(/\r?\n/)
      .filter(Boolean)
      .map((l) => l.split(/\s+/))
      .filter(([, cls]) => cls === "stream/24h")
      .map(([name]) => name)
      .sort();
    expect([...GATEWAY_RETIRED_WHOLESALE_TABLES].sort()).toEqual(retiredFromInventory);
    expect(GATEWAY_RETIRED_WHOLESALE_TABLES).toHaveLength(15);
    expect([...GATEWAY_STREAM_REPLACED_CURSOR_TABLES].sort()).toEqual(streamCursorFromInventory);

    // Reject flushIntervalMs outside [50, 100] ms.
    expect(() => new GatewayStreamDb({ dbPath, flushIntervalMs: 10 })).toThrow(StreamDbError);
    expect(() => new GatewayStreamDb({ dbPath, flushIntervalMs: 250 })).toThrow(StreamDbError);

    const stream = new GatewayStreamDb({ dbPath, flushIntervalMs: 60 });
    expect(stream.journalMode()).toBe("wal");
    expect(stream.listTableNames()).toEqual([
      "stream_developer_events",
      "stream_live_snapshots",
      "stream_meta",
      "stream_viewer_cursors",
      "stream_viewer_gaps",
    ]);
    stream.close();

    // Symlink at stream.db MUST be rejected fail-closed.
    const symlinkHome = tempNexusHome();
    const targetFile = path.join(symlinkHome, "outside.db");
    writeFileSync(targetFile, "");
    const linkDb = path.join(symlinkHome, "stream.db");
    symlinkSync(targetFile, linkDb);
    expect(() => new GatewayStreamDb({ dbPath: linkDb })).toThrow(StreamDbError);
  });

  it("coalesces rapid snapshot/cursor updates into 50-100ms WAL batches, enforces monotonic seq/epoch, and forbids wholesale token deltas", async () => {
    const home = tempNexusHome();
    const dbPath = resolveGatewayStreamDbPath(home);
    const stream = new GatewayStreamDb({ dbPath, flushIntervalMs: 50, maxSnapshotBytes: 1024 });

    // Reject wholesale token-delta persistence and oversized snapshots fail-closed.
    expect(() =>
      stream.enqueueSnapshot({
        sessionId: "s_1",
        agentId: "ag_1",
        daemonEpoch: "ep_1",
        lastSeq: 1,
        snapshotJson: JSON.stringify({ tokenDeltas: ["a", "b", "c"] }),
        updatedAt: 1000,
      }),
    ).toThrow(StreamDbError);

    expect(() =>
      stream.enqueueSnapshot({
        sessionId: "s_1",
        agentId: "ag_1",
        daemonEpoch: "ep_1",
        lastSeq: 1,
        snapshotJson: JSON.stringify({ state: { raw_stream_chunks: ["chunk"] } }),
        updatedAt: 1000,
      }),
    ).toThrow(StreamDbError);

    // Exact regression (Finding 5): 4096+ sibling objects before/after forbidden tokenDeltas MUST be rejected!
    const largeStream = new GatewayStreamDb({ dbPath, flushIntervalMs: 50, maxSnapshotBytes: 64 * 1024 });
    const hugeSiblingPayload = JSON.stringify([
      { tokenDeltas: ["example"] },
      ...Array.from({ length: 4096 }, () => ({})),
    ]);
    expect(() =>
      largeStream.enqueueSnapshot({
        sessionId: "s_1",
        agentId: "ag_1",
        daemonEpoch: "ep_1",
        lastSeq: 1,
        snapshotJson: hugeSiblingPayload,
        updatedAt: 1000,
      }),
    ).toThrow(StreamDbError);
    largeStream.close();

    expect(() =>
      stream.enqueueSnapshot({
        sessionId: "s_1",
        agentId: "ag_1",
        daemonEpoch: "ep_1",
        lastSeq: 1,
        snapshotJson: JSON.stringify({ text: "x".repeat(2048) }),
        updatedAt: 1000,
      }),
    ).toThrow(StreamDbError);

    // Enqueue 50 rapid updates across 2 sessions -> coalesced into 1 WAL batch!
    for (let seq = 1; seq <= 25; seq += 1) {
      stream.enqueueSnapshot({
        sessionId: "s_1",
        agentId: "ag_1",
        daemonEpoch: "ep_1",
        lastSeq: seq,
        snapshotJson: JSON.stringify({ status: "streaming", seq }),
        updatedAt: 1000 + seq,
      });
      stream.enqueueSnapshot({
        sessionId: "s_2",
        agentId: "ag_2",
        daemonEpoch: "ep_1",
        lastSeq: seq,
        snapshotJson: JSON.stringify({ status: "idle", seq }),
        updatedAt: 1000 + seq,
      });
      stream.enqueueViewerCursor({
        viewerId: "pwa_phone_1",
        sessionId: "s_1",
        daemonEpoch: "ep_1",
        lastSeq: seq,
        updatedAt: 1000 + seq,
      });
    }

    // Out-of-order stale seq in same epoch MUST NOT overwrite latest seq=25.
    stream.enqueueSnapshot({
      sessionId: "s_1",
      agentId: "ag_1",
      daemonEpoch: "ep_1",
      lastSeq: 10,
      snapshotJson: JSON.stringify({ status: "stale", seq: 10 }),
      updatedAt: 1050,
    });

    // Wait for the 50ms coalesced timer flush.
    await new Promise((r) => setTimeout(r, 90));

    const stats = stream.stats();
    expect(stats.enqueuedSnapshots).toBe(51);
    expect(stats.coalescedSnapshots).toBe(49);
    expect(stats.flushCount).toBe(1);
    expect(stats.flushedSnapshots).toBe(2);
    expect(stats.flushedCursors).toBe(1);

    expect(stream.getLatestSnapshot("s_1")?.lastSeq).toBe(25);
    expect(stream.getLatestSnapshot("s_2")?.lastSeq).toBe(25);
    expect(stream.getViewerCursor("pwa_phone_1", "s_1")?.lastSeq).toBe(25);

    // New daemon_epoch cleanly supersedes old epoch even with lower seq=1.
    stream.enqueueSnapshot({
      sessionId: "s_1",
      agentId: "ag_1",
      daemonEpoch: "ep_2",
      lastSeq: 1,
      snapshotJson: JSON.stringify({ status: "restarted", seq: 1 }),
      updatedAt: 2000,
    });
    stream.flushNow();
    expect(stream.getLatestSnapshot("s_1")).toMatchObject({
      daemonEpoch: "ep_2",
      lastSeq: 1,
    });

    stream.close();
  });

  it("prunes rows older than 24h in bounded batches and recovers cleanly when stream.db is deleted", () => {
    const home = tempNexusHome();
    const dbPath = resolveGatewayStreamDbPath(home);
    const t0 = 1_700_000_000_000;
    const oldTs = t0 - DEFAULT_STREAM_DB_RETENTION_MS - 60_000;
    const freshTs = t0 - 60_000;

    const stream = new GatewayStreamDb({ dbPath, flushIntervalMs: 50 });
    stream.enqueueSnapshot({
      sessionId: "s_old",
      agentId: "ag_1",
      daemonEpoch: "ep_1",
      lastSeq: 1,
      snapshotJson: '{"state":"old"}',
      updatedAt: oldTs,
    });
    stream.enqueueSnapshot({
      sessionId: "s_fresh",
      agentId: "ag_1",
      daemonEpoch: "ep_1",
      lastSeq: 2,
      snapshotJson: '{"state":"fresh"}',
      updatedAt: freshTs,
    });
    stream.enqueueViewerCursor({
      viewerId: "pwa_1",
      sessionId: "s_old",
      daemonEpoch: "ep_1",
      lastSeq: 1,
      updatedAt: oldTs,
    });
    stream.enqueueViewerCursor({
      viewerId: "pwa_1",
      sessionId: "s_fresh",
      daemonEpoch: "ep_1",
      lastSeq: 2,
      updatedAt: freshTs,
    });
    stream.flushNow();

    // Reject inverted gap bounds fail-closed.
    expect(() =>
      stream.recordViewerGap({
        viewerId: "pwa_1",
        sessionId: "s_fresh",
        fromSeq: 10,
        toSeq: 5,
        missedCount: 1,
        reason: "bad_bounds",
        recordedAt: freshTs,
      }),
    ).toThrow(StreamDbError);

    const g1 = stream.recordViewerGap({
      viewerId: "pwa_1",
      sessionId: "s_old",
      fromSeq: 1,
      toSeq: 5,
      missedCount: 4,
      reason: "reconnect_window",
      recordedAt: oldTs,
    });
    const g2 = stream.recordViewerGap({
      viewerId: "pwa_1",
      sessionId: "s_fresh",
      fromSeq: 2,
      toSeq: 3,
      missedCount: 1,
      reason: "reconnect_window",
      recordedAt: freshTs,
    });
    expect(g1.id).toBe(1);
    expect(g2.id).toBe(2);

    // Enqueue an expired pending snapshot without flushing -> pruneExpired drops it before flush!
    stream.enqueueSnapshot({
      sessionId: "s_pending_old",
      agentId: "ag_1",
      daemonEpoch: "ep_1",
      lastSeq: 1,
      snapshotJson: '{"state":"pending_old"}',
      updatedAt: oldTs,
    });

    const pruned = stream.pruneExpired(t0, 50);
    expect(pruned).toEqual({ snapshots: 1, cursors: 1, gaps: 1, developerEvents: 0, total: 3, hasMore: false });
    stream.flushNow();
    expect(stream.getLatestSnapshot("s_pending_old")).toBeNull();
    expect(stream.getLatestSnapshot("s_old")).toBeNull();
    expect(stream.getLatestSnapshot("s_fresh")?.lastSeq).toBe(2);
    expect(stream.getViewerCursor("pwa_1", "s_old")).toBeNull();
    expect(stream.getViewerCursor("pwa_1", "s_fresh")?.lastSeq).toBe(2);
    expect(stream.listViewerGaps("pwa_1", "s_old")).toHaveLength(0);
    expect(stream.listViewerGaps("pwa_1", "s_fresh")).toHaveLength(1);

    // Prune everything at t0 + 25h and verify gap_id_hwm never reuses ID 1 or 2!
    stream.pruneExpired(t0 + DEFAULT_STREAM_DB_RETENTION_MS + 3_600_000, 50);
    const g3 = stream.recordViewerGap({
      viewerId: "pwa_1",
      sessionId: "s_fresh",
      fromSeq: 4,
      toSeq: 6,
      missedCount: 2,
      reason: "post_prune",
      recordedAt: t0 + DEFAULT_STREAM_DB_RETENTION_MS + 3_600_000,
    });
    expect(g3.id).toBe(3);
    stream.close();

    // Disposable recovery: delete stream.db (+ WAL/SHM) and reopen cleanly.
    unlinkSync(dbPath);
    for (const suffix of ["-wal", "-shm"]) {
      try {
        unlinkSync(`${dbPath}${suffix}`);
      } catch {
        // ignore if already checkpointed away
      }
    }
    const recreated = new GatewayStreamDb({ dbPath, flushIntervalMs: 50 });
    expect(recreated.getLatestSnapshot("s_fresh")).toBeNull();
    expect(recreated.listTableNames()).toHaveLength(5);
    recreated.close();
  });

  it("handles transient SQLITE_BUSY during scheduled flush without uncaught throws, preserves pending state, and commits after lock release", async () => {
    const home = tempNexusHome();
    const dbPath = resolveGatewayStreamDbPath(home);
    const flushErrors: Array<{ failures: number; message: string }> = [];
    const stream = new GatewayStreamDb({
      dbPath,
      flushIntervalMs: 50,
      busyTimeoutMs: 25,
      maxRetryDelayMs: 60,
      onFlushError(err, consecutiveFailures) {
        flushErrors.push({
          failures: consecutiveFailures,
          message: err instanceof Error ? err.message : String(err),
        });
      },
    });

    // Second handle holds BEGIN IMMEDIATE lock on stream.db to trigger SQLITE_BUSY on scheduled flush.
    const blocker = new DatabaseSync(dbPath, { timeout: 0 });
    blocker.exec("BEGIN IMMEDIATE");
    blocker.exec(
      "INSERT INTO stream_meta (key, value_int) VALUES ('lock_holder', 1) " +
        "ON CONFLICT(key) DO UPDATE SET value_int = 1",
    );

    stream.enqueueSnapshot({
      sessionId: "s_locked",
      agentId: "ag_locked",
      daemonEpoch: "ep_1",
      lastSeq: 7,
      snapshotJson: '{"state":"waiting_for_lock"}',
      updatedAt: 5000,
    });
    stream.enqueueViewerCursor({
      viewerId: "pwa_locked",
      sessionId: "s_locked",
      daemonEpoch: "ep_1",
      lastSeq: 7,
      updatedAt: 5000,
    });

    // Wait past initial flush + bounded busyTimeout: scheduled flush MUST catch error & preserve pending!
    await new Promise((r) => setTimeout(r, 120));
    expect(flushErrors.length).toBeGreaterThanOrEqual(1);
    expect(stream.stats().flushErrors).toBeGreaterThanOrEqual(1);
    expect(stream.stats().flushCount).toBe(0);
    // In-memory pending snapshot still readable and preserved!
    expect(stream.getLatestSnapshot("s_locked")?.lastSeq).toBe(7);

    // Release competing lock -> automatic bounded retry commits pending rows cleanly to disk!
    blocker.exec("ROLLBACK");
    blocker.close();

    await expect
      .poll(() => stream.stats().flushCount, { timeout: 1000, interval: 20 })
      .toBeGreaterThanOrEqual(1);
    expect(stream.stats().consecutiveFlushFailures).toBe(0);
    stream.close();

    // Verify committed durably on a fresh read handle.
    const verifier = new GatewayStreamDb({ dbPath, flushIntervalMs: 50 });
    expect(verifier.getLatestSnapshot("s_locked")?.lastSeq).toBe(7);
    expect(verifier.getViewerCursor("pwa_locked", "s_locked")?.lastSeq).toBe(7);
    verifier.close();
  });

  it("allocates strictly monotonic developer event seqs across retention pruning and late-timestamp inserts", () => {
    const home = tempNexusHome();
    const dbPath = resolveGatewayStreamDbPath(home);
    const t0 = 1_780_000_000_000;
    const stream = new GatewayStreamDb({ dbPath, flushIntervalMs: 50, retentionMs: 1_000 });

    const first = stream.appendDeveloperEvent({
      topic: "sys.dm.Alpha",
      kind: "dm",
      targetName: "Alpha",
      fromName: "operator",
      messageId: "m_1",
      ts: t0 - 2_000,
      recordedAt: t0 - 2_000,
    });
    const second = stream.appendDeveloperEvent({
      topic: "sys.dm.Alpha",
      kind: "dm",
      targetName: "Alpha",
      fromName: "Alpha",
      messageId: "m_2",
      ts: t0 - 100,
      recordedAt: t0 - 100,
    });
    expect(first.seq).toBe(1);
    expect(second.seq).toBe(2);

    // Idempotent duplicate append preserves original seq.
    const dup = stream.appendDeveloperEvent({
      topic: "sys.dm.Alpha",
      kind: "dm",
      targetName: "Alpha",
      fromName: "Alpha",
      messageId: "m_2",
      ts: t0 - 100,
      recordedAt: t0 - 100,
    });
    expect(dup.seq).toBe(2);

    // Prune first row (older than 1_000ms) — second row's seq MUST remain 2, and HWM stays >= 2.
    const pruned = stream.pruneExpired(t0, 50);
    expect(pruned.developerEvents).toBe(1);
    expect(stream.readDeveloperEvents("sys.dm.Alpha", 0, 10).map((e) => [e.seq, e.messageId])).toEqual([
      [2, "m_2"],
    ]);

    // Late insert with an EARLIER ts than m_2 still gets seq 3 (> cursor 2), never hidden behind cursor.
    const late = stream.appendDeveloperEvent({
      topic: "sys.dm.Alpha",
      kind: "dm",
      targetName: "Alpha",
      fromName: "operator",
      messageId: "m_late_backdated",
      ts: t0 - 5_000,
      recordedAt: t0,
    });
    expect(late.seq).toBe(3);
    expect(stream.readDeveloperEvents("sys.dm.Alpha", 2, 10).map((e) => [e.seq, e.messageId])).toEqual([
      [3, "m_late_backdated"],
    ]);

    stream.close();
  });
});
