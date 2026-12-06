import { createClient, type Client } from "@libsql/client";
import { beforeEach, describe, expect, it } from "vitest";

import { migrateGatewayStore } from "../migrations";
import {
  applyProjectionEvent,
  getProjectionCursor,
  getProjectionEventsMetrics,
  isRetiredProjectionEpoch,
  pruneProjectionEventsBatch,
  recordProjectionGap,
  type GatewayProjectionRecord,
  type ProjectionApplyContext,
  type PruneScanCursor,
} from "./events";

function event(overrides: Partial<GatewayProjectionRecord> = {}): GatewayProjectionRecord {
  return {
    eventId: "evt-1",
    daemonEpoch: "epoch-1",
    seq: 1,
    kind: "message.accepted",
    occurredAt: 100,
    payload: { messageId: "m1" },
    ...overrides,
  };
}

describe("Gateway projection repository", () => {
  let activeDb: Client | undefined;
  let db: Client;
  beforeEach(async () => {
    // Bare `:memory:` is connection-local in libSQL. The production write
    // transaction checks out another connection, so use its shared-memory URL.
    if (!activeDb) {
      activeDb = createClient({ url: "file::memory:?cache=shared" });
      await migrateGatewayStore(activeDb);
    } else {
      await activeDb.batch([
        "DELETE FROM projection_after_commit_obligations",
        "DELETE FROM projection_gaps",
        "DELETE FROM projection_epoch_watermarks",
        "DELETE FROM projection_cursors",
        "DELETE FROM projection_events",
        "DELETE FROM identities",
      ]);
    }
    db = activeDb;
  });

  it("commits the event, projected rows and cursor atomically", async () => {
    await applyProjectionEvent(db, "daemon", event(), async (tx) => {
      await tx.execute({
        sql: `INSERT INTO identities
              (agent_id, name, owner, role, tier, metadata_json, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?)`,
        args: ["a_ada", "ada", null, "agent", "Member", "{}", 100],
      });
    });

    expect(await getProjectionCursor(db, "daemon")).toEqual({
      daemonEpoch: "epoch-1",
      throughSeq: 1,
    });
    expect((await db.execute("SELECT agent_id FROM identities")).rows).toMatchObject([
      { agent_id: "a_ada" },
    ]);
  });

  it("rolls back event, projection and cursor together", async () => {
    await expect(
      applyProjectionEvent(db, "daemon", event(), async (tx) => {
        await tx.execute({
          sql: `INSERT INTO identities
                (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)`,
          args: ["a_ada", "ada", null, "agent", "Member", "{}", 100],
        });
        throw new Error("projection failed");
      }),
    ).rejects.toThrow("projection failed");

    expect((await db.execute("SELECT event_id FROM projection_events")).rows).toHaveLength(0);
    expect((await db.execute("SELECT agent_id FROM identities")).rows).toHaveLength(0);
    expect(await getProjectionCursor(db, "daemon")).toBeNull();
  });

  it("treats duplicate event id as a no-op and rejects a different event at the same position", async () => {
    expect(await applyProjectionEvent(db, "daemon", event())).toBe("applied");
    expect(await applyProjectionEvent(db, "daemon", event())).toBe("duplicate");
    await expect(
      applyProjectionEvent(
        db,
        "daemon",
        event({ eventId: "evt-other", payload: { ignored: true } }),
      ),
    ).rejects.toThrow(/sequence collision/);
    expect((await db.execute("SELECT event_id FROM projection_events")).rows).toHaveLength(1);
  });

  it("records a gap without advancing the projection cursor", async () => {
    await recordProjectionGap(db, {
      daemonEpoch: "epoch-1",
      afterSeq: 4,
      throughSeq: 9,
      reason: "backlog_overflow",
      recordedAt: 200,
    });

    expect(await getProjectionCursor(db, "daemon")).toBeNull();
    expect((await db.execute("SELECT reason FROM projection_gaps")).rows).toMatchObject([
      { reason: "backlog_overflow" },
    ]);
  });

  it("reports oldest occurred_at and bounded maxRows exceedance without full scans", async () => {
    expect(await getProjectionEventsMetrics(db, 2)).toEqual({
      oldestOccurredAt: null,
      exceedsMaxRows: false,
    });

    await applyProjectionEvent(db, "daemon", event({ eventId: "e-1", seq: 1, occurredAt: 500 }));
    await applyProjectionEvent(db, "daemon", event({ eventId: "e-2", seq: 2, occurredAt: 200 }));
    await applyProjectionEvent(db, "daemon", event({ eventId: "e-3", seq: 3, occurredAt: 800 }));

    expect(await getProjectionEventsMetrics(db, 3)).toEqual({
      oldestOccurredAt: 200,
      exceedsMaxRows: false,
    });
    expect(await getProjectionEventsMetrics(db, 2)).toEqual({
      oldestOccurredAt: 200,
      exceedsMaxRows: true,
    });
  });

  it("prunes aged and excess projection_events in bounded batches while protecting cursor head and unsettled obligations", async () => {
    // Prior-epoch events are always eligible once expired/excess.
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "old-epoch-1", daemonEpoch: "epoch-0", seq: 1, occurredAt: 100 }),
    );
    // Current-epoch events up to cursor head (seq=5).
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "cur-1", daemonEpoch: "epoch-1", seq: 1, occurredAt: 200 }),
    );
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "cur-2-obligated", daemonEpoch: "epoch-1", seq: 2, occurredAt: 300 }),
    );
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "cur-3", daemonEpoch: "epoch-1", seq: 3, occurredAt: 400 }),
    );
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "cur-4-recent", daemonEpoch: "epoch-1", seq: 4, occurredAt: 9_000 }),
    );
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "cur-5-head", daemonEpoch: "epoch-1", seq: 5, occurredAt: 450 }),
    );
    // Unsettled obligation on cur-2-obligated must pin it even though occurredAt=300 < cutoff.
    await db.execute({
      sql: `INSERT INTO projection_after_commit_obligations
            (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, created_at, updated_at)
            VALUES ('cur-2-obligated', 'epoch-1', 2, 'message.accepted', 'm2', '{}', 'pending', 0, 300, 300)`,
      args: [],
    });

    // Batch 1: cutoffMs=1000, batchSize=2 -> deletes oldest 2 eligible (old-epoch-1, cur-1).
    const batch1 = await pruneProjectionEventsBatch(db, {
      cutoffMs: 1_000,
      maxRows: 100,
      batchSize: 2,
    });
    expect(batch1).toMatchObject({
      deleted: 2,
      scanned: 2,
      hasMore: true,
      nextExcessCursor: null,
    });
    expect(batch1.nextAgeCursor).not.toBeNull();

    // Batch 2: scans cur-2-obligated (pinned) and cur-3 (deleted), advancing keyset cursor.
    const batch2 = await pruneProjectionEventsBatch(db, {
      cutoffMs: 1_000,
      maxRows: 100,
      batchSize: 2,
      ageCursor: batch1.nextAgeCursor,
    });
    expect(batch2).toMatchObject({
      deleted: 1,
      scanned: 2,
      hasMore: true,
      nextExcessCursor: null,
    });

    // Batch 3: scans cur-5-head (protected cursor head) and finishes the age range.
    const batch3 = await pruneProjectionEventsBatch(db, {
      cutoffMs: 1_000,
      maxRows: 100,
      batchSize: 2,
      ageCursor: batch2.nextAgeCursor,
    });
    expect(batch3).toEqual({
      deleted: 0,
      scanned: 1,
      hasMore: false,
      nextAgeCursor: null,
      nextExcessCursor: null,
    });

    const remainingIds = (
      await db.execute("SELECT event_id FROM projection_events ORDER BY occurred_at ASC")
    ).rows.map((r) => String(r.event_id));
    expect(remainingIds).toEqual(["cur-2-obligated", "cur-5-head", "cur-4-recent"]);

    // Excess pruning (maxRows=2) with forceExcessCount=0 deletes cur-4-recent (only eligible row), leaving protected rows.
    const excessBatch = await pruneProjectionEventsBatch(db, {
      cutoffMs: 0,
      maxRows: 2,
      batchSize: 5,
    });
    expect(excessBatch).toEqual({
      deleted: 1,
      scanned: 3,
      hasMore: false,
      nextAgeCursor: null,
      nextExcessCursor: null,
    });

    const afterExcess = (
      await db.execute("SELECT event_id FROM projection_events ORDER BY occurred_at ASC")
    ).rows.map((r) => String(r.event_id));
    expect(afterExcess).toEqual(["cur-2-obligated", "cur-5-head"]);

    // Settle the obligation -> cur-2-obligated becomes prunable via forceExcessCount, while cur-5-head stays protected.
    await db.execute("DELETE FROM projection_after_commit_obligations WHERE event_id = 'cur-2-obligated'");
    const forcedBatch = await pruneProjectionEventsBatch(db, {
      cutoffMs: 0,
      maxRows: 100,
      batchSize: 5,
      forceExcessCount: 5,
    });
    expect(forcedBatch).toEqual({
      deleted: 1,
      scanned: 2,
      hasMore: false,
      nextAgeCursor: null,
      nextExcessCursor: null,
    });
    const finalIds = (await db.execute("SELECT event_id FROM projection_events")).rows.map((r) =>
      String(r.event_id),
    );
    expect(finalIds).toEqual(["cur-5-head"]);
  });

  it("R1: enforces same-epoch pruned watermark and retired prior-epoch fences while preserving collision checks", async () => {
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "e1-s1", daemonEpoch: "epoch-1", seq: 1, occurredAt: 100 }),
      async (tx) => {
        await tx.execute(
          `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
           VALUES ('a_1', 'old-name', null, 'agent', 'Member', '{}', 100)`,
        );
      },
    );
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "e1-s2", daemonEpoch: "epoch-1", seq: 2, occurredAt: 200 }),
      async (tx) => {
        await tx.execute("UPDATE identities SET name = 'new-name', updated_at = 200 WHERE agent_id = 'a_1'");
      },
    );

    // Prune seq=1 so its projection_events receipt row is gone.
    await pruneProjectionEventsBatch(db, { cutoffMs: 150, maxRows: 100, batchSize: 10 });
    expect((await db.execute("SELECT event_id FROM projection_events")).rows).toEqual([
      { event_id: "e1-s2" },
    ]);

    // Replaying pruned same-epoch seq=1 must NOT re-insert, re-project, or regress cursor.
    let projectCalled = false;
    let replayCtx: ProjectionApplyContext | undefined;
    const replayOutcome = await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "e1-s1", daemonEpoch: "epoch-1", seq: 1, occurredAt: 100 }),
      async () => {
        projectCalled = true;
      },
      {
        onContext: (ctx) => {
          replayCtx = ctx;
        },
      },
    );
    expect(replayOutcome).toBe("duplicate");
    expect(projectCalled).toBe(false);
    expect(replayCtx).toEqual({
      epochChanged: false,
      replayedFromPriorEpoch: false,
      retiredEpoch: false,
    });
    expect(await getProjectionCursor(db, "daemon")).toEqual({
      daemonEpoch: "epoch-1",
      throughSeq: 2,
    });
    expect((await db.execute("SELECT name FROM identities WHERE agent_id = 'a_1'")).rows[0]?.name).toBe("new-name");
    expect((await db.execute("SELECT event_id FROM projection_events")).rows).toEqual([
      { event_id: "e1-s2" },
    ]);

    // Retained row at seq=2 still enforces sequence collision detection.
    await expect(
      applyProjectionEvent(
        db,
        "daemon",
        event({ eventId: "e1-s2-conflict", daemonEpoch: "epoch-1", seq: 2, occurredAt: 205 }),
      ),
    ).rejects.toThrow(/collision/);

    // Transition to epoch-2 -> retires epoch-1 in projection_epoch_watermarks.
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "e2-s1", daemonEpoch: "epoch-2", seq: 1, occurredAt: 300 }),
    );
    expect(await isRetiredProjectionEpoch(db, "daemon", "epoch-1")).toBe(true);
    expect(await isRetiredProjectionEpoch(db, "daemon", "epoch-2")).toBe(false);

    // Prune epoch-1 rows, then replay an epoch-1 frame (seq=99): must be ignored as retired!
    await pruneProjectionEventsBatch(db, { cutoffMs: 250, maxRows: 100, batchSize: 10 });
    let retiredProjectCalled = false;
    let retiredCtx: ProjectionApplyContext | undefined;
    const retiredOutcome = await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "e1-s99", daemonEpoch: "epoch-1", seq: 99, occurredAt: 299 }),
      async () => {
        retiredProjectCalled = true;
      },
      {
        onContext: (ctx) => {
          retiredCtx = ctx;
        },
      },
    );
    expect(retiredOutcome).toBe("duplicate");
    expect(retiredProjectCalled).toBe(false);
    expect(retiredCtx).toEqual({
      epochChanged: false,
      replayedFromPriorEpoch: true,
      retiredEpoch: true,
    });
    expect(await getProjectionCursor(db, "daemon")).toEqual({
      daemonEpoch: "epoch-2",
      throughSeq: 1,
    });
    expect((await db.execute("SELECT event_id FROM projection_events")).rows).toEqual([
      { event_id: "e2-s1" },
    ]);
  });

  it("R4: walks past a long protected prefix in bounded candidate windows without unbounded scans", async () => {
    // Seed 25 oldest pinned rows (occurredAt 100..124), 10 eligible rows (200..209), and cursor head (9000).
    for (let i = 1; i <= 25; i += 1) {
      await applyProjectionEvent(
        db,
        "daemon",
        event({ eventId: `pinned-${i}`, daemonEpoch: "epoch-1", seq: i, occurredAt: 100 + i }),
      );
      await db.execute({
        sql: `INSERT INTO projection_after_commit_obligations
              (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, created_at, updated_at)
              VALUES (?, 'epoch-1', ?, 'message.accepted', ?, '{}', 'failed', 1, ?, ?)`,
        args: [`pinned-${i}`, i, `m-${i}`, 100 + i, 100 + i],
      });
    }
    for (let i = 26; i <= 35; i += 1) {
      await applyProjectionEvent(
        db,
        "daemon",
        event({ eventId: `elig-${i}`, daemonEpoch: "epoch-1", seq: i, occurredAt: 200 + (i - 26) }),
      );
    }
    await applyProjectionEvent(
      db,
      "daemon",
      event({ eventId: "head-36", daemonEpoch: "epoch-1", seq: 36, occurredAt: 9_000 }),
    );

    let ageCursor: PruneScanCursor | null = null;
    let excessCursor: PruneScanCursor | null = null;
    const batchResults: Array<{ deleted: number; scanned: number; hasMore: boolean }> = [];
    for (let step = 0; step < 20; step += 1) {
      const res = await pruneProjectionEventsBatch(db, {
        cutoffMs: 1_000,
        maxRows: 100,
        batchSize: 5,
        ageCursor,
        excessCursor,
      });
      batchResults.push({ deleted: res.deleted, scanned: res.scanned, hasMore: res.hasMore });
      ageCursor = res.nextAgeCursor;
      excessCursor = res.nextExcessCursor;
      if (!res.hasMore) break;
    }

    // First 5 batches scan 5 pinned rows each (deleted=0, hasMore=true),
    // next 2 batches delete the 10 eligible rows (5 each), batch 8 finishes with 0 scanned.
    expect(batchResults).toEqual([
      { deleted: 0, scanned: 5, hasMore: true },
      { deleted: 0, scanned: 5, hasMore: true },
      { deleted: 0, scanned: 5, hasMore: true },
      { deleted: 0, scanned: 5, hasMore: true },
      { deleted: 0, scanned: 5, hasMore: true },
      { deleted: 5, scanned: 5, hasMore: true },
      { deleted: 5, scanned: 5, hasMore: true },
      { deleted: 0, scanned: 0, hasMore: false },
    ]);
    expect(ageCursor).toBeNull();
    expect(excessCursor).toBeNull();

    const remaining = (await db.execute("SELECT event_id FROM projection_events ORDER BY seq")).rows.map(
      (r) => String(r.event_id),
    );
    expect(remaining).toHaveLength(26);
    expect(remaining[0]).toBe("pinned-1");
    expect(remaining[24]).toBe("pinned-25");
    expect(remaining[25]).toBe("head-36");
  });

  it("R4: terminates cleanly on a 100% protected table without infinite cursor loops", async () => {
    for (let i = 1; i <= 7; i += 1) {
      await applyProjectionEvent(
        db,
        "daemon",
        event({ eventId: `all-pin-${i}`, daemonEpoch: "epoch-1", seq: i, occurredAt: 100 + i }),
      );
      await db.execute({
        sql: `INSERT INTO projection_after_commit_obligations
              (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, created_at, updated_at)
              VALUES (?, 'epoch-1', ?, 'message.accepted', ?, '{}', 'pending', 0, ?, ?)`,
        args: [`all-pin-${i}`, i, `mp-${i}`, 100 + i, 100 + i],
      });
    }

    let ageCursor: PruneScanCursor | null = null;
    let excessCursor: PruneScanCursor | null = null;
    const batches: Array<{ deleted: number; scanned: number; hasMore: boolean }> = [];
    for (let step = 0; step < 10; step += 1) {
      const res = await pruneProjectionEventsBatch(db, {
        cutoffMs: 1_000,
        maxRows: 3,
        batchSize: 5,
        ageCursor,
        excessCursor,
      });
      batches.push({ deleted: res.deleted, scanned: res.scanned, hasMore: res.hasMore });
      ageCursor = res.nextAgeCursor;
      excessCursor = res.nextExcessCursor;
      if (!res.hasMore) break;
    }

    // Age phase: batch 1 scans 5 (hasMore=true), batch 2 scans 2 (<5 -> age finishes, excess starts with budget 3 and scans 3 -> hasMore=true),
    // batch 3 skips age phase (excessCursor != null), scans remaining 4 (<5 -> terminates!).
    expect(batches).toEqual([
      { deleted: 0, scanned: 5, hasMore: true },
      { deleted: 0, scanned: 5, hasMore: true },
      { deleted: 0, scanned: 4, hasMore: false },
    ]);
    expect(ageCursor).toBeNull();
    expect(excessCursor).toBeNull();
    expect((await db.execute("SELECT COUNT(*) AS n FROM projection_events")).rows[0]?.n).toBe(7);
  });
});
