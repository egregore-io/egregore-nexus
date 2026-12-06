import { createClient, type Client } from "@libsql/client";
import { beforeEach, describe, expect, it } from "vitest";

import { migrateGatewayStore } from "../migrations";
import {
  applyProjectionEvent,
  getProjectionCursor,
  getProjectionEventsMetrics,
  pruneProjectionEventsBatch,
  recordProjectionGap,
  type GatewayProjectionRecord,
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

    // Batch 1: cutoffMs=1000, batchSize=2 -> deletes oldest 2 eligible (old-epoch-1, cur-1), skipping nothing before them.
    const batch1 = await pruneProjectionEventsBatch(db, {
      cutoffMs: 1_000,
      maxRows: 100,
      batchSize: 2,
    });
    expect(batch1).toEqual({ deleted: 2, hasMore: true });

    // Batch 2: deletes cur-3 (skips cur-2-obligated and cur-5-head).
    const batch2 = await pruneProjectionEventsBatch(db, {
      cutoffMs: 1_000,
      maxRows: 100,
      batchSize: 2,
    });
    expect(batch2).toEqual({ deleted: 1, hasMore: false });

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
    expect(excessBatch).toEqual({ deleted: 1, hasMore: false });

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
    expect(forcedBatch).toEqual({ deleted: 1, hasMore: false });
    const finalIds = (await db.execute("SELECT event_id FROM projection_events")).rows.map((r) =>
      String(r.event_id),
    );
    expect(finalIds).toEqual(["cur-5-head"]);
  });
});
