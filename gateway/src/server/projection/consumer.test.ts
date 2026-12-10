import { createClient, type TransactionMode } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { countAfterCommitObligations } from "../store/repos/afterCommitObligations";
import { pruneProjectionEventsBatch } from "../store/repos/events";
import { applyCanonicalProjection } from "./apply";
import {
  GatewayProjectionConsumer,
  type ProjectionFrame,
  type ProjectionTransport,
} from "./consumer";

function event(seq: number, overrides: Record<string, unknown> = {}) {
  return {
    t: "projection" as const,
    event: {
      eventId: `message:m${seq}`,
      daemonEpoch: "boot-1",
      seq,
      occurredAt: seq,
      kind: "message.accepted" as const,
      version: 1,
      payload: {
        messageId: `m${seq}`,
        scope: "dm",
        body: `body ${seq}`,
        provenance: {},
        createdAt: seq,
      },
      ...overrides,
    },
  };
}

describe("Gateway projection consumer", () => {
  const clients: ReturnType<typeof createClient>[] = [];
  const paths: string[] = [];
  async function testDb() {
    const dbPath = join(tmpdir(), `nexus-gateway-consumer-${randomUUID()}.db`);
    const db = createClient({ url: `file:${dbPath}` });
    clients.push(db);
    paths.push(dbPath);
    await migrateGatewayStore(db);
    return db;
  }
  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await Promise.all(paths.splice(0).map((dbPath) => removeTempPath(dbPath)));
  });

  it("ACKs only after transaction completion and ACKs duplicate replay", async () => {
    const db = await testDb();
    const order: string[] = [];
    const transport: ProjectionTransport = {
      ack: vi.fn(async () => order.push("ack")),
    };
    const consumer = new GatewayProjectionConsumer(db, transport, {
      afterCommit: async () => {
        order.push("commit");
      },
    });

    await consumer.handleFrame(event(1));
    await consumer.handleFrame(event(1));
    expect(order).toEqual(["commit", "ack", "commit", "ack"]);
    expect(transport.ack).toHaveBeenCalledTimes(2);
    expect((await db.execute("SELECT * FROM bus_messages")).rows).toHaveLength(1);
  });

  it("does not move the durable cursor backward on stale duplicate replay", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });

    await consumer.handleFrame(event(1));
    await consumer.handleFrame(event(2));
    await consumer.handleFrame(event(1));

    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ daemon_epoch: "boot-1", through_seq: 2 }]);
  });

  it("records a sequence gap and pauses ACK until bounded replay arrives", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(2));
    expect(ack).not.toHaveBeenCalled();
    expect((await db.execute("SELECT reason FROM projection_gaps")).rows).toMatchObject([
      { reason: "sequence_gap" },
    ]);
  });

  // T-1004: the daemon evicted events N+1..M from its bounded backlog (Gateway down or slow) and
  // declares that loss with a projection.gap frame before replaying M+1. The daemon keeps
  // resending the same gap until it is ACKed past M, so the Gateway must accept the declared
  // loss boundary. Otherwise both sides loop forever and nothing after N is ever projected.
  function lossGap(afterSeq: number, throughSeq: number) {
    return {
      t: "projection.gap" as const,
      gap: { daemonEpoch: "boot-1", afterSeq, throughSeq, reason: "backlog_overflow" },
    };
  }

  it("accepts a daemon-declared loss boundary and resumes after it", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1));
    await consumer.handleFrame(event(2));

    await consumer.handleFrame(lossGap(2, 5));
    const next = await consumer.handleFrame(event(6));

    expect(next.sequenceGap).toBeFalsy();
    expect(next.outcome).toBe("applied");
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ daemon_epoch: "boot-1", through_seq: 6 }]);
    expect((await db.execute("SELECT message_id FROM bus_messages ORDER BY message_id")).rows)
      .toMatchObject([{ message_id: "m1" }, { message_id: "m2" }, { message_id: "m6" }]);
    expect(ack).toHaveBeenCalledWith({ daemonEpoch: "boot-1", throughSeq: 5 });
    expect(ack).toHaveBeenLastCalledWith({ daemonEpoch: "boot-1", throughSeq: 6 });
    expect((await db.execute("SELECT reason, after_seq, through_seq FROM projection_gaps")).rows)
      .toMatchObject([{ reason: "backlog_overflow", after_seq: 2, through_seq: 5 }]);
  });

  it("accepts a loss boundary on a fresh cursor (Gateway first started after the loss)", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });

    await consumer.handleFrame(lossGap(0, 3));
    const next = await consumer.handleFrame(event(4));

    expect(next.outcome).toBe("applied");
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ daemon_epoch: "boot-1", through_seq: 4 }]);
  });

  it("does not loop when the daemon resends an already accepted loss boundary", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1));
    await consumer.handleFrame(lossGap(1, 4));
    await consumer.handleFrame(event(5));

    // Reconnect replay: same gap again, then the next fresh event.
    const again = await consumer.handleFrame(lossGap(1, 4));
    const next = await consumer.handleFrame(event(6));

    expect(again.sequenceGap).toBeFalsy();
    expect(next.outcome).toBe("applied");
    expect((await db.execute("SELECT through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ through_seq: 6 }]);
    expect((await db.execute("SELECT * FROM projection_gaps")).rows).toHaveLength(1);
  });

  it("never lets a loss boundary move the cursor backward or skip unreported events", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1));
    await consumer.handleFrame(event(2));
    await consumer.handleFrame(event(3));

    // A stale gap that ends before the cursor changes nothing.
    await consumer.handleFrame(lossGap(0, 2));
    expect((await db.execute("SELECT through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ through_seq: 3 }]);

    // A gap that starts after the cursor would hide events 4..5 that were never declared lost.
    await consumer.handleFrame(lossGap(5, 8));
    expect((await db.execute("SELECT through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ through_seq: 3 }]);
  });

  it("quarantines a malformed event without poisoning the next committed event", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1, { payload: { messageId: "broken" } }));
    await consumer.handleFrame(event(2));
    expect((await db.execute("SELECT event_id FROM projection_quarantine")).rows).toMatchObject([
      { event_id: "message:m1" },
    ]);
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ daemon_epoch: "boot-1", through_seq: 2 }]);
    expect((await db.execute("SELECT message_id FROM bus_messages")).rows).toMatchObject([
      { message_id: "m2" },
    ]);
    expect(ack).toHaveBeenNthCalledWith(1, { daemonEpoch: "boot-1", throughSeq: 1 });
    expect(ack).toHaveBeenNthCalledWith(2, { daemonEpoch: "boot-1", throughSeq: 2 });
  });

  it("never quarantines or advances cursor on SQLITE_FULL and succeeds after recovery", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    // Single-shot failure: if consumer mistakenly calls quarantineAndSettle on the catch path,
    // that second write transaction would succeed and falsely quarantine the valid event!
    let remainingFailures = 1;
    const origTransaction = db.transaction.bind(db);
    vi.spyOn(db, "transaction").mockImplementation((async (mode?: TransactionMode) => {
      if (remainingFailures > 0 && mode === "write") {
        remainingFailures -= 1;
        const err = Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
          code: "SQLITE_FULL",
        });
        throw err;
      }
      return origTransaction(mode);
    }) as typeof db.transaction);

    const consumer = new GatewayProjectionConsumer(db, { ack });
    await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_FULL/);
    expect(ack).not.toHaveBeenCalled();
    expect((await db.execute("SELECT * FROM projection_quarantine")).rows).toHaveLength(0);
    expect((await db.execute("SELECT * FROM projection_gaps")).rows).toHaveLength(0);
    expect((await db.execute("SELECT * FROM projection_cursors")).rows).toHaveLength(0);

    await consumer.handleFrame(event(1));
    expect(ack).toHaveBeenCalledTimes(1);
    expect(ack).toHaveBeenCalledWith({ daemonEpoch: "boot-1", throughSeq: 1 });
    expect((await db.execute("SELECT * FROM projection_quarantine")).rows).toHaveLength(0);
    expect((await db.execute("SELECT message_id FROM bus_messages")).rows).toMatchObject([
      { message_id: "m1" },
    ]);
  });

  it("never quarantines or advances cursor on SQLITE_BUSY and succeeds after recovery", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    // Single-shot SQLITE_BUSY: proves catch path rethrows instead of falling into quarantineAndSettle.
    let remainingFailures = 1;
    const origTransaction = db.transaction.bind(db);
    vi.spyOn(db, "transaction").mockImplementation((async (mode?: TransactionMode) => {
      if (remainingFailures > 0 && mode === "write") {
        remainingFailures -= 1;
        const err = Object.assign(new Error("SQLITE_BUSY: database is locked"), {
          code: "SQLITE_BUSY",
        });
        throw err;
      }
      return origTransaction(mode);
    }) as typeof db.transaction);

    const consumer = new GatewayProjectionConsumer(db, { ack });
    await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_BUSY/);
    expect(ack).not.toHaveBeenCalled();
    expect((await db.execute("SELECT * FROM projection_quarantine")).rows).toHaveLength(0);
    expect((await db.execute("SELECT * FROM projection_gaps")).rows).toHaveLength(0);

    await consumer.handleFrame(event(1));
    expect(ack).toHaveBeenCalledTimes(1);
    expect((await db.execute("SELECT message_id FROM bus_messages")).rows).toMatchObject([
      { message_id: "m1" },
    ]);
  });

  it("does not quarantine an already-committed event if afterCommit throws a storage error", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    let failAfterCommit = true;
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async () => {
        if (failAfterCommit) {
          throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
            code: "SQLITE_FULL",
          });
        }
      },
    });

    await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_FULL/);
    expect(ack).not.toHaveBeenCalled();
    expect((await db.execute("SELECT * FROM projection_quarantine")).rows).toHaveLength(0);

    failAfterCommit = false;
    await consumer.handleFrame(event(1));
    expect(ack).toHaveBeenCalledTimes(1);
    expect((await db.execute("SELECT * FROM projection_quarantine")).rows).toHaveLength(0);
    expect((await db.execute("SELECT message_id FROM bus_messages")).rows).toMatchObject([
      { message_id: "m1" },
    ]);
  });

  it("logs, records, and skips non-transient afterCommit errors without quarantining committed rows or blocking ACK", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);

    try {
      const consumer = new GatewayProjectionConsumer(db, { ack }, {
        afterCommit: async (ev) => {
          if (ev.seq === 1) {
            throw Object.assign(new TypeError("FK violation on secret body='PRIVATE_TEXT'"), {
              code: "SQLITE_CONSTRAINT_FOREIGNKEY",
            });
          }
        },
      });

      const outcome1 = await consumer.handleFrame(event(1));
      const outcome2 = await consumer.handleFrame(event(2));

      expect(outcome1).toMatchObject({ outcome: "applied", daemonEpoch: "boot-1", throughSeq: 1 });
      expect(outcome2).toMatchObject({ outcome: "applied", daemonEpoch: "boot-1", throughSeq: 2 });
      expect(ack).toHaveBeenCalledTimes(2);
      expect(ack).toHaveBeenNthCalledWith(1, { daemonEpoch: "boot-1", throughSeq: 1 });
      expect(ack).toHaveBeenNthCalledWith(2, { daemonEpoch: "boot-1", throughSeq: 2 });
      expect((await db.execute("SELECT * FROM projection_quarantine")).rows).toHaveLength(0);
      expect((await db.execute("SELECT message_id FROM bus_messages ORDER BY created_at")).rows)
        .toMatchObject([{ message_id: "m1" }, { message_id: "m2" }]);

      expect(consumer.diagnostics().skippedAfterCommit).toBe(1);
      expect(consumer.diagnostics().lastSkipped).toMatchObject({
        stage: "afterCommit",
        eventId: "message:m1",
        seq: 1,
      });
      const joined = stderrLines.join("");
      expect(joined).toContain("op=afterCommit");
      expect(joined).toContain("errName=TypeError");
      expect(joined).toContain("rawCode=SQLITE_CONSTRAINT_FOREIGNKEY");
      expect(joined).toContain("id=message:m1");
      expect(joined).toContain("seq=1");
      expect(joined).not.toContain("PRIVATE_TEXT");
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("R1: never ACKs or drops an unfinished transient afterCommit obligation regardless of retry count, and completes on recovery", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    let seq1AppliedAttempts = 0;
    const seenResults: Array<"applied" | "duplicate"> = [];
    let blockSeq1 = true;
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      maxPostCommitRetries: 1,
      afterCommit: async (ev, result) => {
        if (ev.seq === 1) {
          seenResults.push(result);
          if (result !== "applied") return;
          seq1AppliedAttempts += 1;
          if (blockSeq1) {
            throw Object.assign(new Error("SQLITE_BUSY"), { code: "SQLITE_BUSY" });
          }
        }
      },
    });

    // Transient afterCommit failures beyond maxPostCommitRetries=1 MUST keep rethrowing,
    // keep pendingAfterCommit owed, emit ZERO ACKs, and NEVER record skippedAfterCommit.
    for (let attempt = 0; attempt < 5; attempt += 1) {
      await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_BUSY/);
    }
    expect(seq1AppliedAttempts).toBe(5);
    expect(ack).not.toHaveBeenCalled();
    expect(consumer.diagnostics().skippedAfterCommit).toBe(0);
    expect(consumer.diagnostics().pendingAfterCommit).toBe(1);
    expect((await db.execute("SELECT * FROM projection_quarantine")).rows).toHaveLength(0);

    // Once transient contention clears, replay completes afterCommit with effectiveResult="applied",
    // clears pendingAfterCommit, and ACKs once.
    blockSeq1 = false;
    await expect(consumer.handleFrame(event(1))).resolves.toMatchObject({
      outcome: "duplicate",
      throughSeq: 1,
    });
    expect(seq1AppliedAttempts).toBe(6);
    expect(ack).toHaveBeenCalledTimes(1);
    expect(ack).toHaveBeenCalledWith({ daemonEpoch: "boot-1", throughSeq: 1 });
    expect(consumer.diagnostics().skippedAfterCommit).toBe(0);
    expect(consumer.diagnostics().pendingAfterCommit).toBe(0);

    // Subsequent duplicate replay passes result="duplicate" (does NOT re-run applied work).
    await expect(consumer.handleFrame(event(1))).resolves.toMatchObject({
      outcome: "duplicate",
      throughSeq: 1,
    });
    expect(seq1AppliedAttempts).toBe(6);
    expect(seenResults.at(-1)).toBe("duplicate");
    expect(ack).toHaveBeenCalledTimes(2);
  });

  it("retries transient transport.ack errors up to maxAckRetries then skips and settles on exhaustion, and skips non-transient ack errors immediately", async () => {
    const db = await testDb();
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);

    try {
      let seq1AckAttempts = 0;
      let seq2AckAttempts = 0;
      let seq3AckAttempts = 0;
      const ack = vi.fn(async ({ throughSeq }: { daemonEpoch: string; throughSeq: number }) => {
        if (throughSeq === 1) {
          seq1AckAttempts += 1;
          if (seq1AckAttempts <= 1) {
            throw new Error("daemon projection connection is not ready");
          }
          return;
        }
        if (throughSeq === 2) {
          seq2AckAttempts += 1;
          throw Object.assign(new Error("socket closed"), { code: "EPIPE" });
        }
        if (throughSeq === 3) {
          seq3AckAttempts += 1;
          throw Object.assign(new TypeError("invalid ack arg"), { code: "ERR_INVALID_ARG_TYPE" });
        }
      });

      const consumer = new GatewayProjectionConsumer(db, { ack }, {
        maxAckRetries: 2,
      });

      // Seq 1: recovers on retry 1.
      await expect(consumer.handleFrame(event(1))).rejects.toThrow(/not ready/);
      await expect(consumer.handleFrame(event(1))).resolves.toMatchObject({ throughSeq: 1 });
      expect(seq1AckAttempts).toBe(2);
      expect(consumer.diagnostics().skippedAck).toBe(0);

      // Seq 2: transient EPIPE exhausts maxAckRetries=2 (3 total attempts) then settles.
      await expect(consumer.handleFrame(event(2))).rejects.toThrow(/socket closed/);
      await expect(consumer.handleFrame(event(2))).rejects.toThrow(/socket closed/);
      await expect(consumer.handleFrame(event(2))).resolves.toMatchObject({ throughSeq: 2 });
      expect(seq2AckAttempts).toBe(3);
      expect(consumer.diagnostics().skippedAck).toBe(1);

      // Seq 3: non-transient TypeError/ERR_INVALID_ARG_TYPE skips on first attempt without retrying.
      await expect(consumer.handleFrame(event(3))).resolves.toMatchObject({ throughSeq: 3 });
      expect(seq3AckAttempts).toBe(1);
      expect(consumer.diagnostics().skippedAck).toBe(2);

      const joined = stderrLines.join("");
      expect(joined).toContain("op=transport.ack");
      expect(joined).toContain("rawCode=EPIPE");
      expect(joined).toContain("rawCode=ERR_INVALID_ARG_TYPE");
      expect(joined).toContain("errName=TypeError");
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("R1 durable ownership: retains non-transient failed obligation in SQLite, survives consumer replacement, and recovers exactly once on replay", async () => {
    const db = await testDb();
    const ack1 = vi.fn(async () => undefined);
    let block = true;
    const appliedCalls: string[] = [];

    const consumer1 = new GatewayProjectionConsumer(db, { ack: ack1 }, {
      afterCommit: async (ev, result) => {
        if (result !== "applied") return;
        if (block) {
          throw Object.assign(new Error("private constraint detail SECRET_TOKEN_123"), {
            code: "SQLITE_CONSTRAINT",
          });
        }
        appliedCalls.push(ev.eventId);
      },
    });

    const outcome1 = await consumer1.handleFrame(event(1));
    expect(outcome1).toMatchObject({
      outcome: "applied",
      throughSeq: 1,
      afterCommitSkipped: true,
    });
    expect(ack1).toHaveBeenCalledTimes(1);
    expect(appliedCalls).toEqual([]);

    // Durable failed obligation MUST exist in SQLite with sanitized error class (zero secrets).
    const rowsBefore = (await db.execute(
      "SELECT event_id, state, attempts, last_error FROM projection_after_commit_obligations",
    )).rows;
    expect(rowsBefore).toMatchObject([
      {
        event_id: "message:m1",
        state: "failed",
        attempts: 1,
        last_error: "projection_error",
      },
    ]);
    expect(JSON.stringify(rowsBefore)).not.toContain("SECRET_TOKEN_123");

    // Clean consumer replacement over identical file DB: unblock and replay exact duplicate.
    block = false;
    const ack2 = vi.fn(async () => undefined);
    const consumer2 = new GatewayProjectionConsumer(db, { ack: ack2 }, {
      afterCommit: async (ev, result) => {
        if (result !== "applied") return;
        appliedCalls.push(ev.eventId);
      },
    });

    await consumer2.handleFrame(event(1));
    expect(appliedCalls).toEqual(["message:m1"]);
    expect((await db.execute("SELECT * FROM projection_after_commit_obligations")).rows).toHaveLength(0);

    // Subsequent duplicate replay MUST suppress afterCommit (exact-once preserved).
    await consumer2.handleFrame(event(1));
    expect(appliedCalls).toEqual(["message:m1"]);
    expect(ack2).toHaveBeenCalledTimes(2);
  });

  it("r9-r4 (N1): syncDurableObligations reports global counts beyond 500 and drainDurableObligations paginates past 500 failing rows without starvation", async () => {
    const db = await testDb();
    await db.execute("PRAGMA journal_mode = WAL");
    await db.execute("PRAGMA synchronous = OFF");
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);

    try {
      // Seed 502 durable obligations: 500 persistently failed, 1 recoverable failed (#501), 1 pending (#502).
      for (let seq = 1; seq <= 502; seq += 1) {
        await applyCanonicalProjection(db, event(seq).event, {
          recordAfterCommitObligation: true,
        });
      }
      await db.execute(
        "UPDATE projection_after_commit_obligations SET state = 'failed', last_error = 'projection_error' WHERE seq <= 501",
      );

      const ack = vi.fn(async () => undefined);
      const executed: string[] = [];
      const consumer = new GatewayProjectionConsumer(db, { ack }, {
        afterCommit: async (ev) => {
          if (ev.seq <= 500) {
            throw Object.assign(new Error("persistent constraint"), {
              code: "SQLITE_CONSTRAINT",
            });
          }
          executed.push(ev.eventId);
        },
      });

      // Global summary MUST reflect true counts beyond the 500-row work page.
      const before = await consumer.syncDurableObligations();
      expect(before).toMatchObject({
        pendingCount: 1,
        failedCount: 501,
        lastFailedErrorClass: "projection_error",
      });

      // Background drain (includeFailed=false) settles ONLY pending #502 without touching failed rows.
      const afterPendingDrain = await consumer.drainDurableObligations({ includeFailed: false });
      expect(executed).toEqual(["message:m502"]);
      expect(afterPendingDrain).toMatchObject({
        pendingCount: 0,
        failedCount: 501,
      });

      // Explicit drain (includeFailed=true) paginates past the 500 failing rows to recover #501 once.
      const afterFailedDrain = await consumer.drainDurableObligations({ includeFailed: true });
      expect(executed).toEqual(["message:m502", "message:m501"]);
      expect(afterFailedDrain).toMatchObject({
        pendingCount: 0,
        failedCount: 500,
        lastFailedErrorClass: "projection_error",
      });
      expect(await countAfterCommitObligations(db, { states: ["failed"] })).toBe(500);
      expect(await countAfterCommitObligations(db, { states: ["pending"] })).toBe(0);

      // Repeating drain MUST NOT re-execute #501 or loop infinitely.
      const afterSecondDrain = await consumer.drainDurableObligations({ includeFailed: true });
      expect(executed).toEqual(["message:m502", "message:m501"]);
      expect(afterSecondDrain).toMatchObject({
        pendingCount: 0,
        failedCount: 500,
      });
    } finally {
      stderrSpy.mockRestore();
    }
  }, 30_000);

  it("R1: same-epoch prune -> newer state -> replay preserves newer state, suppresses duplicate afterCommit, and ACKs truthfully", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const seenAfterCommit: Array<{ eventId: string; result: "applied" | "duplicate" }> = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result) => {
        seenAfterCommit.push({ eventId: ev.eventId, result });
      },
    });

    const v1Identity: ProjectionFrame = {
      t: "projection",
      event: {
        eventId: "id:v1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 10,
        kind: "identity.upserted",
        version: 1,
        payload: { agentId: "a_ada", name: "ada-v1" },
      },
    };
    const v1Runtime: ProjectionFrame = {
      t: "projection",
      event: {
        eventId: "rt:v1",
        daemonEpoch: "boot-1",
        seq: 2,
        occurredAt: 20,
        kind: "runtime.upserted",
        version: 1,
        payload: { runtimeId: "r_ada", agentId: "a_ada", presence: "online", active: true },
      },
    };
    const v1Members: ProjectionFrame = {
      t: "projection",
      event: {
        eventId: "tm:v1",
        daemonEpoch: "boot-1",
        seq: 3,
        occurredAt: 30,
        kind: "thread.membership.changed",
        version: 1,
        payload: { threadId: "t_1", members: [{ agentId: "a_ada" }] },
      },
    };
    const v1Msg = event(4, { occurredAt: 40 });
    const v2Identity: ProjectionFrame = {
      t: "projection",
      event: {
        eventId: "id:v2",
        daemonEpoch: "boot-1",
        seq: 5,
        occurredAt: 100,
        kind: "identity.upserted",
        version: 1,
        payload: { agentId: "a_ada", name: "ada-v2" },
      },
    };
    const v2Runtime: ProjectionFrame = {
      t: "projection",
      event: {
        eventId: "rt:v2",
        daemonEpoch: "boot-1",
        seq: 6,
        occurredAt: 110,
        kind: "runtime.stopped",
        version: 1,
        payload: { runtimeId: "r_ada" },
      },
    };
    const v2Members: ProjectionFrame = {
      t: "projection",
      event: {
        eventId: "tm:v2",
        daemonEpoch: "boot-1",
        seq: 7,
        occurredAt: 120,
        kind: "thread.membership.changed",
        version: 1,
        payload: { threadId: "t_1", members: [{ agentId: "a_ada" }, { agentId: "a_ben" }] },
      },
    };

    for (const f of [v1Identity, v1Runtime, v1Members, v1Msg, v2Identity, v2Runtime, v2Members]) {
      await consumer.handleFrame(f);
    }
    expect(seenAfterCommit.filter((s) => s.result === "applied")).toHaveLength(7);

    // Prune all v1 rows (occurredAt < 50).
    const pruned = await pruneProjectionEventsBatch(db, {
      cutoffMs: 50,
      maxRows: 100,
      batchSize: 10,
    });
    expect(pruned.deleted).toBe(4);

    // Replay pruned v1 frames (lost ACK / hotCache replay): MUST NOT roll back v2 state or run applied afterCommit!
    seenAfterCommit.length = 0;
    ack.mockClear();
    for (const f of [v1Identity, v1Runtime, v1Members, v1Msg]) {
      const outcome = await consumer.handleFrame(f);
      expect(outcome).toMatchObject({
        outcome: "duplicate",
        daemonEpoch: "boot-1",
        throughSeq: f.t === "projection" ? f.event.seq : 0,
      });
    }
    expect(seenAfterCommit.every((s) => s.result === "duplicate")).toBe(true);
    expect(ack).toHaveBeenCalledTimes(4);
    expect(ack).toHaveBeenNthCalledWith(1, { daemonEpoch: "boot-1", throughSeq: 1 });
    expect(ack).toHaveBeenNthCalledWith(4, { daemonEpoch: "boot-1", throughSeq: 4 });

    expect((await db.execute("SELECT name FROM identities WHERE agent_id = 'a_ada'")).rows[0]?.name).toBe("ada-v2");
    expect((await db.execute("SELECT status FROM runtime_descriptors WHERE runtime_id = 'r_ada'")).rows[0]?.status).toBe("stopped");
    expect((await db.execute("SELECT agent_id FROM thread_members WHERE thread_id = 't_1' ORDER BY agent_id")).rows).toEqual([
      { agent_id: "a_ada" },
      { agent_id: "a_ben" },
    ]);
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows).toEqual([
      { daemon_epoch: "boot-1", through_seq: 7 },
    ]);
  });

  it("R1: protects pending durable obligation across prune and executes afterCommit once on replay", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    let blockSeq1 = true;
    const appliedReceipts: string[] = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result) => {
        if (result !== "applied") return;
        if (blockSeq1 && ev.seq === 1) {
          throw Object.assign(new Error("SQLITE_BUSY"), { code: "SQLITE_BUSY" });
        }
        appliedReceipts.push(ev.eventId);
      },
    });

    await expect(consumer.handleFrame(event(1, { occurredAt: 10 }))).rejects.toThrow(/SQLITE_BUSY/);
    // Advance cursor with seq=2 so seq=1 is eligible by age/cursor, EXCEPT its pending obligation pins it.
    await consumer.handleFrame(event(2, { occurredAt: 200 }));

    const pruned = await pruneProjectionEventsBatch(db, {
      cutoffMs: 100,
      maxRows: 100,
      batchSize: 10,
    });
    expect(pruned.deleted).toBe(0);
    expect((await db.execute("SELECT event_id FROM projection_events WHERE event_id = 'message:m1'")).rows).toHaveLength(1);

    blockSeq1 = false;
    await consumer.handleFrame(event(1, { occurredAt: 10 }));
    expect(appliedReceipts).toEqual(["message:m2", "message:m1"]);
    expect((await db.execute("SELECT * FROM projection_after_commit_obligations")).rows).toHaveLength(0);
  });

  it("R1: ignores retired prior-epoch frames (including seq > 1) without gaps, cursor regression, or stale ACK", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const afterCommitCalls: string[] = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result) => {
        afterCommitCalls.push(`${ev.daemonEpoch}:${ev.seq}:${result}`);
      },
    });

    await consumer.handleFrame(event(1, { daemonEpoch: "boot-1", occurredAt: 10 }));
    await consumer.handleFrame(event(1, { eventId: "boot2:1", daemonEpoch: "boot-2", seq: 1, occurredAt: 100 }));
    await pruneProjectionEventsBatch(db, { cutoffMs: 50, maxRows: 100, batchSize: 10 });

    ack.mockClear();
    afterCommitCalls.length = 0;

    // Replay a retired boot-1 frame with seq > 1 -> must NOT record a gap, regress cursor, run afterCommit, or ACK!
    const outcome = await consumer.handleFrame(event(5, { eventId: "boot1:stale-5", daemonEpoch: "boot-1", seq: 5, occurredAt: 40 }));
    expect(outcome).toEqual({ outcome: "duplicate" });
    expect(ack).not.toHaveBeenCalled();
    expect(afterCommitCalls).toEqual([]);
    expect((await db.execute("SELECT * FROM projection_gaps")).rows).toHaveLength(0);
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows).toEqual([
      { daemon_epoch: "boot-2", through_seq: 1 },
    ]);
  });

  it("R2: preserves epochChanged witness across normal retained duplicate and ambiguous duplicate commit/retry", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const seen: Array<{ eventId: string; result: "applied" | "duplicate"; epochChanged: boolean }> = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result, context) => {
        seen.push({ eventId: ev.eventId, result, epochChanged: context.epochChanged });
      },
    });

    // Normal retained stable-ID duplicate transitioning boot-1 -> boot-2.
    await consumer.handleFrame(event(1, { daemonEpoch: "boot-1", occurredAt: 10 }));
    seen.length = 0;
    await consumer.handleFrame(event(1, { daemonEpoch: "boot-2", occurredAt: 20 }));
    expect(seen).toEqual([{ eventId: "message:m1", result: "duplicate", epochChanged: true }]);

    // Ambiguous commit on duplicate branch transitioning boot-2 -> boot-3: tx.commit() commits then throws SQLITE_IOERR.
    let throwAfterCommitOnce = true;
    const origTransaction = db.transaction.bind(db);
    vi.spyOn(db, "transaction").mockImplementation((async (mode?: TransactionMode) => {
      const tx = await origTransaction(mode);
      if (mode === "write" && throwAfterCommitOnce) {
        const origCommit = tx.commit.bind(tx);
        tx.commit = (async () => {
          await origCommit();
          if (throwAfterCommitOnce) {
            throwAfterCommitOnce = false;
            throw Object.assign(new Error("SQLITE_IOERR"), { code: "SQLITE_IOERR" });
          }
        }) as typeof tx.commit;
      }
      return tx;
    }) as typeof db.transaction);

    seen.length = 0;
    await expect(
      consumer.handleFrame(event(1, { daemonEpoch: "boot-3", occurredAt: 30 })),
    ).rejects.toThrow(/SQLITE_IOERR/);
    expect(seen).toEqual([]);

    // Retry sees cursor already on boot-3, yet MUST retain epochChanged=true with result="duplicate"!
    await consumer.handleFrame(event(1, { daemonEpoch: "boot-3", occurredAt: 30 }));
    expect(seen).toEqual([{ eventId: "message:m1", result: "duplicate", epochChanged: true }]);
  });

  it("R1: delivers newer same-state delivery.settled retries as applied (same-epoch and cross-epoch after prune) while suppressing stale/exact replays", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const seen: Array<{ eventId: string; result: "applied" | "duplicate"; epochChanged: boolean }> = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result, context) => {
        seen.push({ eventId: ev.eventId, result, epochChanged: context.epochChanged });
      },
    });

    const deliveryFrame = (
      daemonEpoch: string,
      seq: number,
      attempt: number,
      failedAt: number,
      errorCode: string,
      errorReason: string,
    ): ProjectionFrame => ({
      t: "projection",
      event: {
        eventId: `delivery:if1:${attempt}:failed`,
        daemonEpoch,
        seq,
        occurredAt: failedAt,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "if1",
          messageId: "m_delivery",
          recipientAgentId: "a_dest",
          state: "failed",
          attempt,
          failedAt,
          errorCode,
          errorReason,
        },
      },
    });

    // Same-epoch retries (increasing timestamp and same-millisecond retry) MUST apply and trigger afterCommit="applied".
    await expect(consumer.handleFrame(deliveryFrame("boot-1", 1, 1, 100, "E1", "first"))).resolves.toMatchObject({
      outcome: "applied",
      throughSeq: 1,
    });
    await expect(consumer.handleFrame(deliveryFrame("boot-1", 2, 2, 200, "E2", "second"))).resolves.toMatchObject({
      outcome: "applied",
      throughSeq: 2,
    });
    await expect(consumer.handleFrame(deliveryFrame("boot-1", 3, 3, 200, "E3", "third"))).resolves.toMatchObject({
      outcome: "applied",
      throughSeq: 3,
    });
    expect(seen).toEqual([
      { eventId: "delivery:if1:1:failed", result: "applied", epochChanged: false },
      { eventId: "delivery:if1:2:failed", result: "applied", epochChanged: false },
      { eventId: "delivery:if1:3:failed", result: "applied", epochChanged: false },
    ]);

    // Advance boot-1 and prune attempt 1..3.
    await consumer.handleFrame(event(4, { daemonEpoch: "boot-1", occurredAt: 250 }));
    await pruneProjectionEventsBatch(db, { cutoffMs: 220, maxRows: 100, batchSize: 10 });

    // Cross-epoch newer same-state retry (attempt 4) after prune MUST apply with epochChanged=true.
    seen.length = 0;
    await expect(consumer.handleFrame(deliveryFrame("boot-2", 1, 4, 300, "E4", "fourth"))).resolves.toMatchObject({
      outcome: "applied",
      daemonEpoch: "boot-2",
      throughSeq: 1,
    });
    expect(seen).toEqual([
      { eventId: "delivery:if1:4:failed", result: "applied", epochChanged: true },
    ]);

    // Advance boot-2 and prune attempt 4.
    await consumer.handleFrame(event(2, { eventId: "message:m_boot2_tail", daemonEpoch: "boot-2", occurredAt: 350 }));
    await pruneProjectionEventsBatch(db, { cutoffMs: 320, maxRows: 100, batchSize: 10 });

    // Exact replay (attempt 4) and stale replay (attempt 3 at same or older timestamp) in boot-3 MUST be duplicates.
    seen.length = 0;
    await expect(consumer.handleFrame(deliveryFrame("boot-3", 1, 4, 300, "E4", "fourth"))).resolves.toMatchObject({
      outcome: "duplicate",
      daemonEpoch: "boot-3",
      throughSeq: 1,
    });
    await expect(consumer.handleFrame(deliveryFrame("boot-3", 2, 3, 300, "E3", "stale"))).resolves.toMatchObject({
      outcome: "duplicate",
      daemonEpoch: "boot-3",
      throughSeq: 2,
    });
    expect(seen).toEqual([
      { eventId: "delivery:if1:4:failed", result: "duplicate", epochChanged: true },
      { eventId: "delivery:if1:3:failed", result: "duplicate", epochChanged: false },
    ]);
    expect(
      (await db.execute("SELECT state, settled_at, error_json, last_event_id FROM delivery_outcomes WHERE message_id = 'm_delivery'")).rows,
    ).toEqual([
      {
        state: "failed",
        settled_at: 300,
        error_json: JSON.stringify({ code: "E4", reason: "fourth" }),
        last_event_id: "delivery:if1:4:failed",
      },
    ]);
  });
});
