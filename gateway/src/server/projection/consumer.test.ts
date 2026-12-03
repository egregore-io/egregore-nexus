import { createClient, type TransactionMode } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { countAfterCommitObligations } from "../store/repos/afterCommitObligations";
import { applyCanonicalProjection } from "./apply";
import { GatewayProjectionConsumer, type ProjectionTransport } from "./consumer";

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
});
