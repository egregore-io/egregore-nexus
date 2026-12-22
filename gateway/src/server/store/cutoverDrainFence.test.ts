import { mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { ProcessingAdapterError } from "../hooks/processingAdapter";
import { ProcessingService } from "../hooks/processingService";
import type { ProcessingDefinition } from "../hooks/processingTypes";
import { migrateGatewayStore } from "./migrations";
import {
  assertNotRetiredWholesaleTable,
  assertSafeToRetireWholesaleTables,
  assertSqlTouchesNoRetiredTables,
  buildCutoverWorkKey,
  CutoverDrainFence,
  CutoverFenceError,
  CutoverTransferReceiptLedger,
  REPLACED_CURSOR_TABLES,
  RETIRED_WHOLESALE_TABLES,
} from "./cutoverDrainFence";

function seedLegacyWorkDb(): DatabaseSync {
  const legacyDb = new DatabaseSync(":memory:");
  legacyDb.exec(`
    CREATE TABLE processing_jobs (
      sequence INTEGER PRIMARY KEY AUTOINCREMENT,
      invocation_id TEXT NOT NULL UNIQUE,
      lane TEXT NOT NULL,
      record_json TEXT NOT NULL,
      record_digest TEXT NOT NULL,
      byte_count INTEGER NOT NULL CHECK(byte_count > 0)
    );
    CREATE TABLE processing_handoffs (
      sequence INTEGER PRIMARY KEY AUTOINCREMENT,
      handoff_id TEXT NOT NULL UNIQUE,
      lane TEXT NOT NULL,
      record_json TEXT NOT NULL,
      record_digest TEXT NOT NULL,
      byte_count INTEGER NOT NULL CHECK(byte_count > 0)
    );
    CREATE TABLE projection_after_commit_obligations (
      event_id TEXT PRIMARY KEY,
      daemon_epoch TEXT NOT NULL,
      seq INTEGER NOT NULL,
      kind TEXT NOT NULL,
      message_id TEXT,
      event_json TEXT NOT NULL,
      state TEXT NOT NULL DEFAULT 'pending',
      attempts INTEGER NOT NULL DEFAULT 0,
      last_error TEXT,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL
    );
    CREATE TABLE projection_gaps (id INTEGER PRIMARY KEY);
    CREATE TABLE hotcache_gaps (id INTEGER PRIMARY KEY);
  `);
  return legacyDb;
}

describe("gateway_processing_owner drain fence, 9A2 work transfer & 14 wholesale table retirement guard", () => {
  const dirs: string[] = [];

  afterEach(() => {
    while (dirs.length > 0) {
      rmSync(dirs.pop()!, { recursive: true, force: true });
    }
  });

  function makeTmp(): string {
    const d = mkdtempSync(path.join(os.tmpdir(), "gw-s3b-"));
    dirs.push(d);
    return d;
  }

  it("enforces exclusive gateway_processing_owner lock, monotonic durable generation + deadline fence, rejects symlinks/aliases, and blocks ProcessingService restart while fenced", async () => {
    const dir = makeTmp();
    const lockPath = path.join(dir, "processing.owner.sqlite");
    const stateDbPath = path.join(dir, "gateway.db");
    const emptyLegacy = seedLegacyWorkDb();

    const stateClient = createClient({ url: `file:${stateDbPath}` });
    await migrateGatewayStore(stateClient);

    // Symlink lock path rejected fail-closed.
    const symLock = path.join(dir, "sym.owner.sqlite");
    symlinkSync(stateDbPath, symLock);
    expect(() =>
      CutoverDrainFence.acquire({ ownerLockPath: symLock, stateDbPaths: [stateDbPath] }),
    ).toThrow(CutoverFenceError);

    // State DB inode alias rejected fail-closed.
    expect(() =>
      CutoverDrainFence.acquire({ ownerLockPath: stateDbPath, stateDbPaths: [stateDbPath] }),
    ).toThrow(CutoverFenceError);

    // Acquire generation 1 with durable deadline; concurrent acquisition fails with lock_busy.
    const fence1 = CutoverDrainFence.acquire({
      ownerLockPath: lockPath,
      stateDbPaths: [stateDbPath],
      drainDeadlineMs: 15_000,
      nowMs: () => 1_766_200_000_000,
    });
    expect(fence1.generation).toBe(1);
    expect(fence1.phase).toBe("draining");
    expect(fence1.deadlineAt).toBe(1_766_200_015_000);
    expect(() => fence1.assertGeneration(0)).toThrow(CutoverFenceError);
    expect(() => fence1.assertGeneration(1)).not.toThrow();
    expect(() =>
      CutoverDrainFence.acquire({ ownerLockPath: lockPath, stateDbPaths: [stateDbPath] }),
    ).toThrow(CutoverFenceError);

    // Transition to 'fenced' and release (simulating crash/release while fenced).
    fence1.transitionPhase("fenced");
    expect(fence1.phase).toBe("fenced");
    fence1.release();

    // Finding 4 regression: real ProcessingService restart MUST fail closed while durable phase='fenced'!
    const definition: ProcessingDefinition = {
      generation: "gen_test_restart",
      events: ["agent.output"],
      optional: { identity: "absent", generation: "v1" },
    };
    const svcBlocked = new ProcessingService({
      db: stateClient,
      ownershipUrl: `file:${lockPath}`,
      definitions: [definition],
    });
    await expect(svcBlocked.start()).rejects.toBeInstanceOf(ProcessingAdapterError);
    await svcBlocked.close();

    // Explicit recovery transitions fence to 'rolled_back' -> ProcessingService restart succeeds!
    const fence2 = CutoverDrainFence.acquire({
      ownerLockPath: lockPath,
      stateDbPaths: [stateDbPath],
      nowMs: () => 1_766_200_020_000,
    });
    expect(fence2.generation).toBe(2);
    expect(() => fence2.assertGeneration(1)).toThrow(CutoverFenceError);
    fence2.transitionPhase("rolled_back");
    fence2.release();

    expect(CutoverDrainFence.readDurableGeneration(lockPath)).toEqual({
      generation: 2,
      phase: "rolled_back",
      drainDeadlineAt: 1_766_200_050_000,
    });

    const svcRecovered = new ProcessingService({
      db: stateClient,
      ownershipUrl: `file:${lockPath}`,
      definitions: [definition],
    });
    await svcRecovered.start();
    await svcRecovered.close();

    // transitionPhase('cutover_complete') requires legacyDb with zero residual work.
    const fence3 = CutoverDrainFence.acquire({
      ownerLockPath: lockPath,
      stateDbPaths: [stateDbPath],
      nowMs: () => 1_766_200_030_000,
    });
    expect(() => fence3.transitionPhase("cutover_complete")).toThrow(CutoverFenceError);
    fence3.transitionPhase("cutover_complete", { legacyDb: emptyLegacy });
    expect(() => fence3.transitionPhase("draining")).toThrow(CutoverFenceError);
    fence3.release();

    emptyLegacy.close();
    stateClient.close();
  });

  it("refuses missing handlers, unconfirmed/void dispositions, and unverified transfer receipts across all 3 work kinds", async () => {
    const dir = makeTmp();
    const lockPath = path.join(dir, "processing.owner.sqlite");
    const legacyDb = seedLegacyWorkDb();
    const receiverDb = new DatabaseSync(":memory:");
    const receiptLedger = new CutoverTransferReceiptLedger(receiverDb);

    legacyDb.exec(`
      INSERT INTO processing_jobs (invocation_id, lane, record_json, record_digest, byte_count)
      VALUES ('inv_1', 'lane_a', '{}', 'd_1', 10);
      INSERT INTO processing_handoffs (handoff_id, lane, record_json, record_digest, byte_count)
      VALUES ('h_1', 'lane_a', '{}', 'dh_1', 8);
      INSERT INTO projection_after_commit_obligations
        (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, created_at, updated_at)
      VALUES ('ev_1', 'ep1', 1, 'bus_msg', 'm1', '{"k":1}', 'pending', 0, 100, 100);
    `);

    const fence = CutoverDrainFence.acquire({ ownerLockPath: lockPath });

    // 1. 0 handlers MUST fail closed and retain ALL rows!
    await expect(fence.drainLegacyWork(legacyDb)).rejects.toMatchObject({
      kind: "drain_incomplete",
    });
    expect((legacyDb.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);

    // 2. Void / unconfirmed disposition MUST fail closed, retain row, AND keep in-flight intent fenced!
    await expect(
      fence.drainLegacyWork(legacyDb, {
        onJob: () => undefined as never,
        onHandoff: () => ({ kind: "drained", confirmed: true, effectReceiptId: "r_h1" }),
        onObligation: () => ({ kind: "drained", confirmed: true, effectReceiptId: "r_o1" }),
      }),
    ).rejects.toMatchObject({ kind: "drain_incomplete" });
    expect((legacyDb.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);
    expect(fence.listUnresolvedEffects()).toHaveLength(1);
    expect(
      fence.reconcileUnresolvedEffect(fence.listUnresolvedEffects()[0]!.workKey, {
        outcome: "verified_not_applied",
        evidenceId: "audit_void_1",
      }),
    ).toBe(true);

    // 3. Bare/unverified transfer receipt (no ledger or missing entry) MUST fail closed and retain row!
    await expect(
      fence.drainLegacyWork(legacyDb, {
        receiptLedger,
        onJob: () => ({ kind: "transferred", receiptId: "unwritten_receipt" }),
        onHandoff: () => ({ kind: "drained", confirmed: true, effectReceiptId: "r_h1" }),
        onObligation: () => ({ kind: "drained", confirmed: true, effectReceiptId: "r_o1" }),
      }),
    ).rejects.toMatchObject({ kind: "drain_incomplete" });
    expect((legacyDb.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);

    // 4. transitionPhase('cutover_complete') MUST reject residual work!
    expect(() => fence.transitionPhase("cutover_complete", { legacyDb })).toThrow(CutoverFenceError);

    fence.release();
    legacyDb.close();
    receiverDb.close();
  });

  it("bounds slow/hung handler awaits by remaining deadline, fences late completions, enforces single-flight, and rejects mid-await release or digest mutation", async () => {
    const dir = makeTmp();
    const lockPath1 = path.join(dir, "owner_deadline.sqlite");
    const legacyDb1 = seedLegacyWorkDb();
    legacyDb1.exec(`
      INSERT INTO processing_jobs (invocation_id, lane, record_json, record_digest, byte_count)
      VALUES ('inv_slow', 'lane_a', '{}', 'd_slow', 10);
    `);

    // Repro 2a: 40ms deadline + 90ms slow handler MUST abort on deadline and NOT delete even after 90ms!
    const fenceSlow = CutoverDrainFence.acquire({
      ownerLockPath: lockPath1,
      drainDeadlineMs: 40,
    });
    let slowEntered = false;
    let lateSignalAborted = false;
    let slowCompleted = false;
    await expect(
      fenceSlow.drainLegacyWork(legacyDb1, {
        async onJob(_job, signal) {
          slowEntered = true;
          await new Promise((r) => setTimeout(r, 90));
          lateSignalAborted = signal.aborted;
          slowCompleted = true;
          return { kind: "drained", confirmed: true, effectReceiptId: "late_rcpt" };
        },
      }),
    ).rejects.toMatchObject({ kind: "drain_deadline_exceeded" });
    expect(slowEntered).toBe(true);

    // Wait past the 90ms late handler completion -> job MUST still be intact and switch MUST stay blocked!
    await new Promise((r) => setTimeout(r, 110));
    expect(slowCompleted).toBe(true);
    expect(lateSignalAborted).toBe(true);
    expect((legacyDb1.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);
    expect(() => fenceSlow.transitionPhase("cutover_complete", { legacyDb: legacyDb1 })).toThrow(
      CutoverFenceError,
    );
    fenceSlow.release();

    // Repro 2b: 80ms deadline + permanently hung handler aborts promptly (< 350ms) without hanging!
    const lockPathHung = path.join(dir, "owner_hung.sqlite");
    const fenceHung = CutoverDrainFence.acquire({
      ownerLockPath: lockPathHung,
      drainDeadlineMs: 80,
    });
    let hungEntered = false;
    const tStart = Date.now();
    await expect(
      fenceHung.drainLegacyWork(legacyDb1, {
        onJob() {
          hungEntered = true;
          return new Promise(() => {
            // Never resolves.
          });
        },
      }),
    ).rejects.toMatchObject({ kind: "drain_deadline_exceeded" });
    expect(hungEntered).toBe(true);
    expect(Date.now() - tStart).toBeLessThan(350);
    expect((legacyDb1.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);
    fenceHung.release();

    // Repro 3a: Concurrent drainLegacyWork calls on same fence enforce single-flight (job runs once!).
    const lockPathSf = path.join(dir, "owner_sf.sqlite");
    const fenceSf = CutoverDrainFence.acquire({ ownerLockPath: lockPathSf, drainDeadlineMs: 5000 });
    let runs = 0;
    const p1 = fenceSf.drainLegacyWork(legacyDb1, {
      async onJob() {
        runs += 1;
        await new Promise((r) => setTimeout(r, 25));
        return { kind: "drained", confirmed: true, effectReceiptId: "sf_1" };
      },
    });
    const p2 = fenceSf.drainLegacyWork(legacyDb1, {
      onJob() {
        runs += 1;
        return { kind: "drained", confirmed: true, effectReceiptId: "sf_2" };
      },
    });
    const [r1, r2] = await Promise.allSettled([p1, p2]);
    expect(r1.status).toBe("fulfilled");
    expect(r2.status).toBe("rejected");
    expect(runs).toBe(1);
    fenceSf.release();

    // Repro 3b: Releasing fence during await MUST refuse delete and retain row!
    legacyDb1.exec(`
      INSERT INTO processing_jobs (invocation_id, lane, record_json, record_digest, byte_count)
      VALUES ('inv_rel', 'lane_a', '{}', 'd_rel', 10);
    `);
    const lockPathRel = path.join(dir, "owner_rel.sqlite");
    const fenceRel = CutoverDrainFence.acquire({ ownerLockPath: lockPathRel, drainDeadlineMs: 5000 });
    await expect(
      fenceRel.drainLegacyWork(legacyDb1, {
        async onJob() {
          fenceRel.release();
          return { kind: "drained", confirmed: true, effectReceiptId: "rel_1" };
        },
      }),
    ).rejects.toMatchObject({ kind: "lock_busy" });
    expect((legacyDb1.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);

    // Repro 3c: Mutating record_digest during await MUST fail conditional DELETE with digest_conflict!
    const lockPathMut = path.join(dir, "owner_mut.sqlite");
    const fenceMut = CutoverDrainFence.acquire({ ownerLockPath: lockPathMut, drainDeadlineMs: 5000 });
    await expect(
      fenceMut.drainLegacyWork(legacyDb1, {
        async onJob(job) {
          legacyDb1
            .prepare("UPDATE processing_jobs SET record_digest = 'MUTATED' WHERE invocation_id = ?")
            .run(job.invocationId);
          return { kind: "drained", confirmed: true, effectReceiptId: "mut_1" };
        },
      }),
    ).rejects.toMatchObject({ kind: "digest_conflict" });
    expect((legacyDb1.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);
    fenceMut.release();

    legacyDb1.close();
  });

  it("blocks same-tick rollback and prevents handler dispatch after same-tick release, and keeps timed-out unresolved effects durably fenced across reacquire until reconciled", async () => {
    const dir = makeTmp();
    const stateDbPath = path.join(dir, "gateway_race.db");
    const stateClient = createClient({ url: `file:${stateDbPath}` });
    await migrateGatewayStore(stateClient);

    const legacyDb = seedLegacyWorkDb();
    legacyDb.exec(`
      INSERT INTO processing_jobs (invocation_id, lane, record_json, record_digest, byte_count)
      VALUES ('inv_race_1', 'lane_r', '{}', 'd_race_1', 10);
    `);

    // Race 1: Same-tick transitionPhase('rolled_back') MUST be blocked while drainLegacyWork is active,
    // and same-tick release() before microtask dispatch MUST prevent onJob from ever running!
    const lockSameTick = path.join(dir, "owner_same_tick.sqlite");
    const fenceSameTick = CutoverDrainFence.acquire({
      ownerLockPath: lockSameTick,
      stateDbPaths: [stateDbPath],
      drainDeadlineMs: 5000,
    });
    let handlerStarted = false;
    const pendingDrain = fenceSameTick.drainLegacyWork(legacyDb, {
      onJob() {
        handlerStarted = true;
        return { kind: "drained", confirmed: true, effectReceiptId: "never_runs" };
      },
    });
    // Same-tick rollback MUST throw lock_busy!
    expect(() => fenceSameTick.transitionPhase("rolled_back")).toThrow(CutoverFenceError);
    // Same-tick release BEFORE microtask executes MUST prevent handler from being dispatched!
    fenceSameTick.release();
    await expect(pendingDrain).rejects.toMatchObject({ kind: "lock_busy" });
    expect(handlerStarted).toBe(false);
    expect((legacyDb.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);

    // Race 2: 25ms deadline, 70ms handler ignoring AbortSignal -> timeout -> rollback blocked ->
    // release & reacquire stay durably fenced -> legacy ProcessingService blocked -> late effect settles ->
    // explicit reconciliation unblocks rollback & legacy recovery!
    const lockUnresolved = path.join(dir, "owner_unresolved.sqlite");
    const fenceA = CutoverDrainFence.acquire({
      ownerLockPath: lockUnresolved,
      stateDbPaths: [stateDbPath],
      sourceNode: "node-race",
      drainDeadlineMs: 60,
    });
    let lateEffectApplied = false;
    await expect(
      fenceA.drainLegacyWork(legacyDb, {
        async onJob() {
          // Deliberately ignore AbortSignal and apply a late side effect after deadline!
          await new Promise((r) => setTimeout(r, 140));
          lateEffectApplied = true;
          return { kind: "drained", confirmed: true, effectReceiptId: "late_effect_1" };
        },
      }),
    ).rejects.toMatchObject({ kind: "drain_deadline_exceeded" });

    // Immediate rollback MUST be blocked (unsettled handler + durable unresolved effect)!
    expect(() => fenceA.transitionPhase("rolled_back")).toThrow(CutoverFenceError);
    expect(fenceA.listUnresolvedEffects()).toHaveLength(1);
    const unresolvedKey = fenceA.listUnresolvedEffects()[0]!.workKey;
    expect(unresolvedKey).toBe(buildCutoverWorkKey("node-race", "processing_job", "inv_race_1"));
    fenceA.release();

    // Durable fence & unresolved effect survive release: legacy ProcessingService MUST stay blocked!
    expect(CutoverDrainFence.isLegacyExecutionBlocked(lockUnresolved)).toMatchObject({
      blocked: true,
      phase: "fenced",
      unresolvedCount: 1,
    });
    const def: ProcessingDefinition = {
      generation: "gen_race_test",
      events: ["agent.output"],
      optional: { identity: "absent", generation: "v1" },
    };
    const legacyBlocked = new ProcessingService({
      db: stateClient,
      ownershipUrl: `file:${lockUnresolved}`,
      definitions: [def],
    });
    await expect(legacyBlocked.start()).rejects.toBeInstanceOf(ProcessingAdapterError);
    await legacyBlocked.close();

    // Reacquiring a fresh fence STILL sees the durable unresolved effect and blocks rollback & re-drain!
    const fenceB = CutoverDrainFence.acquire({
      ownerLockPath: lockUnresolved,
      stateDbPaths: [stateDbPath],
      sourceNode: "node-race",
      drainDeadlineMs: 5000,
    });
    expect(fenceB.phase).toBe("fenced");
    expect(fenceB.listUnresolvedEffects()).toHaveLength(1);
    expect(() => fenceB.transitionPhase("rolled_back")).toThrow(CutoverFenceError);
    await expect(
      fenceB.drainLegacyWork(legacyDb, {
        onJob: () => ({ kind: "drained", confirmed: true, effectReceiptId: "should_not_run" }),
      }),
    ).rejects.toThrow(CutoverFenceError);

    // Wait for the late 70ms effect to finish settling, then explicitly reconcile with verification evidence!
    await new Promise((r) => setTimeout(r, 90));
    expect(lateEffectApplied).toBe(true);
    expect(
      fenceB.reconcileUnresolvedEffect(unresolvedKey, {
        outcome: "verified_applied",
        evidenceId: "dest_verified_1",
      }),
    ).toBe(true);
    expect(fenceB.listUnresolvedEffects()).toHaveLength(0);

    // Only AFTER reconciliation can rollback succeed and unblock legacy recovery!
    fenceB.transitionPhase("rolled_back");
    fenceB.release();
    expect(CutoverDrainFence.isLegacyExecutionBlocked(lockUnresolved)).toMatchObject({
      blocked: false,
      phase: "rolled_back",
      unresolvedCount: 0,
    });
    const legacyRecovered = new ProcessingService({
      db: stateClient,
      ownershipUrl: `file:${lockUnresolved}`,
      definitions: [def],
    });
    await legacyRecovered.start();
    await legacyRecovered.close();

    // Race 3 (Slice 3 r4 exact repro): 90ms handler, 300ms deadline, release() at 2ms BEFORE timeout ->
    // reacquire same owner DB without reconciliation MUST still fence unresolved in_flight_dispatched
    // intent, block rolled_back and legacy ProcessingService, and reject late original drain with lock_busy!
    const lockEarlyRelease = path.join(dir, "owner_early_release.sqlite");
    const fenceEarly = CutoverDrainFence.acquire({
      ownerLockPath: lockEarlyRelease,
      stateDbPaths: [stateDbPath],
      sourceNode: "node-early",
      drainDeadlineMs: 300,
    });
    let earlyHandlerEntered = false;
    let earlyEffectFired = false;
    const earlyDrain = fenceEarly.drainLegacyWork(legacyDb, {
      async onJob() {
        earlyHandlerEntered = true;
        await new Promise((r) => setTimeout(r, 90));
        earlyEffectFired = true;
        return { kind: "drained", confirmed: true, effectReceiptId: "early_eff_1" };
      },
    });
    // Wait until handler has actually started (past write-ahead intent), then release() well before 300ms deadline!
    await expect.poll(() => earlyHandlerEntered, { timeout: 200, interval: 2 }).toBe(true);
    await new Promise((r) => setTimeout(r, 2));
    fenceEarly.release();

    // Reacquire same owner DB BEFORE the 90ms effect finishes: MUST see durable in_flight_dispatched!
    const fenceReacquired = CutoverDrainFence.acquire({
      ownerLockPath: lockEarlyRelease,
      stateDbPaths: [stateDbPath],
      sourceNode: "node-early",
      drainDeadlineMs: 5000,
    });
    expect(fenceReacquired.phase).toBe("fenced");
    const earlyUnresolved = fenceReacquired.listUnresolvedEffects();
    expect(earlyUnresolved).toHaveLength(1);
    expect(earlyUnresolved[0]).toMatchObject({
      workKey: buildCutoverWorkKey("node-early", "processing_job", "inv_race_1"),
      reason: "in_flight_dispatched",
    });
    // Cannot roll back without reconciliation!
    expect(() => fenceReacquired.transitionPhase("rolled_back")).toThrow(CutoverFenceError);
    fenceReacquired.release();

    // Legacy ProcessingService MUST stay blocked while in_flight_dispatched is unresolved!
    const legacyStillBlocked = new ProcessingService({
      db: stateClient,
      ownershipUrl: `file:${lockEarlyRelease}`,
      definitions: [def],
    });
    await expect(legacyStillBlocked.start()).rejects.toBeInstanceOf(ProcessingAdapterError);
    await legacyStillBlocked.close();

    // Original 90ms handler completes -> original drain rejects with lock_busy and does NOT delete the job!
    await expect(earlyDrain).rejects.toMatchObject({ kind: "lock_busy" });
    expect(earlyEffectFired).toBe(true);
    expect((legacyDb.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number }).n).toBe(1);

    // Explicit reconciliation clears the fenced intent and unblocks rollback!
    const fenceReconcile = CutoverDrainFence.acquire({
      ownerLockPath: lockEarlyRelease,
      stateDbPaths: [stateDbPath],
      sourceNode: "node-early",
      drainDeadlineMs: 5000,
    });
    expect(
      fenceReconcile.reconcileUnresolvedEffect(earlyUnresolved[0]!.workKey, {
        outcome: "verified_applied",
        evidenceId: "early_dest_verified_1",
      }),
    ).toBe(true);
    fenceReconcile.transitionPhase("rolled_back");
    fenceReconcile.release();

    legacyDb.close();
    stateClient.close();
  });

  it("drains/transfers work in strict lane order with verified receipts, digest-conflict blocking, and exact 14 retired tables guard", async () => {
    const dir = makeTmp();
    const lockPath = path.join(dir, "processing.owner.sqlite");
    const legacyDb = seedLegacyWorkDb();
    const receiverDb = new DatabaseSync(":memory:");
    const receiptLedger = new CutoverTransferReceiptLedger(receiverDb);

    legacyDb.exec(`
      INSERT INTO processing_jobs (invocation_id, lane, record_json, record_digest, byte_count) VALUES
        ('inv_b1', 'lane_b', '{}', 'd_b1', 10),
        ('inv_a1', 'lane_a', '{}', 'd_a1', 10),
        ('inv_a2', 'lane_a', '{}', 'd_a2', 12);
      INSERT INTO processing_handoffs (handoff_id, lane, record_json, record_digest, byte_count) VALUES
        ('h_2', 'lane_b', '{}', 'dh_2', 8),
        ('h_1', 'lane_a', '{}', 'dh_1', 8);
      INSERT INTO projection_after_commit_obligations
        (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, created_at, updated_at) VALUES
        ('ev_2', 'ep1', 2, 'bus_msg', 'm2', '{"k":2}', 'pending', 0, 100, 100),
        ('ev_1', 'ep1', 1, 'bus_msg', 'm1', '{"k":1}', 'pending', 0, 100, 100);
      INSERT INTO projection_gaps (id) VALUES (1);
    `);

    expect(() => assertSafeToRetireWholesaleTables(legacyDb)).toThrow(CutoverFenceError);

    const fence = CutoverDrainFence.acquire({
      ownerLockPath: lockPath,
      sourceNode: "node-alpha",
      drainDeadlineMs: 10_000,
    });

    // Crash after receiving-owner receipt commit before source cleanup -> retry is idempotent (1 effect!).
    let observableEffects = 0;
    await expect(
      fence.drainLegacyWork(legacyDb, {
        receiptLedger,
        onJob(job) {
          if (job.invocationId === "inv_a2") {
            const r = receiptLedger.recordReceipt({
              workKey: job.workKey,
              lane: job.lane,
              payloadDigest: job.recordDigest,
              receiptId: "rcpt_inv_a2",
              recordedAt: Date.now(),
            });
            if (r.status === "recorded") observableEffects += 1;
            throw new Error("crash after commit before source cleanup");
          }
          return { kind: "drained", confirmed: true, effectReceiptId: `eff_${job.invocationId}` };
        },
        onHandoff: (h) => ({ kind: "drained", confirmed: true, effectReceiptId: `eff_${h.handoffId}` }),
        onObligation: (o) => ({ kind: "drained", confirmed: true, effectReceiptId: `eff_${o.eventId}` }),
      }),
    ).rejects.toThrow("crash after commit before source cleanup");
    expect(observableEffects).toBe(1);

    // Changed digest on existing workKey blocks lane fail-closed!
    const invA2Key = buildCutoverWorkKey("node-alpha", "processing_job", "inv_a2");
    expect(() =>
      receiptLedger.recordReceipt({
        workKey: invA2Key,
        lane: "lane_a",
        payloadDigest: "TAMPERED_DIGEST",
        receiptId: "rcpt_tampered",
        recordedAt: Date.now(),
      }),
    ).toThrow(CutoverFenceError);

    // Reconcile the fenced in_flight_dispatched intent using the durable receipt in receiptLedger,
    // then retry cleanly (idempotent duplicate receipt -> 1 observable effect total!).
    expect(fence.listUnresolvedEffects().map((e) => e.workKey)).toEqual([invA2Key]);
    expect(
      fence.reconcileUnresolvedEffect(invA2Key, {
        outcome: "verified_applied",
        evidenceId: receiptLedger.getReceipt(invA2Key)!.receiptId,
      }),
    ).toBe(true);

    // Safe retry drains remaining items with verified transfer receipts & exact disjoint reconciliation.
    const summary = await fence.drainLegacyWork(legacyDb, {
      receiptLedger,
      onJob(job) {
        if (job.invocationId === "inv_a2") {
          const r = receiptLedger.recordReceipt({
            workKey: job.workKey,
            lane: job.lane,
            payloadDigest: job.recordDigest,
            receiptId: "rcpt_inv_a2_retry",
            recordedAt: Date.now(),
          });
          expect(r.status).toBe("duplicate");
          expect(r.receiptId).toBe("rcpt_inv_a2");
          return { kind: "transferred", receiptId: r.receiptId };
        }
        return { kind: "drained", confirmed: true, effectReceiptId: `eff_${job.invocationId}` };
      },
      onHandoff(h) {
        const r = receiptLedger.recordReceipt({
          workKey: h.workKey,
          lane: h.lane,
          payloadDigest: h.recordDigest,
          receiptId: `rcpt_${h.handoffId}`,
          recordedAt: Date.now(),
        });
        return { kind: "transferred", receiptId: r.receiptId };
      },
      onObligation(ob) {
        return { kind: "drained", confirmed: true, effectReceiptId: `eff_${ob.eventId}` };
      },
    });

    expect(observableEffects).toBe(1);
    expect(summary.drainedJobs).toBe(2);
    expect(summary.drainedHandoffs).toBe(2);
    expect(summary.drainedObligations).toBe(2);
    expect(summary.remainingJobs).toBe(0);
    expect(summary.remainingHandoffs).toBe(0);
    expect(summary.remainingObligations).toBe(0);
    const drainedSet = new Set(summary.drainedKeys);
    const transferredSet = new Set(summary.transferredKeys);
    for (const k of drainedSet) expect(transferredSet.has(k)).toBe(false);
    expect(new Set([...drainedSet, ...transferredSet])).toEqual(new Set(summary.frozenPendingKeys));

    // Still blocked by recoverable projection_gaps=1 until resolved.
    expect(() => fence.transitionPhase("cutover_complete", { legacyDb })).toThrow(CutoverFenceError);
    legacyDb.exec("DELETE FROM projection_gaps");

    // Also blocked while any active hook_receipt_merge_inflight lease remains!
    legacyDb.exec(`
      CREATE TABLE IF NOT EXISTS hook_receipt_merge_inflight (
        message_id TEXT PRIMARY KEY,
        owner_id TEXT NOT NULL,
        pid INTEGER NOT NULL,
        acquired_at INTEGER NOT NULL
      );
      INSERT INTO hook_receipt_merge_inflight VALUES ('m_inflight_1', 'owner_a', 12345, 1000);
    `);
    expect(() => fence.transitionPhase("cutover_complete", { legacyDb })).toThrow(
      /active hook_receipt_merge_inflight leases=1/,
    );
    legacyDb.exec("DELETE FROM hook_receipt_merge_inflight");

    fence.transitionPhase("cutover_complete", { legacyDb });
    fence.release();

    // Cross-check exact 15 retired tables + 2 cursor tables against scripts/store-parity/tables.txt.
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
    expect([...RETIRED_WHOLESALE_TABLES].sort()).toEqual(retiredFromInventory);
    expect(RETIRED_WHOLESALE_TABLES).toHaveLength(15);
    expect(REPLACED_CURSOR_TABLES).toHaveLength(2);

    for (const table of [...RETIRED_WHOLESALE_TABLES, ...REPLACED_CURSOR_TABLES]) {
      expect(() => assertNotRetiredWholesaleTable(table)).toThrow(CutoverFenceError);
      expect(() => assertSqlTouchesNoRetiredTables(`SELECT * FROM ${table} LIMIT 1`)).toThrow(
        CutoverFenceError,
      );
    }
    expect(
      assertSqlTouchesNoRetiredTables(
        "-- former projection_events note\nSELECT 'durable_events' FROM gateway_notifications LIMIT 1",
      ),
    ).toContain("gateway_notifications");

    legacyDb.close();
    receiverDb.close();
  });
});
