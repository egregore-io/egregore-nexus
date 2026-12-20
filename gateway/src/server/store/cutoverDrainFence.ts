/**
 * T-1868 Slice 3b: `gateway_processing_owner` singleton lock, durable generation + drain-deadline fence,
 * single-flight lane-ordered work drain/transfer (`processing_jobs`, `processing_handoffs`,
 * `projection_after_commit_obligations`) with verified receipts, bounded deadline awaits,
 * frozen-digest conditional deletes, and fail-closed retirement guard for the 14 wholesale tables.
 */

import { createHash } from "node:crypto";
import { lstatSync, statSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";

import {
  GATEWAY_RETIRED_WHOLESALE_TABLES,
  GATEWAY_STREAM_REPLACED_CURSOR_TABLES,
} from "./streamDb";

/** Exact 15 legacy wholesale/runtime-lease tables (`retire-review` in `scripts/t1868/tables.txt`). */
export const RETIRED_WHOLESALE_TABLES = GATEWAY_RETIRED_WHOLESALE_TABLES;

/** Exact 2 legacy cursor tables (`stream/24h` in `scripts/t1868/tables.txt`) replaced by `stream.db`. */
export const REPLACED_CURSOR_TABLES = GATEWAY_STREAM_REPLACED_CURSOR_TABLES;

const RETIRED_TABLE_SET: ReadonlySet<string> = new Set([
  ...RETIRED_WHOLESALE_TABLES,
  ...REPLACED_CURSOR_TABLES,
]);

export const DEFAULT_CUTOVER_DRAIN_DEADLINE_MS = 30_000;

export type CutoverFencePhase = "draining" | "fenced" | "cutover_complete" | "rolled_back";

export type CutoverFenceErrorKind =
  | "lock_busy"
  | "invalid_lock_path"
  | "stale_generation"
  | "retired_table"
  | "drain_incomplete"
  | "drain_deadline_exceeded"
  | "digest_conflict"
  | "retirement_blocked"
  | "unresolved_effects";

export interface UnresolvedCutoverEffect {
  readonly workKey: string;
  readonly generation: number;
  readonly lane: string;
  readonly payloadDigest: string;
  readonly reason: string;
  readonly fencedAt: number;
}

export class CutoverFenceError extends Error {
  readonly kind: CutoverFenceErrorKind;

  constructor(kind: CutoverFenceErrorKind, message: string, opts?: { cause?: unknown }) {
    super(message, opts?.cause !== undefined ? { cause: opts.cause } : undefined);
    this.name = "CutoverFenceError";
    this.kind = kind;
  }
}

export type CutoverWorkKind =
  | "processing_job"
  | "processing_handoff"
  | "after_commit_obligation";

/**
 * Explicit confirmed disposition returned by a drain handler before source deletion is permitted:
 * - `drained`: side effect durably completed with an explicit `effectReceiptId` and `confirmed: true`.
 * - `transferred`: receiving owner durably recorded `(workKey, payloadDigest, receiptId)` in
 *   `CutoverTransferReceiptLedger`, verified directly against the ledger before source delete.
 */
export type ConfirmedWorkDisposition =
  | { readonly kind: "drained"; readonly confirmed: true; readonly effectReceiptId: string }
  | { readonly kind: "transferred"; readonly receiptId: string };

/** Build the 9A2 namespaced work key `(sourceNode, workKind, workId)`. */
export function buildCutoverWorkKey(
  sourceNode: string,
  kind: CutoverWorkKind,
  workId: string,
): string {
  const node = sourceNode.trim();
  const id = workId.trim();
  if (!node || !id) {
    throw new CutoverFenceError(
      "drain_incomplete",
      "cutover work key requires non-empty sourceNode and workId",
    );
  }
  return `${node}::${kind}::${id}`;
}

export interface DrainedProcessingJob {
  readonly workKey: string;
  readonly sequence: number;
  readonly invocationId: string;
  readonly lane: string;
  readonly recordJson: string;
  readonly recordDigest: string;
  readonly byteCount: number;
}

export interface DrainedProcessingHandoff {
  readonly workKey: string;
  readonly sequence: number;
  readonly handoffId: string;
  readonly lane: string;
  readonly recordJson: string;
  readonly recordDigest: string;
  readonly byteCount: number;
}

export interface DrainedAfterCommitObligation {
  readonly workKey: string;
  readonly eventId: string;
  readonly daemonEpoch: string;
  readonly seq: number;
  readonly kind: string;
  readonly messageId: string | null;
  readonly eventJson: string;
  readonly payloadDigest: string;
  readonly state: string;
  readonly attempts: number;
  readonly createdAt: number;
}

export interface CutoverDrainSummary {
  readonly generation: number;
  readonly drainedJobs: number;
  readonly drainedHandoffs: number;
  readonly drainedObligations: number;
  readonly remainingJobs: number;
  readonly remainingHandoffs: number;
  readonly remainingObligations: number;
  readonly frozenPendingKeys: readonly string[];
  readonly drainedKeys: readonly string[];
  readonly transferredKeys: readonly string[];
  readonly transferDigest: string;
}

export interface CutoverFenceOptions {
  /** Path to the dedicated `gateway_processing_owner` SQLite lock file (must NOT alias any state DB). */
  ownerLockPath: string;
  /** Paths to state DBs (`gateway.db`, `nexus.db`, `stream.db`) that `ownerLockPath` must never alias. */
  stateDbPaths?: readonly string[];
  /** Finite drain budget in milliseconds from `acquire()` (default 30_000). */
  drainDeadlineMs?: number;
  /** Source node identifier used to namespace transferred work keys (default "local"). */
  sourceNode?: string;
  /** Optional clock override for deterministic tests. */
  nowMs?: () => number;
}

export interface CutoverDrainHandlers {
  /** Required whenever any handler returns `{ kind: "transferred", receiptId }`. */
  receiptLedger?: CutoverTransferReceiptLedger;
  /** Required whenever `processing_jobs` has pending rows. */
  onJob?: (
    job: DrainedProcessingJob,
    signal: AbortSignal,
  ) => Promise<ConfirmedWorkDisposition> | ConfirmedWorkDisposition;
  /** Required whenever `processing_handoffs` has pending rows. */
  onHandoff?: (
    handoff: DrainedProcessingHandoff,
    signal: AbortSignal,
  ) => Promise<ConfirmedWorkDisposition> | ConfirmedWorkDisposition;
  /** Required whenever `projection_after_commit_obligations` has pending rows. */
  onObligation?: (
    obligation: DrainedAfterCommitObligation,
    signal: AbortSignal,
  ) => Promise<ConfirmedWorkDisposition> | ConfirmedWorkDisposition;
}

export interface TransferReceiptResult {
  readonly status: "recorded" | "duplicate";
  readonly receiptId: string;
  readonly workKey: string;
  readonly payloadDigest: string;
}

/**
 * Durable receiving-owner transfer receipt ledger (9A2 "Unfinished work"):
 * - Records a unique durable receipt with the work BEFORE acknowledging transfer.
 * - An identical retry (`same workKey && same payloadDigest`) returns the existing receipt.
 * - A changed `payloadDigest` for an existing `workKey` blocks the lane fail-closed (`digest_conflict`).
 */
export class CutoverTransferReceiptLedger {
  constructor(private readonly db: DatabaseSync) {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS gateway_cutover_work_transfer_receipts (
        work_key TEXT PRIMARY KEY,
        lane TEXT NOT NULL,
        payload_digest TEXT NOT NULL,
        receipt_id TEXT NOT NULL UNIQUE,
        recorded_at BIGINT NOT NULL
      );
    `);
  }

  recordReceipt(params: {
    workKey: string;
    lane: string;
    payloadDigest: string;
    receiptId: string;
    recordedAt: number;
  }): TransferReceiptResult {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const existing = this.db
        .prepare(
          "SELECT receipt_id, payload_digest FROM gateway_cutover_work_transfer_receipts WHERE work_key = ? LIMIT 1",
        )
        .get(params.workKey) as { receipt_id: string; payload_digest: string } | undefined;
      if (existing) {
        if (existing.payload_digest !== params.payloadDigest) {
          throw new CutoverFenceError(
            "digest_conflict",
            `cutover transfer digest conflict on work key '${params.workKey}' (lane '${params.lane}' blocked)`,
          );
        }
        this.db.exec("COMMIT");
        return {
          status: "duplicate",
          receiptId: String(existing.receipt_id),
          workKey: params.workKey,
          payloadDigest: String(existing.payload_digest),
        };
      }
      this.db
        .prepare(
          "INSERT INTO gateway_cutover_work_transfer_receipts (work_key, lane, payload_digest, receipt_id, recorded_at) " +
            "VALUES (?, ?, ?, ?, ?)",
        )
        .run(
          params.workKey,
          params.lane,
          params.payloadDigest,
          params.receiptId,
          params.recordedAt,
        );
      this.db.exec("COMMIT");
      return {
        status: "recorded",
        receiptId: params.receiptId,
        workKey: params.workKey,
        payloadDigest: params.payloadDigest,
      };
    } catch (err) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // Ignore rollback errors if not in transaction.
      }
      throw err;
    }
  }

  getReceipt(workKey: string): { receiptId: string; payloadDigest: string; lane: string } | null {
    const row = this.db
      .prepare(
        "SELECT receipt_id, payload_digest, lane FROM gateway_cutover_work_transfer_receipts WHERE work_key = ? LIMIT 1",
      )
      .get(workKey) as { receipt_id: string; payload_digest: string; lane: string } | undefined;
    if (!row) return null;
    return {
      receiptId: String(row.receipt_id),
      payloadDigest: String(row.payload_digest),
      lane: String(row.lane),
    };
  }
}

/**
 * Fail-closed guard rejecting any post-cutover access to the 14 retired wholesale tables
 * or 2 replaced cursor tables.
 */
export function assertNotRetiredWholesaleTable(tableName: string): string {
  const normalized = tableName.trim().toLowerCase();
  if (RETIRED_TABLE_SET.has(normalized)) {
    throw new CutoverFenceError(
      "retired_table",
      `refusing post-cutover access to retired wholesale/cursor table '${normalized}'`,
    );
  }
  return tableName;
}

/**
 * Scan a SQL statement (outside single-quoted string literals and SQL comments) and fail closed
 * if it references any of the 14 retired wholesale tables or 2 replaced cursor tables.
 */
export function assertSqlTouchesNoRetiredTables(sql: string): string {
  const stripped = sql
    .replace(/'(?:''|[^'])*'/g, " '' ")
    .replace(/--[^\r\n]*/g, " ")
    .replace(/\/\*[\s\S]*?\*\//g, " ");
  for (const table of RETIRED_TABLE_SET) {
    const re = new RegExp(`\\b${table}\\b`, "i");
    if (re.test(stripped)) {
      throw new CutoverFenceError(
        "retired_table",
        `SQL references retired wholesale/cursor table '${table}'`,
      );
    }
  }
  return sql;
}

/**
 * 9A2 precondition guard: refuse discarding any of the 14 retired projection/processing tables
 * or switching to `cutover_complete` while any pending work item or recoverable gap still remains.
 */
export function assertSafeToRetireWholesaleTables(legacyDb: DatabaseSync): void {
  const countTable = (name: string): number => {
    const exists = legacyDb
      .prepare("SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1")
      .get(name) as { ok?: number } | undefined;
    if (exists?.ok !== 1) return 0;
    const row = legacyDb.prepare(`SELECT COUNT(*) AS n FROM "${name}"`).get() as { n: number };
    return Number(row.n);
  };

  const blockers: string[] = [];
  for (const [table, label] of [
    ["processing_jobs", "pending processing_jobs"],
    ["processing_handoffs", "pending processing_handoffs"],
    ["projection_after_commit_obligations", "pending projection_after_commit_obligations"],
    ["hook_receipt_merge_inflight", "active hook_receipt_merge_inflight leases"],
    ["projection_gaps", "recoverable projection_gaps"],
    ["hotcache_gaps", "recoverable hotcache_gaps"],
  ] as const) {
    const count = countTable(table);
    if (count > 0) {
      blockers.push(`${label}=${count}`);
    }
  }

  if (blockers.length > 0) {
    throw new CutoverFenceError(
      "retirement_blocked",
      `cannot retire wholesale projection tables while unresolved work/gaps remain: ${blockers.join(", ")}`,
    );
  }
}

function assertNonSymlinkAndNotAliasingState(
  ownerLockPath: string,
  stateDbPaths: readonly string[],
): void {
  const lstat = lstatSync(ownerLockPath, { throwIfNoEntry: false });
  if (lstat && lstat.isSymbolicLink()) {
    throw new CutoverFenceError(
      "invalid_lock_path",
      `refusing symlink gateway_processing_owner lock path '${ownerLockPath}'`,
    );
  }
  if (!lstat) return;
  for (const statePath of stateDbPaths) {
    const stateStat = statSync(statePath, { throwIfNoEntry: false });
    if (stateStat && lstat.dev === stateStat.dev && lstat.ino === stateStat.ino) {
      throw new CutoverFenceError(
        "invalid_lock_path",
        `gateway_processing_owner lock '${ownerLockPath}' must not alias state DB '${statePath}'`,
      );
    }
  }
}

function sha256Hex(raw: string): string {
  return createHash("sha256").update(raw, "utf8").digest("hex");
}

function verifyConfirmedDisposition(
  workKey: string,
  frozenDigest: string,
  disposition: unknown,
  receiptLedger?: CutoverTransferReceiptLedger,
): "drained" | "transferred" {
  if (!disposition || typeof disposition !== "object") {
    throw new CutoverFenceError(
      "drain_incomplete",
      `handler for '${workKey}' must return an explicit confirmed disposition before source deletion`,
    );
  }
  const d = disposition as Record<string, unknown>;
  if (d.kind === "drained") {
    if (
      d.confirmed !== true ||
      typeof d.effectReceiptId !== "string" ||
      d.effectReceiptId.trim().length === 0
    ) {
      throw new CutoverFenceError(
        "drain_incomplete",
        `drained disposition for '${workKey}' requires confirmed=true and non-empty effectReceiptId`,
      );
    }
    return "drained";
  }
  if (d.kind === "transferred") {
    if (typeof d.receiptId !== "string" || d.receiptId.trim().length === 0) {
      throw new CutoverFenceError(
        "drain_incomplete",
        `transferred disposition for '${workKey}' requires non-empty receiptId`,
      );
    }
    if (!receiptLedger) {
      throw new CutoverFenceError(
        "drain_incomplete",
        `transferred disposition for '${workKey}' requires a verifiable CutoverTransferReceiptLedger`,
      );
    }
    const stored = receiptLedger.getReceipt(workKey);
    if (!stored) {
      throw new CutoverFenceError(
        "drain_incomplete",
        `transferred disposition for '${workKey}' has no durable receipt in receiptLedger`,
      );
    }
    if (stored.receiptId !== d.receiptId) {
      throw new CutoverFenceError(
        "drain_incomplete",
        `transfer receiptId mismatch for '${workKey}' (expected '${stored.receiptId}', got '${d.receiptId}')`,
      );
    }
    if (stored.payloadDigest !== frozenDigest) {
      throw new CutoverFenceError(
        "digest_conflict",
        `transfer receipt digest mismatch for '${workKey}'`,
      );
    }
    return "transferred";
  }
  throw new CutoverFenceError(
    "drain_incomplete",
    `unsupported work disposition kind for '${workKey}'`,
  );
}

/**
 * Exclusive cutover drain & generation fence holding `gateway_processing_owner` (`BEGIN IMMEDIATE`)
 * while draining in-flight legacy Gateway processing work in strict lane order within a
 * bounded deadline.
 */
export class CutoverDrainFence {
  private ownerConn?: DatabaseSync;
  private currentGeneration = 0;
  private currentPhase: CutoverFencePhase = "draining";
  private drainingInFlight = false;
  private drainAborted = false;
  private readonly unsettledHandlers = new Set<Promise<unknown>>();
  private readonly drainDeadlineAt: number;
  private readonly sourceNode: string;
  private readonly nowMs: () => number;

  private constructor(
    ownerConn: DatabaseSync,
    generation: number,
    phase: CutoverFencePhase,
    drainDeadlineAt: number,
    sourceNode: string,
    nowMs: () => number,
  ) {
    this.ownerConn = ownerConn;
    this.currentGeneration = generation;
    this.currentPhase = phase;
    this.drainDeadlineAt = drainDeadlineAt;
    this.sourceNode = sourceNode;
    this.nowMs = nowMs;
  }

  /**
   * Acquire the exclusive `gateway_processing_owner` singleton lock (`timeout: 0`, fail-fast),
   * advance the durable cutover generation + deadline fence atomically, and verify no
   * competing owner advanced the generation before holding the lifetime `BEGIN IMMEDIATE` lock.
   */
  static acquire(opts: CutoverFenceOptions): CutoverDrainFence {
    const statePaths = opts.stateDbPaths ?? [];
    const nowMs = opts.nowMs ?? Date.now;
    const drainBudgetMs = opts.drainDeadlineMs ?? DEFAULT_CUTOVER_DRAIN_DEADLINE_MS;
    if (!Number.isSafeInteger(drainBudgetMs) || drainBudgetMs <= 0) {
      throw new CutoverFenceError("drain_incomplete", "drainDeadlineMs must be a positive integer");
    }
    const sourceNode = (opts.sourceNode ?? "local").trim();
    if (!sourceNode) {
      throw new CutoverFenceError("drain_incomplete", "sourceNode must be non-empty");
    }

    assertNonSymlinkAndNotAliasingState(opts.ownerLockPath, statePaths);

    let conn: DatabaseSync | undefined;
    try {
      conn = new DatabaseSync(opts.ownerLockPath, { timeout: 0 });
      assertNonSymlinkAndNotAliasingState(opts.ownerLockPath, statePaths);
      conn.exec(`
        CREATE TABLE IF NOT EXISTS gateway_processing_owner (
          singleton INTEGER PRIMARY KEY CHECK(singleton = 1)
        );
        CREATE TABLE IF NOT EXISTS gateway_cutover_generation_fence (
          singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
          generation BIGINT NOT NULL,
          phase TEXT NOT NULL CHECK(phase IN ('draining','fenced','cutover_complete','rolled_back')),
          drain_deadline_at BIGINT NOT NULL,
          updated_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS gateway_cutover_unresolved_effects (
          work_key TEXT PRIMARY KEY,
          generation BIGINT NOT NULL,
          lane TEXT NOT NULL,
          payload_digest TEXT NOT NULL,
          reason TEXT NOT NULL,
          fenced_at BIGINT NOT NULL
        );
      `);

      const now = nowMs();
      const deadlineAt = now + drainBudgetMs;
      conn.exec("BEGIN IMMEDIATE");
      conn.exec("INSERT OR IGNORE INTO gateway_processing_owner VALUES(1)");
      const prev = conn
        .prepare("SELECT generation FROM gateway_cutover_generation_fence WHERE singleton = 1")
        .get() as { generation: number } | undefined;
      const nextGen = Number(prev?.generation ?? 0) + 1;
      const unresolvedCount = Number(
        (
          conn
            .prepare("SELECT COUNT(*) AS n FROM gateway_cutover_unresolved_effects")
            .get() as { n: number }
        ).n,
      );
      const initialPhase: CutoverFencePhase = unresolvedCount > 0 ? "fenced" : "draining";
      conn
        .prepare(
          "INSERT INTO gateway_cutover_generation_fence (singleton, generation, phase, drain_deadline_at, updated_at) " +
            "VALUES (1, ?, ?, ?, ?) " +
            "ON CONFLICT(singleton) DO UPDATE SET " +
            "  generation = excluded.generation, " +
            "  phase = excluded.phase, " +
            "  drain_deadline_at = excluded.drain_deadline_at, " +
            "  updated_at = excluded.updated_at",
        )
        .run(nextGen, initialPhase, deadlineAt, now);
      conn.exec("COMMIT");

      // Hold the exclusive write lock on `gateway_processing_owner` and immediately re-verify that our
      // committed generation is still active (fail-closed against any TOCTOU competitor).
      conn.exec("BEGIN IMMEDIATE");
      conn.exec("INSERT OR IGNORE INTO gateway_processing_owner VALUES(1)");
      const confirmed = conn
        .prepare("SELECT generation FROM gateway_cutover_generation_fence WHERE singleton = 1")
        .get() as { generation: number } | undefined;
      if (Number(confirmed?.generation ?? 0) !== nextGen) {
        throw new CutoverFenceError(
          "stale_generation",
          `competing owner advanced cutover generation beyond ${nextGen}`,
        );
      }

      return new CutoverDrainFence(conn, nextGen, initialPhase, deadlineAt, sourceNode, nowMs);
    } catch (err) {
      if (conn) {
        try {
          conn.exec("ROLLBACK");
        } catch {
          // Ignore if no active transaction.
        }
        try {
          conn.close();
        } catch {
          // Ignore close errors.
        }
      }
      if (err instanceof CutoverFenceError) throw err;
      throw new CutoverFenceError(
        "lock_busy",
        `unable to acquire exclusive gateway_processing_owner cutover lock: ${err instanceof Error ? err.message : String(err)}`,
        { cause: err },
      );
    }
  }

  /** Read the current durable generation + deadline fence without acquiring the exclusive lock. */
  static readDurableGeneration(ownerLockPath: string): {
    generation: number;
    phase: CutoverFencePhase;
    drainDeadlineAt: number;
  } | null {
    const lstat = lstatSync(ownerLockPath, { throwIfNoEntry: false });
    if (!lstat || lstat.isSymbolicLink()) return null;
    const conn = new DatabaseSync(ownerLockPath, { readOnly: true });
    try {
      const row = conn
        .prepare(
          "SELECT generation, phase, drain_deadline_at FROM gateway_cutover_generation_fence WHERE singleton = 1",
        )
        .get() as
        | { generation: number; phase: CutoverFencePhase; drain_deadline_at: number }
        | undefined;
      if (!row) return null;
      return {
        generation: Number(row.generation),
        phase: row.phase,
        drainDeadlineAt: Number(row.drain_deadline_at),
      };
    } catch {
      return null;
    } finally {
      conn.close();
    }
  }

  /**
   * Check whether a durable cutover fence or unresolved ambiguous side effect blocks legacy
   * consumer startup/replay (`ProcessingService`, `projection/service.ts`, `hooks/service.ts`).
   */
  static isLegacyExecutionBlocked(ownerLockPath: string): {
    blocked: boolean;
    phase?: CutoverFencePhase;
    generation?: number;
    unresolvedCount: number;
  } {
    const lstat = lstatSync(ownerLockPath, { throwIfNoEntry: false });
    if (!lstat) return { blocked: false, unresolvedCount: 0 };
    if (lstat.isSymbolicLink()) return { blocked: true, unresolvedCount: 0 };
    const conn = new DatabaseSync(ownerLockPath, { readOnly: true });
    try {
      let unresolvedCount = 0;
      const unresolvedTable = conn
        .prepare(
          "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'gateway_cutover_unresolved_effects' LIMIT 1",
        )
        .get() as { ok?: number } | undefined;
      if (unresolvedTable?.ok === 1) {
        unresolvedCount = Number(
          (conn.prepare("SELECT COUNT(*) AS n FROM gateway_cutover_unresolved_effects").get() as { n: number })
            .n,
        );
      }
      const fenceTable = conn
        .prepare(
          "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'gateway_cutover_generation_fence' LIMIT 1",
        )
        .get() as { ok?: number } | undefined;
      if (fenceTable?.ok !== 1) {
        return { blocked: unresolvedCount > 0, unresolvedCount };
      }
      const row = conn
        .prepare("SELECT generation, phase FROM gateway_cutover_generation_fence WHERE singleton = 1 LIMIT 1")
        .get() as { generation: number; phase: CutoverFencePhase } | undefined;
      if (!row) {
        return { blocked: unresolvedCount > 0, unresolvedCount };
      }
      const blocked = row.phase !== "rolled_back" || unresolvedCount > 0;
      return {
        blocked,
        phase: row.phase,
        generation: Number(row.generation),
        unresolvedCount,
      };
    } finally {
      conn.close();
    }
  }

  get generation(): number {
    return this.currentGeneration;
  }

  get phase(): CutoverFencePhase {
    return this.currentPhase;
  }

  get deadlineAt(): number {
    return this.drainDeadlineAt;
  }

  get isAborted(): boolean {
    return this.drainAborted;
  }

  /** List all durably fenced unresolved side effects that must be reconciled before rollback/cutover. */
  listUnresolvedEffects(): UnresolvedCutoverEffect[] {
    const conn = this.requireOpen();
    const rows = conn
      .prepare(
        "SELECT work_key, generation, lane, payload_digest, reason, fenced_at " +
          "FROM gateway_cutover_unresolved_effects ORDER BY fenced_at ASC, work_key ASC",
      )
      .all() as Array<{
      work_key: string;
      generation: number;
      lane: string;
      payload_digest: string;
      reason: string;
      fenced_at: number;
    }>;
    return rows.map((r) => ({
      workKey: String(r.work_key),
      generation: Number(r.generation),
      lane: String(r.lane),
      payloadDigest: String(r.payload_digest),
      reason: String(r.reason),
      fencedAt: Number(r.fenced_at),
    }));
  }

  /**
   * Explicitly reconcile and clear a durably fenced unresolved side effect AFTER verifying with
   * the destination whether the effect applied. Refuses while any in-process handler is still
   * unsettled so late completions cannot race reconciliation.
   */
  reconcileUnresolvedEffect(
    workKey: string,
    resolution: {
      outcome: "verified_applied" | "verified_not_applied";
      evidenceId: string;
    },
  ): boolean {
    const conn = this.requireOpen();
    if (this.drainingInFlight || this.unsettledHandlers.size > 0) {
      throw new CutoverFenceError(
        "unresolved_effects",
        "cannot reconcile unresolved effects while drain handlers are still unsettled",
      );
    }
    if (!resolution.evidenceId || resolution.evidenceId.trim().length === 0) {
      throw new CutoverFenceError(
        "drain_incomplete",
        "reconcileUnresolvedEffect requires non-empty verification evidenceId",
      );
    }
    const res = conn
      .prepare("DELETE FROM gateway_cutover_unresolved_effects WHERE work_key = ?")
      .run(workKey);
    const removed = Number(res.changes ?? 0) > 0;
    this.commitAndReholdLock(conn);
    return removed;
  }

  private commitAndReholdLock(conn: DatabaseSync): void {
    conn.exec("COMMIT");
    conn.exec("BEGIN IMMEDIATE");
    const confirmed = conn
      .prepare("SELECT generation FROM gateway_cutover_generation_fence WHERE singleton = 1")
      .get() as { generation: number } | undefined;
    if (Number(confirmed?.generation ?? 0) !== this.currentGeneration) {
      conn.exec("ROLLBACK");
      throw new CutoverFenceError(
        "stale_generation",
        `competing owner advanced cutover generation beyond ${this.currentGeneration}`,
      );
    }
  }

  private recordInFlightIntent(meta: {
    workKey: string;
    lane: string;
    payloadDigest: string;
  }): void {
    const conn = this.requireOpen();
    const now = this.nowMs();
    conn
      .prepare(
        "INSERT INTO gateway_cutover_unresolved_effects (work_key, generation, lane, payload_digest, reason, fenced_at) " +
          "VALUES (?, ?, ?, ?, 'in_flight_dispatched', ?) " +
          "ON CONFLICT(work_key) DO UPDATE SET " +
          "  generation = excluded.generation, " +
          "  lane = excluded.lane, " +
          "  payload_digest = excluded.payload_digest, " +
          "  reason = excluded.reason, " +
          "  fenced_at = excluded.fenced_at",
      )
      .run(meta.workKey, this.currentGeneration, meta.lane, meta.payloadDigest, now);
    this.commitAndReholdLock(conn);
  }

  private clearSettledIntent(workKey: string): void {
    const conn = this.requireOpen();
    conn.prepare("DELETE FROM gateway_cutover_unresolved_effects WHERE work_key = ?").run(workKey);
    this.commitAndReholdLock(conn);
  }

  private persistUnresolvedEffect(meta: {
    workKey: string;
    lane: string;
    payloadDigest: string;
    reason: string;
  }): void {
    if (!this.ownerConn) return;
    const conn = this.ownerConn;
    const now = this.nowMs();
    conn
      .prepare(
        "INSERT INTO gateway_cutover_unresolved_effects (work_key, generation, lane, payload_digest, reason, fenced_at) " +
          "VALUES (?, ?, ?, ?, ?, ?) " +
          "ON CONFLICT(work_key) DO UPDATE SET " +
          "  generation = excluded.generation, " +
          "  lane = excluded.lane, " +
          "  payload_digest = excluded.payload_digest, " +
          "  reason = excluded.reason, " +
          "  fenced_at = excluded.fenced_at",
      )
      .run(meta.workKey, this.currentGeneration, meta.lane, meta.payloadDigest, meta.reason, now);
    conn
      .prepare(
        "UPDATE gateway_cutover_generation_fence SET phase = 'fenced', updated_at = ? " +
          "WHERE singleton = 1 AND generation = ?",
      )
      .run(now, this.currentGeneration);
    this.currentPhase = "fenced";
    this.commitAndReholdLock(conn);
  }

  /** Reject stale callers/workers whose generation lags behind the active cutover fence. */
  assertGeneration(callerGeneration: number): void {
    if (!Number.isSafeInteger(callerGeneration) || callerGeneration < this.currentGeneration) {
      throw new CutoverFenceError(
        "stale_generation",
        `stale cutover generation ${callerGeneration}; active fence is ${this.currentGeneration}`,
      );
    }
  }

  /** Assert drain deadline has not expired; aborts switch fail-closed if exceeded. */
  assertWithinDeadline(): void {
    const now = this.nowMs();
    if (now > this.drainDeadlineAt) {
      this.drainAborted = true;
      throw new CutoverFenceError(
        "drain_deadline_exceeded",
        `cutover drain deadline ${this.drainDeadlineAt} exceeded at ${now}; aborting switch`,
      );
    }
  }

  private assertActiveDrainOwner(): void {
    const conn = this.requireOpen();
    if (this.drainAborted) {
      throw new CutoverFenceError(
        "drain_deadline_exceeded",
        "cutover drain was aborted; late completion fenced and source row retained",
      );
    }
    if (this.currentPhase !== "draining") {
      throw new CutoverFenceError(
        "stale_generation",
        `cutover fence phase '${this.currentPhase}' is no longer draining`,
      );
    }
    this.assertWithinDeadline();
    const row = conn
      .prepare("SELECT generation, phase FROM gateway_cutover_generation_fence WHERE singleton = 1")
      .get() as { generation: number; phase: CutoverFencePhase } | undefined;
    if (!row || Number(row.generation) !== this.currentGeneration || row.phase !== "draining") {
      this.drainAborted = true;
      throw new CutoverFenceError(
        "stale_generation",
        `cutover fence ownership changed during drain (expected gen=${this.currentGeneration}, phase=draining)`,
      );
    }
  }

  private async runHandlerBounded<T>(
    meta: { workKey: string; lane: string; payloadDigest: string },
    invoke: (signal: AbortSignal) => Promise<T> | T,
  ): Promise<T> {
    this.assertActiveDrainOwner();
    const existingUnresolved = this.requireOpen()
      .prepare("SELECT reason FROM gateway_cutover_unresolved_effects WHERE work_key = ? LIMIT 1")
      .get(meta.workKey) as { reason: string } | undefined;
    if (existingUnresolved) {
      throw new CutoverFenceError(
        "unresolved_effects",
        `work key '${meta.workKey}' is durably fenced (${existingUnresolved.reason}) and cannot be re-dispatched until reconciled`,
      );
    }

    const remainingMs = this.drainDeadlineAt - this.nowMs();
    if (remainingMs <= 0) {
      this.drainAborted = true;
      throw new CutoverFenceError(
        "drain_deadline_exceeded",
        `cutover drain deadline ${this.drainDeadlineAt} reached before handler dispatch`,
      );
    }

    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | null = null;
    let timedOut = false;
    let dispatched = false;

    const handlerPromise = Promise.resolve().then(() => {
      // Re-check active ownership & phase right before invoking handler so same-tick release
      // or ownership loss before microtask dispatch NEVER invokes the handler!
      this.assertActiveDrainOwner();
      // Durably persist in-flight intent BEFORE dispatch so crash/release before timeout
      // keeps this workKey fenced across reacquire until verified & reconciled.
      this.recordInFlightIntent(meta);
      dispatched = true;
      return invoke(controller.signal);
    });
    this.unsettledHandlers.add(handlerPromise);
    handlerPromise
      .catch(() => {})
      .finally(() => {
        this.unsettledHandlers.delete(handlerPromise);
      });

    const timeoutPromise = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        timedOut = true;
        this.drainAborted = true;
        if (dispatched) {
          this.persistUnresolvedEffect({
            ...meta,
            reason: "timeout_ambiguous_effect",
          });
        }
        const err = new CutoverFenceError(
          "drain_deadline_exceeded",
          `cutover drain handler exceeded remaining budget (${remainingMs}ms); aborting switch and fencing unresolved effect`,
        );
        controller.abort(err);
        reject(err);
      }, remainingMs);
      timer.unref?.();
    });

    try {
      const result = await Promise.race([handlerPromise, timeoutPromise]);
      if (timedOut || this.drainAborted || this.nowMs() > this.drainDeadlineAt) {
        this.drainAborted = true;
        if (dispatched) {
          this.persistUnresolvedEffect({
            ...meta,
            reason: "late_completion_past_deadline",
          });
        }
        throw new CutoverFenceError(
          "drain_deadline_exceeded",
          "cutover drain aborted before handler completion; late result fenced",
        );
      }
      // Re-verify active owner, phase, generation, and deadline IMMEDIATELY after await!
      this.assertActiveDrainOwner();
      return result;
    } finally {
      if (timer !== null) {
        clearTimeout(timer);
      }
    }
  }

  /**
   * Persist a phase transition (`fenced`, `cutover_complete`, `rolled_back`).
   * - Refuses ALL transitions while `drainLegacyWork` is active (`drainingInFlight`).
   * - Refuses `rolled_back` and `cutover_complete` while any dispatched handler is still
   *   unsettled OR any durable unresolved side effect remains in `gateway_cutover_unresolved_effects`.
   * - `cutover_complete` additionally requires `opts.legacyDb` with zero residual pending work
   *   or recoverable gaps (`assertSafeToRetireWholesaleTables`).
   */
  transitionPhase(
    phase: CutoverFencePhase,
    opts?: { legacyDb?: DatabaseSync },
  ): void {
    const conn = this.requireOpen();
    if (this.drainingInFlight) {
      throw new CutoverFenceError(
        "lock_busy",
        `cannot transition cutover phase to '${phase}' while drainLegacyWork is active`,
      );
    }
    if (this.currentPhase === "cutover_complete" || this.currentPhase === "rolled_back") {
      throw new CutoverFenceError(
        "stale_generation",
        `cannot transition from terminal cutover phase '${this.currentPhase}' to '${phase}'`,
      );
    }
    if (phase === "rolled_back" || phase === "cutover_complete") {
      if (this.unsettledHandlers.size > 0) {
        throw new CutoverFenceError(
          "unresolved_effects",
          `cannot transition to '${phase}' while ${this.unsettledHandlers.size} dispatched drain handler(s) remain unsettled`,
        );
      }
      const unresolved = this.listUnresolvedEffects();
      if (unresolved.length > 0) {
        throw new CutoverFenceError(
          "unresolved_effects",
          `cannot transition to '${phase}' while ${unresolved.length} unresolved side effect(s) remain durably fenced`,
        );
      }
    }
    if (phase === "cutover_complete") {
      if (this.drainAborted) {
        throw new CutoverFenceError(
          "drain_deadline_exceeded",
          "cannot switch to cutover_complete after an aborted drain; reconcile and roll back instead",
        );
      }
      if (!opts?.legacyDb) {
        throw new CutoverFenceError(
          "drain_incomplete",
          "transitionPhase('cutover_complete') requires legacyDb to verify zero residual work/gaps",
        );
      }
      assertSafeToRetireWholesaleTables(opts.legacyDb);
    }

    const res = conn
      .prepare(
        "UPDATE gateway_cutover_generation_fence SET phase = ?, updated_at = ? WHERE singleton = 1 AND generation = ?",
      )
      .run(phase, this.nowMs(), this.currentGeneration);
    if (Number(res.changes ?? 0) !== 1) {
      throw new CutoverFenceError(
        "stale_generation",
        `lost ownership of cutover generation ${this.currentGeneration} during phase transition`,
      );
    }
    this.currentPhase = phase;
    if (phase === "cutover_complete" || phase === "rolled_back") {
      conn.exec("COMMIT");
    } else {
      this.commitAndReholdLock(conn);
    }
  }

  /**
   * Single-flight lane-ordered drain/transfer of `processing_jobs`, `processing_handoffs`, and
   * `projection_after_commit_obligations`.
   *
   * Fail-closed guarantees:
   * - Single-flight: rejects concurrent `drainLegacyWork()` on the same fence (`lock_busy`).
   * - Explicit handler & confirmed disposition required for every pending item; transfers MUST
   *   be backed by a verified `(workKey, receiptId, payloadDigest)` entry in `receiptLedger`.
   * - Every `await` is bounded by remaining `drainDeadlineAt`; timed-out/hung handlers abort
   *   the switch, fence late completions, and retain source rows intact.
   * - Post-await re-verifies open owner lock, phase, generation, and deadline, then deletes
   *   conditionally on frozen identity + digest asserting `changes === 1`.
   */
  async drainLegacyWork(
    legacyDb: DatabaseSync,
    handlers: CutoverDrainHandlers = {},
  ): Promise<CutoverDrainSummary> {
    if (this.drainingInFlight) {
      throw new CutoverFenceError(
        "lock_busy",
        "drainLegacyWork is already in flight on this fence (single-flight enforced)",
      );
    }
    this.assertActiveDrainOwner();
    this.drainingInFlight = true;

    try {
      const hash = createHash("sha256");
      let drainedJobs = 0;
      let drainedHandoffs = 0;
      let drainedObligations = 0;

      const tableExists = (name: string): boolean => {
        const row = legacyDb
          .prepare("SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1")
          .get(name) as { ok?: number } | undefined;
        return row?.ok === 1;
      };

      const jobRows = tableExists("processing_jobs")
        ? (legacyDb
            .prepare(
              "SELECT sequence, invocation_id, lane, record_json, record_digest, byte_count " +
                "FROM processing_jobs ORDER BY lane ASC, sequence ASC",
            )
            .all() as Array<{
            sequence: number;
            invocation_id: string;
            lane: string;
            record_json: string;
            record_digest: string;
            byte_count: number;
          }>)
        : [];

      const handoffRows = tableExists("processing_handoffs")
        ? (legacyDb
            .prepare(
              "SELECT sequence, handoff_id, lane, record_json, record_digest, byte_count " +
                "FROM processing_handoffs ORDER BY lane ASC, sequence ASC",
            )
            .all() as Array<{
            sequence: number;
            handoff_id: string;
            lane: string;
            record_json: string;
            record_digest: string;
            byte_count: number;
          }>)
        : [];

      const obligationRows = tableExists("projection_after_commit_obligations")
        ? (legacyDb
            .prepare(
              "SELECT event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, created_at " +
                "FROM projection_after_commit_obligations " +
                "ORDER BY created_at ASC, seq ASC, event_id ASC",
            )
            .all() as Array<{
            event_id: string;
            daemon_epoch: string;
            seq: number;
            kind: string;
            message_id: string | null;
            event_json: string;
            state: string;
            attempts: number;
            created_at: number;
          }>)
        : [];

      // Fail closed if pending rows exist without a matching explicit handler!
      if (jobRows.length > 0 && !handlers.onJob) {
        throw new CutoverFenceError(
          "drain_incomplete",
          `missing onJob handler for ${jobRows.length} pending processing_jobs`,
        );
      }
      if (handoffRows.length > 0 && !handlers.onHandoff) {
        throw new CutoverFenceError(
          "drain_incomplete",
          `missing onHandoff handler for ${handoffRows.length} pending processing_handoffs`,
        );
      }
      if (obligationRows.length > 0 && !handlers.onObligation) {
        throw new CutoverFenceError(
          "drain_incomplete",
          `missing onObligation handler for ${obligationRows.length} pending projection_after_commit_obligations`,
        );
      }

      const frozenPendingKeys: string[] = [
        ...jobRows.map((r) =>
          buildCutoverWorkKey(this.sourceNode, "processing_job", String(r.invocation_id)),
        ),
        ...handoffRows.map((r) =>
          buildCutoverWorkKey(this.sourceNode, "processing_handoff", String(r.handoff_id)),
        ),
        ...obligationRows.map((r) =>
          buildCutoverWorkKey(this.sourceNode, "after_commit_obligation", String(r.event_id)),
        ),
      ];

      const drainedSet = new Set<string>();
      const transferredSet = new Set<string>();

      const recordDisposition = (key: string, resolved: "drained" | "transferred"): void => {
        if (resolved === "transferred") {
          if (drainedSet.has(key)) {
            throw new CutoverFenceError(
              "drain_incomplete",
              `work key '${key}' in both drained and transferred sets`,
            );
          }
          transferredSet.add(key);
        } else {
          if (transferredSet.has(key)) {
            throw new CutoverFenceError(
              "drain_incomplete",
              `work key '${key}' in both drained and transferred sets`,
            );
          }
          drainedSet.add(key);
        }
      };

      for (const r of jobRows) {
        const invocationId = String(r.invocation_id);
        const job: DrainedProcessingJob = {
          workKey: buildCutoverWorkKey(this.sourceNode, "processing_job", invocationId),
          sequence: Number(r.sequence),
          invocationId,
          lane: String(r.lane),
          recordJson: String(r.record_json),
          recordDigest: String(r.record_digest),
          byteCount: Number(r.byte_count),
        };
        const rawDisp = await this.runHandlerBounded(
          { workKey: job.workKey, lane: job.lane, payloadDigest: job.recordDigest },
          (signal) => handlers.onJob!(job, signal),
        );
        const resolved = verifyConfirmedDisposition(
          job.workKey,
          job.recordDigest,
          rawDisp,
          handlers.receiptLedger,
        );
        this.assertActiveDrainOwner();
        const delRes = legacyDb
          .prepare(
            "DELETE FROM processing_jobs WHERE sequence = ? AND invocation_id = ? AND lane = ? AND record_digest = ?",
          )
          .run(job.sequence, job.invocationId, job.lane, job.recordDigest);
        if (Number(delRes.changes ?? 0) !== 1) {
          throw new CutoverFenceError(
            "digest_conflict",
            `processing_jobs row '${job.invocationId}' mutated or disappeared during drain await`,
          );
        }
        this.clearSettledIntent(job.workKey);
        recordDisposition(job.workKey, resolved);
        hash.update(`job|${job.workKey}|${job.lane}|${job.sequence}|${job.recordDigest}\n`);
        drainedJobs += 1;
      }

      for (const r of handoffRows) {
        const handoffId = String(r.handoff_id);
        const handoff: DrainedProcessingHandoff = {
          workKey: buildCutoverWorkKey(this.sourceNode, "processing_handoff", handoffId),
          sequence: Number(r.sequence),
          handoffId,
          lane: String(r.lane),
          recordJson: String(r.record_json),
          recordDigest: String(r.record_digest),
          byteCount: Number(r.byte_count),
        };
        const rawDisp = await this.runHandlerBounded(
          { workKey: handoff.workKey, lane: handoff.lane, payloadDigest: handoff.recordDigest },
          (signal) => handlers.onHandoff!(handoff, signal),
        );
        const resolved = verifyConfirmedDisposition(
          handoff.workKey,
          handoff.recordDigest,
          rawDisp,
          handlers.receiptLedger,
        );
        this.assertActiveDrainOwner();
        const delRes = legacyDb
          .prepare(
            "DELETE FROM processing_handoffs WHERE sequence = ? AND handoff_id = ? AND lane = ? AND record_digest = ?",
          )
          .run(handoff.sequence, handoff.handoffId, handoff.lane, handoff.recordDigest);
        if (Number(delRes.changes ?? 0) !== 1) {
          throw new CutoverFenceError(
            "digest_conflict",
            `processing_handoffs row '${handoff.handoffId}' mutated or disappeared during drain await`,
          );
        }
        this.clearSettledIntent(handoff.workKey);
        recordDisposition(handoff.workKey, resolved);
        hash.update(
          `handoff|${handoff.workKey}|${handoff.lane}|${handoff.sequence}|${handoff.recordDigest}\n`,
        );
        drainedHandoffs += 1;
      }

      for (const r of obligationRows) {
        const eventId = String(r.event_id);
        const eventJson = String(r.event_json);
        const ob: DrainedAfterCommitObligation = {
          workKey: buildCutoverWorkKey(this.sourceNode, "after_commit_obligation", eventId),
          eventId,
          daemonEpoch: String(r.daemon_epoch),
          seq: Number(r.seq),
          kind: String(r.kind),
          messageId: r.message_id === null ? null : String(r.message_id),
          eventJson,
          payloadDigest: sha256Hex(eventJson),
          state: String(r.state),
          attempts: Number(r.attempts),
          createdAt: Number(r.created_at),
        };
        const rawDisp = await this.runHandlerBounded(
          { workKey: ob.workKey, lane: `obligation:${ob.kind}`, payloadDigest: ob.payloadDigest },
          (signal) => handlers.onObligation!(ob, signal),
        );
        const resolved = verifyConfirmedDisposition(
          ob.workKey,
          ob.payloadDigest,
          rawDisp,
          handlers.receiptLedger,
        );
        this.assertActiveDrainOwner();
        const delRes = legacyDb
          .prepare(
            "DELETE FROM projection_after_commit_obligations WHERE event_id = ? AND daemon_epoch = ? AND seq = ? AND event_json = ?",
          )
          .run(ob.eventId, ob.daemonEpoch, ob.seq, ob.eventJson);
        if (Number(delRes.changes ?? 0) !== 1) {
          throw new CutoverFenceError(
            "digest_conflict",
            `projection_after_commit_obligations row '${ob.eventId}' mutated or disappeared during drain await`,
          );
        }
        this.clearSettledIntent(ob.workKey);
        recordDisposition(ob.workKey, resolved);
        hash.update(
          `obligation|${ob.workKey}|${ob.createdAt}|${ob.seq}|${ob.kind}|${ob.payloadDigest}\n`,
        );
        drainedObligations += 1;
      }

      const remainingJobs = tableExists("processing_jobs")
        ? Number(
            (legacyDb.prepare("SELECT COUNT(*) AS n FROM processing_jobs").get() as { n: number })
              .n,
          )
        : 0;
      const remainingHandoffs = tableExists("processing_handoffs")
        ? Number(
            (
              legacyDb
                .prepare("SELECT COUNT(*) AS n FROM processing_handoffs")
                .get() as { n: number }
            ).n,
          )
        : 0;
      const remainingObligations = tableExists("projection_after_commit_obligations")
        ? Number(
            (
              legacyDb
                .prepare("SELECT COUNT(*) AS n FROM projection_after_commit_obligations")
                .get() as { n: number }
            ).n,
          )
        : 0;

      // 9A2 reconciliation: drainedKeys ∩ transferredKeys == ∅ and union == frozenPendingKeys.
      const reconciled = new Set<string>([...drainedSet, ...transferredSet]);
      const frozenSet = new Set<string>(frozenPendingKeys);
      if (
        reconciled.size !== frozenSet.size ||
        [...frozenSet].some((k) => !reconciled.has(k))
      ) {
        throw new CutoverFenceError(
          "drain_incomplete",
          `pending work reconciliation mismatch: frozen=${frozenSet.size}, reconciled=${reconciled.size}`,
        );
      }

      return {
        generation: this.currentGeneration,
        drainedJobs,
        drainedHandoffs,
        drainedObligations,
        remainingJobs,
        remainingHandoffs,
        remainingObligations,
        frozenPendingKeys,
        drainedKeys: [...drainedSet],
        transferredKeys: [...transferredSet],
        transferDigest: hash.digest("hex"),
      };
    } finally {
      this.drainingInFlight = false;
    }
  }

  /** Release the exclusive `gateway_processing_owner` lock and close the lock connection. */
  release(): void {
    const conn = this.ownerConn;
    this.ownerConn = undefined;
    if (!conn) return;
    try {
      conn.exec("ROLLBACK");
    } catch {
      // No active transaction if already committed via transitionPhase.
    }
    conn.close();
  }

  private requireOpen(): DatabaseSync {
    if (!this.ownerConn) {
      throw new CutoverFenceError("lock_busy", "cutover drain fence has already been released");
    }
    return this.ownerConn;
  }
}
