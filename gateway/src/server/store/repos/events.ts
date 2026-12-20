import type { Client, Transaction } from "@libsql/client";

export interface GatewayProjectionRecord {
  eventId: string;
  daemonEpoch: string;
  seq: number;
  kind: string;
  occurredAt: number;
  payload: unknown;
}

export interface GatewayProjectionCursor {
  daemonEpoch: string;
  throughSeq: number;
}

export interface GatewayProjectionGap {
  daemonEpoch: string;
  afterSeq?: number;
  throughSeq?: number;
  reason: string;
  recordedAt: number;
}

export interface ProjectionApplyContext {
  /** This is the first settled event observed from a different daemon boot. */
  epochChanged: boolean;
  /** This stable event was already recorded under an earlier daemon boot. */
  replayedFromPriorEpoch: boolean;
  /** This event belongs to an already-retired prior daemon epoch and was ignored. */
  retiredEpoch?: boolean;
  /** A cross-epoch stable event whose prior receipt was pruned was already materialized. */
  alreadyAppliedStable?: boolean;
}

/** Apply an immutable source event, its projection, and cursor in one transaction. */
export interface ApplyProjectionEventOptions {
  /** Invoked on the new-insert branch immediately before `tx.commit()` (never on duplicate replays). */
  onBeforeNewCommit?: () => void;
  /** Invoked with the resolved epoch/replay context before `tx.commit()`. */
  onContext?: (context: ProjectionApplyContext) => void;
  /** Invoked immediately before `tx.commit()` with the resolved context and outcome. */
  onBeforeCommit?: (context: ProjectionApplyContext & { outcome: "applied" | "duplicate" }) => void;
  /** Optional domain check for cross-epoch replays whose prior receipt was pruned. */
  isAlreadyAppliedStableEvent?: (tx: Transaction) => Promise<boolean>;
}

function retiredEpochConsumerId(source: string, daemonEpoch: string): string {
  return `${source}:retired:${daemonEpoch}`;
}

export async function isRetiredProjectionEpoch(
  db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
  source: string,
  daemonEpoch: string,
): Promise<boolean> {
  const res = await db.execute({
    sql: "SELECT 1 FROM gateway_projection_cursors WHERE consumer_id = ? LIMIT 1",
    args: [retiredEpochConsumerId(source, daemonEpoch)],
  });
  return res.rows.length > 0;
}

export async function getProjectionCursor(
  db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
  source = "daemon",
): Promise<GatewayProjectionCursor | undefined> {
  const result = await db.execute({
    sql: "SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = ? LIMIT 1",
    args: [source],
  });
  const row = result.rows[0];
  if (!row) return undefined;
  return {
    daemonEpoch: String(row.daemon_epoch),
    throughSeq: Number(row.last_seq),
  };
}

export async function advanceProjectionCursor(
  tx: Pick<Client, "execute"> | Pick<Transaction, "execute">,
  source: string,
  daemonEpoch: string,
  throughSeq: number,
  updatedAt = Date.now(),
): Promise<void> {
  const existing = await getProjectionCursor(tx, source);
  if (existing && existing.daemonEpoch !== daemonEpoch) {
    await tx.execute({
      sql: `INSERT INTO gateway_projection_cursors (consumer_id, daemon_epoch, last_seq, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(consumer_id) DO UPDATE SET
              last_seq = CASE WHEN excluded.last_seq > gateway_projection_cursors.last_seq THEN excluded.last_seq ELSE gateway_projection_cursors.last_seq END,
              updated_at = excluded.updated_at`,
      args: [retiredEpochConsumerId(source, existing.daemonEpoch), existing.daemonEpoch, existing.throughSeq, updatedAt],
    });
  }
  await tx.execute({
    sql: `INSERT INTO gateway_projection_cursors (consumer_id, daemon_epoch, last_seq, updated_at)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(consumer_id) DO UPDATE SET
            daemon_epoch = excluded.daemon_epoch,
            last_seq = CASE
              WHEN gateway_projection_cursors.daemon_epoch = excluded.daemon_epoch
                AND gateway_projection_cursors.last_seq > excluded.last_seq
              THEN gateway_projection_cursors.last_seq
              ELSE excluded.last_seq
            END,
            updated_at = excluded.updated_at`,
    args: [source, daemonEpoch, throughSeq, updatedAt],
  });
}

export async function insertProjectionEvent(
  _tx: Transaction,
  _event: GatewayProjectionRecord,
): Promise<void> {
  // T-1868: wholesale `projection_events` ledger retired; durable projection cursor lives in
  // `gateway_projection_cursors`.
}

export async function applyProjectionEvent(
  db: Client,
  source: string,
  event: GatewayProjectionRecord,
  project: (tx: Transaction, context: ProjectionApplyContext) => Promise<void>,
  options?: ApplyProjectionEventOptions,
): Promise<"applied" | "duplicate"> {
  const tx = await db.transaction("write");
  try {
    if (await isRetiredProjectionEpoch(tx, source, event.daemonEpoch)) {
      const ctx: ProjectionApplyContext = {
        epochChanged: false,
        replayedFromPriorEpoch: false,
        retiredEpoch: true,
      };
      options?.onContext?.(ctx);
      options?.onBeforeCommit?.({ ...ctx, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }
    const existing = await getProjectionCursor(tx, source);
    const epochChanged = Boolean(existing && existing.daemonEpoch !== event.daemonEpoch);
    if (existing && existing.daemonEpoch === event.daemonEpoch && event.seq <= existing.throughSeq) {
      const ctx: ProjectionApplyContext = { epochChanged: false, replayedFromPriorEpoch: false };
      options?.onContext?.(ctx);
      options?.onBeforeCommit?.({ ...ctx, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }
    const alreadyAppliedStable = epochChanged
      ? Boolean(await options?.isAlreadyAppliedStableEvent?.(tx))
      : false;
    const ctx: ProjectionApplyContext = {
      epochChanged,
      replayedFromPriorEpoch: alreadyAppliedStable,
      alreadyAppliedStable,
    };
    options?.onContext?.(ctx);
    if (!alreadyAppliedStable) {
      await project(tx, ctx);
    }
    await advanceProjectionCursor(tx, source, event.daemonEpoch, event.seq, event.occurredAt);
    options?.onBeforeNewCommit?.();
    options?.onBeforeCommit?.({ ...ctx, outcome: "applied" });
    await tx.commit();
    return "applied";
  } catch (error) {
    try { await tx.rollback(); } catch { /* preserve primary error */ }
    throw error;
  }
}

export interface ProjectionEventsMetrics {
  oldestOccurredAt: number | null;
  exceedsMaxRows: boolean;
}

export async function getProjectionEventsRowCount(
  _db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
): Promise<number> {
  return 0;
}

export async function getProjectionEventsMetrics(
  _db: Pick<Client, "execute">,
  _maxRows?: number,
): Promise<ProjectionEventsMetrics> {
  return { oldestOccurredAt: null, exceedsMaxRows: false };
}

export interface PruneScanCursor {
  occurredAt: number;
  rowid: number;
}

export interface PruneProjectionEventsBatchOptions {
  cutoffMs: number;
  maxRows: number;
  batchSize: number;
  forceExcessCount?: number;
  ageCursor?: PruneScanCursor | null;
  excessCursor?: PruneScanCursor | null;
}

export interface PruneProjectionEventsBatchResult {
  deleted: number;
  scanned: number;
  hasMore: boolean;
  nextAgeCursor: PruneScanCursor | null;
  nextExcessCursor: PruneScanCursor | null;
}

export async function pruneProjectionEventsBatch(
  _db: Client,
  _options: PruneProjectionEventsBatchOptions,
): Promise<PruneProjectionEventsBatchResult> {
  return {
    deleted: 0,
    scanned: 0,
    hasMore: false,
    nextAgeCursor: null,
    nextExcessCursor: null,
  };
}

export async function recordProjectionGap(
  _db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
  _gap: GatewayProjectionGap,
): Promise<void> {
  // T-1868: `projection_gaps` wholesale table retired; gaps are tracked in memory / logs.
}
