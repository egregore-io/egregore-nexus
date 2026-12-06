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
}

/** Apply an immutable source event, its projection, and cursor in one transaction. */
export interface ApplyProjectionEventOptions {
  /** Invoked on the new-insert branch immediately before `tx.commit()` (never on duplicate replays). */
  onBeforeNewCommit?: () => void;
  /** Invoked with the resolved epoch/replay context before `tx.commit()`. */
  onContext?: (context: ProjectionApplyContext) => void;
}

export async function applyProjectionEvent(
  db: Client,
  source: string,
  event: GatewayProjectionRecord,
  project?: (tx: Transaction, context: ProjectionApplyContext) => Promise<void>,
  options?: ApplyProjectionEventOptions,
): Promise<"applied" | "duplicate"> {
  const tx = await db.transaction("write");
  try {
    const cursor = await tx.execute({
      sql: "SELECT daemon_epoch FROM projection_cursors WHERE source = ? LIMIT 1",
      args: [source],
    });
    const previousEpoch = cursor.rows[0]?.daemon_epoch;
    const epochChanged = previousEpoch !== undefined
      && previousEpoch !== null
      && String(previousEpoch) !== event.daemonEpoch;
    const duplicate = await tx.execute({
      sql: `SELECT event_id, daemon_epoch, seq FROM projection_events
            WHERE event_id = ? OR (daemon_epoch = ? AND seq = ?)
            ORDER BY CASE WHEN event_id = ? THEN 0 ELSE 1 END LIMIT 1`,
      args: [event.eventId, event.daemonEpoch, event.seq, event.eventId],
    });
    if (duplicate.rows.length > 0) {
      const row = duplicate.rows[0]!;
      if (String(row.event_id) !== event.eventId) {
        throw new Error(
          `projection sequence collision at ${event.daemonEpoch}:${event.seq}`,
        );
      }
      const replayedFromPriorEpoch = String(row.daemon_epoch) !== event.daemonEpoch;
      if (epochChanged || replayedFromPriorEpoch) {
        await project?.(tx, { epochChanged, replayedFromPriorEpoch });
      }
      await advanceProjectionCursor(tx, source, event);
      options?.onContext?.({ epochChanged, replayedFromPriorEpoch });
      await tx.commit();
      return "duplicate";
    }

    await insertProjectionEvent(tx, event);
    await project?.(tx, { epochChanged, replayedFromPriorEpoch: false });
    await advanceProjectionCursor(tx, source, event);
    options?.onContext?.({ epochChanged, replayedFromPriorEpoch: false });
    options?.onBeforeNewCommit?.();
    await tx.commit();
    return "applied";
  } catch (error) {
    try {
      await tx.rollback();
    } catch {
      // Preserve the projection error; rollback may report an already-closed transaction.
    }
    throw error;
  }
}

export async function insertProjectionEvent(tx: Transaction, event: GatewayProjectionRecord): Promise<void> {
  await tx.execute({
    sql: `INSERT INTO projection_events
          (event_id, daemon_epoch, seq, kind, occurred_at, payload_json)
          VALUES (?, ?, ?, ?, ?, ?)`,
    args: [
      event.eventId,
      event.daemonEpoch,
      event.seq,
      event.kind,
      event.occurredAt,
      JSON.stringify(event.payload),
    ],
  });
}

export async function advanceProjectionCursor(
  tx: Transaction,
  source: string,
  event: GatewayProjectionRecord,
): Promise<void> {
  await tx.execute({
    sql: `INSERT INTO projection_cursors
          (source, daemon_epoch, through_seq, updated_at)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(source) DO UPDATE SET
            daemon_epoch = excluded.daemon_epoch,
            through_seq = CASE
              WHEN projection_cursors.daemon_epoch = excluded.daemon_epoch
                THEN MAX(projection_cursors.through_seq, excluded.through_seq)
              ELSE excluded.through_seq
            END,
            updated_at = excluded.updated_at`,
    args: [source, event.daemonEpoch, event.seq, event.occurredAt],
  });
}

export async function getProjectionCursor(
  db: Pick<Client, "execute">,
  source: string,
): Promise<GatewayProjectionCursor | null> {
  const result = await db.execute({
    sql: `SELECT daemon_epoch, through_seq
          FROM projection_cursors WHERE source = ? LIMIT 1`,
    args: [source],
  });
  const row = result.rows[0];
  if (!row) return null;
  return {
    daemonEpoch: String(row.daemon_epoch),
    throughSeq: Number(row.through_seq),
  };
}

export interface ProjectionEventsMetrics {
  oldestOccurredAt: number | null;
  exceedsMaxRows: boolean;
}

/**
 * Read lightweight `projection_events` metrics in bounded time:
 * - `MIN(occurred_at)` via `idx_projection_events_occurred_at` (O(log N))
 * - `LIMIT 1 OFFSET maxRows` (O(maxRows) bounded, never scanning an 8 GB table)
 */
export async function getProjectionEventsMetrics(
  db: Pick<Client, "execute">,
  maxRows?: number,
): Promise<ProjectionEventsMetrics> {
  const oldestResult = await db.execute(
    "SELECT MIN(occurred_at) AS oldest_occurred_at FROM projection_events",
  );
  const rawOldest = oldestResult.rows[0]?.oldest_occurred_at;
  const oldestOccurredAt =
    rawOldest === null || rawOldest === undefined ? null : Number(rawOldest);

  let exceedsMaxRows = false;
  if (maxRows !== undefined) {
    const boundedMaxRows = Math.max(0, Math.floor(maxRows));
    const excessResult = await db.execute({
      sql: "SELECT 1 FROM projection_events LIMIT 1 OFFSET ?",
      args: [boundedMaxRows],
    });
    exceedsMaxRows = excessResult.rows.length > 0;
  }

  return {
    oldestOccurredAt:
      oldestOccurredAt !== null && Number.isFinite(oldestOccurredAt)
        ? oldestOccurredAt
        : null,
    exceedsMaxRows,
  };
}

export interface PruneProjectionEventsBatchOptions {
  cutoffMs: number;
  maxRows: number;
  batchSize: number;
  forceExcessCount?: number;
}

export interface PruneProjectionEventsBatchResult {
  deleted: number;
  hasMore: boolean;
}

const ELIGIBLE_PROJECTION_EVENT_GUARD = `
  (pc.daemon_epoch IS NULL OR pe.daemon_epoch != pc.daemon_epoch OR pe.seq < pc.through_seq)
  AND NOT EXISTS (
    SELECT 1 FROM projection_after_commit_obligations AS o
    WHERE o.event_id = pe.event_id
  )
`;

/**
 * Delete at most `batchSize` eligible `projection_events` rows in oldest-first order,
 * preserving the active `daemon` cursor head and any unsettled post-commit obligations.
 */
export async function pruneProjectionEventsBatch(
  db: Client,
  options: PruneProjectionEventsBatchOptions,
): Promise<PruneProjectionEventsBatchResult> {
  const batchSize = Math.max(1, Math.floor(options.batchSize));
  const maxRows = Math.max(0, Math.floor(options.maxRows));
  const forceExcessCount = Math.max(0, Math.floor(options.forceExcessCount ?? 0));

  const tx = await db.transaction("write");
  try {
    const ageDelete = await tx.execute({
      sql: `DELETE FROM projection_events
            WHERE rowid IN (
              SELECT pe.rowid
              FROM projection_events AS pe
              LEFT JOIN projection_cursors AS pc ON pc.source = 'daemon'
              WHERE pe.occurred_at < ?
                AND ${ELIGIBLE_PROJECTION_EVENT_GUARD}
              ORDER BY pe.occurred_at ASC, pe.rowid ASC
              LIMIT ?
            )`,
      args: [options.cutoffMs, batchSize],
    });
    const ageDeleted = ageDelete.rowsAffected;

    const remainingBudget = batchSize - ageDeleted;
    let excessDeleted = 0;
    if (remainingBudget > 0) {
      const excessProbe = await tx.execute({
        sql: "SELECT 1 FROM projection_events LIMIT ? OFFSET ?",
        args: [remainingBudget, maxRows],
      });
      const rowExcess = excessProbe.rows.length;
      const targetExcess = Math.min(
        remainingBudget,
        Math.max(rowExcess, forceExcessCount),
      );
      if (targetExcess > 0) {
        const excessDelete = await tx.execute({
          sql: `DELETE FROM projection_events
                WHERE rowid IN (
                  SELECT pe.rowid
                  FROM projection_events AS pe
                  LEFT JOIN projection_cursors AS pc ON pc.source = 'daemon'
                  WHERE ${ELIGIBLE_PROJECTION_EVENT_GUARD}
                  ORDER BY pe.occurred_at ASC, pe.rowid ASC
                  LIMIT ?
                )`,
          args: [targetExcess],
        });
        excessDeleted = excessDelete.rowsAffected;
      }
    }

    const deleted = ageDeleted + excessDeleted;
    let hasMore = false;
    if (deleted > 0 && deleted >= batchSize) {
      const moreAge = await tx.execute({
        sql: `SELECT 1
              FROM projection_events AS pe
              LEFT JOIN projection_cursors AS pc ON pc.source = 'daemon'
              WHERE pe.occurred_at < ?
                AND ${ELIGIBLE_PROJECTION_EVENT_GUARD}
              LIMIT 1`,
        args: [options.cutoffMs],
      });
      if (moreAge.rows.length > 0) {
        hasMore = true;
      } else {
        const stillExceedsMaxRows =
          (
            await tx.execute({
              sql: "SELECT 1 FROM projection_events LIMIT 1 OFFSET ?",
              args: [maxRows],
            })
          ).rows.length > 0;
        if (stillExceedsMaxRows || forceExcessCount > excessDeleted) {
          const moreEligible = await tx.execute(
            `SELECT 1
             FROM projection_events AS pe
             LEFT JOIN projection_cursors AS pc ON pc.source = 'daemon'
             WHERE ${ELIGIBLE_PROJECTION_EVENT_GUARD}
             LIMIT 1`,
          );
          hasMore = moreEligible.rows.length > 0;
        }
      }
    }

    await tx.commit();
    return { deleted, hasMore };
  } catch (error) {
    try {
      await tx.rollback();
    } catch {
      // Preserve the primary prune error.
    }
    throw error;
  }
}

/** Record an explicit observability gap without pretending it was projected. */
export async function recordProjectionGap(
  db: Client,
  gap: GatewayProjectionGap,
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO projection_gaps
          (daemon_epoch, after_seq, through_seq, reason, recorded_at)
          VALUES (?, ?, ?, ?, ?)`,
    args: [
      gap.daemonEpoch,
      gap.afterSeq ?? null,
      gap.throughSeq ?? null,
      gap.reason,
      gap.recordedAt,
    ],
  });
}
