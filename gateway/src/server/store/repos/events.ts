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
  /** Optional domain check for cross-epoch replays whose prior `projection_events` row was pruned. */
  isAlreadyAppliedStableEvent?: (tx: Transaction) => Promise<boolean>;
}

export async function isRetiredProjectionEpoch(
  db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
  source: string,
  daemonEpoch: string,
): Promise<boolean> {
  const result = await db.execute({
    sql: `SELECT retired_at
          FROM projection_epoch_watermarks
          WHERE source = ? AND daemon_epoch = ?
          LIMIT 1`,
    args: [source, daemonEpoch],
  });
  const retiredAt = result.rows[0]?.retired_at;
  return retiredAt !== null && retiredAt !== undefined;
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
      sql: "SELECT daemon_epoch, through_seq FROM projection_cursors WHERE source = ? LIMIT 1",
      args: [source],
    });
    const cursorRow = cursor.rows[0];
    const previousEpoch = cursorRow?.daemon_epoch;
    const previousSeq =
      cursorRow?.through_seq !== undefined && cursorRow?.through_seq !== null
        ? Number(cursorRow.through_seq)
        : null;
    const epochChanged = previousEpoch !== undefined
      && previousEpoch !== null
      && String(previousEpoch) !== event.daemonEpoch;

    if (await isRetiredProjectionEpoch(tx, source, event.daemonEpoch)) {
      const retiredContext: ProjectionApplyContext = {
        epochChanged: false,
        replayedFromPriorEpoch: true,
        retiredEpoch: true,
      };
      options?.onContext?.(retiredContext);
      await tx.rollback();
      return "duplicate";
    }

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
      const context: ProjectionApplyContext = {
        epochChanged,
        replayedFromPriorEpoch,
        retiredEpoch: false,
      };
      if (epochChanged || replayedFromPriorEpoch) {
        await project?.(tx, context);
      }
      await advanceProjectionCursor(tx, source, event);
      options?.onContext?.(context);
      options?.onBeforeCommit?.({ ...context, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }

    // Same-epoch pruned watermark fence: rows <= cursor.through_seq were already
    // committed in this epoch and later pruned.
    if (
      previousEpoch !== undefined
      && previousEpoch !== null
      && String(previousEpoch) === event.daemonEpoch
      && previousSeq !== null
      && event.seq <= previousSeq
    ) {
      const context: ProjectionApplyContext = {
        epochChanged: false,
        replayedFromPriorEpoch: false,
        retiredEpoch: false,
      };
      options?.onContext?.(context);
      options?.onBeforeCommit?.({ ...context, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }

    // Cross-epoch pruned stable-ID replay: the prior-epoch receipt row was pruned,
    // but the immutable domain fact (e.g. bus_messages / notifications / delivery_outcomes)
    // is already durably present.
    if (
      options?.isAlreadyAppliedStableEvent
      && (await options.isAlreadyAppliedStableEvent(tx))
    ) {
      await insertProjectionEvent(tx, event);
      const context: ProjectionApplyContext = {
        epochChanged,
        replayedFromPriorEpoch: true,
        retiredEpoch: false,
        alreadyAppliedStable: true,
      };
      if (epochChanged) {
        await project?.(tx, context);
      }
      await advanceProjectionCursor(tx, source, event);
      options?.onContext?.(context);
      options?.onBeforeCommit?.({ ...context, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }

    await insertProjectionEvent(tx, event);
    const context: ProjectionApplyContext = {
      epochChanged,
      replayedFromPriorEpoch: false,
      retiredEpoch: false,
    };
    await project?.(tx, context);
    await advanceProjectionCursor(tx, source, event);
    options?.onContext?.(context);
    options?.onBeforeNewCommit?.();
    options?.onBeforeCommit?.({ ...context, outcome: "applied" });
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
  updatedAt: number = event.occurredAt,
): Promise<void> {
  const existing = await tx.execute({
    sql: "SELECT daemon_epoch, through_seq FROM projection_cursors WHERE source = ? LIMIT 1",
    args: [source],
  });
  const previous = existing.rows[0];
  if (previous && String(previous.daemon_epoch) !== event.daemonEpoch) {
    await tx.execute({
      sql: `INSERT INTO projection_epoch_watermarks
            (source, daemon_epoch, max_seq, retired_at, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(source, daemon_epoch) DO UPDATE SET
              max_seq = MAX(projection_epoch_watermarks.max_seq, excluded.max_seq),
              retired_at = COALESCE(projection_epoch_watermarks.retired_at, excluded.retired_at),
              updated_at = excluded.updated_at`,
      args: [
        source,
        String(previous.daemon_epoch),
        Number(previous.through_seq),
        updatedAt,
        updatedAt,
      ],
    });
  }
  await tx.execute({
    sql: `INSERT INTO projection_epoch_watermarks
          (source, daemon_epoch, max_seq, retired_at, updated_at)
          VALUES (?, ?, ?, NULL, ?)
          ON CONFLICT(source, daemon_epoch) DO UPDATE SET
            max_seq = MAX(projection_epoch_watermarks.max_seq, excluded.max_seq),
            updated_at = excluded.updated_at`,
    args: [source, event.daemonEpoch, event.seq, updatedAt],
  });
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
    args: [source, event.daemonEpoch, event.seq, updatedAt],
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
 * Read the trigger-maintained `projection_events` row count via an O(1) primary-key
 * lookup on `projection_events_stats`. Falls back to `COUNT(*)` only when the stats row
 * or table is absent (e.g., an unmigrated custom test mock).
 */
export async function getProjectionEventsRowCount(
  db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
): Promise<number> {
  try {
    const statsResult = await db.execute(
      "SELECT row_count FROM projection_events_stats WHERE id = 1 LIMIT 1",
    );
    const rawCount = statsResult.rows[0]?.row_count;
    if (rawCount !== undefined && rawCount !== null) {
      const count = Number(rawCount);
      if (Number.isFinite(count) && count >= 0) {
        return count;
      }
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (!/no such table:\s*projection_events_stats/i.test(message)) {
      throw error;
    }
  }
  const fallbackResult = await db.execute(
    "SELECT COUNT(*) AS cnt FROM projection_events",
  );
  const rawFallback = fallbackResult.rows[0]?.cnt;
  const fallback = rawFallback === undefined || rawFallback === null ? 0 : Number(rawFallback);
  return Number.isFinite(fallback) && fallback >= 0 ? fallback : 0;
}

/**
 * Read lightweight `projection_events` metrics in bounded time:
 * - `MIN(occurred_at)` via `idx_projection_events_occurred_at` (O(log N))
 * - `exceedsMaxRows` via O(1) `projection_events_stats` primary-key lookup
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
    const rowCount = await getProjectionEventsRowCount(db);
    exceedsMaxRows = rowCount > boundedMaxRows;
  }

  return {
    oldestOccurredAt:
      oldestOccurredAt !== null && Number.isFinite(oldestOccurredAt)
        ? oldestOccurredAt
        : null,
    exceedsMaxRows,
  };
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

const SQLITE_IN_CHUNK_SIZE = 500;

const ELIGIBLE_PROJECTION_EVENT_GUARD = `
  (pc.daemon_epoch IS NULL OR pe.daemon_epoch != pc.daemon_epoch OR pe.seq < pc.through_seq)
  AND NOT EXISTS (
    SELECT 1 FROM projection_after_commit_obligations AS o
    WHERE o.event_id = pe.event_id
  )
`;

async function deleteEligibleCandidateRowids(
  tx: Transaction,
  rowids: readonly number[],
  limit?: number,
): Promise<number> {
  if (rowids.length === 0) return 0;
  if (limit !== undefined && limit <= 0) return 0;
  let deleted = 0;
  for (let i = 0; i < rowids.length; i += SQLITE_IN_CHUNK_SIZE) {
    const remainingLimit = limit === undefined ? undefined : limit - deleted;
    if (remainingLimit !== undefined && remainingLimit <= 0) break;
    const chunk = rowids.slice(i, i + SQLITE_IN_CHUNK_SIZE);
    const placeholders = chunk.map(() => "?").join(", ");
    const res = await tx.execute(
      remainingLimit !== undefined
        ? {
            sql: `DELETE FROM projection_events
                  WHERE rowid IN (
                    SELECT pe.rowid
                    FROM projection_events AS pe
                    LEFT JOIN projection_cursors AS pc ON pc.source = 'daemon'
                    WHERE pe.rowid IN (${placeholders})
                      AND ${ELIGIBLE_PROJECTION_EVENT_GUARD}
                    ORDER BY pe.occurred_at ASC, pe.rowid ASC
                    LIMIT ?
                  )`,
            args: [...chunk, remainingLimit],
          }
        : {
            sql: `DELETE FROM projection_events
                  WHERE rowid IN (
                    SELECT pe.rowid
                    FROM projection_events AS pe
                    LEFT JOIN projection_cursors AS pc ON pc.source = 'daemon'
                    WHERE pe.rowid IN (${placeholders})
                      AND ${ELIGIBLE_PROJECTION_EVENT_GUARD}
                  )`,
            args: chunk,
          },
    );
    deleted += res.rowsAffected;
  }
  return deleted;
}

/**
 * Scan at most `batchSize` indexed candidate rows in oldest-first order, deleting
 * eligible rows while preserving the active `daemon` cursor head and any unsettled
 * post-commit obligations. Keyset cursors bound SQL work even across long protected prefixes.
 */
export async function pruneProjectionEventsBatch(
  db: Client,
  options: PruneProjectionEventsBatchOptions,
): Promise<PruneProjectionEventsBatchResult> {
  const batchSize = Math.max(1, Math.floor(options.batchSize));
  const maxRows = Math.max(0, Math.floor(options.maxRows));
  const forceExcessCount = Math.max(0, Math.floor(options.forceExcessCount ?? 0));
  const ageCursor = options.ageCursor ?? null;
  const excessCursor = options.excessCursor ?? null;

  const tx = await db.transaction("write");
  try {
    let ageCandidatesLength = 0;
    let ageDeleted = 0;
    let ageHasMore = false;
    let nextAgeCursor: PruneScanCursor | null = null;

    // Once the excess phase has started (excessCursor != null), finish walking excess
    // before restarting an age scan from the beginning on a subsequent pass.
    if (excessCursor === null) {
      const ageCandidateRes = await tx.execute(
        ageCursor
          ? {
              sql: `SELECT rowid, occurred_at
                    FROM projection_events
                    WHERE occurred_at < ?
                      AND occurred_at >= ?
                      AND (occurred_at > ? OR rowid > ?)
                    ORDER BY occurred_at ASC, rowid ASC
                    LIMIT ?`,
              args: [
                options.cutoffMs,
                ageCursor.occurredAt,
                ageCursor.occurredAt,
                ageCursor.rowid,
                batchSize,
              ],
            }
          : {
              sql: `SELECT rowid, occurred_at
                    FROM projection_events
                    WHERE occurred_at < ?
                    ORDER BY occurred_at ASC, rowid ASC
                    LIMIT ?`,
              args: [options.cutoffMs, batchSize],
            },
      );
      const ageCandidates = ageCandidateRes.rows;
      ageCandidatesLength = ageCandidates.length;
      if (ageCandidates.length > 0) {
        const ageRowids = ageCandidates.map((row) => Number(row.rowid));
        ageDeleted = await deleteEligibleCandidateRowids(tx, ageRowids);
        if (ageCandidates.length === batchSize) {
          const last = ageCandidates[ageCandidates.length - 1]!;
          nextAgeCursor = {
            occurredAt: Number(last.occurred_at),
            rowid: Number(last.rowid),
          };
          ageHasMore = true;
        }
      }
    }

    const remainingScanBudget = batchSize - ageCandidatesLength;
    let excessScanned = 0;
    let excessDeleted = 0;
    let excessHasMore = false;
    let nextExcessCursor: PruneScanCursor | null = null;

    if (remainingScanBudget > 0) {
      const rowCountBeforeExcess = await getProjectionEventsRowCount(tx);
      const rowExcess = Math.max(0, rowCountBeforeExcess - maxRows);
      const targetExcess = Math.min(
        remainingScanBudget,
        Math.max(rowExcess, forceExcessCount),
      );
      if (targetExcess > 0) {
        const excessCandidateRes = await tx.execute(
          excessCursor
            ? {
                sql: `SELECT rowid, occurred_at
                      FROM projection_events
                      WHERE occurred_at >= ?
                        AND (occurred_at > ? OR rowid > ?)
                      ORDER BY occurred_at ASC, rowid ASC
                      LIMIT ?`,
                args: [
                  excessCursor.occurredAt,
                  excessCursor.occurredAt,
                  excessCursor.rowid,
                  remainingScanBudget,
                ],
              }
            : {
                sql: `SELECT rowid, occurred_at
                      FROM projection_events
                      ORDER BY occurred_at ASC, rowid ASC
                      LIMIT ?`,
                args: [remainingScanBudget],
              },
        );
        const excessCandidates = excessCandidateRes.rows;
        excessScanned = excessCandidates.length;
        if (excessCandidates.length > 0) {
          const excessRowids = excessCandidates.map((row) => Number(row.rowid));
          excessDeleted = await deleteEligibleCandidateRowids(
            tx,
            excessRowids,
            targetExcess,
          );
          if (excessCandidates.length === remainingScanBudget) {
            const remainingRowExcess = Math.max(
              0,
              rowCountBeforeExcess - excessDeleted - maxRows,
            );
            if (forceExcessCount > excessDeleted || remainingRowExcess > 0) {
              excessHasMore = true;
            }
            if (excessHasMore) {
              const last = excessCandidates[excessCandidates.length - 1]!;
              nextExcessCursor = {
                occurredAt: Number(last.occurred_at),
                rowid: Number(last.rowid),
              };
            }
          }
        }
      }
    }

    const deleted = ageDeleted + excessDeleted;
    const scanned = ageCandidatesLength + excessScanned;
    const hasMore = ageHasMore || excessHasMore;

    await tx.commit();
    return {
      deleted,
      scanned,
      hasMore,
      nextAgeCursor,
      nextExcessCursor,
    };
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
