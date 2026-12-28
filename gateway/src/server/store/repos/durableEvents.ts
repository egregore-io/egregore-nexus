import type { Client, Transaction } from "@libsql/client";

export const DURABLE_EVENT_TOPICS = [
  "evt.message.accepted",
  "evt.delivery.settled",
  "evt.notification.emitted",
  "evt.identity.lifecycle",
  "evt.thread.membership",
  "evt.grant.audit",
] as const;

export type DurableEventTopic = (typeof DURABLE_EVENT_TOPICS)[number];

const DURABLE_TOPIC_SET = new Set<string>(DURABLE_EVENT_TOPICS);

export function isDurableEventTopic(topic: unknown): topic is DurableEventTopic {
  return typeof topic === "string" && DURABLE_TOPIC_SET.has(topic);
}

export function durableTopicForKind(kind: string): DurableEventTopic | undefined {
  switch (kind) {
    case "message.accepted":
    case "evt.message.accepted":
      return "evt.message.accepted";
    case "delivery.settled":
    case "evt.delivery.settled":
      return "evt.delivery.settled";
    case "notification.emitted":
    case "evt.notification.emitted":
      return "evt.notification.emitted";
    case "identity.removed":
    case "identity.metadata.updated":
    case "identity.lifecycle":
    case "evt.identity.lifecycle":
      return "evt.identity.lifecycle";
    case "thread.declared":
    case "thread.membership.changed":
    case "topic.declared":
    case "topic.subscription.changed":
    case "thread.membership":
    case "evt.thread.membership":
      return "evt.thread.membership";
    case "grant.audit":
    case "evt.grant.audit":
      return "evt.grant.audit";
    default:
      return undefined;
  }
}

export interface DurableQueueMeta {
  durableEpoch: string;
  durableFloorSeq: number;
}

export interface DurableEventsStats {
  rowCount: number;
  payloadBytes: number;
  oldestOccurredAt: number | null;
  currentSeq: number;
}

export interface DurableEventInsertInput {
  eventId: string;
  daemonEpoch: string;
  seq: number;
  kind: string;
  topic?: DurableEventTopic;
  occurredAt: number;
  payload: unknown;
}

export interface DurableEventRow {
  seq: number;
  eventId: string;
  daemonEpoch: string;
  daemonSeq: number;
  topic: DurableEventTopic;
  kind: string;
  occurredAt: number;
  payload: unknown;
  payloadBytes: number;
}

export interface DurableReadResult {
  durableEpoch: string;
  durableFloorSeq: number;
  currentSeq: number;
  gap?: "epoch_changed" | "ahead_of_head" | "pruned";
  firstRetainedSeq?: number;
  hasMore: boolean;
  lastReturnedSeq: number;
  events: DurableEventRow[];
}

export interface PruneDurableEventsBatchOptions {
  cutoffMs: number;
  maxRows: number;
  maxBytes: number;
  batchSize: number;
  now?: number;
}

export interface PruneDurableEventsBatchResult {
  deleted: number;
  hasMore: boolean;
  durableFloorSeq: number;
  remainingRows: number;
  remainingPayloadBytes: number;
}

export async function getDurableQueueMeta(
  db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
): Promise<DurableQueueMeta> {
  const res = await db.execute(
    "SELECT durable_epoch, durable_floor_seq FROM gateway_durable_queue_meta WHERE id = 1 LIMIT 1",
  );
  const row = res.rows[0];
  if (!row) {
    const now = Date.now();
    const fallbackEpoch = `gw_${now}`;
    await db.execute({
      sql: `INSERT INTO gateway_durable_queue_meta (id, durable_epoch, durable_floor_seq, updated_at)
            VALUES (1, ?, 0, ?)
            ON CONFLICT(id) DO NOTHING`,
      args: [fallbackEpoch, now],
    });
    const reread = await db.execute(
      "SELECT durable_epoch, durable_floor_seq FROM gateway_durable_queue_meta WHERE id = 1 LIMIT 1",
    );
    const created = reread.rows[0];
    return {
      durableEpoch: String(created?.durable_epoch ?? fallbackEpoch),
      durableFloorSeq: Math.max(0, Number(created?.durable_floor_seq ?? 0)),
    };
  }
  return {
    durableEpoch: String(row.durable_epoch),
    durableFloorSeq: Math.max(0, Number(row.durable_floor_seq ?? 0)),
  };
}

export async function getDurableEventsStats(
  db: Pick<Client, "execute"> | Pick<Transaction, "execute">,
): Promise<DurableEventsStats> {
  const [meta, aggRes] = await Promise.all([
    getDurableQueueMeta(db),
    db.execute(
      `SELECT COUNT(*) AS row_count,
              COALESCE(SUM(payload_bytes), 0) AS payload_bytes,
              MIN(occurred_at) AS oldest_occurred_at,
              COALESCE(MAX(seq), 0) AS max_seq
       FROM gateway_durable_events`,
    ),
  ]);
  const aggRow = aggRes.rows[0];
  const rawOldest = aggRow?.oldest_occurred_at;
  const oldestOccurredAt =
    rawOldest === null || rawOldest === undefined ? null : Number(rawOldest);
  const maxSeq = Math.max(0, Number(aggRow?.max_seq ?? 0));
  return {
    rowCount: Math.max(0, Number(aggRow?.row_count ?? 0)),
    payloadBytes: Math.max(0, Number(aggRow?.payload_bytes ?? 0)),
    oldestOccurredAt:
      oldestOccurredAt !== null && Number.isFinite(oldestOccurredAt) ? oldestOccurredAt : null,
    currentSeq: Math.max(maxSeq, meta.durableFloorSeq),
  };
}

export async function insertDurableEvent(
  tx: Pick<Transaction, "execute">,
  event: DurableEventInsertInput,
): Promise<{
  inserted: boolean;
  seq: number;
  topic: DurableEventTopic;
  payloadBytes: number;
}> {
  const topic = event.topic ?? durableTopicForKind(event.kind);
  if (!topic) {
    throw new Error(`event kind ${event.kind} is not a Class B durable event`);
  }
  const payloadJson = JSON.stringify(event.payload ?? {});
  const payloadBytes = Buffer.byteLength(payloadJson, "utf8");
  const res = await tx.execute({
    sql: `INSERT INTO gateway_durable_events
          (event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(event_id) DO NOTHING`,
    args: [
      event.eventId,
      event.daemonEpoch,
      event.seq,
      topic,
      event.kind,
      event.occurredAt,
      payloadJson,
      payloadBytes,
    ],
  });
  if (res.rowsAffected > 0 && res.lastInsertRowid !== undefined) {
    return {
      inserted: true,
      seq: Number(res.lastInsertRowid),
      topic,
      payloadBytes,
    };
  }
  const existing = await tx.execute({
    sql: "SELECT seq, topic, payload_bytes FROM gateway_durable_events WHERE event_id = ? LIMIT 1",
    args: [event.eventId],
  });
  const row = existing.rows[0];
  if (!row) {
    throw new Error(`failed to resolve gateway_durable_events seq for ${event.eventId}`);
  }
  return {
    inserted: res.rowsAffected > 0,
    seq: Number(row.seq),
    topic: String(row.topic) as DurableEventTopic,
    payloadBytes: Number(row.payload_bytes),
  };
}

export async function readDurableEventsSince(
  db: Pick<Client, "execute">,
  options: {
    topic?: DurableEventTopic;
    streamEpoch?: string | null;
    afterSeq: number;
    limit?: number;
  },
): Promise<DurableReadResult> {
  const limit = Math.max(1, Math.min(1000, Math.floor(options.limit ?? 500)));
  const [meta, maxRes] = await Promise.all([
    getDurableQueueMeta(db),
    db.execute("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM gateway_durable_events"),
  ]);
  const currentSeq = Math.max(Number(maxRes.rows[0]?.max_seq ?? 0), meta.durableFloorSeq);
  const streamEpoch = options.streamEpoch ?? null;

  if (streamEpoch !== null && streamEpoch !== meta.durableEpoch) {
    return {
      durableEpoch: meta.durableEpoch,
      durableFloorSeq: meta.durableFloorSeq,
      currentSeq,
      gap: "epoch_changed",
      firstRetainedSeq: meta.durableFloorSeq + 1,
      hasMore: false,
      lastReturnedSeq: currentSeq,
      events: [],
    };
  }
  if (options.afterSeq > currentSeq) {
    return {
      durableEpoch: meta.durableEpoch,
      durableFloorSeq: meta.durableFloorSeq,
      currentSeq,
      gap: "ahead_of_head",
      firstRetainedSeq: meta.durableFloorSeq + 1,
      hasMore: false,
      lastReturnedSeq: currentSeq,
      events: [],
    };
  }
  if (
    meta.durableFloorSeq > 0
    && options.afterSeq < meta.durableFloorSeq
    && (streamEpoch !== null || options.afterSeq > 0)
  ) {
    return {
      durableEpoch: meta.durableEpoch,
      durableFloorSeq: meta.durableFloorSeq,
      currentSeq,
      gap: "pruned",
      firstRetainedSeq: meta.durableFloorSeq + 1,
      hasMore: false,
      lastReturnedSeq: currentSeq,
      events: [],
    };
  }

  const effectiveAfterSeq = Math.max(options.afterSeq, meta.durableFloorSeq);
  const res = await db.execute({
    sql: `SELECT seq, event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes
          FROM gateway_durable_events
          WHERE seq > ? ${options.topic ? "AND topic = ?" : ""}
          ORDER BY seq ASC
          LIMIT ?`,
    args: options.topic
      ? [effectiveAfterSeq, options.topic, limit + 1]
      : [effectiveAfterSeq, limit + 1],
  });
  const hasMore = res.rows.length > limit;
  const pageRows = hasMore ? res.rows.slice(0, limit) : res.rows;
  const events: DurableEventRow[] = pageRows.map((row) => ({
    seq: Number(row.seq),
    eventId: String(row.event_id),
    daemonEpoch: String(row.daemon_epoch),
    daemonSeq: Number(row.daemon_seq),
    topic: String(row.topic) as DurableEventTopic,
    kind: String(row.kind),
    occurredAt: Number(row.occurred_at),
    payload: safeJsonParse(row.payload_json),
    payloadBytes: Number(row.payload_bytes),
  }));
  const lastReturnedSeq = events.length > 0 ? events[events.length - 1]!.seq : currentSeq;
  return {
    durableEpoch: meta.durableEpoch,
    durableFloorSeq: meta.durableFloorSeq,
    currentSeq,
    hasMore,
    lastReturnedSeq,
    events,
  };
}

/**
 * Prune `durable_events` in bounded oldest-first batches when age, row count, or
 * `durable_events_stats.payload_bytes` exceeds retention caps (14d / 50k rows / 64 MB).
 * Updates `durable_queue_meta.durable_floor_seq` in the same transaction so resuming
 * subscribers with older cursors receive `subscribe.gap { reason: "pruned" }`.
 */
export async function pruneDurableEventsBatch(
  db: Client,
  options: PruneDurableEventsBatchOptions,
): Promise<PruneDurableEventsBatchResult> {
  const batchSize = Math.max(1, Math.floor(options.batchSize));
  const maxRows = Math.max(0, Math.floor(options.maxRows));
  const maxBytes = Math.max(0, Math.floor(options.maxBytes));
  const now = options.now ?? Date.now();

  const meta = await getDurableQueueMeta(db);

  let deleted = 0;
  let nextFloorSeq = meta.durableFloorSeq;
  let beforeRows = 0;
  let selectedCount = 0;

  const tx = await db.transaction("write");
  try {
    const candidatesRes = await tx.execute({
      sql: `SELECT de.seq, de.occurred_at, de.payload_bytes
            FROM gateway_durable_events AS de
            WHERE NOT EXISTS (
              SELECT 1 FROM gateway_after_commit_obligations AS o
              WHERE o.event_id = de.event_id
            )
            ORDER BY de.seq ASC
            LIMIT ?`,
      args: [batchSize],
    });
    const statsRes = await tx.execute(
      "SELECT COUNT(*) AS row_count, COALESCE(SUM(payload_bytes), 0) AS payload_bytes FROM gateway_durable_events",
    );
    beforeRows = Math.max(0, Number(statsRes.rows[0]?.row_count ?? 0));
    let currentRows = beforeRows;
    let currentBytes = Math.max(0, Number(statsRes.rows[0]?.payload_bytes ?? 0));

    const toDeleteSeqs: number[] = [];
    for (const row of candidatesRes.rows) {
      const seq = Number(row.seq);
      const occurredAt = Number(row.occurred_at);
      const payloadBytes = Math.max(0, Number(row.payload_bytes ?? 0));
      const overAge = occurredAt < options.cutoffMs;
      const overRows = currentRows > maxRows;
      const overBytes = currentBytes > maxBytes;
      if (!overAge && !overRows && !overBytes) break;
      toDeleteSeqs.push(seq);
      currentRows = Math.max(0, currentRows - 1);
      currentBytes = Math.max(0, currentBytes - payloadBytes);
    }

    selectedCount = toDeleteSeqs.length;
    if (toDeleteSeqs.length > 0) {
      const placeholders = toDeleteSeqs.map(() => "?").join(", ");
      const delRes = await tx.execute({
        sql: `DELETE FROM gateway_durable_events WHERE seq IN (${placeholders})`,
        args: toDeleteSeqs,
      });
      deleted = delRes.rowsAffected;
      const maxDeletedSeq = toDeleteSeqs[toDeleteSeqs.length - 1]!;
      nextFloorSeq = Math.max(meta.durableFloorSeq, maxDeletedSeq);
      await tx.execute({
        sql: `UPDATE gateway_durable_queue_meta
              SET durable_floor_seq = CASE WHEN durable_floor_seq > ? THEN durable_floor_seq ELSE ? END,
                  updated_at = ?
              WHERE id = 1`,
        args: [maxDeletedSeq, maxDeletedSeq, now],
      });
    }

    await tx.commit();
  } catch (error) {
    try {
      await tx.rollback();
    } catch {
      // Preserve primary prune error.
    }
    throw error;
  }

  // Read post-commit stats outside the write transaction so PluginDbClientAdapter never
  // interleaves SELECT statements after buffered writes.
  const afterStats = await db.execute(
    "SELECT COUNT(*) AS row_count, COALESCE(SUM(payload_bytes), 0) AS payload_bytes FROM gateway_durable_events",
  );
  const remainingRows = Math.max(0, Number(afterStats.rows[0]?.row_count ?? 0));
  const remainingPayloadBytes = Math.max(0, Number(afterStats.rows[0]?.payload_bytes ?? 0));
  if (selectedCount > 1 && deleted === 1) {
    // PluginDbClientAdapter reports placeholder rowsAffected=1 per buffered statement before commit.
    deleted = Math.max(1, Math.min(selectedCount, beforeRows - remainingRows));
  }

  // Check if another eligible batch remains due to age, row count, or byte cap.
  let hasMore = false;
  if (deleted > 0 && selectedCount === batchSize) {
    if (remainingRows > maxRows || remainingPayloadBytes > maxBytes) {
      hasMore = true;
    } else {
      const nextOldest = await db.execute({
        sql: `SELECT 1 FROM gateway_durable_events AS de
              WHERE de.occurred_at < ?
                AND NOT EXISTS (
                  SELECT 1 FROM gateway_after_commit_obligations AS o
                  WHERE o.event_id = de.event_id
                )
              LIMIT 1`,
        args: [options.cutoffMs],
      });
      hasMore = nextOldest.rows.length > 0;
    }
  }

  return {
    deleted,
    hasMore,
    durableFloorSeq: nextFloorSeq,
    remainingRows,
    remainingPayloadBytes,
  };
}

function safeJsonParse(raw: unknown): unknown {
  if (typeof raw !== "string") return raw;
  try {
    return JSON.parse(raw);
  } catch {
    return {};
  }
}
