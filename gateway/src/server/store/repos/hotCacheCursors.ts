import type { Client } from "@libsql/client";

import { allocateDurableSequenceId } from "../durableSequences";

export interface HotCacheCursor {
  consumerId: string;
  epoch: string;
  chunkId: string;
  lastSeq: number;
  updatedMs: number;
}

export interface HotCacheGap {
  id: number;
  consumerId: string;
  fromSeq: number;
  toSeq: number;
  missedCount: number;
  fromMs: number;
  toMs: number;
  reason: string;
}

export interface HotCacheGapSummary {
  gapCount: number;
  lastGap: HotCacheGap | null;
}

export interface HotCacheCursorStore {
  getCursor(consumerId: string): Promise<HotCacheCursor | null>;
  listCursors(): Promise<HotCacheCursor[]>;
  upsertCursor(cursor: HotCacheCursor): Promise<void>;
  recordGap(gap: Omit<HotCacheGap, "id">): Promise<HotCacheGap>;
  listGaps(consumerId: string, limit?: number): Promise<HotCacheGap[]>;
  getGapSummary(consumerId: string): Promise<HotCacheGapSummary>;
}

const SAFE_ID_RE = /^[A-Za-z0-9._:-]{1,128}$/;

function assertToken(value: string, field: string): void {
  if (typeof value !== "string" || !SAFE_ID_RE.test(value)) {
    throw new Error(`invalid hotcache ${field}`);
  }
}

function assertNonNegativeInt(value: number, field: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`invalid hotcache ${field}`);
  }
}

/** Durable gateway_hotcache_cursors / gateway_hotcache_gaps repository backed by nexus.db. */
export class GatewayHotCacheCursorRepo implements HotCacheCursorStore {
  constructor(private readonly db: Pick<Client, "execute">) {}

  async getCursor(consumerId: string): Promise<HotCacheCursor | null> {
    assertToken(consumerId, "consumerId");
    const result = await this.db.execute({
      sql: `SELECT consumer_id, epoch, chunk_id, last_seq, updated_ms
            FROM gateway_hotcache_cursors
            WHERE consumer_id = ?`,
      args: [consumerId],
    });
    const row = result.rows[0];
    if (!row) return null;
    return {
      consumerId: String(row.consumer_id),
      epoch: String(row.epoch),
      chunkId: String(row.chunk_id),
      lastSeq: Number(row.last_seq),
      updatedMs: Number(row.updated_ms),
    };
  }

  async listCursors(): Promise<HotCacheCursor[]> {
    const result = await this.db.execute(
      `SELECT consumer_id, epoch, chunk_id, last_seq, updated_ms
       FROM gateway_hotcache_cursors
       ORDER BY consumer_id ASC`,
    );
    return result.rows.map(row => ({
      consumerId: String(row.consumer_id),
      epoch: String(row.epoch),
      chunkId: String(row.chunk_id),
      lastSeq: Number(row.last_seq),
      updatedMs: Number(row.updated_ms),
    }));
  }

  async upsertCursor(cursor: HotCacheCursor): Promise<void> {
    assertToken(cursor.consumerId, "consumerId");
    assertToken(cursor.epoch, "epoch");
    assertToken(cursor.chunkId, "chunkId");
    assertNonNegativeInt(cursor.lastSeq, "lastSeq");
    assertNonNegativeInt(cursor.updatedMs, "updatedMs");
    await this.db.execute({
      sql: `INSERT INTO gateway_hotcache_cursors (consumer_id, epoch, chunk_id, last_seq, updated_ms)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(consumer_id) DO UPDATE SET
              epoch = excluded.epoch,
              chunk_id = excluded.chunk_id,
              last_seq = excluded.last_seq,
              updated_ms = excluded.updated_ms`,
      args: [cursor.consumerId, cursor.epoch, cursor.chunkId, cursor.lastSeq, cursor.updatedMs],
    });
  }

  async recordGap(gap: Omit<HotCacheGap, "id">): Promise<HotCacheGap> {
    assertToken(gap.consumerId, "consumerId");
    assertToken(gap.reason, "reason");
    assertNonNegativeInt(gap.fromSeq, "fromSeq");
    assertNonNegativeInt(gap.toSeq, "toSeq");
    assertNonNegativeInt(gap.missedCount, "missedCount");
    assertNonNegativeInt(gap.fromMs, "fromMs");
    assertNonNegativeInt(gap.toMs, "toMs");
    const id = await allocateDurableSequenceId(this.db, "gateway_hotcache_gaps");
    await this.db.execute({
      sql: `INSERT INTO gateway_hotcache_gaps (id, consumer_id, from_seq, to_seq, missed_count, from_ms, to_ms, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [id, gap.consumerId, gap.fromSeq, gap.toSeq, gap.missedCount, gap.fromMs, gap.toMs, gap.reason],
    });
    return {
      id,
      ...gap,
    };
  }

  async listGaps(consumerId: string, limit = 50): Promise<HotCacheGap[]> {
    assertToken(consumerId, "consumerId");
    const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
    const result = await this.db.execute({
      sql: `SELECT id, consumer_id, from_seq, to_seq, missed_count, from_ms, to_ms, reason
            FROM gateway_hotcache_gaps
            WHERE consumer_id = ?
            ORDER BY id DESC
            LIMIT ?`,
      args: [consumerId, bounded],
    });
    return result.rows.map(row => ({
      id: Number(row.id),
      consumerId: String(row.consumer_id),
      fromSeq: Number(row.from_seq),
      toSeq: Number(row.to_seq),
      missedCount: Number(row.missed_count),
      fromMs: Number(row.from_ms),
      toMs: Number(row.to_ms),
      reason: String(row.reason),
    }));
  }

  async getGapSummary(consumerId: string): Promise<HotCacheGapSummary> {
    assertToken(consumerId, "consumerId");
    const countRow = await this.db.execute({
      sql: "SELECT COUNT(*) AS count FROM gateway_hotcache_gaps WHERE consumer_id = ?",
      args: [consumerId],
    });
    const gapCount = Number(countRow.rows[0]?.count ?? 0);
    if (gapCount === 0) return { gapCount: 0, lastGap: null };
    const latest = await this.listGaps(consumerId, 1);
    return { gapCount, lastGap: latest[0] ?? null };
  }
}

/** Ephemeral in-memory cursor/gap store used when gateway.db is not attached (e.g. standalone tests). */
export class InMemoryHotCacheCursorRepo implements HotCacheCursorStore {
  private readonly cursors = new Map<string, HotCacheCursor>();
  private readonly gaps = new Map<string, HotCacheGap[]>();
  private nextGapId = 1;

  async getCursor(consumerId: string): Promise<HotCacheCursor | null> {
    const found = this.cursors.get(consumerId);
    return found ? { ...found } : null;
  }

  async listCursors(): Promise<HotCacheCursor[]> {
    return [...this.cursors.values()].map(c => ({ ...c }));
  }

  async upsertCursor(cursor: HotCacheCursor): Promise<void> {
    assertToken(cursor.consumerId, "consumerId");
    assertToken(cursor.epoch, "epoch");
    assertToken(cursor.chunkId, "chunkId");
    assertNonNegativeInt(cursor.lastSeq, "lastSeq");
    assertNonNegativeInt(cursor.updatedMs, "updatedMs");
    this.cursors.set(cursor.consumerId, { ...cursor });
  }

  async recordGap(gap: Omit<HotCacheGap, "id">): Promise<HotCacheGap> {
    assertToken(gap.consumerId, "consumerId");
    assertToken(gap.reason, "reason");
    const entry: HotCacheGap = { id: this.nextGapId++, ...gap };
    const list = this.gaps.get(gap.consumerId) ?? [];
    list.push(entry);
    this.gaps.set(gap.consumerId, list);
    return { ...entry };
  }

  async listGaps(consumerId: string, limit = 50): Promise<HotCacheGap[]> {
    const list = this.gaps.get(consumerId) ?? [];
    return list.slice(-Math.max(1, limit)).reverse().map(g => ({ ...g }));
  }

  async getGapSummary(consumerId: string): Promise<HotCacheGapSummary> {
    const list = this.gaps.get(consumerId) ?? [];
    return {
      gapCount: list.length,
      lastGap: list.length > 0 ? { ...list[list.length - 1]! } : null,
    };
  }
}
